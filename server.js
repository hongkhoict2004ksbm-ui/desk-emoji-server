const path = require('path');
const http = require('http');
const express = require('express');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = process.env.PORT || 3000;
const MUSIC_API_BASE = (process.env.MUSIC_API_URL || 'https://zingmp3-api-robot.vercel.app').replace(/\/+$/, '');

const app = express();
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

const server = http.createServer(app);
const wssRobot = new WebSocketServer({ noServer: true });
const wssUi = new WebSocketServer({ noServer: true });

let robotSocket = null;
let rpcIdCounter = 1;
let cameraStreamingEnabled = true;
let currentTvState = {
    playing: false,
    channel: '',
    url: ''
};

function broadcastToUi(data, isBinary = false) {
    wssUi.clients.forEach((client) => {
        if (client.readyState === WebSocket.OPEN) {
            if (isBinary) {
                client.send(data, { binary: true });
            } else {
                client.send(JSON.stringify(data));
            }
        }
    });
}

function sendToRobot(payload) {
    if (!robotSocket || robotSocket.readyState !== WebSocket.OPEN) {
        return { ok: false, error: 'Robot chưa kết nối tới máy chủ.' };
    }
    const raw = typeof payload === 'string' ? payload : JSON.stringify(payload);
    robotSocket.send(raw);
    return { ok: true };
}

function sendCameraControlToRobot(enabled) {
    cameraStreamingEnabled = Boolean(enabled);
    broadcastToUi({
        type: 'camera_state',
        enabled: cameraStreamingEnabled,
        timestamp: Date.now()
    });
    return sendToRobot({
        type: 'camera_control',
        enabled: cameraStreamingEnabled
    });
}

function callMcpTool(toolName, args = {}) {
    const id = rpcIdCounter++;
    const message = {
        jsonrpc: '2.0',
        id,
        method: 'tools/call',
        params: {
            name: toolName,
            arguments: args
        }
    };
    return {
        id,
        sent: sendToRobot(message),
        message
    };
}

function sendTvControlToRobot({ action = 'play', channel = '', url = '' } = {}) {
    const isStop = action === 'stop';
    currentTvState = isStop
        ? { playing: false, channel: '', url: '' }
        : { playing: true, channel: String(channel || ''), url: String(url || '') };

    // 1. Đồng bộ tới toàn bộ Web UI đang mở
    broadcastToUi({
        type: 'tv_command',
        action: isStop ? 'stop' : 'play',
        channel: currentTvState.channel,
        url: currentTvState.url,
        timestamp: Date.now()
    });

    // 2. Gửi gói điều khiển trực tiếp xuống ESP32-S3 (giống camera_control)
    const directSent = sendToRobot({
        type: 'tv_control',
        action: isStop ? 'stop' : 'play',
        channel: currentTvState.channel,
        url: currentTvState.url
    });

    // 3. Đồng thời gọi MCP tool tương ứng nếu firmware ESP32-S3 đăng ký tool TV
    const mcpResult = isStop
        ? callMcpTool('self.tv.stop', {})
        : callMcpTool('self.tv.play_channel', {
            channel: currentTvState.channel,
            url: currentTvState.url
        });

    return {
        ok: directSent.ok,
        error: directSent.error,
        tvState: currentTvState,
        mcpId: mcpResult.id
    };
}

app.get('/api/status', (_req, res) => {
    res.json({
        robotConnected: Boolean(robotSocket && robotSocket.readyState === WebSocket.OPEN),
        cameraEnabled: cameraStreamingEnabled,
        tvState: currentTvState,
        uiClients: wssUi.clients.size
    });
});

app.get('/api/search', async (req, res) => {
    const q = (req.query.q || '').trim();
    if (!q) {
        return res.status(400).json({ ok: false, error: 'Thiếu từ khoá tìm kiếm (q)' });
    }
    try {
        const resp = await fetch(`${MUSIC_API_BASE}/api/search?q=${encodeURIComponent(q)}`);
        const json = await resp.json();
        const songsRaw = json?.data?.songs || [];
        const tracks = songsRaw
            .map((item) => ({
                id: item.encodeId || item.id || '',
                title: item.title || 'Không rõ tên bài',
                artists: item.artistsNames || item.artists || ''
            }))
            .filter((t) => t.id || t.title);
        return res.json({ ok: true, tracks });
    } catch (err) {
        return res.status(502).json({ ok: false, error: 'Không gọi được API tìm nhạc: ' + err.message });
    }
});

app.post('/api/camera', (req, res) => {
    const { enabled } = req.body || {};
    if (typeof enabled !== 'boolean') {
        return res.status(400).json({ ok: false, error: 'Thiếu tham số boolean "enabled"' });
    }
    const sent = sendCameraControlToRobot(enabled);
    return res.json({
        ok: sent.ok,
        enabled: cameraStreamingEnabled,
        error: sent.error
    });
});

app.post('/api/tv', (req, res) => {
    const { action = 'play', channel = '', url = '' } = req.body || {};
    if (action !== 'play' && action !== 'stop') {
        return res.status(400).json({ ok: false, error: 'Tham số "action" phải là "play" hoặc "stop"' });
    }
    if (action === 'play' && !channel && !url) {
        return res.status(400).json({ ok: false, error: 'Cần truyền "channel" hoặc "url" khi phát TV' });
    }
    const result = sendTvControlToRobot({ action, channel, url });
    return res.json(result);
});

app.post('/api/mcp', (req, res) => {
    const { tool, arguments: args = {} } = req.body || {};
    if (!tool) {
        return res.status(400).json({ ok: false, error: 'Thiếu tên tool' });
    }
    if (tool === 'self.tv.play_channel') {
        return res.json(sendTvControlToRobot({
            action: 'play',
            channel: args.channel || args.name || '',
            url: args.url || ''
        }));
    }
    if (tool === 'self.tv.stop') {
        return res.json(sendTvControlToRobot({ action: 'stop' }));
    }
    return res.json(callMcpTool(tool, args));
});

server.on('upgrade', (request, socket, head) => {
    const cleanPath = (request.url || '').split('?')[0];

    if (cleanPath === '/ws-robot') {
        wssRobot.handleUpgrade(request, socket, head, (ws) => {
            wssRobot.emit('connection', ws, request);
        });
    } else if (cleanPath === '/ws-ui') {
        wssUi.handleUpgrade(request, socket, head, (ws) => {
            wssUi.emit('connection', ws, request);
        });
    } else {
        socket.destroy();
    }
});

wssRobot.on('connection', (ws, req) => {
    const ip = req.socket.remoteAddress;
    console.log(`[ROBOT] Kết nối từ ${ip}`);
    robotSocket = ws;

    broadcastToUi({
        type: 'robot_status',
        connected: true,
        cameraEnabled: cameraStreamingEnabled,
        tvState: currentTvState,
        ip,
        timestamp: Date.now()
    });

    setTimeout(() => {
        callMcpTool('self.otto.get_ip', {});
        callMcpTool('self.battery.get_level', {});
        callMcpTool('self.otto.get_trims', {});
        sendToRobot({
            type: 'camera_control',
            enabled: cameraStreamingEnabled
        });
        if (currentTvState.playing) {
            sendToRobot({
                type: 'tv_control',
                action: 'play',
                channel: currentTvState.channel,
                url: currentTvState.url
            });
        }
    }, 300);

    ws.on('message', (data, isBinary) => {
        if (isBinary) {
            if (cameraStreamingEnabled) {
                broadcastToUi(data, true);
            }
            return;
        }

        const text = data.toString('utf8');
        try {
            const parsed = JSON.parse(text);
            if (parsed.type === 'camera_frame' && parsed.image) {
                if (cameraStreamingEnabled) {
                    broadcastToUi({
                        type: 'camera_frame',
                        image: parsed.image,
                        timestamp: Date.now()
                    });
                }
                return;
            }
            broadcastToUi({
                type: 'robot_message',
                payload: parsed,
                timestamp: Date.now()
            });
        } catch (_err) {
            broadcastToUi({
                type: 'robot_log',
                message: text,
                timestamp: Date.now()
            });
        }
    });

    ws.on('close', () => {
        console.log('[ROBOT] Ngắt kết nối');
        if (robotSocket === ws) {
            robotSocket = null;
        }
        broadcastToUi({
            type: 'robot_status',
            connected: false,
            cameraEnabled: cameraStreamingEnabled,
            timestamp: Date.now()
        });
    });

    ws.on('error', (err) => {
        console.error('[ROBOT] Lỗi:', err.message);
    });
});

wssUi.on('connection', (ws) => {
    console.log('[UI] Trình duyệt kết nối');
    ws.send(JSON.stringify({
        type: 'robot_status',
        connected: Boolean(robotSocket && robotSocket.readyState === WebSocket.OPEN),
        cameraEnabled: cameraStreamingEnabled,
        tvState: currentTvState,
        timestamp: Date.now()
    }));

    ws.on('message', (raw) => {
        try {
            const msg = JSON.parse(raw.toString('utf8'));
            if (msg.type === 'mcp_call') {
                if (msg.tool === 'self.tv.play_channel') {
                    const args = msg.arguments || {};
                    const tvRes = sendTvControlToRobot({
                        action: 'play',
                        channel: args.channel || args.name || '',
                        url: args.url || ''
                    });
                    if (!tvRes.ok) {
                        ws.send(JSON.stringify({ type: 'error', message: tvRes.error }));
                    }
                    return;
                }
                if (msg.tool === 'self.tv.stop') {
                    const tvRes = sendTvControlToRobot({ action: 'stop' });
                    if (!tvRes.ok) {
                        ws.send(JSON.stringify({ type: 'error', message: tvRes.error }));
                    }
                    return;
                }

                const res = callMcpTool(msg.tool, msg.arguments || {});
                if (!res.sent.ok) {
                    ws.send(JSON.stringify({ type: 'error', message: res.sent.error }));
                }
            } else if (msg.type === 'camera_control') {
                const sent = sendCameraControlToRobot(msg.enabled);
                if (!sent.ok) {
                    ws.send(JSON.stringify({ type: 'error', message: sent.error }));
                }
            } else if (msg.type === 'tv_state') {
                const tvRes = sendTvControlToRobot({
                    action: msg.action || 'play',
                    channel: msg.channel || '',
                    url: msg.url || ''
                });
                if (!tvRes.ok) {
                    ws.send(JSON.stringify({ type: 'error', message: tvRes.error }));
                }
            }
        } catch (err) {
            ws.send(JSON.stringify({
                type: 'error',
                message: 'JSON không hợp lệ: ' + err.message
            }));
        }
    });
});

server.listen(PORT, '0.0.0.0', () => {
    console.log(`Server đang chạy tại http://localhost:${PORT}`);
    console.log(`- Endpoint cho ESP32-S3 : ws://<IP_MAY_CHU>:${PORT}/ws-robot`);
    console.log(`- Endpoint cho Web UI   : ws://<IP_MAY_CHU>:${PORT}/ws-ui`);
});
