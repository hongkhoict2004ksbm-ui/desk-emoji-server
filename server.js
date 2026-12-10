const path = require('path');
const http = require('http');
const { spawn } = require('child_process');
const express = require('express');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = process.env.PORT || 3000;
const MUSIC_API_BASE = (process.env.MUSIC_API_URL || 'https://zingmp3-api-robot.vercel.app').replace(/\/+$/, '');
const FFMPEG_BIN = process.env.FFMPEG_PATH || 'ffmpeg';
const TV_FRAME_W = Number.parseInt(process.env.TV_FRAME_W || '160', 10) || 160;
const TV_FRAME_H = Number.parseInt(process.env.TV_FRAME_H || '120', 10) || 120;
const TV_CAPTURE_TIMEOUT_MS = Number.parseInt(process.env.TV_CAPTURE_TIMEOUT_MS || '9000', 10) || 9000;
const TV_RGB565_CACHE_TTL_MS = Number.parseInt(process.env.TV_RGB565_CACHE_TTL_MS || '2000', 10) || 2000;
const TV_STALE_MAX_AGE_MS = Number.parseInt(process.env.TV_STALE_MAX_AGE_MS || '20000', 10) || 20000;
const TV_PROBE_US = Number.parseInt(process.env.TV_PROBE_US || '1200000', 10) || 1200000;
const TV_USER_AGENT =
    process.env.TV_USER_AGENT ||
    'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36';
// Có thể truyền nhiều header cách nhau bằng \r\n qua biến môi trường TV_EXTRA_HEADERS
const TV_EXTRA_HEADERS = (process.env.TV_EXTRA_HEADERS || '').replace(/\\r\\n/g, '\r\n').trim();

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

// Cache frame RGB565 theo key (url|w|h) và chống chạy trùng nhiều ffmpeg cho cùng 1 luồng
const tvRgb565Cache = new Map();
const tvRgb565InFlight = new Map();

function isValidHttpUrl(rawUrl) {
    return /^https?:\/\//i.test(String(rawUrl || '').trim());
}

function clampInt(val, min, max, fallback) {
    const num = Number.parseInt(val, 10);
    if (Number.isNaN(num)) return fallback;
    return Math.min(max, Math.max(min, num));
}

function safeKillProcess(child, signal = 'SIGKILL') {
    if (!child) return;
    try {
        if (!child.killed && child.exitCode === null) {
            child.kill(signal);
        }
    } catch (_err) {
        // Bỏ qua nếu tiến trình đã kết thúc
    }
}

function pruneExpiredCache(now = Date.now()) {
    const maxAge = Math.max(TV_STALE_MAX_AGE_MS, TV_RGB565_CACHE_TTL_MS * 4, 15000);
    for (const [key, entry] of tvRgb565Cache.entries()) {
        if (!entry || (now - entry.lastSeenTs) > maxAge) {
            tvRgb565Cache.delete(key);
        }
    }
}

function buildStreamHeaders(streamUrl) {
    let origin = '';
    let referer = '';
    try {
        const parsed = new URL(streamUrl);
        if (/vtvdigital\.vn$/i.test(parsed.hostname)) {
            origin = 'https://vtvgo.vn';
            referer = 'https://vtvgo.vn/';
        } else {
            origin = `${parsed.protocol}//${parsed.host}`;
            referer = `${parsed.protocol}//${parsed.host}/`;
        }
    } catch (_err) {
        // Bỏ qua nếu URL không parse được
    }

    const lines = [];
    if (origin) lines.push(`Origin: ${origin}`);
    if (referer) lines.push(`Referer: ${referer}`);
    if (TV_EXTRA_HEADERS) lines.push(TV_EXTRA_HEADERS);
    return lines.join('\r\n');
}

function buildProbeInputArgs(
    streamUrl,
    {
        reconnect = false,
        probeUs = 4000000,
        rwTimeoutUs = 8000000
    } = {}
) {
    const args = [
        '-nostdin',
        '-loglevel', 'error',
        '-analyzeduration', String(probeUs),
        '-probesize', String(probeUs),
        '-fflags', '+genpts+discardcorrupt',
        '-user_agent', TV_USER_AGENT
    ];

    const headers = buildStreamHeaders(streamUrl);
    if (headers) {
        args.push('-headers', headers);
    }

    if (reconnect) {
        args.push('-reconnect', '1', '-reconnect_streamed', '1', '-reconnect_delay_max', '3');
    }

    args.push('-rw_timeout', String(rwTimeoutUs), '-i', streamUrl);
    return args;
}

function getPublicBaseUrl(req = null) {
    const envBase = (process.env.PUBLIC_BASE_URL || '').replace(/\/+$/, '');
    if (envBase) return envBase;

    const proto =
        process.env.PUBLIC_SCHEME ||
        (req && req.headers && String(req.headers['x-forwarded-proto'] || '').split(',')[0].trim()) ||
        'https';
    const host =
        process.env.PUBLIC_HOST ||
        (req && req.headers && (req.headers['x-forwarded-host'] || req.headers.host)) ||
        `localhost:${PORT}`;

    return `${proto}://${host}`;
}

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

function buildRobotTvAudioUrl(rawUrl, req = null) {
    const trimmed = String(rawUrl || '').trim();
    if (!trimmed) return '';
    if (/\.mp3(\?|$)/i.test(trimmed)) return trimmed;

    const base = getPublicBaseUrl(req);
    return `${base}/api/tv-audio?url=${encodeURIComponent(trimmed)}`;
}

function buildRobotTvRgb565Url(rawUrl, req = null, width = TV_FRAME_W, height = TV_FRAME_H) {
    const trimmed = String(rawUrl || '').trim();
    if (!trimmed) return '';

    const base = getPublicBaseUrl(req);
    return `${base}/api/tv-rgb565?url=${encodeURIComponent(trimmed)}&w=${width}&h=${height}`;
}

function sendTvControlToRobot({ action = 'play', channel = '', url = '', req = null } = {}) {
    const isStop = action === 'stop';
    currentTvState = isStop
        ? { playing: false, channel: '', url: '' }
        : { playing: true, channel: String(channel || ''), url: String(url || '') };

    const robotAudioUrl = isStop ? '' : buildRobotTvAudioUrl(currentTvState.url, req);
    const robotRgb565Url = isStop ? '' : buildRobotTvRgb565Url(currentTvState.url, req);

    broadcastToUi({
        type: 'tv_command',
        action: isStop ? 'stop' : 'play',
        channel: currentTvState.channel,
        url: currentTvState.url,
        robotUrl: robotAudioUrl,
        rgb565Url: robotRgb565Url,
        timestamp: Date.now()
    });

    const directSent = sendToRobot({
        type: 'tv_control',
        action: isStop ? 'stop' : 'play',
        channel: currentTvState.channel,
        url: robotAudioUrl,
        rgb565Url: robotRgb565Url
    });

    const mcpResult = isStop
        ? callMcpTool('self.tv.stop', {})
        : callMcpTool('self.tv.play_channel', {
            channel: currentTvState.channel,
            url: robotAudioUrl,
            rgb565Url: robotRgb565Url
        });

    return {
        ok: directSent.ok,
        error: directSent.error,
        tvState: currentTvState,
        robotUrl: robotAudioUrl,
        rgb565Url: robotRgb565Url,
        mcpId: mcpResult.id
    };
}

function captureTvJpegFrame(streamUrl, { width = TV_FRAME_W, height = TV_FRAME_H, quality = 6, timeoutMs = TV_CAPTURE_TIMEOUT_MS } = {}) {
    return new Promise((resolve, reject) => {
        const args = [
            ...buildProbeInputArgs(streamUrl, {
                reconnect: false,
                probeUs: TV_PROBE_US,
                rwTimeoutUs: Math.max(3000000, (timeoutMs - 1500) * 1000)
            }),
            '-an',
            '-frames:v', '1',
            '-vf', `scale=${width}:${height}:force_original_aspect_ratio=decrease,pad=${width}:${height}:(ow-iw)/2:(oh-ih)/2:black`,
            '-f', 'image2pipe',
            '-vcodec', 'mjpeg',
            '-q:v', String(quality),
            'pipe:1'
        ];

        const ff = spawn(FFMPEG_BIN, args, { stdio: ['ignore', 'pipe', 'pipe'] });
        const chunks = [];
        let stderr = '';
        let settled = false;

        const timer = setTimeout(() => {
            if (!settled) {
                settled = true;
                safeKillProcess(ff, 'SIGKILL');
                reject(new Error('ffmpeg capture jpeg timeout'));
            }
        }, timeoutMs);

        ff.stdout.on('data', (chunk) => chunks.push(chunk));
        ff.stderr.on('data', (chunk) => {
            stderr += chunk.toString('utf8');
        });
        ff.on('error', (err) => {
            if (!settled) {
                settled = true;
                clearTimeout(timer);
                reject(err);
            }
        });
        ff.on('close', (code) => {
            if (settled) return;
            settled = true;
            clearTimeout(timer);
            const jpegBuffer = Buffer.concat(chunks);
            if (code === 0 && jpegBuffer.length > 0) {
                resolve(jpegBuffer);
            } else {
                reject(new Error(stderr.trim() || `ffmpeg exited with code ${code}`));
            }
        });
    });
}

function captureTvRgb565FrameRaw(streamUrl, { width = TV_FRAME_W, height = TV_FRAME_H, timeoutMs = TV_CAPTURE_TIMEOUT_MS } = {}) {
    return new Promise((resolve, reject) => {
        const args = [
            ...buildProbeInputArgs(streamUrl, {
                reconnect: false,
                probeUs: TV_PROBE_US,
                rwTimeoutUs: Math.max(3000000, (timeoutMs - 1500) * 1000)
            }),
            '-an',
            '-frames:v', '1',
            '-vf', `scale=${width}:${height}:force_original_aspect_ratio=decrease,pad=${width}:${height}:(ow-iw)/2:(oh-ih)/2:black`,
            '-pix_fmt', 'rgb565le',
            '-f', 'rawvideo',
            'pipe:1'
        ];

        const ff = spawn(FFMPEG_BIN, args, { stdio: ['ignore', 'pipe', 'pipe'] });
        const expectedBytes = width * height * 2;
        const chunks = [];
        let totalBytes = 0;
        let stderr = '';
        let settled = false;

        const timer = setTimeout(() => {
            if (!settled) {
                settled = true;
                safeKillProcess(ff, 'SIGKILL');
                reject(new Error('ffmpeg capture rgb565 timeout'));
            }
        }, timeoutMs);

        ff.stdout.on('data', (chunk) => {
            chunks.push(chunk);
            totalBytes += chunk.length;
        });
        ff.stderr.on('data', (chunk) => {
            stderr += chunk.toString('utf8');
        });
        ff.on('error', (err) => {
            if (!settled) {
                settled = true;
                clearTimeout(timer);
                reject(err);
            }
        });
        ff.on('close', (code) => {
            if (settled) return;
            settled = true;
            clearTimeout(timer);
            const rawBuffer = Buffer.concat(chunks);
            if (code === 0 && rawBuffer.length === expectedBytes) {
                resolve(rawBuffer);
            } else {
                reject(
                    new Error(
                        stderr.trim() ||
                        `ffmpeg exited with code ${code}, got ${totalBytes}/${expectedBytes} bytes`
                    )
                );
            }
        });
    });
}

async function getCachedTvRgb565Frame(streamUrl, width, height) {
    const now = Date.now();
    pruneExpiredCache(now);

    const cacheKey = `${streamUrl}|${width}|${height}`;
    const existing = tvRgb565Cache.get(cacheKey);
    if (existing) {
        existing.lastSeenTs = now;
        if ((now - existing.ts) <= TV_RGB565_CACHE_TTL_MS && existing.buffer) {
            return { buffer: existing.buffer, stale: false };
        }
    }

    if (tvRgb565InFlight.has(cacheKey)) {
        try {
            const buf = await tvRgb565InFlight.get(cacheKey);
            return { buffer: buf, stale: false };
        } catch (err) {
            if (existing && existing.buffer && (Date.now() - existing.ts) <= TV_STALE_MAX_AGE_MS) {
                return { buffer: existing.buffer, stale: true, error: err };
            }
            throw err;
        }
    }

    const promise = captureTvRgb565FrameRaw(streamUrl, {
        width,
        height,
        timeoutMs: TV_CAPTURE_TIMEOUT_MS
    })
        .then((buf) => {
            const ts = Date.now();
            tvRgb565Cache.set(cacheKey, { buffer: buf, ts, lastSeenTs: ts });
            return buf;
        })
        .finally(() => {
            tvRgb565InFlight.delete(cacheKey);
        });

    tvRgb565InFlight.set(cacheKey, promise);

    try {
        const buf = await promise;
        return { buffer: buf, stale: false };
    } catch (err) {
        if (existing && existing.buffer && (Date.now() - existing.ts) <= TV_STALE_MAX_AGE_MS) {
            return { buffer: existing.buffer, stale: true, error: err };
        }
        throw err;
    }
}

app.get('/api/tv-frame', async (req, res) => {
    const streamUrl = String(req.query.url || '').trim();
    if (!isValidHttpUrl(streamUrl)) {
        return res.status(400).json({ ok: false, error: 'URL stream không hợp lệ' });
    }

    const width = clampInt(req.query.w, 64, 240, TV_FRAME_W);
    const height = clampInt(req.query.h, 64, 240, TV_FRAME_H);
    const quality = clampInt(req.query.q, 2, 15, 6);

    try {
        const jpegBuffer = await captureTvJpegFrame(streamUrl, {
            width,
            height,
            quality,
            timeoutMs: TV_CAPTURE_TIMEOUT_MS
        });
        res.set({
            'Content-Type': 'image/jpeg',
            'Content-Length': String(jpegBuffer.length),
            'Cache-Control': 'no-store, no-cache, must-revalidate'
        });
        return res.send(jpegBuffer);
    } catch (err) {
        console.error('[FFMPEG TV FRAME]', err.message);
        return res.status(502).json({
            ok: false,
            error: 'Không lấy được khung hình JPEG từ luồng TV',
            detail: err.message
        });
    }
});

app.get('/api/tv-rgb565', async (req, res) => {
    const streamUrl = String(req.query.url || '').trim();
    if (!isValidHttpUrl(streamUrl)) {
        return res.status(400).json({ ok: false, error: 'URL stream không hợp lệ' });
    }

    const width = clampInt(req.query.w, 64, 240, TV_FRAME_W);
    const height = clampInt(req.query.h, 64, 240, TV_FRAME_H);

    try {
        const { buffer: rgb565Buffer, stale, error: staleErr } = await getCachedTvRgb565Frame(
            streamUrl,
            width,
            height
        );
        if (stale && staleErr) {
            console.warn('[FFMPEG TV RGB565 STALE]', staleErr.message);
        }
        res.set({
            'Content-Type': 'application/octet-stream',
            'X-Frame-Width': String(width),
            'X-Frame-Height': String(height),
            'X-Pixel-Format': 'RGB565LE',
            'X-Frame-Stale': stale ? '1' : '0',
            'Content-Length': String(rgb565Buffer.length),
            'Cache-Control': 'no-store, no-cache, must-revalidate'
        });
        return res.send(rgb565Buffer);
    } catch (err) {
        console.error('[FFMPEG TV RGB565]', err.message);
        return res.status(502).json({
            ok: false,
            error: 'Không lấy được khung hình RGB565 từ luồng TV',
            detail: err.message
        });
    }
});

app.get('/api/tv-audio', (req, res) => {
    const streamUrl = String(req.query.url || '').trim();
    if (!isValidHttpUrl(streamUrl)) {
        return res.status(400).json({ ok: false, error: 'URL stream không hợp lệ' });
    }

    res.writeHead(200, {
        'Content-Type': 'audio/mpeg',
        'Cache-Control': 'no-cache, no-store',
        'Connection': 'keep-alive'
    });

    const args = [
        ...buildProbeInputArgs(streamUrl, {
            reconnect: true,
            probeUs: 3000000,
            rwTimeoutUs: 12000000
        }),
        '-vn',
        '-ac', '1',
        '-ar', '24000',
        '-b:a', '96k',
        '-f', 'mp3',
        'pipe:1'
    ];

    const ff = spawn(FFMPEG_BIN, args, { stdio: ['ignore', 'pipe', 'pipe'] });
    ff.stdout.pipe(res);

    ff.stderr.on('data', (chunk) => {
        console.error('[FFMPEG TV]', chunk.toString('utf8').trim());
    });

    ff.on('error', (err) => {
        console.error('[FFMPEG TV] Không khởi chạy được ffmpeg:', err.message);
        if (!res.headersSent) {
            res.status(500).end('FFmpeg error');
        } else {
            res.end();
        }
    });

    ff.on('close', () => {
        if (!res.writableEnded) {
            res.end();
        }
    });

    req.on('close', () => {
        safeKillProcess(ff, 'SIGKILL');
    });
});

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
    const result = sendTvControlToRobot({ action, channel, url, req });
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
            url: args.url || '',
            req
        }));
    }
    if (tool === 'self.tv.stop') {
        return res.json(sendTvControlToRobot({ action: 'stop', req }));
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
            const robotAudioUrl = buildRobotTvAudioUrl(currentTvState.url, req);
            const robotRgb565Url = buildRobotTvRgb565Url(currentTvState.url, req);
            sendToRobot({
                type: 'tv_control',
                action: 'play',
                channel: currentTvState.channel,
                url: robotAudioUrl,
                rgb565Url: robotRgb565Url
            });
            callMcpTool('self.tv.play_channel', {
                channel: currentTvState.channel,
                url: robotAudioUrl,
                rgb565Url: robotRgb565Url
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

wssUi.on('connection', (ws, req) => {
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
                        url: args.url || '',
                        req
                    });
                    if (!tvRes.ok) {
                        ws.send(JSON.stringify({ type: 'error', message: tvRes.error }));
                    }
                    return;
                }
                if (msg.tool === 'self.tv.stop') {
                    const tvRes = sendTvControlToRobot({ action: 'stop', req });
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
                    url: msg.url || '',
                    req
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
