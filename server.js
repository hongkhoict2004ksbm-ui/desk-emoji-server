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

function clampInt(val, min, max, fallback) {
    const num = Number.parseInt(val, 10);
    if (Number.isNaN(num)) return fallback;
    return Math.min(max, Math.max(min, num));
}

// Giãn chu kỳ làm mới nền để tránh ffmpeg chạy liên tiếp làm nghẽn CPU/mạng trên Render
const TV_RGB565_REFRESH_MS = clampInt(process.env.TV_RGB565_REFRESH_MS, 1000, 15000, 2500);
const TV_RGB565_MAX_CACHE_AGE_MS = clampInt(process.env.TV_RGB565_MAX_CACHE_AGE_MS, 3000, 120000, 30000);
const TV_RGB565_CAPTURE_TIMEOUT_MS = clampInt(process.env.TV_RGB565_CAPTURE_TIMEOUT_MS, 2000, 12000, 5000);
const TV_RGB565_ERROR_BACKOFF_MS = clampInt(process.env.TV_RGB565_ERROR_BACKOFF_MS, 1500, 15000, 4000);

const TV_USER_AGENT =
    process.env.TV_STREAM_USER_AGENT ||
    'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36';
const TV_REFERER = process.env.TV_STREAM_REFERER || 'https://vtvgo.vn/';
const TV_ORIGIN = process.env.TV_STREAM_ORIGIN || 'https://vtvgo.vn';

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

// Cache frame RGB565 theo key `${streamUrl}|${width}x${height}`
const rgb565Cache = new Map();

function isValidHttpUrl(rawUrl) {
    return /^https?:\/\//i.test(String(rawUrl || '').trim());
}

function buildFfmpegHeadersArg(streamUrl) {
    let referer = TV_REFERER;
    let origin = TV_ORIGIN;
    try {
        const parsed = new URL(streamUrl);
        if (!process.env.TV_STREAM_REFERER) {
            referer = `${parsed.origin}/`;
        }
        if (!process.env.TV_STREAM_ORIGIN) {
            origin = parsed.origin;
        }
    } catch (_err) {
        // Giữ giá trị mặc định nếu URL không parse được
    }

    const lines = [];
    if (referer) lines.push(`Referer: ${referer}`);
    if (origin) lines.push(`Origin: ${origin}`);
    lines.push('Accept: */*');
    lines.push('Connection: keep-alive');
    return `${lines.join('\r\n')}\r\n`;
}

function buildCommonInputArgs(streamUrl, { reconnect = false } = {}) {
    const args = [
        '-nostdin',
        '-loglevel', 'error',
        '-user_agent', TV_USER_AGENT,
        '-headers', buildFfmpegHeadersArg(streamUrl),
        '-rw_timeout', '4000000'
    ];
    if (reconnect) {
        args.push(
            '-reconnect', '1',
            '-reconnect_streamed', '1',
            '-reconnect_delay_max', '3'
        );
    }
    args.push('-i', streamUrl);
    return args;
}

function getRgb565CacheKey(streamUrl, width, height) {
    return `${streamUrl}|${width}x${height}`;
}

function ensureRgb565CacheEntry(streamUrl, width, height) {
    const key = getRgb565CacheKey(streamUrl, width, height);
    let entry = rgb565Cache.get(key);
    if (!entry) {
        entry = {
            key,
            streamUrl,
            width,
            height,
            buffer: null,
            updatedAt: 0,
            lastErrorAt: 0,
            inFlight: null,
            timer: null,
            lastError: ''
        };
        rgb565Cache.set(key, entry);
    }

    if (!entry.timer) {
        entry.timer = setInterval(() => {
            const isActiveStream = currentTvState.playing && currentTvState.url === entry.streamUrl;
            if (!isActiveStream) {
                return;
            }
            if (entry.inFlight) {
                return;
            }
            const now = Date.now();
            if (entry.lastErrorAt > 0 && now - entry.lastErrorAt < TV_RGB565_ERROR_BACKOFF_MS) {
                return;
            }
            refreshRgb565Cache(entry, TV_RGB565_CAPTURE_TIMEOUT_MS).catch(() => {});
        }, TV_RGB565_REFRESH_MS);
        if (typeof entry.timer.unref === 'function') {
            entry.timer.unref();
        }
    }

    return entry;
}

async function refreshRgb565Cache(entry, timeoutMs = TV_RGB565_CAPTURE_TIMEOUT_MS) {
    if (entry.inFlight) {
        return entry.inFlight;
    }

    entry.inFlight = (async () => {
        try {
            const freshBuffer = await captureTvRgb565Frame(entry.streamUrl, {
                width: entry.width,
                height: entry.height,
                timeoutMs
            });
            entry.buffer = freshBuffer;
            entry.updatedAt = Date.now();
            entry.lastErrorAt = 0;
            entry.lastError = '';
            return freshBuffer;
        } catch (err) {
            entry.lastError = err.message;
            entry.lastErrorAt = Date.now();
            throw err;
        } finally {
            entry.inFlight = null;
        }
    })();

    return entry.inFlight;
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

    if (!isStop && currentTvState.url && isValidHttpUrl(currentTvState.url)) {
        const entry = ensureRgb565CacheEntry(currentTvState.url, TV_FRAME_W, TV_FRAME_H);
        const now = Date.now();
        if (!entry.inFlight && (entry.lastErrorAt === 0 || now - entry.lastErrorAt >= TV_RGB565_ERROR_BACKOFF_MS)) {
            refreshRgb565Cache(entry, TV_RGB565_CAPTURE_TIMEOUT_MS).catch(() => {});
        }
    }

    const robotAudioUrl = isStop ? '' : buildRobotTvAudioUrl(currentTvState.url, req);
    const robotRgb565Url = isStop ? '' : buildRobotTvRgb565Url(currentTvState.url, req);

    // 1. Đồng bộ tới toàn bộ Web UI đang mở (giữ URL gốc để trình duyệt phát HLS/video)
    broadcastToUi({
        type: 'tv_command',
        action: isStop ? 'stop' : 'play',
        channel: currentTvState.channel,
        url: currentTvState.url,
        robotUrl: robotAudioUrl,
        rgb565Url: robotRgb565Url,
        timestamp: Date.now()
    });

    // 2. Gửi gói điều khiển trực tiếp xuống ESP32-S3 dùng luồng MP3 đã chuyển đổi + URL RGB565 cho LCD
    const directSent = sendToRobot({
        type: 'tv_control',
        action: isStop ? 'stop' : 'play',
        channel: currentTvState.channel,
        url: robotAudioUrl,
        rgb565Url: robotRgb565Url
    });

    // 3. Đồng thời gọi MCP tool tương ứng trên firmware ESP32-S3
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

function captureTvJpegFrame(streamUrl, { width = TV_FRAME_W, height = TV_FRAME_H, quality = 6, timeoutMs = TV_RGB565_CAPTURE_TIMEOUT_MS } = {}) {
    return new Promise((resolve, reject) => {
        const args = [
            ...buildCommonInputArgs(streamUrl, { reconnect: false }),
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

        const cleanupKill = () => {
            try { ff.kill('SIGKILL'); } catch (_e) {}
        };

        const timer = setTimeout(() => {
            if (!settled) {
                settled = true;
                cleanupKill();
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

function captureTvRgb565Frame(streamUrl, { width = TV_FRAME_W, height = TV_FRAME_H, timeoutMs = TV_RGB565_CAPTURE_TIMEOUT_MS } = {}) {
    return new Promise((resolve, reject) => {
        const args = [
            ...buildCommonInputArgs(streamUrl, { reconnect: false }),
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

        const cleanupKill = () => {
            try { ff.kill('SIGKILL'); } catch (_e) {}
        };

        const timer = setTimeout(() => {
            if (!settled) {
                settled = true;
                cleanupKill();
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

app.get('/api/tv-frame', async (req, res) => {
    const streamUrl = String(req.query.url || '').trim();
    if (!isValidHttpUrl(streamUrl)) {
        return res.status(400).json({ ok: false, error: 'URL stream không hợp lệ' });
    }

    const width = clampInt(req.query.w, 64, 320, TV_FRAME_W);
    const height = clampInt(req.query.h, 64, 240, TV_FRAME_H);
    const quality = clampInt(req.query.q, 2, 15, 6);

    try {
        const jpegBuffer = await captureTvJpegFrame(streamUrl, {
            width,
            height,
            quality,
            timeoutMs: TV_RGB565_CAPTURE_TIMEOUT_MS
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

    const width = clampInt(req.query.w, 64, 320, TV_FRAME_W);
    const height = clampInt(req.query.h, 64, 240, TV_FRAME_H);
    const entry = ensureRgb565CacheEntry(streamUrl, width, height);
    const now = Date.now();

    function sendRgb565Response(rgb565Buffer, cacheStatus) {
        res.set({
            'Content-Type': 'application/octet-stream',
            'X-Frame-Width': String(width),
            'X-Frame-Height': String(height),
            'X-Pixel-Format': 'RGB565LE',
            'X-Cache': cacheStatus,
            'Content-Length': String(rgb565Buffer.length),
            'Cache-Control': 'no-store, no-cache, must-revalidate'
        });
        return res.send(rgb565Buffer);
    }

    // Trả ngay frame cache nếu còn trong thời hạn, và làm mới nền có kiểm soát
    if (entry.buffer && entry.buffer.length === width * height * 2 && now - entry.updatedAt <= TV_RGB565_MAX_CACHE_AGE_MS) {
        const coolingDown = entry.lastErrorAt > 0 && now - entry.lastErrorAt < TV_RGB565_ERROR_BACKOFF_MS;
        if (now - entry.updatedAt >= TV_RGB565_REFRESH_MS && !entry.inFlight && !coolingDown) {
            refreshRgb565Cache(entry, TV_RGB565_CAPTURE_TIMEOUT_MS).catch(() => {});
        }
        return sendRgb565Response(entry.buffer, 'HIT');
    }

    // Nếu đang trong thời gian backoff sau lỗi và có sẵn frame cũ thì trả STALE ngay, tránh chờ thêm
    if (entry.buffer && entry.buffer.length === width * height * 2) {
        if (!entry.inFlight && (entry.lastErrorAt === 0 || now - entry.lastErrorAt >= TV_RGB565_ERROR_BACKOFF_MS)) {
            refreshRgb565Cache(entry, TV_RGB565_CAPTURE_TIMEOUT_MS).catch(() => {});
        }
        return sendRgb565Response(entry.buffer, 'STALE');
    }

    if (entry.lastErrorAt > 0 && now - entry.lastErrorAt < TV_RGB565_ERROR_BACKOFF_MS) {
        return res.status(502).json({
            ok: false,
            error: 'Đang tạm nghỉ thử lại sau lỗi lấy khung hình RGB565',
            detail: entry.lastError
        });
    }

    try {
        const rgb565Buffer = await refreshRgb565Cache(entry, TV_RGB565_CAPTURE_TIMEOUT_MS);
        return sendRgb565Response(rgb565Buffer, 'MISS');
    } catch (err) {
        console.error('[FFMPEG TV RGB565]', err.message);
        if (entry.buffer && entry.buffer.length === width * height * 2) {
            return sendRgb565Response(entry.buffer, 'STALE');
        }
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
        ...buildCommonInputArgs(streamUrl, { reconnect: true }),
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
        try { ff.kill('SIGKILL'); } catch (_e) {}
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
