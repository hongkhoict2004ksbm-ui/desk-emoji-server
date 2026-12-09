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
const TV_CAPTURE_TIMEOUT_MS = Number.parseInt(process.env.TV_CAPTURE_TIMEOUT_MS || '18000', 10) || 18000;
const TV_RGB565_CACHE_TTL_MS = Number.parseInt(process.env.TV_RGB565_CACHE_TTL_MS || '1500', 10) || 1500;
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

function buildProbeInputArgs(streamUrl, { reconnect = false } = {}) {
    const args = [
        '-nostdin',
        '-loglevel', 'error',
        '-analyzeduration', '4000000',
        '-probesize', '4000000',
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

    args.push('-rw_timeout', '12000000', '-i', streamUrl);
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
            ...buildProbeInputArgs(streamUrl, { reconnect: false }),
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
            ...buildProbeInputArgs(streamUrl, { reconnect: false }),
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
    const cacheKey = `${streamUrl}|${width}|${height}`;
    const now = Date.now();
    const cached = tvRgb565Cache.get(cacheKey);
    if (cached && (now - cached.ts) <= TV_RGB565_CACHE_TTL_MS) {
        return cached.buffer;
    }

    if (tvRgb565InFlight.has(cacheKey)) {
        return tvRgb565InFlight.get(cacheKey);
    }

    const promise = captureTvRgb565FrameRaw(streamUrl, {
        width,
        height,
        timeoutMs: TV_CAPTURE_TIMEOUT_MS
    })
        .then((buf) => {
            tvRgb565Cache.set(cacheKey, { buffer: buf, ts: Date.now() });
            return buf;
        })
        .finally(() => {
            tvRgb565InFlight.delete(cacheKey);
        });

    tvRgb565InFlight.set(cacheKey, promise);
    return promise;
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
        const rgb565Buffer = await getCachedTvRgb565Frame(streamUrl, width, height);
        res.set({
            'Content-Type': 'application/octet-stream',
            'X-Frame-Width': String(width),
            'X-Frame-Height': String(height),
            'X-Pixel-Format': 'RGB565LE',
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
        ...buildProbeInputArgs(streamUrl, { reconnect: true }),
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
