'use strict';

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
const TV_CAPTURE_TIMEOUT_MS = Number.parseInt(process.env.TV_CAPTURE_TIMEOUT_MS || '11000', 10) || 11000;
const TV_RGB565_CACHE_TTL_MS = Number.parseInt(process.env.TV_RGB565_CACHE_TTL_MS || '2500', 10) || 2500;
const TV_STALE_MAX_AGE_MS = Number.parseInt(process.env.TV_STALE_MAX_AGE_MS || '30000', 10) || 30000;
const TV_BG_FPS = Number.parseFloat(process.env.TV_BG_FPS || '1') || 1;
const TV_BG_IDLE_TIMEOUT_MS = Number.parseInt(process.env.TV_BG_IDLE_TIMEOUT_MS || '300000', 10) || 300000;
const TV_BG_RESTART_DELAY_MS = Number.parseInt(process.env.TV_BG_RESTART_DELAY_MS || '2500', 10) || 2500;
const TV_PROBE_US = Number.parseInt(process.env.TV_PROBE_US || '1500000', 10) || 1500000;
const TV_STREAM_HEARTBEAT_MS = Number.parseInt(process.env.TV_STREAM_HEARTBEAT_MS || '5000', 10);
const TV_STREAM_MAX_QUEUED_FRAMES = Number.parseInt(process.env.TV_STREAM_MAX_QUEUED_FRAMES || '2', 10) || 2;
const TV_AUDIO_RECONNECT_DELAY_MS = Number.parseInt(process.env.TV_AUDIO_RECONNECT_DELAY_MS || '1200', 10) || 1200;
const TV_AUDIO_MAX_RETRIES = Number.parseInt(process.env.TV_AUDIO_MAX_RETRIES || '25', 10) || 25;
const TV_USER_AGENT =
    process.env.TV_USER_AGENT ||
    'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36';
// Có thể truyền nhiều header cách nhau bằng \r\n qua biến môi trường TV_EXTRA_HEADERS
const TV_EXTRA_HEADERS = (process.env.TV_EXTRA_HEADERS || '').replace(/\\r\\n/g, '\r\n').trim();

const app = express();
app.post('/api/camera/frame', express.raw({ type: 'image/jpeg', limit: '128kb' }), (req, res) => {
    const frame = req.body;
    if (!Buffer.isBuffer(frame) || frame.length < 4 || frame[0] !== 0xff || frame[1] !== 0xd8 ||
        frame[frame.length - 2] !== 0xff || frame[frame.length - 1] !== 0xd9) {
        return res.status(400).json({ error: 'Ảnh JPEG không hợp lệ' });
    }
    if (cameraStreamingEnabled) broadcastToUi(frame, true);
    return res.sendStatus(200);
});
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

const server = http.createServer(app);
const wssRobot = new WebSocketServer({ noServer: true });
const wssCamera = new WebSocketServer({ noServer: true, maxPayload: 128 * 1024, perMessageDeflate: false });
const wssUi = new WebSocketServer({ noServer: true });

let robotSocket = null;
let rpcIdCounter = 1;
let cameraStreamingEnabled = true;
let currentTvState = {
    playing: false,
    channel: '',
    url: ''
};

// Trên cấu hình yếu (0.1 CPU / 512 MB RAM), chỉ giữ tối đa 1 worker RGB565 để tránh chạy chồng ffmpeg
const tvRgb565Workers = new Map();

function isValidHttpUrl(rawUrl) {
    return /^https?:\/\//i.test(String(rawUrl || '').trim());
}

function getClientIp(req) {
    const xff = req?.headers?.['x-forwarded-for'];
    if (typeof xff === 'string' && xff.trim()) {
        return xff.split(',')[0].trim();
    }
    return req?.socket?.remoteAddress || 'unknown';
}

function touchActiveRgb565Workers() {
    const now = Date.now();
    for (const worker of tvRgb565Workers.values()) {
        if (!worker.stopped) {
            worker.lastAccessTs = now;
        }
    }
}

function clampInt(val, min, max, fallback) {
    const num = Number.parseInt(val, 10);
    if (Number.isNaN(num)) return fallback;
    return Math.min(max, Math.max(min, num));
}

function clampFps(val, fallback = 1) {
    const num = Number.parseFloat(val);
    if (Number.isNaN(num) || num <= 0) return fallback;
    return Math.min(3, Math.max(0.5, num));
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

function appendBoundedError(prevErr, rawMsg, maxLen = 300) {
    const clean = String(rawMsg || '').trim();
    if (!clean) return prevErr;
    const clipped = clean.length > maxLen ? clean.slice(-maxLen) : clean;
    return new Error(clipped);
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
        probeUs = 1500000,
        rwTimeoutUs = 10000000
    } = {}
) {
    const args = [
        '-nostdin',
        '-loglevel', 'error',
        '-threads', '1',
        '-analyzeduration', String(probeUs),
        '-probesize', String(probeUs),
        '-fflags', '+genpts+discardcorrupt',
        '-err_detect', 'ignore_err',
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
                if (client.bufferedAmount === 0) {
                    client.send(data, { binary: true });
                }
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
    return `${base}/api/tv-rgb565-stream?url=${encodeURIComponent(trimmed)}&w=${width}&h=${height}`;
}

function sendTvControlToRobot({ action = 'play', channel = '', url = '', req = null } = {}) {
    const isStop = action === 'stop';
    currentTvState = isStop
        ? { playing: false, channel: '', url: '' }
        : { playing: true, channel: String(channel || ''), url: String(url || '') };

    if (isStop) {
        for (const key of Array.from(tvRgb565Workers.keys())) {
            stopBackgroundWorker(key);
        }
    }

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

function captureTvJpegFrame(streamUrl, { width = TV_FRAME_W, height = TV_FRAME_H, quality = 7, timeoutMs = TV_CAPTURE_TIMEOUT_MS } = {}) {
    return new Promise((resolve, reject) => {
        const args = [
            ...buildProbeInputArgs(streamUrl, {
                reconnect: false,
                probeUs: TV_PROBE_US,
                rwTimeoutUs: Math.max(4000000, (timeoutMs - 1500) * 1000)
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
            if (stderr.length < 1024) {
                stderr += chunk.toString('utf8');
            }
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

function stopBackgroundWorker(cacheKey) {
    const worker = tvRgb565Workers.get(cacheKey);
    if (!worker) return;
    worker.stopped = true;
    if (worker.restartTimer) {
        clearTimeout(worker.restartTimer);
        worker.restartTimer = null;
    }
    if (worker.idleTimer) {
        clearInterval(worker.idleTimer);
        worker.idleTimer = null;
    }
    safeKillProcess(worker.proc, 'SIGKILL');
    worker.proc = null;
    worker.partialBuf = Buffer.alloc(0);
    worker.latestBuffer = null;
    if (worker.subscribers && worker.subscribers.size > 0) {
        for (const closeFn of Array.from(worker.subscribers)) {
            try {
                closeFn();
            } catch (_err) {
                // Bỏ qua lỗi khi đóng stream cũ
            }
        }
        worker.subscribers.clear();
    }
    if (worker.waiters.length > 0) {
        const pending = worker.waiters.splice(0, worker.waiters.length);
        for (const w of pending) {
            clearTimeout(w.timer);
            w.reject(new Error('worker stopped'));
        }
    }
    tvRgb565Workers.delete(cacheKey);
}

function stopOtherBackgroundWorkers(keepKey) {
    for (const key of Array.from(tvRgb565Workers.keys())) {
        if (key !== keepKey) {
            stopBackgroundWorker(key);
        }
    }
}

function startBackgroundFfmpegProcess(worker) {
    if (worker.stopped || worker.proc) return;

    const fps = clampFps(TV_BG_FPS, 1);
    const args = [
        ...buildProbeInputArgs(worker.streamUrl, {
            reconnect: true,
            probeUs: TV_PROBE_US,
            rwTimeoutUs: 12000000
        }),
        '-an',
        '-vf', `fps=${fps},scale=${worker.width}:${worker.height}:force_original_aspect_ratio=decrease,pad=${worker.width}:${worker.height}:(ow-iw)/2:(oh-ih)/2:black`,
        '-threads', '1',
        '-pix_fmt', 'rgb565le',
        '-f', 'rawvideo',
        'pipe:1'
    ];

    const ff = spawn(FFMPEG_BIN, args, { stdio: ['ignore', 'pipe', 'pipe'] });
    worker.proc = ff;
    worker.partialBuf = Buffer.alloc(0);

    ff.stdout.on('data', (chunk) => {
        if (worker.stopped) return;
        worker.lastDataTs = Date.now();
        worker.lastError = null;

        worker.partialBuf = worker.partialBuf.length > 0
            ? Buffer.concat([worker.partialBuf, chunk])
            : chunk;

        while (worker.partialBuf.length >= worker.expectedBytes) {
            const frame = Buffer.from(worker.partialBuf.subarray(0, worker.expectedBytes));
            worker.partialBuf = worker.partialBuf.subarray(worker.expectedBytes);
            const now = Date.now();
            worker.latestBuffer = frame;
            worker.latestTs = now;
            worker.frameCount += 1;

            if (worker.waiters.length > 0) {
                const pending = worker.waiters.splice(0, worker.waiters.length);
                for (const w of pending) {
                    clearTimeout(w.timer);
                    w.resolve({ buffer: frame, stale: false });
                }
            }
        }
    });

    ff.stderr.on('data', (chunk) => {
        const msg = chunk.toString('utf8').trim();
        if (msg) {
            worker.lastError = appendBoundedError(worker.lastError, msg);
            if (worker.frameCount === 0 || worker.frameCount % 15 === 0) {
                console.error(`[FFMPEG BG RGB565 ${worker.cacheKey}]`, msg.slice(-240));
            }
        }
    });

    ff.on('error', (err) => {
        worker.lastError = appendBoundedError(worker.lastError, err.message);
        console.error(`[FFMPEG BG RGB565 ${worker.cacheKey}] Spawn error:`, err.message);
    });

    ff.on('close', (code) => {
        worker.proc = null;
        worker.partialBuf = Buffer.alloc(0);
        if (worker.stopped) return;

        if (!worker.lastError) {
            worker.lastError = new Error(`ffmpeg background exited with code ${code}`);
        }
        console.warn(`[FFMPEG BG RGB565 ${worker.cacheKey}] Exited (${code}), restarting in ${TV_BG_RESTART_DELAY_MS}ms`);

        if (!worker.restartTimer) {
            worker.restartTimer = setTimeout(() => {
                worker.restartTimer = null;
                const isStillActive = currentTvState.playing || (Date.now() - worker.lastAccessTs) <= TV_BG_IDLE_TIMEOUT_MS;
                if (!worker.stopped && isStillActive) {
                    startBackgroundFfmpegProcess(worker);
                } else {
                    stopBackgroundWorker(worker.cacheKey);
                }
            }, TV_BG_RESTART_DELAY_MS);
        }
    });
}

function getOrCreateBackgroundWorker(streamUrl, width, height) {
    const cacheKey = `${streamUrl}|${width}|${height}`;
    stopOtherBackgroundWorkers(cacheKey);

    let worker = tvRgb565Workers.get(cacheKey);
    if (!worker) {
        worker = {
            cacheKey,
            streamUrl,
            width,
            height,
            expectedBytes: width * height * 2,
            proc: null,
            partialBuf: Buffer.alloc(0),
            latestBuffer: null,
            latestTs: 0,
            lastDataTs: 0,
            lastAccessTs: Date.now(),
            frameCount: 0,
            lastError: null,
            stopped: false,
            restartTimer: null,
            idleTimer: null,
            waiters: [],
            subscribers: new Set()
        };

        worker.idleTimer = setInterval(() => {
            if (currentTvState.playing && currentTvState.url === streamUrl) {
                worker.lastAccessTs = Date.now();
                return;
            }
            if (Date.now() - worker.lastAccessTs > TV_BG_IDLE_TIMEOUT_MS) {
                console.log(`[FFMPEG BG RGB565 ${cacheKey}] Idle timeout, stopping worker`);
                stopBackgroundWorker(cacheKey);
            }
        }, 10000);

        tvRgb565Workers.set(cacheKey, worker);
    }

    worker.lastAccessTs = Date.now();
    if (!worker.proc && !worker.restartTimer && !worker.stopped) {
        startBackgroundFfmpegProcess(worker);
    }
    return worker;
}

function waitForFirstFrame(worker, timeoutMs = TV_CAPTURE_TIMEOUT_MS) {
    return new Promise((resolve, reject) => {
        const timer = setTimeout(() => {
            const idx = worker.waiters.findIndex((item) => item.resolve === resolve);
            if (idx !== -1) {
                worker.waiters.splice(idx, 1);
            }
            reject(worker.lastError || new Error('ffmpeg background first frame timeout'));
        }, timeoutMs);

        worker.waiters.push({
            timer,
            resolve: (payload) => {
                clearTimeout(timer);
                resolve(payload);
            },
            reject: (err) => {
                clearTimeout(timer);
                reject(err);
            }
        });
    });
}

async function getCachedTvRgb565Frame(streamUrl, width, height) {
    const worker = getOrCreateBackgroundWorker(streamUrl, width, height);
    const now = Date.now();

    if (worker.latestBuffer && (now - worker.latestTs) <= TV_RGB565_CACHE_TTL_MS) {
        return { buffer: worker.latestBuffer, stale: false };
    }

    if (worker.latestBuffer && (now - worker.latestTs) <= TV_STALE_MAX_AGE_MS && worker.proc) {
        return { buffer: worker.latestBuffer, stale: true, error: worker.lastError };
    }

    try {
        return await waitForFirstFrame(worker, TV_CAPTURE_TIMEOUT_MS);
    } catch (err) {
        if (worker.latestBuffer && (Date.now() - worker.latestTs) <= TV_STALE_MAX_AGE_MS) {
            return { buffer: worker.latestBuffer, stale: true, error: err };
        }
        throw err;
    }
}

function writeRgb565StreamPacket(res, streamStartTs, frameBuffer, tsMs) {
    const ptsMs = Math.max(0, (tsMs || Date.now()) - streamStartTs) >>> 0;
    const header = Buffer.allocUnsafe(8);
    header.writeUInt32LE(ptsMs, 0);
    header.writeUInt32LE(frameBuffer.length, 4);
    res.write(header);
    res.write(frameBuffer);
}

app.get('/api/tv-frame', async (req, res) => {
    const streamUrl = String(req.query.url || '').trim();
    if (!isValidHttpUrl(streamUrl)) {
        return res.status(400).json({ ok: false, error: 'URL stream không hợp lệ' });
    }

    const width = clampInt(req.query.w, 64, 240, TV_FRAME_W);
    const height = clampInt(req.query.h, 64, 240, TV_FRAME_H);
    const quality = clampInt(req.query.q, 2, 15, 7);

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

app.get('/api/tv-rgb565-stream', (req, res) => {
    const streamUrl = String(req.query.url || '').trim();
    if (!isValidHttpUrl(streamUrl)) {
        return res.status(400).json({ ok: false, error: 'URL stream không hợp lệ' });
    }

    const width = clampInt(req.query.w, 64, 240, TV_FRAME_W);
    const height = clampInt(req.query.h, 64, 240, TV_FRAME_H);
    const worker = getOrCreateBackgroundWorker(streamUrl, width, height);

    res.writeHead(200, {
        'Content-Type': 'application/octet-stream',
        'X-Frame-Width': String(width),
        'X-Frame-Height': String(height),
        'X-Pixel-Format': 'RGB565LE',
        'Cache-Control': 'no-cache, no-store',
        'Connection': 'keep-alive'
    });

    req.socket?.setNoDelay?.(true);
    req.socket?.setKeepAlive?.(true, 10000);

    let closed = false;
    let lastSentSeq = -1;
    let lastWriteTs = Date.now();
    const streamStartTs = Date.now();
    const fps = clampFps(TV_BG_FPS, 1);
    const intervalMs = Math.max(120, Math.round(1000 / fps));
    const maxQueuedBytes = (worker.expectedBytes + 8) * Math.max(1, TV_STREAM_MAX_QUEUED_FRAMES);

    const pushLatest = () => {
        if (closed || res.writableEnded || res.destroyed) return;
        const now = Date.now();

        if (!worker.latestBuffer) {
            if (TV_STREAM_HEARTBEAT_MS > 0 &&
                now - lastWriteTs >= TV_STREAM_HEARTBEAT_MS &&
                res.writableLength === 0) {
                const hb = Buffer.allocUnsafe(8);
                hb.writeUInt32LE(Math.max(0, now - streamStartTs) >>> 0, 0);
                hb.writeUInt32LE(0, 4);
                res.write(hb);
                lastWriteTs = now;
            }
            return;
        }

        if (worker.frameCount === lastSentSeq) return;
        if (res.writableLength > maxQueuedBytes) return;

        const frameSeq = worker.frameCount;
        const frameBuf = worker.latestBuffer;
        const frameTs = worker.latestTs;

        lastSentSeq = frameSeq;
        writeRgb565StreamPacket(res, streamStartTs, frameBuf, frameTs);
        lastWriteTs = now;
    };

    const cleanup = () => {
        if (closed) return;
        closed = true;
        clearInterval(timer);
        worker.subscribers?.delete(forceClose);
    };

    const forceClose = () => {
        cleanup();
        if (!res.writableEnded && !res.destroyed) {
            res.end();
        }
    };

    worker.subscribers?.add(forceClose);

    const timer = setInterval(() => {
        if (closed || tvRgb565Workers.get(worker.cacheKey) !== worker || worker.stopped) {
            forceClose();
            return;
        }
        worker.lastAccessTs = Date.now();
        pushLatest();
    }, intervalMs);

    req.on('close', cleanup);
    req.on('aborted', cleanup);
    res.on('error', cleanup);

    pushLatest();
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

    req.socket?.setNoDelay?.(true);
    req.socket?.setKeepAlive?.(true, 10000);

    let closed = false;
    let activeProc = null;
    let retryTimer = null;
    let retries = 0;

    const cleanup = () => {
        if (closed) return;
        closed = true;
        if (retryTimer) {
            clearTimeout(retryTimer);
            retryTimer = null;
        }
        safeKillProcess(activeProc, 'SIGKILL');
        activeProc = null;
    };

    req.on('close', cleanup);
    req.on('aborted', cleanup);
    res.on('error', cleanup);

    const startAudioSegment = () => {
        if (closed || res.writableEnded || res.destroyed) return;

        const args = [
            ...buildProbeInputArgs(streamUrl, {
                reconnect: true,
                probeUs: 2000000,
                rwTimeoutUs: 12000000
            }),
            '-vn',
            '-ac', '1',
            '-ar', '24000',
            '-b:a', '64k',
            '-threads', '1',
            '-f', 'mp3',
            'pipe:1'
        ];

        const ff = spawn(FFMPEG_BIN, args, { stdio: ['ignore', 'pipe', 'pipe'] });
        activeProc = ff;
        let receivedBytes = 0;

        ff.stdout.on('data', (chunk) => {
            if (closed || res.writableEnded || res.destroyed) return;
            receivedBytes += chunk.length;
            retries = 0;
            touchActiveRgb565Workers();
            res.write(chunk);
        });

        ff.stderr.on('data', (chunk) => {
            console.error('[FFMPEG TV]', chunk.toString('utf8').trim().slice(-240));
        });

        ff.on('error', (err) => {
            console.error('[FFMPEG TV] Không khởi chạy được ffmpeg:', err.message);
        });

        ff.on('close', (code) => {
            if (activeProc === ff) {
                activeProc = null;
            }
            if (closed || res.writableEnded || res.destroyed) return;

            if (retries >= TV_AUDIO_MAX_RETRIES) {
                console.warn(`[FFMPEG TV] Hết số lần reconnect (${TV_AUDIO_MAX_RETRIES}), đóng audio stream`);
                res.end();
                return;
            }

            retries += 1;
            const delay = receivedBytes > 0 ? TV_AUDIO_RECONNECT_DELAY_MS : Math.min(5000, TV_AUDIO_RECONNECT_DELAY_MS * retries);
            console.warn(`[FFMPEG TV] Audio kết thúc (code=${code}, bytes=${receivedBytes}), reconnect lần ${retries} sau ${delay}ms`);
            retryTimer = setTimeout(startAudioSegment, delay);
        });
    };

    startAudioSegment();
});

app.get('/api/status', (_req, res) => {
    res.json({
        robotConnected: Boolean(robotSocket && robotSocket.readyState === WebSocket.OPEN),
        cameraEnabled: cameraStreamingEnabled,
        tvState: currentTvState,
        rgb565Workers: tvRgb565Workers.size,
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

    if (cleanPath === '/ws-camera') {
        wssCamera.handleUpgrade(request, socket, head, (ws) => {
            wssCamera.emit('connection', ws, request);
        });
    } else if (cleanPath === '/ws-robot') {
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

wssCamera.on('connection', (ws) => {
    console.log('[CAMERA] Kết nối');
    ws.on('error', (err) => console.warn('[CAMERA]', err.message));
    ws.on('message', (data, isBinary) => {
        if (!cameraStreamingEnabled || !isBinary || data.length < 4 ||
            data[0] !== 0xff || data[1] !== 0xd8) return;
        broadcastToUi(data, true);
    });
    ws.on('close', () => console.log('[CAMERA] Ngắt kết nối'));
});

wssRobot.on('connection', (ws, req) => {
    const ip = getClientIp(req);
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

function shutdown(signal) {
    console.log(`[SERVER] Nhận ${signal}, đang dừng worker RGB565...`);
    for (const key of Array.from(tvRgb565Workers.keys())) {
        stopBackgroundWorker(key);
    }
    process.exit(0);
}

process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));

server.listen(PORT, '0.0.0.0', () => {
    console.log(`Server đang chạy tại http://localhost:${PORT}`);
    console.log(`- Endpoint cho ESP32-S3 : ws://<IP_MAY_CHU>:${PORT}/ws-robot`);
    console.log(`- Endpoint cho Web UI   : ws://<IP_MAY_CHU>:${PORT}/ws-ui`);
});
