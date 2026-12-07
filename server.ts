import express from 'express';
import type { Request, Response } from 'express';
import http from 'http';
import https from 'https';
import net from 'net';
import tls from 'tls';
import path from 'path';
import fs from 'fs';
import { PassThrough, Readable } from 'stream';
import { spawn } from 'child_process';
import type { ChildProcess } from 'child_process';
import zlib from 'zlib';
import os from 'os';
import dotenv from 'dotenv';

function resolveMediaBinary(binName: 'ffmpeg' | 'ffprobe'): string {
  const envVar = binName === 'ffmpeg' ? process.env.FFMPEG_PATH : process.env.FFPROBE_PATH;
  if (envVar && fs.existsSync(envVar)) return envVar;

  const isWin = process.platform === 'win32';
  const exe = isWin ? `${binName}.exe` : binName;
  const cwd = process.cwd();
  const resPath = (process as unknown as { resourcesPath?: string }).resourcesPath;

  const candidates: string[] = [
    path.resolve(cwd, exe),
    path.resolve(cwd, 'bin', exe),
    path.resolve(cwd, '..', exe),
    path.resolve(cwd, '..', 'bin', exe),
    path.resolve(cwd, 'desktop', 'windows', exe),
    path.resolve(cwd, 'desktop', 'windows', 'bin', exe),
  ];

  if (resPath) {
    candidates.push(
      path.resolve(resPath, 'bin', exe),
      path.resolve(resPath, 'app', exe),
      path.resolve(resPath, 'app', 'bin', exe),
      path.resolve(resPath, 'app.asar.unpacked', 'bin', exe)
    );
  }

  // Check npm static packages (ffmpeg-static / ffprobe-static) across dev & ASAR unpacked
  const probeRoots = [cwd, ...(resPath ? [path.join(resPath, 'app'), path.join(resPath, 'app.asar.unpacked')] : [])];
  for (const root of probeRoots) {
    if (binName === 'ffmpeg') {
      candidates.push(path.resolve(root, 'node_modules', 'ffmpeg-static', exe));
    } else {
      const arch = process.arch === 'arm64' ? 'arm64' : process.arch === 'ia32' ? 'ia32' : 'x64';
      const plat = isWin ? 'win32' : process.platform === 'darwin' ? 'darwin' : 'linux';
      candidates.push(
        path.resolve(root, 'node_modules', 'ffprobe-static', 'bin', plat, arch, exe),
        path.resolve(root, 'node_modules', 'ffprobe-static', exe)
      );
    }
  }

  for (const rawCandidate of candidates) {
    const unpacked = rawCandidate.replace(/\.asar([\\/])/i, '.asar.unpacked$1');
    if (unpacked !== rawCandidate && fs.existsSync(unpacked)) return unpacked;
    if (fs.existsSync(rawCandidate)) return rawCandidate;
  }

  return binName;
}

interface ActiveStreamEntry {
  sid: string;
  abortFn: () => void;
  streamUrl: string;
  channelKey: string;
  isExclusive: boolean;
  isContinuousLive: boolean;
}

const activeSessionEntries = new Map<string, Set<ActiveStreamEntry>>();
let activeExclusiveEntries = new Set<ActiveStreamEntry>();
let activeExclusiveUrl = '';
let activeExclusiveChannelKey = '';
let lastExclusiveAbortAt = 0;

function registerActiveSessionStream(
  sid: string,
  abortFn: () => void,
  isExclusive = false,
  streamUrl = '',
  isContinuousLive = false,
  channelKey = ''
): { waitMs: number; entry: ActiveStreamEntry } {
  let killedDifferentOrLive = false;
  const effectiveKey = channelKey || streamUrl;
  const isSameChannel = Boolean(
    effectiveKey &&
      (activeExclusiveChannelKey === effectiveKey || activeExclusiveUrl === streamUrl)
  );

  const sessionSet = activeSessionEntries.get(sid) || new Set<ActiveStreamEntry>();
  for (const prev of Array.from(sessionSet)) {
    const prevKey = prev.channelKey || prev.streamUrl;
    const isDiffChannel = !effectiveKey || prevKey !== effectiveKey;
    const shouldKillPrev =
      isExclusive &&
      (isDiffChannel || isContinuousLive || prev.isContinuousLive);
    if (shouldKillPrev) {
      killedDifferentOrLive = true;
      sessionSet.delete(prev);
      activeExclusiveEntries.delete(prev);
      try {
        prev.abortFn();
      } catch {
        // ignore
      }
    }
  }

  if (isExclusive) {
    for (const prevExcl of Array.from(activeExclusiveEntries)) {
      const prevKey = prevExcl.channelKey || prevExcl.streamUrl;
      const isDiffChannel = !effectiveKey || prevKey !== effectiveKey;
      const shouldKillExcl = isDiffChannel || isContinuousLive || prevExcl.isContinuousLive;
      if (shouldKillExcl) {
        killedDifferentOrLive = true;
        activeExclusiveEntries.delete(prevExcl);
        activeSessionEntries.get(prevExcl.sid)?.delete(prevExcl);
        try {
          prevExcl.abortFn();
        } catch {
          // ignore
        }
      }
    }
  }

  const entry: ActiveStreamEntry = {
    sid,
    abortFn,
    streamUrl,
    channelKey: effectiveKey,
    isExclusive,
    isContinuousLive,
  };
  sessionSet.add(entry);
  activeSessionEntries.set(sid, sessionSet);

  if (isExclusive) {
    if (killedDifferentOrLive || !isSameChannel) {
      if (activeExclusiveChannelKey && !isSameChannel) {
        lastExclusiveAbortAt = Date.now();
      }
    }
    if (killedDifferentOrLive) {
      lastExclusiveAbortAt = Date.now();
    }
    activeExclusiveEntries.add(entry);
    activeExclusiveUrl = streamUrl;
    activeExclusiveChannelKey = effectiveKey;

    if (!isSameChannel) {
      const elapsed = Date.now() - lastExclusiveAbortAt;
      if (lastExclusiveAbortAt > 0 && elapsed < 40) {
        return { waitMs: 40 - elapsed, entry };
      }
    } else if (killedDifferentOrLive && isContinuousLive) {
      return { waitMs: 50, entry };
    }
    return { waitMs: 0, entry };
  }

  return { waitMs: 0, entry };
}

function clearActiveSessionStream(
  entry: ActiveStreamEntry | null,
  wasAborted = true
) {
  if (!entry) return;
  const sessionSet = activeSessionEntries.get(entry.sid);
  if (sessionSet) {
    sessionSet.delete(entry);
    if (sessionSet.size === 0) {
      activeSessionEntries.delete(entry.sid);
    }
  }
  const wasExcl = activeExclusiveEntries.has(entry);
  if (wasExcl) {
    activeExclusiveEntries.delete(entry);
  }
  if (
    wasAborted &&
    (wasExcl || entry.isExclusive || entry.isContinuousLive || (entry.channelKey && entry.channelKey === activeExclusiveChannelKey))
  ) {
    lastExclusiveAbortAt = Date.now();
  }
}

dotenv.config();

const PORT = Number(process.env.PORT) || 3000;
const HOST = '0.0.0.0';

function isSafePublicUrl(rawUrl: string): URL | null {
  try {
    const parsed = new URL(rawUrl);
    if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
      return null;
    }
    const host = parsed.hostname.toLowerCase();
    if (
      host === 'localhost' ||
      host === '127.0.0.1' ||
      host === '0.0.0.0' ||
      host === '::1' ||
      host.endsWith('.local') ||
      host.startsWith('169.254.') ||
      host.startsWith('10.') ||
      host.startsWith('192.168.') ||
      /^172\.(1[6-9]|2\d|3[01])\./.test(host)
    ) {
      return null;
    }
    return parsed;
  } catch {
    return null;
  }
}

type ServerVpnProtocol = 'http' | 'https' | 'socks5';

interface ServerVpnProxyConfig {
  enabled: boolean;
  protocol: ServerVpnProtocol;
  host: string;
  port: number;
  username: string;
  password: string;
}

let globalVpnProxyConfig: ServerVpnProxyConfig = {
  enabled: false,
  protocol: 'http',
  host: '',
  port: 8080,
  username: '',
  password: '',
};

function isSafeProxyHost(rawHost: string): boolean {
  const host = rawHost.trim().toLowerCase().replace(/^\[|\]$/g, '');
  if (!host || host.length > 253) return false;
  if (/[\s/@:\\\r\n\0]/.test(host) && !net.isIPv6(host)) return false;
  if (/[\s/@\\\r\n\0]/.test(host)) return false;
  if (
    host === 'localhost' ||
    host === '127.0.0.1' ||
    host === '0.0.0.0' ||
    host === '::1' ||
    host === '::' ||
    host.endsWith('.local') ||
    host.endsWith('.internal') ||
    host.startsWith('127.') ||
    host.startsWith('169.254.') ||
    host.startsWith('10.') ||
    host.startsWith('192.168.') ||
    /^172\.(1[6-9]|2\d|3[01])\./.test(host) ||
    /^fe80:/i.test(host) ||
    /^fc|^fd/i.test(host)
  ) {
    return false;
  }
  if (net.isIP(host)) return true;
  return /^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)+$/.test(
    host
  );
}

function getPublicVpnConfigSummary() {
  return {
    enabled: globalVpnProxyConfig.enabled,
    protocol: globalVpnProxyConfig.protocol,
    host: globalVpnProxyConfig.host,
    port: globalVpnProxyConfig.port ? String(globalVpnProxyConfig.port) : '',
    username: globalVpnProxyConfig.username,
    hasPassword: globalVpnProxyConfig.password.length > 0,
  };
}

function validateVpnProxyPayload(
  body: any,
  fallbackExisting?: ServerVpnProxyConfig
): { ok: true; config: ServerVpnProxyConfig } | { ok: false; error: string } {
  const enabled = Boolean(body?.enabled);
  const rawProto = String(body?.protocol || 'http').trim().toLowerCase();
  const protocol: ServerVpnProtocol =
    rawProto === 'https' || rawProto === 'socks5' ? rawProto : 'http';
  const host = String(body?.host || '').trim();
  const portNum = Number(String(body?.port || '').trim());
  const username = String(body?.username || '').trim();
  const keepExistingPassword = Boolean(body?.keepExistingPassword);
  const rawPassword = typeof body?.password === 'string' ? body.password : '';
  const password =
    rawPassword.length > 0
      ? rawPassword
      : keepExistingPassword && fallbackExisting
      ? fallbackExisting.password
      : '';

  if (/[\r\n\0]/.test(username) || /[\r\n\0]/.test(password)) {
    return { ok: false, error: 'Proxy credentials contain invalid characters.' };
  }
  if (username.length > 256 || password.length > 256) {
    return { ok: false, error: 'Proxy credentials are too long.' };
  }

  if (!enabled && !host) {
    return {
      ok: true,
      config: {
        enabled: false,
        protocol,
        host: '',
        port: Number.isInteger(portNum) && portNum >= 1 && portNum <= 65535 ? portNum : 8080,
        username: '',
        password: '',
      },
    };
  }

  if (!isSafeProxyHost(host)) {
    return {
      ok: false,
      error: 'Please enter a valid public VPN proxy host (domain or public IP).',
    };
  }
  if (!Number.isInteger(portNum) || portNum < 1 || portNum > 65535) {
    return { ok: false, error: 'Proxy port must be a number between 1 and 65535.' };
  }

  return {
    ok: true,
    config: {
      enabled,
      protocol,
      host,
      port: portNum,
      username,
      password,
    },
  };
}

function buildProxyAuthHeader(proxy: ServerVpnProxyConfig): string | undefined {
  if (!proxy.username && !proxy.password) return undefined;
  const encoded = Buffer.from(`${proxy.username}:${proxy.password}`, 'utf8').toString('base64');
  return `Basic ${encoded}`;
}

function buildProxyEnvForMediaTools(): NodeJS.ProcessEnv {
  const cfg = globalVpnProxyConfig;
  if (!cfg.enabled || !cfg.host || !cfg.port) {
    return process.env;
  }
  if (cfg.protocol !== 'http' && cfg.protocol !== 'https') {
    return process.env;
  }
  const auth =
    cfg.username || cfg.password
      ? `${encodeURIComponent(cfg.username)}:${encodeURIComponent(cfg.password)}@`
      : '';
  const hostFmt = net.isIPv6(cfg.host) ? `[${cfg.host}]` : cfg.host;
  const proxyUrl = `${cfg.protocol}://${auth}${hostFmt}:${cfg.port}`;
  return {
    ...process.env,
    http_proxy: proxyUrl,
    https_proxy: proxyUrl,
    HTTP_PROXY: proxyUrl,
    HTTPS_PROXY: proxyUrl,
    no_proxy: '127.0.0.1,localhost',
    NO_PROXY: '127.0.0.1,localhost',
  };
}

function openSocks5Tunnel(
  proxy: ServerVpnProxyConfig,
  targetHost: string,
  targetPort: number,
  timeoutMs: number,
  signal: AbortSignal
): Promise<net.Socket> {
  return new Promise((resolve, reject) => {
    if (signal.aborted) {
      reject(Object.assign(new Error('Aborted'), { name: 'AbortError' }));
      return;
    }

    const socket = net.connect({ host: proxy.host, port: proxy.port });
    let settled = false;
    let stage: 'greeting' | 'auth' | 'connect' = 'greeting';
    let buf = Buffer.alloc(0);

    const cleanup = () => {
      clearTimeout(timer);
      signal.removeEventListener('abort', onAbort);
      socket.removeListener('data', onData);
      socket.removeListener('error', onError);
      socket.removeListener('close', onClose);
    };

    const fail = (err: Error) => {
      if (settled) return;
      settled = true;
      cleanup();
      socket.destroy();
      reject(err);
    };

    const onAbort = () => fail(Object.assign(new Error('Aborted'), { name: 'AbortError' }));
    const onError = (err: Error) => fail(err);
    const onClose = () => fail(new Error('SOCKS5 proxy closed connection unexpectedly.'));

    const timer = setTimeout(() => {
      fail(Object.assign(new Error('VPN SOCKS5 proxy timed out.'), { name: 'TimeoutError' }));
    }, timeoutMs);

    const sendConnectRequest = () => {
      stage = 'connect';
      const hostBuf = Buffer.from(targetHost, 'utf8');
      if (hostBuf.length > 255) {
        fail(new Error('Target hostname too long for SOCKS5.'));
        return;
      }
      const reqBuf = Buffer.alloc(7 + hostBuf.length);
      reqBuf[0] = 0x05;
      reqBuf[1] = 0x01; // CONNECT
      reqBuf[2] = 0x00;
      reqBuf[3] = 0x03; // DOMAINNAME
      reqBuf[4] = hostBuf.length;
      hostBuf.copy(reqBuf, 5);
      reqBuf.writeUInt16BE(targetPort, 5 + hostBuf.length);
      socket.write(reqBuf);
    };

    const onData = (chunk: Buffer) => {
      buf = Buffer.concat([buf, chunk]);

      if (stage === 'greeting') {
        if (buf.length < 2) return;
        const ver = buf[0];
        const method = buf[1];
        buf = buf.subarray(2);
        if (ver !== 0x05) {
          fail(new Error('Invalid SOCKS5 proxy response.'));
          return;
        }
        if (method === 0x00) {
          sendConnectRequest();
          return;
        }
        if (method === 0x02) {
          const uBuf = Buffer.from(proxy.username, 'utf8');
          const pBuf = Buffer.from(proxy.password, 'utf8');
          if (uBuf.length > 255 || pBuf.length > 255) {
            fail(new Error('SOCKS5 credentials exceed 255 bytes.'));
            return;
          }
          stage = 'auth';
          const authBuf = Buffer.concat([
            Buffer.from([0x01, uBuf.length]),
            uBuf,
            Buffer.from([pBuf.length]),
            pBuf,
          ]);
          socket.write(authBuf);
          return;
        }
        fail(new Error('SOCKS5 proxy rejected authentication method.'));
        return;
      }

      if (stage === 'auth') {
        if (buf.length < 2) return;
        const authStatus = buf[1];
        buf = buf.subarray(2);
        if (authStatus !== 0x00) {
          fail(new Error('SOCKS5 proxy authentication failed. Check username or password.'));
          return;
        }
        sendConnectRequest();
        return;
      }

      if (stage === 'connect') {
        if (buf.length < 4) return;
        if (buf[0] !== 0x05) {
          fail(new Error('Invalid SOCKS5 connect reply.'));
          return;
        }
        if (buf[1] !== 0x00) {
          fail(new Error(`SOCKS5 proxy failed to connect (code ${buf[1]}).`));
          return;
        }
        const atyp = buf[3];
        let needed = 4;
        if (atyp === 0x01) {
          needed += 4 + 2;
        } else if (atyp === 0x04) {
          needed += 16 + 2;
        } else if (atyp === 0x03) {
          if (buf.length < 5) return;
          needed += 1 + buf[4] + 2;
        } else {
          fail(new Error('Unsupported SOCKS5 address type.'));
          return;
        }
        if (buf.length < needed) return;
        const extra = buf.subarray(needed);
        settled = true;
        cleanup();
        if (extra.length > 0) {
          socket.unshift(extra);
        }
        resolve(socket);
      }
    };

    signal.addEventListener('abort', onAbort, { once: true });
    socket.on('error', onError);
    socket.on('close', onClose);
    socket.on('data', onData);
    socket.once('connect', () => {
      const hasAuth = proxy.username.length > 0 || proxy.password.length > 0;
      socket.write(hasAuth ? Buffer.from([0x05, 0x02, 0x00, 0x02]) : Buffer.from([0x05, 0x01, 0x00]));
    });
  });
}

function openHttpConnectTunnel(
  proxy: ServerVpnProxyConfig,
  targetHost: string,
  targetPort: number,
  timeoutMs: number,
  signal: AbortSignal
): Promise<net.Socket> {
  return new Promise((resolve, reject) => {
    if (signal.aborted) {
      reject(Object.assign(new Error('Aborted'), { name: 'AbortError' }));
      return;
    }

    const proxyClient = proxy.protocol === 'https' ? https : http;
    const authority = `${targetHost}:${targetPort}`;
    const proxyAuth = buildProxyAuthHeader(proxy);
    let settled = false;

    const cleanup = () => {
      clearTimeout(timer);
      signal.removeEventListener('abort', onAbort);
    };

    const fail = (err: Error) => {
      if (settled) return;
      settled = true;
      cleanup();
      req.destroy();
      reject(err);
    };

    const onAbort = () => fail(Object.assign(new Error('Aborted'), { name: 'AbortError' }));

    const req = proxyClient.request({
      host: proxy.host,
      port: proxy.port,
      method: 'CONNECT',
      path: authority,
      agent: false,
      ...(proxy.protocol === 'https' ? { rejectUnauthorized: false } : {}),
      headers: {
        Host: authority,
        ...(proxyAuth ? { 'Proxy-Authorization': proxyAuth } : {}),
      },
    });

    const timer = setTimeout(() => {
      fail(Object.assign(new Error('VPN proxy connection timed out.'), { name: 'TimeoutError' }));
    }, timeoutMs);

    signal.addEventListener('abort', onAbort, { once: true });

    req.on('connect', (res, socket, head) => {
      if (settled) {
        socket.destroy();
        return;
      }
      if (res.statusCode !== 200) {
        socket.destroy();
        fail(
          new Error(
            res.statusCode === 407
              ? 'VPN proxy authentication failed (HTTP 407). Check username or password.'
              : `VPN proxy rejected tunnel (HTTP ${res.statusCode || 0}).`
          )
        );
        return;
      }
      settled = true;
      cleanup();
      if (head && head.length > 0) {
        socket.unshift(head);
      }
      resolve(socket);
    });

    req.on('error', (err) => fail(err));
    req.end();
  });
}

function normalizeServerUrl(serverUrl: string): string {
  let clean = serverUrl.trim().replace(/^["']+|["']+$/g, '');
  if (!/^https?:\/\//i.test(clean)) {
    clean = `http://${clean}`;
  }
  clean = clean.replace(/\/(player_api|get|panel_api|portal)\.php(?:\?.*)?$/i, '');
  clean = clean.replace(/\/stalker_portal(?:\/c)?\/?$/i, '');
  clean = clean.replace(/\/c\/?$/i, '');
  return clean.replace(/\/+$/, '');
}

const DEFAULT_HEADERS = {
  'User-Agent': 'IPTVSmartersPro/3.1.5 (Linux; Android 11) ExoPlayerLib/2.15.1',
  Accept: '*/*',
};

const FALLBACK_USER_AGENTS = [
  DEFAULT_HEADERS['User-Agent'],
  'TiviMate/4.7.0 (Linux; Android 12)',
  'VLC/3.0.20 LibVLC/3.0.20',
  'Dalvik/2.1.0 (Linux; U; Android 11; TV)',
  'Lavf/60.16.100',
  'OTTNavigator/1.6.7.4 (Linux; Android 11)',
  'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36',
];

const hostPreferredUaIndex = new Map<string, number>();

type XtreamLivePathStyle = 'live_ext' | 'root_noext' | 'root_ext' | 'live_noext';
const hostPreferredXtreamPathStyle = new Map<string, XtreamLivePathStyle>();

function isRetryableStreamStatus(status: number): boolean {
  return (
    status === 0 ||
    status === 400 ||
    status === 401 ||
    status === 403 ||
    status === 404 ||
    status === 405 ||
    status === 406 ||
    status === 429 ||
    status === 451 ||
    status === 500 ||
    status === 502 ||
    status === 503 ||
    status === 511 ||
    status === 513 ||
    status >= 520
  );
}

function normalizeSafeHttpStatus(status: number): number {
  if (!Number.isFinite(status) || status < 100 || status > 599) return 502;
  // Map non-standard IPTV CDN 5xx codes (e.g. 513, 520-530) to 502 so reverse proxies never rewrite them into HTML
  if (status >= 512) return 502;
  return status;
}

function buildXtreamLiveUrlCandidates(
  u: URL,
  expectM3u8: boolean
): Array<{ url: string; style?: XtreamLivePathStyle }> {
  const original = u.toString();
  const strippedC = original.replace(/\/c(\/(?:live|movie|series)\/)/i, '$1');
  const results: Array<{ url: string; style?: XtreamLivePathStyle }> = [];
  const seen = new Set<string>();
  const pushUnique = (url: string, style?: XtreamLivePathStyle) => {
    if (!url || seen.has(url)) return;
    seen.add(url);
    results.push({ url, style });
  };

  // Match standard Xtream Live URLs: /live/user/pass/id(.ext) or /user/pass/id(.ext)
  const xtreamLiveMatch = strippedC.match(
    /^(https?:\/\/[^/]+?)(?:\/live)?\/([^/?#]+)\/([^/?#]+)\/(\d+)(?:\.(m3u8|ts))?(\?.*)?$/i
  );

  if (xtreamLiveMatch) {
    const [, origin, user, pass, id, rawExt, qs = ''] = xtreamLiveMatch;
    const lowerUser = user.toLowerCase();
    if (lowerUser !== 'movie' && lowerUser !== 'series' && lowerUser !== 'timeshift') {
      const ext = (rawExt || (expectM3u8 ? 'm3u8' : 'ts')).toLowerCase();
      const mapByStyle: Record<XtreamLivePathStyle, string> = expectM3u8
        ? {
            live_ext: `${origin}/live/${user}/${pass}/${id}.m3u8${qs}`,
            root_ext: `${origin}/${user}/${pass}/${id}.m3u8${qs}`,
            live_noext: `${origin}/live/${user}/${pass}/${id}${qs}`,
            root_noext: `${origin}/${user}/${pass}/${id}${qs}`,
          }
        : {
            live_ext: `${origin}/live/${user}/${pass}/${id}.${ext}${qs}`,
            root_noext: `${origin}/${user}/${pass}/${id}${qs}`,
            root_ext: `${origin}/${user}/${pass}/${id}.${ext}${qs}`,
            live_noext: `${origin}/live/${user}/${pass}/${id}${qs}`,
          };

      const preferredStyle = hostPreferredXtreamPathStyle.get(u.hostname.toLowerCase());
      const defaultOrder: XtreamLivePathStyle[] = expectM3u8
        ? ['live_ext', 'root_ext', 'root_noext']
        : ['live_ext', 'root_noext', 'root_ext', 'live_noext'];
      const orderedStyles = preferredStyle
        ? [preferredStyle, ...defaultOrder.filter((s) => s !== preferredStyle)]
        : defaultOrder;

      for (const style of orderedStyles) {
        pushUnique(mapByStyle[style], style);
      }
      if (strippedC !== original) {
        pushUnique(original);
      }
      return results;
    }
  }

  pushUnique(original);
  if (strippedC !== original) {
    pushUnique(strippedC);
  }
  return results;
}

interface UpstreamHttpStreamResult {
  status: number;
  headers: http.IncomingHttpHeaders;
  finalUrl: string;
  stream: http.IncomingMessage;
}

function wrapDecompressedStream(
  stream: Readable,
  headers: http.IncomingHttpHeaders
): Readable {
  const encRaw = headers['content-encoding'];
  const enc = (Array.isArray(encRaw) ? encRaw.join(',') : encRaw || '').toLowerCase();
  if (enc.includes('gzip')) {
    const gunzip = zlib.createGunzip();
    stream.on('error', (err) => {
      if (!gunzip.destroyed) gunzip.destroy(err);
    });
    gunzip.on('close', () => {
      if (!stream.destroyed) stream.destroy();
    });
    return stream.pipe(gunzip);
  }
  if (enc.includes('deflate')) {
    const inflate = zlib.createInflate();
    stream.on('error', (err) => {
      if (!inflate.destroyed) inflate.destroy(err);
    });
    inflate.on('close', () => {
      if (!stream.destroyed) stream.destroy();
    });
    return stream.pipe(inflate);
  }
  if (enc.includes('br') && typeof zlib.createBrotliDecompress === 'function') {
    const brotli = zlib.createBrotliDecompress();
    stream.on('error', (err) => {
      if (!brotli.destroyed) brotli.destroy(err);
    });
    brotli.on('close', () => {
      if (!stream.destroyed) stream.destroy();
    });
    return stream.pipe(brotli);
  }
  return stream;
}

function readStreamText(stream: Readable, maxBytes = 128 * 1024 * 1024): Promise<string> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    let total = 0;
    stream.on('data', (c: Buffer) => {
      const buf = Buffer.isBuffer(c) ? c : Buffer.from(c);
      total += buf.length;
      if (total > maxBytes) {
        stream.destroy();
        reject(new Error('Response exceeded text playlist size limit'));
        return;
      }
      chunks.push(buf);
    });
    stream.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
    stream.on('error', reject);
  });
}

function readPlaylistOrBinaryHead(
  stream: Readable,
  maxPlaylistBytes = 2 * 1024 * 1024
): Promise<
  | { isPlaylist: true; text: string }
  | { isPlaylist: false; head: Buffer; ended: boolean }
> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    let total = 0;
    let settled = false;
    let verifiedTextHeader = false;

    const cleanup = () => {
      clearTimeout(timer);
      stream.removeListener('data', onData);
      stream.removeListener('end', onEnd);
      stream.removeListener('error', onError);
    };

    const failAsBinary = (ended: boolean) => {
      if (settled) return;
      settled = true;
      cleanup();
      if (!ended) stream.pause();
      resolve({ isPlaylist: false, head: Buffer.concat(chunks), ended });
    };

    const onData = (c: Buffer) => {
      const buf = Buffer.isBuffer(c) ? c : Buffer.from(c);
      chunks.push(buf);
      total += buf.length;

      if (!verifiedTextHeader) {
        const head = Buffer.concat(chunks);
        // Binary MPEG-TS (0x47), EBML MKV/WebM (0x1a45dfa3), FLV, RIFF, MP4 ftyp, or null bytes -> binary stream immediately
        const isBinaryMagic =
          head[0] === 0x47 ||
          head.includes(0x00) ||
          (head.length >= 4 &&
            ((head[0] === 0x1a && head[1] === 0x45 && head[2] === 0xdf && head[3] === 0xa3) ||
              (head[0] === 0x46 && head[1] === 0x4c && head[2] === 0x56) ||
              (head[0] === 0x52 && head[1] === 0x49 && head[2] === 0x46 && head[3] === 0x46))) ||
          (head.length >= 8 && head.subarray(4, 8).toString('ascii') === 'ftyp');
        if (isBinaryMagic) {
          failAsBinary(false);
          return;
        }
        const trimmed = head.toString('utf8', 0, Math.min(head.length, 512)).replace(/^\uFEFF/, '').trimStart();
        if (trimmed.length >= 7) {
          if (!trimmed.startsWith('#EXTM3U') && !trimmed.startsWith('#EXT')) {
            failAsBinary(false);
            return;
          }
          verifiedTextHeader = true;
        } else if (head.length >= 256) {
          failAsBinary(false);
          return;
        }
      }

      if (total > maxPlaylistBytes) {
        failAsBinary(false);
      }
    };

    const onEnd = () => {
      if (settled) return;
      settled = true;
      cleanup();
      const text = Buffer.concat(chunks).toString('utf8');
      if (text.includes('#EXTM3U') || text.includes('#EXTINF')) {
        resolve({ isPlaylist: true, text });
      } else {
        resolve({ isPlaylist: false, head: Buffer.concat(chunks), ended: true });
      }
    };

    const onError = (err: Error) => {
      if (settled) return;
      settled = true;
      cleanup();
      reject(err);
    };

    const timer = setTimeout(() => {
      if (!verifiedTextHeader) {
        failAsBinary(false);
      } else {
        onEnd();
      }
    }, 1500);

    stream.on('data', onData);
    stream.on('end', onEnd);
    stream.on('error', onError);
  });
}

interface ProbedAudioTrackInfo {
  audioIndex: number;
  codec: string;
  language?: string;
  title?: string;
  channels?: number;
  channelLayout?: string;
}

interface ProbedSubtitleTrackInfo {
  subIndex: number;
  codec: string;
  language?: string;
  title?: string;
  isTextBased: boolean;
  isDefault?: boolean;
}

interface DetectedTsCodecs {
  videoCodec: 'h264' | 'hevc' | 'mpeg2' | 'other' | null;
  audioCodec: 'aac' | 'mp3' | 'ac3' | 'other' | null;
  videoCodecRaw?: string | null;
  videoProfile?: string | null;
  audioCodecRaw?: string | null;
  videoBitrate?: number | null;
  audioBitrate?: number | null;
  overallBitrate?: number | null;
  width?: number | null;
  height?: number | null;
  fps?: number | null;
  pixFmt?: string | null;
  audioSampleRate?: number | null;
  audioChannels?: number | null;
  audioChannelLayout?: string | null;
  containerFormat?: string | null;
  durationSeconds?: number | null;
  audioTracks?: ProbedAudioTrackInfo[];
  subtitleTracks?: ProbedSubtitleTrackInfo[];
}

const vodProbeCache = new Map<string, { data: DetectedTsCodecs; at: number }>();

function probeMediaCodecsWithFfprobe(
  targetUrl: string,
  userAgent: string,
  timeoutMs = 5500,
  signal?: AbortSignal,
  cacheKeyOverride?: string
): Promise<DetectedTsCodecs | null> {
  if (signal?.aborted) {
    return Promise.resolve(null);
  }
  const cacheKey = cacheKeyOverride || targetUrl;
  const cached = vodProbeCache.get(cacheKey);
  if (cached && Date.now() - cached.at < 30 * 60 * 1000) {
    return Promise.resolve(cached.data);
  }

  return new Promise((resolve) => {
    const args = [
      '-v',
      'quiet',
      '-print_format',
      'json',
      '-show_format',
      '-show_streams',
      '-analyzeduration',
      '400000',
      '-probesize',
      '600000',
      '-user_agent',
      userAgent,
      '-i',
      targetUrl,
    ];
    const proc = spawn(resolveMediaBinary('ffprobe'), args, {
      stdio: ['ignore', 'pipe', 'ignore'],
      env: buildProxyEnvForMediaTools(),
    });
    const outChunks: Buffer[] = [];
    let settled = false;

    const killProc = () => {
      try {
        if (!proc.killed) proc.kill('SIGKILL');
      } catch {
        // ignore
      }
    };

    const onAbort = () => {
      killProc();
      finish(null);
    };

    const finish = (val: DetectedTsCodecs | null) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      if (signal) {
        signal.removeEventListener('abort', onAbort);
      }
      if (val && vodProbeCache.size > 400) vodProbeCache.clear();
      if (val) vodProbeCache.set(cacheKey, { data: val, at: Date.now() });
      resolve(val);
    };

    if (signal) {
      signal.addEventListener('abort', onAbort, { once: true });
    }

    const timer = setTimeout(() => {
      killProc();
      finish(null);
    }, timeoutMs);

    proc.stdout?.on('data', (c: Buffer) => outChunks.push(c));
    proc.on('error', () => finish(null));
    proc.on('close', () => {
      if (signal?.aborted) {
        finish(null);
        return;
      }
      try {
        const parsed = JSON.parse(Buffer.concat(outChunks).toString('utf8'));
        const streams: any[] = Array.isArray(parsed?.streams) ? parsed.streams : [];
        const v = streams.find((s) => s.codec_type === 'video');
        const audioStreams = streams.filter((s) => s.codec_type === 'audio');
        const subtitleStreams = streams.filter((s) => s.codec_type === 'subtitle');
        const a = audioStreams[0];
        const vName = String(v?.codec_name || '').toLowerCase();
        const aName = String(a?.codec_name || '').toLowerCase();
        const videoCodec: DetectedTsCodecs['videoCodec'] =
          vName === 'h264'
            ? 'h264'
            : vName === 'hevc' || vName === 'h265'
            ? 'hevc'
            : vName === 'mpeg2video'
            ? 'mpeg2'
            : vName
            ? 'other'
            : null;
        const audioCodec: DetectedTsCodecs['audioCodec'] =
          aName === 'aac'
            ? 'aac'
            : aName === 'mp3'
            ? 'mp3'
            : aName === 'ac3' || aName === 'eac3'
            ? 'ac3'
            : aName
            ? 'other'
            : null;
        const audioTracks: ProbedAudioTrackInfo[] = audioStreams.map((stream, idx) => {
          const tags = stream?.tags || {};
          const rawLang = String(tags.language || tags.LANGUAGE || '').trim();
          const rawTitle = String(tags.title || tags.TITLE || tags.handler_name || '').trim();
          const channels = Number(stream?.channels) || undefined;
          const channelLayout = stream?.channel_layout ? String(stream.channel_layout) : undefined;
          return {
            audioIndex: idx,
            codec: String(stream?.codec_name || 'unknown').toLowerCase(),
            ...(rawLang && rawLang.toLowerCase() !== 'und' ? { language: rawLang } : {}),
            ...(rawTitle && !/soundhandler/i.test(rawTitle) ? { title: rawTitle } : {}),
            ...(channels ? { channels } : {}),
            ...(channelLayout ? { channelLayout } : {}),
          };
        });
        const subtitleTracks: ProbedSubtitleTrackInfo[] = subtitleStreams.map((stream, idx) => {
          const tags = stream?.tags || {};
          const codec = String(stream?.codec_name || 'srt').toLowerCase();
          const rawLang = String(tags.language || tags.LANGUAGE || '').trim();
          const rawTitle = String(tags.title || tags.TITLE || tags.handler_name || '').trim();
          const isTextBased = !/(hdmv_pgs_subtitle|dvd_subtitle|dvb_subtitle|xsub|pgssub)/i.test(codec);
          const isDefault = Number(stream?.disposition?.default) === 1;
          return {
            subIndex: idx,
            codec,
            isTextBased,
            ...(isDefault ? { isDefault } : {}),
            ...(rawLang && rawLang.toLowerCase() !== 'und' ? { language: rawLang } : {}),
            ...(rawTitle && !/subtitlehandler|handler/i.test(rawTitle) ? { title: rawTitle } : {}),
          };
        });
        const rawDur = Number(parsed?.format?.duration) || Number(v?.duration) || 0;
        const durationSeconds = Number.isFinite(rawDur) && rawDur > 0 ? Math.round(rawDur * 10) / 10 : null;
        const pixFmt = v?.pix_fmt ? String(v.pix_fmt).toLowerCase() : null;
        const parseFrameRate = (rateStr?: string): number | null => {
          if (!rateStr || typeof rateStr !== 'string') return null;
          const parts = rateStr.split('/');
          if (parts.length === 2) {
            const num = Number(parts[0]);
            const den = Number(parts[1]);
            if (Number.isFinite(num) && Number.isFinite(den) && den > 0 && num > 0) {
              const val = num / den;
              if (val >= 5 && val <= 240) return Math.round(val * 100) / 100;
            }
          } else {
            const val = Number(rateStr);
            if (Number.isFinite(val) && val >= 5 && val <= 240) return Math.round(val * 100) / 100;
          }
          return null;
        };
        const parsePositiveInt = (val: unknown): number | null => {
          const n = Number(val);
          return Number.isFinite(n) && n > 0 ? Math.round(n) : null;
        };
        const videoCodecRaw = vName || null;
        const videoProfile = v?.profile && String(v.profile).toLowerCase() !== 'unknown' ? String(v.profile) : null;
        const audioCodecRaw = aName || null;
        const videoBitrate = parsePositiveInt(v?.bit_rate);
        const audioBitrate = parsePositiveInt(a?.bit_rate);
        const overallBitrate = parsePositiveInt(parsed?.format?.bit_rate);
        const width = parsePositiveInt(v?.width);
        const height = parsePositiveInt(v?.height);
        const fps = parseFrameRate(v?.avg_frame_rate) ?? parseFrameRate(v?.r_frame_rate);
        const audioSampleRate = parsePositiveInt(a?.sample_rate);
        const audioChannels = parsePositiveInt(a?.channels);
        const audioChannelLayout = a?.channel_layout ? String(a.channel_layout) : null;
        const containerFormat = parsed?.format?.format_name
          ? String(parsed.format.format_name).split(',')[0].trim()
          : null;
        finish(
          videoCodec || durationSeconds || audioTracks.length > 0 || subtitleTracks.length > 0
            ? {
                videoCodec,
                audioCodec,
                videoCodecRaw,
                videoProfile,
                audioCodecRaw,
                videoBitrate,
                audioBitrate,
                overallBitrate,
                width,
                height,
                fps,
                pixFmt,
                audioSampleRate,
                audioChannels,
                audioChannelLayout,
                containerFormat,
                durationSeconds,
                audioTracks,
                subtitleTracks,
              }
            : null
        );
      } catch {
        finish(null);
      }
    });
  });
}

function detectMpegTsCodecs(buf: Buffer): DetectedTsCodecs | null {
  let start = -1;
  for (let i = 0; i <= buf.length - 377; i++) {
    if (buf[i] === 0x47 && buf[i + 188] === 0x47 && buf[i + 376] === 0x47) {
      start = i;
      break;
    }
  }
  if (start < 0) return null;

  const pmtPids = new Set<number>();
  let videoCodec: DetectedTsCodecs['videoCodec'] = null;
  let audioCodec: DetectedTsCodecs['audioCodec'] = null;

  for (let pos = start; pos + 188 <= buf.length; pos += 188) {
    if (buf[pos] !== 0x47) continue;
    const pusi = (buf[pos + 1] & 0x40) !== 0;
    const pid = ((buf[pos + 1] & 0x1f) << 8) | buf[pos + 2];
    const afc = (buf[pos + 3] & 0x30) >> 4;
    if (afc === 0 || afc === 2 || !pusi) continue;

    let p = pos + 4;
    if (afc === 3) p += 1 + buf[p];
    if (p >= pos + 188) continue;

    const sec = p + 1 + buf[p];
    if (sec + 8 >= pos + 188) continue;
    const tid = buf[sec];
    const secLen = ((buf[sec + 1] & 0x0f) << 8) | buf[sec + 2];
    const secEnd = Math.min(pos + 188, sec + 3 + secLen - 4);

    if (pid === 0 && tid === 0x00) {
      for (let j = sec + 8; j + 4 <= secEnd; j += 4) {
        const prog = (buf[j] << 8) | buf[j + 1];
        const pPid = ((buf[j + 2] & 0x1f) << 8) | buf[j + 3];
        if (prog !== 0) pmtPids.add(pPid);
      }
    } else if (pmtPids.has(pid) && tid === 0x02 && sec + 12 <= secEnd) {
      const progInfoLen = ((buf[sec + 10] & 0x0f) << 8) | buf[sec + 11];
      for (let j = sec + 12 + progInfoLen; j + 5 <= secEnd; ) {
        const st = buf[j];
        const esLen = ((buf[j + 3] & 0x0f) << 8) | buf[j + 4];
        if (st === 0x1b) videoCodec = 'h264';
        else if (st === 0x24) videoCodec = 'hevc';
        else if (st === 0x01 || st === 0x02) videoCodec = videoCodec || 'mpeg2';
        else if (st === 0x0f || st === 0x11) audioCodec = 'aac';
        else if (st === 0x03 || st === 0x04) audioCodec = audioCodec || 'mp3';
        else if (st === 0x81 || st === 0x87 || st === 0x06) audioCodec = audioCodec || 'ac3';
        j += 5 + esLen;
      }
      if (videoCodec) return { videoCodec, audioCodec };
    }
  }
  return videoCodec ? { videoCodec, audioCodec } : null;
}

function sniffMpegTsAndCreateReplay(
  stream: Readable
): Promise<{ codecInfo: DetectedTsCodecs | null; replayStream: Readable }> {
  return new Promise((resolve) => {
    const chunks: Buffer[] = [];
    let totalBytes = 0;
    let finished = false;
    let streamEnded = false;

    const finish = (codecInfo: DetectedTsCodecs | null) => {
      if (finished) return;
      finished = true;
      clearTimeout(timer);
      stream.removeListener('data', onData);
      stream.removeListener('end', onEnd);
      stream.removeListener('error', onError);
      if (!streamEnded) {
        stream.pause();
      }

      const replay = new PassThrough();
      const head = Buffer.concat(chunks);
      if (head.length > 0) {
        replay.write(head);
      }

      replay.on('close', () => {
        if (!stream.destroyed) stream.destroy();
      });

      if (streamEnded) {
        replay.end();
      } else {
        stream.on('error', (err) => {
          if (!replay.destroyed) replay.destroy(err);
        });
        stream.pipe(replay);
        stream.resume();
      }

      resolve({ codecInfo, replayStream: replay });
    };

    let lastScanBytes = 0;
    const onData = (chunk: Buffer) => {
      const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
      chunks.push(buf);
      totalBytes += buf.length;
      if (totalBytes - lastScanBytes >= 65536 || totalBytes >= 1024 * 1024) {
        lastScanBytes = totalBytes;
        const detected = detectMpegTsCodecs(Buffer.concat(chunks));
        if (detected || totalBytes >= 1024 * 1024) {
          finish(detected);
        }
      }
    };

    const onEnd = () => {
      streamEnded = true;
      finish(chunks.length ? detectMpegTsCodecs(Buffer.concat(chunks)) : null);
    };

    const onError = () => {
      streamEnded = true;
      finish(null);
    };

    const timer = setTimeout(() => {
      finish(chunks.length ? detectMpegTsCodecs(Buffer.concat(chunks)) : null);
    }, 2500);

    stream.on('data', onData);
    stream.on('end', onEnd);
    stream.on('error', onError);
  });
}

// Align live MPEG-TS streams cleanly to the 188-byte 0x47 packet sync boundary immediately
// with zero artificial delay and without dropping PAT/PMT/SPS/PPS packets before IDR frames.
function createKeyframeAlignedTsStream(sourceStream: Readable, firstChunk?: Buffer | null): Readable {
  const out = new PassThrough();
  const TS_SIZE = 188;
  let synced = false;
  let residual: Buffer = firstChunk && firstChunk.length > 0 ? Buffer.from(firstChunk) : Buffer.alloc(0);

  const processBuffer = (incoming?: Buffer) => {
    if (out.destroyed) return;
    if (synced) {
      if (incoming && incoming.length > 0) {
        out.write(incoming);
      }
      return;
    }

    if (incoming && incoming.length > 0) {
      residual = residual.length > 0 ? Buffer.concat([residual, incoming]) : Buffer.from(incoming);
    }

    // Fast path: already starts on a clean 0x47 sync byte
    if (residual.length > 0 && residual[0] === 0x47) {
      if (residual.length < TS_SIZE + 1 || residual[TS_SIZE] === 0x47) {
        synced = true;
        const payload = residual;
        residual = Buffer.alloc(0);
        if (!out.destroyed) out.write(payload);
        return;
      }
    }

    // Locate first valid 188-byte 0x47 sync pair
    let syncOffset = -1;
    for (let i = 0; i <= residual.length - TS_SIZE; i++) {
      if (residual[i] === 0x47 && (i + TS_SIZE >= residual.length || residual[i + TS_SIZE] === 0x47)) {
        syncOffset = i;
        break;
      }
    }

    if (syncOffset >= 0) {
      synced = true;
      const alignedChunk = syncOffset > 0 ? residual.subarray(syncOffset) : residual;
      residual = Buffer.alloc(0);
      if (alignedChunk.length > 0 && !out.destroyed) {
        out.write(alignedChunk);
      }
      return;
    }

    if (residual.length >= 2048) {
      synced = true;
      const payload = residual;
      residual = Buffer.alloc(0);
      if (!out.destroyed) out.write(payload);
    }
  };

  if (residual.length > 0) {
    processBuffer();
  }

  const onData = (chunk: Buffer) => {
    const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    processBuffer(buf);
  };

  const onEnd = () => {
    if (!synced && residual.length > 0 && !out.destroyed) {
      synced = true;
      out.write(residual);
      residual = Buffer.alloc(0);
    }
    if (!out.destroyed) out.end();
  };

  const onError = (err: Error) => {
    if (!out.destroyed) out.destroy(err);
  };

  sourceStream.on('data', onData);
  sourceStream.on('end', onEnd);
  sourceStream.on('error', onError);

  out.on('close', () => {
    sourceStream.removeListener('data', onData);
    sourceStream.removeListener('end', onEnd);
    sourceStream.removeListener('error', onError);
    if (!sourceStream.destroyed) sourceStream.destroy();
  });

  if (sourceStream.isPaused()) {
    sourceStream.resume();
  }

  return out;
}

function mergeCookieHeader(
  existingCookie: string | undefined,
  setCookieHeaders: string[] | string | undefined
): string | undefined {
  const cookieMap = new Map<string, string>();
  if (existingCookie) {
    for (const part of existingCookie.split(';')) {
      const eq = part.indexOf('=');
      if (eq > 0) {
        cookieMap.set(part.slice(0, eq).trim(), part.slice(eq + 1).trim());
      }
    }
  }
  const list = Array.isArray(setCookieHeaders)
    ? setCookieHeaders
    : setCookieHeaders
    ? [setCookieHeaders]
    : [];
  for (const raw of list) {
    const firstPair = raw.split(';')[0] || '';
    const eq = firstPair.indexOf('=');
    if (eq > 0) {
      cookieMap.set(firstPair.slice(0, eq).trim(), firstPair.slice(eq + 1).trim());
    }
  }
  if (cookieMap.size === 0) return existingCookie;
  return Array.from(cookieMap.entries())
    .map(([k, v]) => `${k}=${v}`)
    .join('; ');
}

// Dedicated Keep-Alive connection pools for high-throughput Stalker Portal JSON API pagination
const stalkerKeepAliveHttpAgent = new http.Agent({
  keepAlive: true,
  keepAliveMsecs: 30_000,
  maxSockets: 20,
  maxFreeSockets: 12,
  scheduling: 'lifo',
});
const stalkerKeepAliveHttpsAgent = new https.Agent({
  keepAlive: true,
  keepAliveMsecs: 30_000,
  maxSockets: 20,
  maxFreeSockets: 12,
  scheduling: 'lifo',
  rejectUnauthorized: false,
  minVersion: 'TLSv1' as any,
});

function openHttpStream(
  targetUrl: string,
  userAgent: string,
  timeoutMs: number,
  signal: AbortSignal,
  redirectsLeft = 5,
  extraHeaders?: Record<string, string>,
  ipFamily?: 4 | 6,
  proxyOverride?: ServerVpnProxyConfig | null,
  useKeepAlive = false
): Promise<UpstreamHttpStreamResult> {
  return new Promise((resolve, reject) => {
    if (signal.aborted) {
      reject(Object.assign(new Error('Aborted'), { name: 'AbortError' }));
      return;
    }

    let parsed: URL;
    try {
      parsed = new URL(targetUrl);
    } catch {
      reject(new Error('Invalid URL'));
      return;
    }

    const activeProxy =
      proxyOverride !== undefined
        ? proxyOverride
        : globalVpnProxyConfig.enabled && globalVpnProxyConfig.host
        ? globalVpnProxyConfig
        : null;

    const isHttpsTarget = parsed.protocol === 'https:';
    const targetPort = Number(parsed.port) || (isHttpsTarget ? 443 : 80);
    const client = isHttpsTarget ? https : http;
    let settled = false;
    let timer: ReturnType<typeof setTimeout> | null = null;
    let activeReq: http.ClientRequest | null = null;
    let activeSocket: net.Socket | null = null;

    const cleanupListeners = () => {
      if (timer) {
        clearTimeout(timer);
        timer = null;
      }
      signal.removeEventListener('abort', onAbort);
    };

    const onAbort = () => {
      if (!settled) {
        settled = true;
        cleanupListeners();
        if (activeReq) activeReq.destroy();
        if (activeSocket) activeSocket.destroy();
        reject(Object.assign(new Error('Aborted'), { name: 'AbortError' }));
      } else {
        if (activeReq) activeReq.destroy();
        if (activeSocket) activeSocket.destroy();
      }
    };

    const handleResponse = (res: http.IncomingMessage) => {
      if (settled) {
        res.destroy();
        return;
      }
      const status = res.statusCode || 0;
      const location = res.headers.location;
      if (
        location &&
        [301, 302, 303, 307, 308].includes(status) &&
        redirectsLeft > 0
      ) {
        res.resume();
        cleanupListeners();
        let nextUrl: string;
        try {
          nextUrl = new URL(location, parsed).toString();
        } catch {
          settled = true;
          reject(new Error('Invalid redirect location'));
          return;
        }
        if (!isSafePublicUrl(nextUrl)) {
          settled = true;
          reject(new Error('Redirect target blocked by security policy'));
          return;
        }
        const mergedCookie = mergeCookieHeader(
          extraHeaders?.Cookie || extraHeaders?.cookie,
          res.headers['set-cookie']
        );
        const nextHeaders = mergedCookie
          ? { ...extraHeaders, Cookie: mergedCookie }
          : extraHeaders;
        settled = true;
        openHttpStream(
          nextUrl,
          userAgent,
          timeoutMs,
          signal,
          redirectsLeft - 1,
          nextHeaders,
          ipFamily,
          proxyOverride,
          useKeepAlive
        ).then(resolve, reject);
        return;
      }

      settled = true;
      cleanupListeners();
      resolve({
        status,
        headers: res.headers,
        finalUrl: parsed.toString(),
        stream: res,
      });
    };

    const allowKeepAlive = Boolean(useKeepAlive && !activeProxy);
    const baseHeaders: Record<string, string> = {
      ...extraHeaders,
      'User-Agent': userAgent,
      Accept: extraHeaders?.Accept || '*/*',
      Connection: allowKeepAlive ? 'keep-alive' : 'close',
    };

    signal.addEventListener('abort', onAbort, { once: true });

    timer = setTimeout(() => {
      if (!settled) {
        settled = true;
        cleanupListeners();
        if (activeReq) activeReq.destroy();
        if (activeSocket) activeSocket.destroy();
        if (!activeProxy && !ipFamily && !signal.aborted) {
          openHttpStream(
            targetUrl,
            userAgent,
            Math.min(timeoutMs, 3500),
            signal,
            redirectsLeft,
            extraHeaders,
            4,
            proxyOverride
          ).then(resolve, reject);
          return;
        }
        reject(Object.assign(new Error('Connect timed out'), { name: 'TimeoutError' }));
      }
    }, timeoutMs);

    const attachErrorHandler = (req: http.ClientRequest) => {
      req.on('error', (err: any) => {
        if (!settled) {
          settled = true;
          cleanupListeners();
          const code = String(err?.code || '');
          if (
            !activeProxy &&
            !ipFamily &&
            !signal.aborted &&
            /^(ETIMEDOUT|ENETUNREACH|EHOSTUNREACH|ECONNRESET|ECONNREFUSED|EAI_AGAIN|EPIPE)$/i.test(
              code
            )
          ) {
            openHttpStream(
              targetUrl,
              userAgent,
              Math.min(timeoutMs, 3500),
              signal,
              redirectsLeft,
              extraHeaders,
              4,
              proxyOverride
            ).then(resolve, reject);
            return;
          }
          reject(err);
        }
      });
    };

    if (activeProxy) {
      // 1) HTTP/HTTPS proxy with plain HTTP target: forward absolute URL request directly
      if (!isHttpsTarget && (activeProxy.protocol === 'http' || activeProxy.protocol === 'https')) {
        const proxyClient = activeProxy.protocol === 'https' ? https : http;
        const proxyAuth = buildProxyAuthHeader(activeProxy);
        const req = proxyClient.request(
          {
            host: activeProxy.host,
            port: activeProxy.port,
            method: 'GET',
            path: parsed.toString(),
            agent: false,
            ...(activeProxy.protocol === 'https' ? { rejectUnauthorized: false } : {}),
            headers: {
              ...baseHeaders,
              Host: parsed.host,
              ...(proxyAuth ? { 'Proxy-Authorization': proxyAuth } : {}),
            },
          },
          handleResponse
        );
        activeReq = req;
        attachErrorHandler(req);
        req.end();
        return;
      }

      // 2) SOCKS5 (HTTP/HTTPS targets) or HTTP/HTTPS CONNECT tunnel (HTTPS targets)
      const tunnelPromise =
        activeProxy.protocol === 'socks5'
          ? openSocks5Tunnel(activeProxy, parsed.hostname, targetPort, timeoutMs, signal)
          : openHttpConnectTunnel(activeProxy, parsed.hostname, targetPort, timeoutMs, signal);

      tunnelPromise
        .then((rawSocket) => {
          if (settled || signal.aborted) {
            rawSocket.destroy();
            return;
          }
          activeSocket = rawSocket;
          const transportSocket: net.Socket = isHttpsTarget
            ? tls.connect({
                socket: rawSocket,
                servername: parsed.hostname,
                rejectUnauthorized: false,
                minVersion: 'TLSv1' as any,
              })
            : rawSocket;
          activeSocket = transportSocket;

          const req = client.request(
            {
              host: parsed.hostname,
              port: targetPort,
              method: 'GET',
              path: `${parsed.pathname}${parsed.search}`,
              agent: false,
              createConnection: () => transportSocket,
              headers: {
                ...baseHeaders,
                Host: parsed.host,
              },
            },
            handleResponse
          );
          activeReq = req;
          attachErrorHandler(req);
          req.end();
        })
        .catch((err) => {
          if (!settled) {
            settled = true;
            cleanupListeners();
            reject(err);
          }
        });
      return;
    }

    const reqOptions: https.RequestOptions = {
      method: 'GET',
      agent: allowKeepAlive
        ? isHttpsTarget
          ? stalkerKeepAliveHttpsAgent
          : stalkerKeepAliveHttpAgent
        : false,
      ...(ipFamily
        ? { family: ipFamily }
        : ({ autoSelectFamily: true, autoSelectFamilyAttemptTimeout: 1200 } as any)),
      ...(isHttpsTarget ? { rejectUnauthorized: false, minVersion: 'TLSv1' as any } : {}),
      headers: baseHeaders,
    };

    const req = client.request(parsed, reqOptions, handleResponse);
    activeReq = req;
    attachErrorHandler(req);
    req.end();
  });
}

async function fetchUpstreamTextWithUAs(
  targetUrl: string,
  timeoutMs: number,
  maxBytes = 128 * 1024 * 1024
): Promise<{ status: number; text: string }> {
  const trySingleUrl = async (urlToFetch: string) => {
    let localLastResult: { status: number; text: string } | null = null;
    let localLastErr: any = null;
    let rateLimitRetries = 0;

    for (let i = 0; i < FALLBACK_USER_AGENTS.length; i++) {
      const ctrl = new AbortController();
      const timer = setTimeout(() => ctrl.abort(), timeoutMs);
      try {
        const upstream = await openHttpStream(
          urlToFetch,
          FALLBACK_USER_AGENTS[i],
          timeoutMs,
          ctrl.signal,
          5,
          {
            Accept: 'application/json, text/plain, */*',
            'Accept-Encoding': 'gzip, deflate, br',
            'Accept-Language': 'en-US,en;q=0.9,ar;q=0.8',
          }
        );
        const decodedStream = wrapDecompressedStream(upstream.stream, upstream.headers);
        const text = await readStreamText(decodedStream, maxBytes);
        clearTimeout(timer);
        localLastResult = { status: upstream.status, text };

        if (upstream.status === 429 && rateLimitRetries < 2) {
          rateLimitRetries += 1;
          const retryHdr = upstream.headers['retry-after'];
          const retrySec = Number(Array.isArray(retryHdr) ? retryHdr[0] : retryHdr);
          const delayMs =
            Number.isFinite(retrySec) && retrySec > 0
              ? Math.min(3500, Math.max(800, retrySec * 1000))
              : rateLimitRetries === 1
              ? 1200
              : 2400;
          await new Promise((r) => setTimeout(r, delayMs));
          continue;
        }

        const trimmed = text.replace(/^\uFEFF/, '').trimStart();
        const head = trimmed.slice(0, 512);
        const looksHtml =
          !trimmed.startsWith('{"') &&
          !trimmed.startsWith('[{') &&
          (/^\s*</.test(trimmed) || /<\s*(?:!doctype|html|head|meta|body|script|title)\b/i.test(head));
        if (
          i < FALLBACK_USER_AGENTS.length - 1 &&
          (upstream.status === 401 ||
            upstream.status === 403 ||
            upstream.status === 406 ||
            upstream.status === 451 ||
            upstream.status === 511 ||
            upstream.status === 513 ||
            upstream.status >= 520 ||
            (upstream.status >= 200 && upstream.status < 300 && looksHtml))
        ) {
          continue;
        }
        return { result: localLastResult, looksHtml };
      } catch (err: any) {
        clearTimeout(timer);
        localLastErr = err;
        if (err?.name === 'AbortError' || err?.name === 'TimeoutError') {
          throw err;
        }
      }
    }

    if (localLastResult) {
      const trimmed = localLastResult.text.replace(/^\uFEFF/, '').trimStart();
      const looksHtml = /<\s*(?:!doctype|html|head|meta|body|script|title)\b/i.test(trimmed.slice(0, 512));
      return { result: localLastResult, looksHtml };
    }
    throw localLastErr || new Error('Failed to connect to IPTV server.');
  };

  let primaryErr: any = null;
  try {
    const first = await trySingleUrl(targetUrl);
    if (!first.looksHtml && first.result.status >= 200 && first.result.status < 300) {
      return first.result;
    }
    // If IPTV server returned an HTML page on one scheme (e.g. https vs http), try alternate scheme cleanly
    const parsed = new URL(targetUrl);
    const hasExplicitPort = Boolean(parsed.port);
    if (
      !hasExplicitPort &&
      first.result.status !== 429 &&
      (first.looksHtml || first.result.status === 404 || first.result.status >= 500)
    ) {
      const altUrl = targetUrl.replace(/^https?:/i, parsed.protocol === 'https:' ? 'http:' : 'https:');
      try {
        const alt = await trySingleUrl(altUrl);
        if (!alt.looksHtml && alt.result.status >= 200 && alt.result.status < 300) {
          return alt.result;
        }
      } catch {
        // ignore alternate scheme error and return primary result
      }
    }
    return first.result;
  } catch (err: any) {
    primaryErr = err;
    try {
      const parsed = new URL(targetUrl);
      if (!parsed.port && err?.name !== 'AbortError') {
        const altUrl = targetUrl.replace(/^https?:/i, parsed.protocol === 'https:' ? 'http:' : 'https:');
        const alt = await trySingleUrl(altUrl);
        return alt.result;
      }
    } catch {
      // fall through
    }
    throw primaryErr;
  }
}

function parseXtreamJsonText(rawText: string, allowEmptyArray = false): any {
  const cleaned = rawText.replace(/^\uFEFF/, '').trim();
  if (!cleaned) {
    if (allowEmptyArray) return [];
    throw new Error('IPTV server returned an empty response.');
  }

  try {
    return JSON.parse(cleaned);
  } catch {
    // Strip leading/trailing PHP warnings or HTML wrappers if JSON is embedded inside
    const firstObj = cleaned.indexOf('{');
    const firstArr = cleaned.indexOf('[');
    const startIdx =
      firstObj === -1
        ? firstArr
        : firstArr === -1
        ? firstObj
        : Math.min(firstObj, firstArr);

    if (startIdx >= 0) {
      const endChar = cleaned[startIdx] === '{' ? '}' : ']';
      const endIdx = cleaned.lastIndexOf(endChar);
      if (endIdx > startIdx) {
        try {
          return JSON.parse(cleaned.slice(startIdx, endIdx + 1));
        } catch {
          // fall through to clear error
        }
      }
    }

    const titleMatch = cleaned.match(/<title[^>]*>([^<]{1,80})<\/title>/i);
    const htmlHint = titleMatch ? ` (${titleMatch[1].trim()})` : '';
    throw new Error(
      `Upstream IPTV server returned an HTML webpage${htmlHint} instead of Xtream JSON data. Check your Server URL.`
    );
  }
}

async function startServer() {
  const app = express();
  app.use(express.json({ limit: '10mb' }));

  app.get('/api/health', (_req: Request, res: Response) => {
    res.setHeader('Cache-Control', 'no-store');
    res.json({ status: 'ok', timestamp: Date.now(), features: { authCode: true, vpn: true } });
  });

  // Global VPN Proxy Configuration (credentials kept in server memory only, never echoed back)
  app.get('/api/vpn/config', (_req: Request, res: Response) => {
    res.setHeader('Cache-Control', 'no-store');
    res.json(getPublicVpnConfigSummary());
  });

  app.post('/api/vpn/config', (req: Request, res: Response) => {
    res.setHeader('Cache-Control', 'no-store');
    const validated = validateVpnProxyPayload(req.body, globalVpnProxyConfig);
    if (!validated.ok) {
      res.status(400).json({ error: validated.error });
      return;
    }
    globalVpnProxyConfig = validated.config;
    res.json(getPublicVpnConfigSummary());
  });

  app.post('/api/vpn/test', async (req: Request, res: Response) => {
    res.setHeader('Cache-Control', 'no-store');
    try {
      const hasBodyHost = Boolean(String(req.body?.host || '').trim());
      let testProxy: ServerVpnProxyConfig;
      if (hasBodyHost) {
        const validated = validateVpnProxyPayload(
          { ...req.body, enabled: true },
          globalVpnProxyConfig
        );
        if (!validated.ok) {
          res.status(400).json({ ok: false, error: validated.error });
          return;
        }
        testProxy = validated.config;
      } else if (globalVpnProxyConfig.host) {
        testProxy = { ...globalVpnProxyConfig, enabled: true };
      } else {
        res.status(400).json({ ok: false, error: 'Please enter a VPN proxy host and port first.' });
        return;
      }

      const startedAt = Date.now();
      const probeUrls = [
        'http://ip-api.com/json/?fields=status,country,city,isp,query',
        'https://api.ipify.org?format=json',
      ];
      let lastError = 'Could not connect through VPN proxy.';

      for (const probeUrl of probeUrls) {
        const ctrl = new AbortController();
        const timer = setTimeout(() => ctrl.abort(), 9000);
        try {
          const upstream = await openHttpStream(
            probeUrl,
            'VORTEX-8K/1.0',
            8500,
            ctrl.signal,
            2,
            { Accept: 'application/json' },
            undefined,
            testProxy
          );
          const decoded = wrapDecompressedStream(upstream.stream, upstream.headers);
          const text = await readStreamText(decoded, 128 * 1024);
          clearTimeout(timer);

          if (upstream.status === 407) {
            res.status(401).json({
              ok: false,
              error: 'VPN proxy authentication failed (HTTP 407). Check username or password.',
            });
            return;
          }
          if (upstream.status >= 200 && upstream.status < 300) {
            let parsed: any = null;
            try {
              parsed = JSON.parse(text.trim());
            } catch {
              parsed = null;
            }
            const latencyMs = Date.now() - startedAt;
            res.json({
              ok: true,
              latencyMs,
              ip: String(parsed?.query || parsed?.ip || '').trim() || undefined,
              country: String(parsed?.country || '').trim() || undefined,
              city: String(parsed?.city || '').trim() || undefined,
              isp: String(parsed?.isp || '').trim() || undefined,
            });
            return;
          }
          lastError = `VPN proxy responded with HTTP ${upstream.status}.`;
        } catch (err: any) {
          clearTimeout(timer);
          lastError =
            err?.name === 'AbortError' || err?.name === 'TimeoutError'
              ? 'VPN proxy connection timed out.'
              : err?.message || 'Failed to reach VPN proxy.';
        }
      }

      res.status(502).json({ ok: false, error: lastError });
    } catch (err: any) {
      res.status(502).json({
        ok: false,
        error: err?.message || 'VPN proxy connection test failed.',
      });
    }
  });

  // Built-in hidden Xtream hosts resolved automatically during username/password login
  const HIDDEN_XTREAM_HOSTS: string[] = [
    'http://dramatv4k.xyz:8080',
    'http://main.viupru4k.live:8080',
    'http://ottsansat.com:88',
    'http://pro.business-cloud-4.ru',
  ];

  // Xtream Codes Auth & Server Info (supports username + password auto-host discovery)
  app.post('/api/xtream/auth', async (req: Request, res: Response) => {
    res.setHeader('Cache-Control', 'no-store');
    try {
      const { serverUrl, candidateServerUrls, username, password } = req.body || {};
      const cleanUser = typeof username === 'string' ? username.trim() : '';
      const cleanPass = typeof password === 'string' ? password.trim() : '';
      if (!cleanUser || !cleanPass) {
        res.status(400).json({ error: 'Username and password are required.' });
        return;
      }

      const rawServerUrl = typeof serverUrl === 'string' ? serverUrl.trim() : '';
      const candidateSet = new Set<string>();
      if (rawServerUrl) {
        const normalizedInput = normalizeServerUrl(rawServerUrl);
        if (isSafePublicUrl(`${normalizedInput}/player_api.php`)) {
          candidateSet.add(normalizedInput);
        }
      }
      if (Array.isArray(candidateServerUrls)) {
        for (const item of candidateServerUrls.slice(0, 12)) {
          if (typeof item !== 'string' || !item.trim()) continue;
          const normalizedExtra = normalizeServerUrl(item);
          if (isSafePublicUrl(`${normalizedExtra}/player_api.php`)) {
            candidateSet.add(normalizedExtra);
          }
        }
      }
      for (const hiddenHost of HIDDEN_XTREAM_HOSTS) {
        const normalizedHidden = normalizeServerUrl(hiddenHost);
        if (isSafePublicUrl(`${normalizedHidden}/player_api.php`)) {
          candidateSet.add(normalizedHidden);
        }
      }

      const candidateHosts = Array.from(candidateSet);
      if (candidateHosts.length === 0) {
        res.status(400).json({ error: 'Invalid or restricted server URL.' });
        return;
      }

      const queryQs = `username=${encodeURIComponent(cleanUser)}&password=${encodeURIComponent(cleanPass)}`;

      const parseTry = (raw: string) => {
        try {
          return parseXtreamJsonText(raw, false);
        } catch {
          return null;
        }
      };

      const tryAuthenticateHost = async (
        base: string
      ): Promise<{ base: string; data: any }> => {
        const target = `${base}/player_api.php?${queryQs}`;
        const safe = isSafePublicUrl(target);
        if (!safe) {
          throw Object.assign(new Error('Invalid host'), { authRejected: false });
        }

        let status = 0;
        let text = '';
        let data: any = null;

        try {
          const primary = await fetchUpstreamTextWithUAs(safe.toString(), 12000, 8 * 1024 * 1024);
          status = primary.status;
          text = primary.text;
          data = status >= 200 && status < 300 ? parseTry(text) : null;
        } catch {
          // Try alternate endpoints below
        }

        if (!data || !data.user_info) {
          const originBase = safe.origin;
          const altTargets = [
            ...(originBase !== base ? [`${originBase}/player_api.php?${queryQs}`] : []),
            `${base}/panel_api.php?${queryQs}`,
            ...(originBase !== base ? [`${originBase}/panel_api.php?${queryQs}`] : []),
          ];
          for (const altTarget of altTargets) {
            const altSafe = isSafePublicUrl(altTarget);
            if (!altSafe) continue;
            try {
              const altRes = await fetchUpstreamTextWithUAs(altSafe.toString(), 9000, 8 * 1024 * 1024);
              if (altRes.status >= 200 && altRes.status < 300) {
                const altData = parseTry(altRes.text);
                if (altData && altData.user_info) {
                  status = altRes.status;
                  text = altRes.text;
                  data = altData;
                  break;
                }
              }
            } catch {
              // continue to next candidate endpoint
            }
          }
        }

        if (!data && status >= 200 && status < 300 && text) {
          data = parseTry(text);
        }

        if (!data || !data.user_info) {
          throw Object.assign(new Error('No valid Xtream response'), {
            authRejected: status === 401 || status === 403 || (status >= 200 && status < 300),
          });
        }

        if (Number(data.user_info.auth) === 0 || data.user_info.auth === false) {
          throw Object.assign(
            new Error(data.user_info.message || 'Authentication failed.'),
            { authRejected: true }
          );
        }

        return { base, data };
      };

      // Probe all candidate hosts in parallel and return the first host that authenticates
      let winner: { base: string; data: any } | null = null;
      let anyAuthRejected = false;
      let rejectedMessage = '';

      try {
        winner = await new Promise<{ base: string; data: any }>((resolve, reject) => {
          let settled = false;
          let remaining = candidateHosts.length;

          for (const host of candidateHosts) {
            tryAuthenticateHost(host).then(
              (result) => {
                if (!settled) {
                  settled = true;
                  resolve(result);
                }
              },
              (err: any) => {
                if (err?.authRejected) {
                  anyAuthRejected = true;
                  if (!rejectedMessage && typeof err?.message === 'string' && err.message) {
                    rejectedMessage = err.message;
                  }
                }
                remaining -= 1;
                if (remaining === 0 && !settled) {
                  settled = true;
                  reject(err);
                }
              }
            );
          }
        });
      } catch {
        winner = null;
      }

      if (!winner) {
        if (anyAuthRejected) {
          res.status(401).json({
            error: rejectedMessage || 'Invalid username or password.',
          });
          return;
        }
        res.status(502).json({
          error: 'Could not connect to the IPTV server. Please try again.',
        });
        return;
      }

      res.json({
        ...winner.data,
        resolvedServerUrl: winner.base,
      });
    } catch (err: any) {
      const msg =
        err?.name === 'AbortError' || err?.name === 'TimeoutError'
          ? 'Connection to IPTV server timed out.'
          : err?.message || 'Failed to connect to IPTV server.';
      res.status(502).json({ error: msg });
    }
  });

  // Universal Activation Code Login on any public IPTV server URL
  interface ActiveCodeHostConfig {
    id: string;
    label: string;
    url: string;
  }

  const normalizeCodeDigits = (raw: string): string =>
    raw
      .replace(/[\u0660-\u0669]/g, (ch) => String(ch.charCodeAt(0) - 0x0660))
      .replace(/[\u06F0-\u06F9]/g, (ch) => String(ch.charCodeAt(0) - 0x06f0));

  app.post('/api/xtream/auth-code', async (req: Request, res: Response) => {
    res.setHeader('Cache-Control', 'no-store');
    try {
      const { code, serverUrl } = req.body || {};
      if (typeof code !== 'string') {
        res.status(400).json({ error: 'Activation code is required.' });
        return;
      }

      const rawCode = normalizeCodeDigits(code).trim();
      if (!rawCode || rawCode.length > 128 || /[\r\n\0]/.test(rawCode)) {
        res.status(400).json({ error: 'Please enter a valid activation code.' });
        return;
      }

      const rawServerUrl = typeof serverUrl === 'string' ? serverUrl.trim() : '';
      if (!rawServerUrl) {
        res.status(400).json({ error: 'Server URL is required for activation code login.' });
        return;
      }

      const normalizedCustomUrl = normalizeServerUrl(rawServerUrl);
      const safeCustomUrl = isSafePublicUrl(normalizedCustomUrl);
      if (!safeCustomUrl) {
        res.status(400).json({ error: 'Please enter a valid public server URL.' });
        return;
      }

      const targetHosts: ActiveCodeHostConfig[] = [
        {
          id: 'custom',
          label: safeCustomUrl.hostname,
          url: normalizedCustomUrl,
        },
      ];

      const compactCode = rawCode.replace(/[\s-]+/g, '');
      const codeCandidates =
        compactCode && compactCode !== rawCode ? [compactCode, rawCode] : [rawCode];

      const looksLikeHtml = (raw: string): boolean => {
        const trimmed = raw.replace(/^\uFEFF/, '').trimStart();
        if (!trimmed) return false;
        if (trimmed.startsWith('{') || trimmed.startsWith('[')) return false;
        return (
          /^\s*</.test(trimmed) ||
          /<\s*(?:!doctype|html|head|meta|body|script|title)\b/i.test(trimmed.slice(0, 512))
        );
      };

      const parseTry = (raw: string) => {
        try {
          return parseXtreamJsonText(raw, false);
        } catch {
          return null;
        }
      };

      const fastGetUpstream = async (
        targetUrl: string,
        timeoutMs = 5500,
        maxBytes = 2 * 1024 * 1024
      ): Promise<{ status: number; text: string }> => {
        const safe = isSafePublicUrl(targetUrl);
        if (!safe) {
          throw new Error('Restricted host URL.');
        }
        const uaCandidates = [
          FALLBACK_USER_AGENTS[0],
          FALLBACK_USER_AGENTS[FALLBACK_USER_AGENTS.length - 1],
        ];
        let lastRes: { status: number; text: string } | null = null;
        let lastErr: any = null;

        for (let i = 0; i < uaCandidates.length; i++) {
          const ctrl = new AbortController();
          const timer = setTimeout(() => ctrl.abort(), timeoutMs);
          try {
            const upstream = await openHttpStream(
              safe.toString(),
              uaCandidates[i],
              timeoutMs,
              ctrl.signal,
              4,
              {
                Accept: 'application/json, text/plain, */*',
                'Accept-Encoding': 'gzip, deflate, br',
              }
            );
            const decodedStream = wrapDecompressedStream(upstream.stream, upstream.headers);
            const text = await readStreamText(decodedStream, maxBytes);
            clearTimeout(timer);
            lastRes = { status: upstream.status, text };
            if (
              upstream.status >= 200 &&
              upstream.status < 300 &&
              !looksLikeHtml(text)
            ) {
              return lastRes;
            }
            if (
              i < uaCandidates.length - 1 &&
              (upstream.status === 401 ||
                upstream.status === 403 ||
                upstream.status === 406 ||
                (upstream.status >= 200 && upstream.status < 300 && looksLikeHtml(text)))
            ) {
              continue;
            }
            return lastRes;
          } catch (err: any) {
            clearTimeout(timer);
            lastErr = err;
            if (err?.name === 'AbortError' || err?.name === 'TimeoutError') {
              throw err;
            }
          }
        }
        if (lastRes) return lastRes;
        throw lastErr || new Error('Connection failed.');
      };

      const fastPostFormUpstream = async (
        targetUrl: string,
        formBody: string,
        timeoutMs = 5000,
        maxBytes = 1024 * 1024
      ): Promise<{ status: number; text: string }> => {
        const safe = isSafePublicUrl(targetUrl);
        if (!safe) {
          throw new Error('Restricted host URL.');
        }
        const activeProxy =
          globalVpnProxyConfig.enabled && globalVpnProxyConfig.host ? globalVpnProxyConfig : null;
        const isHttpsTarget = safe.protocol === 'https:';
        const targetPort = Number(safe.port) || (isHttpsTarget ? 443 : 80);
        const bodyBuf = Buffer.from(formBody, 'utf8');
        const baseHeaders: Record<string, string> = {
          'User-Agent': FALLBACK_USER_AGENTS[0],
          Accept: 'application/json, text/plain, */*',
          'Content-Type': 'application/x-www-form-urlencoded',
          'Content-Length': String(bodyBuf.length),
          'Accept-Encoding': 'gzip, deflate, br',
          Connection: 'close',
        };

        return await new Promise((resolve, reject) => {
          let settled = false;
          const ctrl = new AbortController();
          const timer = setTimeout(() => {
            if (!settled) {
              settled = true;
              ctrl.abort();
              reject(Object.assign(new Error('Connection timed out.'), { name: 'TimeoutError' }));
            }
          }, timeoutMs);

          const finishReq = (reqOut: http.ClientRequest) => {
            reqOut.on('error', (err) => {
              if (!settled) {
                settled = true;
                clearTimeout(timer);
                reject(err);
              }
            });
            reqOut.write(bodyBuf);
            reqOut.end();
          };

          const handleUpRes = (upRes: http.IncomingMessage) => {
            const decoded = wrapDecompressedStream(upRes, upRes.headers);
            readStreamText(decoded, maxBytes)
              .then((text) => {
                if (!settled) {
                  settled = true;
                  clearTimeout(timer);
                  resolve({ status: upRes.statusCode || 0, text });
                }
              })
              .catch((err) => {
                if (!settled) {
                  settled = true;
                  clearTimeout(timer);
                  reject(err);
                }
              });
          };

          if (activeProxy) {
            if (!isHttpsTarget && (activeProxy.protocol === 'http' || activeProxy.protocol === 'https')) {
              const proxyClient = activeProxy.protocol === 'https' ? https : http;
              const proxyAuth = buildProxyAuthHeader(activeProxy);
              const reqOut = proxyClient.request(
                {
                  host: activeProxy.host,
                  port: activeProxy.port,
                  method: 'POST',
                  path: safe.toString(),
                  agent: false,
                  ...(activeProxy.protocol === 'https' ? { rejectUnauthorized: false } : {}),
                  headers: {
                    ...baseHeaders,
                    Host: safe.host,
                    ...(proxyAuth ? { 'Proxy-Authorization': proxyAuth } : {}),
                  },
                },
                handleUpRes
              );
              finishReq(reqOut);
              return;
            }

            const tunnelPromise =
              activeProxy.protocol === 'socks5'
                ? openSocks5Tunnel(activeProxy, safe.hostname, targetPort, timeoutMs, ctrl.signal)
                : openHttpConnectTunnel(activeProxy, safe.hostname, targetPort, timeoutMs, ctrl.signal);

            tunnelPromise
              .then((rawSocket) => {
                if (settled) {
                  rawSocket.destroy();
                  return;
                }
                const transportSocket: net.Socket = isHttpsTarget
                  ? tls.connect({
                      socket: rawSocket,
                      servername: safe.hostname,
                      rejectUnauthorized: false,
                      minVersion: 'TLSv1' as any,
                    })
                  : rawSocket;
                const client = isHttpsTarget ? https : http;
                const reqOut = client.request(
                  {
                    host: safe.hostname,
                    port: targetPort,
                    method: 'POST',
                    path: `${safe.pathname}${safe.search}`,
                    agent: false,
                    createConnection: () => transportSocket,
                    headers: {
                      ...baseHeaders,
                      Host: safe.host,
                    },
                  },
                  handleUpRes
                );
                finishReq(reqOut);
              })
              .catch((err) => {
                if (!settled) {
                  settled = true;
                  clearTimeout(timer);
                  reject(err);
                }
              });
            return;
          }

          const client = isHttpsTarget ? https : http;
          const reqOut = client.request(
            safe,
            {
              method: 'POST',
              headers: baseHeaders,
            },
            handleUpRes
          );
          finishReq(reqOut);
        });
      };

      const verifyXtreamCredentials = async (
        baseUrl: string,
        u: string,
        p: string,
        timeoutMs = 7000
      ): Promise<
        | { ok: true; data: any; username: string; password: string; serverUrl: string }
        | { ok: false; status: number; reason: string; isAuthFailure?: boolean; sawHtml?: boolean }
      > => {
        const normalizedBase = normalizeServerUrl(baseUrl);
        const safeBase = isSafePublicUrl(normalizedBase);
        if (!safeBase) {
          return { ok: false, status: 400, reason: 'Restricted host URL.' };
        }
        const qs = `username=${encodeURIComponent(u)}&password=${encodeURIComponent(p)}`;
        const endpoints = [
          `${normalizedBase}/player_api.php?${qs}`,
          `${normalizedBase}/panel_api.php?${qs}`,
        ];
        let lastStatus = 502;
        let lastReason = 'Unable to authenticate with server.';
        let sawAuthFailure = false;
        let sawHtml = false;

        for (const ep of endpoints) {
          const safeEp = isSafePublicUrl(ep);
          if (!safeEp) continue;
          try {
            const upstream = await fastGetUpstream(safeEp.toString(), timeoutMs, 8 * 1024 * 1024);
            lastStatus = upstream.status || 502;
            if (upstream.status >= 200 && upstream.status < 300) {
              const parsed = parseTry(upstream.text);
              if (parsed && parsed.user_info) {
                if (Number(parsed.user_info.auth) !== 0) {
                  return {
                    ok: true,
                    data: parsed,
                    username: String(parsed.user_info.username || u),
                    password: String(parsed.user_info.password || p),
                    serverUrl: normalizedBase,
                  };
                }
                sawAuthFailure = true;
                const uiStatus = String(parsed.user_info.status || '').trim();
                const uiMsg = String(parsed.user_info.message || '').trim();
                if (uiStatus && /^(expired|banned|disabled)$/i.test(uiStatus)) {
                  lastReason = `Activation code is ${uiStatus}.`;
                } else if (uiMsg) {
                  lastReason = uiMsg;
                } else {
                  lastReason = 'Invalid activation code.';
                }
                return { ok: false, status: 401, reason: lastReason, isAuthFailure: true };
              }
              if (looksLikeHtml(upstream.text)) {
                sawHtml = true;
                lastStatus = 502;
                lastReason =
                  'The selected code host returned an HTML webpage instead of API JSON. Try "Auto (Smart)" or verify the code host.';
              }
            } else {
              lastReason = `Server responded with HTTP ${upstream.status}`;
            }
          } catch (err: any) {
            lastReason =
              err?.name === 'AbortError' || err?.name === 'TimeoutError'
                ? 'Connection timed out.'
                : err?.message || 'Connection failed.';
          }
        }
        return {
          ok: false,
          status: sawAuthFailure ? 401 : lastStatus,
          reason: lastReason,
          isAuthFailure: sawAuthFailure,
          sawHtml,
        };
      };

      const extractResolvedCredentials = (
        parsed: any,
        fallbackHostUrl: string
      ): { user: string; pass: string; hostUrl: string } | null => {
        if (!parsed || typeof parsed !== 'object') return null;
        const payload =
          (parsed.data && typeof parsed.data === 'object' ? parsed.data : null) ||
          (parsed.account && typeof parsed.account === 'object' ? parsed.account : null) ||
          (parsed.user && typeof parsed.user === 'object' ? parsed.user : null) ||
          parsed;

        // Pattern A: M3U URL returned inside JSON (e.g. m3u_url / playlist_url / m3u)
        const rawM3u = String(
          payload.m3u_url || payload.playlist_url || payload.m3u || parsed.m3u_url || ''
        ).trim();
        if (rawM3u && /^https?:\/\//i.test(rawM3u)) {
          try {
            const m3uParsed = new URL(rawM3u);
            const m3uUser = (m3uParsed.searchParams.get('username') || '').trim();
            const m3uPass = (m3uParsed.searchParams.get('password') || '').trim();
            if (m3uUser && m3uPass) {
              const candidateHost = normalizeServerUrl(m3uParsed.origin);
              const hostUrl = isSafePublicUrl(candidateHost) ? candidateHost : fallbackHostUrl;
              return { user: m3uUser, pass: m3uPass, hostUrl };
            }
          } catch {
            // ignore malformed m3u_url
          }
        }

        // Pattern B: Direct username/password + optional host/port/protocol fields
        const resolvedUser = String(
          payload.username ||
            payload.user_name ||
            (typeof payload.user === 'string' ? payload.user : '') ||
            ''
        ).trim();
        const resolvedPass = String(
          payload.password ||
            payload.pass ||
            payload.passwd ||
            (typeof payload.pwd === 'string' ? payload.pwd : '') ||
            ''
        ).trim();

        if (!resolvedUser || !resolvedPass) return null;

        const rawHost = String(
          payload.url ||
            payload.host ||
            payload.server ||
            payload.server_url ||
            payload.dns ||
            payload.portal ||
            parsed.server_info?.url ||
            ''
        ).trim();
        const rawPort = String(payload.port || parsed.server_info?.port || '').trim();
        const rawProto = String(
          payload.protocol || payload.server_protocol || parsed.server_info?.server_protocol || 'http'
        )
          .trim()
          .toLowerCase();

        let resolvedHostUrl = fallbackHostUrl;
        if (rawHost) {
          let assembled = rawHost;
          if (!/^https?:\/\//i.test(assembled)) {
            const proto = rawProto === 'https' ? 'https' : 'http';
            assembled = `${proto}://${assembled}`;
          }
          if (rawPort && /^\d{1,5}$/.test(rawPort)) {
            try {
              const u = new URL(assembled);
              if (!u.port) {
                u.port = rawPort;
                assembled = u.origin;
              }
            } catch {
              // keep assembled as-is
            }
          }
          const candidateHost = normalizeServerUrl(assembled);
          if (isSafePublicUrl(candidateHost)) {
            resolvedHostUrl = candidateHost;
          }
        }

        return { user: resolvedUser, pass: resolvedPass, hostUrl: resolvedHostUrl };
      };

      const authenticateOnHost = async (host: ActiveCodeHostConfig) => {
        const base = normalizeServerUrl(host.url);
        let lastFailure: { status: number; reason: string; isAuthFailure?: boolean } = {
          status: 401,
          reason: 'Invalid activation code.',
        };

        for (const candidate of codeCandidates) {
          // 1) Standard Xtream/XUI Active Code pattern: username === code && password === code
          const primary = await verifyXtreamCredentials(base, candidate, candidate, 7500);
          if (primary.ok) {
            return {
              hostId: host.id,
              hostLabel: host.label,
              serverUrl: host.url,
              username: primary.username,
              password: primary.password,
              user_info: primary.data.user_info,
              server_info: primary.data.server_info,
            };
          }
          lastFailure = primary;

          // If the panel explicitly told us the code is expired/banned/disabled, stop retrying this host
          if (/expired|banned|disabled/i.test(primary.reason)) {
            throw Object.assign(new Error(primary.reason), { status: 401, isAuthFailure: true });
          }

          // 2) Concurrent Active Code resolver probes (GET + POST form endpoints)
          const enc = encodeURIComponent(candidate);
          const altProbes: Array<{ method: 'GET' | 'POST'; url: string; body?: string }> = [
            { method: 'GET', url: `${base}/api_activecode.php?code=${enc}` },
            { method: 'GET', url: `${base}/activecode.php?code=${enc}` },
            { method: 'GET', url: `${base}/active_code.php?code=${enc}` },
            { method: 'GET', url: `${base}/player_api.php?code=${enc}` },
            { method: 'GET', url: `${base}/player_api.php?active_code=${enc}` },
            { method: 'GET', url: `${base}/active.php?code=${enc}` },
            { method: 'GET', url: `${base}/code.php?code=${enc}` },
            { method: 'GET', url: `${base}/api.php?action=get_user&code=${enc}` },
            { method: 'POST', url: `${base}/api_activecode.php`, body: `code=${enc}` },
            { method: 'POST', url: `${base}/activecode.php`, body: `code=${enc}` },
          ];

          const probeOne = async (probe: { method: 'GET' | 'POST'; url: string; body?: string }) => {
            const safeAlt = isSafePublicUrl(probe.url);
            if (!safeAlt) throw new Error('Restricted');
            const altRes =
              probe.method === 'POST'
                ? await fastPostFormUpstream(safeAlt.toString(), probe.body || '', 5000, 1024 * 1024)
                : await fastGetUpstream(safeAlt.toString(), 5000, 2 * 1024 * 1024);

            if (altRes.status < 200 || altRes.status >= 300 || looksLikeHtml(altRes.text)) {
              throw new Error('No JSON');
            }
            const parsed = parseTry(altRes.text);
            if (!parsed || typeof parsed !== 'object') {
              throw new Error('Invalid JSON');
            }

            if (parsed.user_info && Number(parsed.user_info.auth) !== 0) {
              return {
                hostId: host.id,
                hostLabel: host.label,
                serverUrl: host.url,
                username: String(parsed.user_info.username || candidate),
                password: String(parsed.user_info.password || candidate),
                user_info: parsed.user_info,
                server_info: parsed.server_info,
              };
            }

            const creds = extractResolvedCredentials(parsed, host.url);
            if (!creds) {
              throw new Error('No credentials');
            }

            const verified = await verifyXtreamCredentials(
              creds.hostUrl,
              creds.user,
              creds.pass,
              7500
            );
            if (verified.ok) {
              return {
                hostId: host.id,
                hostLabel: host.label,
                serverUrl: creds.hostUrl,
                username: verified.username,
                password: verified.password,
                user_info: verified.data.user_info,
                server_info: verified.data.server_info,
              };
            }
            throw new Error(verified.reason || 'Verification failed');
          };

          try {
            return await Promise.any(altProbes.map((p) => probeOne(p)));
          } catch {
            // none of the alternate endpoints resolved this candidate
          }
        }

        throw Object.assign(new Error(lastFailure.reason), {
          status: lastFailure.status || 401,
          isAuthFailure: Boolean(lastFailure.isAuthFailure),
        });
      };

      // Run target hosts in parallel and resolve immediately on the first host that authenticates
      try {
        const winner = await Promise.any(
          targetHosts.map((host) => authenticateOnHost(host))
        );
        res.json(winner);
        return;
      } catch (aggErr: any) {
        const rawErrors: any[] = Array.isArray(aggErr?.errors) ? aggErr.errors : [aggErr];
        const reasons = rawErrors.map((errItem) => ({
          message: String(errItem?.message || 'Authentication failed.'),
          status: Number(errItem?.status) || 502,
          isAuthFailure: Boolean(errItem?.isAuthFailure),
        }));

        const explicitAccountIssue = reasons.find((r) =>
          /expired|banned|disabled/i.test(r.message)
        );
        if (explicitAccountIssue) {
          res.status(401).json({ error: explicitAccountIssue.message });
          return;
        }

        const anyAuthFailure = reasons.some((r) => r.isAuthFailure || r.status === 401);
        if (anyAuthFailure) {
          res.status(401).json({
            error:
              targetHosts.length > 1
                ? 'Invalid activation code on all supported code servers.'
                : reasons[0]?.message || 'Invalid activation code.',
          });
          return;
        }

        res.status(502).json({
          error: reasons[0]?.message || 'Could not reach activation code server.',
        });
      }
    } catch (err: any) {
      const msg =
        err?.name === 'AbortError' || err?.name === 'TimeoutError'
          ? 'Connection to activation server timed out.'
          : err?.message || 'Failed to verify activation code.';
      res.status(502).json({ error: msg });
    }
  });

  // Auto-detect & verify XMLTV EPG URL from an Xtream Codes endpoint
  app.post('/api/xtream/detect-epg', async (req: Request, res: Response) => {
    res.setHeader('Cache-Control', 'no-store');
    try {
      const { serverUrl, username = '', password = '' } = req.body || {};
      if (!serverUrl || typeof serverUrl !== 'string') {
        res.status(400).json({ error: 'Server URL is required.' });
        return;
      }

      const base = normalizeServerUrl(serverUrl);
      const safeBase = isSafePublicUrl(base);
      if (!safeBase) {
        res.status(400).json({ error: 'Invalid or restricted server URL.' });
        return;
      }

      const cleanUser = String(username).trim();
      const cleanPass = String(password).trim();
      const originBase = safeBase.origin;

      const candidates: string[] = [];
      const addCandidate = (u: string) => {
        if (u && !candidates.includes(u) && isSafePublicUrl(u)) {
          candidates.push(u);
        }
      };

      if (cleanUser && cleanPass) {
        const qs = `username=${encodeURIComponent(cleanUser)}&password=${encodeURIComponent(cleanPass)}`;
        addCandidate(`${base}/xmltv.php?${qs}`);
        if (originBase !== base) {
          addCandidate(`${originBase}/xmltv.php?${qs}`);
        }
      }
      addCandidate(`${base}/epg.xml`);
      if (originBase !== base) {
        addCandidate(`${originBase}/epg.xml`);
      }

      const primarySuggested =
        candidates[0] ||
        `${base}/xmltv.php?username=${encodeURIComponent(cleanUser || 'USERNAME')}&password=${encodeURIComponent(cleanPass || 'PASSWORD')}`;

      if (!cleanUser || !cleanPass) {
        res.json({
          found: false,
          verified: false,
          epgUrl: primarySuggested,
          candidates,
          format: 'inferred',
        });
        return;
      }

      let clientClosed = false;
      req.on('close', () => {
        clientClosed = true;
      });

      for (const candidateUrl of candidates) {
        if (clientClosed) return;
        const ctrl = new AbortController();
        const timer = setTimeout(() => ctrl.abort(), 3800);
        try {
          const upstream = await openHttpStream(
            candidateUrl,
            DEFAULT_HEADERS['User-Agent'],
            3500,
            ctrl.signal,
            3
          );
          const status = upstream.status;
          const ct = String(upstream.headers['content-type'] || '').toLowerCase();

          let headBuf = Buffer.alloc(0);
          await new Promise<void>((resolve) => {
            const finish = () => {
              try {
                upstream.stream.destroy();
              } catch {
                // ignore
              }
              resolve();
            };
            upstream.stream.on('data', (chunk: Buffer) => {
              headBuf = Buffer.concat([headBuf, chunk]);
              if (headBuf.length >= 2048) finish();
            });
            upstream.stream.once('end', finish);
            upstream.stream.once('error', finish);
            setTimeout(finish, 1800);
          });
          clearTimeout(timer);

          if (status >= 200 && status < 300 && headBuf.length > 0) {
            const isGzip = headBuf.length >= 2 && headBuf[0] === 0x1f && headBuf[1] === 0x8b;
            const headText = headBuf.toString('utf8', 0, Math.min(headBuf.length, 2048));
            const looksXmltv =
              isGzip ||
              /<\?xml|<tv[\s>]|<programme[\s>]/i.test(headText) ||
              ct.includes('xml') ||
              ct.includes('gzip');
            if (looksXmltv) {
              res.json({
                found: true,
                verified: true,
                epgUrl: upstream.finalUrl || candidateUrl,
                candidates,
                format: isGzip ? 'gzip' : 'xmltv',
              });
              return;
            }
          }
        } catch {
          clearTimeout(timer);
        }
      }

      res.json({
        found: false,
        verified: false,
        epgUrl: primarySuggested,
        candidates,
        format: 'inferred',
      });
    } catch (err: any) {
      res.status(502).json({ error: err?.message || 'Failed to detect EPG URL.' });
    }
  });

  const xtreamActionCache = new Map<string, { data: any; expiresAt: number }>();
  const xtreamActionStaleCache = new Map<string, { data: any; storedAt: number }>();
  const xtreamActionInFlight = new Map<string, Promise<{ status: number; data: any | null; error?: string }>>();
  const hostPacingQueue = new Map<string, Promise<void>>();
  const hostLastCallAt = new Map<string, number>();

  const runWithHostXtreamPacing = async <T>(hostname: string, task: () => Promise<T>): Promise<T> => {
    const hostKey = hostname.toLowerCase();
    const prev = hostPacingQueue.get(hostKey) || Promise.resolve();
    let releaseNext!: () => void;
    const nextGate = new Promise<void>((resolve) => {
      releaseNext = resolve;
    });
    hostPacingQueue.set(hostKey, nextGate);
    try {
      await prev;
      const elapsed = Date.now() - (hostLastCallAt.get(hostKey) || 0);
      if (elapsed < 120) {
        await new Promise((r) => setTimeout(r, 120 - elapsed));
      }
      hostLastCallAt.set(hostKey, Date.now());
      return await task();
    } finally {
      releaseNext();
      if (hostPacingQueue.get(hostKey) === nextGate) {
        hostPacingQueue.delete(hostKey);
      }
    }
  };

  const CACHEABLE_XTREAM_ACTIONS = new Set([
    'get_live_categories',
    'get_live_streams',
    'get_vod_categories',
    'get_vod_streams',
    'get_vod_info',
    'get_series_categories',
    'get_series',
    'get_series_info',
  ]);

  // Xtream Codes Generic Action Proxy (with per-host pacing, deduplication, and 429 stale fallback)
  app.post('/api/xtream/action', async (req: Request, res: Response) => {
    res.setHeader('Cache-Control', 'no-store');
    try {
      const { serverUrl, username, password, action, params } = req.body || {};
      if (!serverUrl || !username || !password || !action) {
        res.status(400).json({ error: 'Missing required Xtream parameters.' });
        return;
      }

      const base = normalizeServerUrl(String(serverUrl));
      const searchParams = new URLSearchParams({
        username: String(username),
        password: String(password),
        action: String(action),
      });

      if (params && typeof params === 'object') {
        for (const [key, val] of Object.entries(params)) {
          if (val !== undefined && val !== null && val !== '') {
            searchParams.set(key, String(val));
          }
        }
      }

      const target = `${base}/player_api.php?${searchParams.toString()}`;
      const safe = isSafePublicUrl(target);
      if (!safe) {
        res.status(400).json({ error: 'Invalid or restricted server URL.' });
        return;
      }

      const actionStr = String(action);
      const cacheKey = safe.toString();
      if (CACHEABLE_XTREAM_ACTIONS.has(actionStr)) {
        const hit = xtreamActionCache.get(cacheKey);
        if (hit && Date.now() < hit.expiresAt) {
          res.json(hit.data);
          return;
        }
      }

      let pending = xtreamActionInFlight.get(cacheKey);
      if (!pending) {
        pending = runWithHostXtreamPacing(safe.hostname, async () => {
          let { status, text } = await fetchUpstreamTextWithUAs(safe.toString(), 48000, 128 * 1024 * 1024);

          const parseActionTry = (raw: string) => {
            try {
              return parseXtreamJsonText(raw, true);
            } catch {
              return null;
            }
          };

          let data = status >= 200 && status < 300 ? parseActionTry(text) : null;
          // Do NOT probe alt panel_api.php endpoints when primary already answered HTTP 429 (rate-limited)
          if (data === null && status !== 429) {
            const originBase = safe.origin;
            const altTargets = [
              ...(originBase !== base ? [`${originBase}/player_api.php?${searchParams.toString()}`] : []),
              `${base}/panel_api.php?${searchParams.toString()}`,
              ...(originBase !== base ? [`${originBase}/panel_api.php?${searchParams.toString()}`] : []),
            ];
            for (const altTarget of altTargets) {
              const altSafe = isSafePublicUrl(altTarget);
              if (!altSafe) continue;
              try {
                const altRes = await fetchUpstreamTextWithUAs(altSafe.toString(), 28000, 128 * 1024 * 1024);
                if (altRes.status >= 200 && altRes.status < 300) {
                  const altData = parseActionTry(altRes.text);
                  if (altData !== null) {
                    status = altRes.status;
                    text = altRes.text;
                    data = altData;
                    break;
                  }
                } else if (altRes.status === 429) {
                  status = 429;
                  break;
                }
              } catch {
                // continue to next candidate
              }
            }
          }

          if (status < 200 || status >= 300) {
            return { status: status || 502, data: null, error: `Upstream HTTP ${status}` };
          }

          if (data === null) {
            data = parseXtreamJsonText(text, true);
          }
          return { status: 200, data };
        }).finally(() => {
          xtreamActionInFlight.delete(cacheKey);
        });
        xtreamActionInFlight.set(cacheKey, pending);
      }

      const outcome = await pending;
      if (outcome.status !== 200 || outcome.data === null) {
        if (CACHEABLE_XTREAM_ACTIONS.has(actionStr)) {
          const stale = xtreamActionStaleCache.get(cacheKey);
          if (stale && Date.now() - stale.storedAt < 30 * 60 * 1000) {
            res.json(stale.data);
            return;
          }
        }
        res.status(outcome.status || 502).json({ error: outcome.error || `Upstream HTTP ${outcome.status}` });
        return;
      }

      if (CACHEABLE_XTREAM_ACTIONS.has(actionStr)) {
        if (xtreamActionCache.size > 120) xtreamActionCache.clear();
        if (xtreamActionStaleCache.size > 200) xtreamActionStaleCache.clear();
        const ttlMs =
          actionStr === 'get_vod_info' || actionStr === 'get_series_info'
            ? 10 * 60 * 1000
            : 4 * 60 * 1000;
        xtreamActionCache.set(cacheKey, { data: outcome.data, expiresAt: Date.now() + ttlMs });
        xtreamActionStaleCache.set(cacheKey, { data: outcome.data, storedAt: Date.now() });
      }
      res.json(outcome.data);
    } catch (err: any) {
      const msg =
        err?.name === 'AbortError' || err?.name === 'TimeoutError'
          ? 'Request to IPTV server timed out.'
          : err?.message || 'Failed to fetch Xtream action.';
      res.status(502).json({ error: msg });
    }
  });

  // M3U Remote Playlist Fetcher
  app.post('/api/m3u/fetch', async (req: Request, res: Response) => {
    try {
      const { url } = req.body || {};
      if (!url) {
        res.status(400).json({ error: 'M3U URL is required.' });
        return;
      }
      const safe = isSafePublicUrl(String(url).trim());
      if (!safe) {
        res.status(400).json({ error: 'Invalid or restricted M3U URL.' });
        return;
      }

      const { status, text } = await fetchUpstreamTextWithUAs(safe.toString(), 45000, 96 * 1024 * 1024);

      if (status < 200 || status >= 300) {
        res.status(status || 502).json({ error: `Failed to fetch playlist (HTTP ${status})` });
        return;
      }

      res.json({ content: text });
    } catch (err: any) {
      const msg =
        err?.name === 'AbortError' || err?.name === 'TimeoutError'
          ? 'Fetching M3U playlist timed out.'
          : err?.message || 'Failed to fetch M3U playlist.';
      res.status(502).json({ error: msg });
    }
  });

  // =========================================================================
  // STALKER PORTAL / MINISTRA (MAG STB) AUTHENTICATION, CATALOG & LINK ENGINE
  // =========================================================================
  const STALKER_UA =
    'Mozilla/5.0 (QtEmbedded; U; Linux; C) AppleWebKit/533.3 (KHTML, like Gecko) MAG200 stbapp ver: 2 rev: 250 Safari/533.3';

  interface StalkerSessionEntry {
    portalUrl: string;
    apiEndpoint: string;
    referer: string;
    origin: string;
    macAddress: string;
    token: string;
    cookies: string;
    serialNumber: string;
    expDate: number | null;
    status: string;
    profileName: string;
    tariffPlan: string;
    expiresAt: number;
  }

  interface StalkerStreamHeaderCtx {
    headers: Record<string, string>;
    userAgent: string;
    expiresAt: number;
  }

  interface PlayableStreamContext {
    url: URL;
    isStalker: boolean;
    headers?: Record<string, string>;
    userAgent?: string;
  }

  const stalkerSessionCache = new Map<string, StalkerSessionEntry>();
  const stalkerVodLinkCache = new Map<string, { ctx: PlayableStreamContext; expiresAt: number }>();
  const stalkerStreamHeadersByUrl = new Map<string, StalkerStreamHeaderCtx>();
  const stalkerStreamHeadersByHost = new Map<string, StalkerStreamHeaderCtx>();
  const stalkerHostPreferredMode = new Map<
    string,
    { ua: string; headerMode: 'stalker' | 'cookie-only' | 'clean' }
  >();
  // Whenever a user starts a Live TV, Movie, or Series stream, yield background catalog pagination immediately
  let stalkerPlaybackPriorityUntil = 0;

  function rememberStalkerStreamHeaders(
    resolvedUrl: URL,
    headers: Record<string, string>,
    userAgent = STALKER_UA
  ) {
    const entry: StalkerStreamHeaderCtx = {
      headers,
      userAgent,
      expiresAt: Date.now() + 10 * 60 * 1000,
    };
    if (stalkerStreamHeadersByUrl.size > 300) stalkerStreamHeadersByUrl.clear();
    if (stalkerStreamHeadersByHost.size > 120) stalkerStreamHeadersByHost.clear();
    stalkerStreamHeadersByUrl.set(resolvedUrl.toString(), entry);
    stalkerStreamHeadersByHost.set(resolvedUrl.hostname.toLowerCase(), entry);
  }

  function lookupStalkerStreamHeaders(urlStr: string): StalkerStreamHeaderCtx | null {
    const now = Date.now();
    const exact = stalkerStreamHeadersByUrl.get(urlStr);
    if (exact && exact.expiresAt > now) return exact;
    try {
      const host = new URL(urlStr).hostname.toLowerCase();
      const byHost = stalkerStreamHeadersByHost.get(host);
      if (byHost && byHost.expiresAt > now) return byHost;
    } catch {
      // ignore
    }
    return null;
  }

  const stalkerSessionInFlight = new Map<string, Promise<StalkerSessionEntry>>();
  const stalkerVodRawCache = new Map<
    string,
    {
      categories: Array<{ category_id: string; category_name: string; itemCount?: number }>;
      items: any[];
      totalItems: number;
      nextPage: number;
      hasMore: boolean;
      totalPages: number;
      expiresAt: number;
    }
  >();
  // Fast in-memory Stalker speed caches: working param styles, categories, category counts, and individual pages
  type StalkerParamStyle = 'clean' | 'genre' | 'legacy' | 'movie_zero';
  const stalkerParamStyleCache = new Map<string, StalkerParamStyle>();
  const stalkerCategoriesCache = new Map<
    string,
    { categories: Array<{ category_id: string; category_name: string; itemCount?: number }>; expiresAt: number }
  >();
  const stalkerCategoryCountsCache = new Map<
    string,
    { counts: Map<string, number>; expiresAt: number }
  >();
  const stalkerPageCache = new Map<string, { data: any; expiresAt: number }>();

  function getCachedStalkerPage(key: string): any | null {
    const entry = stalkerPageCache.get(key);
    if (!entry) return null;
    if (entry.expiresAt <= Date.now()) {
      stalkerPageCache.delete(key);
      return null;
    }
    return entry.data;
  }

  function setCachedStalkerPage(key: string, data: any, ttlMs = 150_000) {
    if (stalkerPageCache.size > 3200) {
      // Evict oldest ~600 entries instead of wiping the whole cache
      let removed = 0;
      for (const k of stalkerPageCache.keys()) {
        stalkerPageCache.delete(k);
        removed += 1;
        if (removed >= 600) break;
      }
    }
    stalkerPageCache.set(key, { data, expiresAt: Date.now() + ttlMs });
  }

  function normalizeMacAddress(raw: unknown): string | null {
    const str = String(raw || '').trim();
    if (!str || str.length > 32) return null;
    const stripped = str.replace(/[\s:\-]/g, '');
    if (!/^[0-9A-Fa-f]{12}$/.test(stripped)) return null;
    const pairs = stripped.toUpperCase().match(/.{2}/g);
    return pairs ? pairs.join(':') : null;
  }

  function sanitizeStalkerSerial(raw: unknown): string {
    const str = String(raw || '')
      .trim()
      .replace(/[^A-Za-z0-9\-_]/g, '')
      .slice(0, 40);
    return str || '0000000000000';
  }

  function buildStalkerBaseCookie(
    macAddress: string,
    extraCookie?: string,
    encodeMac = true
  ): string {
    const macVal = encodeMac ? encodeURIComponent(macAddress) : macAddress;
    const base = `mac=${macVal}; stb_lang=en; timezone=GMT`;
    if (!extraCookie) return base;
    return mergeCookieHeader(base, [extraCookie]) || base;
  }

  function normalizeStalkerPortalUrl(raw: unknown): string | null {
    let clean = String(raw || '').trim().replace(/^["']+|["']+$/g, '');
    if (!clean) return null;
    if (!/^https?:\/\//i.test(clean)) {
      clean = `http://${clean}`;
    }
    const safe = isSafePublicUrl(clean);
    return safe ? safe.toString().replace(/\/+$/, '') : null;
  }

  function resolveStalkerCandidateEndpoints(rawPortalUrl: string): {
    endpoints: string[];
    referer: string;
    origin: string;
  } | null {
    const safe = isSafePublicUrl(rawPortalUrl);
    if (!safe) return null;

    const origin = safe.origin;
    const pathname = safe.pathname.replace(/\/+$/, '');
    const strippedC = pathname.replace(/\/c$/i, '').replace(/\/+$/, '');
    const candidates: string[] = [];

    const addCandidate = (urlStr: string) => {
      const checked = isSafePublicUrl(urlStr);
      if (checked) {
        const s = checked.toString();
        if (!candidates.includes(s)) candidates.push(s);
      }
    };

    if (/\.php$/i.test(pathname)) {
      addCandidate(`${origin}${pathname}`);
    }
    if (strippedC && !/\.php$/i.test(strippedC)) {
      addCandidate(`${origin}${strippedC}/server/load.php`);
      addCandidate(`${origin}${strippedC}/portal.php`);
    }
    addCandidate(`${origin}/portal.php`);
    addCandidate(`${origin}/stalker_portal/server/load.php`);
    addCandidate(`${origin}/server/load.php`);
    addCandidate(`${origin}/c/portal.php`);
    addCandidate(`${origin}/c/server/load.php`);
    addCandidate(`${origin}/stalker_portal/portal.php`);

    const referer =
      strippedC && !/\.php$/i.test(strippedC) ? `${origin}${strippedC}/c/` : `${origin}/c/`;
    return { endpoints: candidates, referer, origin };
  }

  async function discoverRedirectedPortalUrl(rawPortalUrl: string): Promise<string | null> {
    const safe = isSafePublicUrl(rawPortalUrl);
    if (!safe) return null;
    const probeUrl = safe.pathname === '/' || !safe.pathname ? `${safe.origin}/c/` : safe.toString();
    const ctrl = new AbortController();
    const timer = setTimeout(() => ctrl.abort(), 5000);
    try {
      const res = await openHttpStream(probeUrl, STALKER_UA, 5000, ctrl.signal, 4, {
        Accept: 'text/html,*/*',
      });
      res.stream.destroy();
      clearTimeout(timer);
      const finalClean = (res.finalUrl || '').replace(/\/+$/, '');
      if (finalClean && finalClean !== rawPortalUrl.replace(/\/+$/, '') && isSafePublicUrl(finalClean)) {
        return finalClean;
      }
    } catch {
      clearTimeout(timer);
    }
    return null;
  }

  function parseStalkerExpiration(raw: unknown): number | null {
    if (raw === null || raw === undefined) return null;
    const str = String(raw).trim();
    if (!str || str === '0' || /^unlimited$/i.test(str) || /^null$/i.test(str)) return null;
    if (/^\d{9,13}$/.test(str)) {
      const num = Number(str);
      if (!Number.isFinite(num) || num <= 0) return null;
      return num > 1e12 ? Math.floor(num / 1000) : Math.floor(num);
    }
    const parsed = Date.parse(str);
    if (Number.isFinite(parsed) && parsed > 0) {
      return Math.floor(parsed / 1000);
    }
    return null;
  }

  function isLocalhostUrl(urlStr: string): boolean {
    try {
      const u = new URL(urlStr);
      const h = u.hostname.toLowerCase();
      return h === 'localhost' || h === '127.0.0.1' || h === '0.0.0.0' || h === '::1';
    } catch {
      return true;
    }
  }

  function isLocalhostChannelPlaceholder(urlStr: string): boolean {
    try {
      const u = new URL(urlStr);
      const h = u.hostname.toLowerCase();
      return (
        (h === 'localhost' || h === '127.0.0.1' || h === '0.0.0.0' || h === '::1') &&
        /^\/ch\/\d+_?$/i.test(u.pathname)
      );
    } catch {
      return true;
    }
  }

  function extractStalkerCmdUrl(
    rawCmd: unknown,
    origin: string,
    allowRewriteLocalhostCh = false
  ): string | null {
    const str = String(rawCmd || '')
      .replace(/\\+\//g, '/')
      .trim();
    if (!str) return null;

    const cleaned = str
      .replace(/^(?:ffmpeg|ffrt\d*|auto|ext|solution=\S+)\s+/i, '')
      .trim();

    const httpMatch = cleaned.match(/https?:\/\/[^\s"'<>]+/i) || str.match(/https?:\/\/[^\s"'<>]+/i);
    if (httpMatch) {
      const candidate = httpMatch[0];
      // Some misconfigured portals return "http://localhost/play/live.php?..." instead of their public host
      try {
        const parsed = new URL(candidate);
        const h = parsed.hostname.toLowerCase();
        if (h === 'localhost' || h === '127.0.0.1' || h === '0.0.0.0') {
          const isChPlaceholder = /^\/ch\/\d+_?$/i.test(parsed.pathname);
          if (
            (allowRewriteLocalhostCh && isChPlaceholder) ||
            (!isChPlaceholder &&
              (parsed.pathname.includes('/play/') ||
                parsed.pathname.includes('/live/') ||
                parsed.pathname.includes('/movie/') ||
                parsed.pathname.includes('/series/') ||
                parsed.pathname.includes('/vod/') ||
                /\.(m3u8|ts|mp4|mkv|avi|flv)$/i.test(parsed.pathname)))
          ) {
            return `${origin}${parsed.pathname}${parsed.search}`;
          }
        }
      } catch {
        // ignore
      }
      return candidate;
    }
    if (/^https?:\/\//i.test(cleaned)) {
      return cleaned;
    }
    if (cleaned.startsWith('/') && !/^\/media\/file_/i.test(cleaned) && !/^\/ch\/\d+_?$/i.test(cleaned)) {
      return `${origin}${cleaned}`;
    }
    if (/^(?:play|live|movie|series|vod)\//i.test(cleaned)) {
      return `${origin}/${cleaned}`;
    }
    return null;
  }

  function resolveStalkerLogo(rawLogo: unknown, origin: string): string | undefined {
    const logo = String(rawLogo || '').trim();
    if (!logo) return undefined;
    if (/^https?:\/\//i.test(logo)) return logo;
    if (logo.startsWith('//')) return `http:${logo}`;
    if (logo.startsWith('/')) return `${origin}${logo}`;
    return `${origin}/stalker_portal/misc/logos/320/${logo}`;
  }

  function buildStalkerDescriptorUrl(
    portalUrl: string,
    macAddress: string,
    type: 'itv' | 'vod' | 'series',
    cmd: string,
    opts?: {
      episode?: string;
      movieId?: string;
      seasonId?: string;
      episodeId?: string;
      serialNumber?: string;
      sourceType?: 'vod' | 'series';
    }
  ): string {
    const qs = new URLSearchParams({
      portal: portalUrl,
      mac: macAddress,
      type,
      cmd,
    });
    if (opts?.episode) qs.set('episode', opts.episode);
    if (opts?.movieId) qs.set('mid', opts.movieId);
    if (opts?.seasonId) qs.set('sid', opts.seasonId);
    if (opts?.episodeId) qs.set('eid', opts.episodeId);
    if (opts?.serialNumber && opts.serialNumber !== '0000000000000') {
      qs.set('sn', opts.serialNumber);
    }
    if (opts?.sourceType) qs.set('src', opts.sourceType);
    return `stalker://play?${qs.toString()}`;
  }

  async function stalkerFetchJson(
    apiEndpoint: string,
    macAddress: string,
    token: string,
    params: Record<string, string>,
    referer: string,
    timeoutMs = 15000,
    cookieHeader?: string,
    useKeepAlive = false
  ): Promise<{ status: number; data: any; rawText: string; setCookies?: string | string[] }> {
    const safeEp = isSafePublicUrl(apiEndpoint);
    if (!safeEp) {
      throw new Error('Invalid or restricted Stalker Portal URL.');
    }

    const reqUrl = new URL(safeEp.toString());
    const qsParts: string[] = [];
    for (const [k, v] of Object.entries(params)) {
      // Preserve literal '*' (never %2A) because PHP/Nginx Stalker routers check category === '*'
      const encodedVal = v === '*' ? '*' : encodeURIComponent(v);
      qsParts.push(`${encodeURIComponent(k)}=${encodedVal}`);
    }
    if (!Object.prototype.hasOwnProperty.call(params, 'JsHttpRequest')) {
      qsParts.push('JsHttpRequest=1-xml');
    }
    const finalReqUrl = `${reqUrl.origin}${reqUrl.pathname}?${qsParts.join('&')}`;

    const headers: Record<string, string> = {
      Accept: '*/*',
      'Accept-Encoding': 'gzip, deflate, br',
      'X-User-Agent': 'Model: MAG250; Link: WiFi',
      Cookie: cookieHeader || buildStalkerBaseCookie(macAddress),
      Referer: referer,
    };
    if (token) {
      headers.Authorization = `Bearer ${token}`;
    }

    const ctrl = new AbortController();
    const timer = setTimeout(() => ctrl.abort(), timeoutMs);
    try {
      const upstream = await openHttpStream(
        finalReqUrl,
        STALKER_UA,
        timeoutMs,
        ctrl.signal,
        4,
        headers,
        undefined,
        undefined,
        useKeepAlive
      );
      const decompressed = wrapDecompressedStream(upstream.stream, upstream.headers);
      const text = await readStreamText(decompressed, 48 * 1024 * 1024);
      clearTimeout(timer);

      const trimmed = text.replace(/^\uFEFF/, '').trim();
      let data: any = null;
      if (trimmed) {
        try {
          data = JSON.parse(trimmed);
        } catch {
          const firstBrace = trimmed.indexOf('{');
          const lastBrace = trimmed.lastIndexOf('}');
          if (firstBrace !== -1 && lastBrace > firstBrace) {
            try {
              data = JSON.parse(trimmed.slice(firstBrace, lastBrace + 1));
            } catch {
              data = null;
            }
          }
        }
      }
      return {
        status: upstream.status,
        data,
        rawText: trimmed,
        setCookies: upstream.headers['set-cookie'],
      };
    } catch (err) {
      clearTimeout(timer);
      throw err;
    }
  }

  function isStalkerAuthFailure(res: { status: number; data: any; rawText: string }): boolean {
    if (res.status === 401 || res.status === 403) return true;
    if (/Authorization failed/i.test(res.rawText)) return true;
    const js = res.data?.js;
    if (js && typeof js === 'object' && /Authorization failed/i.test(String(js.msg || ''))) {
      return true;
    }
    return false;
  }

  async function stalkerEnsureSession(
    rawPortalUrl: string,
    rawMac: string,
    rawSerial?: string,
    forceRefresh = false
  ): Promise<StalkerSessionEntry> {
    const portalUrl = normalizeStalkerPortalUrl(rawPortalUrl);
    if (!portalUrl) {
      throw new Error('Invalid or restricted Stalker Portal URL.');
    }
    const macAddress = normalizeMacAddress(rawMac);
    if (!macAddress) {
      throw new Error('Invalid MAC Address format. Use XX:XX:XX:XX:XX:XX.');
    }
    const serialNumber = sanitizeStalkerSerial(rawSerial);
    const cacheKey = `${portalUrl}|${macAddress}`;

    if (!forceRefresh) {
      const cached = stalkerSessionCache.get(cacheKey);
      if (cached && cached.expiresAt > Date.now()) {
        return cached;
      }
    }

    // Coalesce concurrent handshakes for the same portal+MAC so parallel requests never invalidate each other's token!
    const inFlight = stalkerSessionInFlight.get(cacheKey);
    if (inFlight) {
      return inFlight;
    }

    const doHandshake = async (): Promise<StalkerSessionEntry> => {
      const resolved = resolveStalkerCandidateEndpoints(portalUrl);
      if (!resolved || resolved.endpoints.length === 0) {
        throw new Error('Invalid Stalker Portal URL.');
      }

      const tryEndpoints = async (
        endpoints: string[],
        referer: string,
        origin: string
      ): Promise<{ entry?: StalkerSessionEntry; lastErr: string }> => {
        let localErr = 'Could not complete Stalker handshake with portal.';

        for (const endpoint of endpoints) {
          for (const encodeMac of [true, false]) {
            try {
              let sessionCookie = buildStalkerBaseCookie(macAddress, undefined, encodeMac);
              const hs = await stalkerFetchJson(
                endpoint,
                macAddress,
                '',
                { type: 'stb', action: 'handshake', token: '', prehash: '' },
                referer,
                11000,
                sessionCookie
              );

              if (hs.setCookies) {
                sessionCookie = mergeCookieHeader(sessionCookie, hs.setCookies) || sessionCookie;
              }

              let token = String(hs.data?.js?.token || hs.data?.token || '')
                .replace(/[\r\n\0]/g, '')
                .trim()
                .slice(0, 512);
              const randomVal = String(hs.data?.js?.random || '').trim();

              if (!token) {
                if (hs.status === 403 || hs.status === 401) {
                  localErr = `Portal rejected MAC address (HTTP ${hs.status}).`;
                }
                // Only retry raw unencoded MAC if endpoint responded 200 (reachable PHP endpoint)
                if (hs.status !== 200) break;
                continue;
              }

              const metricsJson = JSON.stringify({
                mac: macAddress,
                sn: serialNumber,
                model: 'MAG250',
                type: 'STB',
                uid: '',
                random: randomVal,
              });

              const fetchProfile = async (authSecondStep: '0' | '1', minimal = false) => {
                const ts = String(Math.floor(Date.now() / 1000));
                const params: Record<string, string> = minimal
                  ? {
                      type: 'stb',
                      action: 'get_profile',
                      hd: '1',
                      sn: serialNumber,
                      stb_type: 'MAG250',
                      client_type: 'STB',
                      auth_second_step: authSecondStep,
                      not_valid_token: '0',
                    }
                  : {
                      type: 'stb',
                      action: 'get_profile',
                      hd: '1',
                      ver: 'ImageDescription: 0.2.18-r14-pub-250; ImageDate: Fri Jan 15 15:20:44 EET 2016; PORTAL version: 5.1.0; API Version: JS API version: 328; STB API version: 134; Player Engine version: 0x566',
                      num_banks: '2',
                      sn: serialNumber,
                      stb_type: 'MAG250',
                      client_type: 'STB',
                      image_version: '218',
                      video_out: 'hdmi',
                      device_id: '',
                      device_id2: '',
                      signature: '',
                      auth_second_step: authSecondStep,
                      hw_version: '1.7-BD-00',
                      not_valid_token: '0',
                      metrics: metricsJson,
                      hw_version_2: '',
                      timestamp: ts,
                      api_signature: '263',
                      prehash: '',
                    };
                return stalkerFetchJson(
                  endpoint,
                  macAddress,
                  token,
                  params,
                  referer,
                  11000,
                  sessionCookie
                );
              };

              let profRes = await fetchProfile('1', false);
              if (profRes.setCookies) {
                sessionCookie = mergeCookieHeader(sessionCookie, profRes.setCookies) || sessionCookie;
              }

              let profileObj = profRes.data?.js;
              if (
                !profileObj ||
                profileObj === false ||
                profileObj?.msg === 'Authorization failed.'
              ) {
                profRes = await fetchProfile('0', false);
                if (profRes.setCookies) {
                  sessionCookie = mergeCookieHeader(sessionCookie, profRes.setCookies) || sessionCookie;
                }
                profileObj = profRes.data?.js;
              }

              if (
                !profileObj ||
                profileObj === false ||
                profileObj?.msg === 'Authorization failed.'
              ) {
                profRes = await fetchProfile('0', true);
                if (profRes.setCookies) {
                  sessionCookie = mergeCookieHeader(sessionCookie, profRes.setCookies) || sessionCookie;
                }
                profileObj = profRes.data?.js;
              }

              if (
                !profileObj ||
                profileObj === false ||
                profileObj?.msg === 'Authorization failed.' ||
                isStalkerAuthFailure(profRes)
              ) {
                // Some lightweight Xtream-MAG portals accept handshake token directly on get_genres even if get_profile returns empty
                const probeGenres = await stalkerFetchJson(
                  endpoint,
                  macAddress,
                  token,
                  { type: 'itv', action: 'get_genres' },
                  referer,
                  8000,
                  sessionCookie
                ).catch(() => ({ status: 0, data: null, rawText: '' }));
                const probedItems = extractStalkerListItems(probeGenres.data);
                if (probedItems.length === 0 || isStalkerAuthFailure(probeGenres)) {
                  localErr = 'MAC address is not authorized on this Stalker Portal.';
                  continue;
                }
                profileObj = { status: 'Active' };
              }

              if (profileObj?.token && typeof profileObj.token === 'string' && profileObj.token.trim()) {
                token = profileObj.token.replace(/[\r\n\0]/g, '').trim().slice(0, 512);
              }

              let accountInfo: any = null;
              try {
                const accRes = await stalkerFetchJson(
                  endpoint,
                  macAddress,
                  token,
                  { type: 'account_info', action: 'get_main_info' },
                  referer,
                  7000,
                  sessionCookie
                );
                if (accRes.setCookies) {
                  sessionCookie = mergeCookieHeader(sessionCookie, accRes.setCookies) || sessionCookie;
                }
                if (accRes.data?.js && typeof accRes.data.js === 'object') {
                  accountInfo = accRes.data.js;
                }
              } catch {
                // Optional endpoint
              }

              const expDate =
                parseStalkerExpiration(accountInfo?.phone) ??
                parseStalkerExpiration(accountInfo?.expire_billing_date) ??
                parseStalkerExpiration(accountInfo?.end_date) ??
                parseStalkerExpiration(profileObj?.expire_billing_date) ??
                parseStalkerExpiration(profileObj?.phone) ??
                null;

              const rawStatus = String(
                accountInfo?.account_status ||
                  profileObj?.status ||
                  (profileObj?.blocked ? 'Blocked' : 'Active')
              ).trim();
              const status =
                rawStatus === '0' || /^active$/i.test(rawStatus) || rawStatus === '1'
                  ? 'Active'
                  : rawStatus || 'Active';

              const entry: StalkerSessionEntry = {
                portalUrl,
                apiEndpoint: endpoint,
                referer,
                origin,
                macAddress,
                token,
                cookies: sessionCookie,
                serialNumber,
                expDate,
                status,
                profileName: String(profileObj?.fname || accountInfo?.fname || '').trim(),
                tariffPlan: String(
                  accountInfo?.tariff_plan || profileObj?.tariff_plan_name || ''
                ).trim(),
                expiresAt: Date.now() + 8 * 60 * 1000,
              };

              if (stalkerSessionCache.size > 80) stalkerSessionCache.clear();
              stalkerSessionCache.set(cacheKey, entry);
              return { entry, lastErr: '' };
            } catch (err: any) {
              localErr = err?.message || localErr;
              break;
            }
          }
        }
        return { lastErr: localErr };
      };

      const firstTry = await tryEndpoints(resolved.endpoints, resolved.referer, resolved.origin);
      if (firstTry.entry) return firstTry.entry;

      // Fallback: follow HTTP 301/302 redirect on portalUrl (e.g. /c/ -> other-domain/stalker_portal/c/)
      const redirectedUrl = await discoverRedirectedPortalUrl(portalUrl);
      if (redirectedUrl) {
        const redirResolved = resolveStalkerCandidateEndpoints(redirectedUrl);
        if (redirResolved) {
          const freshEndpoints = redirResolved.endpoints.filter(
            (e) => !resolved.endpoints.includes(e)
          );
          if (freshEndpoints.length > 0) {
            const secondTry = await tryEndpoints(
              freshEndpoints,
              redirResolved.referer,
              redirResolved.origin
            );
            if (secondTry.entry) return secondTry.entry;
          }
        }
      }

      throw new Error(firstTry.lastErr);
    };

    const promise = doHandshake().finally(() => {
      if (stalkerSessionInFlight.get(cacheKey) === promise) {
        stalkerSessionInFlight.delete(cacheKey);
      }
    });
    stalkerSessionInFlight.set(cacheKey, promise);
    return promise;
  }

  async function stalkerApiCall(
    sessionRef: { current: StalkerSessionEntry },
    params: Record<string, string>,
    timeoutMs = 15000,
    useKeepAlive = false
  ): Promise<{ status: number; data: any; rawText: string }> {
    const s = sessionRef.current;
    let res = await stalkerFetchJson(
      s.apiEndpoint,
      s.macAddress,
      s.token,
      params,
      s.referer,
      timeoutMs,
      s.cookies,
      useKeepAlive
    );
    if (res.setCookies) {
      s.cookies = mergeCookieHeader(s.cookies, res.setCookies) || s.cookies;
    }

    const shouldRefreshSession =
      isStalkerAuthFailure(res) ||
      (!res.data && res.status >= 400 && res.status !== 429 && res.status !== 502 && res.status !== 503 && res.status !== 504);

    // Avoid invalidating an active playback token from background keep-alive pagination during playback startup
    if (shouldRefreshSession && !(useKeepAlive && Date.now() < stalkerPlaybackPriorityUntil)) {
      const refreshed = await stalkerEnsureSession(
        s.portalUrl,
        s.macAddress,
        s.serialNumber,
        true
      );
      sessionRef.current = refreshed;
      res = await stalkerFetchJson(
        refreshed.apiEndpoint,
        refreshed.macAddress,
        refreshed.token,
        params,
        refreshed.referer,
        timeoutMs,
        refreshed.cookies,
        false
      );
      if (res.setCookies) {
        refreshed.cookies = mergeCookieHeader(refreshed.cookies, res.setCookies) || refreshed.cookies;
      }
    }
    return res;
  }

  function extractStalkerListItems(data: any): any[] {
    if (!data) return [];
    const js = data.js ?? data;
    if (Array.isArray(js)) return js;
    if (Array.isArray(js?.data)) return js.data;
    if (js?.data && typeof js.data === 'object') {
      return Object.values(js.data).filter((v) => v && typeof v === 'object');
    }
    // Handle PHP associative-array objects like { "1": { id: "1", title: "..." }, "2": ... }
    if (js && typeof js === 'object' && !('data' in js) && !('token' in js) && !('msg' in js)) {
      const vals = Object.values(js);
      if (vals.length > 0 && vals.every((v) => v && typeof v === 'object' && !Array.isArray(v))) {
        return vals;
      }
    }
    return [];
  }

  async function stalkerCreateLink(
    rawPortalUrl: string,
    rawMac: string,
    streamType: 'itv' | 'vod' | 'series',
    rawCmd: string,
    opts?: {
      episode?: string;
      movieId?: string;
      seasonId?: string;
      episodeId?: string;
      serialNumber?: string;
      sourceType?: 'vod' | 'series';
      bypassCache?: boolean;
    }
  ): Promise<PlayableStreamContext | null> {
    const portalUrl = normalizeStalkerPortalUrl(rawPortalUrl);
    const macAddress = normalizeMacAddress(rawMac);
    const cmd = String(rawCmd || '').trim();
    if (!portalUrl || !macAddress || !cmd) return null;

    // Give active playback priority over any background Stalker pagination workers
    stalkerPlaybackPriorityUntil = Math.max(stalkerPlaybackPriorityUntil, Date.now() + 7000);

    // Only cache VOD/Series links briefly for HTTP Range seeking; NEVER cache Live TV single-use play_tokens!
    const isVodLike = streamType !== 'itv';
    const linkCacheKey = `${portalUrl}|${macAddress}|${streamType}|${cmd}|${opts?.episode || ''}|${opts?.movieId || ''}|${opts?.seasonId || ''}|${opts?.episodeId || ''}`;
    if (isVodLike && !opts?.bypassCache) {
      const cached = stalkerVodLinkCache.get(linkCacheKey);
      if (cached && cached.expiresAt > Date.now()) {
        return cached.ctx;
      }
    }

    const attemptCreate = async (forceRefresh: boolean): Promise<PlayableStreamContext | null> => {
      const session = await stalkerEnsureSession(
        portalUrl,
        macAddress,
        opts?.serialNumber,
        forceRefresh
      );

      const streamHeaders: Record<string, string> = {
        Cookie: session.cookies || buildStalkerBaseCookie(session.macAddress),
        Referer: session.referer,
        'X-User-Agent': 'Model: MAG250; Link: WiFi',
      };

      const wrapUrl = (urlObj: URL): PlayableStreamContext => {
        rememberStalkerStreamHeaders(urlObj, streamHeaders, STALKER_UA);
        return {
          url: urlObj,
          isStalker: true,
          headers: streamHeaders,
          userAgent: STALKER_UA,
        };
      };

      const parseCreateLinkResponseUrl = (data: any): URL | null => {
        const js = data?.js;
        const rawCandidates: unknown[] = [
          typeof js === 'string' ? js : null,
          js?.cmd,
          js?.url,
          data?.cmd,
          data?.url,
        ];
        for (const rawCand of rawCandidates) {
          if (!rawCand) continue;
          const extracted = extractStalkerCmdUrl(rawCand, session.origin, false);
          if (extracted && !isLocalhostUrl(extracted)) {
            const safeResolved = isSafePublicUrl(extracted);
            if (safeResolved) return safeResolved;
          }
        }
        // Last resort if create_link returned http://localhost/ch/12345_ on a misconfigured portal
        for (const rawCand of rawCandidates) {
          if (!rawCand) continue;
          const rewritten = extractStalkerCmdUrl(rawCand, session.origin, true);
          if (rewritten && !isLocalhostUrl(rewritten)) {
            const safeResolved = isSafePublicUrl(rewritten);
            if (safeResolved) return safeResolved;
          }
        }
        return null;
      };

      const tryCreateLinkApi = async (
        apiType: 'itv' | 'vod' | 'series',
        candidateCmd: string,
        episodeNum?: string
      ): Promise<URL | null> => {
        const cleanCand = candidateCmd.trim();
        if (!cleanCand) return null;

        const paramSets: Array<Record<string, string>> = [
          {
            type: apiType,
            action: 'create_link',
            cmd: cleanCand,
            ...(episodeNum ? { series: episodeNum } : {}),
            forced_storage: '0',
            disable_ad: '0',
            download: '0',
            force_ch_link_check: '0',
          },
          {
            type: apiType,
            action: 'create_link',
            cmd: cleanCand,
            ...(episodeNum ? { series: episodeNum } : {}),
          },
        ];

        for (const params of paramSets) {
          const res = await stalkerFetchJson(
            session.apiEndpoint,
            session.macAddress,
            session.token,
            params,
            session.referer,
            12000,
            session.cookies
          );
          if (res.setCookies) {
            session.cookies = mergeCookieHeader(session.cookies, res.setCookies) || session.cookies;
            streamHeaders.Cookie = session.cookies;
          }
          const resolvedUrl = parseCreateLinkResponseUrl(res.data);
          if (resolvedUrl) return resolvedUrl;
          // If the server explicitly returned Authorization failed, stop trying param variants so forceRefresh runs
          if (isStalkerAuthFailure(res)) return null;
        }
        return null;
      };

      const fetchVodOrEpisodeFileCmds = async (
        lookupType: 'vod' | 'series',
        mid: string,
        sid?: string,
        eid?: string
      ): Promise<string[]> => {
        // Try clean params first (WITHOUT movie_id/season_id/episode_id='0' traps!), then legacy '0' fallback
        const attempts: Array<Record<string, string>> = [
          {
            type: lookupType,
            action: 'get_ordered_list',
            movie_id: mid,
            ...(sid ? { season_id: sid } : {}),
            ...(eid ? { episode_id: eid } : {}),
            p: '1',
          },
          {
            type: lookupType,
            action: 'get_ordered_list',
            movie_id: mid,
            season_id: sid || '0',
            episode_id: eid || '0',
            p: '1',
          },
        ];
        for (const params of attempts) {
          try {
            const fileRes = await stalkerFetchJson(
              session.apiEndpoint,
              session.macAddress,
              session.token,
              params,
              session.referer,
              11000,
              session.cookies,
              false
            );
            const files = extractStalkerListItems(fileRes.data);
            const firstFile = files[0];
            if (firstFile) {
              const out: string[] = [];
              const rawFileCmd = String(firstFile.cmd || '').trim();
              if (rawFileCmd) out.push(rawFileCmd);
              if (firstFile.id) {
                const filePathCmd = `/media/file_${firstFile.id}.mpg`;
                if (!out.includes(filePathCmd)) out.push(filePathCmd);
              }
              if (out.length > 0) return out;
            }
          } catch {
            // try next
          }
        }
        return [];
      };

      // Step 1: Resolve 2-step VOD movie file or 3-level Series episode file if needed
      let effectiveCmd = cmd;
      let extraLookupCmds: string[] = [];
      const effectiveEpisode = opts?.episode;

      if (streamType === 'vod' && (cmd.startsWith('vod_id:') || !cmd || cmd === 'vod_lookup')) {
        const mid = cmd.startsWith('vod_id:') ? cmd.slice(7) : opts?.movieId || '';
        if (mid) {
          const foundCmds = await fetchVodOrEpisodeFileCmds('vod', mid);
          if (foundCmds.length > 0) {
            effectiveCmd = foundCmds[0];
            extraLookupCmds = foundCmds.slice(1);
          }
        }
      } else if (
        streamType === 'series' &&
        cmd === 'ep_lookup' &&
        opts?.movieId &&
        opts?.seasonId &&
        opts?.episodeId
      ) {
        const lookupTypes: Array<'vod' | 'series'> =
          opts.sourceType === 'vod' ? ['vod', 'series'] : ['series', 'vod'];
        for (const lt of lookupTypes) {
          const foundCmds = await fetchVodOrEpisodeFileCmds(
            lt,
            opts.movieId,
            opts.seasonId,
            opts.episodeId
          );
          if (foundCmds.length > 0) {
            effectiveCmd = foundCmds[0];
            extraLookupCmds = foundCmds.slice(1);
            break;
          }
        }
      }

      // Step 2: Call create_link (for series, try sourceType first, then the other)
      const apiTypesToTry: Array<'itv' | 'vod' | 'series'> =
        streamType === 'itv'
          ? ['itv']
          : streamType === 'vod'
            ? ['vod']
            : opts?.sourceType === 'series'
              ? ['series', 'vod']
              : ['vod', 'series'];

      const stripCmdPrefix = (c: string) =>
        c.replace(/^(?:ffmpeg|ffrt\d*|auto|ext|solution=\S+)\s+/i, '').trim();

      const rawCmdCandidates = [effectiveCmd, ...extraLookupCmds];
      const cmdVariants = Array.from(
        new Set(
          rawCmdCandidates
            .flatMap((c) => [c, stripCmdPrefix(c)])
            .filter((c) => Boolean(c) && !c.startsWith('vod_id:') && c !== 'ep_lookup')
        )
      );

      for (const apiType of apiTypesToTry) {
        for (const candCmd of cmdVariants) {
          const resolved = await tryCreateLinkApi(apiType, candCmd, effectiveEpisode);
          if (resolved) return wrapUrl(resolved);
        }
      }

      // Step 3: For VOD or Series, if direct create_link failed on initial cmd, try 2-step movie_id/episode file lookup
      if (streamType === 'vod' && opts?.movieId && !cmd.startsWith('vod_id:')) {
        const fileCmds = await fetchVodOrEpisodeFileCmds('vod', opts.movieId);
        for (const fileCmd of fileCmds) {
          if (fileCmd && fileCmd !== effectiveCmd) {
            effectiveCmd = fileCmd;
            const resolved = await tryCreateLinkApi('vod', fileCmd);
            if (resolved) return wrapUrl(resolved);
          }
        }
      } else if (streamType === 'series' && opts?.movieId && cmd !== 'ep_lookup') {
        const lookupTypes: Array<'vod' | 'series'> =
          opts.sourceType === 'vod' ? ['vod', 'series'] : ['series', 'vod'];
        for (const lt of lookupTypes) {
          const fileCmds = await fetchVodOrEpisodeFileCmds(
            lt,
            opts.movieId,
            opts.seasonId,
            opts.episodeId
          );
          for (const fileCmd of fileCmds) {
            if (fileCmd && fileCmd !== effectiveCmd) {
              effectiveCmd = fileCmd;
              for (const apiType of apiTypesToTry) {
                const resolved = await tryCreateLinkApi(apiType, fileCmd, effectiveEpisode);
                if (resolved) return wrapUrl(resolved);
              }
            }
          }
          if (fileCmds.length > 0) break;
        }
      }

      // Step 4: Fallback if cmd (or resolved fileCmd) itself already contains a valid public stream URL (NOT localhost placeholder)
      for (const cand of [effectiveCmd, ...extraLookupCmds, cmd]) {
        const directFromCmd = extractStalkerCmdUrl(cand, session.origin, false);
        if (directFromCmd && !isLocalhostUrl(directFromCmd) && !isLocalhostChannelPlaceholder(directFromCmd)) {
          const safeDirect = isSafePublicUrl(directFromCmd);
          if (safeDirect) return wrapUrl(safeDirect);
        }
      }

      return null;
    };

    try {
      let resolvedCtx = await attemptCreate(false);
      if (!resolvedCtx) {
        resolvedCtx = await attemptCreate(true);
      }
      if (resolvedCtx && isVodLike) {
        if (stalkerVodLinkCache.size > 120) stalkerVodLinkCache.clear();
        stalkerVodLinkCache.set(linkCacheKey, {
          ctx: resolvedCtx,
          expiresAt: Date.now() + 25_000,
        });
      }
      return resolvedCtx;
    } catch {
      return null;
    }
  }

  async function resolvePlayableStreamContext(
    rawUrl: string,
    opts?: { bypassStalkerCache?: boolean }
  ): Promise<PlayableStreamContext | null> {
    const trimmed = String(rawUrl || '').trim();
    if (!trimmed) return null;
    if (trimmed.startsWith('stalker://play?')) {
      try {
        const parsed = new URL(trimmed);
        const portal = parsed.searchParams.get('portal') || '';
        const mac = parsed.searchParams.get('mac') || '';
        const rawType = parsed.searchParams.get('type') || 'itv';
        const type: 'itv' | 'vod' | 'series' =
          rawType === 'vod' || rawType === 'series' ? rawType : 'itv';
        const cmd = parsed.searchParams.get('cmd') || '';
        const episode = parsed.searchParams.get('episode') || undefined;
        const movieId = parsed.searchParams.get('mid') || undefined;
        const seasonId = parsed.searchParams.get('sid') || undefined;
        const episodeId = parsed.searchParams.get('eid') || undefined;
        const serialNumber = parsed.searchParams.get('sn') || undefined;
        const srcRaw = parsed.searchParams.get('src');
        const sourceType: 'vod' | 'series' | undefined =
          srcRaw === 'vod' || srcRaw === 'series' ? srcRaw : undefined;

        return await stalkerCreateLink(portal, mac, type, cmd, {
          episode,
          movieId,
          seasonId,
          episodeId,
          serialNumber,
          sourceType,
          bypassCache: opts?.bypassStalkerCache,
        });
      } catch {
        return null;
      }
    }
    const safe = isSafePublicUrl(trimmed);
    if (!safe) return null;
    const remembered = lookupStalkerStreamHeaders(safe.toString());
    if (remembered) {
      return {
        url: safe,
        isStalker: true,
        headers: remembered.headers,
        userAgent: remembered.userAgent,
      };
    }
    return { url: safe, isStalker: false };
  }

  async function resolvePlayableStreamUrl(rawUrl: string): Promise<URL | null> {
    const ctx = await resolvePlayableStreamContext(rawUrl);
    return ctx ? ctx.url : null;
  }

  interface StalkerCatalogBatchResult {
    items: any[];
    totalItems: number;
    nextPage: number;
    hasMore: boolean;
    totalPages: number;
  }

  function parseStalkerCategoryCount(rawCat: any): number | undefined {
    const raw =
      rawCat?.count ??
      rawCat?.items_count ??
      rawCat?.total_items ??
      rawCat?.channels_count ??
      rawCat?.videos_count;
    const n = Number(raw);
    return Number.isFinite(n) && n > 0 ? Math.floor(n) : undefined;
  }

  // Helper: fetch paginated ordered list with Keep-Alive sliding worker pool, cached param style, and page cache
  async function fetchStalkerCatalogBatch(
    sessionRef: { current: StalkerSessionEntry },
    type: 'itv' | 'vod' | 'series',
    categories: Array<{ category_id: string; category_name: string; itemCount?: number }>,
    opts?: {
      categoryId?: string;
      startPage?: number;
      maxPages?: number;
      search?: string;
      deadlineMs?: number;
    }
  ): Promise<StalkerCatalogBatchResult> {
    const startPage = Math.max(1, Math.floor(Number(opts?.startPage) || 1));
    const maxPages = Math.max(1, Math.min(80, Math.floor(Number(opts?.maxPages) || 40)));
    const requestedCat = String(opts?.categoryId || '*').trim() || '*';
    const searchQuery = String(opts?.search || '').trim();
    const deadlineAt = Date.now() + (opts?.deadlineMs || 18_000);
    const styleCacheKey = `${sessionRef.current.portalUrl}|${type}`;

    const buildListParams = (
      catId: string,
      page: number,
      style: StalkerParamStyle = 'clean'
    ): Record<string, string> => {
      if (type === 'itv') {
        return {
          type: 'itv',
          action: 'get_ordered_list',
          genre: catId,
          force_ch_link_check: '',
          fav: '0',
          sortby: 'number',
          hd: '0',
          p: String(page),
        };
      }
      const searchPart: Record<string, string> = searchQuery ? { search: searchQuery } : {};
      if (style === 'genre') {
        return {
          type,
          action: 'get_ordered_list',
          genre: catId,
          sortby: 'added',
          fav: '0',
          hd: '0',
          ...searchPart,
          p: String(page),
        };
      }
      if (style === 'legacy') {
        return {
          type,
          action: 'get_ordered_list',
          category: catId,
          genre: '*',
          sortby: 'added',
          fav: '0',
          hd: '0',
          not_ended: '0',
          abc: '*',
          ...searchPart,
          p: String(page),
        };
      }
      if (style === 'movie_zero') {
        return {
          type,
          action: 'get_ordered_list',
          category: catId,
          movie_id: '0',
          season_id: '0',
          episode_id: '0',
          sortby: 'added',
          fav: '0',
          hd: '0',
          ...searchPart,
          p: String(page),
        };
      }
      return {
        type,
        action: 'get_ordered_list',
        category: catId,
        sortby: 'added',
        fav: '0',
        hd: '0',
        ...searchPart,
        p: String(page),
      };
    };

    const fetchPageWithCache = async (
      catId: string,
      pageNum: number,
      style: StalkerParamStyle,
      timeoutMs = 9000
    ): Promise<{ status: number; data: any; rawText: string; fromCache?: boolean }> => {
      const cacheKey = `${sessionRef.current.portalUrl}|${sessionRef.current.macAddress}|${type}|${catId}|${style}|${searchQuery}|${pageNum}`;
      const cached = getCachedStalkerPage(cacheKey);
      if (cached) {
        return { status: 200, data: cached, rawText: '', fromCache: true };
      }
      const res = await stalkerApiCall(
        sessionRef,
        buildListParams(catId, pageNum, style),
        timeoutMs,
        true
      ).catch(() => ({ status: 0, data: null, rawText: '' }));
      const items = extractStalkerListItems(res.data);
      if (items.length > 0) {
        setCachedStalkerPage(cacheKey, res.data);
      }
      return res;
    };

    const fetchCategoryPages = async (
      catId: string,
      firstPage: number,
      pageLimit: number,
      style: StalkerParamStyle = 'clean'
    ): Promise<StalkerCatalogBatchResult> => {
      if (Date.now() > deadlineAt) {
        return { items: [], totalItems: 0, nextPage: firstPage, hasMore: false, totalPages: 0 };
      }
      const first = await fetchPageWithCache(catId, firstPage, style, 10_500);
      const firstItems = extractStalkerListItems(first.data);
      if (firstItems.length === 0) {
        return { items: [], totalItems: 0, nextPage: firstPage, hasMore: false, totalPages: 0 };
      }

      const rawTotal = Number(first.data?.js?.total_items || 0);
      const perPage = Number(first.data?.js?.max_page_items || firstItems.length || 14);
      const totalPages =
        rawTotal > 0 && perPage > 0 ? Math.ceil(rawTotal / perPage) : firstPage + pageLimit - 1;
      const endPage = Math.max(firstPage, Math.min(firstPage + pageLimit - 1, totalPages));

      if (endPage <= firstPage) {
        const hasMoreSingle = rawTotal > 0 ? firstPage < totalPages : false;
        return {
          items: firstItems,
          totalItems: rawTotal > 0 ? rawTotal : firstItems.length,
          nextPage: firstPage + 1,
          hasMore: hasMoreSingle,
          totalPages: rawTotal > 0 ? totalPages : firstPage,
        };
      }

      // Adaptive sliding worker pool over Keep-Alive sockets (eliminates lockstep head-of-line blocking)
      const resultsByPage = new Map<number, any[]>();
      resultsByPage.set(firstPage, firstItems);

      let nextToDispatch = firstPage + 1;
      let maxWorkers = 6;
      let activeWorkers = 0;
      let rateLimitHits = 0;
      let consecutiveClean = 0;
      let stopDispatching = false;
      let genuinelyEnded = false;

      await new Promise<void>((resolvePool) => {
        const maybeDispatch = () => {
          while (!stopDispatching && activeWorkers < maxWorkers && nextToDispatch <= endPage) {
            if (Date.now() > deadlineAt) {
              stopDispatching = true;
              break;
            }
            if (Date.now() < stalkerPlaybackPriorityUntil) {
              // Yield immediately while an active stream is resolving/starting so playback never competes with background sync
              stopDispatching = true;
              break;
            }
            const pageNum = nextToDispatch++;
            activeWorkers += 1;

            void (async () => {
              try {
                let res = await fetchPageWithCache(catId, pageNum, style, 9000);
                let items = extractStalkerListItems(res.data);

                // Quick single retry on transient rate-limit / dropped socket before stepping down
                if (items.length === 0 && Date.now() < deadlineAt) {
                  rateLimitHits += 1;
                  consecutiveClean = 0;
                  if (res.status === 429 || rateLimitHits >= 2) {
                    maxWorkers = Math.max(1, Math.floor(maxWorkers / 2));
                  }
                  await new Promise((r) => setTimeout(r, res.status === 429 ? 220 : 90));
                  if (Date.now() < deadlineAt) {
                    res = await fetchPageWithCache(catId, pageNum, style, 9500);
                    items = extractStalkerListItems(res.data);
                  }
                } else if (!res.fromCache) {
                  consecutiveClean += 1;
                  if (consecutiveClean >= 8 && maxWorkers < 6) {
                    maxWorkers = Math.min(6, maxWorkers + 1);
                    consecutiveClean = 0;
                  }
                }

                resultsByPage.set(pageNum, items);

                if (items.length === 0) {
                  // Stop launching newer pages beyond an empty page so we don't waste requests past EOF
                  if (rawTotal === 0 || rateLimitHits >= 4) {
                    stopDispatching = true;
                  }
                } else if (rawTotal === 0 && items.length < perPage) {
                  genuinelyEnded = true;
                  stopDispatching = true;
                }
              } finally {
                activeWorkers -= 1;
                if (
                  activeWorkers === 0 &&
                  (stopDispatching || nextToDispatch > endPage || Date.now() > deadlineAt)
                ) {
                  resolvePool();
                } else {
                  maybeDispatch();
                }
              }
            })();
          }

          if (activeWorkers === 0) {
            resolvePool();
          }
        };

        maybeDispatch();
      });

      // Assemble contiguous pages in strict page order so nextPage never skips an unretrieved page
      const collected: any[] = [...firstItems];
      let lastContiguousPage = firstPage;
      let consecutiveEmpty = 0;

      for (let p = firstPage + 1; p <= endPage; p++) {
        if (!resultsByPage.has(p)) break;
        const items = resultsByPage.get(p) || [];
        if (items.length > 0) {
          collected.push(...items);
          lastContiguousPage = p;
          consecutiveEmpty = 0;
          if (rawTotal === 0 && items.length < perPage) {
            genuinelyEnded = true;
            break;
          }
        } else {
          consecutiveEmpty += 1;
          if (rawTotal === 0 || consecutiveEmpty >= 2) {
            genuinelyEnded = true;
          }
          break;
        }
      }

      const hasMore =
        !genuinelyEnded &&
        (rawTotal > 0
          ? lastContiguousPage < totalPages
          : collected.length >= pageLimit * Math.max(1, perPage));
      return {
        items: collected,
        totalItems: rawTotal > 0 ? rawTotal : collected.length,
        nextPage: lastContiguousPage + 1,
        hasMore,
        totalPages: rawTotal > 0 ? totalPages : lastContiguousPage + (hasMore ? 1 : 0),
      };
    };

    const tryStylesForCategory = async (
      catId: string,
      page: number,
      limit: number
    ): Promise<StalkerCatalogBatchResult> => {
      const remembered = stalkerParamStyleCache.get(styleCacheKey);
      const baseOrder: StalkerParamStyle[] =
        type === 'itv' ? ['clean'] : ['clean', 'genre', 'legacy', 'movie_zero'];
      const stylesToTry: StalkerParamStyle[] = remembered
        ? [remembered, ...baseOrder.filter((s) => s !== remembered)]
        : baseOrder;

      for (const style of stylesToTry) {
        const res = await fetchCategoryPages(catId, page, limit, style);
        if (res.items.length > 0) {
          stalkerParamStyleCache.set(styleCacheKey, style);
          return res;
        }
        // Only try alternative parameter styles on page 1 (or if remembered style failed)
        if (page > 1 && style !== remembered) break;
      }
      return { items: [], totalItems: 0, nextPage: page, hasMore: false, totalPages: 0 };
    };

    // Specific category, search, or pagination beyond page 1
    if (requestedCat !== '*' || startPage > 1 || searchQuery) {
      let res = await tryStylesForCategory(requestedCat, startPage, maxPages);
      if (res.items.length > 0) return res;
      if (requestedCat === '*' && !searchQuery) {
        res = await tryStylesForCategory('0', startPage, maxPages);
        if (res.items.length > 0) return res;
      }
      return { items: [], totalItems: 0, nextPage: startPage, hasMore: false, totalPages: 0 };
    }

    // Initial wildcard load: try '*' -> '0' across styles -> per-category scan
    let res = await tryStylesForCategory('*', 1, maxPages);
    if (res.items.length > 0) return res;

    res = await tryStylesForCategory('0', 1, maxPages);
    if (res.items.length > 0) return res;

    const validCats = categories.filter(
      (c) => c.category_id && c.category_id !== '*' && c.category_id !== '0'
    );
    if (validCats.length > 0) {
      const collected: any[] = [];
      let totalEstimated = 0;
      const catSlice = validCats.slice(0, 30);
      for (let i = 0; i < catSlice.length; i += 5) {
        if (Date.now() > deadlineAt) break;
        const group = catSlice.slice(i, i + 5);
        const groupResults = await Promise.all(
          group.map(async (cat) => {
            const catRes = await tryStylesForCategory(cat.category_id, 1, 2).catch(() => ({
              items: [],
              totalItems: 0,
              nextPage: 1,
              hasMore: false,
              totalPages: 0,
            }));
            totalEstimated += catRes.totalItems || catRes.items.length;
            return catRes.items.map((it) => ({
              ...it,
              category_id: it?.category_id || cat.category_id,
              tv_genre_id: it?.tv_genre_id || cat.category_id,
            }));
          })
        );
        for (const arr of groupResults) collected.push(...arr);
      }
      return {
        items: collected,
        totalItems: Math.max(totalEstimated, collected.length),
        nextPage: 2,
        hasMore: false,
        totalPages: 1,
      };
    }

    return { items: [], totalItems: 0, nextPage: 1, hasMore: false, totalPages: 0 };
  }

  // Stalker Portal Authentication
  app.post('/api/stalker/auth', async (req: Request, res: Response) => {
    try {
      const { portalUrl, macAddress, serialNumber } = req.body || {};
      const session = await stalkerEnsureSession(
        String(portalUrl || ''),
        String(macAddress || ''),
        serialNumber ? String(serialNumber) : undefined,
        true
      );
      res.json({
        ok: true,
        portalUrl: session.portalUrl,
        apiEndpoint: session.apiEndpoint,
        macAddress: session.macAddress,
        token: session.token,
        expDate: session.expDate,
        status: session.status,
        profileName: session.profileName,
        tariffPlan: session.tariffPlan,
      });
    } catch (err: any) {
      res.status(400).json({
        error: err?.message || 'Failed to authenticate with Stalker Portal.',
      });
    }
  });

  // Stalker Portal Live TV (Genres + All Channels with full paginated continuation fallback)
  app.post('/api/stalker/live', async (req: Request, res: Response) => {
    try {
      const { portalUrl, macAddress, serialNumber, startPage, maxPages, skipCategories } =
        req.body || {};
      const session = await stalkerEnsureSession(
        String(portalUrl || ''),
        String(macAddress || ''),
        serialNumber ? String(serialNumber) : undefined
      );
      const sessionRef = { current: session };

      const reqStartPage = Math.max(1, Math.floor(Number(startPage) || 1));
      const reqMaxPages = Math.max(1, Math.min(60, Math.floor(Number(maxPages) || 40)));

      let categories: Array<{ category_id: string; category_name: string; itemCount?: number }> = [];
      if (!skipCategories) {
        const genresRes = await stalkerApiCall(
          sessionRef,
          { type: 'itv', action: 'get_genres' },
          15000
        );

        const rawGenres: any[] = extractStalkerListItems(genresRes.data);
        categories = rawGenres
          .filter((g) => g && String(g.id) !== '*')
          .map((g) => {
            const itemCount = parseStalkerCategoryCount(g);
            return {
              category_id: String(g.id),
              category_name: String(g.title || g.name || 'Live'),
              ...(itemCount ? { itemCount } : {}),
            };
          });
      }

      const catMap = new Map<string, string>();
      for (const c of categories) catMap.set(c.category_id, c.category_name);

      let rawChannels: any[] = [];
      let totalItems = 0;
      let nextPage = reqStartPage + 1;
      let hasMore = false;

      if (reqStartPage === 1 && !skipCategories) {
        let channelsRes = await stalkerApiCall(
          sessionRef,
          { type: 'itv', action: 'get_all_channels', force_ch_link_check: '' },
          45000
        ).catch(() => ({ status: 0, data: null, rawText: '' }));

        rawChannels = extractStalkerListItems(channelsRes.data);
        if (rawChannels.length === 0) {
          channelsRes = await stalkerApiCall(
            sessionRef,
            { type: 'itv', action: 'get_all_channels' },
            30000
          ).catch(() => ({ status: 0, data: null, rawText: '' }));
          rawChannels = extractStalkerListItems(channelsRes.data);
        }

        if (rawChannels.length > 0) {
          totalItems = Math.max(
            Number(channelsRes.data?.js?.total_items || 0),
            rawChannels.length
          );
          hasMore = false;
        }
      }

      if (rawChannels.length === 0) {
        // Fallback / continuation for portals that disable get_all_channels and require paginated get_ordered_list
        const batch = await fetchStalkerCatalogBatch(sessionRef, 'itv', categories, {
          categoryId: '*',
          startPage: reqStartPage,
          maxPages: reqMaxPages,
          deadlineMs: 28_000,
        });
        rawChannels = batch.items;
        totalItems = batch.totalItems;
        nextPage = batch.nextPage;
        hasMore = batch.hasMore;
      }

      const activeSession = sessionRef.current;
      const seenChannelIds = new Set<string>();
      const channels = rawChannels
        .filter((ch) => ch && (ch.cmd || ch.cmds?.[0]?.url || ch.url || ch.id))
        .reduce<any[]>((acc, ch, idx) => {
          const id = String(ch.id || `stalker_ch_${idx + 1}`);
          if (seenChannelIds.has(id)) return acc;
          seenChannelIds.add(id);

          const rawCmd = String(ch.cmd || ch.cmds?.[0]?.url || ch.url || '').trim();
          const cmd = rawCmd || `ffrt http://localhost/ch/${id}_`;
          const catId = String(ch.tv_genre_id || ch.genre_id || ch.category_id || '0');
          acc.push({
            id,
            num: Number(ch.number) || idx + 1,
            name: String(ch.name || `Channel ${idx + 1}`),
            stream_icon: resolveStalkerLogo(ch.logo || ch.pic, activeSession.origin),
            category_id: catId,
            category_name: catMap.get(catId) || 'Live TV',
            epg_channel_id: ch.xmltv_id ? String(ch.xmltv_id) : undefined,
            streamUrl: buildStalkerDescriptorUrl(
              activeSession.portalUrl,
              activeSession.macAddress,
              'itv',
              cmd,
              { serialNumber: activeSession.serialNumber }
            ),
            tv_archive: Number(ch.enable_tv_archive || ch.tv_archive || 0) ? 1 : 0,
            tv_archive_duration: Number(ch.tv_archive_duration || 0),
          });
          return acc;
        }, []);

      res.json({
        categories: skipCategories ? [] : categories,
        channels,
        totalItems: Math.max(totalItems, channels.length),
        nextPage,
        hasMore,
      });
    } catch (err: any) {
      res.status(502).json({
        error: err?.message || 'Failed to load Stalker Portal live channels.',
      });
    }
  });

  // Stalker Portal VOD Movies (Full pagination, per-category loading, native search & 2-step movie_id support)
  app.post('/api/stalker/vod', async (req: Request, res: Response) => {
    try {
      const {
        portalUrl,
        macAddress,
        serialNumber,
        categoryId,
        startPage,
        maxPages,
        search,
        skipCategories,
        categoryName,
      } = req.body || {};
      const session = await stalkerEnsureSession(
        String(portalUrl || ''),
        String(macAddress || ''),
        serialNumber ? String(serialNumber) : undefined
      );
      const sessionRef = { current: session };

      const reqCatId = String(categoryId || '*').trim() || '*';
      const reqStartPage = Math.max(1, Math.floor(Number(startPage) || 1));
      const reqSearch = String(search || '').trim();
      const reqMaxPages = Math.max(
        1,
        Math.min(80, Math.floor(Number(maxPages) || (reqSearch ? 10 : 40)))
      );

      let categories: Array<{ category_id: string; category_name: string; itemCount?: number }> = [];
      const vodCacheKey = `${sessionRef.current.portalUrl}|${sessionRef.current.macAddress}`;
      const vodCatCacheKey = `${vodCacheKey}|vod`;
      const cachedVod = stalkerVodRawCache.get(vodCacheKey);
      const cachedVodCats = stalkerCategoriesCache.get(vodCatCacheKey);

      if (!skipCategories) {
        if (cachedVodCats && cachedVodCats.expiresAt > Date.now() && cachedVodCats.categories.length > 0) {
          categories = cachedVodCats.categories;
        } else {
          let catsRes = await stalkerApiCall(
            sessionRef,
            { type: 'vod', action: 'get_categories' },
            14000
          ).catch(() => ({ status: 0, data: null, rawText: '' }));

          let rawCats: any[] = extractStalkerListItems(catsRes.data);
          if (rawCats.length === 0) {
            catsRes = await stalkerApiCall(
              sessionRef,
              { type: 'vod', action: 'get_genres' },
              12000
            ).catch(() => ({ status: 0, data: null, rawText: '' }));
            rawCats = extractStalkerListItems(catsRes.data);
          }

          categories = rawCats
            .filter((c) => c && String(c.id) !== '*')
            .map((c) => {
              const itemCount = parseStalkerCategoryCount(c);
              return {
                category_id: String(c.id),
                category_name: String(c.title || c.name || 'Movies'),
                ...(itemCount ? { itemCount } : {}),
              };
            });
          if (categories.length > 0) {
            if (stalkerCategoriesCache.size > 100) stalkerCategoriesCache.clear();
            stalkerCategoriesCache.set(vodCatCacheKey, {
              categories,
              expiresAt: Date.now() + 5 * 60 * 1000,
            });
          }
        }
      } else if (cachedVodCats?.categories?.length) {
        categories = cachedVodCats.categories;
      } else if (cachedVod?.categories?.length) {
        categories = cachedVod.categories;
      }

      const catMap = new Map<string, string>();
      for (const c of categories) catMap.set(c.category_id, c.category_name);
      if (reqCatId !== '*' && categoryName) {
        catMap.set(reqCatId, String(categoryName));
      }

      const batch = await fetchStalkerCatalogBatch(sessionRef, 'vod', categories, {
        categoryId: reqCatId,
        startPage: reqStartPage,
        maxPages: reqMaxPages,
        search: reqSearch,
        deadlineMs: reqMaxPages <= 10 ? 11_000 : 18_000,
      });
      const activeSession = sessionRef.current;

      // Cache initial raw VOD batch briefly so /api/stalker/series can inspect is_series=1 without re-fetching
      if (reqCatId === '*' && reqStartPage === 1 && !reqSearch) {
        if (stalkerVodRawCache.size > 40) stalkerVodRawCache.clear();
        stalkerVodRawCache.set(vodCacheKey, {
          categories,
          items: batch.items,
          totalItems: batch.totalItems,
          nextPage: batch.nextPage,
          hasMore: batch.hasMore,
          totalPages: batch.totalPages,
          expiresAt: Date.now() + 90_000,
        });
      }

      const seenIds = new Set<string>();
      const movies: any[] = [];

      for (const m of batch.items) {
        if (!m) continue;
        if (Number(m.is_series) === 1 || m.is_series === true) continue;
        const id = String(m.id || '').trim();
        if (!id || seenIds.has(id)) continue;
        seenIds.add(id);

        const rawCmd = String(m.cmd || '').trim();
        const descriptorCmd = rawCmd || `vod_id:${id}`;
        const catId = String(m.category_id || (reqCatId !== '*' ? reqCatId : '0'));

        movies.push({
          id,
          name: String(m.name || m.o_name || `Movie ${id}`),
          stream_icon: resolveStalkerLogo(
            m.screenshot_uri || m.screenshot || m.poster || m.logo || m.pic,
            activeSession.origin
          ),
          rating: m.rating_imdb ? String(m.rating_imdb) : undefined,
          year: m.year ? String(m.year) : undefined,
          genre: m.genres_str ? String(m.genres_str) : undefined,
          plot: m.description ? String(m.description) : undefined,
          director: m.director ? String(m.director) : undefined,
          cast: m.actors ? String(m.actors) : undefined,
          duration: m.time ? String(m.time) : undefined,
          category_id: catId,
          category_name: catMap.get(catId) || String(categoryName || 'Movies'),
          container_extension: 'mp4',
          streamUrl: buildStalkerDescriptorUrl(
            activeSession.portalUrl,
            activeSession.macAddress,
            'vod',
            descriptorCmd,
            { movieId: id, serialNumber: activeSession.serialNumber }
          ),
          added: m.added ? String(m.added) : undefined,
        });
      }

      res.json({
        categories: skipCategories ? [] : categories,
        movies,
        totalItems: batch.totalItems,
        nextPage: batch.nextPage,
        hasMore: batch.hasMore,
      });
    } catch (err: any) {
      res.status(502).json({
        error: err?.message || 'Failed to load Stalker Portal movies.',
      });
    }
  });

  // Stalker Portal Series (Full pagination, per-category loading, native search + automatic fallback to type=vod is_series=1)
  app.post('/api/stalker/series', async (req: Request, res: Response) => {
    try {
      const {
        portalUrl,
        macAddress,
        serialNumber,
        categoryId,
        startPage,
        maxPages,
        search,
        skipCategories,
        sourceType,
        categoryName,
      } = req.body || {};
      const session = await stalkerEnsureSession(
        String(portalUrl || ''),
        String(macAddress || ''),
        serialNumber ? String(serialNumber) : undefined
      );
      const sessionRef = { current: session };

      const reqCatId = String(categoryId || '*').trim() || '*';
      const reqStartPage = Math.max(1, Math.floor(Number(startPage) || 1));
      const reqSearch = String(search || '').trim();
      const reqMaxPages = Math.max(
        1,
        Math.min(80, Math.floor(Number(maxPages) || (reqSearch ? 10 : 40)))
      );
      const preferVodSource = sourceType === 'vod';
      const seriesCatCacheKey = `${sessionRef.current.portalUrl}|${sessionRef.current.macAddress}|series`;
      const cachedSeriesCats = stalkerCategoriesCache.get(seriesCatCacheKey);

      let categories: Array<{ category_id: string; category_name: string; itemCount?: number }> = [];
      let rawItems: any[] = [];
      let cameFromVod = preferVodSource;
      let totalItems = 0;
      let nextPage = reqStartPage;
      let hasMore = false;

      if (!preferVodSource) {
        if (!skipCategories) {
          if (
            cachedSeriesCats &&
            cachedSeriesCats.expiresAt > Date.now() &&
            cachedSeriesCats.categories.length > 0
          ) {
            categories = cachedSeriesCats.categories;
          } else {
            let catsRes = await stalkerApiCall(
              sessionRef,
              { type: 'series', action: 'get_categories' },
              14000
            ).catch(() => ({ status: 0, data: null, rawText: '' }));

            let rawCats: any[] = extractStalkerListItems(catsRes.data);
            if (rawCats.length === 0) {
              catsRes = await stalkerApiCall(
                sessionRef,
                { type: 'series', action: 'get_genres' },
                12000
              ).catch(() => ({ status: 0, data: null, rawText: '' }));
              rawCats = extractStalkerListItems(catsRes.data);
            }

            categories = rawCats
              .filter((c) => c && String(c.id) !== '*')
              .map((c) => {
                const itemCount = parseStalkerCategoryCount(c);
                return {
                  category_id: String(c.id),
                  category_name: String(c.title || c.name || 'Series'),
                  ...(itemCount ? { itemCount } : {}),
                };
              });
            if (categories.length > 0) {
              if (stalkerCategoriesCache.size > 100) stalkerCategoriesCache.clear();
              stalkerCategoriesCache.set(seriesCatCacheKey, {
                categories,
                expiresAt: Date.now() + 5 * 60 * 1000,
              });
            }
          }
        } else if (cachedSeriesCats?.categories?.length) {
          categories = cachedSeriesCats.categories;
        }

        const batch = await fetchStalkerCatalogBatch(sessionRef, 'series', categories, {
          categoryId: reqCatId,
          startPage: reqStartPage,
          maxPages: reqMaxPages,
          search: reqSearch,
          deadlineMs: reqMaxPages <= 10 ? 11_000 : 18_000,
        });
        rawItems = batch.items;
        totalItems = batch.totalItems;
        nextPage = batch.nextPage;
        hasMore = batch.hasMore;
      }

      // Many classic Stalker / Ministra portals store Series inside type=vod with is_series=1
      if (
        rawItems.length === 0 &&
        (preferVodSource || (reqStartPage === 1 && !skipCategories) || reqSearch)
      ) {
        const vodCacheKey = `${sessionRef.current.portalUrl}|${sessionRef.current.macAddress}`;
        const cachedVod = stalkerVodRawCache.get(vodCacheKey);
        let vodCats: Array<{ category_id: string; category_name: string; itemCount?: number }> = [];
        let vodBatch: StalkerCatalogBatchResult;

        if (
          reqCatId === '*' &&
          reqStartPage === 1 &&
          !reqSearch &&
          cachedVod &&
          cachedVod.expiresAt > Date.now() &&
          cachedVod.items.length > 0
        ) {
          vodCats = cachedVod.categories;
          vodBatch = {
            items: cachedVod.items,
            totalItems: cachedVod.totalItems,
            nextPage: cachedVod.nextPage,
            hasMore: cachedVod.hasMore,
            totalPages: cachedVod.totalPages,
          };
        } else {
          if (!skipCategories) {
            const vodCatsRes = await stalkerApiCall(
              sessionRef,
              { type: 'vod', action: 'get_categories' },
              12000
            ).catch(() => ({ status: 0, data: null, rawText: '' }));
            vodCats = extractStalkerListItems(vodCatsRes.data)
              .filter((c) => c && String(c.id) !== '*')
              .map((c) => {
                const itemCount = parseStalkerCategoryCount(c);
                return {
                  category_id: String(c.id),
                  category_name: String(c.title || c.name || 'Series'),
                  ...(itemCount ? { itemCount } : {}),
                };
              });
          } else if (cachedVod?.categories?.length) {
            vodCats = cachedVod.categories;
          }
          vodBatch = await fetchStalkerCatalogBatch(sessionRef, 'vod', vodCats, {
            categoryId: reqCatId,
            startPage: reqStartPage,
            maxPages: reqMaxPages,
            search: reqSearch,
          });
        }

        let vodSeriesItems = vodBatch.items.filter(
          (item) => item && (Number(item.is_series) === 1 || item.is_series === true)
        );

        // If recent VOD pages only had movies, scan VOD categories that look like Series categories
        if (vodSeriesItems.length === 0 && reqCatId === '*' && reqStartPage === 1 && !reqSearch) {
          const seriesLikeCats = vodCats
            .filter((c) =>
              /series|مسلسلات|دراما|رمضان|تركي|anime|انمي|tv\s*show|shows|season|موسم/i.test(
                c.category_name
              )
            )
            .slice(0, 12);
          if (seriesLikeCats.length > 0) {
            const found: any[] = [];
            let estTotal = 0;
            for (let i = 0; i < seriesLikeCats.length; i += 3) {
              const grp = seriesLikeCats.slice(i, i + 3);
              const resArr = await Promise.all(
                grp.map((c) =>
                  fetchStalkerCatalogBatch(sessionRef, 'vod', vodCats, {
                    categoryId: c.category_id,
                    startPage: 1,
                    maxPages: 4,
                    deadlineMs: 14_000,
                  }).catch(() => ({
                    items: [],
                    totalItems: 0,
                    nextPage: 2,
                    hasMore: false,
                    totalPages: 0,
                  }))
                )
              );
              for (let gi = 0; gi < resArr.length; gi++) {
                const onlySer = resArr[gi].items.filter(
                  (it) => it && (Number(it.is_series) === 1 || it.is_series === true)
                );
                if (onlySer.length > 0) {
                  estTotal += resArr[gi].totalItems || onlySer.length;
                  found.push(
                    ...onlySer.map((it) => ({
                      ...it,
                      category_id: it.category_id || grp[gi].category_id,
                    }))
                  );
                }
              }
            }
            if (found.length > 0) {
              vodSeriesItems = found;
              vodBatch = {
                items: found,
                totalItems: Math.max(estTotal, found.length),
                nextPage: 2,
                hasMore: false,
                totalPages: 1,
              };
            }
          }
        }

        if (vodSeriesItems.length > 0 || preferVodSource) {
          cameFromVod = true;
          rawItems = vodSeriesItems;
          totalItems = vodBatch.totalItems;
          nextPage = vodBatch.nextPage;
          hasMore = vodBatch.hasMore;
          if (!skipCategories) {
            const usedCatIds = new Set(vodSeriesItems.map((i) => String(i.category_id || '0')));
            const filteredVodCats = vodCats.filter((c) => usedCatIds.has(c.category_id));
            categories = filteredVodCats.length > 0 ? filteredVodCats : vodCats;
          }
        }
      }

      const catMap = new Map<string, string>();
      for (const c of categories) catMap.set(c.category_id, c.category_name);
      if (reqCatId !== '*' && categoryName) {
        catMap.set(reqCatId, String(categoryName));
      }

      const activeSession = sessionRef.current;
      const seenIds = new Set<string>();
      const series: any[] = [];

      for (const s of rawItems) {
        if (!s) continue;
        const rawId = String(s.id || '').trim();
        if (!rawId) continue;
        const id = cameFromVod ? `vod:${rawId}` : rawId;
        if (seenIds.has(id)) continue;
        seenIds.add(id);

        const catId = String(s.category_id || (reqCatId !== '*' ? reqCatId : '0'));
        series.push({
          id,
          name: String(s.name || s.o_name || `Series ${rawId}`),
          cover: resolveStalkerLogo(
            s.screenshot_uri || s.screenshot || s.poster || s.logo || s.pic,
            activeSession.origin
          ),
          plot: s.description ? String(s.description) : undefined,
          cast: s.actors ? String(s.actors) : undefined,
          director: s.director ? String(s.director) : undefined,
          genre: s.genres_str ? String(s.genres_str) : undefined,
          releaseDate: s.year ? String(s.year) : undefined,
          rating: s.rating_imdb ? String(s.rating_imdb) : undefined,
          category_id: catId,
          category_name: catMap.get(catId) || String(categoryName || 'Series'),
          last_modified: s.added ? String(s.added) : undefined,
          streamUrl: s.cmd ? String(s.cmd) : undefined,
        });
      }

      res.json({
        categories: skipCategories ? [] : categories,
        series,
        totalItems,
        nextPage,
        hasMore,
        sourceType: cameFromVod ? 'vod' : 'series',
      });
    } catch (err: any) {
      res.status(502).json({
        error: err?.message || 'Failed to load Stalker Portal series.',
      });
    }
  });

  // Lightweight per-category total item count probe for Stalker VOD/Series sidebars
  app.post('/api/stalker/category-counts', async (req: Request, res: Response) => {
    try {
      const { portalUrl, macAddress, serialNumber, type, categoryIds } = req.body || {};
      const apiType: 'vod' | 'series' = type === 'series' ? 'series' : 'vod';
      const ids: string[] = Array.isArray(categoryIds)
        ? categoryIds
            .map((x) => String(x || '').trim())
            .filter((x) => x && x !== '*' && x !== '0')
            .slice(0, 36)
        : [];
      if (ids.length === 0) {
        res.json({ counts: {} });
        return;
      }

      const session = await stalkerEnsureSession(
        String(portalUrl || ''),
        String(macAddress || ''),
        serialNumber ? String(serialNumber) : undefined
      );
      const sessionRef = { current: session };
      const countsCacheKey = `${session.portalUrl}|${session.macAddress}|${apiType}`;
      let cacheBucket = stalkerCategoryCountsCache.get(countsCacheKey);
      if (!cacheBucket || cacheBucket.expiresAt <= Date.now()) {
        if (stalkerCategoryCountsCache.size > 80) stalkerCategoryCountsCache.clear();
        cacheBucket = { counts: new Map<string, number>(), expiresAt: Date.now() + 10 * 60 * 1000 };
        stalkerCategoryCountsCache.set(countsCacheKey, cacheBucket);
      }

      const counts: Record<string, number> = {};
      const missingIds: string[] = [];
      for (const cid of ids) {
        const hit = cacheBucket.counts.get(cid);
        if (hit !== undefined) {
          if (hit > 0) counts[cid] = hit;
        } else {
          missingIds.push(cid);
        }
      }

      const deadlineAt = Date.now() + 16_000;
      const preferredStyle = stalkerParamStyleCache.get(`${session.portalUrl}|${apiType}`) || 'clean';

      for (let i = 0; i < missingIds.length; i += 6) {
        if (Date.now() > deadlineAt || Date.now() < stalkerPlaybackPriorityUntil) break;
        const batch = missingIds.slice(i, i + 6);
        const results = await Promise.all(
          batch.map(async (cid) => {
            const params: Record<string, string> =
              preferredStyle === 'genre'
                ? {
                    type: apiType,
                    action: 'get_ordered_list',
                    genre: cid,
                    sortby: 'added',
                    fav: '0',
                    hd: '0',
                    p: '1',
                  }
                : {
                    type: apiType,
                    action: 'get_ordered_list',
                    category: cid,
                    sortby: 'added',
                    fav: '0',
                    hd: '0',
                    p: '1',
                  };
            const r = await stalkerApiCall(sessionRef, params, 7500, true).catch(() => ({
              status: 0,
              data: null,
              rawText: '',
            }));
            const tot = Number(r.data?.js?.total_items || 0);
            if (tot > 0) return { cid, count: tot };
            const items = extractStalkerListItems(r.data);
            return { cid, count: items.length };
          })
        );
        for (const item of results) {
          cacheBucket.counts.set(item.cid, item.count);
          if (item.count > 0) counts[item.cid] = item.count;
        }
      }

      res.json({ counts });
    } catch {
      res.json({ counts: {} });
    }
  });

  // Stalker Portal Series Seasons & Episodes (Full multi-page pagination across all 3 Stalker/Ministra/Xtream-MAG hierarchies)
  app.post('/api/stalker/series-info', async (req: Request, res: Response) => {
    try {
      const { portalUrl, macAddress, serialNumber, seriesId } = req.body || {};
      const rawSeriesId = String(seriesId || '').trim();
      if (!rawSeriesId) {
        res.status(400).json({ error: 'Series ID is required.' });
        return;
      }

      const explicitVod = rawSeriesId.startsWith('vod:');
      const cleanSeriesId = explicitVod ? rawSeriesId.slice(4) : rawSeriesId;

      const session = await stalkerEnsureSession(
        String(portalUrl || ''),
        String(macAddress || ''),
        serialNumber ? String(serialNumber) : undefined
      );
      const sessionRef = { current: session };

      let activeType: 'series' | 'vod' = explicitVod ? 'vod' : 'series';

      const fetchAllSubPages = async (
        baseParams: Record<string, string>,
        maxSubPages = 20
      ): Promise<any[]> => {
        const first = await stalkerApiCall(
          sessionRef,
          { ...baseParams, p: '1' },
          14000
        ).catch(() => ({ status: 0, data: null, rawText: '' }));
        const firstItems = extractStalkerListItems(first.data);
        if (firstItems.length === 0) return [];

        const total = Number(first.data?.js?.total_items || 0);
        const perPage = Number(first.data?.js?.max_page_items || firstItems.length || 14);
        const computedPages =
          total > 0 && perPage > 0 ? Math.ceil(total / perPage) : 1;
        const targetPages = Math.max(1, Math.min(maxSubPages, computedPages));
        if (targetPages <= 1) return firstItems;

        const collected = [...firstItems];
        for (let p = 2; p <= targetPages; p += 6) {
          const batchNums: number[] = [];
          for (let b = 0; b < 6 && p + b <= targetPages; b++) batchNums.push(p + b);
          const batchRes = await Promise.all(
            batchNums.map((pageNum) =>
              stalkerApiCall(
                sessionRef,
                { ...baseParams, p: String(pageNum) },
                10000
              ).catch(() => ({ status: 0, data: null, rawText: '' }))
            )
          );
          let gotAny = false;
          for (const r of batchRes) {
            const pageItems = extractStalkerListItems(r.data);
            if (pageItems.length > 0) {
              gotAny = true;
              collected.push(...pageItems);
            }
          }
          if (!gotAny) break;
        }
        return collected;
      };

      const fetchSeasonsForType = async (t: 'series' | 'vod') => {
        const cleanItems = await fetchAllSubPages(
          { type: t, action: 'get_ordered_list', movie_id: cleanSeriesId },
          12
        );
        if (cleanItems.length > 0) return cleanItems;

        return fetchAllSubPages(
          {
            type: t,
            action: 'get_ordered_list',
            movie_id: cleanSeriesId,
            season_id: '0',
            episode_id: '0',
          },
          12
        );
      };

      let rawSeasons = await fetchSeasonsForType(activeType);
      if (rawSeasons.length === 0 && !explicitVod) {
        activeType = 'vod';
        rawSeasons = await fetchSeasonsForType('vod');
      }

      const activeSession = sessionRef.current;
      const seasons: Record<string, any[]> = {};

      for (let idx = 0; idx < rawSeasons.length; idx++) {
        const sObj = rawSeasons[idx];
        if (!sObj) continue;
        const seasonNumMatch = String(sObj?.name || sObj?.season_number || '').match(/(\d+)/);
        const seasonKey = seasonNumMatch ? seasonNumMatch[1] : String(idx + 1);
        const seasonCmd = String(sObj?.cmd || '').trim();
        const epNums: number[] = Array.isArray(sObj?.series)
          ? sObj.series
              .map((n: any) => Number(n))
              .filter((n: number) => Number.isFinite(n) && n > 0)
          : [];

        if (epNums.length > 0 && seasonCmd) {
          // Layout 1: Season object directly lists episode numbers array + season cmd
          seasons[seasonKey] = epNums.map((epNum) => ({
            id: `${cleanSeriesId}_s${seasonKey}_e${epNum}`,
            episode_num: epNum,
            title: `${sObj?.name || `Season ${seasonKey}`} · Episode ${epNum}`,
            container_extension: 'mp4',
            season: Number(seasonKey) || idx + 1,
            streamUrl: buildStalkerDescriptorUrl(
              activeSession.portalUrl,
              activeSession.macAddress,
              'series',
              seasonCmd,
              {
                episode: String(epNum),
                movieId: cleanSeriesId,
                seasonId: sObj?.id ? String(sObj.id) : undefined,
                serialNumber: activeSession.serialNumber,
                sourceType: activeType,
              }
            ),
          }));
        } else if (sObj?.is_season || (!seasonCmd && sObj?.id)) {
          // Layout 2: Multi-level season_id -> ALL pages of episodes
          try {
            let rawEps = await fetchAllSubPages(
              {
                type: activeType,
                action: 'get_ordered_list',
                movie_id: cleanSeriesId,
                season_id: String(sObj.id),
              },
              25
            );
            if (rawEps.length === 0) {
              rawEps = await fetchAllSubPages(
                {
                  type: activeType,
                  action: 'get_ordered_list',
                  movie_id: cleanSeriesId,
                  season_id: String(sObj.id),
                  episode_id: '0',
                },
                25
              );
            }
            const builtEps: any[] = [];

            for (let eIdx = 0; eIdx < rawEps.length; eIdx++) {
              const e = rawEps[eIdx];
              if (!e) continue;
              const eCmd = String(e.cmd || '').trim();
              const nestedSeriesNums: number[] = Array.isArray(e.series)
                ? e.series
                    .map((n: any) => Number(n))
                    .filter((n: number) => Number.isFinite(n) && n > 0)
                : [];

              if (nestedSeriesNums.length > 0 && eCmd) {
                for (const epNum of nestedSeriesNums) {
                  builtEps.push({
                    id: `${cleanSeriesId}_s${seasonKey}_e${epNum}`,
                    episode_num: epNum,
                    title: `${e.name || `Season ${seasonKey}`} · Episode ${epNum}`,
                    container_extension: 'mp4',
                    season: Number(seasonKey) || idx + 1,
                    streamUrl: buildStalkerDescriptorUrl(
                      activeSession.portalUrl,
                      activeSession.macAddress,
                      'series',
                      eCmd,
                      {
                        episode: String(epNum),
                        movieId: cleanSeriesId,
                        seasonId: String(sObj.id),
                        serialNumber: activeSession.serialNumber,
                        sourceType: activeType,
                      }
                    ),
                  });
                }
              } else {
                const epNum = Number(e.series_number || e.episode_num || eIdx + 1);
                builtEps.push({
                  id: String(e.id || `${cleanSeriesId}_s${seasonKey}_e${eIdx + 1}`),
                  episode_num: epNum,
                  title: String(e.name || `Episode ${epNum}`),
                  container_extension: 'mp4',
                  season: Number(seasonKey) || idx + 1,
                  streamUrl: buildStalkerDescriptorUrl(
                    activeSession.portalUrl,
                    activeSession.macAddress,
                    'series',
                    eCmd || 'ep_lookup',
                    {
                      movieId: cleanSeriesId,
                      seasonId: String(sObj.id),
                      episodeId: e.id ? String(e.id) : undefined,
                      serialNumber: activeSession.serialNumber,
                      sourceType: activeType,
                    }
                  ),
                });
              }
            }
            if (builtEps.length > 0) {
              seasons[seasonKey] = builtEps;
            }
          } catch {
            // Skip season on error
          }
        } else if (seasonCmd) {
          // Layout 3: Flat episode list returned directly at top level
          const targetSeason = String(sObj.season_number || '1');
          if (!seasons[targetSeason]) seasons[targetSeason] = [];
          const epNum = Number(sObj.series_number || seasons[targetSeason].length + 1);
          seasons[targetSeason].push({
            id: String(sObj.id || `${cleanSeriesId}_s${targetSeason}_e${epNum}`),
            episode_num: epNum,
            title: String(sObj.name || `Episode ${epNum}`),
            container_extension: 'mp4',
            season: Number(targetSeason) || 1,
            streamUrl: buildStalkerDescriptorUrl(
              activeSession.portalUrl,
              activeSession.macAddress,
              'series',
              seasonCmd,
              {
                movieId: cleanSeriesId,
                serialNumber: activeSession.serialNumber,
                sourceType: activeType,
              }
            ),
          });
        }
      }

      res.json({ seasons, info: {} });
    } catch (err: any) {
      res.status(502).json({
        error: err?.message || 'Failed to load Stalker Portal series episodes.',
      });
    }
  });

  // Stream Proxy (solves CORS and HTTP-over-HTTPS Mixed Content for HLS .m3u8, .ts, .mp4, and Stalker streams)
  app.get('/api/stream', async (req: Request, res: Response) => {
    const rawUrl = String(req.query.url || '');
    const sid = req.query.sid ? String(req.query.sid) : '';
    const isContinuousLive = req.query.live === '1';
    const isExclusive = req.query.exclusive === '1';
    const expectM3u8 = req.query.expect === 'm3u8';
    const bypassCacheParam = req.query.fresh === '1';
    let streamCtx = await resolvePlayableStreamContext(rawUrl, {
      bypassStalkerCache: bypassCacheParam,
    });
    if (!streamCtx) {
      res.status(400).send('Invalid or restricted stream URL');
      return;
    }
    let safe = streamCtx.url;

    const controller = new AbortController();
    let clientClosed = false;
    let nodeStreamRef: Readable | null = null;

    const abortProxy = () => {
      clientClosed = true;
      try {
        controller.abort();
      } catch {
        // ignore
      }
      if (nodeStreamRef) {
        try {
          nodeStreamRef.destroy();
        } catch {
          // ignore
        }
      }
    };

    const channelKey = String(req.query.ch || rawUrl || safe.toString());
    const rawRange = req.headers.range ? String(req.headers.range).trim() : '';
    const isSpecificByteRange = Boolean(rawRange && !/^bytes=0-\s*$/i.test(rawRange));
    const shouldTrackSlot = Boolean(sid) && (isContinuousLive || isExclusive) && !isSpecificByteRange;
    let sessionEntry: ActiveStreamEntry | null = null;

    res.on('close', () => {
      const abortedEarly = !res.writableEnded;
      if (abortedEarly) {
        abortProxy();
      }
      clearActiveSessionStream(sessionEntry, abortedEarly || isContinuousLive);
    });

    if (shouldTrackSlot) {
      const reg = registerActiveSessionStream(
        sid,
        abortProxy,
        isExclusive,
        safe.toString(),
        isContinuousLive,
        channelKey
      );
      sessionEntry = reg.entry;
      if (reg.waitMs > 0) {
        await new Promise((r) => setTimeout(r, reg.waitMs));
        if (clientClosed) return;
      }
    }

    try {
      const rawNoQueryLower = rawUrl.split('?')[0].toLowerCase();
      const rangeHeader =
        isSpecificByteRange || (rawRange && !isContinuousLive && !rawNoQueryLower.endsWith('.m3u8'))
          ? rawRange
          : '';
      let activeRange = rangeHeader;

      let upstream: UpstreamHttpStreamResult | null = null;
      let lastErr: any = null;
      let lastRejectedStatus = 0;
      const preferredUa = hostPreferredUaIndex.get(safe.hostname) ?? 0;
      const chromeUaIdx = FALLBACK_USER_AGENTS.length - 1;
      const fallbackUaIndices = Array.from(
        new Set([preferredUa, 0, 2, 1, 4, 5, chromeUaIdx].filter((i) => i >= 0 && i < FALLBACK_USER_AGENTS.length))
      ).slice(0, 4);

      type StreamAttempt = {
        ua: string;
        idx: number | null;
        headerMode: 'stalker' | 'cookie-only' | 'clean';
      };

      const buildAttempts = (): StreamAttempt[] => {
        if (!streamCtx?.isStalker) {
          return fallbackUaIndices.map((idx) => ({
            ua: FALLBACK_USER_AGENTS[idx],
            idx,
            headerMode: 'clean' as const,
          }));
        }
        const lavfUa = FALLBACK_USER_AGENTS[4]; // Lavf/60.16.100 (MAG internal FFmpeg player)
        const vlcUa = FALLBACK_USER_AGENTS[2]; // VLC/3.0.20
        const defaultList: StreamAttempt[] = [
          { ua: streamCtx.userAgent || STALKER_UA, idx: null, headerMode: 'stalker' },
          { ua: lavfUa, idx: 4, headerMode: 'clean' },
          { ua: FALLBACK_USER_AGENTS[0], idx: 0, headerMode: 'clean' },
          { ua: vlcUa, idx: 2, headerMode: 'clean' },
          { ua: FALLBACK_USER_AGENTS[0], idx: 0, headerMode: 'cookie-only' },
          { ua: FALLBACK_USER_AGENTS[chromeUaIdx], idx: chromeUaIdx, headerMode: 'clean' },
        ];
        const hostPref = stalkerHostPreferredMode.get(safe.hostname.toLowerCase());
        if (!hostPref) return defaultList;
        const first: StreamAttempt = {
          ua: hostPref.ua,
          idx: null,
          headerMode: hostPref.headerMode,
        };
        return [
          first,
          ...defaultList.filter(
            (a) => !(a.ua === first.ua && a.headerMode === first.headerMode)
          ),
        ];
      };

      let attempts = buildAttempts();
      let concurrencyRetries = 0;
      let stalkerTokenRefreshes = 0;

      const buildTargetCandidates = (
        u: URL
      ): Array<{ url: string; style?: XtreamLivePathStyle }> =>
        streamCtx?.isStalker
          ? (() => {
              const s = u.toString();
              const alt = s.replace(/\/c(\/(?:live|movie|series)\/)/i, '$1');
              return alt !== s ? [{ url: s }, { url: alt }] : [{ url: s }];
            })()
          : buildXtreamLiveUrlCandidates(u, expectM3u8);
      let targetCandidates = buildTargetCandidates(safe);
      const maxTotalProbes = streamCtx?.isStalker ? 8 : 5;
      const probeDeadline = Date.now() + (isContinuousLive ? 9500 : 12000);
      let totalProbes = 0;
      let consecutiveTimeouts = 0;
      let repeatedCdnBlocks = 0;
      let stopProbing = false;

      for (let tIdx = 0; tIdx < targetCandidates.length && !upstream && !stopProbing; tIdx++) {
        let activeTargetUrl = targetCandidates[tIdx].url;
        const activeTargetStyle = targetCandidates[tIdx].style;
        // Keep secondary Xtream path probes to 1 UA so we never trip CDN anti-flood bans
        const stepLimit =
          !streamCtx?.isStalker && tIdx > 0 ? 1 : Math.min(attempts.length, streamCtx?.isStalker ? 6 : 3);
        for (let step = 0; step < stepLimit && !stopProbing; step++) {
          if (totalProbes >= maxTotalProbes || Date.now() > probeDeadline) {
            stopProbing = true;
            break;
          }
          totalProbes += 1;
          const attempt = attempts[step];
          if (clientClosed) return;
          const reqHeaders: Record<string, string> = {};
          if (attempt.headerMode === 'stalker' && streamCtx.headers) {
            Object.assign(reqHeaders, streamCtx.headers);
          } else if (attempt.headerMode === 'cookie-only' && streamCtx.headers?.Cookie) {
            reqHeaders.Cookie = streamCtx.headers.Cookie;
          }
          if (activeRange) {
            reqHeaders['Range'] = activeRange;
          }

          try {
            const candidate = await openHttpStream(
              activeTargetUrl,
              attempt.ua,
              isContinuousLive ? 4500 : 8500,
              controller.signal,
              5,
              reqHeaders
            );
            consecutiveTimeouts = 0;

            if (clientClosed) {
              candidate.stream.destroy();
              return;
            }

            if (candidate.status === 416 && activeRange) {
              candidate.stream.destroy();
              activeRange = '';
              step -= 1;
              continue;
            }

            if (candidate.status === 456 || candidate.status === 458 || candidate.status === 509) {
              if (concurrencyRetries < 1) {
                concurrencyRetries += 1;
                candidate.stream.destroy();
                await new Promise((r) => setTimeout(r, 600));
                step -= 1;
                continue;
              }
              upstream = candidate;
              break;
            }

            if (candidate.status === 404 && tIdx < targetCandidates.length - 1) {
              lastRejectedStatus = candidate.status;
              candidate.stream.destroy();
              break;
            }

            const candCtRaw = candidate.headers['content-type'];
            const candCt = (Array.isArray(candCtRaw) ? candCtRaw.join(';') : candCtRaw || '').toLowerCase();
            const candLenRaw = candidate.headers['content-length'];
            const candLen = Array.isArray(candLenRaw) ? candLenRaw[0] : candLenRaw;
            const isRejectedHtmlOrEmpty =
              candidate.status >= 200 &&
              candidate.status < 300 &&
              (candCt.includes('text/html') || candLen === '0');

            // Retry alternative User-Agents / header modes (and refresh single-use Stalker play_token on rejection)
            if (
              candidate.status === 511 ||
              candidate.status === 513 ||
              candidate.status === 451 ||
              candidate.status === 884
            ) {
              repeatedCdnBlocks += 1;
              lastRejectedStatus = candidate.status;
              if (repeatedCdnBlocks >= 3) {
                candidate.stream.destroy();
                stopProbing = true;
                break;
              }
            } else {
              repeatedCdnBlocks = 0;
            }
            if (
              step < stepLimit - 1 &&
              (isRejectedHtmlOrEmpty || isRetryableStreamStatus(candidate.status))
            ) {
              lastRejectedStatus = candidate.status || lastRejectedStatus;
              candidate.stream.destroy();
              if (
                rawUrl.startsWith('stalker://play?') &&
                stalkerTokenRefreshes < 2 &&
                (isRejectedHtmlOrEmpty || isRetryableStreamStatus(candidate.status))
              ) {
                stalkerTokenRefreshes += 1;
                const freshCtx = await resolvePlayableStreamContext(rawUrl, {
                  bypassStalkerCache: true,
                });
                if (freshCtx) {
                  streamCtx = freshCtx;
                  safe = freshCtx.url;
                  targetCandidates = buildTargetCandidates(safe);
                  activeTargetUrl = targetCandidates[0]?.url || safe.toString();
                }
              }
              continue;
            }

            if (
              (candidate.status === 401 || candidate.status === 403 || candidate.status === 404) &&
              rawUrl.startsWith('stalker://play?') &&
              stalkerTokenRefreshes < 2
            ) {
              stalkerTokenRefreshes += 1;
              candidate.stream.destroy();
              const freshCtx = await resolvePlayableStreamContext(rawUrl, {
                bypassStalkerCache: true,
              });
              if (freshCtx) {
                streamCtx = freshCtx;
                safe = freshCtx.url;
                targetCandidates = buildTargetCandidates(safe);
                attempts = buildAttempts();
                tIdx = -1;
                break;
              }
              continue;
            }

            // If this target URL variant failed and we have more Xtream URL variants to try, move to next variant
            if (
              ((candidate.status < 200 || candidate.status >= 300) && candidate.status !== 206) ||
              isRejectedHtmlOrEmpty
            ) {
              if (tIdx < targetCandidates.length - 1) {
                lastRejectedStatus = candidate.status || lastRejectedStatus;
                candidate.stream.destroy();
                break;
              }
            }

            if (candidate.status >= 200 && candidate.status < 300) {
              if (attempt.idx !== null) {
                if (hostPreferredUaIndex.size > 500) hostPreferredUaIndex.clear();
                hostPreferredUaIndex.set(safe.hostname, attempt.idx);
              }
              if (activeTargetStyle) {
                if (hostPreferredXtreamPathStyle.size > 500) hostPreferredXtreamPathStyle.clear();
                hostPreferredXtreamPathStyle.set(safe.hostname.toLowerCase(), activeTargetStyle);
              }
              if (streamCtx.isStalker) {
                try {
                  if (stalkerHostPreferredMode.size > 150) stalkerHostPreferredMode.clear();
                  stalkerHostPreferredMode.set(safe.hostname.toLowerCase(), {
                    ua: attempt.ua,
                    headerMode: attempt.headerMode,
                  });
                  rememberStalkerStreamHeaders(
                    new URL(candidate.finalUrl || activeTargetUrl),
                    attempt.headerMode === 'stalker' && streamCtx.headers
                      ? streamCtx.headers
                      : attempt.headerMode === 'cookie-only' && streamCtx.headers?.Cookie
                        ? { Cookie: streamCtx.headers.Cookie }
                        : {},
                    attempt.ua
                  );
                } catch {
                  // ignore
                }
              }
            }
            upstream = candidate;
            break;
          } catch (err: any) {
            lastErr = err;
            if (clientClosed || err?.name === 'AbortError') return;
            if (err?.name === 'TimeoutError') {
              consecutiveTimeouts += 1;
              if (consecutiveTimeouts >= 2) {
                stopProbing = true;
              }
              break;
            }
          }
        }
      }

      if (!upstream) {
        if (!clientClosed && !res.headersSent) {
          res.setHeader('Access-Control-Allow-Origin', '*');
          res.setHeader('Access-Control-Expose-Headers', 'X-Upstream-Status');
          if (lastRejectedStatus > 0) {
            res.setHeader('X-Upstream-Status', String(lastRejectedStatus));
            res
              .status(normalizeSafeHttpStatus(lastRejectedStatus))
              .send(`IPTV upstream rejected request (HTTP ${lastRejectedStatus})`);
          } else {
            res.status(502).send(lastErr?.message || 'Stream proxy connection failed');
          }
        }
        return;
      }

      const finalUrl = upstream.finalUrl || safe.toString();
      const rawCt = upstream.headers['content-type'];
      const contentType = (Array.isArray(rawCt) ? rawCt.join(';') : rawCt || '').toLowerCase();
      const cleanFinalLower = finalUrl.split('?')[0].toLowerCase();
      const cleanRawLower = rawUrl.split('?')[0].toLowerCase();
      const ctIsPlaylist =
        contentType.includes('mpegurl') || contentType.includes('x-mpegurl');
      const ctIndicatesBinaryMedia =
        !ctIsPlaylist &&
        (contentType.startsWith('video/') || contentType.startsWith('audio/'));
      const isKnownBinaryExt =
        /\.(ts|aac|mp3|mp4|mkv|webm|flv|avi|mov|m4v|m4s)$/i.test(cleanFinalLower) ||
        /\.(ts|aac|mp3|mp4|mkv|webm|flv|avi|mov|m4v|m4s)$/i.test(cleanRawLower);
      const isPartialMedia = upstream.status === 206 && !ctIsPlaylist && !cleanFinalLower.endsWith('.m3u8') && !cleanRawLower.endsWith('.m3u8');
      const looksM3u8 =
        expectM3u8 ||
        (!ctIndicatesBinaryMedia &&
          !isSpecificByteRange &&
          !(isKnownBinaryExt && !ctIsPlaylist) &&
          !isPartialMedia &&
          (ctIsPlaylist ||
            cleanFinalLower.endsWith('.m3u8') ||
            cleanRawLower.endsWith('.m3u8') ||
            isContinuousLive ||
            contentType === '' ||
            contentType.includes('application/octet-stream') ||
            contentType.includes('text/plain')));

      res.setHeader('Access-Control-Allow-Origin', '*');
      res.setHeader(
        'Access-Control-Expose-Headers',
        'Content-Length, Content-Range, Accept-Ranges, X-Detected-Stream-Type, X-Upstream-Status'
      );

      if ((upstream.status < 200 || upstream.status >= 300) && upstream.status !== 206) {
        const rawCode = upstream.status || 502;
        upstream.stream.destroy();
        res.setHeader('X-Upstream-Status', String(rawCode));
        res
          .status(normalizeSafeHttpStatus(rawCode))
          .send(`IPTV upstream returned HTTP ${rawCode}`);
        return;
      }

      // If Hls.js explicitly requested an HLS manifest (expect=m3u8) and upstream clearly serves binary video/audio,
      // reject immediately with 415 so Hls.js never hangs downloading an infinite live MPEG-TS stream into XHR!
      if (expectM3u8 && ctIndicatesBinaryMedia) {
        upstream.stream.destroy();
        res.setHeader(
          'X-Detected-Stream-Type',
          contentType.includes('mp2t') || cleanFinalLower.endsWith('.ts') ? 'mpegts' : 'binary'
        );
        res.status(415).send('Stream is binary media, not an HLS .m3u8 manifest.');
        return;
      }

      let passthroughHead: Buffer | null = null;
      let passthroughEnded = false;

      if (looksM3u8) {
        const sniff = await readPlaylistOrBinaryHead(upstream.stream);
        if (clientClosed) {
          upstream.stream.destroy();
          return;
        }
        if (sniff.isPlaylist) {
          const baseUrl = new URL(finalUrl);
          const rewritten = sniff.text
            .split('\n')
            .map((line) => {
              const trimmed = line.trim();
              if (!trimmed) return line;
              if (trimmed.startsWith('#')) {
                return line.replace(/URI="([^"]+)"/g, (_m, uri) => {
                  try {
                    const resolved = new URL(uri, baseUrl).toString();
                    return `URI="/api/stream?url=${encodeURIComponent(resolved)}"`;
                  } catch {
                    return `URI="${uri}"`;
                  }
                });
              }
              try {
                const resolved = new URL(trimmed, baseUrl).toString();
                return `/api/stream?url=${encodeURIComponent(resolved)}`;
              } catch {
                return line;
              }
            })
            .join('\n');

          res.setHeader('Content-Type', 'application/vnd.apple.mpegurl; charset=utf-8');
          res.setHeader('Cache-Control', 'no-cache');
          res.status(200).send(rewritten);
          return;
        }
        if (expectM3u8) {
          upstream.stream.destroy();
          const detectedKind =
            sniff.head && sniff.head[0] === 0x47 ? 'mpegts' : 'binary';
          res.setHeader('X-Detected-Stream-Type', detectedKind);
          res.status(415).send('Stream is raw binary media, not an HLS .m3u8 manifest.');
          return;
        }
        passthroughHead = sniff.head;
        passthroughEnded = sniff.ended;
      }

      if (contentType.includes('text/html') && !ctIsPlaylist) {
        upstream.stream.destroy();
        res.status(502).send('Upstream returned an HTML page instead of video stream.');
        return;
      }

      const headHasMp4Magic = Boolean(
        passthroughHead &&
          passthroughHead.length >= 8 &&
          passthroughHead.subarray(4, 8).toString('ascii') === 'ftyp'
      );
      const headHasMkvMagic = Boolean(
        passthroughHead &&
          passthroughHead.length >= 4 &&
          passthroughHead[0] === 0x1a &&
          passthroughHead[1] === 0x45 &&
          passthroughHead[2] === 0xdf &&
          passthroughHead[3] === 0xa3
      );

      // Binary video/audio stream passthrough
      if (ctIndicatesBinaryMedia) {
        res.setHeader('Content-Type', contentType);
      } else if (cleanFinalLower.endsWith('.ts') || cleanRawLower.endsWith('.ts') || (passthroughHead && passthroughHead[0] === 0x47)) {
        res.setHeader('Content-Type', 'video/mp2t');
      } else if (headHasMp4Magic || cleanFinalLower.endsWith('.mp4') || cleanFinalLower.endsWith('.m4v') || cleanRawLower.endsWith('.mp4') || cleanRawLower.endsWith('.m4v')) {
        res.setHeader('Content-Type', 'video/mp4');
      } else if (cleanFinalLower.endsWith('.webm') || cleanRawLower.endsWith('.webm')) {
        res.setHeader('Content-Type', 'video/webm');
      } else if (headHasMkvMagic || cleanFinalLower.endsWith('.mkv') || cleanRawLower.endsWith('.mkv')) {
        res.setHeader('Content-Type', 'video/x-matroska');
      } else if (cleanFinalLower.endsWith('.avi') || cleanRawLower.endsWith('.avi')) {
        res.setHeader('Content-Type', 'video/x-msvideo');
      } else if (cleanFinalLower.endsWith('.flv') || cleanRawLower.endsWith('.flv')) {
        res.setHeader('Content-Type', 'video/x-flv');
      } else if (contentType && !contentType.includes('octet-stream') && !looksM3u8) {
        res.setHeader('Content-Type', contentType);
      } else {
        res.setHeader('Content-Type', 'application/octet-stream');
      }

      const pickHeader = (name: string) => {
        const v = upstream!.headers[name];
        return Array.isArray(v) ? v[0] : v;
      };
      const contentLength = pickHeader('content-length');
      if (contentLength) res.setHeader('Content-Length', contentLength);
      const contentRange = pickHeader('content-range');
      if (contentRange) res.setHeader('Content-Range', contentRange);
      const acceptRanges = pickHeader('accept-ranges');
      if (acceptRanges) {
        res.setHeader('Accept-Ranges', acceptRanges);
      } else if (!isContinuousLive && !looksM3u8) {
        res.setHeader('Accept-Ranges', 'bytes');
      }

      const isMpegTsBinary =
        cleanFinalLower.endsWith('.ts') ||
        Boolean(passthroughHead && passthroughHead[0] === 0x47);
      res.status(upstream.status);
      if (isContinuousLive && isMpegTsBinary && !passthroughEnded) {
        const liveOut = new PassThrough();
        nodeStreamRef = liveOut;
        liveOut.pipe(res);

        let activeUpstreamStream: Readable = upstream.stream;
        let activeAlignedStream: Readable | null = null;
        let reconnectsLeft = 8;
        let reconnecting = false;
        const reconnectUa =
          FALLBACK_USER_AGENTS[hostPreferredUaIndex.get(safe.hostname) ?? 0] ||
          FALLBACK_USER_AGENTS[0];

        const attachSegment = (src: Readable, head: Buffer | null) => {
          if (clientClosed || liveOut.destroyed) {
            if (!src.destroyed) src.destroy();
            return;
          }
          activeUpstreamStream = src;
          const alignedTs = createKeyframeAlignedTsStream(src, head);
          activeAlignedStream = alignedTs;
          let segmentFinished = false;

          const scheduleReconnectOrEnd = () => {
            if (segmentFinished) return;
            segmentFinished = true;
            if (clientClosed || liveOut.destroyed) {
              if (!liveOut.destroyed) liveOut.end();
              return;
            }
            if (reconnectsLeft <= 0 || reconnecting) {
              if (!liveOut.destroyed) liveOut.end();
              return;
            }
            reconnecting = true;
            reconnectsLeft -= 1;
            setTimeout(async () => {
              reconnecting = false;
              if (clientClosed || liveOut.destroyed) return;
              try {
                let reconnectTarget = finalUrl || safe.toString();
                let reconnectHeaders: Record<string, string> | undefined = streamCtx?.headers;
                let effectiveReconnectUa = streamCtx?.isStalker
                  ? streamCtx.userAgent || STALKER_UA
                  : reconnectUa;
                if (rawUrl.startsWith('stalker://play?')) {
                  const freshCtx = await resolvePlayableStreamContext(rawUrl, {
                    bypassStalkerCache: true,
                  });
                  if (freshCtx) {
                    reconnectTarget = freshCtx.url.toString();
                    reconnectHeaders = freshCtx.headers;
                    effectiveReconnectUa = freshCtx.userAgent || STALKER_UA;
                  }
                }
                const nextUp = await openHttpStream(
                  reconnectTarget,
                  effectiveReconnectUa,
                  9000,
                  controller.signal,
                  5,
                  reconnectHeaders
                );
                if (clientClosed || liveOut.destroyed) {
                  nextUp.stream.destroy();
                  return;
                }
                if (nextUp.status >= 200 && nextUp.status < 300) {
                  attachSegment(nextUp.stream, null);
                } else {
                  nextUp.stream.destroy();
                  if (!liveOut.destroyed) liveOut.end();
                }
              } catch {
                if (!liveOut.destroyed) liveOut.end();
              }
            }, 350);
          };

          src.on('error', () => {
            if (!alignedTs.destroyed) alignedTs.destroy();
            scheduleReconnectOrEnd();
          });
          alignedTs.on('error', scheduleReconnectOrEnd);
          alignedTs.on('end', scheduleReconnectOrEnd);
          alignedTs.pipe(liveOut, { end: false });
          if (head) {
            src.resume();
          }
        };

        res.on('close', () => {
          if (activeAlignedStream && !activeAlignedStream.destroyed) activeAlignedStream.destroy();
          if (activeUpstreamStream && !activeUpstreamStream.destroyed) activeUpstreamStream.destroy();
          if (!liveOut.destroyed) liveOut.destroy();
        });

        attachSegment(upstream.stream, passthroughHead);
      } else {
        if (passthroughHead && passthroughHead.length > 0) {
          res.write(passthroughHead);
        }
        if (passthroughEnded) {
          res.end();
          return;
        }
        nodeStreamRef = upstream.stream;
        if (!isContinuousLive) {
          upstream.stream.setTimeout(600_000, () => {
            upstream?.stream.destroy(new Error('Upstream VOD socket timed out'));
          });
        }
        upstream.stream.on('error', () => {
          if (!res.headersSent) res.status(502).end();
          else res.end();
        });
        upstream.stream.pipe(res);
        if (passthroughHead) {
          upstream.stream.resume();
        }
      }
    } catch (err: any) {
      if (err?.name !== 'AbortError' && !res.headersSent) {
        res.status(502).send('Stream proxy error');
      }
    } finally {
      if (sessionEntry && clientClosed) {
        clearActiveSessionStream(sessionEntry, true);
      }
    }
  });

  // Shared upstream stream probe/opener for Live HLS & VOD Remux bridges
  type BridgeUpstreamResolution =
    | { ok: true; kind: 'hls'; inputUrl: string; ua: string; playlistText: string }
    | { ok: true; kind: 'vod'; inputUrl: string; ua: string }
    | { ok: true; kind: 'ts'; stream: Readable; codecInfo: DetectedTsCodecs | null; ua: string }
    | { ok: false; status: number; message: string };

  const resolveUpstreamForBridge = async (
    originalUrl: string,
    skipTsCodecSniff: boolean,
    isClosed: () => boolean,
    setController: (ctrl: AbortController | null) => void,
    setStream: (s: Readable | null) => void,
    rawDescriptorUrl = ''
  ): Promise<BridgeUpstreamResolution> => {
    const originalCleanLower = originalUrl.split('?')[0].toLowerCase();
    const isVodUrl =
      /\.(mp4|mkv|avi|mov|wmv|flv|m4v|webm)$/i.test(originalCleanLower) ||
      originalCleanLower.includes('/movie/') ||
      originalCleanLower.includes('/series/');

    const xtreamLiveMatch = originalUrl.match(
      /^(https?:\/\/[^/]+?)(?:\/live)?\/([^/?#]+)\/([^/?#]+)\/(\d+)(?:\.(m3u8|ts))?(\?.*)?$/i
    );
    let candidateUrls = [originalUrl];
    if (
      xtreamLiveMatch &&
      !isVodUrl &&
      !['movie', 'series', 'timeshift'].includes(xtreamLiveMatch[2].toLowerCase())
    ) {
      const [, origin, user, pass, id, rawExt, qs = ''] = xtreamLiveMatch;
      const ext = (rawExt || '').toLowerCase();
      // For the server FFmpeg bridge, raw continuous MPEG-TS (.ts) or extensionless /user/pass/id starts in <0.5s;
      // falls back immediately to /live/... and .m3u8 if the provider restricts path formats.
      const ordered =
        ext === 'm3u8'
          ? [
              `${origin}/live/${user}/${pass}/${id}.ts${qs}`,
              `${origin}/${user}/${pass}/${id}${qs}`,
              originalUrl,
            ]
          : [
              originalUrl,
              `${origin}/${user}/${pass}/${id}${qs}`,
              `${origin}/live/${user}/${pass}/${id}.m3u8${qs}`,
            ];
      candidateUrls = Array.from(new Set(ordered));
    }

    let lastFailureMsg = 'Unable to open stream for playback bridge.';
    let lastHttpStatus = 502;
    let bridgeStalkerRefreshes = 0;
    const bridgeDeadline = Date.now() + 10000;
    const maxBridgeProbes = rawDescriptorUrl.startsWith('stalker://play?') ? 6 : 4;
    let totalBridgeProbes = 0;
    let bridgeTimeouts = 0;
    let bridgeCdnBlocks = 0;
    let stopBridgeProbing = false;

    for (let candIdx = 0; candIdx < candidateUrls.length && !stopBridgeProbing; candIdx++) {
      let candidateUrl = candidateUrls[candIdx];
      if (isClosed()) return { ok: false, status: 499, message: 'Client disconnected' };

      const hasFallbackCand = candidateUrls.length > 1 && candIdx < candidateUrls.length - 1;
      const connectTimeoutMs = hasFallbackCand ? 3200 : 4500;

      let candHost = '';
      try {
        candHost = new URL(candidateUrl).hostname;
      } catch {
        // ignore
      }
      const stalkerCtx = lookupStalkerStreamHeaders(candidateUrl);
      const preferredUa = candHost ? (hostPreferredUaIndex.get(candHost) ?? 0) : 0;
      const allOrderedUas = Array.from(
        new Set([
          preferredUa,
          0,
          2,
          1,
          4,
          5,
          FALLBACK_USER_AGENTS.length - 1,
        ].filter((i) => i >= 0 && i < FALLBACK_USER_AGENTS.length))
      );
      const fallbackUaIndices =
        candIdx === 0 ? allOrderedUas.slice(0, 2) : allOrderedUas.slice(0, 1);
      const hostPref = candHost ? stalkerHostPreferredMode.get(candHost.toLowerCase()) : undefined;
      const baseStalkerList: Array<{ ua: string; idx: number | null; headers?: Record<string, string> }> =
        stalkerCtx
          ? [
              { ua: stalkerCtx.userAgent || STALKER_UA, idx: null, headers: stalkerCtx.headers },
              { ua: FALLBACK_USER_AGENTS[4], idx: 4, headers: undefined },
              { ua: FALLBACK_USER_AGENTS[0], idx: 0, headers: undefined },
              { ua: FALLBACK_USER_AGENTS[2], idx: 2, headers: undefined },
              ...(stalkerCtx.headers?.Cookie
                ? [{ ua: FALLBACK_USER_AGENTS[0], idx: 0, headers: { Cookie: stalkerCtx.headers.Cookie } }]
                : []),
              ...fallbackUaIndices
                .filter((i) => i !== 0 && i !== 2 && i !== 4)
                .map((idx) => ({ ua: FALLBACK_USER_AGENTS[idx], idx, headers: undefined })),
            ]
          : [];
      const uaList: Array<{ ua: string; idx: number | null; headers?: Record<string, string> }> =
        stalkerCtx
          ? hostPref
            ? [
                {
                  ua: hostPref.ua,
                  idx: null,
                  headers:
                    hostPref.headerMode === 'stalker'
                      ? stalkerCtx.headers
                      : hostPref.headerMode === 'cookie-only' && stalkerCtx.headers?.Cookie
                        ? { Cookie: stalkerCtx.headers.Cookie }
                        : undefined,
                },
                ...baseStalkerList.filter((e) => e.ua !== hostPref.ua),
              ]
            : baseStalkerList
          : fallbackUaIndices.map((idx) => ({ ua: FALLBACK_USER_AGENTS[idx], idx }));
      let concurrencyRetries = 0;

      for (let step = 0; step < uaList.length && !stopBridgeProbing; step++) {
        if (isClosed()) return { ok: false, status: 499, message: 'Client disconnected' };
        if (totalBridgeProbes >= maxBridgeProbes || Date.now() > bridgeDeadline) {
          stopBridgeProbing = true;
          break;
        }
        totalBridgeProbes += 1;
        const uaEntry = uaList[step];
        const ua = uaEntry.ua;

        const ctrl = new AbortController();
        setController(ctrl);

        try {
          const upstream = await openHttpStream(
            candidateUrl,
            ua,
            connectTimeoutMs,
            ctrl.signal,
            5,
            uaEntry.headers
          );
          bridgeTimeouts = 0;

          if (isClosed()) {
            upstream.stream.destroy();
            return { ok: false, status: 499, message: 'Client disconnected' };
          }

          const upCtRaw = upstream.headers['content-type'];
          const upCt = (Array.isArray(upCtRaw) ? upCtRaw.join(';') : upCtRaw || '').toLowerCase();
          const upLenRaw = upstream.headers['content-length'];
          const upLen = Array.isArray(upLenRaw) ? upLenRaw[0] : upLenRaw;
          const isBadHtmlOrEmpty =
            upstream.status >= 200 &&
            upstream.status < 300 &&
            (upCt.includes('text/html') || upLen === '0');

          if (upstream.status < 200 || upstream.status >= 300 || isBadHtmlOrEmpty) {
            lastHttpStatus =
              upstream.status === 458 || upstream.status === 456 || upstream.status === 509
                ? upstream.status
                : 502;
            lastFailureMsg = isBadHtmlOrEmpty
              ? 'IPTV upstream returned HTML or empty response'
              : `IPTV upstream returned HTTP ${upstream.status}`;
            upstream.stream.destroy();

            if (
              upstream.status === 511 ||
              upstream.status === 513 ||
              upstream.status === 451 ||
              upstream.status === 884
            ) {
              bridgeCdnBlocks += 1;
              if (bridgeCdnBlocks >= 3) {
                stopBridgeProbing = true;
                break;
              }
            } else {
              bridgeCdnBlocks = 0;
            }

            if (upstream.status === 456 || upstream.status === 458 || upstream.status === 509) {
              if (concurrencyRetries < 2) {
                concurrencyRetries += 1;
                await new Promise((r) => setTimeout(r, concurrencyRetries === 1 ? 1800 : 2600));
                if (!hasFallbackCand) {
                  step -= 1;
                  continue;
                }
              }
              break;
            }

            if (
              step < uaList.length - 1 &&
              (isBadHtmlOrEmpty || isRetryableStreamStatus(upstream.status))
            ) {
              if (rawDescriptorUrl.startsWith('stalker://play?') && bridgeStalkerRefreshes < 2) {
                bridgeStalkerRefreshes += 1;
                const fresh = await resolvePlayableStreamContext(rawDescriptorUrl, {
                  bypassStalkerCache: true,
                });
                if (fresh) {
                  candidateUrl = fresh.url.toString();
                }
              }
              await new Promise((r) => setTimeout(r, 120));
              continue;
            }
            break;
          }

          if (candHost && uaEntry.idx !== null) {
            if (hostPreferredUaIndex.size > 500) hostPreferredUaIndex.clear();
            hostPreferredUaIndex.set(candHost, uaEntry.idx);
          }

          const finalUrl = upstream.finalUrl || candidateUrl;
          if (stalkerCtx) {
            try {
              rememberStalkerStreamHeaders(new URL(finalUrl), uaEntry.headers || {}, ua);
            } catch {
              // ignore
            }
          }
          const rawCt = upstream.headers['content-type'];
          const contentType = (Array.isArray(rawCt) ? rawCt.join(';') : rawCt || '').toLowerCase();
          const finalCleanLower = finalUrl.split('?')[0].toLowerCase();
          const ctIsPlaylist =
            contentType.includes('mpegurl') || contentType.includes('x-mpegurl');
          const ctIndicatesBinaryMedia =
            !ctIsPlaylist &&
            (contentType.startsWith('video/') || contentType.startsWith('audio/'));
          const isVodMedia =
            isVodUrl ||
            /\.(mp4|mkv|avi|mov|wmv|flv|m4v|webm)$/i.test(finalCleanLower) ||
            contentType.includes('mp4') ||
            contentType.includes('matroska') ||
            contentType.includes('msvideo') ||
            contentType.includes('quicktime');

          if (isVodMedia) {
            upstream.stream.destroy();
            setController(null);
            return { ok: true, kind: 'vod', inputUrl: finalUrl, ua };
          }

          const maybePlaylist =
            !ctIndicatesBinaryMedia &&
            (ctIsPlaylist ||
              finalCleanLower.endsWith('.m3u8') ||
              contentType === '' ||
              contentType.includes('application/octet-stream') ||
              contentType.includes('text/plain'));

          let sniffedHead: Buffer | null = null;
          let sniffedEnded = false;

          if (maybePlaylist) {
            const sniff = await readPlaylistOrBinaryHead(upstream.stream).catch(() => null);
            if (!sniff) {
              upstream.stream.destroy();
              setController(null);
              lastHttpStatus = 502;
              lastFailureMsg = 'Upstream failed while reading stream header.';
              continue;
            }
            if (sniff.isPlaylist) {
              upstream.stream.destroy();
              setController(null);
              if (!sniff.text.includes('#EXTM3U')) {
                lastHttpStatus = 502;
                lastFailureMsg = 'Upstream returned invalid HLS playlist.';
                continue;
              }
              let resolvedPlaylistUrl = finalUrl;
              let resolvedPlaylistText = sniff.text;
              // If upstream returned a Master Playlist (#EXT-X-STREAM-INF), select ONE best variant URL
              // so FFmpeg does not probe all variants in parallel and hit IPTV max_connections limits.
              if (sniff.text.includes('#EXT-X-STREAM-INF')) {
                const lines = sniff.text.split('\n');
                let bestUri = '';
                let bestInfLine = '';
                let bestScore = -1;
                for (let li = 0; li < lines.length; li++) {
                  const ln = lines[li].trim();
                  if (!ln.startsWith('#EXT-X-STREAM-INF')) continue;
                  let uriLine = '';
                  for (let lj = li + 1; lj < lines.length; lj++) {
                    const candidate = lines[lj].trim();
                    if (!candidate) continue;
                    if (!candidate.startsWith('#')) {
                      uriLine = candidate;
                      break;
                    }
                  }
                  if (!uriLine) continue;
                  const bwMatch = ln.match(/BANDWIDTH=(\d+)/i);
                  const bw = bwMatch ? Number(bwMatch[1]) : 1000000;
                  const codecsMatch = ln.match(/CODECS="([^"]+)"/i);
                  const cStr = codecsMatch ? codecsMatch[1].toLowerCase() : '';
                  const isAvcVariant = cStr.includes('avc1');
                  // If forcing H.264 transcode and master playlist already provides an H.264 variant, prefer it
                  const score = skipTsCodecSniff && isAvcVariant ? bw + 1_000_000_000 : bw;
                  if (score > bestScore) {
                    bestScore = score;
                    bestUri = uriLine;
                    bestInfLine = ln;
                  }
                }
                if (bestUri) {
                  try {
                    resolvedPlaylistUrl = new URL(bestUri, finalUrl).toString();
                    resolvedPlaylistText = `${bestInfLine}\n${resolvedPlaylistUrl}`;
                  } catch {
                    // keep finalUrl if variant URL cannot be resolved
                  }
                }
              }
              return {
                ok: true,
                kind: 'hls',
                inputUrl: resolvedPlaylistUrl,
                ua,
                playlistText: resolvedPlaylistText,
              };
            }
            sniffedHead = sniff.head;
            sniffedEnded = sniff.ended;

            if (sniffedEnded && (!sniffedHead || sniffedHead.length === 0)) {
              upstream.stream.destroy();
              setController(null);
              lastHttpStatus = 502;
              lastFailureMsg = 'Upstream returned an empty video stream.';
              continue;
            }

            const textPreview = sniffedHead
              .toString('utf8', 0, Math.min(sniffedHead.length, 256))
              .trimStart();
            if (
              sniffedHead[0] !== 0x47 &&
              !sniffedHead.slice(0, 4).toString().startsWith('FLV') &&
              (textPreview.startsWith('<') ||
                textPreview.startsWith('{') ||
                contentType.includes('text/html') ||
                contentType.includes('application/json'))
            ) {
              upstream.stream.destroy();
              setController(null);
              lastHttpStatus = 502;
              lastFailureMsg = 'Upstream returned HTML/JSON text instead of video stream.';
              continue;
            }
          }

          let sourceStream: Readable = upstream.stream;
          if (sniffedHead) {
            const combined = new PassThrough();
            if (sniffedHead.length > 0) combined.write(sniffedHead);
            if (sniffedEnded) {
              combined.end();
            } else {
              upstream.stream.on('error', (err) => {
                if (!combined.destroyed) combined.destroy(err);
              });
              upstream.stream.pipe(combined);
              upstream.stream.resume();
            }
            combined.on('close', () => {
              if (!upstream.stream.destroyed) upstream.stream.destroy();
            });
            sourceStream = combined;
          }

          const alignedSourceStream = createKeyframeAlignedTsStream(sourceStream);
          setStream(alignedSourceStream);
          if (skipTsCodecSniff) {
            const quickCodec =
              sniffedHead && sniffedHead.length >= 376 ? detectMpegTsCodecs(sniffedHead) : null;
            return { ok: true, kind: 'ts', stream: alignedSourceStream, codecInfo: quickCodec, ua };
          }
          const { codecInfo, replayStream } = await sniffMpegTsAndCreateReplay(alignedSourceStream);
          if (isClosed()) {
            replayStream.destroy();
            return { ok: false, status: 499, message: 'Client disconnected' };
          }
          setStream(replayStream);
          return { ok: true, kind: 'ts', stream: replayStream, codecInfo, ua };
        } catch (err: any) {
          setController(null);
          if (isClosed() || err?.name === 'AbortError') {
            return { ok: false, status: 499, message: 'Client disconnected' };
          }
          lastHttpStatus = 502;
          if (err?.name === 'TimeoutError') {
            bridgeTimeouts += 1;
            lastFailureMsg = 'Timed out connecting to live stream.';
            if (bridgeTimeouts >= 2) {
              stopBridgeProbing = true;
            }
            break;
          }
          lastFailureMsg = err?.message || 'Upstream connection failed.';
        }
      }
    }

    return { ok: false, status: lastHttpStatus, message: lastFailureMsg };
  };

  // Live HLS (.m3u8) Bridge for 4K / UHD / HEVC / Dolby AC-3 / E-AC-3 channels
  const HLS_TMP_ROOT = path.join(os.tmpdir(), 'nmtv_hls');
  try {
    fs.rmSync(HLS_TMP_ROOT, { recursive: true, force: true });
    fs.mkdirSync(HLS_TMP_ROOT, { recursive: true });
  } catch {
    // ignore
  }

  interface HlsBridgeJob {
    jobId: string;
    jobKey: string;
    sid: string;
    instanceId: string;
    dir: string;
    lastAccessAt: number;
    pendingClients: number;
    ready: boolean;
    exited: boolean;
    errorMsg: string;
    stop: () => void;
    readyPromise: Promise<boolean>;
  }

  const activeHlsJobs = new Map<string, HlsBridgeJob>();
  const hlsJobsById = new Map<string, HlsBridgeJob>();

  setInterval(() => {
    const now = Date.now();
    for (const job of Array.from(hlsJobsById.values())) {
      if (now - job.lastAccessAt > 25000) {
        job.stop();
      }
    }
  }, 5000).unref();

  app.get('/api/stream/hls/stop', (req: Request, res: Response) => {
    const sid = String(req.query.sid || '').trim();
    const inst = String(req.query.inst || '').trim();
    if (sid) {
      let stoppedAny = false;
      for (const job of Array.from(hlsJobsById.values())) {
        if (job.sid === sid && (!inst || job.instanceId === inst)) {
          stoppedAny = true;
          job.stop();
        }
      }
      if (stoppedAny) {
        lastExclusiveAbortAt = Date.now();
      }
    }
    res.json({ ok: true });
  });

  const ALLOWED_QUALITY_HEIGHTS = new Set([480, 720, 1080, 1440, 2160, 4320]);
  const parseTargetQualityHeight = (raw: unknown): number => {
    const parsed = Math.floor(Number(raw) || 0);
    return ALLOWED_QUALITY_HEIGHTS.has(parsed) ? parsed : 0;
  };
  const buildQualityScaleEncodeProfile = (
    maxHeight: number,
    isVod: boolean,
    is4kHint: boolean
  ): { vf: string; crf: string; maxrate: string; bufsize: string; preset: string } => {
    switch (maxHeight) {
      case 480:
        return {
          vf: "scale=-2:'trunc(min(480,ih)/2)*2':flags=fast_bilinear,format=yuv420p",
          crf: '22',
          maxrate: '2200k',
          bufsize: '4400k',
          preset: isVod ? 'superfast' : 'ultrafast',
        };
      case 720:
        return {
          vf: "scale=-2:'trunc(min(720,ih)/2)*2':flags=fast_bilinear,format=yuv420p",
          crf: '20',
          maxrate: '4500k',
          bufsize: '9000k',
          preset: isVod ? 'superfast' : 'ultrafast',
        };
      case 1080:
        return {
          vf: "scale=-2:'trunc(min(1080,ih)/2)*2':flags=fast_bilinear,format=yuv420p",
          crf: '19',
          maxrate: '9000k',
          bufsize: '18000k',
          preset: 'ultrafast',
        };
      case 1440:
        return {
          vf: "scale=-2:'trunc(min(1440,ih)/2)*2':flags=fast_bilinear,format=yuv420p",
          crf: '18',
          maxrate: '15000k',
          bufsize: '30000k',
          preset: 'ultrafast',
        };
      case 2160:
        return {
          vf: "scale=-2:'trunc(min(2160,ih)/2)*2':flags=fast_bilinear,format=yuv420p",
          crf: '18',
          maxrate: '24000k',
          bufsize: '48000k',
          preset: 'ultrafast',
        };
      case 4320:
        return {
          vf: "scale=-2:'trunc(min(4320,ih)/2)*2':flags=fast_bilinear,format=yuv420p",
          crf: '17',
          maxrate: '38000k',
          bufsize: '76000k',
          preset: 'ultrafast',
        };
      default:
        return {
          vf: "scale='min(1920,iw)':-2:flags=fast_bilinear,format=yuv420p",
          crf: isVod ? '21' : is4kHint ? '19' : '20',
          maxrate: isVod ? '6500k' : is4kHint ? '10000k' : '7500k',
          bufsize: isVod ? '13000k' : is4kHint ? '20000k' : '15000k',
          preset: 'ultrafast',
        };
    }
  };

  app.get('/api/stream/hls/manifest.m3u8', async (req: Request, res: Response) => {
    const rawUrl = String(req.query.url || '').trim();
    const sid = String(req.query.sid || req.ip || 'default');
    const inst = String(req.query.inst || '').trim();
    const isExclusive = req.query.exclusive !== '0';
    const forceVideo = req.query.forceVideo === '1';
    const forceAudio = req.query.forceAudio === '1';
    const allowHevcCopy = req.query.allowHevcCopy === '1';
    const is4kHint = req.query.is4k === '1';
    const maxHeight = parseTargetQualityHeight(req.query.maxHeight);

    if (!rawUrl || (!rawUrl.startsWith('stalker://play?') && !isSafePublicUrl(rawUrl))) {
      res.status(400).send('Invalid or restricted stream URL');
      return;
    }

    const jobKey = `${sid}|${rawUrl}|${forceVideo ? '1' : '0'}|${forceAudio ? '1' : '0'}|${allowHevcCopy ? '1' : '0'}|h=${maxHeight}`;

    const servePlaylistFromJob = (job: HlsBridgeJob): boolean => {
      const m3u8Path = path.join(job.dir, 'stream.m3u8');
      if (!fs.existsSync(m3u8Path)) return false;
      const content = fs.readFileSync(m3u8Path, 'utf8');
      if (!content.includes('#EXTINF')) return false;

      const rewritten = content
        .split('\n')
        .map((line) => {
          const trimmed = line.trim();
          if (!trimmed) return line;
          if (trimmed.startsWith('#')) {
            return line.replace(/URI="([^"]+)"/g, (_m, uri) => {
              if (uri.startsWith('/')) return `URI="${uri}"`;
              return `URI="/api/stream/hls/${job.jobId}/${encodeURIComponent(uri)}"`;
            });
          }
          if (trimmed.startsWith('/')) return line;
          return `/api/stream/hls/${job.jobId}/${encodeURIComponent(trimmed)}`;
        })
        .join('\n');

      res.setHeader('Access-Control-Allow-Origin', '*');
      res.setHeader('Content-Type', 'application/vnd.apple.mpegurl; charset=utf-8');
      res.setHeader('Cache-Control', 'no-cache, no-store');
      res.status(200).send(rewritten);
      return true;
    };

    const existing = activeHlsJobs.get(jobKey);
    if (existing && !existing.exited) {
      existing.lastAccessAt = Date.now();
      if (inst) existing.instanceId = inst;
      existing.pendingClients += 1;
      let existingAborted = false;
      req.on('close', () => {
        existing.pendingClients = Math.max(0, existing.pendingClients - 1);
        if (!res.writableEnded) {
          existingAborted = true;
          if (!existing.ready && existing.pendingClients === 0) {
            existing.stop();
          }
        }
      });
      const ready = await existing.readyPromise;
      if (existingAborted) return;
      if (ready && servePlaylistFromJob(existing)) {
        return;
      }
      const errStatus = existing.errorMsg.includes('509')
        ? 509
        : existing.errorMsg.includes('458')
        ? 458
        : existing.errorMsg.includes('456')
        ? 456
        : 502;
      const upstreamCodeMatch = existing.errorMsg.match(/\bHTTP\s+(\d{3})\b/i);
      const errText = existing.errorMsg || 'Failed to start HLS stream';
      existing.stop();
      res.setHeader('Access-Control-Allow-Origin', '*');
      res.setHeader('Access-Control-Expose-Headers', 'X-Upstream-Status');
      if (upstreamCodeMatch) {
        res.setHeader('X-Upstream-Status', upstreamCodeMatch[1]);
      }
      res.setHeader('Content-Type', 'text/plain; charset=utf-8');
      res.status(errStatus).send(errText);
      return;
    }

    const safe = await resolvePlayableStreamUrl(rawUrl);
    if (!safe) {
      res.status(400).send('Invalid or restricted stream URL');
      return;
    }
    const safeUrl = safe.toString();

    const jobId = `hls_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 8)}`;
    const jobDir = path.join(HLS_TMP_ROOT, jobId);
    fs.mkdirSync(jobDir, { recursive: true });

    let stopped = false;
    let currentProc: ChildProcess | null = null;
    let upstreamController: AbortController | null = null;
    let upstreamNodeStream: Readable | null = null;
    let sessionEntry: ActiveStreamEntry | null = null;

    const job: HlsBridgeJob = {
      jobId,
      jobKey,
      sid,
      instanceId: inst,
      dir: jobDir,
      lastAccessAt: Date.now(),
      pendingClients: 1,
      ready: false,
      exited: false,
      errorMsg: '',
      stop: () => {
        if (stopped) return;
        stopped = true;
        job.exited = true;
        if (activeHlsJobs.get(jobKey) === job) activeHlsJobs.delete(jobKey);
        hlsJobsById.delete(jobId);
        if (upstreamController) {
          try {
            upstreamController.abort();
          } catch {
            // ignore
          }
          upstreamController = null;
        }
        if (upstreamNodeStream) {
          try {
            upstreamNodeStream.destroy();
          } catch {
            // ignore
          }
          upstreamNodeStream = null;
        }
        if (currentProc && !currentProc.killed) {
          try {
            currentProc.kill('SIGKILL');
          } catch {
            // ignore
          }
        }
        clearActiveSessionStream(sessionEntry, true);
        try {
          fs.rmSync(jobDir, { recursive: true, force: true });
        } catch {
          // ignore
        }
      },
      readyPromise: Promise.resolve(false),
    };

    const reg = registerActiveSessionStream(sid, job.stop, isExclusive, safeUrl, true);
    sessionEntry = reg.entry;
    activeHlsJobs.set(jobKey, job);
    hlsJobsById.set(jobId, job);

    job.readyPromise = (async () => {
      if (reg.waitMs > 0) {
        await new Promise((r) => setTimeout(r, reg.waitMs));
        if (stopped) return false;
      }

      const resolved = await resolveUpstreamForBridge(
        safeUrl,
        forceVideo,
        () => stopped,
        (c) => {
          upstreamController = c;
        },
        (s) => {
          upstreamNodeStream = s;
        },
        rawUrl
      );

      if (!resolved.ok || stopped) {
        job.errorMsg = resolved.ok ? 'Aborted' : resolved.message;
        return false;
      }

      let codecInfo: DetectedTsCodecs | null = resolved.kind === 'ts' ? resolved.codecInfo : null;
      let inputSource = 'pipe:0';
      let pipedUpstream: Readable | null = null;
      const inputArgs: string[] = [];

      if (resolved.kind === 'hls') {
        // Check #EXT-X-STREAM-INF CODECS hint cleanly without opening extra IPTV connections
        const codecsMatch = resolved.playlistText.match(/CODECS="([^"]+)"/i);
        if (codecsMatch && !forceVideo) {
          const cStr = codecsMatch[1].toLowerCase();
          const videoCodec: DetectedTsCodecs['videoCodec'] = cStr.includes('avc1')
            ? 'h264'
            : cStr.includes('hvc1') || cStr.includes('hev1')
            ? 'hevc'
            : null;
          const audioCodec: DetectedTsCodecs['audioCodec'] = cStr.includes('mp4a')
            ? 'aac'
            : cStr.includes('ec-3') || cStr.includes('ac-3')
            ? 'ac3'
            : null;
          if (videoCodec) codecInfo = { videoCodec, audioCodec };
        }
        // Route HLS input through local /api/stream proxy so TLS self-signed certs, UA, redirects & key URIs work automatically.
        // If Stalker didn't redirect to a separate persistent HLS CDN URL, pass raw stalker:// descriptor so /api/stream can mint a fresh play_token!
        const hlsProxyTarget =
          rawUrl.startsWith('stalker://play?') && resolved.inputUrl === safeUrl
            ? rawUrl
            : resolved.inputUrl;
        inputSource = `http://127.0.0.1:${PORT}/api/stream?url=${encodeURIComponent(
          hlsProxyTarget
        )}&exclusive=0`;
        inputArgs.push(
          '-allowed_extensions',
          'ALL',
          '-http_persistent',
          '0',
          '-seekable',
          '0',
          '-live_start_index',
          '-3',
          '-reconnect',
          '1',
          '-reconnect_delay_max',
          '2',
          '-rw_timeout',
          '18000000'
        );
      } else if (resolved.kind === 'vod') {
        inputSource = resolved.inputUrl;
        inputArgs.push(
          '-user_agent',
          resolved.ua,
          '-reconnect',
          '1',
          '-reconnect_delay_max',
          '2',
          '-rw_timeout',
          '15000000'
        );
      } else {
        pipedUpstream = resolved.stream;
      }

      const isSafe8BitPixFmt =
        !codecInfo?.pixFmt ||
        !/(10le|10be|12le|12be|p010|p012|yuv422|yuv444|gbrp)/i.test(codecInfo.pixFmt);
      const copyH264 = !forceVideo && codecInfo?.videoCodec === 'h264' && isSafe8BitPixFmt;
      const copyHevc =
        !forceVideo &&
        allowHevcCopy &&
        codecInfo?.videoCodec === 'hevc' &&
        Boolean(codecInfo?.pixFmt && /^yuv420p$/i.test(codecInfo.pixFmt));
      const copyVideo = copyH264 || copyHevc;
      const copyAudio =
        !forceAudio &&
        copyVideo &&
        (codecInfo?.audioCodec === 'aac' || ( !copyHevc && codecInfo?.audioCodec === 'mp3' ));

      const outM3u8 = path.join(jobDir, 'stream.m3u8');
      const hlsMuxArgs: string[] = copyHevc
        ? [
            '-tag:v',
            'hvc1',
            '-f',
            'hls',
            '-hls_time',
            '1',
            '-hls_list_size',
            '18',
            '-hls_segment_type',
            'fmp4',
            '-hls_fmp4_init_filename',
            'init.mp4',
            '-hls_flags',
            'delete_segments+independent_segments+temp_file',
            '-hls_segment_filename',
            path.join(jobDir, 'seg_%05d.m4s'),
            outM3u8,
          ]
        : [
            '-f',
            'hls',
            '-hls_time',
            '1',
            '-hls_list_size',
            '18',
            '-hls_flags',
            'delete_segments+independent_segments+temp_file',
            '-hls_segment_filename',
            path.join(jobDir, 'seg_%05d.ts'),
            outM3u8,
          ];

      const liveAudioFilter = forceAudio
        ? 'aresample=async=1:min_hard_comp=0.100000:first_pts=0,dynaudnorm=f=75:g=11:p=0.90:m=4.0'
        : 'aresample=async=1:first_pts=0';

      const hlsQualityProfile = buildQualityScaleEncodeProfile(maxHeight, false, is4kHint);
      const encodeArgs: string[] = copyVideo
        ? [
            '-c:v',
            'copy',
            ...(copyAudio
              ? ['-c:a', 'copy']
              : [
                  '-c:a',
                  'aac',
                  '-b:a',
                  '192k',
                  '-ac',
                  '2',
                  '-ar',
                  '48000',
                  '-af',
                  liveAudioFilter,
                ]),
          ]
        : [
            '-threads',
            '0',
            '-c:v',
            'libx264',
            '-preset',
            hlsQualityProfile.preset,
            '-tune',
            'zerolatency',
            '-profile:v',
            'high',
            '-level:v',
            maxHeight >= 2160 ? '5.1' : '4.2',
            '-pix_fmt',
            'yuv420p',
            '-bf',
            '0',
            '-flags',
            '+cgop',
            '-vf',
            hlsQualityProfile.vf,
            '-g',
            '48',
            '-keyint_min',
            '24',
            '-force_key_frames',
            'expr:gte(t,n_forced*1)',
            '-sc_threshold',
            '0',
            '-crf',
            hlsQualityProfile.crf,
            '-maxrate',
            hlsQualityProfile.maxrate,
            '-bufsize',
            hlsQualityProfile.bufsize,
            '-c:a',
            'aac',
            '-b:a',
            '192k',
            '-ac',
            '2',
            '-ar',
            '48000',
            '-af',
            liveAudioFilter,
          ];

      const ffmpegArgs = [
        '-hide_banner',
        '-loglevel',
        'error',
        ...inputArgs,
        '-analyzeduration',
        '1000000',
        '-probesize',
        '1500000',
        '-fflags',
        '+genpts+discardcorrupt',
        '-i',
        inputSource,
        '-map',
        '0:v:0',
        '-map',
        '0:a:0?',
        '-sn',
        '-dn',
        ...encodeArgs,
        '-flush_packets',
        '1',
        '-max_muxing_queue_size',
        '4096',
        ...hlsMuxArgs,
      ];

      const proc = spawn(resolveMediaBinary('ffmpeg'), ffmpegArgs, {
        stdio: [pipedUpstream ? 'pipe' : 'ignore', 'ignore', 'pipe'],
        env: buildProxyEnvForMediaTools(),
      });
      currentProc = proc;

      if (pipedUpstream && proc.stdin) {
        proc.stdin.on('error', () => {});
        pipedUpstream.on('error', () => {
          if (!proc.killed) {
            try {
              proc.stdin?.end();
            } catch {
              // ignore
            }
          }
        });
        pipedUpstream.pipe(proc.stdin);
      }

      let stderrTail = '';
      proc.stderr?.on('data', (d: Buffer) => {
        stderrTail = (stderrTail + d.toString()).slice(-600);
      });

      proc.on('close', (code) => {
        pipedUpstream?.destroy();
        if (currentProc === proc) currentProc = null;
        job.exited = true;
        if (!job.errorMsg) {
          job.errorMsg = stderrTail.trim() || `ffmpeg exited with code ${code}`;
        }
      });

      proc.on('error', (err) => {
        pipedUpstream?.destroy();
        if (currentProc === proc) currentProc = null;
        job.exited = true;
        job.errorMsg = err?.message || 'Failed to spawn ffmpeg';
      });

      const deadline = Date.now() + 34000;
      while (!stopped && Date.now() < deadline) {
        if (fs.existsSync(outM3u8)) {
          try {
            const text = fs.readFileSync(outM3u8, 'utf8');
            if (text.includes('#EXTINF')) {
              job.ready = true;
              return true;
            }
          } catch {
            // ignore transient read
          }
        }
        if (job.exited) {
          return false;
        }
        await new Promise((r) => setTimeout(r, 100));
      }

      job.errorMsg = job.errorMsg || 'Timed out preparing 4K/UHD HLS segments.';
      return false;
    })();

    let clientAborted = false;
    req.on('close', () => {
      job.pendingClients = Math.max(0, job.pendingClients - 1);
      if (!res.writableEnded) {
        clientAborted = true;
        if (!job.ready && job.pendingClients === 0) {
          job.stop();
        }
      }
    });

    const ready = await job.readyPromise;
    if (clientAborted || stopped) return;

    job.lastAccessAt = Date.now();
    if (ready && servePlaylistFromJob(job)) {
      return;
    }

    const errStatus = job.errorMsg.includes('509')
      ? 509
      : job.errorMsg.includes('458')
      ? 458
      : job.errorMsg.includes('456')
      ? 456
      : 502;
    const msg = job.errorMsg || 'Failed to start 4K/UHD HLS stream';
    const upstreamCodeMatch = msg.match(/\bHTTP\s+(\d{3})\b/i);
    job.stop();
    if (!res.headersSent) {
      res.setHeader('Access-Control-Allow-Origin', '*');
      res.setHeader('Access-Control-Expose-Headers', 'X-Upstream-Status');
      if (upstreamCodeMatch) {
        res.setHeader('X-Upstream-Status', upstreamCodeMatch[1]);
      }
      res.setHeader('Content-Type', 'text/plain; charset=utf-8');
      res.status(errStatus).send(msg);
    }
  });

  app.get('/api/stream/hls/:jobId/:filename', (req: Request, res: Response) => {
    const { jobId, filename } = req.params;
    if (!/^hls_[a-z0-9_]+$/i.test(jobId) || !/^[\w.-]+$/.test(filename)) {
      res.status(400).send('Invalid segment request');
      return;
    }
    const job = hlsJobsById.get(jobId);
    if (!job) {
      res.status(404).send('HLS session expired');
      return;
    }
    job.lastAccessAt = Date.now();
    const filePath = path.join(job.dir, filename);
    if (!fs.existsSync(filePath)) {
      res.status(404).send('Segment not found');
      return;
    }
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.setHeader('Cache-Control', 'no-cache');
    if (filename.endsWith('.ts')) {
      res.setHeader('Content-Type', 'video/mp2t');
    } else if (filename.endsWith('.mp4') || filename.endsWith('.m4s')) {
      res.setHeader('Content-Type', 'video/mp4');
    }
    res.sendFile(filePath);
  });

  // Smart Remux / Codec Bridge for VOD & Direct fMP4/MPEG-TS IPTV streams
  app.get('/api/stream/transcode', async (req: Request, res: Response) => {
    const rawUrl = String(req.query.url || '');
    const sid = String(req.query.sid || req.ip || 'default');
    const isExclusive = req.query.exclusive !== '0';
    const forceVideo = req.query.forceVideo === '1';
    const forceAudio = req.query.forceAudio === '1';
    const allowHevcCopy = req.query.allowHevcCopy === '1';
    const allowHevc10Copy = req.query.allowHevc10Copy === '1';
    const is4kLightHint = req.query.is4kLight === '1';
    const maxHeight = parseTargetQualityHeight(req.query.maxHeight);
    const outputFormat = String(req.query.format || 'mp4').toLowerCase() === 'mpegts' ? 'mpegts' : 'mp4';

    const startSeconds = Math.max(0, Math.floor(Number(req.query.ss) || 0));
    const audioTrackIdx = Math.max(0, Math.min(16, Math.floor(Number(req.query.audioTrack) || 0)));

    const safe = await resolvePlayableStreamUrl(rawUrl);
    if (!safe) {
      res.status(400).send('Invalid or restricted stream URL');
      return;
    }

    let closed = false;
    let currentProc: ChildProcess | null = null;
    let upstreamController: AbortController | null = null;
    let upstreamNodeStream: Readable | null = null;
    let sessionEntry: ActiveStreamEntry | null = null;

    const vodProbeCtrl = new AbortController();
    const cleanup = () => {
      closed = true;
      try {
        vodProbeCtrl.abort();
      } catch {
        // ignore
      }
      if (upstreamController) {
        try {
          upstreamController.abort();
        } catch {
          // ignore
        }
        upstreamController = null;
      }
      if (upstreamNodeStream) {
        try {
          upstreamNodeStream.destroy();
        } catch {
          // ignore
        }
        upstreamNodeStream = null;
      }
      if (currentProc && !currentProc.killed) {
        try {
          currentProc.kill('SIGKILL');
        } catch {
          // ignore
        }
      }
      clearActiveSessionStream(sessionEntry, true);
    };

    const reg = registerActiveSessionStream(sid, cleanup, isExclusive, safe.toString(), true);
    sessionEntry = reg.entry;

    res.on('close', () => {
      if (!res.writableEnded) {
        cleanup();
      } else {
        clearActiveSessionStream(sessionEntry, false);
      }
    });

    if (reg.waitMs > 0) {
      await new Promise((r) => setTimeout(r, reg.waitMs));
      if (closed) return;
    }

    const safeUrlStr = safe.toString();
    const safeLowerPath = safe.pathname.toLowerCase();
    const isStalkerVodOrSeries =
      rawUrl.startsWith('stalker://play?') &&
      (/[?&]type=(vod|series)\b/i.test(rawUrl));
    const isDirectVodUrl =
      isStalkerVodOrSeries ||
      /\.(mp4|mkv|avi|mov|wmv|flv|m4v|webm|divx)$/i.test(safeLowerPath) ||
      safeLowerPath.includes('/movie/') ||
      safeLowerPath.includes('/series/') ||
      safeLowerPath.includes('/vod/') ||
      safeLowerPath.includes('/play/movie') ||
      safeLowerPath.includes('/play/vod') ||
      safeLowerPath.includes('/media/file_') ||
      /[?&]extension=(mp4|mkv|avi|mov|wmv|flv|m4v|webm|divx)\b/i.test(safe.search);

    // For VOD (/movie/, /series/, Stalker VOD/Series, .mkv, .mp4, .avi), bypass resolveUpstreamForBridge so we NEVER
    // open-and-destroy a single-use CDN token connection before FFmpeg starts; instead route FFmpeg
    // through local /api/stream proxy (handles redirects, self-signed HTTPS, UA fallback & HTTP Range)
    // and automatically fall back from fast -c:v copy to libx264 in-process if copy fails!
    let resolvedKind: 'vod' | 'hls' | 'ts' = isDirectVodUrl ? 'vod' : 'ts';
    let codecInfo: DetectedTsCodecs | null = null;
    let inputSource = 'pipe:0';
    let pipedUpstream: Readable | null = null;
    const inputArgs: string[] = [];

    if (isDirectVodUrl) {
      inputSource = `http://127.0.0.1:${PORT}/api/stream?url=${encodeURIComponent(
        isStalkerVodOrSeries ? rawUrl : safeUrlStr
      )}&exclusive=0${isStalkerVodOrSeries ? '&fresh=1' : ''}`;
      const needsSeekableInput =
        startSeconds > 0 || /\.(mp4|m4v|mov)$/i.test(safeLowerPath);
      inputArgs.push(
        '-reconnect',
        '1',
        '-reconnect_streamed',
        '1',
        '-reconnect_delay_max',
        '2',
        '-seekable',
        needsSeekableInput ? '1' : '0',
        ...(startSeconds > 0 ? ['-ss', String(startSeconds)] : []),
        '-rw_timeout',
        '25000000',
        '-thread_queue_size',
        '2048'
      );
      if (!forceVideo) {
        // Skip copy attempt on legacy containers (AVI/WMV/FLV) or check cached probe first to avoid extra IPTV sockets.
        // For Stalker VOD/Series, never spawn a separate ffprobe connection that could burn a single-use play_token!
        const isLegacyContainer = /\.(avi|wmv|flv|divx)$/i.test(safeLowerPath);
        if (!isLegacyContainer) {
          const directCached = vodProbeCache.get(safeUrlStr)?.data;
          const proxyCached = vodProbeCache.get(inputSource)?.data;
          if (directCached || proxyCached) {
            codecInfo = directCached || proxyCached || null;
          } else if (!isStalkerVodOrSeries) {
            codecInfo = await probeMediaCodecsWithFfprobe(
              inputSource,
              DEFAULT_HEADERS['User-Agent'],
              2400,
              vodProbeCtrl.signal,
              safeUrlStr
            );
            if (closed) return;
          }
        }
      }
    } else {
      const resolved = await resolveUpstreamForBridge(
        safeUrlStr,
        forceVideo,
        () => closed,
        (c) => {
          upstreamController = c;
        },
        (s) => {
          upstreamNodeStream = s;
        },
        rawUrl
      );

      if (!resolved.ok) {
        if (!closed && !res.headersSent) {
          res.setHeader('Content-Type', 'text/plain; charset=utf-8');
          res.status(resolved.status === 499 ? 502 : resolved.status).send(resolved.message);
        }
        return;
      }

      resolvedKind = resolved.kind;
      codecInfo = resolved.kind === 'ts' ? resolved.codecInfo : null;

      if (resolved.kind === 'hls') {
        inputSource = `http://127.0.0.1:${PORT}/api/stream?url=${encodeURIComponent(
          resolved.inputUrl
        )}&exclusive=0`;
        inputArgs.push(
          '-allowed_extensions',
          'ALL',
          '-http_persistent',
          '0',
          '-seekable',
          '0',
          '-live_start_index',
          '-3',
          '-reconnect',
          '1',
          '-reconnect_delay_max',
          '2',
          '-rw_timeout',
          '18000000'
        );
      } else if (resolved.kind === 'vod') {
        const proxyUrlForProbe = `http://127.0.0.1:${PORT}/api/stream?url=${encodeURIComponent(safeUrlStr)}&exclusive=0`;
        codecInfo = !forceVideo
          ? await probeMediaCodecsWithFfprobe(
              proxyUrlForProbe,
              resolved.ua,
              5500,
              vodProbeCtrl.signal,
              safeUrlStr
            )
          : null;
        if (closed) return;
        inputSource = `http://127.0.0.1:${PORT}/api/stream?url=${encodeURIComponent(
          safeUrlStr
        )}&exclusive=0`;
        inputArgs.push(
          '-reconnect',
          '1',
          '-reconnect_streamed',
          '1',
          '-reconnect_delay_max',
          '3',
          '-seekable',
          '1',
          ...(startSeconds > 0 ? ['-ss', String(startSeconds)] : []),
          '-rw_timeout',
          '25000000',
          '-thread_queue_size',
          '1024'
        );
      } else {
        pipedUpstream = resolved.stream;
      }
    }

    const muxArgs: string[] =
      outputFormat === 'mpegts'
        ? ['-flush_packets', '1', '-f', 'mpegts', '-mpegts_flags', '+resend_headers', '-muxdelay', '0', 'pipe:1']
        : [
            '-avoid_negative_ts',
            'make_zero',
            '-flush_packets',
            '1',
            '-f',
            'mp4',
            '-movflags',
            'frag_keyframe+empty_moov+default_base_moof',
            '-frag_duration',
            resolvedKind === 'vod' ? '350000' : '500000',
            'pipe:1',
          ];

    const runTranscodeAttempt = (useVideoCopy: boolean) => {
      const pixFmt = String(codecInfo?.pixFmt || '').toLowerCase();
      const isSafe8BitPixFmt =
        !pixFmt ||
        !/(10le|10be|12le|12be|p010|p012|yuv422|yuv444|gbrp)/i.test(pixFmt);
      const isHevc8Bit = !pixFmt || /^yuv420p$/i.test(pixFmt);
      const isHevc10Bit = /^(yuv420p10le|yuv420p10be|p010le|p010be)$/i.test(pixFmt);
      const isOptimisticMp4Copy = !codecInfo && /\.(mp4|m4v|mov)$/i.test(safeLowerPath);
      const isOptimisticMkvHevcCopy =
        !codecInfo &&
        allowHevcCopy &&
        allowHevc10Copy &&
        outputFormat === 'mp4' &&
        /\.mkv$/i.test(safeLowerPath);
      const copyH264 =
        useVideoCopy &&
        !maxHeight &&
        (codecInfo?.videoCodec === 'h264' || isOptimisticMp4Copy) &&
        isSafe8BitPixFmt;
      const copyHevc =
        useVideoCopy &&
        !maxHeight &&
        allowHevcCopy &&
        outputFormat === 'mp4' &&
        ((codecInfo?.videoCodec === 'hevc' && (isHevc8Bit || (allowHevc10Copy && isHevc10Bit))) ||
          isOptimisticMkvHevcCopy);
      const copyVideo = copyH264 || copyHevc;
      const videoModeLabel = copyHevc
        ? 'copy-hevc'
        : copyH264
          ? 'copy-h264'
          : 'transcode-h264';
      const selectedAudioCodec =
        codecInfo?.audioTracks?.[audioTrackIdx]?.codec || codecInfo?.audioCodec || '';
      const copyAudio =
        !forceAudio &&
        copyVideo &&
        (selectedAudioCodec === 'aac' || (outputFormat === 'mpegts' && selectedAudioCodec === 'mp3'));

      const is4kTranscodeSource =
        is4kLightHint || maxHeight >= 2160 || codecInfo?.videoCodec === 'hevc';
      const vodQualityProfile = buildQualityScaleEncodeProfile(
        maxHeight,
        resolvedKind === 'vod',
        is4kTranscodeSource
      );
      const vodAudioFilter = forceAudio
        ? 'aresample=async=1:min_hard_comp=0.100000:first_pts=0,dynaudnorm=f=75:g=11:p=0.90:m=4.0'
        : 'aresample=async=1:first_pts=0';
      const vodAudioBitrate = resolvedKind === 'vod' ? '192k' : '192k';

      const encodeArgs: string[] = copyVideo
        ? [
            '-c:v',
            'copy',
            ...(copyHevc && outputFormat === 'mp4' ? ['-tag:v', 'hvc1'] : []),
            ...(copyAudio
              ? ['-c:a', 'copy']
              : [
                  '-c:a',
                  'aac',
                  '-b:a',
                  vodAudioBitrate,
                  '-ac',
                  '2',
                  '-ar',
                  '48000',
                  '-af',
                  vodAudioFilter,
                ]),
          ]
        : [
            '-threads',
            '0',
            '-c:v',
            'libx264',
            '-preset',
            vodQualityProfile.preset,
            ...(resolvedKind === 'vod'
              ? [
                  '-tune',
                  'fastdecode',
                  '-bf',
                  '0',
                  '-rc-lookahead',
                  '0',
                  '-x264-params',
                  'sliced-threads=1:sync-lookahead=0:bframes=0:ref=1',
                ]
              : ['-tune', 'zerolatency', '-bf', '0']),
            '-profile:v',
            'high',
            '-level:v',
            maxHeight >= 2160 ? '5.1' : '4.2',
            '-pix_fmt',
            'yuv420p',
            '-flags',
            '+cgop',
            '-vf',
            vodQualityProfile.vf,
            '-g',
            '48',
            '-keyint_min',
            '24',
            '-sc_threshold',
            '0',
            '-crf',
            vodQualityProfile.crf,
            '-maxrate',
            vodQualityProfile.maxrate,
            '-bufsize',
            vodQualityProfile.bufsize,
            '-c:a',
            'aac',
            '-b:a',
            vodAudioBitrate,
            '-ac',
            '2',
            '-ar',
            '48000',
            '-af',
            vodAudioFilter,
          ];

      const ffmpegArgs = [
        '-hide_banner',
        '-loglevel',
        'error',
        ...inputArgs,
        '-analyzeduration',
        startSeconds > 0 ? '600000' : resolvedKind === 'vod' ? '750000' : '1100000',
        '-probesize',
        startSeconds > 0 ? '900000' : resolvedKind === 'vod' ? '1100000' : '1800000',
        '-fflags',
        '+genpts+discardcorrupt',
        ...(resolvedKind === 'vod' ? ['-err_detect', 'ignore_err'] : []),
        '-i',
        inputSource,
        '-map',
        '0:V:0',
        '-map',
        `0:a:${audioTrackIdx}?`,
        '-sn',
        '-dn',
        ...encodeArgs,
        '-max_muxing_queue_size',
        '4096',
        ...muxArgs,
      ];

      const proc = spawn(resolveMediaBinary('ffmpeg'), ffmpegArgs, {
        stdio: [pipedUpstream ? 'pipe' : 'ignore', 'pipe', 'pipe'],
        env: buildProxyEnvForMediaTools(),
      });
      currentProc = proc;

      if (pipedUpstream && proc.stdin) {
        proc.stdin.on('error', () => {});
        pipedUpstream.on('error', () => {
          if (!proc.killed) {
            try {
              proc.stdin?.end();
            } catch {
              // ignore
            }
          }
        });
        pipedUpstream.pipe(proc.stdin);
      }

      let sentData = false;
      let stderrTail = '';
      let timedOut = false;

      const startupTimer = setTimeout(() => {
        if (!sentData && !closed) {
          timedOut = true;
          pipedUpstream?.destroy();
          if (!proc.killed) {
            try {
              proc.kill('SIGKILL');
            } catch {
              // ignore
            }
          }
        }
      }, 34000);

      proc.stdout?.on('data', (chunk: Buffer) => {
        if (closed) return;
        if (!sentData) {
          sentData = true;
          clearTimeout(startupTimer);
          if (!res.headersSent) {
            res.setHeader('Access-Control-Allow-Origin', '*');
            res.setHeader(
              'Content-Type',
              outputFormat === 'mpegts' ? 'video/mp2t' : 'video/mp4'
            );
            res.setHeader('X-Vortex-Video-Mode', videoModeLabel);
            res.setHeader('Cache-Control', 'no-cache, no-store');
            res.status(200);
          }
        }
        if (!res.write(chunk)) {
          proc.stdout?.pause();
          res.once('drain', () => {
            proc.stdout?.resume();
          });
        }
      });

      proc.stderr?.on('data', (d: Buffer) => {
        stderrTail = (stderrTail + d.toString()).slice(-600);
      });

      let retriedAfterTranscodeCooldown = false;
      proc.on('close', (code) => {
        clearTimeout(startupTimer);
        if (currentProc === proc) currentProc = null;

        // If fast -c:v copy failed on VOD before sending bytes, transparently retry with libx264 inside same response
        if (!sentData && !closed && !res.headersSent && copyVideo && resolvedKind === 'vod' && !timedOut) {
          runTranscodeAttempt(false);
          return;
        }

        // If VOD libx264 failed quickly before sending bytes (e.g. IPTV slot release or range-seek quirk), retry cleanly once
        if (
          !sentData &&
          !closed &&
          !res.headersSent &&
          !copyVideo &&
          resolvedKind === 'vod' &&
          !timedOut &&
          !retriedAfterTranscodeCooldown
        ) {
          retriedAfterTranscodeCooldown = true;
          const ssIdx = inputArgs.indexOf('-ss');
          if (ssIdx >= 0) {
            inputArgs.splice(ssIdx, 2);
          }
          setTimeout(() => {
            if (!closed && !res.headersSent) {
              runTranscodeAttempt(false);
            }
          }, 550);
          return;
        }

        pipedUpstream?.destroy();
        upstreamNodeStream = null;
        if (sentData && !closed) {
          res.end();
        } else if (!sentData && !closed && !res.headersSent) {
          const msg = timedOut
            ? 'Timed out waiting for video frames from upstream.'
            : stderrTail.trim() || `ffmpeg exited with code ${code}`;
          const errStatus = /\b509\b/.test(msg)
            ? 509
            : /\b458\b/.test(msg)
            ? 458
            : /\b456\b/.test(msg)
            ? 456
            : 502;
          res.setHeader('Content-Type', 'text/plain; charset=utf-8');
          res.status(errStatus).send(msg);
        }
      });

      proc.on('error', (err) => {
        clearTimeout(startupTimer);
        pipedUpstream?.destroy();
        upstreamNodeStream = null;
        if (currentProc === proc) currentProc = null;
        if (!sentData && !closed && !res.headersSent) {
          res.setHeader('Content-Type', 'text/plain; charset=utf-8');
          res.status(502).send(err?.message || 'Failed to spawn ffmpeg');
        }
      });
    };

    const initialTryVideoCopy =
      !forceVideo &&
      Boolean(
        codecInfo?.videoCodec === 'h264' ||
          (allowHevcCopy && outputFormat === 'mp4' && codecInfo?.videoCodec === 'hevc') ||
          (!codecInfo && /\.(mp4|m4v|mov)$/i.test(safeLowerPath))
      );
    runTranscodeAttempt(initialTryVideoCopy);
  });

  // Image Proxy for HTTP channel logos / posters / downloadable media images
  app.get('/api/image-proxy', async (req: Request, res: Response) => {
    const rawUrl = String(req.query.url || '');
    const isDownload = req.query.download === '1';
    const rawFilename = String(req.query.filename || 'media-image').replace(/[^\w.-]+/g, '_');
    const safe = isSafePublicUrl(rawUrl);
    if (!safe) {
      res.status(400).send('Invalid image URL');
      return;
    }

    try {
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), 7000);
      const upstream = await fetch(safe.toString(), {
        headers: {
          'User-Agent':
            'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36',
          Accept: 'image/avif,image/webp,image/png,image/jpeg,image/*,*/*;q=0.8',
        },
        signal: controller.signal,
      });
      clearTimeout(timer);

      const contentType = (upstream.headers.get('content-type') || '').toLowerCase();
      if (!upstream.ok || !contentType.startsWith('image/')) {
        await upstream.body?.cancel().catch(() => {});
        res.status(404).end();
        return;
      }

      const buffer = Buffer.from(await upstream.arrayBuffer());
      if (buffer.length === 0) {
        res.status(404).end();
        return;
      }
      res.setHeader('Content-Type', contentType);
      res.setHeader('Cache-Control', 'public, max-age=86400');
      if (isDownload) {
        const ext = contentType.includes('png')
          ? '.png'
          : contentType.includes('webp')
          ? '.webp'
          : '.jpg';
        const finalName = rawFilename.endsWith(ext) ? rawFilename : `${rawFilename}${ext}`;
        res.setHeader('Content-Disposition', `attachment; filename="${finalName}"`);
      }
      res.send(buffer);
    } catch {
      res.status(502).end();
    }
  });

  // YouTube Trailer Search Endpoint (Zero API Key, cached)
  const trailerCache = new Map<string, { youtubeId: string | null; expiresAt: number }>();

  const sanitizeTrailerQuery = (rawTitle: string, year?: string, type?: string): string => {
    let cleaned = rawTitle
      .replace(/\|[^|]{1,16}\|/g, ' ')
      .replace(/\[[^\]]{1,24}\]/g, ' ')
      .replace(/\b(4K|UHD|FHD|HD|SD|HEVC|H\.?265|H\.?264|2160P|1080P|720P|480P|WEB-?DL|WEBRIP|BLURAY|BRRIP|HDR|DV|DOLBY|MULTI|SUB|DUB|AR|EN|FR|TR)\b/gi, ' ')
      .replace(/\b(S\d{1,2}E\d{1,2}|S\d{1,2}|SEASON\s*\d+)\b/gi, ' ')
      .replace(/[|_•]+/g, ' ')
      .replace(/\s+/g, ' ')
      .trim();

    if (!cleaned) cleaned = rawTitle.trim();
    const cleanYear = year && /^\d{4}$/.test(year.trim()) ? year.trim() : '';
    const suffix = type === 'series' ? 'series official trailer' : 'official trailer';
    return [cleaned, cleanYear, suffix].filter(Boolean).join(' ');
  };

  app.get('/api/trailer/search', async (req: Request, res: Response) => {
    const rawTitle = String(req.query.title || '').trim();
    const year = String(req.query.year || '').trim();
    const type = String(req.query.type || 'movie').trim();

    if (!rawTitle) {
      res.status(400).json({ error: 'Missing title parameter', youtubeId: null });
      return;
    }

    const query = sanitizeTrailerQuery(rawTitle, year, type);
    const cacheKey = query.toLowerCase();
    const cached = trailerCache.get(cacheKey);
    if (cached && cached.expiresAt > Date.now()) {
      res.json({ youtubeId: cached.youtubeId, query, cached: true });
      return;
    }

    try {
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), 5000);
      const searchUrl = `https://www.youtube.com/results?search_query=${encodeURIComponent(query)}`;
      const ytRes = await fetch(searchUrl, {
        headers: {
          'User-Agent':
            'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36',
          'Accept-Language': 'en-US,en;q=0.9,ar;q=0.8',
        },
        signal: controller.signal,
      });
      clearTimeout(timer);

      if (!ytRes.ok) {
        res.json({ youtubeId: null, query });
        return;
      }

      const html = await ytRes.text();
      const matches = [...html.matchAll(/"videoId":"([A-Za-z0-9_-]{11})"/g)];
      const youtubeId = matches.length > 0 ? matches[0][1] : null;

      if (trailerCache.size > 500) {
        const firstKey = trailerCache.keys().next().value;
        if (firstKey) trailerCache.delete(firstKey);
      }
      trailerCache.set(cacheKey, {
        youtubeId,
        expiresAt: Date.now() + 60 * 60 * 1000,
      });

      res.json({ youtubeId, query });
    } catch {
      res.json({ youtubeId: null, query });
    }
  });

  // Movie & Series Subtitle Search (Multi-provider IMDb + Cinemeta + OpenSubtitles V3 & REST fallback + Cache)
  const SUB_LANG_LABELS: Record<string, string> = {
    ara: 'Arabic (العربية)',
    arb: 'Arabic (العربية)',
    ar: 'Arabic (العربية)',
    eng: 'English',
    en: 'English',
    fre: 'French (Français)',
    fra: 'French (Français)',
    fr: 'French (Français)',
    spa: 'Spanish (Español)',
    es: 'Spanish (Español)',
    tur: 'Turkish (Türkçe)',
    tr: 'Turkish (Türkçe)',
    ger: 'German (Deutsch)',
    deu: 'German (Deutsch)',
    de: 'German (Deutsch)',
    ita: 'Italian (Italiano)',
    it: 'Italian (Italiano)',
    por: 'Portuguese',
    pob: 'Portuguese (BR)',
    rus: 'Russian',
    per: 'Persian (فارسی)',
    fas: 'Persian (فارسی)',
    hin: 'Hindi',
    ben: 'Bengali',
    dut: 'Dutch',
    nld: 'Dutch',
    pol: 'Polish',
    swe: 'Swedish',
    kor: 'Korean',
    jpn: 'Japanese',
    chi: 'Chinese',
    zho: 'Chinese',
  };

  interface ServerSubtitleItem {
    id: string;
    language: string;
    languageLabel: string;
    fileName: string;
    releaseName: string;
    url: string;
    provider?: string;
    downloads?: number;
  }

  const subtitleSearchCache = new Map<
    string,
    {
      matchedTitle: string;
      matchedYear: string | null;
      imdbId: string | null;
      allResults: ServerSubtitleItem[];
      rateLimited?: boolean;
      expiresAt: number;
    }
  >();
  const subtitleContentCache = new Map<string, { content: string; expiresAt: number }>();

  function normalizeSubLangCode(rawCode: string): string {
    const c = String(rawCode || 'und').trim().toLowerCase();
    if (c === 'ar' || c === 'arb') return 'ara';
    if (c === 'en') return 'eng';
    if (c === 'fr' || c === 'fra') return 'fre';
    if (c === 'es') return 'spa';
    if (c === 'tr') return 'tur';
    if (c === 'de' || c === 'deu') return 'ger';
    if (c === 'it') return 'ita';
    if (c === 'fa' || c === 'fas') return 'per';
    if (c === 'nl' || c === 'nld') return 'dut';
    return c;
  }

  function cleanTitleForSubtitleLookup(raw: string): { title: string; year?: string } {
    let cleaned = raw
      .replace(/^\s*\|[^|]+\|\s*/g, '')
      .replace(/^\s*\[[^\]]+\]\s*/g, '')
      // Strip IPTV country / bouquet prefixes including en-dash / em-dash (e.g. "FR – Boudica", "AZ - Stree 2")
      .replace(
        /^\s*(?:(?:[A-Za-z]{2,4}|4K|UHD|FHD|HD|SD|VIP|TOP|NEW)\s*[-–—:|•]+\s+|(?:[A-Za-z]{2,4}|4K|UHD|FHD|HD|SD|VIP)\s*[|•]\s*)+/i,
        ''
      )
      .replace(
        /\b(4k|uhd|fhd|hd|sd|hevc|h\.?265|h\.?264|x264|x265|1080p|720p|2160p|web-?dl|webrip|bluray|brrip|hdrip|multi-?sub|multi|vostfr|truefrench|french|vf|dubbed|subbed)\b/gi,
        ' '
      )
      .replace(/S\d{1,2}\s*E\d{1,2}/gi, ' ')
      .replace(/[._|[\]]+/g, ' ');
    const yearMatch = cleaned.match(/\b(19\d{2}|20\d{2})\b/);
    const year = yearMatch ? yearMatch[1] : undefined;
    cleaned = cleaned
      .replace(/\(\s*(19\d{2}|20\d{2})?\s*\)/g, ' ')
      .replace(/\b(19\d{2}|20\d{2})\b/g, ' ')
      .replace(/\s*[-–—:]+\s*$/g, ' ')
      .replace(/^\s*[-–—:]+\s*/g, ' ')
      .replace(/\s+/g, ' ')
      .trim();
    return { title: cleaned || raw.trim(), year };
  }

  function matchesSubLangFilter(itemLang: string, langFilter: string): boolean {
    if (!langFilter || langFilter === 'all') return true;
    const normItem = normalizeSubLangCode(itemLang);
    const normFilter = normalizeSubLangCode(langFilter);
    return normItem === normFilter;
  }

  function filterAndBuildSubtitlePayload(
    cached: {
      matchedTitle: string;
      matchedYear: string | null;
      imdbId: string | null;
      allResults: ServerSubtitleItem[];
      rateLimited?: boolean;
    },
    langFilter: string
  ) {
    const langCounts = new Map<string, { code: string; label: string; count: number }>();
    for (const item of cached.allResults) {
      const code = normalizeSubLangCode(item.language);
      const existing = langCounts.get(code);
      if (existing) {
        existing.count += 1;
      } else {
        langCounts.set(code, {
          code,
          label: SUB_LANG_LABELS[code] || code.toUpperCase(),
          count: 1,
        });
      }
    }

    const availableLanguages = Array.from(langCounts.values()).sort((a, b) => {
      const priority = (c: string) => (c === 'ara' ? 4 : c === 'eng' ? 3 : c === 'fre' ? 2 : 0);
      const diff = priority(b.code) - priority(a.code);
      return diff !== 0 ? diff : b.count - a.count;
    });

    const filtered = cached.allResults.filter((item) => matchesSubLangFilter(item.language, langFilter));

    return {
      matchedTitle: cached.matchedTitle,
      matchedYear: cached.matchedYear,
      imdbId: cached.imdbId,
      results: filtered.slice(0, 80),
      allResults: cached.allResults.slice(0, 80),
      availableLanguages,
      rateLimited: Boolean(cached.rateLimited && cached.allResults.length === 0),
    };
  }

  function extractTextFromZipBuffer(buf: Buffer): string | null {
    let offset = 0;
    while (offset + 30 <= buf.length) {
      if (buf.readUInt32LE(offset) !== 0x04034b50) break;
      const compressionMethod = buf.readUInt16LE(offset + 8);
      const compressedSize = buf.readUInt32LE(offset + 18);
      const fileNameLen = buf.readUInt16LE(offset + 26);
      const extraLen = buf.readUInt16LE(offset + 28);
      const nameStart = offset + 30;
      const nameEnd = nameStart + fileNameLen;
      const dataStart = nameEnd + extraLen;
      const dataEnd = compressedSize > 0 ? dataStart + compressedSize : buf.length;
      const entryName = buf.subarray(nameStart, nameEnd).toString('utf8').toLowerCase();

      if (/\.(srt|vtt|ass|ssa|sub|txt)$/i.test(entryName) && dataStart < buf.length) {
        const payload = buf.subarray(dataStart, Math.min(dataEnd, buf.length));
        try {
          const rawBuf =
            compressionMethod === 8 ? zlib.inflateRawSync(payload) : payload;
          return decodeSubtitleBuffer(rawBuf);
        } catch {
          // try next entry
        }
      }
      if (compressedSize === 0) break;
      offset = dataEnd;
    }
    return null;
  }

  function decodeSubtitleBuffer(rawBuf: Buffer): string {
    if (rawBuf.length >= 2 && rawBuf[0] === 0xff && rawBuf[1] === 0xfe) {
      return new TextDecoder('utf-16le').decode(rawBuf.subarray(2)).replace(/^\uFEFF/, '');
    }
    if (rawBuf.length >= 2 && rawBuf[0] === 0xfe && rawBuf[1] === 0xff) {
      return new TextDecoder('utf-16be').decode(rawBuf.subarray(2)).replace(/^\uFEFF/, '');
    }
    const utf8 = rawBuf.toString('utf8').replace(/^\uFEFF/, '');
    // Detect invalid UTF-8 sequences common in Arabic Windows-1256 SRT files
    if (utf8.includes('\uFFFD')) {
      try {
        return new TextDecoder('windows-1256').decode(rawBuf).replace(/^\uFEFF/, '');
      } catch {
        return utf8;
      }
    }
    return utf8;
  }

  app.get('/api/subtitles/search', async (req: Request, res: Response) => {
    const rawQuery = String(req.query.query || '').trim();
    const type = String(req.query.type || 'movie') === 'series' ? 'series' : 'movie';
    const season = Math.max(1, Math.floor(Number(req.query.season) || 1));
    const episode = Math.max(1, Math.floor(Number(req.query.episode) || 1));
    const langFilter = String(req.query.lang || 'all').trim().toLowerCase();

    if (!rawQuery) {
      res.status(400).json({ error: 'Missing query parameter', results: [] });
      return;
    }

    const { title: searchQuery, year } = cleanTitleForSubtitleLookup(rawQuery);
    const cacheKey = `${type}:${searchQuery.toLowerCase()}:${year || ''}:${type === 'series' ? `${season}x${episode}` : ''}`;

    const cached = subtitleSearchCache.get(cacheKey);
    if (cached && cached.expiresAt > Date.now()) {
      res.json({
        ...filterAndBuildSubtitlePayload(cached, langFilter),
        cached: true,
      });
      return;
    }

    let matchedTitle = searchQuery;
    let matchedYear: string | null = year || null;
    let imdbId: string | null = null;
    let sawRateLimit = false;

    const commonHeaders = {
      'User-Agent':
        'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36',
      Accept: 'application/json, text/plain, */*',
    };

    try {
      const collected: ServerSubtitleItem[] = [];
      const seenKeys = new Set<string>();
      const pushSubtitle = (item: ServerSubtitleItem) => {
        if (!item.url) return;
        const normLang = normalizeSubLangCode(item.language);
        const dedupKey = `${normLang}|${item.fileName.toLowerCase().trim()}`;
        if (seenKeys.has(dedupKey)) return;
        seenKeys.add(dedupKey);
        collected.push({
          ...item,
          language: normLang,
          languageLabel: SUB_LANG_LABELS[normLang] || normLang.toUpperCase(),
        });
      };

      const osHeaders = {
        'User-Agent': 'TemporaryUserAgent',
        'X-User-Agent': 'TemporaryUserAgent',
        Accept: 'application/json',
      };

      const fetchOsRestList = async (url: string, providerName: string) => {
        try {
          const r = await fetch(url, {
            headers: osHeaders,
            signal: AbortSignal.timeout(5500),
          });
          if (r.status === 429) {
            sawRateLimit = true;
            return;
          }
          if (!r.ok) return;
          const ct = (r.headers.get('content-type') || '').toLowerCase();
          if (!ct.includes('json')) return;
          const rows = (await r.json()) as any[];
          if (!Array.isArray(rows)) return;
          for (let idx = 0; idx < rows.length; idx++) {
            const row = rows[idx];
            const dlUrl = String(row?.SubDownloadLink || '').trim();
            if (!dlUrl) continue;
            const movieName = String(row?.MovieName || row?.SubFileName || '').trim();
            if (providerName.includes('Search') && movieName && !isTitleRelevant(movieName, searchQuery)) {
              continue;
            }
            const langCode = normalizeSubLangCode(String(row?.SubLanguageID || row?.ISO639 || 'und'));
            if (!imdbId && row?.IDMovieImdb && (!movieName || isTitleRelevant(movieName, searchQuery))) {
              imdbId = `tt${String(row.IDMovieImdb).padStart(7, '0')}`;
            }
            if (row?.MovieName && matchedTitle === searchQuery && isTitleRelevant(String(row.MovieName), searchQuery)) {
              matchedTitle = String(row.MovieName);
            }
            if (row?.MovieYear && !matchedYear) {
              matchedYear = String(row.MovieYear);
            }
            pushSubtitle({
              id: String(row?.IDSubtitleFile || row?.IDSubtitle || `os_${langCode}_${idx}_${providerName.length}`),
              language: langCode,
              languageLabel: SUB_LANG_LABELS[langCode] || String(row?.LanguageName || langCode.toUpperCase()),
              fileName: String(row?.SubFileName || row?.MovieReleaseName || `${matchedTitle}.${langCode}.srt`),
              releaseName: String(row?.MovieReleaseName || row?.SubAuthorComment || '').trim(),
              url: dlUrl,
              provider: providerName,
              downloads: Number(row?.SubDownloadsCnt) || 0,
            });
          }
        } catch {
          // ignore mirror errors
        }
      };

      // 1. Resolve IMDb ID + Kick off Dedicated Arabic Fulltext search in PARALLEL immediately!
      const firstChar = searchQuery.toLowerCase().replace(/[^a-z0-9]/g, '')[0] || 'a';
      const imdbSuggestUrl = `https://v3.sg.media-imdb.com/suggestion/${firstChar}/${encodeURIComponent(searchQuery)}.json`;
      const cinemetaUrl = `https://v3-cinemeta.strem.io/catalog/${type}/top/search=${encodeURIComponent(searchQuery)}.json`;
      const araQueryUrl =
        type === 'series'
          ? `https://rest.opensubtitles.org/search/episode-${episode}/query-${encodeURIComponent(searchQuery)}/season-${season}/sublanguageid-ara`
          : `https://rest.opensubtitles.org/search/query-${encodeURIComponent(searchQuery)}/sublanguageid-ara`;

      const [cineRes, imdbRes] = await Promise.allSettled([
        fetch(cinemetaUrl, { headers: commonHeaders, signal: AbortSignal.timeout(4800) }).then(
          async (r) => {
            if (r.status === 429) sawRateLimit = true;
            return r.ok ? ((await r.json()) as any) : null;
          }
        ),
        fetch(imdbSuggestUrl, { headers: commonHeaders, signal: AbortSignal.timeout(4500) }).then(
          async (r) => (r.ok ? ((await r.json()) as any) : null)
        ),
        // Dedicated Arabic search starts right away so Arabic subs return ultra fast even before IMDb lookup
        fetchOsRestList(araQueryUrl, 'OpenSubtitles AR Search'),
      ]);

      const cineMetas: any[] =
        cineRes.status === 'fulfilled' && Array.isArray(cineRes.value?.metas)
          ? cineRes.value.metas.filter((m: any) => isTitleRelevant(String(m?.name || ''), searchQuery))
          : [];
      const imdbItems: any[] =
        imdbRes.status === 'fulfilled' && Array.isArray(imdbRes.value?.d)
          ? imdbRes.value.d.filter(
              (d: any) => String(d?.id || '').startsWith('tt') && isTitleRelevant(String(d?.l || ''), searchQuery)
            )
          : [];

      if (cineMetas.length > 0) {
        const bestCine =
          (year && cineMetas.find((m) => String(m.releaseInfo || m.year || '').includes(year))) ||
          cineMetas[0];
        const cid = String(bestCine?.imdb_id || bestCine?.id || '').trim();
        if (cid.startsWith('tt')) {
          imdbId = cid;
          matchedTitle = String(bestCine.name || searchQuery);
          matchedYear = bestCine.releaseInfo ? String(bestCine.releaseInfo) : matchedYear;
        }
      }

      if (!imdbId && imdbItems.length > 0) {
        const typeFiltered = imdbItems.filter((d) =>
          type === 'series' ? /series|tv/i.test(String(d.qid || d.q || '')) : !/series/i.test(String(d.qid || d.q || ''))
        );
        const pool = typeFiltered.length > 0 ? typeFiltered : imdbItems;
        const bestImdb = (year && pool.find((d) => String(d.y || '') === year)) || pool[0];
        if (bestImdb?.id) {
          imdbId = String(bestImdb.id);
          matchedTitle = String(bestImdb.l || searchQuery);
          matchedYear = bestImdb.y ? String(bestImdb.y) : matchedYear;
        }
      }

      // 2. Fetch from OpenSubtitles V3 + IMDb-targeted Arabic Mirror + IMDb Multi-lang in parallel
      const providerTasks: Promise<void>[] = [];

      if (imdbId) {
        const v3Endpoint =
          type === 'series'
            ? `https://opensubtitles-v3.strem.io/subtitles/series/${encodeURIComponent(imdbId)}:${season}:${episode}.json`
            : `https://opensubtitles-v3.strem.io/subtitles/movie/${encodeURIComponent(imdbId)}.json`;

        providerTasks.push(
          fetch(v3Endpoint, { headers: commonHeaders, signal: AbortSignal.timeout(5500) })
            .then(async (r) => {
              if (r.status === 429) {
                sawRateLimit = true;
                return;
              }
              if (!r.ok) return;
              const ct = (r.headers.get('content-type') || '').toLowerCase();
              if (!ct.includes('json')) return;
              const json = (await r.json()) as any;
              const list: any[] = Array.isArray(json?.subtitles) ? json.subtitles : [];
              for (let idx = 0; idx < list.length; idx++) {
                const sub = list[idx];
                if (!sub?.url) continue;
                const langCode = normalizeSubLangCode(String(sub.lang || 'und'));
                pushSubtitle({
                  id: String(sub.id || `v3_${langCode}_${idx}`),
                  language: langCode,
                  languageLabel: SUB_LANG_LABELS[langCode] || langCode.toUpperCase(),
                  fileName: String(
                    sub.subtitleFileName || sub.movieReleaseName || `${matchedTitle}.${langCode}.srt`
                  ),
                  releaseName: String(sub.movieReleaseName || sub.subtitleFileName || ''),
                  url: String(sub.url),
                  provider: 'OpenSubtitles V3',
                });
              }
            })
            .catch(() => {})
        );

        const numericImdb = imdbId.replace(/^tt0*/i, '') || imdbId.replace(/\D/g, '');
        if (numericImdb) {
          const restAraImdbUrl =
            type === 'series'
              ? `https://rest.opensubtitles.org/search/episode-${episode}/imdbid-${numericImdb}/season-${season}/sublanguageid-ara`
              : `https://rest.opensubtitles.org/search/imdbid-${numericImdb}/sublanguageid-ara`;
          const restImdbUrl =
            type === 'series'
              ? `https://rest.opensubtitles.org/search/episode-${episode}/imdbid-${numericImdb}/season-${season}`
              : `https://rest.opensubtitles.org/search/imdbid-${numericImdb}`;
          providerTasks.push(fetchOsRestList(restAraImdbUrl, 'OpenSubtitles AR'));
          if (langFilter !== 'ara') {
            providerTasks.push(fetchOsRestList(restImdbUrl, 'OpenSubtitles Mirror'));
          }
        }
      }

      if (langFilter !== 'ara') {
        const generalQueryUrl =
          type === 'series'
            ? `https://rest.opensubtitles.org/search/episode-${episode}/query-${encodeURIComponent(searchQuery)}/season-${season}`
            : `https://rest.opensubtitles.org/search/query-${encodeURIComponent(searchQuery)}`;
        providerTasks.push(fetchOsRestList(generalQueryUrl, 'OpenSubtitles Search'));
      }

      await Promise.allSettled(providerTasks);

      // 3. Fallback fulltext without episode/season if a series episode query came back empty
      if (collected.length === 0 && type === 'series') {
        await Promise.allSettled([
          fetchOsRestList(
            `https://rest.opensubtitles.org/search/query-${encodeURIComponent(searchQuery)}/sublanguageid-ara`,
            'OpenSubtitles AR Search'
          ),
          fetchOsRestList(
            `https://rest.opensubtitles.org/search/query-${encodeURIComponent(searchQuery)}`,
            'OpenSubtitles Search'
          ),
        ]);
      }

      // Sort by Arabic -> English -> French -> Download count
      collected.sort((a, b) => {
        const langScore = (c: string) =>
          c === 'ara' ? 300 : c === 'eng' ? 200 : c === 'fre' ? 100 : 0;
        const diff = langScore(b.language) - langScore(a.language);
        if (diff !== 0) return diff;
        return (b.downloads || 0) - (a.downloads || 0);
      });

      const entry = {
        matchedTitle,
        matchedYear,
        imdbId,
        allResults: collected,
        rateLimited: sawRateLimit,
        expiresAt: Date.now() + (collected.length > 0 ? 30 * 60 * 1000 : 45 * 1000),
      };

      if (subtitleSearchCache.size > 300) {
        const oldest = subtitleSearchCache.keys().next().value;
        if (oldest) subtitleSearchCache.delete(oldest);
      }
      subtitleSearchCache.set(cacheKey, entry);

      res.json(filterAndBuildSubtitlePayload(entry, langFilter));
    } catch {
      res.json({
        matchedTitle,
        matchedYear,
        imdbId,
        results: [],
        allResults: [],
        availableLanguages: [],
        rateLimited: sawRateLimit,
      });
    }
  });

  app.get('/api/subtitles/fetch', async (req: Request, res: Response) => {
    const rawUrl = String(req.query.url || '').trim();
    const safe = isSafePublicUrl(rawUrl);
    if (!safe) {
      res.status(400).json({ error: 'Invalid subtitle URL' });
      return;
    }

    const cached = subtitleContentCache.get(safe.toString());
    if (cached && cached.expiresAt > Date.now()) {
      res.json({ content: cached.content, cached: true });
      return;
    }

    try {
      const subRes = await fetch(safe.toString(), {
        headers: {
          'User-Agent': 'TemporaryUserAgent',
          'X-User-Agent': 'TemporaryUserAgent',
          Accept: 'text/plain, text/vtt, application/x-subrip, application/x-gzip, */*',
        },
        signal: AbortSignal.timeout(12000),
      });
      if (!subRes.ok) {
        res.status(502).json({ error: `Subtitle server returned HTTP ${subRes.status}. Try another release.` });
        return;
      }

      const rawBuf = Buffer.from(await subRes.arrayBuffer());
      let content = '';

      if (rawBuf.length >= 2 && rawBuf[0] === 0x1f && rawBuf[1] === 0x8b) {
        // Gzipped SRT from OpenSubtitles mirror
        const unzipped = zlib.gunzipSync(rawBuf);
        content = decodeSubtitleBuffer(unzipped);
      } else if (rawBuf.length >= 4 && rawBuf[0] === 0x50 && rawBuf[1] === 0x4b && rawBuf[2] === 0x03 && rawBuf[3] === 0x04) {
        // ZIP archive
        content = extractTextFromZipBuffer(rawBuf) || decodeSubtitleBuffer(rawBuf);
      } else {
        content = decodeSubtitleBuffer(rawBuf);
      }

      if (/^\s*<!doctype\s+html|<html[\s>]/i.test(content)) {
        res.status(502).json({ error: 'Subtitle mirror temporarily busy. Please pick another release.' });
        return;
      }

      if (subtitleContentCache.size > 200) {
        const oldest = subtitleContentCache.keys().next().value;
        if (oldest) subtitleContentCache.delete(oldest);
      }
      subtitleContentCache.set(safe.toString(), {
        content,
        expiresAt: Date.now() + 60 * 60 * 1000,
      });

      res.json({ content });
    } catch (err: any) {
      res.status(502).json({ error: err?.message || 'Failed to download subtitle file.' });
    }
  });

  // Media Images Fetcher (Posters, Backdrops, Logos & Watching Scene Stills for Movies & Series)
  interface ServerMediaImage {
    id: string;
    url: string;
    kind: 'poster' | 'backdrop' | 'logo' | 'still';
    source: string;
    label: string;
  }

  const mediaImagesCache = new Map<
    string,
    { matchedTitle: string; matchedYear: string | null; imdbId: string | null; images: ServerMediaImage[]; expiresAt: number }
  >();
  const videoFrameCache = new Map<string, { frames: ServerMediaImage[]; expiresAt: number }>();

  function cleanTitleForMediaLookup(raw: string): { title: string; year?: string } {
    let cleaned = raw
      .replace(/^\s*\|[^|]+\|\s*/g, '')
      .replace(/^\s*\[[^\]]+\]\s*/g, '')
      .replace(/^\s*(?:FR|EN|AR|TR|ES|DE|IT|PT|NL|MULTI|VOSTFR|VF|SUB|DUB|4K|UHD|FHD|HD)\s*[-:|•]+\s*/gi, '')
      .replace(/\b(4k|uhd|fhd|hd|sd|hevc|h\.?265|h\.?264|x264|x265|1080p|720p|2160p|web-?dl|webrip|bluray|brrip|hdrip|multi-?sub|vostfr|dubbed|subbed)\b/gi, ' ')
      .replace(/S\d{1,2}\s*E\d{1,2}/gi, ' ')
      .replace(/[._|[\]]+/g, ' ');
    const yearMatch = cleaned.match(/\b(19\d{2}|20\d{2})\b/);
    const year = yearMatch ? yearMatch[1] : undefined;
    cleaned = cleaned
      .replace(/\(\s*(19\d{2}|20\d{2})?\s*\)/g, ' ')
      .replace(/\b(19\d{2}|20\d{2})\b/g, ' ')
      .replace(/\s+/g, ' ')
      .trim();
    return { title: cleaned || raw.trim(), year };
  }

  function isTitleRelevant(candidateTitle: string, searchQuery: string): boolean {
    const norm = (s: string) =>
      s
        .toLowerCase()
        .replace(/['’]/g, '')
        .replace(/[^a-z0-9\u0600-\u06ff]+/gi, ' ')
        .trim();
    const a = norm(candidateTitle);
    const b = norm(searchQuery);
    if (!a || !b) return false;
    if (a.includes(b) || b.includes(a)) return true;
    const stopWords = new Set(['the', 'a', 'an', 'of', 'and', 'in', 'on', 'to', 'for', 'le', 'la', 'les', 'de', 'du', 'des']);
    const tokensB = b.split(/\s+/).filter((w) => w.length > 1 && !stopWords.has(w));
    const tokensA = new Set(a.split(/\s+/).filter((w) => w.length > 1 && !stopWords.has(w)));
    if (tokensB.length === 0) return true;
    let matches = 0;
    for (const tok of tokensB) {
      if (tokensA.has(tok)) matches += 1;
    }
    return matches / tokensB.length >= 0.55;
  }

  async function verifyImageReachable(url: string, timeoutMs = 2600): Promise<boolean> {
    try {
      const res = await fetch(url, {
        method: 'HEAD',
        headers: { 'User-Agent': 'Mozilla/5.0 (compatible; VORTEX8KPlayer/1.0)' },
        signal: AbortSignal.timeout(timeoutMs),
      });
      const ct = (res.headers.get('content-type') || '').toLowerCase();
      return res.ok && (ct.startsWith('image/') || ct === '');
    } catch {
      return false;
    }
  }

  app.get('/api/media/images', async (req: Request, res: Response) => {
    const rawTitle = String(req.query.title || '').trim();
    const explicitYear = String(req.query.year || '').trim();
    const type = String(req.query.type || 'movie') === 'series' ? 'series' : 'movie';

    if (!rawTitle) {
      res.status(400).json({ error: 'Missing title parameter', images: [] });
      return;
    }

    const parsed = cleanTitleForMediaLookup(rawTitle);
    const searchQuery = parsed.title;
    const year = (/^\d{4}$/.test(explicitYear) ? explicitYear : parsed.year) || null;
    const cacheKey = `v2:${type}:${searchQuery.toLowerCase()}:${year || ''}`;

    const cached = mediaImagesCache.get(cacheKey);
    if (cached && cached.expiresAt > Date.now()) {
      res.json({
        matchedTitle: cached.matchedTitle,
        matchedYear: cached.matchedYear,
        imdbId: cached.imdbId,
        images: cached.images,
        cached: true,
      });
      return;
    }

    const collected: ServerMediaImage[] = [];
    const seenUrls = new Set<string>();
    const addImage = (
      rawImgUrl: string | undefined | null,
      kind: ServerMediaImage['kind'],
      source: string,
      label: string
    ) => {
      const cleanUrl = String(rawImgUrl || '').trim();
      if (!cleanUrl || !/^https?:\/\//i.test(cleanUrl)) return;
      const norm = cleanUrl.toLowerCase();
      if (seenUrls.has(norm)) return;
      seenUrls.add(norm);
      collected.push({
        id: `${source.toLowerCase().replace(/\s+/g, '_')}_${kind}_${collected.length}`,
        url: cleanUrl,
        kind,
        source,
        label,
      });
    };

    let matchedTitle = searchQuery;
    let matchedYear: string | null = year;
    let imdbId: string | null = null;

    const scrapeImdbStills = async (ttId: string, titleLabel: string) => {
      try {
        const mediaRes = await fetch(
          `https://www.imdb.com/title/${encodeURIComponent(ttId)}/mediaindex`,
          {
            headers: {
              'User-Agent':
                'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36',
              'Accept-Language': 'en-US,en;q=0.9',
            },
            signal: AbortSignal.timeout(4800),
          }
        );
        if (!mediaRes.ok) return;
        const html = await mediaRes.text();
        const imgMatches = [...html.matchAll(/https:\/\/m\.media-amazon\.com\/images\/M\/[A-Za-z0-9@._,-]+\.(?:jpg|jpeg|png)/gi)];
        const uniqueBases = new Set<string>();
        let count = 0;
        for (const m of imgMatches) {
          const full = m[0];
          const baseKey = full.split('._V1_')[0];
          if (uniqueBases.has(baseKey)) continue;
          uniqueBases.add(baseKey);
          const hiRes = `${baseKey}._V1_FMjpg_UX1000_.jpg`;
          count += 1;
          addImage(hiRes, 'still', 'IMDb Scene', `${titleLabel} · Scene ${count}`);
          if (count >= 8) break;
        }
      } catch {
        // optional enhancement
      }
    };

    const cinemetaTask = (async () => {
      const catUrl = `https://v3-cinemeta.strem.io/catalog/${type}/top/search=${encodeURIComponent(searchQuery)}.json`;
      const catResp = await fetch(catUrl, { signal: AbortSignal.timeout(5500) });
      if (!catResp.ok) return;
      const catData = (await catResp.json()) as any;
      const metas: any[] = Array.isArray(catData?.metas) ? catData.metas : [];
      if (metas.length === 0) return;

      const relevantMetas = metas.filter((m) => isTitleRelevant(String(m.name || ''), searchQuery));
      const pool = relevantMetas.length > 0 ? relevantMetas : metas;
      const bestMeta =
        (year && pool.find((m) => String(m.releaseInfo || m.year || '').includes(year))) || pool[0];
      if (!bestMeta) return;

      if (bestMeta?.name) matchedTitle = String(bestMeta.name);
      if (bestMeta?.releaseInfo) matchedYear = String(bestMeta.releaseInfo);
      const id = String(bestMeta?.imdb_id || bestMeta?.id || '').trim();

      if (bestMeta?.background) addImage(bestMeta.background, 'backdrop', 'Cinemeta', `${matchedTitle} Backdrop`);
      if (bestMeta?.poster) addImage(bestMeta.poster, 'poster', 'Cinemeta', `${matchedTitle} Poster`);
      if (bestMeta?.logo) addImage(bestMeta.logo, 'logo', 'Cinemeta', `${matchedTitle} Logo`);

      if (id.startsWith('tt')) {
        imdbId = id;
        const [metaResult] = await Promise.allSettled([
          fetch(`https://v3-cinemeta.strem.io/meta/${type}/${encodeURIComponent(id)}.json`, {
            signal: AbortSignal.timeout(5500),
          }).then((r) => (r.ok ? r.json() : null)),
          scrapeImdbStills(id, matchedTitle),
        ]);
        const metaJson = metaResult.status === 'fulfilled' ? (metaResult.value as any) : null;
        const m = metaJson?.meta;
        if (m) {
          if (m.name) matchedTitle = String(m.name);
          if (m.releaseInfo) matchedYear = String(m.releaseInfo);
          addImage(m.background, 'backdrop', 'Cinemeta HD', `${matchedTitle} Official Backdrop`);
          addImage(m.poster, 'poster', 'Cinemeta HD', `${matchedTitle} Official Poster`);
          addImage(m.logo, 'logo', 'Cinemeta HD', `${matchedTitle} Title Logo`);
          if (Array.isArray(m.videos)) {
            for (const vid of m.videos.slice(0, 10)) {
              if (vid?.thumbnail) {
                const epCode =
                  vid.season && vid.episode ? `S${vid.season}E${vid.episode}` : vid.name || 'Scene';
                addImage(vid.thumbnail, 'still', 'Episode Still', `${epCode}${vid.name ? ` · ${vid.name}` : ''}`);
              }
            }
          }
        }

        const metahubCandidates: Array<{ url: string; kind: ServerMediaImage['kind']; label: string }> = [
          {
            url: `https://images.metahub.space/background/large/${encodeURIComponent(id)}/img`,
            kind: 'backdrop',
            label: `${matchedTitle} Backdrop (HD)`,
          },
          {
            url: `https://images.metahub.space/poster/large/${encodeURIComponent(id)}/img`,
            kind: 'poster',
            label: `${matchedTitle} Poster (HD)`,
          },
          {
            url: `https://images.metahub.space/logo/medium/${encodeURIComponent(id)}/img`,
            kind: 'logo',
            label: `${matchedTitle} ClearLogo`,
          },
        ];
        const checks = await Promise.all(
          metahubCandidates.map(async (cand) => ({
            cand,
            ok: await verifyImageReachable(cand.url),
          }))
        );
        for (const item of checks) {
          if (item.ok) {
            addImage(item.cand.url, item.cand.kind, 'Metahub', item.cand.label);
          }
        }
      }
    })();

    const imdbSuggestTask = (async () => {
      const slug = searchQuery.toLowerCase().replace(/[^a-z0-9\u0600-\u06ff]+/gi, '_').replace(/^_+|_+$/g, '');
      if (!slug) return;
      const firstChar = /^[a-z0-9]$/i.test(slug[0]) ? slug[0].toLowerCase() : 'x';
      const imdbRes = await fetch(
        `https://v3.sg.media-imdb.com/suggestion/${firstChar}/${encodeURIComponent(slug)}.json`,
        {
          headers: { 'User-Agent': 'Mozilla/5.0 (compatible; VORTEX8KPlayer/1.0)' },
          signal: AbortSignal.timeout(5000),
        }
      );
      if (!imdbRes.ok) return;
      const data = (await imdbRes.json()) as any;
      const items: any[] = Array.isArray(data?.d) ? data.d : [];
      const wantedType = type === 'series' ? 'TV series' : 'feature';
      const relevant = items.filter(
        (x) => x?.i?.imageUrl && isTitleRelevant(String(x.l || ''), searchQuery)
      );
      const sorted = relevant.sort((a, b) => {
        const score = (x: any) =>
          (x.qid === (type === 'series' ? 'tvSeries' : 'movie') || x.q === wantedType ? 2 : 0) +
          (year && String(x.y || '') === year ? 3 : 0);
        return score(b) - score(a);
      });
      if (!imdbId && sorted[0]?.id && String(sorted[0].id).startsWith('tt')) {
        imdbId = String(sorted[0].id);
        await scrapeImdbStills(imdbId, String(sorted[0].l || searchQuery));
      }
      for (const item of sorted.slice(0, 4)) {
        const rawImg = String(item.i.imageUrl);
        const upgraded = rawImg.replace(/\._V1_\..+$/, '._V1_FMjpg_UX800_.jpg');
        addImage(
          upgraded,
          'poster',
          'IMDb',
          `${item.l || searchQuery}${item.y ? ` (${item.y})` : ''}`
        );
      }
    })();

    const itunesTask = (async () => {
      const mediaParam = type === 'series' ? 'tvShow' : 'movie';
      const itunesRes = await fetch(
        `https://itunes.apple.com/search?term=${encodeURIComponent(searchQuery)}&media=${mediaParam}&limit=6`,
        { signal: AbortSignal.timeout(4500) }
      );
      if (!itunesRes.ok) return;
      const itunesData = (await itunesRes.json()) as any;
      const results: any[] = Array.isArray(itunesData?.results) ? itunesData.results : [];
      for (const item of results) {
        const titleLabel = String(item.trackName || item.collectionName || '');
        if (!titleLabel || !isTitleRelevant(titleLabel, searchQuery)) continue;
        const art = String(item.artworkUrl100 || item.artworkUrl60 || '').trim();
        if (!art) continue;
        const hiRes = art.replace(/\/\d+x\d+bb\./i, '/1200x1200bb.');
        addImage(hiRes, 'poster', 'Apple TV', `${titleLabel} Artwork`);
      }
    })();

    const youtubeScenesTask = (async () => {
      try {
        const q = `${searchQuery} ${year || ''} ${type === 'series' ? 'series' : 'movie'} scenes trailer`;
        const ytRes = await fetch(
          `https://www.youtube.com/results?search_query=${encodeURIComponent(q)}`,
          {
            headers: {
              'User-Agent':
                'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36',
              'Accept-Language': 'en-US,en;q=0.9',
            },
            signal: AbortSignal.timeout(4500),
          }
        );
        if (!ytRes.ok) return;
        const html = await ytRes.text();
        const ids = [...new Set([...html.matchAll(/"videoId":"([A-Za-z0-9_-]{11})"/g)].map((m) => m[1]))];
        ids.slice(0, 4).forEach((vidId, idx) => {
          addImage(
            `https://i.ytimg.com/vi/${vidId}/hqdefault.jpg`,
            'still',
            'Clip Preview',
            `${searchQuery} · Video Scene ${idx + 1}`
          );
        });
      } catch {
        // ignore
      }
    })();

    const tvmazeTask =
      type === 'series'
        ? (async () => {
            const searchRes = await fetch(
              `https://api.tvmaze.com/search/shows?q=${encodeURIComponent(searchQuery)}`,
              { signal: AbortSignal.timeout(5000) }
            );
            if (!searchRes.ok) return;
            const shows = (await searchRes.json()) as any[];
            const matchedShow = Array.isArray(shows)
              ? shows.find((s) => isTitleRelevant(String(s?.show?.name || ''), searchQuery))?.show || shows[0]?.show
              : null;
            if (!matchedShow?.id) return;
            if (matchedShow.image?.original) {
              addImage(matchedShow.image.original, 'poster', 'TVMaze', `${matchedShow.name || searchQuery} Cover`);
            }
            const imgRes = await fetch(`https://api.tvmaze.com/shows/${matchedShow.id}/images`, {
              signal: AbortSignal.timeout(5000),
            });
            if (!imgRes.ok) return;
            const imgs = (await imgRes.json()) as any[];
            if (!Array.isArray(imgs)) return;
            for (const im of imgs.slice(0, 12)) {
              const origUrl = im?.resolutions?.original?.url || im?.resolutions?.medium?.url;
              if (!origUrl) continue;
              const rawType = String(im.type || 'poster').toLowerCase();
              const kind: ServerMediaImage['kind'] =
                rawType === 'background' || rawType === 'banner'
                  ? 'backdrop'
                  : rawType === 'typography'
                  ? 'logo'
                  : 'poster';
              addImage(origUrl, kind, 'TVMaze', `${matchedShow.name || searchQuery} · ${rawType}`);
            }
          })()
        : Promise.resolve();

    await Promise.allSettled([cinemetaTask, imdbSuggestTask, itunesTask, youtubeScenesTask, tvmazeTask]);

    // Prioritize backdrops & watching stills alongside posters
    const priority: Record<ServerMediaImage['kind'], number> = {
      still: 0,
      backdrop: 1,
      poster: 2,
      logo: 3,
    };
    collected.sort((a, b) => priority[a.kind] - priority[b.kind]);

    if (mediaImagesCache.size > 300) {
      const oldestKey = mediaImagesCache.keys().next().value;
      if (oldestKey) mediaImagesCache.delete(oldestKey);
    }
    mediaImagesCache.set(cacheKey, {
      matchedTitle,
      matchedYear,
      imdbId,
      images: collected,
      expiresAt: Date.now() + 30 * 60 * 1000,
    });

    res.json({
      matchedTitle,
      matchedYear,
      imdbId,
      images: collected,
    });
  });

  // Organized MYTVOnline+-style IMDb Discover Hub & Live IMDb Search
  interface ServerImdbItem {
    id: string;
    imdbId: string;
    title: string;
    type: 'movie' | 'series';
    year?: string;
    rating?: string;
    genres?: string[];
    plot?: string;
    poster?: string;
    backdrop?: string;
    cast?: string;
    statusLabel?: string;
    category: 'trending' | 'new_movies' | 'new_series' | 'upcoming';
  }
  const imdbDiscoverCache: { data: any; expiresAt: number } = { data: null, expiresAt: 0 };
  const imdbSearchCache = new Map<string, { items: ServerImdbItem[]; expiresAt: number }>();

  const normalizeCinemetaItem = (
    m: any,
    fallbackType: 'movie' | 'series',
    category: ServerImdbItem['category'],
    statusLabel?: string
  ): ServerImdbItem | null => {
    const title = String(m?.name || '').trim();
    const rawId = String(m?.imdb_id || m?.id || '').trim();
    if (!title || !rawId) return null;
    const type: 'movie' | 'series' =
      m?.type === 'series' || m?.type === 'tv' ? 'series' : m?.type === 'movie' ? 'movie' : fallbackType;
    const yearRaw = String(m?.releaseInfo || m?.year || '').trim();
    const yearMatch = yearRaw.match(/\b(19|20)\d{2}/)?.[0];
    const ratingRaw = m?.imdbRating ? String(m.imdbRating).trim() : '';
    const genres = Array.isArray(m?.genres)
      ? m.genres.map((g: any) => String(g || '').trim()).filter(Boolean).slice(0, 4)
      : [];
    const cast = Array.isArray(m?.cast)
      ? m.cast.map((c: any) => String(c || '').trim()).filter(Boolean).slice(0, 5).join(', ')
      : '';
    return {
      id: `${category}_${rawId}`,
      imdbId: rawId,
      title,
      type,
      ...(yearMatch ? { year: yearMatch } : {}),
      ...(ratingRaw ? { rating: ratingRaw } : {}),
      ...(genres.length > 0 ? { genres } : {}),
      ...(m?.description ? { plot: String(m.description).trim() } : {}),
      ...(m?.poster ? { poster: String(m.poster).trim() } : {}),
      ...(m?.background ? { backdrop: String(m.background).trim() } : {}),
      ...(cast ? { cast } : {}),
      ...(statusLabel ? { statusLabel } : {}),
      category,
    };
  };

  app.get('/api/imdb/discover', async (_req: Request, res: Response) => {
    if (imdbDiscoverCache.data && imdbDiscoverCache.expiresAt > Date.now()) {
      res.json({ ...imdbDiscoverCache.data, cached: true });
      return;
    }

    const currentYear = new Date().getFullYear();
    const nextYear = currentYear + 1;

    const fetchJson = async (url: string, timeoutMs = 6000): Promise<any | null> => {
      try {
        const r = await fetch(url, {
          headers: { 'User-Agent': 'Mozilla/5.0 (compatible; VORTEX8K/1.0)' },
          signal: AbortSignal.timeout(timeoutMs),
        });
        if (!r.ok) return null;
        return await r.json();
      } catch {
        return null;
      }
    };

    const [topMoviesData, topSeriesData, yearMoviesData, yearSeriesData, itunesMoviesData, itunesTopMoviesData, tvmazeSchedData] =
      await Promise.all([
        fetchJson('https://v3-cinemeta.strem.io/catalog/movie/top.json'),
        fetchJson('https://v3-cinemeta.strem.io/catalog/series/top.json'),
        fetchJson(`https://v3-cinemeta.strem.io/catalog/movie/year/genre=${currentYear}.json`),
        fetchJson(`https://v3-cinemeta.strem.io/catalog/series/year/genre=${currentYear}.json`),
        fetchJson('https://itunes.apple.com/us/rss/topmovies/limit=25/json'),
        fetchJson('https://itunes.apple.com/us/rss/topvideo/limit=20/json').catch(() => null),
        fetchJson('https://api.tvmaze.com/schedule'),
      ]);

    const dedupeItems = (items: ServerImdbItem[]): ServerImdbItem[] => {
      const seen = new Set<string>();
      const out: ServerImdbItem[] = [];
      for (const item of items) {
        const key = `${item.type}:${item.title.toLowerCase().replace(/[^a-z0-9\u0600-\u06ff]/g, '')}`;
        if (seen.has(key)) continue;
        seen.add(key);
        out.push(item);
      }
      return out;
    };

    const topMovies: ServerImdbItem[] = (Array.isArray(topMoviesData?.metas) ? topMoviesData.metas : [])
      .slice(0, 30)
      .map((m: any) => normalizeCinemetaItem(m, 'movie', 'trending', 'IMDb Top'))
      .filter(Boolean) as ServerImdbItem[];

    const topSeries: ServerImdbItem[] = (Array.isArray(topSeriesData?.metas) ? topSeriesData.metas : [])
      .slice(0, 30)
      .map((m: any) => normalizeCinemetaItem(m, 'series', 'new_series', 'IMDb Series'))
      .filter(Boolean) as ServerImdbItem[];

    const currentYearMovies: ServerImdbItem[] = (Array.isArray(yearMoviesData?.metas) ? yearMoviesData.metas : [])
      .slice(0, 30)
      .map((m: any) => normalizeCinemetaItem(m, 'movie', 'new_movies', `${currentYear} Release`))
      .filter(Boolean) as ServerImdbItem[];

    const currentYearSeries: ServerImdbItem[] = (Array.isArray(yearSeriesData?.metas) ? yearSeriesData.metas : [])
      .slice(0, 20)
      .map((m: any) => normalizeCinemetaItem(m, 'series', 'new_series', `${currentYear} Series`))
      .filter(Boolean) as ServerImdbItem[];

    const itunesEntries: any[] = Array.isArray(itunesMoviesData?.feed?.entry)
      ? itunesMoviesData.feed.entry
      : Array.isArray(itunesTopMoviesData?.feed?.entry)
      ? itunesTopMoviesData.feed.entry
      : [];

    const itunesNewMovies: ServerImdbItem[] = itunesEntries
      .map((entry: any, idx: number): ServerImdbItem | null => {
        const rawTitle = String(entry?.['im:name']?.label || entry?.title?.label || '').trim();
        if (!rawTitle) return null;
        const releaseLabel = String(entry?.['im:releaseDate']?.label || '');
        const yearMatch = releaseLabel.match(/\b(19|20)\d{2}/)?.[0];
        const imgs: any[] = Array.isArray(entry?.['im:image']) ? entry['im:image'] : [];
        const rawPoster = String(imgs[imgs.length - 1]?.label || '').trim();
        const hiResPoster = rawPoster ? rawPoster.replace(/\/\d+x\d+bb\./i, '/600x900bb.') : undefined;
        const summary = String(entry?.summary?.label || '').trim();
        const genre = String(entry?.category?.attributes?.label || '').trim();
        return {
          id: `itunes_mv_${idx}_${rawTitle.slice(0, 12)}`,
          imdbId: `itunes_${idx}`,
          title: rawTitle,
          type: 'movie',
          ...(yearMatch ? { year: yearMatch } : {}),
          ...(genre ? { genres: [genre] } : {}),
          ...(summary ? { plot: summary } : {}),
          ...(hiResPoster ? { poster: hiResPoster } : {}),
          statusLabel: yearMatch && Number(yearMatch) >= currentYear ? 'New Release' : 'Popular',
          category: 'new_movies',
        };
      })
      .filter(Boolean) as ServerImdbItem[];

    // Upcoming / Coming Soon mix: future-dated or current-year releases + TVMaze upcoming airings
    const tvmazeUpcoming: ServerImdbItem[] = (Array.isArray(tvmazeSchedData) ? tvmazeSchedData : [])
      .slice(0, 24)
      .map((ep: any): ServerImdbItem | null => {
        const show = ep?.show;
        if (!show?.name) return null;
        const rawYear = String(show?.premiered || ep?.airdate || '').slice(0, 4);
        const imdbRef = show?.externals?.imdb ? String(show.externals.imdb) : `tvmaze_${show.id}`;
        return {
          id: `upcoming_tv_${show.id}`,
          imdbId: imdbRef,
          title: String(show.name).trim(),
          type: 'series',
          ...(rawYear ? { year: rawYear } : {}),
          ...(show?.rating?.average ? { rating: String(show.rating.average) } : {}),
          ...(Array.isArray(show?.genres) && show.genres.length > 0 ? { genres: show.genres.slice(0, 3) } : {}),
          ...(show?.summary ? { plot: String(show.summary).replace(/<[^>]+>/g, '').trim() } : {}),
          ...(show?.image?.original || show?.image?.medium
            ? { poster: String(show.image.original || show.image.medium) }
            : {}),
          statusLabel: ep?.airdate ? `Air: ${ep.airdate}` : 'On Air',
          category: 'upcoming',
        };
      })
      .filter(Boolean) as ServerImdbItem[];

    // Interleave trending movies + top series nicely
    const trending: ServerImdbItem[] = [];
    const maxLen = Math.max(topMovies.length, topSeries.length);
    for (let i = 0; i < maxLen && trending.length < 36; i++) {
      if (topMovies[i]) trending.push({ ...topMovies[i], category: 'trending' });
      if (topSeries[i]) trending.push({ ...topSeries[i], category: 'trending' });
    }

    const newMovies = dedupeItems([...currentYearMovies, ...itunesNewMovies]).slice(0, 36);
    const newSeries = dedupeItems([...currentYearSeries, ...topSeries]).slice(0, 36);

    const upcomingMovies = dedupeItems(
      [...currentYearMovies, ...topMovies]
        .filter((m) => !m.year || Number(m.year) >= currentYear - 1)
        .map((m) => ({
          ...m,
          category: 'upcoming' as const,
          statusLabel: m.year && Number(m.year) >= nextYear ? `Coming ${m.year}` : m.statusLabel || `${currentYear} · IMDb`,
        }))
    ).slice(0, 18);
    const upcoming = dedupeItems([...upcomingMovies, ...tvmazeUpcoming]).slice(0, 36);

    const payload = {
      trending: dedupeItems(trending),
      new_movies: newMovies,
      new_series: newSeries,
      upcoming,
      updatedAt: Date.now(),
    };

    imdbDiscoverCache.data = payload;
    imdbDiscoverCache.expiresAt = Date.now() + 15 * 60 * 1000;
    res.json(payload);
  });

  app.get('/api/imdb/search', async (req: Request, res: Response) => {
    const q = String(req.query.q || '').trim();
    if (!q || q.length < 2) {
      res.json({ items: [] });
      return;
    }

    const cacheKey = q.toLowerCase();
    const cached = imdbSearchCache.get(cacheKey);
    if (cached && cached.expiresAt > Date.now()) {
      res.json({ items: cached.items, cached: true });
      return;
    }

    const slug = q.toLowerCase().replace(/[^a-z0-9\u0600-\u06ff]+/gi, '_').replace(/^_+|_+$/g, '');
    const firstChar = /^[a-z0-9]$/i.test(slug[0] || '') ? slug[0].toLowerCase() : 'x';

    const [imdbSugRes, cinemetaMoviesRes, cinemetaSeriesRes] = await Promise.allSettled([
      slug
        ? fetch(`https://v3.sg.media-imdb.com/suggestion/${firstChar}/${encodeURIComponent(slug)}.json`, {
            headers: { 'User-Agent': 'Mozilla/5.0 (compatible; VORTEX8K/1.0)' },
            signal: AbortSignal.timeout(5500),
          }).then((r) => (r.ok ? r.json() : null))
        : Promise.resolve(null),
      fetch(`https://v3-cinemeta.strem.io/catalog/movie/top/search=${encodeURIComponent(q)}.json`, {
        signal: AbortSignal.timeout(5500),
      }).then((r) => (r.ok ? r.json() : null)),
      fetch(`https://v3-cinemeta.strem.io/catalog/series/top/search=${encodeURIComponent(q)}.json`, {
        signal: AbortSignal.timeout(5500),
      }).then((r) => (r.ok ? r.json() : null)),
    ]);

    const items: ServerImdbItem[] = [];
    const seen = new Set<string>();

    const addItem = (item: ServerImdbItem | null) => {
      if (!item) return;
      const key = item.imdbId.startsWith('tt')
        ? item.imdbId
        : `${item.type}:${item.title.toLowerCase().replace(/[^a-z0-9\u0600-\u06ff]/g, '')}`;
      if (seen.has(key)) return;
      seen.add(key);
      items.push(item);
    };

    const cmMovies =
      cinemetaMoviesRes.status === 'fulfilled' && Array.isArray((cinemetaMoviesRes.value as any)?.metas)
        ? (cinemetaMoviesRes.value as any).metas
        : [];
    const cmSeries =
      cinemetaSeriesRes.status === 'fulfilled' && Array.isArray((cinemetaSeriesRes.value as any)?.metas)
        ? (cinemetaSeriesRes.value as any).metas
        : [];

    for (const m of cmMovies.slice(0, 12)) {
      addItem(normalizeCinemetaItem(m, 'movie', 'trending'));
    }
    for (const s of cmSeries.slice(0, 12)) {
      addItem(normalizeCinemetaItem(s, 'series', 'new_series'));
    }

    const sugList =
      imdbSugRes.status === 'fulfilled' && Array.isArray((imdbSugRes.value as any)?.d)
        ? (imdbSugRes.value as any).d
        : [];
    for (const entry of sugList) {
      const id = String(entry?.id || '').trim();
      const title = String(entry?.l || '').trim();
      if (!id.startsWith('tt') || !title) continue;
      const qid = String(entry?.qid || entry?.q || '').toLowerCase();
      const type: 'movie' | 'series' =
        qid.includes('series') || qid.includes('tv') || qid.includes('mini') ? 'series' : 'movie';
      const rawPoster = String(entry?.i?.imageUrl || '').trim();
      const poster = rawPoster
        ? rawPoster.replace(/\._V1_\..+$/, '._V1_FMjpg_UX600_.jpg')
        : undefined;
      addItem({
        id: `sug_${id}`,
        imdbId: id,
        title,
        type,
        ...(entry?.y ? { year: String(entry.y) } : {}),
        ...(poster ? { poster } : {}),
        ...(entry?.s ? { cast: String(entry.s) } : {}),
        statusLabel: entry?.qid ? String(entry.qid).toUpperCase() : 'IMDb',
        category: 'trending',
      });
    }

    if (imdbSearchCache.size > 150) imdbSearchCache.clear();
    imdbSearchCache.set(cacheKey, { items: items.slice(0, 32), expiresAt: Date.now() + 10 * 60 * 1000 });
    res.json({ items: items.slice(0, 32) });
  });

  // Extract Real Watching Scene Snapshots Directly From Movie/Episode Video Stream
  app.get('/api/media/capture-frames', async (req: Request, res: Response) => {
    const rawUrl = String(req.query.url || '').trim();
    const title = String(req.query.title || 'Scene').trim();
    const safe = await resolvePlayableStreamUrl(rawUrl);
    if (!safe) {
      res.status(400).json({ error: 'Invalid stream URL', frames: [] });
      return;
    }

    const cacheKey = safe.toString();
    const cached = videoFrameCache.get(cacheKey);
    if (cached && cached.expiresAt > Date.now()) {
      res.json({ frames: cached.frames, cached: true });
      return;
    }

    const uaIdx = hostPreferredUaIndex.get(safe.hostname) ?? 0;
    const ua = FALLBACK_USER_AGENTS[uaIdx] || DEFAULT_HEADERS['User-Agent'];

    let durationSec = Number(req.query.duration) || 0;
    if (!Number.isFinite(durationSec) || durationSec <= 0) {
      const info = await probeMediaCodecsWithFfprobe(safe.toString(), ua, 5000);
      durationSec = info?.durationSeconds || 0;
    }

    const timestamps =
      durationSec > 120
        ? [
            Math.round(durationSec * 0.14),
            Math.round(durationSec * 0.34),
            Math.round(durationSec * 0.56),
            Math.round(durationSec * 0.78),
          ]
        : durationSec > 20
        ? [
            Math.round(durationSec * 0.2),
            Math.round(durationSec * 0.5),
            Math.round(durationSec * 0.8),
          ]
        : [30, 180, 480, 900];

    const grabFrameAt = (sec: number, idx: number): Promise<ServerMediaImage | null> =>
      new Promise((resolve) => {
        const proc = spawn(
          resolveMediaBinary('ffmpeg'),
          [
            '-hide_banner',
            '-loglevel',
            'error',
            '-user_agent',
            ua,
            '-ss',
            String(sec),
            '-i',
            safe.toString(),
            '-frames:v',
            '1',
            '-vf',
            "scale='min(960,iw)':-2",
            '-q:v',
            '3',
            '-f',
            'image2',
            'pipe:1',
          ],
          { stdio: ['ignore', 'pipe', 'ignore'], env: buildProxyEnvForMediaTools() }
        );
        const chunks: Buffer[] = [];
        let settled = false;
        const done = (val: ServerMediaImage | null) => {
          if (settled) return;
          settled = true;
          clearTimeout(timer);
          resolve(val);
        };
        const timer = setTimeout(() => {
          try {
            proc.kill('SIGKILL');
          } catch {
            // ignore
          }
          done(null);
        }, 8500);

        proc.stdout?.on('data', (c: Buffer) => chunks.push(c));
        proc.on('error', () => done(null));
        proc.on('close', (code) => {
          const buf = Buffer.concat(chunks);
          if (code === 0 && buf.length > 1500) {
            const mins = Math.floor(sec / 60);
            const remS = sec % 60;
            const tc = `${String(mins).padStart(2, '0')}:${String(remS).padStart(2, '0')}`;
            done({
              id: `video_frame_${idx}_${sec}`,
              url: `data:image/jpeg;base64,${buf.toString('base64')}`,
              kind: 'still',
              source: 'Live Scene',
              label: `${title} · ${tc}`,
            });
          } else {
            done(null);
          }
        });
      });

    const settledFrames = await Promise.all(
      timestamps.map((sec, idx) => grabFrameAt(sec, idx))
    );
    const frames = settledFrames.filter((f): f is ServerMediaImage => f !== null);

    if (frames.length > 0) {
      if (videoFrameCache.size > 100) {
        const oldest = videoFrameCache.keys().next().value;
        if (oldest) videoFrameCache.delete(oldest);
      }
      videoFrameCache.set(cacheKey, {
        frames,
        expiresAt: Date.now() + 30 * 60 * 1000,
      });
    }

    res.json({ frames });
  });

  // Stream File Info (Size + Extension for Download Modal)
  app.get('/api/stream/file-info', async (req: Request, res: Response) => {
    const rawUrl = String(req.query.url || '').trim();
    const safe = await resolvePlayableStreamUrl(rawUrl);
    if (!safe) {
      res.status(400).json({ error: 'Invalid stream URL' });
      return;
    }

    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 5000);
    try {
      const uaIdx = hostPreferredUaIndex.get(safe.hostname) ?? 0;
      const ua = FALLBACK_USER_AGENTS[uaIdx] || DEFAULT_HEADERS['User-Agent'];
      const upstream = await openHttpStream(safe.toString(), ua, 4500, controller.signal, 5, {
        Range: 'bytes=0-0',
      });
      clearTimeout(timer);
      const pick = (k: string) => {
        const v = upstream.headers[k];
        return Array.isArray(v) ? v[0] : v;
      };
      const contentRange = pick('content-range');
      const contentLength = pick('content-length');
      const contentType = pick('content-type') || '';
      upstream.stream.destroy();

      let totalBytes: number | null = null;
      if (contentRange) {
        const m = contentRange.match(/\/(\d+)$/);
        if (m) totalBytes = Number(m[1]) || null;
      } else if (contentLength && upstream.status === 200) {
        totalBytes = Number(contentLength) || null;
      }

      res.json({
        sizeBytes: totalBytes,
        contentType,
        supportsRange: upstream.status === 206 || pick('accept-ranges') === 'bytes',
      });
    } catch {
      clearTimeout(timer);
      res.json({ sizeBytes: null, contentType: '', supportsRange: false });
    }
  });

  // Dedicated Attachment Download Proxy for Movies & Series Episodes
  app.get('/api/stream/download', async (req: Request, res: Response) => {
    const rawUrl = String(req.query.url || '').trim();
    const rawFilename = String(req.query.filename || 'video').trim();
    const requestedRemuxMp4 = req.query.remux === 'mp4';
    const safe = await resolvePlayableStreamUrl(rawUrl);
    if (!safe) {
      res.status(400).send('Invalid or restricted download URL');
      return;
    }

    const cleanPathLower = safe.pathname.toLowerCase();
    const isHlsUrl = cleanPathLower.endsWith('.m3u8') || cleanPathLower.includes('.m3u8');
    const remuxMp4 = requestedRemuxMp4 || isHlsUrl;
    const extMatch = cleanPathLower.match(/\.(mp4|mkv|avi|mov|m4v|webm|ts)$/);
    const sourceExt = extMatch ? extMatch[1] : 'mp4';
    const targetExt = remuxMp4 ? 'mp4' : sourceExt;
    const baseName =
      rawFilename
        .replace(/[<>:"/\\|?*\x00-\x1f]/g, ' ')
        .replace(/\s+/g, ' ')
        .trim() || 'video';
    const finalFileName = baseName.toLowerCase().endsWith(`.${targetExt}`)
      ? baseName
      : `${baseName}.${targetExt}`;
    const asciiFallback = finalFileName.replace(/[^\x20-\x7e]/g, '_');

    const controller = new AbortController();
    let closed = false;
    let currentProc: ChildProcess | null = null;
    let nodeStreamRef: Readable | null = null;

    res.on('close', () => {
      closed = true;
      try {
        controller.abort();
      } catch {
        // ignore
      }
      if (nodeStreamRef) {
        try {
          nodeStreamRef.destroy();
        } catch {
          // ignore
        }
      }
      if (currentProc && !currentProc.killed) {
        try {
          currentProc.kill('SIGKILL');
        } catch {
          // ignore
        }
      }
    });

    const spawnRemuxDownload = async (forceReencodeVideo: boolean, ua: string, codecInfo: any) => {
      if (closed) return;
      const copyVideo = !forceReencodeVideo && codecInfo?.videoCodec === 'h264';
      const copyAudio =
        !forceReencodeVideo &&
        codecInfo?.audioCodec === 'aac' &&
        (!codecInfo?.audioChannels || codecInfo.audioChannels <= 2);

      const audioArgs = copyAudio
        ? ['-c:a', 'copy', ...(isHlsUrl || sourceExt === 'ts' ? ['-bsf:a', 'aac_adtstoasc'] : [])]
        : ['-c:a', 'aac', '-b:a', '192k', '-ac', '2'];

      const ffmpegArgs = [
        '-hide_banner',
        '-loglevel',
        'error',
        '-user_agent',
        ua,
        '-reconnect',
        '1',
        '-reconnect_streamed',
        '1',
        '-reconnect_delay_max',
        '3',
        '-fflags',
        '+genpts+discardcorrupt',
        '-i',
        safe.toString(),
        '-map',
        '0:V:0',
        '-map',
        '0:a:0?',
        '-sn',
        ...(copyVideo
          ? ['-c:v', 'copy']
          : ['-c:v', 'libx264', '-preset', 'veryfast', '-crf', '21', '-pix_fmt', 'yuv420p']),
        ...audioArgs,
        '-f',
        'mp4',
        '-movflags',
        'frag_keyframe+empty_moov+default_base_moof',
        'pipe:1',
      ];
      const proc = spawn(resolveMediaBinary('ffmpeg'), ffmpegArgs, {
        stdio: ['ignore', 'pipe', 'pipe'],
        env: buildProxyEnvForMediaTools(),
      });
      currentProc = proc;
      let headersSent = false;

      proc.stdout?.on('data', (chunk: Buffer) => {
        if (closed) return;
        if (!headersSent) {
          headersSent = true;
          res.setHeader('Content-Type', 'video/mp4');
          res.setHeader(
            'Content-Disposition',
            `attachment; filename="${asciiFallback}"; filename*=UTF-8''${encodeURIComponent(finalFileName)}`
          );
          res.setHeader('Cache-Control', 'no-store');
          res.status(200);
        }
        if (!res.write(chunk)) {
          proc.stdout?.pause();
          res.once('drain', () => proc.stdout?.resume());
        }
      });

      proc.on('close', (code) => {
        if (closed) return;
        if (headersSent) {
          res.end();
        } else if (!forceReencodeVideo && (code !== 0 || copyVideo || copyAudio)) {
          // Automatic seamless retry with full H.264/AAC transcoding if direct copy failed
          void spawnRemuxDownload(true, ua, null);
        } else if (!res.headersSent) {
          res.status(502).send('Failed to convert download stream');
        }
      });

      proc.on('error', () => {
        if (!headersSent && !closed && !res.headersSent) {
          res.status(502).send('Download conversion error');
        }
      });
    };

    if (remuxMp4) {
      const uaIdx = hostPreferredUaIndex.get(safe.hostname) ?? 0;
      const ua = FALLBACK_USER_AGENTS[uaIdx] || DEFAULT_HEADERS['User-Agent'];
      const codecInfo = await probeMediaCodecsWithFfprobe(safe.toString(), ua, 3500).catch(() => null);
      if (closed) return;
      await spawnRemuxDownload(false, ua, codecInfo);
      return;
    }

    try {
      const preferredUa = hostPreferredUaIndex.get(safe.hostname) ?? 0;
      const uaOrder = [
        preferredUa,
        ...FALLBACK_USER_AGENTS.map((_, i) => i).filter((i) => i !== preferredUa),
      ];
      let upstream: UpstreamHttpStreamResult | null = null;
      const rawRange = req.headers.range ? String(req.headers.range) : '';
      const extraHeaders: Record<string, string> = rawRange ? { Range: rawRange } : {};

      for (const uaIdx of uaOrder) {
        if (closed) return;
        try {
          const cand = await openHttpStream(
            safe.toString(),
            FALLBACK_USER_AGENTS[uaIdx],
            10000,
            controller.signal,
            5,
            extraHeaders
          );
          if (cand.status === 401 || cand.status === 403 || cand.status === 406 || cand.status >= 500) {
            cand.stream.destroy();
            continue;
          }
          const ctype = String(cand.headers['content-type'] || '').toLowerCase();
          if (ctype.includes('text/html')) {
            cand.stream.destroy();
            continue;
          }
          upstream = cand;
          break;
        } catch {
          // try next UA
        }
      }

      if (!upstream) {
        if (!closed && !res.headersSent) res.status(502).send('Download upstream connection failed');
        return;
      }

      const pick = (k: string) => {
        const v = upstream!.headers[k];
        return Array.isArray(v) ? v[0] : v;
      };
      const upstreamCtype = String(pick('content-type') || '').toLowerCase();
      // If upstream unexpectedly returned an HLS playlist (.m3u8) without extension, auto-mux via FFmpeg!
      if (upstreamCtype.includes('mpegurl')) {
        upstream.stream.destroy();
        const uaIdx = hostPreferredUaIndex.get(safe.hostname) ?? 0;
        const ua = FALLBACK_USER_AGENTS[uaIdx] || DEFAULT_HEADERS['User-Agent'];
        await spawnRemuxDownload(false, ua, null);
        return;
      }

      const contentLength = pick('content-length');
      const contentRange = pick('content-range');
      if (contentLength) res.setHeader('Content-Length', contentLength);
      if (contentRange) res.setHeader('Content-Range', contentRange);
      res.setHeader('Accept-Ranges', 'bytes');
      res.setHeader(
        'Content-Type',
        targetExt === 'mp4'
          ? 'video/mp4'
          : targetExt === 'mkv'
          ? 'video/x-matroska'
          : 'application/octet-stream'
      );
      res.setHeader(
        'Content-Disposition',
        `attachment; filename="${asciiFallback}"; filename*=UTF-8''${encodeURIComponent(finalFileName)}`
      );
      res.status(upstream.status);
      nodeStreamRef = upstream.stream;
      upstream.stream.on('error', () => {
        if (!res.headersSent) res.status(502).end();
        else res.end();
      });
      upstream.stream.pipe(res);
    } catch {
      if (!closed && !res.headersSent) res.status(502).send('Download failed');
    }
  });

  // Global Football Center: Live & Upcoming Matches, TV Broadcasters & Breaking News
  const footballCenterCacheByLang = new Map<
    string,
    { data: { matches: any[]; news: any[]; updatedAt: number }; expiresAt: number }
  >();
  const footballCenterInFlight = new Map<
    string,
    Promise<{ matches: any[]; news: any[]; updatedAt: number }>
  >();
  const footballNewsTranslationCache = new Map<string, string>();

  const translateNewsText = async (text: string, targetLang: 'ar' | 'fr'): Promise<string> => {
    const clean = String(text || '').trim();
    if (!clean) return clean;
    const cacheKey = `${targetLang}:${clean}`;
    const cached = footballNewsTranslationCache.get(cacheKey);
    if (cached) return cached;
    try {
      const url = `https://translate.googleapis.com/translate_a/single?client=gtx&sl=en&tl=${targetLang}&dt=t&q=${encodeURIComponent(
        clean.slice(0, 420)
      )}`;
      const resp = await fetch(url, { signal: AbortSignal.timeout(2200) });
      if (!resp.ok) return clean;
      const arr = (await resp.json()) as any;
      const translated = Array.isArray(arr?.[0])
        ? arr[0].map((seg: any) => (Array.isArray(seg) ? String(seg[0] || '') : '')).join('').trim()
        : '';
      if (translated) {
        if (footballNewsTranslationCache.size > 400) footballNewsTranslationCache.clear();
        footballNewsTranslationCache.set(cacheKey, translated);
        return translated;
      }
    } catch {
      // keep original on transient timeout
    }
    return clean;
  };

  const MARQUEE_TEAMS = [
    'real madrid', 'barcelona', 'atletico', 'athletic club', 'real sociedad', 'sevilla', 'villarreal',
    'manchester city', 'liverpool', 'arsenal', 'chelsea', 'manchester united', 'tottenham', 'newcastle', 'aston villa',
    'bayern munich', 'borussia dortmund', 'bayer leverkusen', 'rb leipzig',
    'paris saint-germain', 'psg', 'marseille', 'lyon', 'monaco', 'lille',
    'inter', 'internazionale', 'ac milan', 'milan', 'juventus', 'napoli', 'roma', 'lazio', 'atalanta',
    'al hilal', 'al nassr', 'al ittihad', 'al ahli', 'ajax', 'benfica', 'porto', 'sporting cp', 'galatasaray', 'fenerbahce',
    'spain', 'france', 'england', 'italy', 'germany', 'portugal', 'brazil', 'argentina',
    'netherlands', 'belgium', 'croatia', 'turkiye', 'turkey', 'switzerland', 'denmark',
    'morocco', 'egypt', 'algeria', 'tunisia', 'saudi arabia', 'qatar', 'iraq', 'jordan', 'uae', 'senegal', 'nigeria',
  ];

  const computeMatchImportance = (
    leagueSlug: string,
    leaguePrio: number,
    homeName: string,
    awayName: string,
    status: string
  ): { score: number; isImportant: boolean } => {
    const h = homeName.toLowerCase();
    const a = awayName.toLowerCase();
    const homeMarquee = MARQUEE_TEAMS.some((t) => h.includes(t));
    const awayMarquee = MARQUEE_TEAMS.some((t) => a.includes(t));

    let score = leaguePrio * 3;
    if (homeMarquee && awayMarquee) score += 60;
    else if (homeMarquee || awayMarquee) score += 32;

    if (
      leagueSlug === 'uefa.champions' ||
      leagueSlug === 'uefa.nations' ||
      leagueSlug === 'fifa.worldq.uefa'
    ) {
      score += 18;
    } else if (['eng.1', 'esp.1', 'ita.1', 'ger.1', 'fra.1', 'ksa.1', 'caf.nations'].includes(leagueSlug)) {
      score += 14;
    }

    if (status === 'live') score += 20;

    return {
      score,
      isImportant: score >= 52 || (homeMarquee && awayMarquee),
    };
  };

  const LEAGUE_CONFIGS: Array<{
    slug: string;
    label: string;
    priority: number;
    broadcasters: Array<{ name: string; region: string; keywords: string[]; official?: boolean }>;
  }> = [
    {
      slug: 'uefa.champions',
      label: 'UEFA Champions League',
      priority: 10,
      broadcasters: [
        { name: 'beIN Sports 1', region: 'MENA / AR', keywords: ['bein sports 1', 'bein sport 1', 'bein 1', 'bein sports premium'] },
        { name: 'beIN Sports 2', region: 'MENA / AR', keywords: ['bein sports 2', 'bein sport 2', 'bein 2'] },
        { name: 'Canal+ Foot', region: 'FR', keywords: ['canal+ foot', 'canal plus foot', 'canal+'] },
        { name: 'TNT Sports 1', region: 'UK', keywords: ['tnt sports 1', 'tnt sport', 'bt sport'] },
        { name: 'Movistar Liga de Campeones', region: 'ES', keywords: ['movistar', 'liga de campeones', 'm+'] },
        { name: 'DAZN 1', region: 'EU', keywords: ['dazn 1', 'dazn'] },
      ],
    },
    {
      slug: 'uefa.nations',
      label: 'UEFA Nations League',
      priority: 9,
      broadcasters: [
        { name: 'beIN Sports 1', region: 'MENA / AR', keywords: ['bein sports 1', 'bein sport 1', 'bein 1'] },
        { name: 'beIN Sports 2', region: 'MENA / AR', keywords: ['bein sports 2', 'bein sport 2', 'bein 2'] },
        { name: 'TF1 / L’Équipe', region: 'FR', keywords: ['tf1', 'lequipe', 'm6'] },
        { name: 'ITV / BBC', region: 'UK', keywords: ['itv', 'bbc'] },
        { name: 'DAZN', region: 'EU', keywords: ['dazn'] },
      ],
    },
    {
      slug: 'eng.1',
      label: 'Premier League',
      priority: 9,
      broadcasters: [
        { name: 'beIN Sports 1', region: 'MENA / AR', keywords: ['bein sports 1', 'bein sport 1', 'bein 1', 'bein premium 1'] },
        { name: 'beIN Sports English 1', region: 'EN', keywords: ['bein sports english', 'bein english', 'bein 1 en'] },
        { name: 'Sky Sports Premier League', region: 'UK', keywords: ['sky sports premier', 'sky sports main', 'sky sport'] },
        { name: 'Canal+ Foot', region: 'FR', keywords: ['canal+ foot', 'canal+', 'canal sport'] },
        { name: 'TNT Sports 1', region: 'UK', keywords: ['tnt sports', 'tnt sport'] },
      ],
    },
    {
      slug: 'esp.1',
      label: 'La Liga',
      priority: 9,
      broadcasters: [
        { name: 'beIN Sports 3', region: 'MENA / AR', keywords: ['bein sports 3', 'bein sport 3', 'bein 3', 'bein laliga'] },
        { name: 'beIN Sports 1', region: 'MENA / AR', keywords: ['bein sports 1', 'bein sport 1', 'bein 1'] },
        { name: 'Movistar LaLiga', region: 'ES', keywords: ['movistar laliga', 'm+ laliga', 'laliga tv'] },
        { name: 'DAZN LaLiga', region: 'ES', keywords: ['dazn laliga', 'dazn'] },
        { name: 'beIN Sports MAX (FR)', region: 'FR', keywords: ['bein sports max', 'bein sports 1 fr', 'bein'] },
      ],
    },
    {
      slug: 'ita.1',
      label: 'Serie A',
      priority: 8,
      broadcasters: [
        { name: 'AD Sports Premium 1', region: 'MENA / AR', keywords: ['ad sports', 'abu dhabi sport', 'ad sport'] },
        { name: 'DAZN', region: 'IT / EU', keywords: ['dazn 1', 'dazn'] },
        { name: 'Sky Sport Calcio', region: 'IT', keywords: ['sky sport calcio', 'sky sport'] },
        { name: 'TNT Sports', region: 'UK', keywords: ['tnt sports', 'tnt sport'] },
      ],
    },
    {
      slug: 'ger.1',
      label: 'Bundesliga',
      priority: 8,
      broadcasters: [
        { name: 'beIN Sports 5', region: 'MENA / AR', keywords: ['bein sports 5', 'bein 5', 'bein sports'] },
        { name: 'Sky Sport Bundesliga', region: 'DE', keywords: ['sky sport bundesliga', 'bundesliga', 'sky sport'] },
        { name: 'beIN Sports FR', region: 'FR', keywords: ['bein sports 2', 'bein sports'] },
        { name: 'DAZN', region: 'EU', keywords: ['dazn'] },
      ],
    },
    {
      slug: 'fra.1',
      label: 'Ligue 1',
      priority: 8,
      broadcasters: [
        { name: 'beIN Sports 4', region: 'MENA / AR', keywords: ['bein sports 4', 'bein 4', 'bein sports'] },
        { name: 'DAZN 1 FR', region: 'FR', keywords: ['dazn 1', 'dazn'] },
        { name: 'beIN Sports 1 FR', region: 'FR', keywords: ['bein sports 1', 'bein'] },
      ],
    },
    {
      slug: 'ksa.1',
      label: 'Saudi Pro League',
      priority: 8,
      broadcasters: [
        { name: 'SSC Sports 1', region: 'MENA / AR', keywords: ['ssc 1', 'ssc sports 1', 'ssc hd', 'ssc'] },
        { name: 'SSC Extra 1', region: 'MENA / AR', keywords: ['ssc extra', 'ssc'] },
        { name: 'Canal+ / DAZN', region: 'EU', keywords: ['canal+', 'dazn'] },
      ],
    },
    {
      slug: 'caf.nations',
      label: 'CAF / Africa Cup',
      priority: 8,
      broadcasters: [
        { name: 'beIN Sports 1', region: 'MENA / AR', keywords: ['bein sports 1', 'bein sports', 'bein'] },
        { name: 'beIN Sports MAX', region: 'MENA / FR', keywords: ['bein max', 'bein sports'] },
        { name: 'Arryadia / Al Aoula', region: 'MA', keywords: ['arryadia', 'al aoula', 'snrt'] },
      ],
    },
    {
      slug: 'fifa.worldq.uefa',
      label: 'World Cup Qualifiers',
      priority: 9,
      broadcasters: [
        { name: 'beIN Sports 1', region: 'MENA / AR', keywords: ['bein sports 1', 'bein sports'] },
        { name: 'SSC Sports 1', region: 'MENA / AR', keywords: ['ssc', 'alkass', 'ad sports'] },
        { name: 'TF1 / Canal+', region: 'FR', keywords: ['tf1', 'canal+', 'lequipe'] },
      ],
    },
  ];

  const DEFAULT_FOOTBALL_BROADCASTERS = [
    { name: 'beIN Sports 1', region: 'MENA / AR', keywords: ['bein sports 1', 'bein sport 1', 'bein 1', 'bein'] },
    { name: 'beIN Sports 2', region: 'MENA / AR', keywords: ['bein sports 2', 'bein sport 2', 'bein 2'] },
    { name: 'SSC Sports', region: 'MENA', keywords: ['ssc', 'ssc sports'] },
    { name: 'Canal+ Foot', region: 'FR', keywords: ['canal+ foot', 'canal+'] },
    { name: 'Sky Sports', region: 'UK', keywords: ['sky sports', 'sky sport'] },
    { name: 'DAZN', region: 'EU', keywords: ['dazn'] },
  ];

  const buildFootballCenterPayload = async (lang: 'en' | 'ar' | 'fr') => {
    const existing = footballCenterInFlight.get(lang);
    if (existing) return existing;

    const job = (async () => {
      const fmtEspnDate = (d: Date) =>
        `${d.getUTCFullYear()}${String(d.getUTCMonth() + 1).padStart(2, '0')}${String(d.getUTCDate()).padStart(2, '0')}`;
      const today = new Date();
      const plus4 = new Date(Date.now() + 4 * 86400000);
      const dateRange = `${fmtEspnDate(today)}-${fmtEspnDate(plus4)}`;

      const urls: Array<{ url: string; leagueSlug?: string; leagueName?: string; priority: number }> = [
        ...LEAGUE_CONFIGS.map((l) => ({
          url: `https://site.api.espn.com/apis/site/v2/sports/soccer/${l.slug}/scoreboard`,
          leagueSlug: l.slug,
          leagueName: l.label,
          priority: l.priority,
        })),
        {
          url: 'https://site.api.espn.com/apis/site/v2/sports/soccer/fifa.friendly/scoreboard',
          leagueSlug: 'fifa.friendly',
          leagueName: 'International Friendly',
          priority: 7,
        },
        {
          url: 'https://site.api.espn.com/apis/site/v2/sports/soccer/all/scoreboard',
          priority: 4,
        },
        {
          url: `https://site.api.espn.com/apis/site/v2/sports/soccer/all/scoreboard?dates=${dateRange}`,
          priority: 3,
        },
      ];

      const matchMap = new Map<string, any>();

      const fetchScoreboard = async (src: (typeof urls)[number]) => {
        try {
          const r = await fetch(src.url, { signal: AbortSignal.timeout(3400) });
          if (!r.ok) return;
          const json = (await r.json()) as any;
          const leagueObj = Array.isArray(json?.leagues) ? json.leagues[0] : null;
          const leagueLogo = leagueObj?.logos?.[0]?.href || undefined;
          const detectedLeagueName = src.leagueName || leagueObj?.name || 'International Football';
          const detectedSlug = src.leagueSlug || leagueObj?.slug || 'soccer';
          const leagueCfg = LEAGUE_CONFIGS.find(
            (l) => l.slug === detectedSlug || detectedLeagueName.toLowerCase().includes(l.label.toLowerCase())
          );

          const events: any[] = Array.isArray(json?.events) ? json.events : [];
          for (const ev of events) {
            const id = String(ev?.id || '');
            if (!id) continue;
            const comp = Array.isArray(ev?.competitions) ? ev.competitions[0] : null;
            if (!comp) continue;
            const competitors: any[] = Array.isArray(comp.competitors) ? comp.competitors : [];
            const home = competitors.find((c) => c.homeAway === 'home') || competitors[0];
            const away = competitors.find((c) => c.homeAway === 'away') || competitors[1];
            if (!home?.team || !away?.team) continue;

            const state = String(comp.status?.type?.state || 'pre');
            const status: 'live' | 'upcoming' | 'finished' =
              state === 'in' ? 'live' : state === 'post' ? 'finished' : 'upcoming';

            const dateIso = String(ev.date || comp.date || '');
            const ts = Date.parse(dateIso) || Date.now();
            const detail = String(
              comp.status?.displayClock && status === 'live'
                ? comp.status.displayClock
                : comp.status?.type?.shortDetail || comp.status?.type?.description || ''
            );

            const espnBroadcasters: Array<{ name: string; region: string; keywords: string[]; official?: boolean }> = [];
            const bList: any[] = [
              ...(Array.isArray(comp.broadcasts) ? comp.broadcasts : []),
              ...(Array.isArray(comp.geoBroadcasts) ? comp.geoBroadcasts : []),
            ];
            for (const b of bList) {
              const names: string[] = Array.isArray(b.names)
                ? b.names
                : b.media?.shortName
                ? [b.media.shortName]
                : [];
              for (const bName of names) {
                const cleanB = String(bName || '').trim();
                if (cleanB && !espnBroadcasters.some((x) => x.name.toLowerCase() === cleanB.toLowerCase())) {
                  espnBroadcasters.push({
                    name: cleanB,
                    region: String(b.market?.type || 'TV'),
                    keywords: [cleanB.toLowerCase()],
                    official: true,
                  });
                }
              }
            }

            const curatedOfficial = (leagueCfg?.broadcasters || DEFAULT_FOOTBALL_BROADCASTERS).map((b) => ({
              ...b,
              official: true,
            }));
            const mergedBroadcasters = [...curatedOfficial, ...espnBroadcasters].filter(
              (b, idx, arr) => arr.findIndex((x) => x.name.toLowerCase() === b.name.toLowerCase()) === idx
            );

            const matchLeagueName =
              ev.season?.slug && !src.leagueName && detectedLeagueName === 'International Football'
                ? String(leagueObj?.name || detectedLeagueName)
                : detectedLeagueName;

            const homeDisplayName = String(home.team.displayName || home.team.name || 'Home');
            const awayDisplayName = String(away.team.displayName || away.team.name || 'Away');
            const resolvedSlug = leagueCfg?.slug || detectedSlug;
            const prio = leagueCfg?.priority ?? src.priority;
            const imp = computeMatchImportance(resolvedSlug, prio, homeDisplayName, awayDisplayName, status);

            const prev = matchMap.get(id);
            if (!prev || prio > prev._prio) {
              matchMap.set(id, {
                _prio: prio,
                id,
                leagueSlug: resolvedSlug,
                leagueName: matchLeagueName,
                leagueLogo,
                date: dateIso,
                timestamp: ts,
                status,
                statusDetail: detail,
                clock: comp.status?.displayClock || undefined,
                venue: comp.venue?.fullName || undefined,
                isImportant: imp.isImportant,
                importanceScore: imp.score,
                homeTeam: {
                  name: homeDisplayName,
                  shortName: String(home.team.shortDisplayName || home.team.abbreviation || home.team.name || 'HOM'),
                  logo: home.team.logo || undefined,
                  score: status === 'upcoming' ? '' : String(home.score ?? '0'),
                },
                awayTeam: {
                  name: awayDisplayName,
                  shortName: String(away.team.shortDisplayName || away.team.abbreviation || away.team.name || 'AWY'),
                  logo: away.team.logo || undefined,
                  score: status === 'upcoming' ? '' : String(away.score ?? '0'),
                },
                broadcasters: mergedBroadcasters,
              });
            }
          }
        } catch {
          // ignore single league failure
        }
      };

      const newsItems: any[] = [];
      const fetchNews = async () => {
        try {
          const nr = await fetch('https://site.api.espn.com/apis/site/v2/sports/soccer/all/news?limit=12', {
            signal: AbortSignal.timeout(3400),
          });
          if (!nr.ok) return;
          const nj = (await nr.json()) as any;
          const arts: any[] = Array.isArray(nj?.articles) ? nj.articles.slice(0, 10) : [];
          const baseNews = arts.map((a, idx) => ({
            id: String(a.id || idx),
            headline: String(a.headline || ''),
            description: String(a.description || ''),
            image: a.images?.[0]?.url || undefined,
            published: String(a.published || ''),
            link: a.links?.web?.href || undefined,
          }));

          if (lang === 'ar' || lang === 'fr') {
            const translated = await Promise.all(
              baseNews.map(async (item) => {
                const [h, d] = await Promise.all([
                  translateNewsText(item.headline, lang),
                  translateNewsText(item.description, lang),
                ]);
                return { ...item, headline: h, description: d };
              })
            );
            newsItems.push(...translated);
          } else {
            newsItems.push(...baseNews);
          }
        } catch {
          // optional
        }
      };

      await Promise.allSettled([...urls.map(fetchScoreboard), fetchNews()]);

      const statusWeight: Record<string, number> = { live: 0, upcoming: 1, finished: 2 };
      const matches = Array.from(matchMap.values())
        .sort((a, b) => {
          if (statusWeight[a.status] !== statusWeight[b.status]) {
            return statusWeight[a.status] - statusWeight[b.status];
          }
          if (a.status === 'live') {
            if ((b.importanceScore || 0) !== (a.importanceScore || 0)) {
              return (b.importanceScore || 0) - (a.importanceScore || 0);
            }
            return a.timestamp - b.timestamp;
          }
          if (a.status === 'upcoming') {
            const aImp = a.isImportant ? 1 : 0;
            const bImp = b.isImportant ? 1 : 0;
            if (bImp !== aImp) return bImp - aImp;
            const dayDiff = Math.floor(a.timestamp / 86400000) - Math.floor(b.timestamp / 86400000);
            if (dayDiff !== 0) return dayDiff;
            if ((b.importanceScore || 0) !== (a.importanceScore || 0)) {
              return (b.importanceScore || 0) - (a.importanceScore || 0);
            }
            return a.timestamp - b.timestamp;
          }
          if ((b.importanceScore || 0) !== (a.importanceScore || 0)) {
            return (b.importanceScore || 0) - (a.importanceScore || 0);
          }
          return b.timestamp - a.timestamp;
        })
        .slice(0, 120)
        .map(({ _prio, ...rest }) => rest);

      const payload = {
        matches,
        news: newsItems,
        updatedAt: Date.now(),
      };

      footballCenterCacheByLang.set(lang, {
        data: payload,
        expiresAt: Date.now() + 90 * 1000,
      });

      return payload;
    })().finally(() => {
      footballCenterInFlight.delete(lang);
    });

    footballCenterInFlight.set(lang, job);
    return job;
  };

  app.get('/api/football/center', async (req: Request, res: Response) => {
    const rawLang = String(req.query.lang || 'en').toLowerCase();
    const lang: 'en' | 'ar' | 'fr' = rawLang === 'ar' ? 'ar' : rawLang === 'fr' ? 'fr' : 'en';
    const forceRefresh = req.query.refresh === '1';
    const cachedEntry = footballCenterCacheByLang.get(lang);
    if (!forceRefresh && cachedEntry) {
      res.json(cachedEntry.data);
      // Stale-while-revalidate: refresh quietly in the background without blocking UI
      if (cachedEntry.expiresAt <= Date.now()) {
        void buildFootballCenterPayload(lang);
      }
      return;
    }

    try {
      const payload = await buildFootballCenterPayload(lang);
      res.json(payload);
    } catch {
      res.json({ matches: [], news: [], updatedAt: Date.now() });
    }
  });

  const standingsCache = new Map<
    string,
    { data: { leagueSlug: string; leagueName: string; seasonDisplay: string; entries: any[]; updatedAt: number }; expiresAt: number }
  >();
  const standingsInFlight = new Map<string, Promise<any>>();

  const ALLOWED_STANDINGS_LEAGUES = new Set([
    'eng.1',
    'esp.1',
    'ita.1',
    'ger.1',
    'fra.1',
    'ksa.1',
    'uefa.champions',
  ]);

  const fetchLeagueStandingsPayload = async (leagueSlug: string) => {
    const existing = standingsInFlight.get(leagueSlug);
    if (existing) return existing;

    const job = (async () => {
      const resp = await fetch(
        `https://site.api.espn.com/apis/v2/sports/soccer/${leagueSlug}/standings`,
        { signal: AbortSignal.timeout(4500) }
      );
      if (!resp.ok) {
        throw new Error(`Upstream returned ${resp.status}`);
      }
      const json = (await resp.json()) as any;
      const groupObj = Array.isArray(json?.children) ? json.children[0] : null;
      const rawEntries: any[] = Array.isArray(groupObj?.standings?.entries)
        ? groupObj.standings.entries
        : Array.isArray(json?.standings?.entries)
        ? json.standings.entries
        : [];

      const readStat = (stats: any[], names: string[], fallback = 0): number => {
        if (!Array.isArray(stats)) return fallback;
        for (const n of names) {
          const found = stats.find((s) => s?.name === n || s?.type === n);
          if (found && typeof found.value === 'number' && Number.isFinite(found.value)) {
            return found.value;
          }
        }
        return fallback;
      };

      const entries = rawEntries.map((item, idx) => {
        const team = item?.team || {};
        const stats: any[] = Array.isArray(item?.stats) ? item.stats : [];
        const note = item?.note || {};
        const rank = readStat(stats, ['rank'], typeof note.rank === 'number' ? note.rank : idx + 1);
        const played = readStat(stats, ['gamesPlayed', 'gamesplayed']);
        const wins = readStat(stats, ['wins']);
        const draws = readStat(stats, ['ties', 'draws']);
        const losses = readStat(stats, ['losses']);
        const goalsFor = readStat(stats, ['pointsFor', 'pointsfor']);
        const goalsAgainst = readStat(stats, ['pointsAgainst', 'pointsagainst']);
        const goalDifference = readStat(
          stats,
          ['pointDifferential', 'pointdifferential'],
          goalsFor - goalsAgainst
        );
        const points = readStat(stats, ['points']);

        return {
          rank,
          teamId: String(team.id || idx),
          teamName: String(team.displayName || team.name || 'Team'),
          shortName: String(team.shortDisplayName || team.abbreviation || team.name || ''),
          teamLogo: team.logos?.[0]?.href || undefined,
          played,
          wins,
          draws,
          losses,
          goalsFor,
          goalsAgainst,
          goalDifference,
          points,
          zoneLabel: note?.description ? String(note.description) : undefined,
          zoneColor: note?.color ? String(note.color) : undefined,
        };
      });

      entries.sort((a, b) => a.rank - b.rank);

      const leagueCfg = LEAGUE_CONFIGS.find((l) => l.slug === leagueSlug);
      const payload = {
        leagueSlug,
        leagueName: leagueCfg?.label || String(json?.name || leagueSlug),
        seasonDisplay: String(
          groupObj?.standings?.seasonDisplayName || json?.seasons?.[0]?.displayName || ''
        ),
        entries,
        updatedAt: Date.now(),
      };

      standingsCache.set(leagueSlug, {
        data: payload,
        expiresAt: Date.now() + 5 * 60 * 1000,
      });

      return payload;
    })().finally(() => {
      standingsInFlight.delete(leagueSlug);
    });

    standingsInFlight.set(leagueSlug, job);
    return job;
  };

  app.get('/api/football/standings', async (req: Request, res: Response) => {
    const rawLeague = String(req.query.league || 'eng.1').trim().toLowerCase();
    const leagueSlug = ALLOWED_STANDINGS_LEAGUES.has(rawLeague) ? rawLeague : 'eng.1';
    const forceRefresh = req.query.refresh === '1';

    const cached = standingsCache.get(leagueSlug);
    if (!forceRefresh && cached) {
      res.json(cached.data);
      if (cached.expiresAt <= Date.now()) {
        void fetchLeagueStandingsPayload(leagueSlug).catch(() => {
          // keep stale cache cleanly
        });
      }
      return;
    }

    try {
      const payload = await fetchLeagueStandingsPayload(leagueSlug);
      res.json(payload);
    } catch (err: any) {
      res.status(502).json({ error: err?.message || 'Failed to fetch league standings' });
    }
  });

  app.get('/api/stream/probe', async (req: Request, res: Response) => {
    const rawUrl = String(req.query.url || '').trim();
    const safe = await resolvePlayableStreamUrl(rawUrl);
    if (!safe) {
      res.status(400).json({ error: 'Invalid stream URL', duration: null, audioTracks: [], subtitleTracks: [] });
      return;
    }
    const ctrl = new AbortController();
    req.on('close', () => {
      if (!res.writableEnded) ctrl.abort();
    });
    const uaIdx = hostPreferredUaIndex.get(safe.hostname) ?? 0;
    const ua = FALLBACK_USER_AGENTS[uaIdx] || DEFAULT_HEADERS['User-Agent'];
    const proxyTarget = `http://127.0.0.1:${PORT}/api/stream?url=${encodeURIComponent(
      safe.toString()
    )}&exclusive=0`;
    const info = await probeMediaCodecsWithFfprobe(
      proxyTarget,
      ua,
      6500,
      ctrl.signal,
      safe.toString()
    );
    if (ctrl.signal.aborted || res.writableEnded) return;
    res.json({
      duration: info?.durationSeconds ?? null,
      videoCodec: info?.videoCodec ?? null,
      videoCodecRaw: info?.videoCodecRaw ?? null,
      videoProfile: info?.videoProfile ?? null,
      audioCodec: info?.audioCodec ?? null,
      audioCodecRaw: info?.audioCodecRaw ?? null,
      videoBitrate: info?.videoBitrate ?? null,
      audioBitrate: info?.audioBitrate ?? null,
      overallBitrate: info?.overallBitrate ?? null,
      width: info?.width ?? null,
      height: info?.height ?? null,
      fps: info?.fps ?? null,
      pixFmt: info?.pixFmt ?? null,
      audioSampleRate: info?.audioSampleRate ?? null,
      audioChannels: info?.audioChannels ?? null,
      audioChannelLayout: info?.audioChannelLayout ?? null,
      containerFormat: info?.containerFormat ?? null,
      audioTracks: info?.audioTracks ?? [],
      subtitleTracks: info?.subtitleTracks ?? [],
    });
  });

  const serverSubtitleCache = new Map<string, { content: string; at: number }>();

  app.get('/api/stream/subtitle', async (req: Request, res: Response) => {
    const rawSubUrl = String(req.query.subUrl || '').trim();
    const rawUrl = String(req.query.url || '').trim();
    const trackIdx = Math.max(0, Math.min(32, Math.floor(Number(req.query.track) || 0)));

    if (rawSubUrl) {
      const safeSub = isSafePublicUrl(rawSubUrl);
      if (!safeSub) {
        res.status(400).json({ error: 'Invalid server subtitle URL.' });
        return;
      }
      const cacheKey = `direct:${safeSub.toString()}`;
      const cached = serverSubtitleCache.get(cacheKey);
      if (cached && Date.now() - cached.at < 30 * 60 * 1000) {
        res.json({ format: 'vtt', content: cached.content });
        return;
      }
      try {
        const fetched = await fetch(safeSub.toString(), {
          headers: { 'User-Agent': DEFAULT_HEADERS['User-Agent'] },
          signal: AbortSignal.timeout(10000),
        });
        if (!fetched.ok) {
          res.status(502).json({ error: `Subtitle fetch HTTP ${fetched.status}` });
          return;
        }
        const text = await fetched.text();
        if (!text.trim()) {
          res.status(404).json({ error: 'Server subtitle track is empty.' });
          return;
        }
        if (serverSubtitleCache.size > 80) serverSubtitleCache.clear();
        serverSubtitleCache.set(cacheKey, { content: text, at: Date.now() });
        res.json({ format: 'vtt', content: text });
      } catch (err: any) {
        res.status(502).json({ error: err?.message || 'Failed to load server subtitle URL.' });
      }
      return;
    }

    const safe = await resolvePlayableStreamUrl(rawUrl);
    if (!safe) {
      res.status(400).json({ error: 'Invalid stream URL.' });
      return;
    }

    const cacheKey = `track:${safe.toString()}#${trackIdx}`;
    const cached = serverSubtitleCache.get(cacheKey);
    if (cached && Date.now() - cached.at < 30 * 60 * 1000) {
      res.json({ format: 'vtt', content: cached.content });
      return;
    }

    const localInput = `http://127.0.0.1:${PORT}/api/stream?url=${encodeURIComponent(
      safe.toString()
    )}&exclusive=0`;
    const args = [
      '-hide_banner',
      '-loglevel',
      'error',
      '-reconnect',
      '1',
      '-reconnect_streamed',
      '1',
      '-rw_timeout',
      '15000000',
      '-i',
      localInput,
      '-map',
      `0:s:${trackIdx}`,
      '-c:s',
      'webvtt',
      '-f',
      'webvtt',
      'pipe:1',
    ];

    const proc = spawn(resolveMediaBinary('ffmpeg'), args, {
      stdio: ['ignore', 'pipe', 'pipe'],
      env: buildProxyEnvForMediaTools(),
    });
    const outChunks: Buffer[] = [];
    let errText = '';
    let settled = false;

    const cleanupProc = () => {
      try {
        if (!proc.killed) proc.kill('SIGKILL');
      } catch {
        // ignore
      }
    };

    const timer = setTimeout(() => {
      cleanupProc();
      if (!settled && !res.headersSent) {
        settled = true;
        res.status(504).json({ error: 'Timed out extracting embedded server subtitles.' });
      }
    }, 28000);

    req.on('close', () => {
      if (!res.writableEnded) {
        clearTimeout(timer);
        settled = true;
        cleanupProc();
      }
    });

    proc.stdout?.on('data', (c: Buffer) => outChunks.push(c));
    proc.stderr?.on('data', (d: Buffer) => {
      errText = (errText + d.toString()).slice(-300);
    });

    proc.on('error', (err) => {
      clearTimeout(timer);
      if (!settled && !res.headersSent) {
        settled = true;
        res.status(502).json({ error: err?.message || 'Failed to spawn subtitle extractor.' });
      }
    });

    proc.on('close', () => {
      clearTimeout(timer);
      if (settled || res.headersSent) return;
      settled = true;
      const vttContent = Buffer.concat(outChunks).toString('utf8').trim();
      if (!vttContent || !vttContent.includes('-->')) {
        res.status(404).json({
          error: errText.trim() || 'No readable text cues found in this server subtitle track.',
        });
        return;
      }
      if (serverSubtitleCache.size > 80) serverSubtitleCache.clear();
      serverSubtitleCache.set(cacheKey, { content: vttContent, at: Date.now() });
      res.json({ format: 'vtt', content: vttContent });
    });
  });

  const arPlotCache = new Map<string, { plotAr: string; expiresAt: number }>();

  async function translateTextToArabic(text: string): Promise<string | null> {
    const clean = text.replace(/\s+/g, ' ').trim();
    if (!clean) return null;
    if (/[\u0600-\u06FF]{4,}/.test(clean)) return clean;

    const translateChunk = async (chunk: string): Promise<string | null> => {
      try {
        const gUrl = `https://clients5.google.com/translate_a/t?client=dict-chrome-ex&sl=auto&tl=ar&q=${encodeURIComponent(chunk)}`;
        const gRes = await fetch(gUrl, {
          headers: { 'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36' },
          signal: AbortSignal.timeout(5500),
        });
        if (gRes.ok) {
          const parsed: any = await gRes.json();
          if (Array.isArray(parsed)) {
            const first = parsed[0];
            if (typeof first === 'string' && /[\u0600-\u06FF]/.test(first)) return first;
            if (Array.isArray(first) && typeof first[0] === 'string' && /[\u0600-\u06FF]/.test(first[0])) {
              return first[0];
            }
          }
        }
      } catch {
        // Fallback to MyMemory
      }

      try {
        const snippet = chunk.slice(0, 480);
        const mmUrl = `https://api.mymemory.translated.net/get?q=${encodeURIComponent(snippet)}&langpair=en|ar`;
        const mmRes = await fetch(mmUrl, {
          headers: { 'User-Agent': 'Mozilla/5.0' },
          signal: AbortSignal.timeout(5500),
        });
        if (mmRes.ok) {
          const mmJson: any = await mmRes.json();
          const translated = String(mmJson?.responseData?.translatedText || '').trim();
          if (translated && /[\u0600-\u06FF]/.test(translated) && !/MYMEMORY WARNING/i.test(translated)) {
            return translated;
          }
        }
      } catch {
        // ignore fallback failure
      }
      return null;
    };

    const clipped = clean.slice(0, 1200);
    if (clipped.length <= 450) {
      return translateChunk(clipped);
    }

    const sentences = clipped.match(/[^.!?]+[.!?]*/g) || [clipped];
    const parts: string[] = [];
    let buf = '';
    for (const s of sentences) {
      if ((buf + ' ' + s).trim().length > 420 && buf) {
        parts.push(buf.trim());
        buf = s;
      } else {
        buf = `${buf} ${s}`.trim();
      }
    }
    if (buf.trim()) parts.push(buf.trim());

    const translatedParts: string[] = [];
    for (const part of parts.slice(0, 3)) {
      const tr = await translateChunk(part);
      if (tr) translatedParts.push(tr);
    }
    return translatedParts.length > 0 ? translatedParts.join(' ') : null;
  }

  app.post('/api/media/translate-ar', async (req: Request, res: Response) => {
    const rawTitle = String(req.body?.title || '').trim();
    const rawPlot = String(req.body?.plot || '').trim();
    const explicitYear = String(req.body?.year || '').trim();
    const mediaType = String(req.body?.type || 'movie') === 'series' ? 'series' : 'movie';

    if (rawPlot && /[\u0600-\u06FF]{4,}/.test(rawPlot)) {
      res.json({ plotAr: rawPlot, source: 'native' });
      return;
    }

    const parsed = cleanTitleForMediaLookup(rawTitle);
    const searchQuery = parsed.title;
    const cacheKey = `${mediaType}:${searchQuery.toLowerCase()}:${rawPlot.slice(0, 80).toLowerCase()}`;
    const cached = arPlotCache.get(cacheKey);
    if (cached && cached.expiresAt > Date.now()) {
      res.json({ plotAr: cached.plotAr, source: 'cache' });
      return;
    }

    let sourceText = rawPlot && !/^https?:\/\//i.test(rawPlot) ? rawPlot : '';

    if (!sourceText && searchQuery) {
      try {
        const catUrl = `https://v3-cinemeta.strem.io/catalog/${mediaType}/top/search=${encodeURIComponent(searchQuery)}.json`;
        const catRes = await fetch(catUrl, {
          headers: { 'User-Agent': 'Mozilla/5.0' },
          signal: AbortSignal.timeout(4500),
        });
        if (catRes.ok) {
          const catJson: any = await catRes.json();
          const metas: any[] = Array.isArray(catJson?.metas) ? catJson.metas : [];
          const best =
            metas.find((m) => isTitleRelevant(String(m?.name || ''), searchQuery)) ||
            (explicitYear ? metas.find((m) => String(m?.releaseInfo || '').includes(explicitYear)) : null) ||
            metas[0];
          if (best?.description) {
            sourceText = String(best.description).trim();
          } else if (best?.id) {
            const metaRes = await fetch(
              `https://v3-cinemeta.strem.io/meta/${mediaType}/${encodeURIComponent(best.id)}.json`,
              { headers: { 'User-Agent': 'Mozilla/5.0' }, signal: AbortSignal.timeout(4000) }
            );
            if (metaRes.ok) {
              const metaJson: any = await metaRes.json();
              if (metaJson?.meta?.description) {
                sourceText = String(metaJson.meta.description).trim();
              }
            }
          }
        }
      } catch {
        // Ignore Cinemeta lookup errors
      }
    }

    if (!sourceText) {
      res.json({ plotAr: null, source: 'none' });
      return;
    }

    const translated = await translateTextToArabic(sourceText);
    const finalPlot = translated || sourceText;
    if (arPlotCache.size > 800) arPlotCache.clear();
    arPlotCache.set(cacheKey, {
      plotAr: finalPlot,
      expiresAt: Date.now() + 24 * 60 * 60 * 1000,
    });
    res.json({ plotAr: finalPlot, source: translated ? 'translated' : 'original' });
  });

  // Lightweight 128 KB binary endpoint for accurate client connection speed measurement
  const SPEED_PROBE_BUFFER = Buffer.alloc(131072, 0x5a);
  app.get('/api/network/speed-probe', (_req: Request, res: Response) => {
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate');
    res.setHeader('Content-Type', 'application/octet-stream');
    res.setHeader('Content-Length', String(SPEED_PROBE_BUFFER.length));
    res.status(200).send(SPEED_PROBE_BUFFER);
  });

  // Pure-Node ZIP builder for Official Windows Desktop Edition package
  const crc32Table = (() => {
    const tbl = new Uint32Array(256);
    for (let i = 0; i < 256; i++) {
      let c = i;
      for (let k = 0; k < 8; k++) {
        c = c & 1 ? 0xedb88320 ^ (c >>> 1) : c >>> 1;
      }
      tbl[i] = c >>> 0;
    }
    return tbl;
  })();

  const calcCrc32 = (buf: Buffer): number => {
    let crc = 0xffffffff;
    for (let i = 0; i < buf.length; i++) {
      crc = crc32Table[(crc ^ buf[i]) & 0xff] ^ (crc >>> 8);
    }
    return (crc ^ 0xffffffff) >>> 0;
  };

  const ALREADY_COMPRESSED_EXTS = new Set([
    '.png',
    '.jpg',
    '.jpeg',
    '.webp',
    '.gif',
    '.ico',
    '.woff2',
    '.zip',
    '.mp4',
  ]);

  const buildZipArchive = (entries: { name: string; data: Buffer }[]): Buffer => {
    const localParts: Buffer[] = [];
    const centralParts: Buffer[] = [];
    let offset = 0;

    for (const entry of entries) {
      const normalizedName = entry.name.replace(/\\/g, '/');
      const nameBuf = Buffer.from(normalizedName, 'utf8');
      const crc = calcCrc32(entry.data);
      const ext = path.extname(normalizedName).toLowerCase();
      const shouldStore = ALREADY_COMPRESSED_EXTS.has(ext) || entry.data.length < 64;
      const compressed = shouldStore
        ? entry.data
        : zlib.deflateRawSync(entry.data, { level: 6 });
      const method = shouldStore ? 0 : 8;

      const localHeader = Buffer.alloc(30);
      localHeader.writeUInt32LE(0x04034b50, 0);
      localHeader.writeUInt16LE(20, 4);
      localHeader.writeUInt16LE(0x0800, 6);
      localHeader.writeUInt16LE(method, 8);
      localHeader.writeUInt16LE(0, 10);
      localHeader.writeUInt16LE(0, 12);
      localHeader.writeUInt32LE(crc, 14);
      localHeader.writeUInt32LE(compressed.length, 18);
      localHeader.writeUInt32LE(entry.data.length, 22);
      localHeader.writeUInt16LE(nameBuf.length, 26);
      localHeader.writeUInt16LE(0, 28);

      localParts.push(localHeader, nameBuf, compressed);

      const centralHeader = Buffer.alloc(46);
      centralHeader.writeUInt32LE(0x02014b50, 0);
      centralHeader.writeUInt16LE(20, 4);
      centralHeader.writeUInt16LE(20, 6);
      centralHeader.writeUInt16LE(0x0800, 8);
      centralHeader.writeUInt16LE(method, 10);
      centralHeader.writeUInt16LE(0, 12);
      centralHeader.writeUInt16LE(0, 14);
      centralHeader.writeUInt32LE(crc, 16);
      centralHeader.writeUInt32LE(compressed.length, 20);
      centralHeader.writeUInt32LE(entry.data.length, 24);
      centralHeader.writeUInt16LE(nameBuf.length, 28);
      centralHeader.writeUInt16LE(0, 30);
      centralHeader.writeUInt16LE(0, 32);
      centralHeader.writeUInt16LE(0, 34);
      centralHeader.writeUInt16LE(0, 36);
      centralHeader.writeUInt32LE(0, 38);
      centralHeader.writeUInt32LE(offset, 42);

      centralParts.push(centralHeader, nameBuf);
      offset += localHeader.length + nameBuf.length + compressed.length;
    }

    const centralDirBuf = Buffer.concat(centralParts);
    const eocd = Buffer.alloc(22);
    eocd.writeUInt32LE(0x06054b50, 0);
    eocd.writeUInt16LE(0, 4);
    eocd.writeUInt16LE(0, 6);
    eocd.writeUInt16LE(entries.length, 8);
    eocd.writeUInt16LE(entries.length, 10);
    eocd.writeUInt32LE(centralDirBuf.length, 12);
    eocd.writeUInt32LE(offset, 16);
    eocd.writeUInt16LE(0, 20);

    return Buffer.concat([...localParts, centralDirBuf, eocd]);
  };

  let cachedWindowsPkg: { key: string; buffer: Buffer } | null = null;

  app.get('/api/desktop/windows-package', (_req: Request, res: Response) => {
    try {
      const rootDir = process.cwd();
      const desktopDir = path.join(rootDir, 'desktop', 'windows');
      if (!fs.existsSync(desktopDir)) {
        res.status(404).json({ error: 'Windows Desktop package files not found.' });
        return;
      }

      const distPath = path.join(rootDir, 'dist');
      const distServerPath = path.join(rootDir, 'dist-server');
      const distIndexPath = path.join(distPath, 'index.html');
      const serverMjsPath = path.join(distServerPath, 'server.mjs');
      const hasPrebuiltBundle =
        fs.existsSync(distIndexPath) && fs.existsSync(serverMjsPath);

      const wizardStat = fs.existsSync(path.join(desktopDir, 'Setup-Wizard.ps1'))
        ? fs.statSync(path.join(desktopDir, 'Setup-Wizard.ps1')).mtimeMs
        : 0;
      const pkgStat = fs.existsSync(path.join(desktopDir, 'package.json'))
        ? fs.statSync(path.join(desktopDir, 'package.json')).mtimeMs
        : 0;
      const nshStat = fs.existsSync(path.join(desktopDir, 'installer.nsh'))
        ? fs.statSync(path.join(desktopDir, 'installer.nsh')).mtimeMs
        : 0;
      const distStat = fs.existsSync(distIndexPath)
        ? fs.statSync(distIndexPath).mtimeMs
        : 0;
      const serverMjsStat = fs.existsSync(serverMjsPath)
        ? fs.statSync(serverMjsPath).mtimeMs
        : 0;
      const cacheKey = `${hasPrebuiltBundle}:${wizardStat}:${pkgStat}:${nshStat}:${distStat}:${serverMjsStat}`;

      let zipBuffer: Buffer;
      if (cachedWindowsPkg && cachedWindowsPkg.key === cacheKey) {
        zipBuffer = cachedWindowsPkg.buffer;
      } else {
        const zipEntries: { name: string; data: Buffer }[] = [];
        const prefix = 'VORTEX-8K-Windows';

        // 1. Add Electron & Windows launcher/setup files at package root
        for (const fname of fs.readdirSync(desktopDir)) {
          const full = path.join(desktopDir, fname);
          if (fs.statSync(full).isFile()) {
            zipEntries.push({ name: `${prefix}/${fname}`, data: fs.readFileSync(full) });
          }
        }

        // 2. Add app runtime under ./app (skip redundant src/ when dist + dist-server are prebuilt)
        const rootFiles = hasPrebuiltBundle
          ? ['package.json', 'index.html', 'metadata.json']
          : [
              'package.json',
              'server.ts',
              'tsconfig.json',
              'vite.config.ts',
              'index.html',
              'metadata.json',
            ];
        for (const rf of rootFiles) {
          const full = path.join(rootDir, rf);
          if (fs.existsSync(full) && fs.statSync(full).isFile()) {
            zipEntries.push({ name: `${prefix}/app/${rf}`, data: fs.readFileSync(full) });
          }
        }

        const SKIP_DIRS = new Set(['node_modules', '.git', 'release-win', 'aistudio']);
        const addDirRecursive = (srcDir: string, zipBase: string) => {
          if (!fs.existsSync(srcDir)) return;
          for (const item of fs.readdirSync(srcDir, { withFileTypes: true })) {
            if (SKIP_DIRS.has(item.name)) {
              continue;
            }
            const fullPath = path.join(srcDir, item.name);
            const nextZip = `${zipBase}/${item.name}`;
            if (item.isDirectory()) {
              addDirRecursive(fullPath, nextZip);
            } else if (item.isFile()) {
              zipEntries.push({ name: nextZip, data: fs.readFileSync(fullPath) });
            }
          }
        };

        if (!hasPrebuiltBundle) {
          addDirRecursive(path.join(rootDir, 'src'), `${prefix}/app/src`);
          addDirRecursive(path.join(rootDir, 'public'), `${prefix}/app/public`);
        }
        if (fs.existsSync(distPath)) {
          addDirRecursive(distPath, `${prefix}/app/dist`);
        }
        if (fs.existsSync(distServerPath)) {
          addDirRecursive(distServerPath, `${prefix}/app/dist-server`);
        }

        // Explicitly include active MOVIES & SERIES card artworks while keeping temporary screenshots excluded
        const activeArtworks = [
          'Montage_cin_ma_dor__sous_les_projecteurs_84739dc2.png',
          'Montage_cin_ma_dor__sous_les_projecteurs_84739dc2.webp',
          'Affiche_cin_matographique_des_s_ries_TV_ed066d68.png',
          'Affiche_cin_matographique_des_s_ries_TV_ed066d68.webp',
        ];
        for (const fileName of activeArtworks) {
          const rel = path.join('assets', 'aistudio', fileName);
          if (!hasPrebuiltBundle) {
            const publicArtwork = path.join(rootDir, 'public', rel);
            if (fs.existsSync(publicArtwork) && fs.statSync(publicArtwork).isFile()) {
              zipEntries.push({
                name: `${prefix}/app/public/assets/aistudio/${fileName}`,
                data: fs.readFileSync(publicArtwork),
              });
            }
          }
          const distArtwork = path.join(rootDir, 'dist', rel);
          if (fs.existsSync(distArtwork) && fs.statSync(distArtwork).isFile()) {
            zipEntries.push({
              name: `${prefix}/app/dist/assets/aistudio/${fileName}`,
              data: fs.readFileSync(distArtwork),
            });
          }
        }

        zipBuffer = buildZipArchive(zipEntries);
        cachedWindowsPkg = { key: cacheKey, buffer: zipBuffer };
      }

      res.setHeader('Content-Type', 'application/zip');
      res.setHeader(
        'Content-Disposition',
        'attachment; filename="VORTEX-8K-Windows-Setup.zip"'
      );
      res.setHeader('Content-Length', String(zipBuffer.length));
      res.setHeader('Cache-Control', 'no-store');
      res.status(200).send(zipBuffer);
    } catch (err: any) {
      res.status(500).json({ error: err?.message || 'Failed to build Windows package.' });
    }
  });

  // Downloadable Android & Android TV (Leanback) WebView APK Starter Kit (.zip)
  app.get('/api/desktop/android-apk-kit', (req: Request, res: Response) => {
    try {
      const rootDir = process.cwd();
      const rawOrigin = String(req.query.origin || '').trim();
      const targetAppUrl = /^https?:\/\//i.test(rawOrigin)
        ? rawOrigin.replace(/\/+$/, '')
        : 'https://ais-pre-vhpl3c3ngejgkgncovarim-45434756381.europe-west1.run.app';

      const prefix = 'VORTEX-8K-Android-TV-APK-Kit';
      const zipEntries: { name: string; data: Buffer }[] = [];
      const pushText = (rel: string, content: string) => {
        zipEntries.push({ name: `${prefix}/${rel}`, data: Buffer.from(content, 'utf8') });
      };

      pushText(
        'README-ANDROID-TV.txt',
        `VORTEX 8K — Android & Android TV (.apk) Builder Kit
==================================================
App URL configured: ${targetAppUrl}

How to generate VORTEX-8K-TV.apk (2 easy ways):
1) Local build with Android Studio:
   - Open this folder in Android Studio (Giraffe / Koala or newer)
   - Click Build -> Build Bundle(s) / APK(s) -> Build APK(s)
   - Output APK: app/build/outputs/apk/release/app-release.apk
2) Free Automatic Cloud Build via GitHub Actions:
   - Push this folder to a GitHub repository
   - Open the "Actions" tab and run "Build VORTEX 8K Android APK"
   - Download the generated .apk artifact, upload it to any file host (or GitHub Releases),
     and create a short numeric code on https://go.aftvnews.com for Downloader by AFTVnews!
`
      );

      pushText(
        'settings.gradle.kts',
        `pluginManagement {
    repositories {
        google()
        mavenCentral()
        gradlePluginPortal()
    }
}
dependencyResolutionManagement {
    repositoriesMode.set(RepositoriesMode.FAIL_ON_PROJECT_REPOS)
    repositories {
        google()
        mavenCentral()
    }
}
rootProject.name = "VORTEX8K"
include(":app")
`
      );

      pushText(
        'build.gradle.kts',
        `plugins {
    id("com.android.application") version "8.5.2" apply false
    id("org.jetbrains.kotlin.android") version "1.9.24" apply false
}
`
      );

      pushText(
        'app/build.gradle.kts',
        `plugins {
    id("com.android.application")
    id("org.jetbrains.kotlin.android")
}

android {
    namespace = "com.vortex8k.iptv"
    compileSdk = 34

    defaultConfig {
        applicationId = "com.vortex8k.iptv"
        minSdk = 23
        targetSdk = 34
        versionCode = 250
        versionName = "2.5.0"
        buildConfigField("String", "APP_URL", "\\"${targetAppUrl}\\"")
    }

    buildFeatures {
        buildConfig = true
    }

    buildTypes {
        release {
            isMinifyEnabled = false
        }
    }

    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_17
        targetCompatibility = JavaVersion.VERSION_17
    }
    kotlinOptions {
        jvmTarget = "17"
    }
}

dependencies {
    implementation("androidx.appcompat:appcompat:1.7.0")
}
`
      );

      pushText(
        'app/src/main/AndroidManifest.xml',
        `<?xml version="1.0" encoding="utf-8"?>
<manifest xmlns:android="http://schemas.android.com/apk/res/android">
    <uses-permission android:name="android.permission.INTERNET" />
    <uses-permission android:name="android.permission.ACCESS_NETWORK_STATE" />
    <uses-feature android:name="android.software.leanback" android:required="false" />
    <uses-feature android:name="android.hardware.touchscreen" android:required="false" />

    <application
        android:allowBackup="true"
        android:icon="@mipmap/ic_launcher"
        android:banner="@mipmap/ic_launcher"
        android:label="VORTEX 8K"
        android:theme="@style/Theme.AppCompat.NoActionBar"
        android:usesHardwareAccelerated="true"
        android:usesCleartextTraffic="true">
        <activity
            android:name=".MainActivity"
            android:exported="true"
            android:configChanges="orientation|screenSize|keyboardHidden|smallestScreenSize|screenLayout"
            android:launchMode="singleTask">
            <intent-filter>
                <action android:name="android.intent.action.MAIN" />
                <category android:name="android.intent.category.LAUNCHER" />
                <category android:name="android.intent.category.LEANBACK_LAUNCHER" />
            </intent-filter>
        </activity>
    </application>
</manifest>
`
      );

      pushText(
        'app/src/main/java/com/vortex8k/iptv/MainActivity.kt',
        `package com.vortex8k.iptv

import android.annotation.SuppressLint
import android.graphics.Color
import android.os.Bundle
import android.view.KeyEvent
import android.view.View
import android.view.WindowManager
import android.webkit.WebChromeClient
import android.webkit.WebSettings
import android.webkit.WebView
import android.webkit.WebViewClient
import androidx.appcompat.app.AppCompatActivity

class MainActivity : AppCompatActivity() {
    private lateinit var webView: WebView

    @SuppressLint("SetJavaScriptEnabled")
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        window.addFlags(WindowManager.LayoutParams.FLAG_KEEP_SCREEN_ON)
        window.decorView.systemUiVisibility = (
            View.SYSTEM_UI_FLAG_FULLSCREEN or
            View.SYSTEM_UI_FLAG_HIDE_NAVIGATION or
            View.SYSTEM_UI_FLAG_IMMERSIVE_STICKY
        )

        webView = WebView(this)
        webView.setBackgroundColor(Color.parseColor("#03091B"))
        webView.settings.apply {
            javaScriptEnabled = true
            domStorageEnabled = true
            mediaPlaybackRequiresUserGesture = false
            mixedContentMode = WebSettings.MIXED_CONTENT_ALWAYS_ALLOW
            useWideViewPort = true
            loadWithOverviewMode = true
        }
        webView.webChromeClient = WebChromeClient()
        webView.webViewClient = WebViewClient()
        setContentView(webView)
        webView.loadUrl(BuildConfig.APP_URL)
    }

    override fun onKeyDown(keyCode: Int, event: KeyEvent?): Boolean {
        if (keyCode == KeyEvent.KEYCODE_BACK && webView.canGoBack()) {
            webView.goBack()
            return true
        }
        return super.onKeyDown(keyCode, event)
    }
}
`
      );

      pushText(
        '.github/workflows/build-apk.yml',
        `name: Build VORTEX 8K Android APK
on: [workflow_dispatch, push]
jobs:
  build:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-java@v4
        with:
          distribution: temurin
          java-version: 17
      - name: Setup Gradle
        uses: gradle/actions/setup-gradle@v4
        with:
          gradle-version: 8.7
      - name: Build Debug & Release APK
        run: gradle assembleDebug assembleRelease
      - uses: actions/upload-artifact@v4
        with:
          name: VORTEX-8K-Android-TV-APK
          path: app/build/outputs/apk/**/*.apk
`
      );

      const iconSrc192 = path.join(rootDir, 'public', 'pwa-192x192.png');
      const iconSrc512 = path.join(rootDir, 'public', 'pwa-512x512.png');
      if (fs.existsSync(iconSrc192)) {
        zipEntries.push({
          name: `${prefix}/app/src/main/res/mipmap-xxhdpi/ic_launcher.png`,
          data: fs.readFileSync(iconSrc192),
        });
      }
      if (fs.existsSync(iconSrc512)) {
        zipEntries.push({
          name: `${prefix}/app/src/main/res/mipmap-xxxhdpi/ic_launcher.png`,
          data: fs.readFileSync(iconSrc512),
        });
      }

      const zipBuffer = buildZipArchive(zipEntries);
      res.setHeader('Content-Type', 'application/zip');
      res.setHeader(
        'Content-Disposition',
        'attachment; filename="VORTEX-8K-Android-TV-APK-Kit.zip"'
      );
      res.setHeader('Content-Length', String(zipBuffer.length));
      res.setHeader('Cache-Control', 'no-store');
      res.status(200).send(zipBuffer);
    } catch (err: any) {
      res.status(500).json({ error: err?.message || 'Failed to build Android APK kit.' });
    }
  });

  // Complete Full-Stack Ready-to-Deploy Source + Build ZIP Export
  app.get('/api/export/full-source', (_req: Request, res: Response) => {
    try {
      const rootDir = process.cwd();
      const prefix = 'VORTEX-8K-Full-Release';
      const zipEntries: { name: string; data: Buffer }[] = [];

      const rootFiles = [
        'package.json',
        'server.ts',
        'index.html',
        'vite.config.ts',
        'tsconfig.json',
        'metadata.json',
        '.env.example',
        '.gitignore',
        'favicon.ico',
      ];

      for (const rf of rootFiles) {
        const full = path.join(rootDir, rf);
        if (fs.existsSync(full) && fs.statSync(full).isFile()) {
          zipEntries.push({ name: `${prefix}/${rf}`, data: fs.readFileSync(full) });
        }
      }

      const SKIP_DIRS = new Set(['node_modules', '.git', '.aistudio', 'release-win', 'aistudio', 'dist-server']);
      const SKIP_FILES = new Set(['.env', '.env.local', '.env.production']);

      const addDirRecursive = (srcDir: string, zipBase: string) => {
        if (!fs.existsSync(srcDir)) return;
        for (const item of fs.readdirSync(srcDir, { withFileTypes: true })) {
          if (item.isDirectory()) {
            if (SKIP_DIRS.has(item.name)) continue;
            addDirRecursive(path.join(srcDir, item.name), `${zipBase}/${item.name}`);
          } else if (item.isFile()) {
            if (SKIP_FILES.has(item.name)) continue;
            zipEntries.push({
              name: `${zipBase}/${item.name}`,
              data: fs.readFileSync(path.join(srcDir, item.name)),
            });
          }
        }
      };

      addDirRecursive(path.join(rootDir, 'src'), `${prefix}/src`);
      addDirRecursive(path.join(rootDir, 'public'), `${prefix}/public`);
      addDirRecursive(path.join(rootDir, 'desktop'), `${prefix}/desktop`);
      addDirRecursive(path.join(rootDir, '.github'), `${prefix}/.github`);

      // Explicitly include active UI artwork stored under public/assets/aistudio
      // (dist/ is rebuilt cleanly by GitHub Actions / npm run build, keeping the ZIP well below 32MB)
      const activeArtworks = [
        'Montage_cin_ma_dor__sous_les_projecteurs_84739dc2.png',
        'Montage_cin_ma_dor__sous_les_projecteurs_84739dc2.webp',
        'Affiche_cin_matographique_des_s_ries_TV_ed066d68.png',
        'Affiche_cin_matographique_des_s_ries_TV_ed066d68.webp',
      ];
      for (const fileName of activeArtworks) {
        const rel = path.join('assets', 'aistudio', fileName);
        const publicArtwork = path.join(rootDir, 'public', rel);
        if (fs.existsSync(publicArtwork) && fs.statSync(publicArtwork).isFile()) {
          zipEntries.push({
            name: `${prefix}/public/assets/aistudio/${fileName}`,
            data: fs.readFileSync(publicArtwork),
          });
        }
      }

      const dockerfile = [
        'FROM node:22-slim',
        'RUN apt-get update && apt-get install -y ffmpeg && rm -rf /var/lib/apt/lists/*',
        'WORKDIR /app',
        'COPY package.json ./',
        'RUN npm install',
        'COPY . .',
        'RUN npm run build',
        'ENV NODE_ENV=production',
        'ENV PORT=3000',
        'EXPOSE 3000',
        'CMD ["npx", "tsx", "server.ts"]',
        '',
      ].join('\n');
      zipEntries.push({ name: `${prefix}/Dockerfile`, data: Buffer.from(dockerfile, 'utf8') });

      const deployGuide = [
        'VORTEX 8K — Complete Ready-to-Deploy & Windows Setup.exe Package',
        '================================================================',
        '',
        '1) Build Windows Setup.exe automatically on GitHub (Recommended):',
        '   a) Extract this ZIP and upload all files (including .github/) to a GitHub repository.',
        '   b) Open the "Actions" tab in GitHub -> select "Build Windows Setup.exe (VORTEX 8K)" -> click "Run workflow".',
        '   c) Download "VORTEX-8K-Windows-Setup-EXE" from Artifacts when finished (contains Setup.exe & Portable.exe).',
        '',
        '2) Local / VPS (Node.js 20+ & FFmpeg recommended):',
        '   npm install',
        '   npm run build',
        '   NODE_ENV=production PORT=3000 npx tsx server.ts',
        '',
        '3) Docker / Coolify / Railway / Render / Cloud Run:',
        '   docker build -t vortex-8k .',
        '   docker run -p 3000:3000 vortex-8k',
        '',
        '4) Environment Variables (optional, see .env.example):',
        '   PORT=3000',
        '   NODE_ENV=production',
        '',
      ].join('\n');
      zipEntries.push({ name: `${prefix}/DEPLOY-GUIDE.txt`, data: Buffer.from(deployGuide, 'utf8') });

      const zipBuffer = buildZipArchive(zipEntries);
      res.setHeader('Content-Type', 'application/zip');
      res.setHeader(
        'Content-Disposition',
        'attachment; filename="VORTEX-8K-Full-Release.zip"'
      );
      res.setHeader('Content-Length', String(zipBuffer.length));
      res.setHeader('Cache-Control', 'no-store');
      res.status(200).send(zipBuffer);
    } catch (err: any) {
      res.status(500).json({ error: err?.message || 'Failed to build full source archive.' });
    }
  });

  // Ensure unknown /api/* routes & middleware errors always return JSON instead of SPA index.html
  app.use('/api', (_req: Request, res: Response) => {
    res.status(404).json({ error: 'API endpoint not found' });
  });
  app.use('/api', (err: any, _req: Request, res: Response, _next: any) => {
    if (res.headersSent) return;
    res.status(err?.status || 500).json({
      error: err?.message || 'Unexpected API server error',
    });
  });

  const httpServer = http.createServer(app);

  // Vite dev middleware or static production files
  const distDir = path.resolve(process.cwd(), 'dist');
  const hasVitePkg = fs.existsSync(path.resolve(process.cwd(), 'node_modules', 'vite'));
  const isProd =
    (process.env.NODE_ENV === 'production' || !hasVitePkg) &&
    fs.existsSync(path.join(distDir, 'index.html'));

  if (!isProd) {
    const { createServer: createViteServer } = await import('vite');
    const vite = await createViteServer({
      server: {
        allowedHosts: true,
        middlewareMode: true,
        ws: { server: httpServer },
        hmr: process.env.DISABLE_HMR !== 'true',
      },
      appType: 'spa',
    });
    app.use(vite.middlewares);
  } else {
    app.use(
      express.static(distDir, {
        setHeaders: (staticRes, filePath) => {
          if (filePath.endsWith('.html') || filePath.endsWith('sw.js')) {
            staticRes.setHeader('Cache-Control', 'no-cache, no-store, must-revalidate');
          }
        },
      })
    );
    app.get('*', (_req: Request, res: Response) => {
      res.setHeader('Cache-Control', 'no-cache, no-store, must-revalidate');
      res.sendFile(path.join(distDir, 'index.html'));
    });
  }

  httpServer.listen(PORT, HOST, () => {
    console.log(`VORTEX 8K server running on http://${HOST}:${PORT}`);
  });
}

startServer();
