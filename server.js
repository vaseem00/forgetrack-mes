// ForgeTrack live sync server.
// Speaks the small part of the Firebase Realtime Database REST API that the app uses:
//   GET  /rooms/<ROOM>.json                -> room snapshot (or null), with an ETag header
//   GET  /rooms/<ROOM>.json  (event-stream) -> server-sent events: "put" on every change
//   PUT  /rooms/<ROOM>.json  [If-Match]     -> save snapshot; 412 if the ETag is stale
// Also serves the app itself at "/". No dependencies.
'use strict';
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = Number(process.env.PORT) || 10000;
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, 'data');
const MAX_BODY = 20 * 1024 * 1024;
const NULL_ETAG = 'null_etag';
const ROOM_RE = /^[A-Za-z0-9_-]{1,64}$/;
const STARTED_AT = new Date().toISOString();

try { fs.mkdirSync(DATA_DIR, { recursive: true }); } catch (e) { /* read-only disk: memory only */ }

const rooms = new Map();       // room -> { json: string, etag: string }
const listeners = new Map();   // room -> Set<res>

function etagOf(json) { return crypto.createHash('sha1').update(json).digest('base64'); }
function fileOf(room) { return path.join(DATA_DIR, room + '.json'); }

function getRoom(room) {
  if (!rooms.has(room)) {
    let json = 'null';
    try { json = fs.readFileSync(fileOf(room), 'utf8'); JSON.parse(json); } catch (e) { json = 'null'; }
    rooms.set(room, { json, etag: json === 'null' ? NULL_ETAG : etagOf(json) });
  }
  return rooms.get(room);
}

function saveRoom(room, json) {
  const rec = { json, etag: json === 'null' ? NULL_ETAG : etagOf(json) };
  rooms.set(room, rec);
  const tmp = fileOf(room) + '.tmp';
  fs.writeFile(tmp, json, (err) => { if (!err) fs.rename(tmp, fileOf(room), () => {}); });
  const set = listeners.get(room);
  if (set) {
    const msg = 'event: put\ndata: {"path":"/","data":' + json + '}\n\n';
    for (const res of set) res.write(msg);
  }
  return rec;
}

function cors(res) {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, PUT, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, If-Match, X-Firebase-ETag, Cache-Control');
  res.setHeader('Access-Control-Expose-Headers', 'ETag');
  res.setHeader('Access-Control-Max-Age', '86400');
}

function send(res, status, body, headers = {}) {
  res.writeHead(status, Object.assign({ 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' }, headers));
  res.end(body);
}

const INDEX = path.join(__dirname, 'index.html');

const server = http.createServer((req, res) => {
  cors(res);
  const url = new URL(req.url, 'http://x');
  const p = url.pathname;

  if (req.method === 'OPTIONS') { res.writeHead(204); return res.end(); }
  if (p === '/healthz') return send(res, 200, JSON.stringify({ ok: true, dataDir: DATA_DIR, startedAt: STARTED_AT }));
  if (req.method === 'GET' && (p === '/' || p === '/index.html')) {
    return fs.readFile(INDEX, (err, buf) => {
      if (err) return send(res, 500, '{"error":"index missing"}');
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
      res.end(buf);
    });
  }

  const m = p.match(/^\/rooms\/([^/]+)\.json$/);
  if (!m) return send(res, 404, '{"error":"not found"}');
  const room = decodeURIComponent(m[1]);
  if (!ROOM_RE.test(room)) return send(res, 400, '{"error":"bad room code"}');

  if (req.method === 'GET') {
    const rec = getRoom(room);
    if ((req.headers.accept || '').includes('text/event-stream')) {
      res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache', Connection: 'keep-alive', 'X-Accel-Buffering': 'no' });
      res.write('retry: 3000\n\nevent: put\ndata: {"path":"/","data":' + rec.json + '}\n\n');
      if (!listeners.has(room)) listeners.set(room, new Set());
      listeners.get(room).add(res);
      const ping = setInterval(() => res.write('event: keep-alive\ndata: null\n\n'), 20000);
      req.on('close', () => { clearInterval(ping); const s = listeners.get(room); if (s) { s.delete(res); if (!s.size) listeners.delete(room); } });
      return;
    }
    return send(res, 200, rec.json, { ETag: rec.etag });
  }

  if (req.method === 'PUT') {
    const chunks = []; let size = 0; let aborted = false;
    req.on('data', (c) => { size += c.length; if (size > MAX_BODY) { aborted = true; send(res, 413, '{"error":"too large"}'); req.destroy(); } else chunks.push(c); });
    req.on('end', () => {
      if (aborted) return;
      let json;
      try { json = JSON.stringify(JSON.parse(Buffer.concat(chunks).toString('utf8'))); } catch (e) { return send(res, 400, '{"error":"invalid JSON"}'); }
      const cur = getRoom(room);
      const ifMatch = req.headers['if-match'];
      if (ifMatch && ifMatch !== cur.etag) return send(res, 412, cur.json, { ETag: cur.etag });
      const rec = saveRoom(room, json);
      send(res, 200, rec.json, { ETag: rec.etag });
    });
    return;
  }

  send(res, 405, '{"error":"method not allowed"}');
});

server.keepAliveTimeout = 65000;
server.listen(PORT, () => console.log('ForgeTrack sync listening on ' + PORT + ', data in ' + DATA_DIR));
