// 뽈뽈 교실 실시간 서버 (Cloudflare Worker + Durable Object)
//
// The site talks to this server the way it used to talk to Firebase Realtime Database:
// a JSON tree under rooms/…, with set / get / transaction, live "value" and "children" listeners,
// and "remove this when I disconnect". Everything lives in memory in one Durable Object, so
// messages go straight from one student to the others without a database write in between.
// Only the small game records (rooms/mg-*-meta and rooms/mg-*-save) are saved to storage.
//
// Wire format (JSON). Client → server: a frame is an array of ops
//   ["s", id, path, value]            set (null removes)
//   ["x", id, path, expectJSON, val]  compare-and-set (transactions)
//   ["g", id, path]                   get once
//   ["sv", sid, path] / ["sc", sid, path] / ["u", sid]   value / children listener, unsubscribe
//   ["od", path] / ["oc", path]       remove on disconnect / cancel it
//   ["tm", id]                        server clock
// Server → client: a frame is an array of events
//   ["hi", boot, now]  ["ok", id]  ["er", id, code]  ["cf", id, current]  ["r", id, value]
//   ["v", sid, value]  ["ca"|"cc", sid, key, value]  ["cr", sid, key]  ["ce", sid]  ["tm", id, now]

import { DurableObject } from 'cloudflare:workers';

const ALLOWED_ORIGINS = [/^https:\/\/ssamtaek\.github\.io$/, /^http:\/\/(localhost|127\.0\.0\.1)(:\d+)?$/, /^null$/];
const WRITABLE = /^rooms\/[^/]{1,100}\/(u|b)\/[^/]{1,80}(\/[^/]{1,80})*$/;   // same rule as the old Firebase rules
const READABLE = /^rooms(\/[^/]{1,100})+$/;
const BAD_KEY = /[.#$\[\]]/;
const PERSIST = /^mg-.+-(meta|save)$/;          // rooms worth keeping when the server sleeps
const MAX_VALUE = 200 * 1024;

export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    if (url.pathname === '/') return new Response('뽈뽈 교실 서버 ok', { headers: { 'content-type': 'text/plain; charset=utf-8' } });
    if (url.pathname !== '/ws') return new Response('not found', { status: 404 });
    if (req.headers.get('Upgrade') !== 'websocket') return new Response('websocket only', { status: 426 });
    const origin = req.headers.get('Origin') || 'null';
    if (!ALLOWED_ORIGINS.some(r => r.test(origin))) return new Response('origin not allowed', { status: 403 });
    const space = (url.searchParams.get('space') || 'main').replace(/[^a-z0-9-]/gi, '').slice(0, 32) || 'main';
    const loc = ['apac', 'wnam', 'enam', 'weur', 'oc'].includes(url.searchParams.get('loc')) ? url.searchParams.get('loc') : 'apac';
    const stub = env.HUB.get(env.HUB.idFromName(space + (loc === 'apac' ? '' : '-' + loc)), { locationHint: loc });
    return stub.fetch(req);
  }
};

const split = (p) => p.split('/');
const clone = (v) => v === undefined ? null : JSON.parse(JSON.stringify(v));
// Firebase-like storage: no nulls inside objects, empty objects disappear
function tidy(v) {
  if (v === null || v === undefined) return undefined;
  if (Array.isArray(v)) { const a = v.map(tidy).map(x => x === undefined ? null : x); return a.length ? a : undefined; }
  if (typeof v === 'object') { const o = {}; let n = 0; for (const k of Object.keys(v)) { const t = tidy(v[k]); if (t !== undefined) { o[k] = t; n++; } } return n ? o : undefined; }
  if (typeof v === 'number' && !isFinite(v)) return undefined;
  return v;
}

export class Hub extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.tree = {};
    this.boot = Math.random().toString(36).slice(2, 10);
    this.socks = new Map();      // ws -> { subs: Map(sid -> {path, kind}), od: Set(path) }
    this.vSubs = new Map();      // path -> Set([ws, sid])
    this.cSubs = new Map();
    this.out = new Map();        // ws -> pending events
    this.dirty = new Set(); this.saveT = 0; this.seq = 0;
    this.ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair('ping', 'pong'));
    this.ctx.blockConcurrencyWhile(async () => {
      const saved = await this.ctx.storage.list({ prefix: 'r:' });
      const rooms = this.tree.rooms = {};
      for (const [k, v] of saved) rooms[k.slice(2)] = v;
      // woke up after sleeping (or after a code update): every open tab has to send its listeners again
      for (const ws of this.ctx.getWebSockets()) this.hello(ws);
    });
  }

  async fetch(req) {
    const pair = new WebSocketPair();
    this.ctx.acceptWebSocket(pair[1]);
    this.hello(pair[1]);
    return new Response(null, { status: 101, webSocket: pair[0] });
  }

  hello(ws) { this.sock(ws); this.emit(ws, ['hi', this.boot, Date.now()]); this.flush(); }
  sock(ws) { let s = this.socks.get(ws); if (!s) { s = { n: ++this.seq, subs: new Map(), od: new Set() }; this.socks.set(ws, s); } return s; }

  async webSocketMessage(ws, msg) {
    if (typeof msg !== 'string' || msg.length > 512 * 1024) return;
    let ops; try { ops = JSON.parse(msg); } catch (e) { return; }
    if (!Array.isArray(ops)) return;
    const s = this.sock(ws);
    for (const op of ops) { try { this.handle(ws, s, op); } catch (e) { /* one bad op never stops the rest */ } }
    this.flush();
  }
  async webSocketClose(ws) { this.drop(ws); this.flush(); }
  async webSocketError(ws) { this.drop(ws); this.flush(); }

  drop(ws) {
    const s = this.socks.get(ws); if (!s) return;
    for (const [sid, sub] of [...s.subs]) this.unsub(ws, sid, sub);
    this.socks.delete(ws); this.out.delete(ws);
    for (const p of s.od) this.write(p, null);
  }

  handle(ws, s, op) {
    if (!Array.isArray(op)) return;
    const [t, a, b, c, d] = op;
    switch (t) {
      case 's': {
        const err = this.check(b, c); if (err) return this.emit(ws, ['er', a, err]);
        this.write(b, c); return this.emit(ws, ['ok', a]);
      }
      case 'x': {
        const err = this.check(b, d); if (err) return this.emit(ws, ['er', a, err]);
        const cur = this.get(b);
        if (JSON.stringify(cur === undefined ? null : cur) !== c) return this.emit(ws, ['cf', a, clone(cur)]);
        this.write(b, d); return this.emit(ws, ['ok', a]);
      }
      case 'g': return this.emit(ws, ['r', a, READABLE.test(b) ? clone(this.get(b)) : null]);
      case 'sv': case 'sc': {
        if (typeof b !== 'string' || !READABLE.test(b) || s.subs.size > 400) return;
        const kind = t === 'sv' ? 'v' : 'c', map = kind === 'v' ? this.vSubs : this.cSubs;
        if (s.subs.has(a)) this.unsub(ws, a, s.subs.get(a));
        s.subs.set(a, { path: b, kind });
        let set = map.get(b); if (!set) map.set(b, set = new Map()); set.set(s.n + ':' + a, [ws, a]);
        if (kind === 'v') this.emit(ws, ['v', a, clone(this.get(b))]);
        else { const o = this.get(b); if (o && typeof o === 'object') for (const k of Object.keys(o)) this.emit(ws, ['ca', a, k, o[k]]); this.emit(ws, ['ce', a]); }
        return;
      }
      case 'u': { const sub = s.subs.get(a); if (sub) this.unsub(ws, a, sub); return; }
      case 'od': if (typeof a === 'string' && WRITABLE.test(a) && s.od.size < 200) s.od.add(a); return;
      case 'oc': s.od.delete(a); return;
      case 'tm': return this.emit(ws, ['tm', a, Date.now()]);
    }
  }
  unsub(ws, sid, sub) {
    const s = this.socks.get(ws); if (!s) return; s.subs.delete(sid);
    const map = sub.kind === 'v' ? this.vSubs : this.cSubs, set = map.get(sub.path);
    if (set) { set.delete(s.n + ':' + sid); if (!set.size) map.delete(sub.path); }
  }
  check(path, v) {
    if (typeof path !== 'string' || !WRITABLE.test(path) || split(path).some(k => BAD_KEY.test(k))) return 'PERMISSION_DENIED';
    if (v != null && JSON.stringify(v).length > MAX_VALUE) return 'TOO_BIG';
    return '';
  }

  get(path) { let o = this.tree; for (const k of split(path)) { if (o == null || typeof o !== 'object') return undefined; o = o[k]; } return o; }

  // write one path and tell everybody who listens above, at or below it
  write(path, value) {
    const v = tidy(value), parts = split(path);
    const before = [];                                      // children listeners above the path: did that child exist?
    for (let i = 1; i < parts.length; i++) {
      const A = parts.slice(0, i).join('/'); if (!this.cSubs.has(A)) continue;
      const key = parts[i]; before.push([A, key, this.get(A + '/' + key) !== undefined]);
    }
    const below = [];                                       // children listeners at or under the path: old children
    for (const S of this.cSubs.keys()) if (S === path || S.startsWith(path + '/')) {
      const o = this.get(S), m = new Map(); if (o && typeof o === 'object') for (const k of Object.keys(o)) m.set(k, JSON.stringify(o[k])); below.push([S, m]);
    }
    // apply
    let o = this.tree; const chain = [];
    for (let i = 0; i < parts.length - 1; i++) {
      const k = parts[i];
      if (o[k] == null || typeof o[k] !== 'object') { if (v === undefined) { o = null; break; } o[k] = {}; }
      chain.push([o, k]); o = o[k];
    }
    if (o) {
      const last = parts[parts.length - 1];
      if (v === undefined) delete o[last]; else o[last] = v;
      for (let i = chain.length - 1; i >= 0; i--) { const [p, k] = chain[i]; if (p[k] && typeof p[k] === 'object' && !Object.keys(p[k]).length) delete p[k]; else break; }
    }
    if (parts[0] === 'rooms' && parts[1] && PERSIST.test(parts[1])) { this.dirty.add(parts[1]); this.saveSoon(); }
    // tell listeners
    for (const [A, key, had] of before) {
      const now = this.get(A + '/' + key);
      const ev = now === undefined ? (had ? ['cr', key] : null) : [had ? 'cc' : 'ca', key, now];
      if (ev) for (const [ws, sid] of this.cSubs.get(A).values()) this.emit(ws, ev.length === 2 ? ['cr', sid, key] : [ev[0], sid, key, ev[2]]);
    }
    for (const [S, old] of below) {
      const subs = this.cSubs.get(S); if (!subs) continue;
      const o2 = this.get(S), seen = new Set();
      if (o2 && typeof o2 === 'object') for (const k of Object.keys(o2)) {
        seen.add(k); const js = JSON.stringify(o2[k]);
        if (!old.has(k)) for (const [ws, sid] of subs.values()) this.emit(ws, ['ca', sid, k, o2[k]]);
        else if (old.get(k) !== js) for (const [ws, sid] of subs.values()) this.emit(ws, ['cc', sid, k, o2[k]]);
      }
      for (const k of old.keys()) if (!seen.has(k)) for (const [ws, sid] of subs.values()) this.emit(ws, ['cr', sid, k]);
    }
    if (this.vSubs.size) {
      for (let i = 1; i <= parts.length; i++) { const A = parts.slice(0, i).join('/'), subs = this.vSubs.get(A); if (subs) { const val = clone(this.get(A)); for (const [ws, sid] of subs.values()) this.emit(ws, ['v', sid, val]); } }
      for (const [S, subs] of this.vSubs) if (S.startsWith(path + '/')) { const val = clone(this.get(S)); for (const [ws, sid] of subs.values()) this.emit(ws, ['v', sid, val]); }
    }
  }

  emit(ws, ev) { let q = this.out.get(ws); if (!q) this.out.set(ws, q = []); q.push(ev); }
  flush() {
    for (const [ws, q] of this.out) { if (!q.length) continue; try { ws.send(JSON.stringify(q)); } catch (e) {} }
    this.out.clear();
  }

  saveSoon() {
    if (this.saveT) return;
    this.saveT = setTimeout(async () => {
      this.saveT = 0; const rooms = [...this.dirty]; this.dirty.clear();
      const od = new Set(); for (const s of this.socks.values()) for (const p of s.od) od.add(p);
      for (const r of rooms) {
        let v = this.tree.rooms && this.tree.rooms[r];
        if (v !== undefined) {           // keep game records only: no outboxes, nothing that disappears on disconnect
          v = clone(v); delete v.b;
          for (const p of od) { const ps = split(p); if (ps[1] !== r) continue; let o = v; for (const k of ps.slice(2, -1)) { o = o && o[k]; } if (o && typeof o === 'object') delete o[ps[ps.length - 1]]; }
          v = tidy(v);
        }
        try { if (v === undefined) await this.ctx.storage.delete('r:' + r); else if (JSON.stringify(v).length < 120 * 1024) await this.ctx.storage.put('r:' + r, v); } catch (e) {}
      }
    }, 2000);
  }
}
