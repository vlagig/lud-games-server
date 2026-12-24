// Сервер связи ЛУД GAMES. Комната = один Durable Object, в ней создатель и до восьми гостей.
// Создатель:  /r/КОД?host=СЕКРЕТ   Гость: /r/КОД
// Создателю двоичные сообщения приходят с восемью знаками номера гостя впереди, и так же он их отправляет.
// Текстом идут служебные: «+номер» гость вошёл, «-номер» вышел (от создателя: отключить), ping/pong.
import { DurableObject } from 'cloudflare:workers';
const MAX_GUESTS = 8, MAX_BYTES = 1 << 20, OK = /^https:\/\/vlagig\.github\.io$|^http:\/\/(localhost|127\.0\.0\.1)(:\d+)?$|^file:\/\/$|^null$/;
const dec = new TextDecoder();

export default {
  async fetch(req, env) {
    const u = new URL(req.url), m = u.pathname.match(/^\/r\/([A-Z0-9]{5})$/);
    if (!m) return new Response('ЛУД GAMES: сервер связи работает', { status: u.pathname === '/' ? 200 : 404, headers: { 'content-type': 'text/plain; charset=utf-8', 'access-control-allow-origin': '*' } });
    if (req.headers.get('Upgrade') !== 'websocket') return new Response('websocket', { status: 426 });
    if (!OK.test(req.headers.get('Origin') || 'null')) return new Response('origin', { status: 403 });
    return env.ROOMS.get(env.ROOMS.idFromName(m[1])).fetch(req);
  },
};

export class GameRoom extends DurableObject {
  constructor(ctx, env) { super(ctx, env); ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair('ping', 'pong')); }
  host() { return this.ctx.getWebSockets('host').find(w => w.readyState === 1 && !w.deserializeAttachment()?.old); }
  async fetch(req) {
    const key = new URL(req.url).searchParams.get('host'), { 0: client, 1: ws } = new WebSocketPair(), h = this.host(), guests = this.ctx.getWebSockets('guest').filter(w => w.readyState === 1);
    const refuse = (code, why) => { ws.accept(); ws.close(code, why); return new Response(null, { status: 101, webSocket: client }); };
    if (key) {
      if (key.length > 64) return refuse(4400, 'key');
      if (h && h.deserializeAttachment().key !== key) return refuse(4409, 'taken');
      if (h) { h.serializeAttachment({ key, old: true }); h.close(4001, 'replaced'); }
      this.ctx.acceptWebSocket(ws, ['host']); ws.serializeAttachment({ key });
      guests.forEach(g => g.close(4002, 'host again')); // гости войдут заново
    } else {
      if (!h) return refuse(4404, 'no room'); if (guests.length >= MAX_GUESTS) return refuse(4403, 'full');
      const id = crypto.randomUUID().slice(0, 8); this.ctx.acceptWebSocket(ws, ['guest', id]); ws.serializeAttachment({ id }); h.send('+' + id);
    }
    return new Response(null, { status: 101, webSocket: client });
  }
  webSocketMessage(ws, m) {
    const a = ws.deserializeAttachment(), text = typeof m === 'string';
    if (a.old) return; if (text ? m.length > 32 : m.byteLength > MAX_BYTES) { ws.close(1009, 'big'); return; }
    if (a.key) {
      if (text) { if (m[0] === '-') this.ctx.getWebSockets(m.slice(1)).forEach(g => g.deserializeAttachment()?.id && g.close(4000, 'bye')); return; }
      if (m.byteLength < 9) return; const id = dec.decode(new Uint8Array(m, 0, 8)); for (const g of this.ctx.getWebSockets(id)) if (g.deserializeAttachment()?.id === id && g.readyState === 1) g.send(m.slice(8));
    } else if (!text) { const h = this.host(); if (!h) { ws.close(4404, 'no room'); return; } const b = new Uint8Array(m.byteLength + 8); b.set(new TextEncoder().encode(a.id)); b.set(new Uint8Array(m), 8); h.send(b); }
  }
  webSocketClose(ws, code) { this.gone(ws); try { ws.close(code === 1005 || code === 1006 ? 1000 : code); } catch { } }
  webSocketError(ws) { this.gone(ws); }
  gone(ws) {
    const a = ws.deserializeAttachment(); if (!a || a.old || a.done) return; ws.serializeAttachment({ ...a, done: true });
    if (a.key) this.ctx.getWebSockets('guest').forEach(g => g.close(4404, 'host left')); else this.host()?.send('-' + a.id);
  }
}
