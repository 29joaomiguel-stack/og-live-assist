// Live Assist OG — servidor: serve o painel e faz a ponte painel <-> extensão por WebSocket.
const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');
const PORT = process.env.PORT || 8080;
let TT = null; try { TT = require('tiktok-live-connector'); } catch (_) {}
// Comentário vale como nick quando é uma palavra só, 3–20 chars, letras/números/_ (formato de usuário do Roblox).
const NICK = /^(?!_)(?!.*__)[A-Za-z0-9_]{3,20}(?<!_)$/;
const STOP = new Set('oi,oii,ola,olá,eae,eai,salve,kkk,kkkk,rt,top,boa,bom,legal,nossa,sim,nao,não,vc,mano,ata,live,pix,quero,eu,me,dá,da,dar,robux,roblox,adm,pfv,pls,please,hello,hi,hey,lol,lmao,wow,amo,love,gg,ok,okay,tmj,fala,bora,vai,uau,show,toppp,linda,lindo,gato,gata,primeiro,first'.split(','));
const isNick = (t) => NICK.test(t) && !/^\d+$/.test(t) && !STOP.has(t.toLowerCase());
const html = () => {
  for (const p of [path.join(__dirname, 'index.html'), path.join(__dirname, 'public', 'index.html')]) { try { return fs.readFileSync(p); } catch (_) {} }
  throw new Error('sem index');
};

const server = http.createServer((req, res) => {
  if (req.url === '/health') { res.end('ok'); return; }
  let b; try { b = html(); } catch (e) { res.writeHead(500); return res.end('index.html nao encontrado: envie o arquivo index.html ao lado do server.js'); }
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' }); res.end(b);
});
const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 8 * 1024 });

const exts = new Map();    // code -> { ws, secret }
const links = new Map();   // code -> Set<panel ws>
const send = (w, o) => { try { if (w && w.readyState === 1) w.send(JSON.stringify(o)); } catch (_) {} };
const CODE = /^[A-Z0-9]{8}$/, SECRET = /^[A-Za-z0-9_-]{24,64}$/;

wss.on('connection', (ws, req) => {
  const q = new URL(req.url, 'http://x').searchParams, role = q.get('role');
  ws.alive = true; ws.on('pong', () => (ws.alive = true));

  if (role === 'ext') {
    const code = (q.get('code') || '').toUpperCase(), s = q.get('s') || '';
    if (!CODE.test(code) || !SECRET.test(s)) return ws.close();
    const old = exts.get(code);
    if (old && old.secret !== s && old.ws.readyState === 1) return ws.close(); // código já pertence a outra instalação
    exts.set(code, { ws, secret: s }); ws.code = code;
    send(ws, { t: 'hello:ok' });
    if (links.get(code)?.size) send(ws, { t: 'paired' });
    ws.on('message', (d) => {
      let m; try { m = JSON.parse(d); } catch (_) { return; }
      if (m.t === 'ack') links.get(code)?.forEach((p) => send(p, { t: 'ack', name: String(m.name || '').slice(0, 30), info: String(m.info || '').slice(0, 80) }));
    });
    ws.on('close', () => { if (exts.get(code)?.ws === ws) exts.delete(code); links.get(code)?.forEach((p) => send(p, { t: 'unpaired' })); });
  } else if (role === 'panel') {
    ws.on('message', (d) => {
      let m; try { m = JSON.parse(d); } catch (_) { return; }
      if (m.t === 'pair') {
        const code = String(m.code || '').toUpperCase(), e = exts.get(code);
        if (!CODE.test(code) || !e || e.ws.readyState !== 1) return send(ws, { t: 'error', msg: 'Código não encontrado. Abra a extensão e confira.' });
        if (!links.has(code)) links.set(code, new Set());
        links.get(code).add(ws); ws.code = code;
        send(ws, { t: 'paired' }); send(e.ws, { t: 'paired' });
      } else if (m.t === 'cmd' && ws.code) {
        const e = exts.get(ws.code); if (!e) return send(ws, { t: 'unpaired' });
        const nick = String(m.data?.nick || '').slice(0, 30), amount = String(m.data?.amount || '').slice(0, 15);
        if (m.name === 'nick' || m.name === 'ping') send(e.ws, { t: 'cmd', name: m.name, data: { nick, amount } });
      }
    });
    // ── TikTok Live: lê o chat e devolve só os comentários que parecem nicks ──
    const seen = new Map(); // nick -> timestamp (evita repetir em 60s)
    const stopTT = () => { try { ws.tt && ws.tt.disconnect(); } catch (_) {} ws.tt = null; };
    ws.on('message', (d) => {
      let m; try { m = JSON.parse(d); } catch (_) { return; }
      if (m.t === 'tt:disconnect') { stopTT(); return send(ws, { t: 'tt:status', state: 'idle' }); }
      if (m.t !== 'tt:connect') return;
      const user = String(m.user || '').trim().replace(/^@/, '');
      if (!/^[A-Za-z0-9._]{2,24}$/.test(user)) return send(ws, { t: 'tt:status', state: 'error', msg: 'Usuário inválido.' });
      if (!TT) return send(ws, { t: 'tt:status', state: 'error', msg: 'Rode "npm install" no servidor (tiktok-live-connector).' });
      stopTT(); send(ws, { t: 'tt:status', state: 'connecting' });
      const Ctor = TT.WebcastPushConnection || TT.TikTokLiveConnection; // v1 ou v2 da biblioteca
      const c = new Ctor(user); ws.tt = c;
      c.on('chat', (ev) => {
        const t = String(ev.comment || '').trim();
        if (!isNick(t)) return;
        const now = Date.now(), last = seen.get(t.toLowerCase());
        if (last && now - last < 60000) return;
        seen.set(t.toLowerCase(), now);
        send(ws, { t: 'tt:nick', nick: t, from: String(ev.uniqueId || (ev.user && ev.user.uniqueId) || '').slice(0, 30) });
      });
      c.on('streamEnd', () => send(ws, { t: 'tt:status', state: 'offline', msg: 'A live terminou.' }));
      c.on('disconnected', () => { if (ws.tt === c) send(ws, { t: 'tt:status', state: 'offline' }); });
      c.connect().then(() => send(ws, { t: 'tt:status', state: 'live', msg: '@' + user })).catch((e) => {
        if (ws.tt === c) ws.tt = null;
        send(ws, { t: 'tt:status', state: 'error', msg: String((e && e.message) || e).includes('LIVE') ? 'Esse perfil não está em live agora.' : 'Não consegui conectar na live.' });
      });
    });
    ws.on('close', () => { stopTT(); if (ws.code) links.get(ws.code)?.delete(ws); });
  } else ws.close();
});
setInterval(() => wss.clients.forEach((w) => { if (!w.alive) return w.terminate(); w.alive = false; try { w.ping(); } catch (_) {} }), 25000);
process.on('uncaughtException', (e) => console.error('erro:', e && e.message));
process.on('unhandledRejection', (e) => console.error('erro:', e && e.message));
server.listen(PORT, '0.0.0.0', () => console.log('Live Assist OG em 0.0.0.0:' + PORT));
