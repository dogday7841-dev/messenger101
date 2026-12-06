const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const DIR = process.env.DATA_DIR || __dirname;
const DB = path.join(DIR, 'data.json');
const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.svg': 'image/svg+xml', '.png': 'image/png', '.webmanifest': 'application/manifest+json', '.json': 'application/json' };
const KINDS = ['text', 'voice', 'circle', 'file', 'photo', 'geo', 'sticker', 'gif'];

const APP_VERSION = '0.2.1';
const UPDATE_URL = 'https://t.me/+iScJEQEkMmo2Nzli';
const UPDATE_NOTES = 'Английский @username, права владельца, фикс входа и аккуратная нижняя панель';
const OWNER_USERS = ['dimasik1', 'dogday7841', 'admin'];

const MONGO = process.env.MONGODB_URI;
let D = { users: {}, chats: {} };
let dirty = false, flushing = false, ready = false, client = null;
const col = {}, snap = new Map();
const touch = () => { dirty = true; };

async function load() {
  if (MONGO) {
    const { MongoClient } = require('mongodb');
    client = new MongoClient(MONGO, { serverSelectionTimeoutMS: 15000 });
    await client.connect();
    const db = client.db(process.env.MONGODB_DB || 'messenger');
    col.users = db.collection('users'); col.chats = db.collection('chats');
    for (const [name, key] of [['users', 'u:'], ['chats', 'c:']])
      for (const doc of await col[name].find().toArray()) { D[name][doc._id] = JSON.parse(doc.json); snap.set(key + doc._id, doc.json); }
    if (!Object.keys(D.users).length) {
      try { const f = JSON.parse(fs.readFileSync(DB, 'utf8')); D.users = f.users || {}; D.chats = f.chats || {}; touch(); console.log('data.json перенесён в MongoDB'); } catch {}
    }
  } else {
    try { D = JSON.parse(fs.readFileSync(DB, 'utf8')); } catch {}
    D.users = D.users || {}; D.chats = D.chats || {};
  }
  if (!D.chats.general) {
    let old = [];
    try { old = JSON.parse(fs.readFileSync(path.join(DIR, 'messages.json'), 'utf8')); } catch {}
    D.chats.general = { id: 'general', type: 'group', name: 'Общий чат', members: '*', pin: '',
      msgs: old.map(m => ({ id: String(m.id), from: m.name, k: 'text', t: m.text, ts: m.ts, rx: {} })) };
    touch();
  }
}

async function flush() {
  if (!dirty || flushing) return;
  dirty = false; flushing = true;
  try {
    if (client) {
      for (const [name, key] of [['users', 'u:'], ['chats', 'c:']]) {
        const ops = [], done = [];
        for (const [id, v] of Object.entries(D[name])) {
          const j = JSON.stringify(v);
          if (snap.get(key + id) !== j) { ops.push({ replaceOne: { filter: { _id: id }, replacement: { json: j }, upsert: true } }); done.push([key + id, j]); }
        }
        if (ops.length) { await col[name].bulkWrite(ops); done.forEach(([k, j]) => snap.set(k, j)); }
      }
    } else {
      await fs.promises.writeFile(DB + '.tmp', JSON.stringify(D));
      await fs.promises.rename(DB + '.tmp', DB);
    }
  } catch (e) { console.error('Ошибка сохранения:', e.message); dirty = true; }
  finally { flushing = false; }
}
setInterval(flush, 1500);
const shutdown = async () => { await flush(); process.exit(0); };
process.on('SIGTERM', shutdown); process.on('SIGINT', shutdown);

const hash = (p, salt) => crypto.scryptSync(p, salt, 32).toString('hex');
const membersOf = c => c.members === '*' ? Object.keys(D.users) : c.members;
const chatsOf = n => Object.values(D.chats).filter(c => c.members === '*' || c.members.includes(n));
const isOwner = n => {
  const u = D.users[n];
  if (!u) return false;
  if (u.role === 'owner' || u.settings?.role === 'owner') return true;
  const un = (u.settings?.username || n).toLowerCase();
  return OWNER_USERS.includes(n.toLowerCase()) || OWNER_USERS.includes(un) || Object.keys(D.users)[0] === n;
};
const userDisplay = n => {
  const s = D.users[n]?.settings || {};
  const full = [s.firstName, s.lastName].filter(Boolean).join(' ').trim();
  return full || n;
};
const userInfo = n => {
  const u = D.users[n];
  if (!u) return { name: n, username: n, displayName: n, role: 'user' };
  const s = u.settings || {};
  return {
    name: n,
    username: s.username || n,
    firstName: s.firstName || '',
    lastName: s.lastName || '',
    displayName: userDisplay(n),
    birthday: s.birthday || '',
    city: s.city || '',
    bio: s.bio || '',
    role: isOwner(n) ? 'owner' : 'user'
  };
};
const profilesMap = () => {
  const map = {};
  Object.keys(D.users).forEach(n => { map[n] = userInfo(n); });
  return map;
};
const cm = m => ({ ...m, rx: undefined, r: [...new Set(Object.values(m.rx || {}))] });
const readMap = c => {
  const r = {};
  membersOf(c).forEach(u => { const t = (D.users[u]?.read || {})[c.id]; if (t) r[u] = t; });
  return r;
};
const pub = (c, n) => ({ id: c.id, type: c.type, name: c.name, pin: c.pin || '', members: c.members === '*' ? null : c.members,
  msgs: c.msgs.slice(-200).map(cm), read: (D.users[n].read || {})[c.id] || 0, readBy: readMap(c) });
const socks = new Set();
const send = (ws, o) => ws.readyState === 1 && ws.send(JSON.stringify(o));
const sendTo = (n, o) => socks.forEach(w => w.user === n && send(w, o));
const toChat = (c, o) => membersOf(c).forEach(n => sendTo(n, o));
const online = () => [...new Set([...socks].map(w => w.user).filter(Boolean))];
const presence = () => socks.forEach(w => w.user && send(w, { type: 'presence', users: online() }));
const realName = q => {
  const low = String(q || '').trim().replace(/^@/, '').toLowerCase();
  if (!low) return null;
  return Object.keys(D.users).find(x => x.toLowerCase() === low || (D.users[x]?.settings?.username || '').toLowerCase() === low);
};

const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (url === '/health') { res.writeHead(200); return res.end('ok'); }
  if (url === '/version.json') {
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-cache' });
    return res.end(JSON.stringify({ version: APP_VERSION, url: UPDATE_URL, notes: UPDATE_NOTES }));
  }
  const file = url === '/' ? 'index.html' : path.basename(url);
  fs.readFile(path.join(__dirname, 'public', file), (err, data) => {
    if (err) { res.writeHead(404); return res.end('Not found'); }
    res.writeHead(200, { 'Content-Type': MIME[path.extname(file)] || 'application/octet-stream', 'Cache-Control': 'no-cache' });
    res.end(data);
  });
});

function auth(ws, m) {
  if (++ws.tries > 20) return ws.close();
  const fail = (text, token) => send(ws, { type: 'autherr', text, token });
  let name;
  if (m.token) {
    name = Object.keys(D.users).find(n => (D.users[n].tokens || []).includes(m.token));
    if (!name) return fail('Сессия истекла, войдите снова', true);
  } else {
    const rawN = String(m.name || '').trim().replace(/^@/, '');
    const p = String(m.pass || '');
    if (m.mode === 'register') {
      const n = rawN.toLowerCase();
      if (!/^[a-z0-9_.-]{3,20}$/.test(n)) return fail('Юзернейм: 3–20 символов, только английские буквы (a-z), цифры, _ . -');
      if (p.length < 6 || p.length > 100) return fail('Пароль должен быть от 6 символов');
      if (realName(n)) return fail('Этот @username уже занят');
      const salt = crypto.randomBytes(16).toString('hex');
      const firstName = String(m.firstName || rawN).trim().slice(0, 30);
      const role = isOwner(n) || Object.keys(D.users).length === 0 ? 'owner' : 'user';
      D.users[n] = { salt, hash: hash(p, salt), role, created: Date.now(), tokens: [], settings: { username: n, firstName, role }, folders: ['Все', 'Личные', 'Работа', 'Учёба'], cf: {}, read: {} };
      D.chats['saved:' + n] = { id: 'saved:' + n, type: 'saved', name: 'Избранное', members: [n], msgs: [], pin: '' };
      name = n;
    } else {
      name = realName(rawN);
      const u = name && D.users[name];
      if (!u || !crypto.timingSafeEqual(Buffer.from(hash(p, u.salt), 'hex'), Buffer.from(u.hash, 'hex'))) return fail('Неверный @username или пароль');
    }
  }
  const u = D.users[name];
  if (!u.settings) u.settings = {};
  if (!u.settings.username) u.settings.username = name;
  if (isOwner(name)) { u.role = 'owner'; u.settings.role = 'owner'; }
  const token = m.token || crypto.randomBytes(24).toString('hex');
  if (!m.token) u.tokens = [...(u.tokens || []).slice(-4), token];
  touch(); flush(); ws.user = name;
  send(ws, { type: 'authed', token, me: { name, role: u.role || 'user', settings: u.settings, folders: u.folders || ['Все'], cf: u.cf || {} }, profiles: profilesMap(), chats: chatsOf(name).map(c => pub(c, name)), online: online() });
  presence();
}

function act(ws, u, m) {
  const me = ws.user;
  const c = m.chat && D.chats[m.chat];
  const ok = c && (c.members === '*' || c.members.includes(me));
  switch (m.type) {
    case 'send': {
      if (!ok) return;
      const k = KINDS.includes(m.k) ? m.k : 'text';
      const t = String(m.t || '').trim().slice(0, 2000);
      if (k === 'text' && !t) return;
      const msg = { id: Date.now().toString(36) + crypto.randomBytes(3).toString('hex'), from: me, k, t, d: Math.min(+m.d || 0, 3600) || undefined,
        rep: m.rep ? String(m.rep).slice(0, 100) : undefined, ts: Date.now(), rx: {} };
      c.msgs.push(msg); if (c.msgs.length > 500) c.msgs = c.msgs.slice(-500);
      touch(); toChat(c, { type: 'msg', chat: c.id, msg: cm(msg) }); break;
    }
    case 'delmsg': {
      if (!ok) return;
      const idx = c.msgs.findIndex(x => x.id === m.id);
      if (idx === -1) return;
      if (c.msgs[idx].from !== me && !isOwner(me)) return send(ws, { type: 'toast', text: 'Удалять чужие сообщения может только владелец' });
      c.msgs.splice(idx, 1);
      touch(); toChat(c, { type: 'delmsg', chat: c.id, id: m.id }); break;
    }
    case 'react': {
      if (!ok) return;
      const msg = c.msgs.find(x => x.id === m.id); if (!msg) return;
      const e = String(m.e || '').slice(0, 8); msg.rx = msg.rx || {};
      if (msg.rx[me] === e) delete msg.rx[me]; else msg.rx[me] = e;
      touch(); toChat(c, { type: 'upd', chat: c.id, msg: cm(msg) }); break;
    }
    case 'pin': if (ok) { c.pin = String(m.text || '').slice(0, 200); touch(); toChat(c, { type: 'pin', chat: c.id, text: c.pin }); } break;
    case 'read': if (ok) { const ts = Date.now(); u.read = u.read || {}; u.read[c.id] = ts; touch(); toChat(c, { type: 'read', chat: c.id, user: me, ts }); } break;
    case 'typing': if (ok) membersOf(c).filter(n => n !== me).forEach(n => sendTo(n, { type: 'typing', chat: c.id, name: userDisplay(me) })); break;
    case 'find': {
      const q = String(m.q || '').replace(/^@/, '').toLowerCase().slice(0, 25); if (q.length < 2) return;
      const users = Object.keys(D.users).filter(n => {
        if (n === me) return false;
        const info = userInfo(n);
        return n.toLowerCase().includes(q) || info.username.toLowerCase().includes(q) || info.displayName.toLowerCase().includes(q);
      }).slice(0, 10).map(n => userInfo(n));
      send(ws, { type: 'found', users }); break;
    }
    case 'profile': {
      const target = realName(m.user);
      if (target) send(ws, { type: 'profile', profile: userInfo(target) });
      break;
    }
    case 'dm': {
      const w = realName(m.with); if (!w || w === me) return;
      const id = 'dm:' + [me, w].sort().join('|');
      if (!D.chats[id]) { D.chats[id] = { id, type: 'dm', name: '', members: [me, w], msgs: [], pin: '' }; touch(); }
      send(ws, { type: 'chat', open: true, chat: pub(D.chats[id], me), profiles: profilesMap() });
      sendTo(w, { type: 'chat', chat: pub(D.chats[id], w), profiles: profilesMap() }); break;
    }
    case 'group': {
      const name = String(m.name || '').trim().slice(0, 40); if (!name) return;
      const list = (Array.isArray(m.members) ? m.members : []).map(realName).filter(Boolean);
      const mem = [...new Set([me, ...list])];
      const id = 'g:' + crypto.randomBytes(5).toString('hex');
      D.chats[id] = { id, type: 'group', name, members: mem, msgs: [], pin: '' }; touch();
      mem.forEach(n => sendTo(n, { type: 'chat', open: n === me, chat: pub(D.chats[id], n), profiles: profilesMap() })); break;
    }
    case 'settings': {
      const s = m.settings || {}, out = {};
      if (['auto', 'light', 'dark'].includes(s.theme)) out.theme = s.theme;
      out.notify = !!s.notify; out.sound = s.sound !== false; out.enter = s.enter !== false;
      out.hideStories = !!s.hideStories;
      if (['s', 'm', 'l'].includes(s.fs)) out.fs = s.fs;
      out.bio = String(s.bio || '').slice(0, 80);
      out.firstName = String(s.firstName || '').trim().slice(0, 30);
      out.lastName = String(s.lastName || '').trim().slice(0, 30);
      out.birthday = String(s.birthday || '').trim().slice(0, 20);
      out.city = String(s.city || '').trim().slice(0, 40);
      const newUn = String(s.username || u.settings.username || me).trim().replace(/^@/, '').toLowerCase();
      if (/^[a-z0-9_.-]{3,20}$/.test(newUn)) {
        const owner = realName(newUn);
        if (!owner || owner === me) out.username = newUn;
        else { out.username = u.settings.username || me; send(ws, { type: 'toast', text: 'Этот @username уже занят' }); }
      } else {
        out.username = u.settings.username || me;
        send(ws, { type: 'toast', text: '@username только на английском (a-z, 0-9, _ . -)' });
      }
      if (isOwner(me)) out.role = 'owner';
      const gl = +s.glass; out.glass = Number.isFinite(gl) ? Math.max(0, Math.min(100, Math.round(gl))) : 30; out.anim = s.anim !== false;
      out.wall = ['classic','sunset','ocean','forest','lavender','peach','night','aurora','graphite','paper','custom'].includes(s.wall) ? s.wall : 'classic';
      const dm = +s.dim; out.dim = Number.isFinite(dm) ? Math.max(0, Math.min(70, Math.round(dm))) : 0; out.pattern = s.pattern !== false;
      u.settings = out;
      if (Array.isArray(m.folders)) {
        const f = [...new Set(m.folders.map(x => String(x).trim().slice(0, 20)).filter(Boolean))].slice(0, 20);
        u.folders = f.includes('Все') ? f : ['Все', ...f];
      }
      if (m.cf && typeof m.cf === 'object') {
        const cf = {}; for (const k of Object.keys(m.cf).slice(0, 500)) if (typeof m.cf[k] === 'string') cf[k] = m.cf[k].slice(0, 20);
        u.cf = cf;
      }
      touch(); flush();
      socks.forEach(w => w.user && send(w, { type: 'profile_upd', profile: userInfo(me) }));
      break;
    }
    case 'owner_panel': {
      if (!isOwner(me)) return;
      send(ws, { type: 'owner_panel', users: Object.keys(D.users).map(n => ({ ...userInfo(n), online: online().includes(n) })), chatsCount: Object.keys(D.chats).length });
      break;
    }
    case 'logout': u.tokens = (u.tokens || []).filter(t => t !== m.token); touch(); break;
  }
}

const wss = new WebSocketServer({ server, maxPayload: 20000 });
wss.on('connection', ws => {
  if (!ready) { ws.close(1013); return; }
  ws.alive = true; ws.tries = 0; socks.add(ws);
  ws.on('pong', () => { ws.alive = true; });
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (m.type === 'auth') return auth(ws, m);
    const u = ws.user && D.users[ws.user];
    if (!u) return send(ws, { type: 'autherr', text: 'Нужно войти', token: true });
    act(ws, u, m);
  });
  ws.on('close', () => { socks.delete(ws); if (ws.user) presence(); });
});
setInterval(() => wss.clients.forEach(ws => { if (!ws.alive) return ws.terminate(); ws.alive = false; ws.ping(); }), 25000);

server.listen(PORT, () => console.log(`Messenger: http://localhost:${PORT}`));
load().then(() => { ready = true; console.log(client ? 'База данных: MongoDB' : 'База данных: файл data.json'); })
  .catch(e => { console.error('Не удалось загрузить базу:', e.message); process.exit(1); });
