// Küp Dünya – çok sunuculu yapı (Aşama 2)
// İşçi sunucular koordinatöre kendini tanıtır ve 30 sn'de bir yük bildirir (oyuncu sayısı, RAM).
// Koordinatör numara verir ve durum sayfası gösterir: /cluster
// Roller otomatik: RENDER_EXTERNAL_URL == cluster.json'daki koordinatör ise "coord", başka bir Render adresiyse "worker",
// yerel çalışırken "solo" (hiçbir şey değişmez).
'use strict';
const http = require('http'), https = require('https'), fs = require('fs'), path = require('path'), crypto = require('crypto'), dns = require('dns');

let CFG = {};
try { CFG = JSON.parse(fs.readFileSync(path.join(__dirname, 'cluster.json'), 'utf8')); } catch (e) {}
const norm = u => String(u || '').trim().replace(/\/+$/, '').toLowerCase();
const COORD = norm(process.env.KUP_COORD || CFG.coordinator);
const SELF = norm(process.env.KUP_PUBLIC_URL || process.env.RENDER_EXTERNAL_URL);   // topluluk makinesinde Render dışı bir adres için KUP_PUBLIC_URL
const KEY = process.env.KUP_CLUSTER_KEY || '';   // doluysa işçiler bu anahtarı göndermek zorunda
const ROLE = !COORD || !SELF ? 'solo' : (SELF === COORD ? 'coord' : (process.env.KUP_COMMUNITY === '1' ? 'community' : 'worker'));
const HB_MS = 30000, STALE_MS = 100000, RAM_MB = +process.env.KUP_RAM_MB || 512;

const W = new Map();   // adres -> işçi kaydı (RAM'de; koordinatör uyuyup kalkarsa işçiler kendini yeniden bildirir)
let NEXT = 1;
const esc = s => String(s).replace(/[&<>"]/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));

/* ---------- Dağıtım: hangi dünya hangi makinede ---------- */
const DIR = new Map();   // dünya -> { url, t }
const MOVE_FARK = 10;    // boş dünya, ancak evi en boş makineden bu kadar oyuncu kalabalıksa taşınır
let H = null, STATS = null;   // server.js'in verdiği işlevler
const BUSY = new Map();  // aynı dünya için aynı anda tek karar

function nodes() {   // ayakta olan makineler (koordinatör dahil)
  const me = STATS(), l = [{ url: SELF, players: me.players, rooms: me.rooms, rss: me.rss, pend: 0 }];
  for (const w of W.values()) if (Date.now() - w.seen < STALE_MS) l.push(w);
  return l;
}
function best() {   // RAM'i dolmak üzere olanlar elenir, en az oyunculu seçilir
  const all = nodes(), ok = all.filter(n => n.rss < RAM_MB * 1048576 * .85);
  const score = n => n.players + (n.pend || 0) * 3 + n.rooms * .5;
  return (ok.length ? ok : all).sort((a, b) => score(a) - score(b) || a.rss - b.rss)[0];
}
function homeOf(h) {
  if (H.has(h)) return { url: SELF, live: H.online(h) };
  const e = DIR.get(h);
  if (e && CM.has(e.url)) return { url: e.url, live: (e.info && e.info.online) || 0, t: e.t, comm: 1 };   // topluluk makinesi (kapalıysa da orası: kopya açılmasın)
  const n = e && nodes().find(x => x.url === e.url);
  return n ? { url: n.url, live: (e.info && e.info.online) || 0, t: e.t } : null;
}
function place(h, url) {
  DIR.set(h, { url, t: Date.now(), info: (DIR.get(h) || {}).info });
  const w = W.get(url); if (w) w.pend = (w.pend || 0) + 1;
}
/* başka bir Küp makinesine anahtarlı istek */
function call(base, p, body, ms) {
  return new Promise((res, rej) => {
    const url = new URL(base + p);
    const r = (url.protocol === 'https:' ? https : http).request(url, { method: body ? 'POST' : 'GET', timeout: ms || 15000, headers: { 'x-kup-key': KEY } }, x => {
      const d = []; x.on('data', c => d.push(c));
      x.on('end', () => x.statusCode === 200 ? res(Buffer.concat(d).toString()) : rej(new Error(String(x.statusCode))));
      x.on('error', rej);
    });
    r.on('error', rej); r.on('timeout', () => r.destroy(new Error('zaman aşımı')));
    r.end(body ? JSON.stringify(body) : undefined);
  });
}
async function decide(h, claim) {
  const cur = homeOf(h);
  if (!claim) return cur ? cur.url : SELF;
  if (cur && cur.comm) return cur.url;
  const b = best();
  if (!cur) { place(h, b.url); return b.url; }
  const src = nodes().find(n => n.url === cur.url);
  // içinde oyuncu varsa ya da az önce atandıysa yerinde kalır
  if (cur.live || (cur.t && Date.now() - cur.t < 60000) || b.url === cur.url || src.players - b.players < MOVE_FARK) return cur.url;
  try { await call(b.url, '/cluster/pull', { host: h, from: cur.url }); place(h, b.url); return b.url; }
  catch (e) { return cur.url; }
}
function where(h, claim) {
  const k = h + (claim ? '+' : '');
  if (!BUSY.has(k)) BUSY.set(k, decide(h, claim).finally(() => BUSY.delete(k)));
  return BUSY.get(k);
}
const wsOf = url => url === SELF ? '' : url.replace(/^http/, 'ws') + '/ws';
const remote = h => { const e = DIR.get(h); return ROLE === 'coord' && e && e.info || null; };

/* ---------- Uyandırma: adresler cluster.json "workers" listesinden ve bildirim yapanlardan bilinir ---------- */
const BUSY_P = 40;   // bir makine bu kadar oyuncuda "dolu" sayılır
const KNOWN = new Set((Array.isArray(CFG.workers) ? CFG.workers : []).map(norm).filter(u => u && u !== COORD));
const KNOWN_FILE = path.join(process.env.DATA_DIR || __dirname, 'cluster-known.json');
try { for (const u of JSON.parse(fs.readFileSync(KNOWN_FILE, 'utf8'))) KNOWN.add(u); } catch (e) {}
const WAKING = new Set();

/* ---------- Adres listesi GitHub'da: sunucular.txt (yeniden kurulumda kaybolmaz) ---------- */
const GH_TOKEN = process.env.KUP_GH_TOKEN || '';   // yalnızca Render ortam değişkeninde durur, repoya YAZILMAZ
const GH_BASE = (process.env.KUP_GH_API || 'https://api.github.com') + '/repos/' + (process.env.KUP_GH_REPO || 'Kupdunya/Kupdunya') + '/contents/';
const ADRES = /^https:\/\/[a-z0-9.-]{4,100}$/;
function gh(body, file) {
  return new Promise((res, rej) => {
    const u = new URL(GH_BASE + (file || 'sunucular.txt'));
    const r = (u.protocol === 'https:' ? https : http).request(u, { method: body ? 'PUT' : 'GET', timeout: 15000, headers: { 'User-Agent': 'kup-dunya', Accept: 'application/vnd.github+json', Authorization: 'Bearer ' + GH_TOKEN } }, x => {
      const d = []; x.on('data', c => d.push(c)); x.on('error', rej);
      x.on('end', () => {
        if (x.statusCode === 404 && !body) return res(null);   // dosya henüz yok
        if (x.statusCode > 201) return rej(new Error('GitHub ' + x.statusCode));
        try { res(JSON.parse(Buffer.concat(d).toString())); } catch (e) { rej(e); }
      });
    });
    r.on('error', rej); r.on('timeout', () => r.destroy(new Error('zaman aşımı')));
    r.end(body ? JSON.stringify(body) : undefined);
  });
}
let ghBusy = false;
async function ghSync() {   // dosyayı okur; bizde olup dosyada olmayan varsa yazar
  if (!GH_TOKEN || ghBusy) return;
  ghBusy = true;
  try {
    const f = await gh();
    const eski = f ? Buffer.from(f.content, 'base64').toString().split(/\s+/).map(norm).filter(u => ADRES.test(u) && u !== COORD) : [];
    for (const u of eski) KNOWN.add(u);
    if ([...KNOWN].some(u => ADRES.test(u) && !eski.includes(u)))
      await gh({ message: 'sunucu listesi [skip render]', sha: f ? f.sha : undefined, content: Buffer.from([...KNOWN].filter(u => ADRES.test(u)).join('\n') + '\n').toString('base64') });
  } catch (e) { console.log('GitHub listesi: ' + e.message); }
  ghBusy = false;
}
function wake(hepsi) {   // istek göndermek uyuyan servisi kaldırır; kalkınca kendisi bildirim yapar
  const up = new Set(nodes().map(n => n.url));
  for (const u of KNOWN) {
    if ((!hepsi && up.has(u)) || WAKING.has(u)) continue;
    WAKING.add(u);
    call(u, '/health', null, 90000).catch(() => {}).finally(() => WAKING.delete(u));
  }
}

/* ---------- Topluluk sunucuları: başkalarının kendi servisi (imzalı bilet modeli) ----------
   Koordinatör bir Ed25519 anahtar çifti taşır (tohum: KUP_TICKET_SECRET ya da KUP_CLUSTER_KEY, yani yeniden başlayınca aynı kalır).
   Oyuncu topluluk sunucusuna girerken koordinatörden 2 dakikalık, o sunucuya bağlı imzalı bir bilet alır. Topluluk sunucusu sadece imzayı
   doğrular: şifre ve oturum anahtarı oraya HİÇ gitmez. Topluluk makineleri KUP_CLUSTER_KEY bilmez ve dünyaları taşıyamaz. */
const TSEC = process.env.KUP_TICKET_SECRET || KEY;
const LOCALOK = process.env.KUP_TEST_LOCAL === '1';   // yalnızca yerel deneme: http ve özel adreslere izin verir
const b64u = b => Buffer.from(b).toString('base64url');
let PRIV = null, PUB_B64 = '';
if (ROLE === 'coord' && TSEC) {
  try {
    const seed = crypto.createHash('sha256').update('kup-ticket-v1|' + TSEC).digest();
    PRIV = crypto.createPrivateKey({ key: Buffer.concat([Buffer.from('302e020100300506032b657004220420', 'hex'), seed]), format: 'der', type: 'pkcs8' });
    PUB_B64 = crypto.createPublicKey(PRIV).export({ type: 'spki', format: 'der' }).toString('base64');
  } catch (e) { console.log('Bilet anahtarı kurulamadı: ' + e.message); }
}
function mkTicket(u, n, aud, own) {
  if (!PRIV) return '';
  const p = Buffer.from(JSON.stringify({ v: 1, u, n, a: aud, o: own ? 1 : 0, e: Date.now() + 120000, j: crypto.randomBytes(6).toString('hex') }));
  return b64u(p) + '.' + b64u(crypto.sign(null, p, PRIV));
}
/* özel ağlara (SSRF) istek atmamak için: adres çözülünce özel IP ise reddedilir */
const PRIV_IP = /^(10\.|127\.|0\.|169\.254\.|192\.168\.|172\.(1[6-9]|2\d|3[01])\.|100\.(6[4-9]|[7-9]\d|1[01]\d|12[0-7])\.|::1$|::$|f[cd]|fe[89ab]|::ffff:(10\.|127\.|0\.|169\.254\.|192\.168\.|172\.(1[6-9]|2\d|3[01])\.))/i;
function safeLookup(host, opts, cb) {
  dns.lookup(host, opts, (err, addr, fam) => {
    if (!err) { const l = Array.isArray(addr) ? addr.map(a => a.address) : [addr]; if (l.some(a => PRIV_IP.test(a))) err = new Error('özel adres'); }
    cb(err, addr, fam);
  });
}
function fetchText(u, ms, safe) {
  return new Promise((res, rej) => {
    let url; try { url = new URL(u); } catch (e) { return rej(e); }
    const opt = { method: 'GET', timeout: ms || 10000, headers: { 'User-Agent': 'kup-dunya' } };
    if (safe && !LOCALOK) opt.lookup = safeLookup;
    const r = (url.protocol === 'https:' ? https : http).request(url, opt, x => {
      if (x.statusCode !== 200) { x.resume(); return rej(new Error(String(x.statusCode))); }
      const d = []; let n = 0;
      x.on('data', c => { n += c.length; if (n > 1500000) r.destroy(new Error('yanıt çok büyük')); else d.push(c); });
      x.on('end', () => res(Buffer.concat(d).toString())); x.on('error', rej);
    });
    r.on('error', rej); r.on('timeout', () => r.destroy(new Error('zaman aşımı')));
    r.end();
  });
}
/* --- topluluk makinesi tarafı: bileti doğrula --- */
let PUBC = null, PUBT = 0;
const USED = new Map();   // kullanılmış bilet numaraları (tek kullanımlık)
function getPub(force) {
  if (!force && PUBC && Date.now() - PUBT < 600000) return Promise.resolve(PUBC);
  return fetchText(COORD + '/cluster/pub', 10000).then(t => {
    PUBC = crypto.createPublicKey({ key: Buffer.from(String(JSON.parse(t).pub), 'base64'), format: 'der', type: 'spki' }); PUBT = Date.now(); return PUBC;
  });
}
function checkTicket(tk, retry) {
  const m = /^([\w-]{20,700})\.([\w-]{80,100})$/.exec(String(tk || ''));
  if (!m || ROLE !== 'community') return Promise.resolve(null);
  return getPub(retry).then(k => {
    const p = Buffer.from(m[1], 'base64url');
    if (!crypto.verify(null, p, k, Buffer.from(m[2], 'base64url'))) return retry ? null : checkTicket(tk, true);
    let o; try { o = JSON.parse(p.toString()); } catch (e) { return null; }
    if (!o || o.v !== 1 || o.a !== SELF || !(o.e > Date.now()) || typeof o.j !== 'string' || !/^u[0-9a-z]{10,30}$/.test(String(o.u))) return null;
    if (USED.has(o.j)) return null;
    if (USED.size > 5000) { const now = Date.now(); for (const [j, e] of USED) if (e < now) USED.delete(j); }
    USED.set(o.j, o.e);
    return { u: o.u, n: String(o.n || '').slice(0, 20), o: o.o === 1 };
  }).catch(() => null);
}
/* --- koordinatör tarafı: topluluk servisleri kaydı --- */
const CM = new Map();   // adres -> { url, owner, kind('render'|'other'), up, seen, players, rooms, name, build }
let cDirty = false, cLoaded = false, cBusy = false;
const CFILE = 'topluluk.txt', CLOCAL = path.join(process.env.DATA_DIR || __dirname, 'cluster-community.txt');
const NODE_URL = /^https:\/\/([a-z0-9-]+\.)+[a-z]{2,}$/, BAD_HOST = /(^|\.)(localhost|local|internal|localdomain|lan|home|corp)$/;
function okNode(u) {
  u = norm(u);
  if (u.length > 100) return '';
  if (LOCALOK) return /^https?:\/\/[a-z0-9.:-]{3,100}$/.test(u) ? u : '';
  if (!NODE_URL.test(u) || BAD_HOST.test(u.slice(8)) || u === COORD || KNOWN.has(u)) return '';
  return u;
}
const regCode = uid => crypto.createHmac('sha256', TSEC || 'x').update('reg2|' + uid).digest('hex').slice(0, 24);   // kişiye özel: servis adresi henüz bilinmeden de verilebilir
const cText = () => [...CM.values()].map(n => n.url + ' ' + n.owner + ' ' + n.kind).join('\n') + '\n';
function cParse(txt) {
  for (const ln of String(txt).split(/\r?\n/)) {
    const [u, o, k] = ln.trim().split(/\s+/), url = okNode(u);
    if (url && /^u[0-9a-z]{10,30}$/.test(o || '') && !CM.has(url)) CM.set(url, { url, owner: o, kind: k === 'other' ? 'other' : 'render', up: false, seen: 0, players: 0, rooms: 0, name: '', build: '' });
  }
}
function cSaveLocal() { try { fs.mkdirSync(path.dirname(CLOCAL), { recursive: true }); fs.writeFileSync(CLOCAL, cText()); } catch (e) {} }
async function cSync() {   // GitHub'daki topluluk.txt: önce okunur (okunamadıysa asla yazılmaz), sonra değiştiyse yazılır
  if (!GH_TOKEN) { cLoaded = true; return; }
  if (cBusy) return;
  cBusy = true;
  try {
    const f = await gh(null, CFILE);
    if (!cLoaded) { if (f) cParse(Buffer.from(f.content, 'base64').toString()); cLoaded = true; }
    if (cDirty) { await gh({ message: 'topluluk listesi [skip render]', sha: f ? f.sha : undefined, content: Buffer.from(cText()).toString('base64') }, CFILE); cDirty = false; }
  } catch (e) { console.log('Topluluk listesi: ' + e.message); }
  cBusy = false;
}
function cChanged() { cDirty = true; cSaveLocal(); cSync().catch(() => {}); }
const cs = (v, n) => (typeof v === 'string' ? v : '').slice(0, n);
const WORLD_H = /^[a-z0-9çğıöşü][a-z0-9çğıöşü-]{1,22}[a-z0-9çğıöşü]\.küp\.me$/;   // oyunun adres kuralıyla aynı (Türkçe harfler dahil)
async function cPollOne(n) {
  try {
    const j = JSON.parse(await fetchText(n.url + '/cluster/info', 20000, true));
    if (!j || norm(j.url) !== n.url || j.role !== 'community') throw new Error('kimlik');
    n.up = true; n.seen = Date.now(); n.name = cs(j.name, 40); n.build = cs(j.build, 12);
    n.players = Math.max(0, j.players | 0); n.rooms = Math.max(0, j.rooms | 0);
    const have = new Set();
    for (const i of (Array.isArray(j.worlds) ? j.worlds : []).slice(0, 20)) {
      const h = i && typeof i.host === 'string' ? i.host.toLowerCase() : '';
      if (!WORLD_H.test(h) || H.has(h)) continue;
      const e = DIR.get(h);
      if (e && e.url !== n.url) continue;   // aynı ad: önce gelen kazanır
      have.add(h);
      DIR.set(h, { url: n.url, t: e ? e.t : 0, info: { host: h, name: cs(i.name, 60), desc: cs(i.desc, 300), logo: cs(i.logo, 20000), max: Math.max(1, i.max | 0), mode: cs(i.mode, 20), type: cs(i.type, 20),
        owner: cs(i.owner, 20), ownerId: cs(i.ownerId, 40), online: Math.max(0, i.online | 0), comm: 1, node: n.url } });
    }
    for (const [h, e] of DIR) if (e.url === n.url && !have.has(h) && Date.now() - e.t > 120000) DIR.delete(h);
  } catch (e) { n.up = false; }
}
const cPoll = () => Promise.all([...CM.values()].map(cPollOne));
function jsonRes(res, code, o) {
  res.writeHead(code, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store', 'Access-Control-Allow-Origin': '*', 'Access-Control-Allow-Headers': 'Authorization, Content-Type' });
  res.end(JSON.stringify(o));
}
function authOf(req) { const m = /^Bearer ([0-9a-f]{32})$/.exec(req.headers.authorization || ''); return m && H && H.userOf ? H.userOf(m[1]) : null; }
const RL = new Map();
function limited(id, max) { const now = Date.now(); let r = RL.get(id); if (!r || now - r.t > 60000) r = { n: 0, t: now }; r.n++; RL.set(id, r); if (RL.size > 5000) RL.clear(); return r.n > max; }
function readBody(req, cb) { let b = ''; req.on('data', d => { if ((b += d).length > 4096) req.destroy(); }); req.on('end', () => { let j = {}; try { j = JSON.parse(b || '{}'); } catch (e) {} cb(j && typeof j === 'object' ? j : {}); }); }
function commRoutes(req, res, u) {
  if (!/^\/cluster\/(pub|ticket|cadd|cverify|cmine|cdel|cpoll|ccode|ident|info)$/.test(u)) return false;
  if (req.method === 'OPTIONS') { res.writeHead(204, { 'Access-Control-Allow-Origin': '*', 'Access-Control-Allow-Headers': 'Authorization, Content-Type', 'Access-Control-Allow-Methods': 'GET, POST, OPTIONS', 'Access-Control-Max-Age': '600' }); res.end(); return true; }
  const nf = () => { res.writeHead(404, { 'Access-Control-Allow-Origin': '*' }); res.end('404'); return true; };
  if (u === '/cluster/ident' || u === '/cluster/info') {   // topluluk makinesi: koordinatörün kimlik ve durum sorgusu
    if (ROLE !== 'community') return nf();
    if (u === '/cluster/ident') jsonRes(res, 200, { url: SELF, role: 'community', reg: process.env.KUP_REG || '' });
    else { const st = STATS(); jsonRes(res, 200, { url: SELF, role: 'community', name: process.env.KUP_NODE_NAME || process.env.RENDER_SERVICE_NAME || '', players: st.players, rooms: st.rooms, build: st.build, worlds: H.list() }); }
    return true;
  }
  if (ROLE !== 'coord') return nf();
  if (u === '/cluster/pub') { if (!PUB_B64) return nf(); jsonRes(res, 200, { v: 1, pub: PUB_B64 }); return true; }
  const usr = authOf(req);
  if (!usr) { jsonRes(res, 401, { err: 'Önce giriş yap.' }); return true; }
  if (limited('c' + usr.id, 60)) { jsonRes(res, 429, { err: 'Çok hızlı, biraz bekle.' }); return true; }
  const sp = new URL(req.url, 'http://x').searchParams;
  if (u === '/cluster/ticket') {
    const n = CM.get(okNode(sp.get('node') || ''));
    if (!n || !PRIV) { jsonRes(res, 404, { err: 'Topluluk sunucusu bulunamadı.' }); return true; }
    jsonRes(res, 200, { ticket: mkTicket(usr.id, usr.name, n.url, n.owner === usr.id), own: n.owner === usr.id ? 1 : 0, ws: wsOf(n.url) });
    return true;
  }
  if (u === '/cluster/ccode') { jsonRes(res, 200, { code: regCode(usr.id) }); return true; }
  if (u === '/cluster/cmine') {
    jsonRes(res, 200, { list: [...CM.values()].filter(n => n.owner === usr.id).map(n => ({ url: n.url, kind: n.kind, up: n.up, name: n.name, players: n.players, rooms: n.rooms, old: !!(n.up && n.build && n.build !== STATS().build) })) });
    return true;
  }
  if (u === '/cluster/cpoll') {   // oyuncu yeni dünya açtıktan sonra 1 dakika beklememek için kendi servislerini hemen yokla
    if (limited('p' + usr.id, 12)) { jsonRes(res, 429, { err: 'Çok hızlı, biraz bekle.' }); return true; }
    Promise.all([...CM.values()].filter(n => n.owner === usr.id).map(cPollOne)).then(() => jsonRes(res, 200, { ok: true }), () => jsonRes(res, 200, { ok: true }));
    return true;
  }
  readBody(req, b => {
    const url = okNode(b.url), kind = b.kind === 'other' ? 'other' : 'render';
    if (!url) return jsonRes(res, 400, { err: 'Adres geçersiz. https://... biçiminde, port ve yol olmadan yaz.' });
    const cur = CM.get(url);
    if (cur && cur.owner !== usr.id) return jsonRes(res, 409, { err: 'Bu adres başka biri tarafından eklenmiş.' });
    if (u === '/cluster/cadd') return jsonRes(res, 200, { url, code: regCode(usr.id), exists: !!cur });
    if (u === '/cluster/cdel') {
      if (!cur) return jsonRes(res, 404, { err: 'Böyle bir servis yok.' });
      CM.delete(url); for (const [h, e] of DIR) if (e.url === url) DIR.delete(h);
      cChanged(); return jsonRes(res, 200, { ok: true });
    }
    // cverify: servis kendi adresini ve sahibe özel doğrulama kodunu göstermeli
    if (!cur && [...CM.values()].filter(n => n.owner === usr.id).length >= 3) return jsonRes(res, 400, { err: 'En fazla 3 servis ekleyebilirsin.' });
    if (!cur && CM.size >= 100) return jsonRes(res, 400, { err: 'Topluluk listesi şu an dolu.' });
    fetchText(url + '/cluster/ident', 20000, true).then(t => {
      const j = JSON.parse(t);
      if (norm(j.url) !== url || j.role !== 'community') return jsonRes(res, 400, { err: 'Servis topluluk kipinde değil. KUP_COMMUNITY=1 ayarını ve servis adresini kontrol et.' });
      if (String(j.reg) !== regCode(usr.id)) return jsonRes(res, 400, { err: 'Doğrulama kodu uyuşmuyor. KUP_REG değerini kontrol edip servisi yeniden başlat.' });
      const n = cur || { url, owner: usr.id, up: false, seen: 0, players: 0, rooms: 0, name: '', build: '' };
      n.kind = kind; CM.set(url, n); cChanged(); cPollOne(n);
      jsonRes(res, 200, { ok: true, url });
    }).catch(e => jsonRes(res, 400, { err: 'Servise ulaşılamadı (' + e.message + '). Servis açık ve uyanık mı?' }));
  });
  return true;
}

function record(b) {
  const url = norm(b && b.url);
  if (!/^https?:\/\/[a-z0-9.:-]{4,100}$/.test(url) || url === COORD) return null;
  let w = W.get(url);
  if (!w) { if (W.size >= 200) return null; w = { url, no: NEXT++, first: Date.now() }; W.set(url, w); }
  if (!KNOWN.has(url)) { KNOWN.add(url); try { fs.mkdirSync(path.dirname(KNOWN_FILE), { recursive: true }); fs.writeFileSync(KNOWN_FILE, JSON.stringify([...KNOWN])); } catch (e) {} }
  w.name = String(b.name || '').slice(0, 40);
  w.seen = Date.now();
  w.rss = Math.max(0, +b.rss || 0);
  w.players = Math.max(0, b.players | 0);
  w.rooms = Math.max(0, b.rooms | 0);
  w.servers = Math.max(0, b.servers | 0);
  w.build = String(b.build || '').slice(0, 12);
  w.code = String(b.code || '').slice(0, 8);
  w.pend = 0;
  if (Array.isArray(b.worlds)) {
    const have = new Set();
    for (const i of b.worlds) if (i && typeof i.host === 'string') {
      have.add(i.host);
      const e = DIR.get(i.host);
      // başka makinede canlı görünen kaydı, boş bir kopya ezemez
      if (!e || e.url === url || !(e.info && e.info.online)) DIR.set(i.host, { url, t: e && e.url === url ? e.t : 0, info: i });
    }
    for (const [h, e] of DIR) if (e.url === url && !have.has(h) && Date.now() - e.t > 60000) DIR.delete(h);
  }
  return w;
}

function status(getStats) {
  const now = Date.now(), list = [];
  const me = getStats();
  list.push({ no: 0, name: 'koordinatör', url: SELF, up: true, players: me.players, rooms: me.rooms, servers: me.servers, mb: Math.round(me.rss / 1048576), build: me.build, code: me.code });
  for (const w of [...W.values()].sort((a, b) => a.no - b.no)) {
    list.push({ no: w.no, name: w.name, url: w.url, up: now - w.seen < STALE_MS, ago: Math.round((now - w.seen) / 1000),
      players: w.players, rooms: w.rooms, servers: w.servers, mb: Math.round(w.rss / 1048576), build: w.build, code: w.code });
  }
  const up = list.filter(x => x.up);
  const comm = [...CM.values()].map(n => ({ url: n.url, name: n.name, kind: n.kind, up: n.up && now - n.seen < STALE_MS, players: n.players, rooms: n.rooms, build: n.build }));
  return { ram: RAM_MB, workers: list.length - 1, up: up.length - 1, players: up.reduce((a, x) => a + x.players, 0), list, community: comm };
}

function page(st) {
  const rows = st.list.map(x => '<tr class="' + (x.up ? 'u' : 'd') + '"><td>' + (x.no ? '#' + x.no : 'K') + '</td><td><a href="' + esc(x.url) + '">' + esc(x.name || x.url.replace(/^https?:\/\//, '')) +
    '</a></td><td>' + x.players + '</td><td>' + x.mb + '/' + st.ram + '</td><td>' + (x.up ? 'açık' : 'yok') + '</td><td>' + esc(x.build || '-') + '</td><td>' + esc(x.code || '-') + '</td></tr>').join('');
  return '<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta http-equiv="refresh" content="15"><title>Küp Dünya – Sunucular</title>' +
    '<style>body{font:15px system-ui;margin:16px;background:#111;color:#eee}table{width:100%;border-collapse:collapse}td,th{padding:8px 6px;border-bottom:1px solid #333;text-align:left}a{color:#8cf}.u td:last-child{color:#6d6}.d{opacity:.5}.d td:last-child{color:#f77}</style>' +
    '<h3>Oyunun sunucuları: ' + st.up + '/' + st.workers + ' işçi açık · ' + st.players + ' oyuncu</h3><table><tr><th>No</th><th>Ad</th><th>Oyuncu</th><th>RAM MB</th><th>Durum</th><th>Sürüm</th><th>Kod</th></tr>' + rows + '</table>' +
    '<hr style="border:0;border-top:2px solid #555;margin:22px 0 10px"><h3>Topluluk sunucuları (başkalarının servisi): ' + st.community.filter(x => x.up).length + '/' + st.community.length + ' açık</h3>' +
    (st.community.length ? '<table><tr><th>Adres</th><th>Tür</th><th>Oyuncu</th><th>Durum</th></tr>' + st.community.map(x => '<tr class="' + (x.up ? 'u' : 'd') + '"><td>' + esc(x.url.replace(/^https?:\/\//, '')) + '</td><td>' + (x.kind === 'other' ? 'başka' : 'Render') + '</td><td>' + x.players + '</td><td>' + (x.up ? 'açık' : 'yok') + '</td></tr>').join('') + '</table>' : '<p style="opacity:.6">Henüz yok.</p>');
}

/* İstekleri karşılar; işlediyse true döner. */
function handle(req, res, u, getStats) {
  if (commRoutes(req, res, u)) return true;
  if (u === '/cluster/hb' && req.method === 'POST') {
    if (ROLE !== 'coord') { res.writeHead(404); res.end('404'); return true; }
    if (!KEY || req.headers['x-kup-key'] !== KEY) { res.writeHead(403); res.end('anahtar'); return true; }
    let body = '', big = false;
    req.on('data', d => { if ((body += d).length > 4e6) { big = true; req.destroy(); } });
    req.on('end', () => {
      if (big) return;
      let b; try { b = JSON.parse(body); } catch (e) { res.writeHead(400); return res.end('bad'); }
      const w = record(b);
      if (!w) { res.writeHead(400); return res.end('bad'); }
      res.writeHead(200, { 'Content-Type': 'application/json' }); res.end(JSON.stringify({ ok: true, no: w.no, epoch: H.epoch() }));
    });
    return true;
  }
  if (u === '/cluster/where' || u === '/cluster/assign') {
    const sp = new URL(req.url, 'http://x').searchParams, h = (sp.get('host') || '').toLowerCase();
    const send = url => { res.writeHead(200, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store', 'Access-Control-Allow-Origin': '*' }); res.end(JSON.stringify({ ws: wsOf(url), comm: CM.has(url) ? 1 : 0 })); };
    if (ROLE !== 'coord' || !/^\S{1,40}\.küp\.me$/.test(h)) { res.writeHead(404, { 'Access-Control-Allow-Origin': '*' }); res.end('404'); return true; }
    if (u === '/cluster/assign' && sp.get('node')) {   // topluluk makinesinde yeni dünya: sadece servisin sahibi
      const usr = authOf(req), n = CM.get(okNode(sp.get('node')));
      if (!usr || !n || n.owner !== usr.id) { jsonRes(res, 403, { err: 'Bu servisin sahibi değilsin.' }); return true; }
      if (!WORLD_H.test(h)) { jsonRes(res, 400, { err: 'Adres 3-24 karakter olmalı: harf, rakam ve tire.' }); return true; }
      const cur = homeOf(h);
      if (cur && cur.url !== n.url) { jsonRes(res, 409, { err: 'Bu adres zaten alınmış.' }); return true; }
      if (!cur) DIR.set(h, { url: n.url, t: Date.now() });
      send(n.url); return true;
    }
    // yeni dünya: ad zaten varsa evine yollanır (orası "alınmış" der), yoksa en boş makine
    where(h, u === '/cluster/assign' ? !homeOf(h) : /[?&]claim=1/.test(req.url)).then(send, () => send(SELF));
    return true;
  }
  if (u === '/cluster/world' || u === '/cluster/drop' || u === '/cluster/pull') {   // makineler arası taşıma
    if (!KEY || req.headers['x-kup-key'] !== KEY) { res.writeHead(403); res.end('anahtar'); return true; }
    const end = (ok, txt) => { res.writeHead(ok ? 200 : 409); res.end(txt || ''); };
    const h = new URL(req.url, 'http://x').searchParams.get('host') || '';
    if (u === '/cluster/world') { const t = H.exportW(h); end(!!t, t); }
    else if (u === '/cluster/drop') end(H.dropW(h));
    else {
      let body = '';
      req.on('data', d => { if ((body += d).length > 4096) req.destroy(); });
      req.on('end', async () => {
        try {
          const b = JSON.parse(body), q = '?host=' + encodeURIComponent(b.host);
          if (b.from === SELF || !H.importW(await call(b.from, '/cluster/world' + q))) return end(false);
          try { await call(b.from, '/cluster/drop' + q, {}); } catch (e) { H.dropW(b.host); return end(false); }
          end(true);
        } catch (e) { end(false); }
      });
    }
    return true;
  }
  if (u === '/cluster/status' || u === '/cluster') {
    if (ROLE !== 'coord') { res.writeHead(404); res.end('Bu sadece koordinatörde var: ' + COORD); return true; }
    const st = status(getStats);
    if (u === '/cluster/status') { res.writeHead(200, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' }); res.end(JSON.stringify(st)); }
    else { res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' }); res.end(page(st)); }
    return true;
  }
  return false;
}

function beat(getStats) {
  const body = JSON.stringify(Object.assign({ url: SELF, name: process.env.RENDER_SERVICE_NAME || '', worlds: H.list() }, getStats()));
  let url; try { url = new URL(COORD + '/cluster/hb'); } catch (e) { return; }
  const r = (url.protocol === 'https:' ? https : http).request(url, { method: 'POST', timeout: 15000,
    headers: { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(body), 'x-kup-key': KEY } }, res => {
    const d = []; res.on('data', c => d.push(c));
    res.on('end', () => { try { H.setEpoch(String(JSON.parse(Buffer.concat(d).toString()).epoch || '')); } catch (e) {} });
  });
  r.on('error', () => {}); r.on('timeout', () => r.destroy());
  r.end(body);
}

function beatSoon() { if (ROLE === 'worker' && STATS) setTimeout(() => beat(STATS), 200); }

function init(getStats, hooks) {
  STATS = getStats; H = hooks;
  if (ROLE === 'coord') {
    try { cParse(fs.readFileSync(CLOCAL, 'utf8')); } catch (e) {}
    cSync().catch(() => {}); setInterval(() => cSync().catch(() => {}), 60000).unref();
    setTimeout(() => cPoll().catch(() => {}), 10000).unref(); setInterval(() => cPoll().catch(() => {}), 60000).unref();   // yoklama aynı zamanda uyanık tutar
    ghSync().then(() => wake(true));                   // önce listeyi oku, sonra uyandır
    setInterval(ghSync, 60000).unref();
    setInterval(() => wake(true), 5 * 60000).unref();  // uyanık tut
    setInterval(() => {                                // zorlanıyorsa uyuyanları hemen çağır
      if (nodes().every(n => n.players >= BUSY_P || n.rss > RAM_MB * 1048576 * .7)) wake(false);
    }, 30000).unref();
  }
  if (ROLE !== 'solo' && ROLE !== 'community' && !KEY) console.log('UYARI: KUP_CLUSTER_KEY yok, dağıtım kapalı.');
  console.log('Küp rolü: ' + ROLE + (ROLE === 'worker' ? ' (koordinatör ' + COORD + ')' : ''));
  if (ROLE !== 'worker') return;
  setTimeout(() => beat(getStats), 3000);
  setInterval(() => beat(getStats), HB_MS).unref();
}

module.exports = { init, handle, remote, beatSoon, checkTicket, ROLE, SELF, COORD: ROLE === 'community' || (ROLE !== 'solo' && KEY) ? COORD : '' };
