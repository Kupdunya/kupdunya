// Küp Dünya – çok sunuculu yapı (Aşama 2)
// İşçi sunucular koordinatöre kendini tanıtır ve 30 sn'de bir yük bildirir (oyuncu sayısı, RAM).
// Koordinatör numara verir ve durum sayfası gösterir: /cluster
// Roller otomatik: RENDER_EXTERNAL_URL == cluster.json'daki koordinatör ise "coord", başka bir Render adresiyse "worker",
// yerel çalışırken "solo" (hiçbir şey değişmez).
'use strict';
const http = require('http'), https = require('https'), fs = require('fs'), path = require('path');

let CFG = {};
try { CFG = JSON.parse(fs.readFileSync(path.join(__dirname, 'cluster.json'), 'utf8')); } catch (e) {}
const norm = u => String(u || '').trim().replace(/\/+$/, '').toLowerCase();
const COORD = norm(process.env.KUP_COORD || CFG.coordinator);
const SELF = norm(process.env.RENDER_EXTERNAL_URL);
const KEY = process.env.KUP_CLUSTER_KEY || '';   // doluysa işçiler bu anahtarı göndermek zorunda
const ROLE = !COORD || !SELF ? 'solo' : (SELF === COORD ? 'coord' : 'worker');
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
  const e = DIR.get(h), n = e && nodes().find(x => x.url === e.url);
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
const GH_URL = (process.env.KUP_GH_API || 'https://api.github.com') + '/repos/' + (process.env.KUP_GH_REPO || 'Kupdunya/Kupdunya') + '/contents/sunucular.txt';
const ADRES = /^https:\/\/[a-z0-9.-]{4,100}$/;
function gh(body) {
  return new Promise((res, rej) => {
    const u = new URL(GH_URL);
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
  return { ram: RAM_MB, workers: list.length - 1, up: up.length - 1, players: up.reduce((a, x) => a + x.players, 0), list };
}

function page(st) {
  const rows = st.list.map(x => '<tr class="' + (x.up ? 'u' : 'd') + '"><td>' + (x.no ? '#' + x.no : 'K') + '</td><td><a href="' + esc(x.url) + '">' + esc(x.name || x.url.replace(/^https?:\/\//, '')) +
    '</a></td><td>' + x.players + '</td><td>' + x.mb + '/' + st.ram + '</td><td>' + (x.up ? 'açık' : 'yok') + '</td><td>' + esc(x.build || '-') + '</td><td>' + esc(x.code || '-') + '</td></tr>').join('');
  return '<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta http-equiv="refresh" content="15"><title>Küp Dünya – Sunucular</title>' +
    '<style>body{font:15px system-ui;margin:16px;background:#111;color:#eee}table{width:100%;border-collapse:collapse}td,th{padding:8px 6px;border-bottom:1px solid #333;text-align:left}a{color:#8cf}.u td:last-child{color:#6d6}.d{opacity:.5}.d td:last-child{color:#f77}</style>' +
    '<h3>Sunucular: ' + st.up + '/' + st.workers + ' işçi açık · ' + st.players + ' oyuncu</h3><table><tr><th>No</th><th>Ad</th><th>Oyuncu</th><th>RAM MB</th><th>Durum</th><th>Sürüm</th><th>Kod</th></tr>' + rows + '</table>';
}

/* İstekleri karşılar; işlediyse true döner. */
function handle(req, res, u, getStats) {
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
    const h = (new URL(req.url, 'http://x').searchParams.get('host') || '').toLowerCase();
    const send = url => { res.writeHead(200, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store', 'Access-Control-Allow-Origin': '*' }); res.end(JSON.stringify({ ws: wsOf(url) })); };
    if (ROLE !== 'coord' || !/^\S{1,40}\.küp\.me$/.test(h)) { res.writeHead(404, { 'Access-Control-Allow-Origin': '*' }); res.end('404'); return true; }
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
    ghSync().then(() => wake(true));                   // önce listeyi oku, sonra uyandır
    setInterval(ghSync, 60000).unref();
    setInterval(() => wake(true), 5 * 60000).unref();  // uyanık tut
    setInterval(() => {                                // zorlanıyorsa uyuyanları hemen çağır
      if (nodes().every(n => n.players >= BUSY_P || n.rss > RAM_MB * 1048576 * .7)) wake(false);
    }, 30000).unref();
  }
  if (ROLE !== 'solo' && !KEY) console.log('UYARI: KUP_CLUSTER_KEY yok, dağıtım kapalı.');
  console.log('Küp rolü: ' + ROLE + (ROLE === 'worker' ? ' (koordinatör ' + COORD + ')' : ''));
  if (ROLE !== 'worker') return;
  setTimeout(() => beat(getStats), 3000);
  setInterval(() => beat(getStats), HB_MS).unref();
}

module.exports = { init, handle, remote, beatSoon, ROLE, COORD: ROLE !== 'solo' && KEY ? COORD : '' };
