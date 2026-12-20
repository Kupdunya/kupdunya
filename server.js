// Küp Dünya – kendini güncelleyen başlatıcı.
// Render "node server.js" ile bunu çalıştırır. Bu dosya:
//  1) GitHub'daki en son commit'i bulur ve dosyaları (app.js, cluster.js, index.html ...) o commit'ten indirir,
//  2) indirme olmazsa repoyla birlikte gelen kopyayı kullanır,
//  3) 5 dakikada bir yeni commit var mı bakar; varsa ve odalar boşsa kendini kapatır (Render yeniden açar, yeni kodu çeker).
// Böylece GitHub'a yüklemek yeter; Render'da elle deploy gerekmez.
// Ayarlar (hepsi isteğe bağlı): KUP_GH_REPO, KUP_GH_BRANCH, KUP_GH_TOKEN (sınırı yükseltir), KUP_UPDATE_SEC, KUP_AUTOUPDATE=0 (kapatır)
'use strict';
const fs = require('fs');
const os = require('os');
const path = require('path');
const vm = require('vm');
const https = require('https');
const http = require('http');

const HERE = __dirname;
const REPO = process.env.KUP_GH_REPO || 'Kupdunya/kupdunya';
const BRANCH = process.env.KUP_GH_BRANCH || 'main';
const API = process.env.KUP_API_BASE || 'https://api.github.com';
const RAW = process.env.KUP_RAW_BASE || 'https://raw.githubusercontent.com';
const TOKEN = process.env.KUP_GH_TOKEN || '';
const EVERY = Math.max(5, +process.env.KUP_UPDATE_SEC || 300) * 1000;
const OFF = process.env.KUP_AUTOUPDATE === '0';
const FILES = ['app.js', 'cluster.js', 'cluster.json', 'index.html', 'panel.html'];
const LIVE = path.join(os.tmpdir(), 'kup-live');

function get(url, headers, ms) {
  return new Promise((res, rej) => {
    const u = new URL(url);
    const r = (u.protocol === 'https:' ? https : http).request(u, { method: 'GET', timeout: ms || 20000, headers: Object.assign({ 'User-Agent': 'kup-dunya' }, headers || {}) }, x => {
      const ch = []; x.on('data', d => ch.push(d));
      x.on('end', () => res({ status: x.statusCode, body: Buffer.concat(ch), etag: x.headers.etag || '' }));
    });
    r.on('timeout', () => r.destroy(new Error('zaman aşımı')));
    r.on('error', rej);
    r.end();
  });
}
function apiHeaders(extra) {
  const h = Object.assign({ Accept: 'application/vnd.github.sha' }, extra || {});
  if (TOKEN && API.indexOf('api.github.com') >= 0) h.Authorization = 'Bearer ' + TOKEN;   // anahtar sadece GitHub API'ye gider
  return h;
}
const isSha = s => /^[0-9a-f]{40}$/.test(s);
const latestSha = () => get(API + '/repos/' + REPO + '/commits/' + BRANCH, apiHeaders()).then(r => {
  const s = r.body.toString().trim();
  if (r.status !== 200 || !isSha(s)) throw new Error('commit okunamadı (' + r.status + ')');
  return s;
});

async function prepare() {
  if (OFF) return { dir: HERE, sha: '' };
  try {
    const sha = await latestSha();
    const tmp = LIVE + '.' + process.pid;
    fs.rmSync(tmp, { recursive: true, force: true });
    fs.mkdirSync(tmp, { recursive: true });
    for (const f of FILES) {
      const r = await get(RAW + '/' + REPO + '/' + sha + '/' + f, null, 30000);
      if (r.status !== 200 || r.body.length < 2) throw new Error(f + ' indirilemedi (' + r.status + ')');
      if (f.endsWith('.js')) new vm.Script(r.body.toString('utf8'), { filename: f });   // bozuk dosya gelirse hata verir, paketle gelen kullanılır
      else if (f.endsWith('.json')) JSON.parse(r.body.toString('utf8'));
      else if (r.body.length < 1000) throw new Error(f + ' çok küçük');
      fs.writeFileSync(path.join(tmp, f), r.body);
    }
    fs.rmSync(LIVE, { recursive: true, force: true });
    fs.renameSync(tmp, LIVE);
    return { dir: LIVE, sha };
  } catch (e) {
    console.log('Güncel kod alınamadı, paketle gelen sürüm kullanılacak: ' + e.message);
    return { dir: HERE, sha: '' };
  }
}

(async () => {
  const dataDir = process.env.DATA_DIR || path.join(HERE, 'data');
  process.env.DATA_DIR = dataDir;
  try { fs.mkdirSync(dataDir, { recursive: true }); } catch (e) {}
  const { dir, sha } = await prepare();
  global.KUP_SHA = sha;
  console.log('Kod: ' + (sha ? 'GitHub ' + sha.slice(0, 7) : 'paketle gelen') + '  (' + dir + ')');
  require(path.join(dir, 'app.js'));
  if (!sha) return;
  let etag = '';
  setInterval(async () => {
    try {
      const r = await get(API + '/repos/' + REPO + '/commits/' + BRANCH, apiHeaders(etag ? { 'If-None-Match': etag } : null));
      if (r.status === 304 || r.status !== 200) return;
      etag = r.etag || etag;
      const n = r.body.toString().trim();
      if (!isSha(n) || n === sha) return;
      if (typeof global.KUP_BUSY === 'function' && global.KUP_BUSY()) return;   // oyuncu varsa boşalmasını bekle
      console.log('Yeni sürüm: ' + n.slice(0, 7) + ' – yeniden başlatılıyor.');
      process.kill(process.pid, 'SIGTERM');   // app.js verileri yazıp kapanır, Render yeniden açar
    } catch (e) {}
  }, EVERY);
})();
