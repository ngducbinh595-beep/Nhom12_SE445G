// ============================================================
//  BO DEM LOG - giu N dong log gan nhat trong bo nho
//  Phuc vu AIOps (De bai, muc 4.2): gui 20 dong log gan nhat cho LLM phan tich.
//  Cach lam: boc console.log/info/warn/error, van in ra nhu cu.
// ============================================================

const util = require('util');

const MAX_LINES = 500;
const lines = [];
let installed = false;

// Dong "nhieu" khong mang thong tin loi: healthcheck cua Docker moi 10 giay, Dashboard hoi moi 3-5 giay
const NOISE = /GET \/health\b|GET \/api\/v1\/dashboard\/summary|GET \/api\/v1\/admin\/dlq|GET \/api\/v1\/admin\/batch\/status/;

function push(level, args) {
  const text = args.map(a => (typeof a === 'string' ? a : util.inspect(a, { depth: 3, breakLength: Infinity }))).join(' ');
  lines.push({ ts: new Date().toISOString(), level, text });
  if (lines.length > MAX_LINES) lines.shift();
}

function install() {
  if (installed) return;
  installed = true;
  for (const level of ['log', 'info', 'warn', 'error']) {
    const original = console[level].bind(console);
    console[level] = (...args) => {
      try { push(level, args); } catch { /* khong de viec ghi log lam hong luong chinh */ }
      original(...args);
    };
  }
}

/** n dong gan nhat (bo dong nhieu), tu cu den moi */
function recent(n = 20, { skipNoise = true } = {}) {
  const src = skipNoise ? lines.filter(l => !NOISE.test(l.text)) : lines;
  return src.slice(-n).map(l => l.text);
}

module.exports = { install, recent, size: () => lines.length };
