// ============================================================
//  JOB CHAY THEO LO (De bai, muc 2.3) - Dong bo danh muc san pham sang 15 website chi nhanh
//
//  Thiet ke (xem CS02, muc "job chay theo lo"):
//    - Chay luc 00:00 (gio Viet Nam) moi ngay; co the bam tay qua API/Dashboard.
//    - Doc products.csv (hoac .json), chia lo BATCH_SIZE = 100 ban ghi.
//    - Moi lo day qua REST vao ca 15 website; moi website thu lai toi da 3 lan (backoff).
//    - Lo loi KHONG dung ca job: ghi vao danh sach that bai, tiep tuc lo ke tiep.
//    - Chay lai KHONG nhan doi du lieu: ghi theo kieu upsert voi khoa sku, va nho cac lo da xong (checkpoint).
//
//  15 website chi nhanh duoc mo phong ngay trong service nay (kho luu trong bo nho) vi de bai khong co
//  he thong dich that. Cac endpoint /internal/... KHONG co route o Kong nen ben ngoai khong goi duoc.
// ============================================================

const fs = require('fs');
const os = require('os');
const path = require('path');
const crypto = require('crypto');
const axios = require('axios');

const DATA_FILE = process.env.BATCH_FILE || path.join(__dirname, 'data', 'products.csv');
const BATCH_SIZE = Number(process.env.BATCH_SIZE || 100);
const MAX_ATTEMPTS = 3;
const RETRY_MS = Number(process.env.BATCH_RETRY_MS || 300);
const STATE_FILE = process.env.BATCH_STATE_FILE || path.join(os.tmpdir(), 'batch-checkpoint.json');
const SITES = Array.from({ length: 15 }, (_, i) => `site-${String(i + 1).padStart(2, '0')}`);

const sites = new Map(SITES.map(s => [s, new Map()]));   // site -> (sku -> san pham)
let faultBatches = new Set();                              // lo bi gia lap loi (chi dung de demo)
const state = { running: false, last: null, completed: new Set(), timer: null, nextRunAt: null };

function httpError(code, message, status, details = {}) {
  const e = new Error(message); e.code = code; e.status = status; e.details = details; return e;
}

// ---------- checkpoint ----------
function loadCheckpoint() {
  try {
    const j = JSON.parse(fs.readFileSync(STATE_FILE, 'utf8'));
    state.completed = new Set(j.completed || []);
  } catch { /* chua co checkpoint */ }
}
function saveCheckpoint() {
  try { fs.writeFileSync(STATE_FILE, JSON.stringify({ completed: [...state.completed] })); } catch { /* khong chan job */ }
}

// ---------- doc file ----------
function parseRecords(file, text) {
  if (file.endsWith('.json')) {
    const arr = JSON.parse(text);
    if (!Array.isArray(arr)) throw httpError('BATCH_BAD_FILE', 'File JSON phai la mot mang', 400);
    return arr;
  }
  const rows = text.split(/\r?\n/).filter(l => l.trim());
  const header = rows.shift().split(',').map(h => h.trim());
  return rows.map(line => {
    const cells = line.split(',');
    return Object.fromEntries(header.map((h, i) => [h, (cells[i] ?? '').trim()]));
  });
}

/** Ban ghi hop le: co sku, gia va ton kho la so khong am. Ban ghi xau bi loai (dem rieng), khong lam hong lo. */
function normalize(rec) {
  const price = Number(rec.price), stock = Number(rec.stock);
  if (!rec.sku || !Number.isInteger(price) || price < 0 || !Number.isInteger(stock) || stock < 0) return null;
  return { sku: String(rec.sku), name: String(rec.name || ''), price, stock, category: String(rec.category || '') };
}

const chunk = (arr, size) => Array.from({ length: Math.ceil(arr.length / size) }, (_, i) => arr.slice(i * size, (i + 1) * size));
const sleep = ms => new Promise(r => setTimeout(r, ms));

// ---------- day mot lo vao mot website qua REST ----------
async function pushToSite(site, batchNo, records) {
  const port = process.env.PORT || 4000;
  await axios.post(`http://127.0.0.1:${port}/internal/branches/${site}/products/bulk`, { batchNo, records }, { timeout: 5000 });
}

async function pushBatch(batchNo, records) {
  let pending = [...SITES];
  let lastError = null;
  for (let attempt = 1; attempt <= MAX_ATTEMPTS && pending.length; attempt++) {
    const results = await Promise.allSettled(pending.map(s => pushToSite(s, batchNo, records)));
    const failed = [];
    results.forEach((r, i) => {
      if (r.status === 'rejected') { failed.push(pending[i]); lastError = r.reason?.response?.data?.error?.message || r.reason?.message; }
    });
    pending = failed;                           // thu lai CHI nhung website con loi (upsert nen khong sao neu thu lai ca)
    if (pending.length && attempt < MAX_ATTEMPTS) await sleep(RETRY_MS * attempt);
  }
  return { ok: pending.length === 0, failedSites: pending, reason: lastError };
}

// ---------- chay job ----------
async function runProductSync({ failBatches = [] } = {}) {
  if (state.running) throw httpError('BATCH_RUNNING', 'Job dang chay, doi no xong', 409);
  state.running = true;
  const started = Date.now();
  try {
    const text = fs.readFileSync(DATA_FILE, 'utf8');
    const fileKey = crypto.createHash('sha1').update(text).digest('hex').slice(0, 12);
    const all = parseRecords(DATA_FILE, text);
    const valid = all.map(normalize).filter(Boolean);
    const batches = chunk(valid, BATCH_SIZE);
    faultBatches = new Set((failBatches || []).map(Number));

    const report = {
      file: path.basename(DATA_FILE), fileKey, startedAt: new Date(started).toISOString(),
      totalRecords: all.length, invalidRecords: all.length - valid.length,
      batchSize: BATCH_SIZE, batchesTotal: batches.length, websites: SITES.length,
      ok: [], failed: [], skipped: []
    };
    console.log(`[batch] bat dau: ${report.file}, ${valid.length} ban ghi, ${batches.length} lo, ${SITES.length} website`);

    for (let i = 0; i < batches.length; i++) {
      const no = i + 1;
      const key = `${fileKey}#${no}`;
      if (state.completed.has(key)) { report.skipped.push(no); continue; }   // da xong o lan chay truoc

      const r = await pushBatch(no, batches[i]);
      if (r.ok) {
        state.completed.add(key); saveCheckpoint();
        report.ok.push(no);
        console.log(`[batch] lo ${no}/${batches.length} xong (${batches[i].length} ban ghi)`);
      } else {
        report.failed.push({
          batch: no, records: batches[i].length,
          firstSku: batches[i][0].sku, lastSku: batches[i][batches[i].length - 1].sku,
          failedSites: r.failedSites.length, reason: r.reason
        });
        console.error(`[batch] lo ${no}/${batches.length} LOI sau ${MAX_ATTEMPTS} lan: ${r.reason}; bo qua, tiep tuc lo ke tiep`);
      }
    }

    report.durationMs = Date.now() - started;
    report.summary = `${report.ok.length} lo xong, ${report.failed.length} lo loi, ${report.skipped.length} lo da xong tu truoc`;
    state.last = report;
    console.log(`[batch] ket thuc: ${report.summary}`);
    return report;
  } finally {
    faultBatches = new Set();
    state.running = false;
  }
}

// ---------- 15 website gia lap (endpoint noi bo) ----------
function registerRoutes(app) {
  app.post('/internal/branches/:site/products/bulk', (req, res) => {
    const store = sites.get(req.params.site);
    if (!store) return res.status(404).json({ error: { code: 'SITE_NOT_FOUND', message: 'Khong co website ' + req.params.site } });
    const { batchNo, records } = req.body || {};
    if (faultBatches.has(Number(batchNo))) {
      return res.status(500).json({ error: { code: 'SITE_ERROR', message: `Website ${req.params.site} loi khi nhan lo ${batchNo} (gia lap)` } });
    }
    if (!Array.isArray(records)) return res.status(400).json({ error: { code: 'BAD_BODY', message: 'records phai la mang' } });
    for (const r of records) store.set(r.sku, r);          // upsert theo sku: chay lai khong nhan doi
    res.json({ site: req.params.site, upserted: records.length, total: store.size });
  });
}

// ---------- trang thai ----------
function status() {
  return {
    running: state.running,
    nextRunAt: state.nextRunAt,
    schedule: '00:00 hang ngay (gio Viet Nam)',
    completedBatches: state.completed.size,
    last: state.last,
    websites: SITES.map(s => ({ site: s, products: sites.get(s).size }))
  };
}

// ---------- lich 00:00 gio Viet Nam, khong phu thuoc mui gio cua container ----------
function msUntilNext(hour = 0, utcOffset = Number(process.env.BATCH_UTC_OFFSET || 7), now = new Date()) {
  const target = new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), now.getUTCDate(), hour - utcOffset, 0, 0, 0));
  // hour - utcOffset co the am nen moc tinh ra o ngay hom truoc: cong ngay cho den khi o tuong lai
  while (target <= now) target.setUTCDate(target.getUTCDate() + 1);
  return target - now;
}

function startScheduler() {
  loadCheckpoint();
  if (process.env.BATCH_ENABLED === 'false') { console.log('[batch] lich tu dong da tat (BATCH_ENABLED=false)'); return; }
  const arm = () => {
    const ms = msUntilNext();
    state.nextRunAt = new Date(Date.now() + ms).toISOString();
    console.log(`[batch] lan chay tu dong ke tiep: ${state.nextRunAt}`);
    state.timer = setTimeout(async () => {
      try { await runProductSync(); } catch (e) { console.error('[batch] job theo lich loi:', e.message); }
      arm();
    }, ms);
    state.timer.unref();
  };
  arm();
}

module.exports = { runProductSync, registerRoutes, status, startScheduler, msUntilNext, SITES };
