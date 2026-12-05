// Dashboard cho CEO - backend toi gian
// Moi cuoc goi vao Gateway deu kem JWT do chinh Dashboard ky (Kong dang bat xac thuc).
const express = require('express');
const axios = require('axios');
const crypto = require('crypto');
const path = require('path');

const app = express();
app.use(express.json({ limit: '1mb' }));
app.use(express.static('public'));
// Chart.js phuc vu tu node_modules - khong phu thuoc CDN, demo duoc khi mat mang
app.use('/vendor/chart.js', express.static(path.join(__dirname, 'node_modules/chart.js/dist')));

const GATEWAY = process.env.GATEWAY_URL || 'http://kong:8000';
const JWT_SECRET = process.env.JWT_SECRET || 'abc-retail-demo-secret-doi-truoc-khi-dung-that';
const JWT_ISSUER = 'ecommerce-web';   // phai trung "key" cua consumer trong kong.yml

/** Ky JWT HS256, het han sau 1 gio */
function signJwt() {
  const enc = (o) => Buffer.from(JSON.stringify(o)).toString('base64url');
  const head = enc({ alg: 'HS256', typ: 'JWT' });
  const body = enc({ iss: JWT_ISSUER, exp: Math.floor(Date.now() / 1000) + 3600 });
  const sig = crypto.createHmac('sha256', JWT_SECRET).update(`${head}.${body}`).digest('base64url');
  return `${head}.${body}.${sig}`;
}

const gw = axios.create({ baseURL: GATEWAY });
gw.interceptors.request.use((cfg) => {
  cfg.headers = cfg.headers || {};
  cfg.headers.Authorization = `Bearer ${signJwt()}`;
  return cfg;
});

const errBody = (err) => err.response?.data || err.message;

// Lay tom tat tu Integration Service, di qua Gateway
app.get('/api/summary', async (req, res) => {
  try {
    const { data } = await gw.get('/api/v1/dashboard/summary', { timeout: 4000 });
    res.json(data);
  } catch (err) {
    res.status(502).json({ error: 'Khong goi duoc Integration Service', detail: err.message });
  }
});

// --- Hang doi loi (DLQ) ---
app.get('/api/dlq', async (req, res) => {
  try {
    const { data } = await gw.get('/api/v1/admin/dlq', { timeout: 8000 });
    res.json(data);
  } catch (err) {
    res.status(err.response?.status || 502).json({ ok: false, error: errBody(err) });
  }
});

app.post('/api/dlq/replay', async (req, res) => {
  try {
    const { data } = await gw.post('/api/v1/admin/dlq/replay', {}, { timeout: 15000 });
    res.json({ ok: true, result: data });
  } catch (err) {
    res.status(err.response?.status || 502).json({ ok: false, error: errBody(err) });
  }
});

// --- Chuyen doi du lieu POS cu bang AI ---
app.post('/api/ai/mapping', async (req, res) => {
  const started = Date.now();
  try {
    const { data } = await gw.post('/api/v1/ai/mapping', req.body, { timeout: 125000 });
    res.json({ ok: true, result: data, totalMs: Date.now() - started });
  } catch (err) {
    res.status(err.response?.status || 502).json({ ok: false, error: errBody(err), totalMs: Date.now() - started });
  }
});

// Nut "Chay kich ban" tren giao dien goi vao day
app.post('/api/run/:scenario', async (req, res) => {
  const s = req.params.scenario;
  try {
    if (s === 'stock') {
      const { data } = await gw.get('/api/v1/products/SKU123/stock');
      return res.json({ ok: true, result: data });
    }
    if (s === 'order') {
      const { data } = await gw.post('/api/v1/orders', {
        customerId: 'CUS-001',
        items: [{ sku: 'SKU123', quantity: 2 }]
      });
      return res.json({ ok: true, result: data });
    }
    if (s === 'ratelimit') {
      const codes = [];
      for (let i = 0; i < 30; i++) {
        try {
          const r = await gw.get('/api/v1/products/SKU123/stock');
          codes.push(r.status);
        } catch (e) { codes.push(e.response?.status || 0); }
      }
      const count = (c) => codes.filter(x => x === c).length;
      return res.json({ ok: true, result: { codes, so200: count(200), so429: count(429), khac: codes.length - count(200) - count(429) } });
    }
    if (s === 'idem') {
      // Cung Idempotency-Key 2 lan -> cung don. Cung key nhung noi dung khac -> 409.
      const key = 'KEY-' + Date.now();
      const body = { customerId: 'CUS-001', items: [{ sku: 'SKU123', quantity: 1 }] };
      const h = { headers: { 'Idempotency-Key': key } };
      const a = await gw.post('/api/v1/orders', body, h);
      const b = await gw.post('/api/v1/orders', body, h);
      let c;
      try {
        await gw.post('/api/v1/orders', { ...body, items: [{ sku: 'SKU123', quantity: 5 }] }, h);
        c = { status: 201 };
      } catch (e) { c = { status: e.response?.status || 0, code: e.response?.data?.error?.code }; }
      return res.json({ ok: true, result: {
        idempotencyKey: key,
        lan1: { status: a.status, orderId: a.data.orderId },
        lan2: { status: b.status, orderId: b.data.orderId, replayed: b.headers['idempotent-replayed'] === 'true' },
        cungDon: a.data.orderId === b.data.orderId,
        khacNoiDung: c
      } });
    }
    res.status(400).json({ error: 'Kich ban khong hop le' });
  } catch (err) {
    res.status(500).json({ ok: false, error: errBody(err) });
  }
});

// ------------------------------------------------------------
//  RabbitMQ Management API: doc so tin nhan tung hang doi (De bai, muc 5)
// ------------------------------------------------------------
const RABBIT_API = process.env.RABBITMQ_API || 'http://rabbitmq:15672/api';
const RABBIT_AUTH = { username: process.env.RABBITMQ_USER || 'guest', password: process.env.RABBITMQ_PASS || 'guest' };

async function rabbitQueues() {
  try {
    const { data } = await axios.get(`${RABBIT_API}/queues`, { auth: RABBIT_AUTH, timeout: 3000 });
    return data
      .map(q => ({ name: q.name, messages: q.messages ?? 0, ready: q.messages_ready ?? 0, unacked: q.messages_unacknowledged ?? 0, consumers: q.consumers ?? 0 }))
      .sort((a, b) => a.name.localeCompare(b.name));
  } catch {
    return null;    // Dashboard van chay khi khong doc duoc RabbitMQ
  }
}

async function fetchSummary() {
  try {
    const { data } = await gw.get('/api/v1/dashboard/summary', { timeout: 4000 });
    return data;
  } catch (err) {
    return { error: 'Khong goi duoc Integration Service', detail: err.message };
  }
}

// ------------------------------------------------------------
//  SERVER-SENT EVENTS: day du lieu ve trinh duyet moi 3 giay, khong can trinh duyet hoi lien tuc
// ------------------------------------------------------------
app.get('/api/stream', (req, res) => {
  res.set({ 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache', Connection: 'keep-alive', 'X-Accel-Buffering': 'no' });
  res.flushHeaders();
  let closed = false;
  const send = async () => {
    if (closed) return;
    const [summary, queues] = await Promise.all([fetchSummary(), rabbitQueues()]);
    if (!closed) res.write(`data: ${JSON.stringify({ at: new Date().toISOString(), summary, queues })}\n\n`);
  };
  send();
  const timer = setInterval(send, 3000);
  req.on('close', () => { closed = true; clearInterval(timer); });
});

// ------------------------------------------------------------
//  Gia lap su co, job theo lo, AIOps, AI sinh test
// ------------------------------------------------------------
async function relay(res, call) {
  try {
    const r = await call();
    res.json({ ok: true, result: r.data });
  } catch (err) {
    res.status(err.response?.status || 502).json({ ok: false, error: errBody(err) });
  }
}

app.post('/api/sim/tms/:state', (req, res) => {
  if (!['down', 'up'].includes(req.params.state)) return res.status(400).json({ ok: false, error: 'state phai la down hoac up' });
  relay(res, () => gw.post('/api/v1/admin/faults', { tmsDown: req.params.state === 'down' }, { timeout: 5000 }));
});

app.post('/api/batch/run', (req, res) =>
  relay(res, () => gw.post('/api/v1/admin/batch/product-sync', req.body || {}, { timeout: 60000 })));

app.get('/api/batch/status', (req, res) =>
  relay(res, () => gw.get('/api/v1/admin/batch/status', { timeout: 5000 })));

app.post('/api/ai/analyze-logs', (req, res) =>
  relay(res, () => gw.post('/api/v1/ai/analyze-logs', {}, { timeout: 70000 })));

app.post('/api/ai/generate-tests', (req, res) =>
  relay(res, () => gw.post('/api/v1/ai/generate-tests', {}, { timeout: 125000 })));

const PORT = Number(process.env.PORT || 3000);
app.listen(PORT, '0.0.0.0', () => console.log(`[dashboard] dang chay o cong ${PORT}`));
