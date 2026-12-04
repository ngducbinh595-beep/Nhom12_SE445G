// Dashboard cho CEO - backend toi gian
const express = require('express');
const axios = require('axios');
const helmet = require('helmet');
const rateLimit = require('express-rate-limit');

const app = express();

// 7. Them cac header bao mat HTTP co ban (cho phep tai Chart.js tu jsdelivr va script inline)
app.use(helmet({
  contentSecurityPolicy: {
    directives: {
      defaultSrc: ["'self'"],
      scriptSrc: ["'self'", "'unsafe-inline'", "https://cdn.jsdelivr.net"],
      styleSrc: ["'self'", "'unsafe-inline'"],
      connectSrc: ["'self'"]
    }
  }
}));
app.use(express.json({ limit: '100kb' }));

// 2. Lay cau hinh/secret tu bien moi truong, khong de mac dinh trong code
const SERVICE_SECRET = process.env.DASHBOARD_SECRET;
if (!SERVICE_SECRET) {
  console.error('Thieu bien moi truong DASHBOARD_SECRET');
  process.exit(1);
}

const JWT_TOKEN = process.env.DASHBOARD_JWT || SERVICE_SECRET;

// 1. Mac dinh '0.0.0.0' de trinh duyet ngoai Docker vao duoc localhost:3000
const GATEWAY = process.env.GATEWAY_URL || 'http://kong:8000';
const INTEGRATION_URL = process.env.INTEGRATION_URL || 'http://integration-service:4000';
const RABBITMQ_API = process.env.RABBITMQ_API || 'http://rabbitmq:15672/api';
const RABBITMQ_USER = process.env.RABBITMQ_USER || 'guest';
const RABBITMQ_PASS = process.env.RABBITMQ_PASS || 'guest';
const PORT = Number(process.env.PORT || 3000);
const HOST = process.env.BIND_HOST || '0.0.0.0';

// 6. Cau hinh Rate Limiting chong spam request
const limiter = rateLimit({
  windowMs: 60 * 1000, // 1 phut
  max: 120, // du cho auto-refresh 5s + thao tac demo
  standardHeaders: true,
  legacyHeaders: false,
  message: { error: 'Qua nhieu yeu cau, vui long thu lai sau' }
});

app.use(limiter);
app.use(express.static('public'));

// Lay tom tat tu Integration Service, di qua Gateway
app.get('/api/summary', async (req, res) => {
  try {
    const { data } = await axios.get(`${GATEWAY}/api/v1/dashboard/summary`, { timeout: 4000 });
    res.json(data);
  } catch (err) {
    res.status(502).json({ error: 'Khong goi duoc Integration Service', detail: err.message });
  }
});

// Lay danh sach tin nhan dang ket trong hang doi loi orders.dlq
app.get('/api/dlq', async (req, res) => {
  const limit = Number(req.query.limit || 20);
  try {
    const { data } = await axios.get(`${INTEGRATION_URL}/api/v1/dashboard/dlq`, {
      params: { limit },
      timeout: 4000
    });
    return res.json(data);
  } catch (err) {
    // Fallback sang RabbitMQ Management API neu chua goi duoc Integration Service
    try {
      const { data } = await axios.post(
        `${RABBITMQ_API}/queues/%2F/orders.dlq/get`,
        { count: limit, ackmode: 'ack_requeue_true', encoding: 'auto' },
        {
          auth: { username: RABBITMQ_USER, password: RABBITMQ_PASS },
          timeout: 4000
        }
      );
      const messages = (Array.isArray(data) ? data : []).map((m) => {
        let payload = m.payload;
        if (typeof payload === 'string') {
          try { payload = JSON.parse(payload); } catch {}
        }
        return {
          eventId: payload?.eventId || null,
          eventType: payload?.eventType || m.routing_key || null,
          correlationId: payload?.correlationId || null,
          redelivered: Boolean(m.redelivered),
          payload
        };
      });
      return res.json({ queue: 'orders.dlq', count: messages.length, messages });
    } catch (rmqErr) {
      return res.status(502).json({
        error: 'Khong doc duoc hang doi loi orders.dlq',
        detail: err.message
      });
    }
  }
});

// Chuyen doi du lieu POS cu sang Canonical Data Model qua API AI cua Binh
app.post('/api/ai/mapping', async (req, res) => {
  try {
    const { data } = await axios.post(`${GATEWAY}/api/v1/ai/mapping`, req.body, {
      timeout: 15000
    });
    return res.json({ ok: true, result: data });
  } catch (err) {
    const status = err.response?.status || 502;
    return res.status(status).json({
      ok: false,
      statusCode: status,
      error: err.response?.data || err.message
    });
  }
});

// Nut "Chay kich ban" tren giao dien goi vao day
app.post('/api/run/:scenario', async (req, res) => {
  const s = req.params.scenario;
  try {
    if (s === 'stock') {
      const resp = await axios.get(`${GATEWAY}/api/v1/products/SKU123/stock`);
      return res.json({ ok: true, statusCode: resp.status, result: resp.data });
    }
    if (s === 'order') {
      const resp = await axios.post(
        `${GATEWAY}/api/v1/orders`,
        {
          customerId: 'CUS-001',
          items: [{ sku: 'SKU123', quantity: 2 }]
        },
        {
          headers: {
            Authorization: `Bearer ${JWT_TOKEN}`
          }
        }
      );
      return res.json({ ok: true, statusCode: resp.status, result: resp.data });
    }
    if (s === 'ratelimit') {
      const codes = [];
      for (let i = 0; i < 30; i++) {
        try {
          const r = await axios.get(`${GATEWAY}/api/v1/products/SKU123/stock`);
          codes.push(r.status);
        } catch (e) { codes.push(e.response?.status || 0); }
      }
      return res.json({ ok: true, statusCode: 200, result: { codes, so429: codes.filter(c => c === 429).length } });
    }
    res.status(400).json({ error: 'Kich ban khong hop le' });
  } catch (err) {
    const statusCode = err.response?.status || 500;
    res.status(statusCode >= 400 && statusCode < 600 ? statusCode : 500).json({
      ok: false,
      statusCode,
      error: err.response?.data || err.message
    });
  }
});

app.listen(PORT, HOST, () => console.log(`[dashboard] dang chay tai http://${HOST}:${PORT}`));
