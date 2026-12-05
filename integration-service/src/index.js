// ============================================================
//  INTEGRATION SERVICE - diem khoi dong
//  Day la "lop keo dan" giua 4 he thong cua ABC Retail.
//
//  Cau truc 3 tang (API-led Connectivity):
//    src/system-api/      <- boc he thong cu, dich ten truong
//    src/process-api/     <- logic nghiep vu
//    src/experience-api/  <- dong goi cho tung loai client
//    src/messaging/       <- RabbitMQ: publish va consume
// ============================================================

require('./observability/logbuffer').install();   // phai dau tien: giu log cho AIOps

const fs = require('fs');
const path = require('path');
const express = require('express');
const systemApi = require('./system-api');
const messaging = require('./messaging');
const orders = require('./process-api/orders');
const consumers = require('./process-api/consumers');
const experience = require('./experience-api');
const aiMapper = require('./ai/mapper');
const testgen = require('./ai/testgen');
const aiops = require('./ai/aiops');
const batch = require('./batch/product-sync');

const app = express();
app.use(express.json());
app.use(express.text({ type: ['text/*', 'application/xml'] }));   // POS cu co khi gui XML

// Ghi log moi request kem ma tuong quan do Kong gan vao
app.use((req, res, next) => {
  req.correlationId = req.headers['x-correlation-id'] || '-';
  console.log(`[${new Date().toISOString()}] ${req.method} ${req.path} cid=${req.correlationId}`);
  next();
});

// Tra loi theo mot cau truc loi DUY NHAT cho moi endpoint
function sendError(res, err, correlationId) {
  const status = err.status || 500;
  res.status(status).json({
    error: {
      code: err.code || 'INTERNAL_ERROR',
      message: err.message || 'Loi khong xac dinh',
      details: err.details || {},
      correlationId
    }
  });
}

// ------------------------------------------------------------
//  /health - moi service deu phai co. Dashboard va Docker dung no.
// ------------------------------------------------------------
app.get('/health', (req, res) => {
  res.json({ status: 'UP', service: 'integration-service', time: new Date().toISOString() });
});

// ------------------------------------------------------------
//  SCENARIO 2 - Tra ton kho (dong bo)
//  GET /api/v1/products/{sku}/stock
//  Da chay duoc. Thu: http://localhost:8000/api/v1/products/SKU123/stock
// ------------------------------------------------------------
app.get('/api/v1/products/:sku/stock', async (req, res) => {
  try {
    const data = await orders.checkStock(req.params.sku);
    res.json(data);
  } catch (err) {
    sendError(res, err, req.correlationId);
  }
});

// ------------------------------------------------------------
//  SCENARIO 1 - Tao don hang (bat dong bo)
//  POST /api/v1/orders
//  Logic nam o src/process-api/orders.js: kiem kho -> giu hang -> thu tien -> luu -> phat su kien
// ------------------------------------------------------------
app.post('/api/v1/orders', async (req, res) => {
  try {
    const { customerId, items, address } = req.body;
    if (!customerId || !Array.isArray(items) || items.length === 0) {
      return sendError(res, {
        code: 'VALIDATION_ERROR',
        message: 'Can co customerId va it nhat mot item',
        status: 400
      }, req.correlationId);
    }

    const order = await orders.createOrder({
      customerId,
      items,
      address,
      idempotencyKey: req.headers['idempotency-key'],
      correlationId: req.correlationId
    });

    // Cung Idempotency-Key -> don cu duoc tra lai; bao cho client biet bang header
    if (order.idempotentReplay) res.set('Idempotent-Replayed', 'true');
    res.status(201).json(order);
  } catch (err) {
    sendError(res, err, req.correlationId);
  }
});

app.get('/api/v1/orders/:orderId', (req, res) => {
  const order = orders.getOrder(req.params.orderId);
  if (!order) {
    return sendError(res, { code: 'ORDER_NOT_FOUND', message: 'Khong tim thay don hang', status: 404 }, req.correlationId);
  }
  res.json(order);
});

// ------------------------------------------------------------
//  SCENARIO 5 - AI anh xa du lieu POS cu
//  POST /api/v1/ai/mapping
//  Nhan JSON, hoac XML (Content-Type: text/xml), hoac { "raw": "<xml...>" }.
//  Logic nam o src/ai/mapper.js: goi AI -> kiem tra -> chi tra ve khi hop le.
// ------------------------------------------------------------
app.post('/api/v1/ai/mapping', async (req, res) => {
  try {
    const legacy = (req.body && typeof req.body.raw === 'string') ? req.body.raw : req.body;
    const { output, meta } = await aiMapper.mapLegacyRecord(legacy);
    res.json({ input: legacy, output, meta });
  } catch (err) {
    sendError(res, err, req.correlationId);
  }
});

// ------------------------------------------------------------
//  QUAN TRI DLQ (diem cong) - xem va xu ly lai tin nhan that bai
//  GET  /api/v1/admin/dlq          xem noi dung (khong lay tin ra)
//  POST /api/v1/admin/dlq/replay   dua tin nhan ve lai hang doi chinh, x-attempt = 0
// ------------------------------------------------------------
app.get('/api/v1/admin/dlq', async (req, res) => {
  try {
    const items = await messaging.peekDlq();
    res.json({ depth: items.length, items });
  } catch (err) {
    sendError(res, err, req.correlationId);
  }
});

app.post('/api/v1/admin/dlq/replay', async (req, res) => {
  try {
    res.json(await messaging.replayDlq());
  } catch (err) {
    sendError(res, err, req.correlationId);
  }
});

// ------------------------------------------------------------
//  AI SINH TEST CASE va AIOPS (De bai, muc 4.2)
//  POST /api/v1/ai/generate-tests   doc openapi.yaml -> Postman Collection + PyTest (da kiem tra)
//  POST /api/v1/ai/analyze-logs     phan tich 20 dong log gan nhat
// ------------------------------------------------------------
app.post('/api/v1/ai/generate-tests', async (req, res) => {
  try {
    res.json(await testgen.generateTests());
  } catch (err) {
    sendError(res, err, req.correlationId);
  }
});

app.post('/api/v1/ai/analyze-logs', async (req, res) => {
  try {
    res.json(await aiops.analyze({ lines: req.body?.lines }));
  } catch (err) {
    sendError(res, err, req.correlationId);
  }
});

// ------------------------------------------------------------
//  JOB THEO LO: dong bo danh muc san pham sang 15 website (De bai, muc 2.3)
//  POST /api/v1/admin/batch/product-sync   body tuy chon: { "failBatches": [7] } de gia lap lo 7 loi
//  GET  /api/v1/admin/batch/status
// ------------------------------------------------------------
app.post('/api/v1/admin/batch/product-sync', async (req, res) => {
  try {
    res.json(await batch.runProductSync({ failBatches: req.body?.failBatches }));
  } catch (err) {
    sendError(res, err, req.correlationId);
  }
});

app.get('/api/v1/admin/batch/status', (req, res) => res.json(batch.status()));
batch.registerRoutes(app);   // 15 website gia lap (/internal/..., khong co route o Kong)

// ------------------------------------------------------------
//  CONG TAC TIEM LOI: demo kich ban 3 tu Dashboard ma khong can dung Docker
//  GET /api/v1/admin/faults    POST /api/v1/admin/faults  { "tmsDown": true }
// ------------------------------------------------------------
app.get('/api/v1/admin/faults', (req, res) => res.json(systemApi.getFaults()));

app.post('/api/v1/admin/faults', (req, res) => {
  try {
    if (typeof req.body?.tmsDown !== 'boolean') {
      return sendError(res, { code: 'VALIDATION_ERROR', message: 'Can tmsDown la true hoac false', status: 400 }, req.correlationId);
    }
    res.json(systemApi.setFault('tmsDown', req.body.tmsDown));
  } catch (err) {
    sendError(res, err, req.correlationId);
  }
});

// ------------------------------------------------------------
//  OPENAPI 3.0 - dac ta API cua he thong
// ------------------------------------------------------------
app.get('/api/v1/docs/openapi.yaml', (req, res) => {
  res.type('text/yaml').send(fs.readFileSync(path.join(__dirname, 'openapi.yaml'), 'utf8'));
});

// ------------------------------------------------------------
//  Dashboard goi endpoint nay de ve man hinh giam sat
// ------------------------------------------------------------
app.get('/api/v1/dashboard/summary', async (req, res) => {
  try {
    res.json(await experience.dashboardSummary(messaging));
  } catch (err) {
    sendError(res, err, req.correlationId);
  }
});

app.use((req, res) => {
  sendError(res, { code: 'NOT_FOUND', message: `Khong co endpoint ${req.method} ${req.path}`, status: 404 }, req.correlationId);
});

// Body JSON hong -> tra dung cau truc loi chung thay vi trang HTML mac dinh cua Express
app.use((err, req, res, next) => {
  if (err.type === 'entity.parse.failed') {
    return sendError(res, { code: 'BAD_JSON', message: 'Body khong phai JSON hop le', status: 400 }, req.headers['x-correlation-id'] || '-');
  }
  sendError(res, err, req.headers['x-correlation-id'] || '-');
});

// ------------------------------------------------------------
//  Khoi dong
// ------------------------------------------------------------
const PORT = Number(process.env.PORT || 4000);

async function start() {
  app.listen(PORT, '0.0.0.0', () => {
    console.log(`[integration-service] dang chay o cong ${PORT}`);
  });
  batch.startScheduler();   // 00:00 hang ngay (gio Viet Nam)

  // Ket noi RabbitMQ sau, de service van len duoc khi broker chua san sang
  await connectMessaging();
}

/** Ket noi RabbitMQ + gan consumer. That bai thi thu lai sau 10 giay, khong bo cuoc vinh vien. */
async function connectMessaging() {
  try {
    await messaging.connect();
    await consumers.registerAll(messaging);
    messaging.markReady();   // tu day moi nhan don: hang doi da duoc khai bao, khong con tin nao roi vao khoang trong
  } catch (err) {
    console.error('[integration-service] khong ket noi duoc RabbitMQ:', err.message);
    console.error('[integration-service] API dong bo van hoat dong binh thuong; thu ket noi lai sau 10 giay');
    setTimeout(connectMessaging, 10000);
  }
}

start();
