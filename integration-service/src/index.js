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

const crypto = require('crypto');
const express = require('express');
const helmet = require('helmet');
const axios = require('axios');
const systemApi = require('./system-api');
const messaging = require('./messaging');
const orders = require('./process-api/orders');
const consumers = require('./process-api/consumers');
const experience = require('./experience-api');

const app = express();
app.use(helmet());
app.use(express.json({ limit: '100kb' }));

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
      message: status >= 500 && !err.code ? 'Loi he thong noi bo' : (err.message || 'Loi khong xac dinh'),
      details: err.details || {},
      correlationId
    }
  });
}

// Giai ma nhanh payload JWT (Kong da xac thuc chu ky o vong ngoai; neu co JWT_SECRET thi xac thuc them chu ky HS256)
function decodeJwtPayload(authHeader) {
  if (!authHeader || typeof authHeader !== 'string' || !authHeader.startsWith('Bearer ')) return null;
  try {
    const parts = authHeader.slice(7).trim().split('.');
    if (parts.length !== 3 || !parts[0] || !parts[1] || !parts[2]) return null;

    if (process.env.JWT_SECRET) {
      const expectedSig = crypto
        .createHmac('sha256', process.env.JWT_SECRET)
        .update(`${parts[0]}.${parts[1]}`)
        .digest('base64url');
      const actualBuf = Buffer.from(parts[2]);
      const expectedBuf = Buffer.from(expectedSig);
      if (actualBuf.length !== expectedBuf.length || !crypto.timingSafeEqual(actualBuf, expectedBuf)) {
        return null;
      }
    }

    const payload = JSON.parse(Buffer.from(parts[1], 'base64url').toString('utf8'));
    return payload && typeof payload === 'object' && !Array.isArray(payload) ? payload : null;
  } catch {
    return null;
  }
}

function extractCustomerIdFromJwt(authHeader) {
  const claims = decodeJwtPayload(authHeader);
  if (!claims) return { claims: null, customerId: null };
  const rawCustomerId = claims.customerId ?? claims.sub ?? null;
  const customerId = typeof rawCustomerId === 'string' && rawCustomerId.trim()
    ? rawCustomerId.trim()
    : null;
  return { claims, customerId };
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
// ------------------------------------------------------------
app.get('/api/v1/products/:sku/stock', async (req, res) => {
  try {
    if (!req.params.sku || req.params.sku.trim() === '') {
      return sendError(res, {
        code: 'VALIDATION_ERROR',
        message: 'Ma SKU khong duoc de trong',
        status: 400
      }, req.correlationId);
    }

    const data = await orders.checkStock(req.params.sku.trim());
    res.json(data);
  } catch (err) {
    sendError(res, err, req.correlationId);
  }
});

// ------------------------------------------------------------
//  SCENARIO 1 - Tao don hang (dong bo kiem kho + bat dong bo xu ly)
//  POST /api/v1/orders
// ------------------------------------------------------------
app.post('/api/v1/orders', async (req, res) => {
  try {
    // Lay customerId truc tiep tu payload JWT thay vi tin req.body (chong gia mao / IDOR)
    const { claims, customerId } = extractCustomerIdFromJwt(req.headers.authorization);
    if (!claims) {
      return sendError(res, {
        code: 'UNAUTHORIZED',
        message: 'Thieu hoac sai dinh dang Bearer JWT token',
        status: 401
      }, req.correlationId);
    }
    if (!customerId) {
      return sendError(res, {
        code: 'UNAUTHORIZED',
        message: 'JWT payload khong chua customerId hop le',
        status: 401
      }, req.correlationId);
    }

    const { customerId: bodyCustomerId, items, address, shippingAddress, totalAmount, paymentMethod } = req.body || {};

    // Neu client co gui kem customerId trong body ma khac voi JWT thi chan ngay
    if (bodyCustomerId !== undefined && bodyCustomerId !== null && String(bodyCustomerId).trim() !== '') {
      if (typeof bodyCustomerId !== 'string' || bodyCustomerId.trim() !== customerId) {
        return sendError(res, {
          code: 'FORBIDDEN',
          message: 'Khong duoc phep gia mao customerId khac voi dinh danh trong JWT',
          status: 403
        }, req.correlationId);
      }
    }

    if (!Array.isArray(items) || items.length === 0) {
      return sendError(res, {
        code: 'VALIDATION_ERROR',
        message: 'Can co it nhat mot item hop le',
        status: 400
      }, req.correlationId);
    }

    // Kiem tra chi tiet tung phan tu trong items (toan he thong dung sku theo Canonical Data Model)
    const normalizedItems = [];
    for (const item of items) {
      const sku = typeof item?.sku === 'string' ? item.sku.trim() : '';
      const quantity = item?.quantity;
      if (!sku || typeof quantity !== 'number' || !Number.isInteger(quantity) || quantity <= 0) {
        return sendError(res, {
          code: 'VALIDATION_ERROR',
          message: 'Moi item phai co sku hop le va quantity la so nguyen duong (> 0)',
          status: 400
        }, req.correlationId);
      }
      normalizedItems.push({
        sku,
        quantity,
        unitPrice: item.unitPrice
      });
    }

    const order = await orders.createOrder({
      customerId,
      items: normalizedItems,
      address,
      shippingAddress,
      totalAmount,
      paymentMethod,
      idempotencyKey: req.headers['idempotency-key'],
      correlationId: req.correlationId
    });

    res.status(201).json(order);
  } catch (err) {
    sendError(res, err, req.correlationId);
  }
});

app.get('/api/v1/orders/:orderId', (req, res) => {
  const { claims, customerId } = extractCustomerIdFromJwt(req.headers.authorization);
  if (!claims || !customerId) {
    return sendError(res, {
      code: 'UNAUTHORIZED',
      message: 'Yeu cau Bearer JWT chua customerId hop le',
      status: 401
    }, req.correlationId);
  }

  const order = orders.getOrder(req.params.orderId);
  if (!order) {
    return sendError(res, { code: 'ORDER_NOT_FOUND', message: 'Khong tim thay don hang', status: 404 }, req.correlationId);
  }

  if (order.customerId !== customerId) {
    return sendError(res, {
      code: 'FORBIDDEN',
      message: 'Khong co quyen truy cap don hang cua customerId khac',
      status: 403
    }, req.correlationId);
  }

  res.json(order);
});

// ============================================================
//  SCENARIO 5 - AI anh xa du lieu POS cu sang Canonical Data Model
//  POST /api/v1/ai/mapping
// ============================================================

const AI_SYSTEM_PROMPT = `Ban la bo chuyen doi du lieu tich hop he thong cua ABC Retail.
Nhiem vu: Chuyen du lieu giao dich POS cu (JSON hoac XML) sang JSON theo Canonical Data Model (camelCase):
{
  "sku": "string (bat buoc, vi du SKU123)",
  "productName": "string hoac null neu khong co",
  "quantity": "number nguyen duong (bat buoc)",
  "unitPrice": "number >= 0 (bo dau cham phan cach hang nghin VND nhu '1.250.000' -> 1250000) hoac null neu khong co",
  "createdAt": "chuoi ISO-8601 (doi DD/MM/YYYY sang YYYY-MM-DDT00:00:00.000Z) hoac null neu khong co"
}
CHI tra ve duy nhat 1 JSON object hop le, khong giai thich them.`;

function parseVndNumber(val) {
  if (val === null || val === undefined || val === '') return null;
  if (typeof val === 'number') return Number.isFinite(val) ? val : NaN;
  if (typeof val === 'string') {
    const trimmed = val.trim();
    if (!trimmed) return null;
    // Chuoi gia tien kieu Viet Nam "1.250.000" hoac "1,250,000"
    if (/^\d{1,3}([.,]\d{3})+$/.test(trimmed)) {
      return Number(trimmed.replace(/[.,]/g, ''));
    }
    return Number(trimmed);
  }
  return NaN;
}

function normalizeIsoDate(val) {
  if (val === null || val === undefined || val === '') return null;
  const str = String(val).trim();
  if (!str) return null;

  // Dinh dang DD/MM/YYYY tu POS cu (vi du "15/09/2026")
  const dmyMatch = str.match(/^(\d{1,2})\/(\d{1,2})\/(\d{4})$/);
  if (dmyMatch) {
    const [, dd, mm, yyyy] = dmyMatch;
    const iso = `${yyyy}-${mm.padStart(2, '0')}-${dd.padStart(2, '0')}T00:00:00.000Z`;
    const d = new Date(iso);
    return Number.isNaN(d.getTime()) ? NaN : d.toISOString();
  }

  const parsed = new Date(str);
  if (Number.isNaN(parsed.getTime())) return NaN;
  return parsed.toISOString();
}

// Bo chuyen doi du phong (khi moi truong test chua bat Ollama hoac OpenAI)
function heuristicMapPosData(rawInput) {
  let obj = rawInput;

  if (typeof rawInput === 'string') {
    const text = rawInput.trim();
    if (text.startsWith('<')) {
      const extractTag = (tagNames) => {
        for (const t of tagNames) {
          const m = text.match(new RegExp(`<${t}>([^<]*)</${t}>`, 'i'));
          if (m) return m[1].trim();
        }
        return null;
      };
      obj = {
        sku: extractTag(['MaSP', 'MA_SP', 'sku', 'item_code']),
        productName: extractTag(['TenSP', 'TEN_SP', 'productName', 'name']),
        quantity: extractTag(['SoLuong', 'SOLUONG', 'So_Luong', 'qty', 'quantity']),
        unitPrice: extractTag(['GiaBan', 'GIABAN', 'price_vnd', 'unitPrice']),
        createdAt: extractTag(['NgayBan', 'NGAY_BAN', 'sold_at', 'createdAt'])
      };
    } else {
      obj = JSON.parse(text);
    }
  }

  if (!obj || typeof obj !== 'object' || Array.isArray(obj)) {
    throw new Error('Du lieu dau vao khong phai doi tuong giao dich POS hop le');
  }

  return {
    sku: obj.sku ?? obj.MA_SP ?? obj.MaSP ?? obj.item_code ?? obj.ma_hang ?? null,
    productName: obj.productName ?? obj.TEN_SP ?? obj.TenSP ?? obj.ten_hang ?? obj.name ?? null,
    quantity: obj.quantity ?? obj.SOLUONG ?? obj.So_Luong ?? obj.SoLuong ?? obj.qty ?? null,
    unitPrice: obj.unitPrice ?? obj.GIABAN ?? obj.GiaBan ?? obj.price_vnd ?? obj.price ?? null,
    createdAt: obj.createdAt ?? obj.NGAY_BAN ?? obj.NgayBan ?? obj.sold_at ?? obj.cap_nhat_luc ?? null
  };
}

function extractJsonObject(text) {
  const cleaned = String(text).trim().replace(/^```(?:json)?/i, '').replace(/```$/i, '').trim();
  const firstBrace = cleaned.indexOf('{');
  const lastBrace = cleaned.lastIndexOf('}');
  if (firstBrace !== -1 && lastBrace > firstBrace) {
    return JSON.parse(cleaned.slice(firstBrace, lastBrace + 1));
  }
  return JSON.parse(cleaned);
}

async function callAiMapper(rawInput) {
  const serialized = typeof rawInput === 'string' ? rawInput : JSON.stringify(rawInput);
  const aiTimeout = Number(process.env.AI_TIMEOUT_MS || 12000);

  // 1. Uu tien OpenAI neu co OPENAI_API_KEY
  if (process.env.OPENAI_API_KEY) {
    const model = process.env.OPENAI_MODEL || 'gpt-4o-mini';
    const { data } = await axios.post(
      'https://api.openai.com/v1/chat/completions',
      {
        model,
        temperature: 0,
        response_format: { type: 'json_object' },
        messages: [
          { role: 'system', content: AI_SYSTEM_PROMPT },
          { role: 'user', content: serialized }
        ]
      },
      {
        timeout: aiTimeout,
        headers: { Authorization: `Bearer ${process.env.OPENAI_API_KEY}` }
      }
    );
    const content = data?.choices?.[0]?.message?.content;
    return { mapped: extractJsonObject(content), provider: `openai:${model}` };
  }

  // 2. Goi Ollama (mac dinh http://host.docker.internal:11434)
  const ollamaUrl = process.env.OLLAMA_URL || 'http://host.docker.internal:11434';
  const ollamaModel = process.env.OLLAMA_MODEL || 'llama3.2';
  try {
    const { data } = await axios.post(
      `${ollamaUrl}/api/generate`,
      {
        model: ollamaModel,
        system: AI_SYSTEM_PROMPT,
        prompt: serialized,
        format: 'json',
        stream: false,
        options: { temperature: 0 }
      },
      { timeout: aiTimeout }
    );
    return { mapped: extractJsonObject(data.response), provider: `ollama:${ollamaModel}` };
  } catch (ollamaErr) {
    if (process.env.AI_STRICT === 'true') {
      const err = new Error(`Khong goi duoc AI service (${ollamaErr.message})`);
      err.code = 'AI_UNAVAILABLE';
      err.status = 503;
      throw err;
    }
    // Fallback an toan khi may cham/demo chua bat Ollama hoac chua co OpenAI key
    return {
      mapped: heuristicMapPosData(rawInput),
      provider: 'rule-based-fallback',
      fallbackReason: ollamaErr.message
    };
  }
}

/**
 * Kiem tra nghiem ngat ket qua AI tra ve truoc khi su dung:
 * AI co the tra thieu truong bat buoc hoac sai kieu du lieu.
 */
function validateCanonicalPosRecord(candidate) {
  if (!candidate || typeof candidate !== 'object' || Array.isArray(candidate)) {
    return { valid: false, errors: ['Ket qua AI tra ve khong phai la JSON object'] };
  }

  const errors = [];
  const warnings = [];

  const sku = typeof candidate.sku === 'string' ? candidate.sku.trim() : '';
  if (!sku) {
    errors.push('Thieu hoac sai kieu truong bat buoc: sku (phai la chuoi khong rong)');
  }

  const parsedQty = parseVndNumber(candidate.quantity);
  if (parsedQty === null || Number.isNaN(parsedQty) || !Number.isInteger(parsedQty) || parsedQty <= 0) {
    errors.push('Thieu hoac sai kieu truong bat buoc: quantity (phai la so nguyen duong > 0)');
  }

  let productName = null;
  if (candidate.productName !== null && candidate.productName !== undefined && String(candidate.productName).trim() !== '') {
    productName = String(candidate.productName).trim();
  } else {
    warnings.push('Du lieu goc khong co ten san pham (productName = null)');
  }

  let unitPrice = null;
  const rawPrice = parseVndNumber(candidate.unitPrice);
  if (rawPrice === null) {
    warnings.push('Du lieu goc khong co don gia (unitPrice = null)');
  } else if (Number.isNaN(rawPrice) || rawPrice < 0) {
    errors.push('Truong unitPrice khong hop le (phai la so >= 0)');
  } else {
    unitPrice = rawPrice;
  }

  let createdAt = null;
  const isoDate = normalizeIsoDate(candidate.createdAt);
  if (isoDate === null) {
    warnings.push('Du lieu goc khong co ngay giao dich (createdAt = null)');
  } else if (Number.isNaN(isoDate)) {
    errors.push('Truong createdAt khong phai dinh dang ngay hop le');
  } else {
    createdAt = isoDate;
  }

  if (errors.length > 0) {
    return { valid: false, errors };
  }

  return {
    valid: true,
    warnings,
    canonical: {
      sku,
      productName,
      quantity: parsedQty,
      unitPrice,
      createdAt
    }
  };
}

app.post('/api/v1/ai/mapping', async (req, res) => {
  try {
    const body = req.body;
    const hasBodyKeys = body && typeof body === 'object' && Object.keys(body).length > 0;
    const rawData = body?.rawData ?? body?.data ?? body?.payload ?? body?.input ?? (hasBodyKeys ? body : null);

    if (rawData === null || rawData === undefined || (typeof rawData === 'string' && rawData.trim() === '')) {
      return sendError(res, {
        code: 'VALIDATION_ERROR',
        message: 'Thieu du lieu tho (rawData) tu POS cu de chuyen doi',
        status: 400
      }, req.correlationId);
    }

    const aiResult = await callAiMapper(rawData);
    const check = validateCanonicalPosRecord(aiResult.mapped);

    if (!check.valid) {
      return sendError(res, {
        code: 'AI_OUTPUT_INVALID',
        message: 'Ket qua chuyen doi khong vuot qua buoc kiem tra Canonical Data Model',
        status: 422,
        details: { errors: check.errors, rawMapped: aiResult.mapped }
      }, req.correlationId);
    }

    res.json({
      canonicalData: check.canonical,
      validation: {
        valid: true,
        warnings: check.warnings
      },
      meta: {
        provider: aiResult.provider,
        ...(aiResult.fallbackReason ? { note: 'LLM chua san sang, da dung bo quy tac du phong' } : {})
      }
    });
  } catch (err) {
    if (err instanceof SyntaxError) {
      return sendError(res, {
        code: 'INVALID_INPUT_FORMAT',
        message: 'Du lieu dau vao khong phai JSON hoac XML hop le',
        status: 400
      }, req.correlationId);
    }
    sendError(res, err, req.correlationId);
  }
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

app.get('/api/v1/dashboard/dlq', async (req, res) => {
  try {
    const limit = Number(req.query.limit || 20);
    const messages = await messaging.getDlqMessages(limit, 'orders.dlq');
    res.json({ queue: 'orders.dlq', count: messages.length, messages });
  } catch (err) {
    sendError(res, err, req.correlationId);
  }
});

app.use((req, res) => {
  sendError(res, { code: 'NOT_FOUND', message: `Khong co endpoint ${req.method} ${req.path}`, status: 404 }, req.correlationId);
});

// ------------------------------------------------------------
//  Khoi dong
// ------------------------------------------------------------
const PORT = Number(process.env.PORT || 4000);

async function start() {
  app.listen(PORT, '0.0.0.0', () => {
    console.log(`[integration-service] dang chay o cong ${PORT}`);
  });

  // Ket noi RabbitMQ sau, de service van len duoc khi broker chua san sang
  try {
    await messaging.connect();
    await consumers.registerAll(messaging);
  } catch (err) {
    console.error('[integration-service] khong ket noi duoc RabbitMQ:', err.message);
    console.error('[integration-service] API dong bo van hoat dong binh thuong');
  }
}

if (require.main === module) {
  start();
}

module.exports = app;
