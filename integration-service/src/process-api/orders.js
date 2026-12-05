// ============================================================
//  TANG 2 - PROCESS API
//  Day la noi chua LOGIC NGHIEP VU.
//  No goi nhieu System API o tang duoi de hoan thanh mot nghiep vu.
// ============================================================

const systemApi = require('../system-api');
const messaging = require('../messaging');
const crypto = require('crypto');

// Luu tam trong bo nho. Khoi dong lai service la mat (ghi trong README, muc "chua lam").
const orders = new Map();            // orderId -> don hang
const idempotencyKeys = new Map();   // key -> { fingerprint, orderId } hoac { fingerprint, promise } khi dang xu ly

const DEFAULT_ADDRESS = '123 Nguyen Van Linh, Da Nang';

// Bang gia thay cho "he thong gia" (chua co trong de bai).
// Gia SKU123/SKU789/SKU456 lay tu file mau POS cu; SKU321 la gia gia dinh.
// KHONG BAO GIO tin gia do client gui len.
const PRICE_LIST = { SKU123: 150000, SKU456: 890000, SKU789: 1250000, SKU321: 450000 };
const DEFAULT_PRICE = 150000;

function httpError(code, message, status, details = {}) {
  const e = new Error(message);
  e.code = code; e.status = status; e.details = details;
  return e;
}

/**
 * Tra ton kho - luong DONG BO.
 * Khach dang doi nen phai tra ket qua ngay.
 */
async function checkStock(sku) {
  return systemApi.getStock(sku);
}

/** Kiem tra va chuan hoa items. Tra ve BAN SAO, khong sua du lieu cua client. */
function normalizeItems(items) {
  return items.map((it, i) => {
    const sku = typeof it?.sku === 'string' ? it.sku.trim() : '';
    const quantity = it?.quantity;
    if (!sku || !Number.isInteger(quantity) || quantity < 1) {
      throw httpError('VALIDATION_ERROR',
        `items[${i}] phai co sku (chuoi) va quantity (so nguyen >= 1)`, 400, { index: i });
    }
    return { sku, quantity };
  });
}

/** Dau van tay noi dung don - dung de phat hien "cung Idempotency-Key nhung don khac" */
function fingerprintOf({ customerId, items, address }) {
  const canon = [...items].sort((a, b) => a.sku.localeCompare(b.sku));
  return crypto.createHash('sha256')
    .update(JSON.stringify({ customerId, items: canon, address }))
    .digest('hex');
}

/**
 * Tao don hang - luong BAT DONG BO.
 *
 * Kiem ton kho dong bo (nhanh) -> giu hang -> thu tien -> luu don -> phat su kien
 * -> TRA LOI KHACH NGAY. Tao van don va cong diem do consumer lam o phia sau.
 *
 * Buoc nao that bai thi cac buoc da lam truoc do duoc HOAN TAC (Saga):
 * tra hang ve kho, hoan tien.
 *
 * Chong trung (Scenario 3): cung Idempotency-Key -> tra lai don cu;
 * cung key nhung noi dung khac -> 409.
 */
async function createOrder({ customerId, items, address, idempotencyKey, correlationId }) {
  if (!Array.isArray(items) || items.length === 0) {
    throw httpError('VALIDATION_ERROR', 'Can it nhat mot item', 400);
  }
  const cleanItems = normalizeItems(items);
  const shipTo = (typeof address === 'string' && address.trim()) ? address.trim() : DEFAULT_ADDRESS;

  if (!idempotencyKey) {
    return doCreateOrder({ customerId, items: cleanItems, address: shipTo, correlationId });
  }

  // --- Buoc 1: chong trung ---
  const fingerprint = fingerprintOf({ customerId, items: cleanItems, address: shipTo });
  const seen = idempotencyKeys.get(idempotencyKey);

  if (seen) {
    if (seen.fingerprint !== fingerprint) {
      throw httpError('IDEMPOTENCY_KEY_REUSED',
        'Idempotency-Key nay da dung cho mot don hang co noi dung khac', 409,
        { idempotencyKey });
    }
    // Yeu cau trung den khi yeu cau dau van dang chay -> doi chung, khong tao don thu hai
    const original = seen.promise ? await seen.promise : orders.get(seen.orderId);
    if (original) {
      console.log(`[orders] tra lai don cu ${original.orderId} cho key ${idempotencyKey}`);
      return { ...original, idempotentReplay: true };
    }
  }

  const promise = doCreateOrder({ customerId, items: cleanItems, address: shipTo, correlationId });
  idempotencyKeys.set(idempotencyKey, { fingerprint, promise });
  try {
    const order = await promise;
    idempotencyKeys.set(idempotencyKey, { fingerprint, orderId: order.orderId });
    return order;
  } catch (err) {
    // Don that bai da duoc hoan tac -> cho phep khach thu lai voi cung key
    idempotencyKeys.delete(idempotencyKey);
    throw err;
  }
}

async function doCreateOrder({ customerId, items, address, correlationId }) {
  const orderId = 'ORD-' + crypto.randomBytes(4).toString('hex').toUpperCase();
  const undo = [];   // danh sach viec hoan tac, chay NGUOC khi co loi

  try {
    // --- Buoc 2: kiem ton kho DONG BO - khach dang doi nen phai tra loi ngay ---
    for (const it of items) {
      const kho = await systemApi.getStock(it.sku);
      if (kho.availableStock < it.quantity) {
        throw httpError('INSUFFICIENT_STOCK', `Khong du ton kho cho ${it.sku}`, 409,
          { sku: it.sku, available: kho.availableStock, requested: it.quantity });
      }
      it.name = kho.name;
      it.unitPrice = PRICE_LIST[it.sku] ?? DEFAULT_PRICE;
    }

    // --- Buoc 3: giu hang - LUU reservationId de con hoan tac ---
    const reservations = [];
    for (const it of items) {
      const r = await systemApi.reserveStock(it.sku, it.quantity, orderId);
      reservations.push(r);
      undo.push(() => systemApi.releaseStock(r.reservationId));
    }

    // --- Buoc 4: thu tien. Bi tu choi -> hang da giu se duoc tra lai ---
    const totalAmount = items.reduce((s, it) => s + it.unitPrice * it.quantity, 0);
    const payment = await systemApi.charge(orderId, totalAmount);
    undo.push(() => systemApi.refund(payment.paymentId));

    // --- Buoc 5: luu don voi trang thai PROCESSING ---
    const order = {
      orderId, customerId, items, address, totalAmount,
      reservations, paymentId: payment.paymentId,
      status: 'PROCESSING', createdAt: new Date().toISOString()
    };
    orders.set(orderId, order);
    undo.push(async () => { orders.delete(orderId); });

    // Chup lai trang thai luc tao don: consumer chay nen se sua object `order` trong bo nho,
    // con khach chi can thay don o trang thai PROCESSING tai thoi diem nay.
    const snapshot = structuredClone(order);

    // --- Buoc 6: phat su kien roi TRA LOI NGAY - khong doi consumer lam xong ---
    // publish() cho broker xac nhan da nhan; neu broker chet thi nem loi va don bi hoan tac.
    await messaging.publish('order.created', {
      orderId, customerId, items: snapshot.items, totalAmount, address
    }, correlationId);

    return snapshot;

  } catch (err) {
    await compensate(orderId, undo);
    throw err;
  }
}

/** Chay cac buoc hoan tac theo thu tu nguoc. Loi o mot buoc khong chan cac buoc con lai. */
async function compensate(orderId, undo) {
  if (undo.length === 0) return;
  console.warn(`[orders] ${orderId} that bai, hoan tac ${undo.length} buoc`);
  for (const fn of undo.reverse()) {
    try {
      await fn();
    } catch (e) {
      console.error(`[orders] hoan tac that bai (can xu ly tay) ${orderId}: ${e.message}`);
    }
  }
}

function getOrder(orderId) {
  return orders.get(orderId) || null;
}

function updateStatus(orderId, status, extra = {}) {
  const o = orders.get(orderId);
  if (!o) return null;
  Object.assign(o, { status, updatedAt: new Date().toISOString() }, extra);
  return o;
}

/** Ghi them thong tin vao don ma KHONG doi trang thai (vi du: diem thuong tu CRM) */
function patchOrder(orderId, extra = {}) {
  const o = orders.get(orderId);
  if (!o) return null;
  Object.assign(o, extra, { updatedAt: new Date().toISOString() });
  return o;
}

function allOrders() {
  return [...orders.values()];
}

/** So don tao trong n phut gan nhat, phan tu cuoi la phut hien tai (cho bieu do thong luong tren Dashboard) */
function perMinute(n = 10) {
  const now = Date.now();
  const buckets = new Array(n).fill(0);
  for (const o of orders.values()) {
    const age = Math.floor((now - Date.parse(o.createdAt)) / 60000);
    if (age >= 0 && age < n) buckets[n - 1 - age]++;
  }
  return buckets;
}

function countByStatus() {
  const out = {};
  for (const o of orders.values()) out[o.status] = (out[o.status] || 0) + 1;
  return out;
}

module.exports = {
  checkStock, createOrder, getOrder, updateStatus, patchOrder, allOrders, countByStatus, perMinute
};
