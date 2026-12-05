// ============================================================
//  TANG 1 - SYSTEM API
//  Boc quanh tung he thong legacy. KHONG chua logic nghiep vu.
//  Nhiem vu duy nhat: goi he thong cu, roi DICH ten truong cua no
//  sang ten chuan cua nhom (Canonical Data Model).
// ============================================================

const axios = require('axios');

const TIMEOUT = Number(process.env.HTTP_TIMEOUT_MS || 3000);

// Bao mat giua cac service (De bai, muc 3.2): moi cuoc goi sang he thong cu deu kem X-API-Key.
// He thong cu chi KIEM TRA key khi chay voi REQUIRE_API_KEY=true (xem README, muc "Bat bao mat lop trong").
const LEGACY_API_KEY = process.env.LEGACY_API_KEY;
const http = axios.create({
  timeout: TIMEOUT,
  headers: LEGACY_API_KEY ? { 'X-API-Key': LEGACY_API_KEY } : {}
});

// He thong cu tra 401: gan nhu chac chan la sai/thieu LEGACY_API_KEY. Ma loi tra ve van la *_UNAVAILABLE,
// nen ghi mot dong log RO RANG de nguoi van hanh (va AIOps) tim ra nguyen nhan.
http.interceptors.response.use(r => r, (err) => {
  if (err.response?.status === 401) {
    console.error(`[system-api] He thong cu tu choi X-API-Key (HTTP 401) khi goi ${err.config?.url}: kiem tra LEGACY_API_KEY va API_KEY cua mock`);
  }
  return Promise.reject(err);
});

// Cong tac tiem loi (fault injection) de demo kich ban 3 tu Dashboard ma khong can dung Docker.
// Khong phai thay the cho viec stop container that: kich ban kiem thu chinh thuc van dung `docker compose stop mock-tms`.
const faults = { tmsDown: false };
function setFault(name, on) {
  if (!(name in faults)) throw new Error(`Khong co cong tac loi ${name}`);
  faults[name] = Boolean(on);
  console.log(`[fault] ${name} = ${faults[name]}`);
  return { ...faults };
}
function getFaults() { return { ...faults }; }

// Loi chuan hoa - moi System API nem ra loi cung mot kieu
class SystemApiError extends Error {
  constructor(code, message, status = 502, details = {}) {
    super(message);
    this.code = code;
    this.status = status;
    this.details = details;
  }
}

// -------------------- WMS - quan ly kho --------------------

/**
 * Tra ton kho mot san pham.
 * WMS tra ve: ma_hang, ten_hang, so_luong_ton, so_luong_giu, kha_dung, kho
 * Nhom dich sang ten chuan o duoi.
 */
async function getStock(sku) {
  try {
    const { data } = await http.get(`${process.env.WMS_URL}/api/v1/wms/inventory/${sku}`);

    // Dich ten tieng Viet cua WMS sang ten chuan (Canonical Data Model)
    return {
      sku: data.ma_hang,
      name: data.ten_hang,
      availableStock: data.kha_dung,
      warehouseId: data.kho
    };
  } catch (err) {
    if (err.response?.status === 404) {
      throw new SystemApiError('SKU_NOT_FOUND', `Khong tim thay san pham ${sku}`, 404, { sku });
    }
    throw new SystemApiError('WMS_UNAVAILABLE', 'WMS khong phan hoi', 503, { sku });
  }
}

/**
 * Giu hang trong kho. Tra ve reservationId - PHAI LUU LAI de con hoan tac.
 * WMS bao loi bang truong `errorCode`; ton kho con lai nam o `kha_dung`.
 */
async function reserveStock(sku, qty, orderId) {
  try {
    const { data } = await http.post(
      `${process.env.WMS_URL}/api/v1/wms/reservations`,
      { sku, qty, orderId }
    );
    return { reservationId: data.reservationId, sku: data.sku, qty: data.qty };
  } catch (err) {
    if (err.response?.status === 409) {
      const d = err.response.data;
      throw new SystemApiError('INSUFFICIENT_STOCK',
        `Khong du ton kho cho ${sku}`, 409,
        { sku, available: d.kha_dung, requested: qty });
    }
    if (err.response?.status === 404) {
      throw new SystemApiError('SKU_NOT_FOUND', `Khong tim thay ${sku}`, 404, { sku });
    }
    throw new SystemApiError('WMS_UNAVAILABLE', 'WMS khong phan hoi', 503, { sku });
  }
}

/** Tra hang ve kho - dung cho buoc hoan tac (Saga). WMS tra 200 ke ca khi da tra roi nen goi lai an toan. */
async function releaseStock(reservationId) {
  try {
    const { data } = await http.delete(
      `${process.env.WMS_URL}/api/v1/wms/reservations/${reservationId}`
    );
    return { reservationId: data.reservationId, status: data.status };
  } catch (err) {
    if (err.response?.status === 404) {
      throw new SystemApiError('RESERVATION_NOT_FOUND',
        `Khong tim thay phieu giu hang ${reservationId}`, 404, { reservationId });
    }
    throw new SystemApiError('WMS_UNAVAILABLE', 'WMS khong phan hoi', 503, { reservationId });
  }
}

// -------------------- TMS - van chuyen --------------------

/**
 * Tao van don.
 * CANH BAO: he thong TMS KHONG chong trung. Goi 2 lan cung orderId
 * se tao ra 2 van don khac nhau. Viec chong trung nam o consumer (consumers.js),
 * khong nam o day - System API chi la lop dich, khong chua logic nghiep vu.
 * TMS bao loi bang cap truong { code, msg } (khac han WMS va CRM).
 */
async function createShipment(orderId, address, items) {
  if (faults.tmsDown) {
    throw new SystemApiError('TMS_UNAVAILABLE', 'TMS khong phan hoi', 503, { orderId, simulated: true });
  }
  try {
    const { data } = await http.post(
      `${process.env.TMS_URL}/api/v1/tms/shipments`,
      { orderId, address, items }
    );
    return { shipmentId: data.shipmentId, trackingNo: data.trackingNo, status: data.status };
  } catch (err) {
    if (err.response?.status === 400) {
      throw new SystemApiError('SHIPMENT_REJECTED',
        err.response.data?.msg || 'TMS tu choi yeu cau', 400, { orderId, tmsCode: err.response.data?.code });
    }
    throw new SystemApiError('TMS_UNAVAILABLE', 'TMS khong phan hoi', 503, { orderId });
  }
}

/** Huy van don - dung cho buoc hoan tac */
async function cancelShipment(shipmentId) {
  try {
    const { data } = await http.delete(
      `${process.env.TMS_URL}/api/v1/tms/shipments/${shipmentId}`
    );
    return { shipmentId: data.shipmentId, status: data.status };
  } catch (err) {
    if (err.response?.status === 404) {
      throw new SystemApiError('SHIPMENT_NOT_FOUND',
        `Khong tim thay van don ${shipmentId}`, 404, { shipmentId });
    }
    throw new SystemApiError('TMS_UNAVAILABLE', 'TMS khong phan hoi', 503, { shipmentId });
  }
}

// -------------------- CRM - khach hang --------------------

/**
 * Cong diem thuong.
 * LUU Y: gui vao ten truong la "points" nhung CRM tra ve "diem_hien_tai"
 * va "hang_thanh_vien" -> dich sang totalPoints va tier.
 */
async function addLoyaltyPoints(customerId, points, orderId) {
  try {
    const { data } = await http.put(
      `${process.env.CRM_URL}/api/v1/crm/customers/${customerId}/points`,
      { points, orderId }
    );
    return {
      customerId: data.customerId,
      totalPoints: data.diem_hien_tai,
      tier: data.hang_thanh_vien
    };
  } catch (err) {
    if (err.response?.status === 404) {
      throw new SystemApiError('CUSTOMER_NOT_FOUND',
        `Khong tim thay khach hang ${customerId}`, 404, { customerId });
    }
    if (err.response?.status === 400) {
      throw new SystemApiError('INVALID_POINTS',
        err.response.data?.message || 'CRM tu choi so diem', 400, { customerId, points });
    }
    throw new SystemApiError('CRM_UNAVAILABLE', 'CRM khong phan hoi', 503, { customerId });
  }
}

// -------------------- PAYMENT - thanh toan --------------------

/** Thu tien. Dat PAYMENT_ALWAYS_FAIL=true trong compose de thu duong loi. */
async function charge(orderId, amount) {
  try {
    const { data } = await http.post(
      `${process.env.PAYMENT_URL}/api/v1/payments`,
      { orderId, amount, method: 'CARD' }
    );
    return { paymentId: data.paymentId, status: data.status };
  } catch (err) {
    if (err.response?.status === 402) {
      throw new SystemApiError('PAYMENT_DECLINED', 'Thanh toan bi tu choi', 402,
        { orderId, reason: err.response.data?.reason });
    }
    if (err.response?.status === 400) {
      throw new SystemApiError('PAYMENT_BAD_REQUEST',
        err.response.data?.message || 'Payment tu choi yeu cau', 400, { orderId });
    }
    throw new SystemApiError('PAYMENT_UNAVAILABLE', 'Payment khong phan hoi', 503, { orderId });
  }
}

/** Hoan tien - dung cho buoc hoan tac neu da thu tien ma cac buoc sau that bai */
async function refund(paymentId) {
  try {
    const { data } = await http.post(
      `${process.env.PAYMENT_URL}/api/v1/payments/${paymentId}/refund`
    );
    return { paymentId: data.paymentId, status: data.status };
  } catch (err) {
    if (err.response?.status === 404) {
      throw new SystemApiError('PAYMENT_NOT_FOUND', `Khong tim thay giao dich ${paymentId}`, 404, { paymentId });
    }
    throw new SystemApiError('PAYMENT_UNAVAILABLE', 'Payment khong phan hoi', 503, { paymentId });
  }
}

// -------------------- Kiem tra suc khoe 4 he thong --------------------

async function checkLegacyHealth() {
  const targets = {
    wms: process.env.WMS_URL,
    tms: process.env.TMS_URL,
    crm: process.env.CRM_URL,
    payment: process.env.PAYMENT_URL
  };
  const result = {};
  await Promise.all(Object.entries(targets).map(async ([name, url]) => {
    try {
      if (name === 'tms' && faults.tmsDown) throw new Error('simulated');
      await http.get(`${url}/health`, { timeout: 1500 });
      result[name] = 'UP';
    } catch {
      result[name] = 'DOWN';
    }
  }));
  return result;
}

module.exports = {
  SystemApiError,
  getStock, reserveStock, releaseStock,
  createShipment, cancelShipment,
  addLoyaltyPoints, charge, refund,
  checkLegacyHealth, setFault, getFaults
};
