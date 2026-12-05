// ============================================================
//  CAC CONSUMER - nghe su kien va lam viec cua minh
//  Chung chay SONG SONG, khong doi nhau.
//
//  CHONG TRUNG co 2 lop:
//   1) messaging/index.js: nho "hang-doi:eventId" da xu ly xong -> cung su kien khong chay lai.
//   2) File nay: nho theo orderId. Lop nay cuu truong hop kho hon: handler da goi
//      he thong cu thanh cong nhung buoc SAU DO loi -> tin duoc phat lai (cung eventId,
//      nhung eventId chua duoc ghi nho vi handler chua xong). Neu khong co lop 2,
//      TMS se tao van don thu hai, CRM se cong diem lan nua.
// ============================================================

const systemApi = require('../system-api');
const orders = require('./orders');

// orderId -> ket qua da lam o he thong cu. TODO CS03: chuyen sang bang processed_events (PostgreSQL).
const shipmentsByOrder = new Map();
const pointsByOrder = new Map();

/** 1 diem cho moi 10.000 dong */
const POINT_UNIT = 10000;

async function registerAll(messaging) {

  // --- Consumer 1: TMS tao van don ---
  await messaging.consume('tms.order-created', 'order.created', async (data, event) => {
    // TMS KHONG tu chong trung (da kiem chung: goi 2 lan -> 2 ma van don khac nhau),
    // nen phai chan o day.
    let shipment = shipmentsByOrder.get(data.orderId);
    if (shipment) {
      console.log(`[tms] don ${data.orderId} da co van don ${shipment.shipmentId}, khong tao them`);
    } else {
      shipment = await systemApi.createShipment(data.orderId, data.address, data.items);
      shipmentsByOrder.set(data.orderId, shipment);   // ghi nho NGAY sau khi TMS tra loi
      console.log(`[tms] da tao van don ${shipment.shipmentId} cho ${data.orderId}`);
    }

    orders.updateStatus(data.orderId, 'CONFIRMED', {
      shipmentId: shipment.shipmentId,
      trackingNo: shipment.trackingNo,
      lastError: null
    });
  }, {
    // Bo cuoc -> don nam trong DLQ cho nguoi xu ly. Danh dau de Dashboard thay.
    onDeadLetter: (data, event, err) => {
      orders.updateStatus(data.orderId, 'SHIPMENT_FAILED', { lastError: err.message });
    }
  });

  // --- Consumer 2: CRM cong diem thuong ---
  await messaging.consume('crm.order-created', 'order.created', async (data, event) => {
    let result = pointsByOrder.get(data.orderId);
    if (result) {
      console.log(`[crm] don ${data.orderId} da cong diem roi, khong cong them`);
      return;
    }

    const diem = Math.floor(data.totalAmount / POINT_UNIT);
    if (diem <= 0) {
      console.log(`[crm] don ${data.orderId} qua nho, khong du de cong diem`);
      pointsByOrder.set(data.orderId, { points: 0 });
      return;
    }

    const crm = await systemApi.addLoyaltyPoints(data.customerId, diem, data.orderId);
    pointsByOrder.set(data.orderId, { points: diem, ...crm });
    orders.patchOrder(data.orderId, {
      loyaltyPoints: diem, loyaltyTotal: crm.totalPoints, loyaltyTier: crm.tier
    });
    console.log(`[crm] da cong ${diem} diem cho ${data.customerId}`);
  }, {
    onDeadLetter: (data, event, err) => {
      orders.patchOrder(data.orderId, { loyaltyError: err.message });
    }
  });

  // --- Consumer 3: tuy chon - gui thong bao cho khach ---
  // Bo comment de thay them mot hang doi nhan CUNG su kien (fan-out), khong anh huong TMS/CRM.
  // await messaging.consume('notify.order-created', 'order.created', async (data) => {
  //   console.log(`[notify] Da gui thong bao cho don ${data.orderId}`);
  // });
}

module.exports = { registerAll };
