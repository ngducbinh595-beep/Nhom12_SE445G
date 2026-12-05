// ============================================================
//  MESSAGING - ket noi RabbitMQ
//  Publisher phat su kien, Consumer nhan su kien.
//  Day la trai tim cua tich hop bat dong bo (Scenario 1 va 3).
// ============================================================

const amqp = require('amqplib');
const crypto = require('crypto');

const EXCHANGE = 'retail.events';
const DLX = 'retail.dlx';
const DLQ = 'orders.dlq';
const MAX_RETRY = 3;

let connection = null;
let channel = null;          // confirm channel: moi publish deu cho broker xac nhan
let ready = false;           // true sau khi cac consumer da khai bao hang doi lan dau
let reconnecting = false;

const registrations = [];    // cac consumer da dang ky - de gan lai sau khi mat ket noi
const processed = new Set(); // "ten-hang-doi:eventId" da xu ly xong (chong trung, Scenario 3)
const failures = new Map();  // "ten-hang-doi:eventId" -> thong bao loi cuoi cung (hien tren Dashboard)

const sleep = (ms) => new Promise(r => setTimeout(r, ms));

function brokerError(message) {
  const e = new Error(message);
  e.code = 'BROKER_UNAVAILABLE';
  e.status = 503;
  return e;
}

/** Ket noi RabbitMQ, tu thu lai neu broker chua san sang */
async function connect(retries = 10) {
  for (let i = 1; i <= retries; i++) {
    try {
      const conn = await amqp.connect(process.env.RABBITMQ_URL);
      const ch = await conn.createConfirmChannel();

      // Exchange chinh va exchange chua tin nhan hong
      await ch.assertExchange(EXCHANGE, 'topic', { durable: true });
      await ch.assertExchange(DLX, 'topic', { durable: true });

      // Hang doi chua tin nhan that bai (Scenario 3)
      await ch.assertQueue(DLQ, { durable: true });
      await ch.bindQueue(DLQ, DLX, '#');

      conn.on('error', (err) => console.error('[messaging] loi ket noi:', err.message));
      conn.on('close', () => {
        if (connection !== conn) return;
        connection = null;
        channel = null;
        console.warn('[messaging] mat ket noi RabbitMQ, se tu noi lai');
        scheduleReconnect();
      });

      connection = conn;
      channel = ch;
      console.log('[messaging] da ket noi RabbitMQ');
      return channel;
    } catch (err) {
      console.log(`[messaging] chua ket noi duoc (lan ${i}/${retries}), thu lai sau 3s`);
      await sleep(3000);
    }
  }
  throw new Error('Khong ket noi duoc RabbitMQ');
}

/** Mat ket noi giua chung -> noi lai va gan lai moi consumer da dang ky */
function scheduleReconnect() {
  if (reconnecting) return;
  reconnecting = true;
  (async () => {
    while (!connection) {
      try {
        await connect(5);
        for (const reg of registrations) await attach(reg);
        console.log('[messaging] da noi lai va gan lai consumer');
      } catch (err) {
        console.error('[messaging] noi lai that bai, thu tiep:', err.message);
      }
    }
    reconnecting = false;
  })();
}

/** Danh dau da khai bao xong hang doi - tu day publish moi duoc phep (tranh mat tin luc khoi dong) */
function markReady() { ready = true; }

/** Vo su kien chuan - moi su kien deu co cac truong nay */
function makeEvent(eventType, data, correlationId) {
  return {
    eventId: crypto.randomUUID(),
    eventType,
    schemaVersion: '1.0',
    occurredAt: new Date().toISOString(),
    correlationId: correlationId || crypto.randomUUID(),
    data
  };
}

/** Gui mot tin nhan va CHO broker xac nhan da nhan (publisher confirm) */
function publishConfirmed(exchange, routingKey, content, options) {
  return new Promise((resolve, reject) => {
    channel.publish(exchange, routingKey, content, options, (err) => (err ? reject(err) : resolve()));
  });
}

function sendToQueueConfirmed(queue, content, options) {
  return new Promise((resolve, reject) => {
    channel.sendToQueue(queue, content, options, (err) => (err ? reject(err) : resolve()));
  });
}

/** Phat mot su kien vao exchange */
async function publish(eventType, data, correlationId) {
  if (!channel || !ready) throw brokerError('RabbitMQ chua san sang, thu lai sau');
  const event = makeEvent(eventType, data, correlationId);
  try {
    await publishConfirmed(
      EXCHANGE,
      eventType,
      Buffer.from(JSON.stringify(event)),
      { persistent: true, contentType: 'application/json' }
    );
  } catch (err) {
    throw brokerError(`Khong phat duoc su kien ${eventType}: ${err.message}`);
  }
  console.log(`[publish] ${eventType} eventId=${event.eventId}`);
  return event;
}

/** Loi 4xx (tru 408/429) la loi VINH VIEN - thu lai cung vo ich (vi du khach hang khong ton tai) */
function isPermanent(err) {
  const s = err && err.status;
  return Number.isInteger(s) && s >= 400 && s < 500 && s !== 408 && s !== 429;
}

/**
 * Dang ky mot consumer.
 * Tu dong thu lai MAX_RETRY lan, that bai het thi day vao DLQ.
 *
 * @param queueName  ten hang doi, vi du 'tms.order-created'
 * @param routingKey khoa dinh tuyen, vi du 'order.created'
 * @param handler    async (data, event) => {}  - nem loi neu that bai
 * @param options    { onDeadLetter(data, event, err) } - goi khi bo cuoc, de cap nhat trang thai don
 */
async function consume(queueName, routingKey, handler, options = {}) {
  if (!channel) throw new Error('Chua ket noi RabbitMQ');
  const reg = { queueName, routingKey, handler, options };
  registrations.push(reg);
  await attach(reg);
}

async function attach({ queueName, routingKey, handler, options }) {
  const ch = channel;

  await ch.assertQueue(queueName, {
    durable: true,
    deadLetterExchange: DLX
  });
  await ch.bindQueue(queueName, EXCHANGE, routingKey);
  await ch.prefetch(1);

  ch.consume(queueName, async (msg) => {
    if (!msg) return;
    const attempt = (msg.properties.headers?.['x-attempt'] ?? 0) + 1;
    let event;

    try {
      event = JSON.parse(msg.content.toString());
    } catch {
      console.error(`[${queueName}] body khong phai JSON, day thang vao DLQ`);
      return ch.nack(msg, false, false);
    }

    // Chong trung (Scenario 3): moi hang doi co "so tay" rieng, vi cung mot su kien
    // duoc giao cho CA TMS lan CRM - dung chung khoa thi CRM xong se chan luon TMS.
    const dedupKey = `${queueName}:${event.eventId}`;
    if (processed.has(dedupKey)) {
      console.log(`[${queueName}] da xu ly ${event.eventId} truoc do, bo qua`);
      return ch.ack(msg);
    }

    try {
      await handler(event.data, event);
      processed.add(dedupKey);
      failures.delete(dedupKey);
      ch.ack(msg);
      console.log(`[${queueName}] xu ly xong eventId=${event.eventId}`);
    } catch (err) {
      failures.set(dedupKey, err.message);

      if (isPermanent(err) || attempt >= MAX_RETRY) {
        const why = isPermanent(err) ? 'loi vinh vien, khong thu lai' : `bo cuoc sau ${attempt} lan`;
        console.error(`[${queueName}] ${why}: ${err.message} -> DLQ`);
        if (options.onDeadLetter) {
          try { options.onDeadLetter(event.data, event, err); } catch { /* khong de hook lam hong luong chinh */ }
        }
        ch.nack(msg, false, false);     // false cuoi = khong requeue -> vao DLQ
      } else {
        console.warn(`[${queueName}] that bai lan ${attempt}: ${err.message}, se thu lai`);
        await sleep(2000 * attempt);    // cho lau dan: 2s, 4s. Tin cu van dang "chua ack" nen sap process cung khong mat.
        try {
          // Gui THANG vao hang doi nay (khong qua exchange), neu khong CRM cung nhan ban sao
          await sendToQueueConfirmed(queueName, msg.content, {
            persistent: true,
            contentType: 'application/json',
            headers: { 'x-attempt': attempt }
          });
          ch.ack(msg);                  // chi go tin cu ra SAU KHI ban thu lai da duoc broker nhan
        } catch (e) {
          console.error(`[${queueName}] khong gui lai duoc: ${e.message}; tra tin ve hang doi`);
          try { ch.nack(msg, false, true); } catch { /* kenh da dong - broker se tu tra tin */ }
        }
      }
    }
  });

  console.log(`[messaging] consumer san sang: ${queueName} <- ${routingKey}`);
}

/** Dem so tin nhan trong mot hang doi - dung cho Dashboard */
async function queueDepth(queueName) {
  if (!channel) return null;
  try {
    const q = await channel.checkQueue(queueName);
    return q.messageCount;
  } catch {
    return null;
  }
}

// ------------------------------------------------------------
//  QUAN TRI DLQ - xem va xu ly lai tin nhan that bai
//  Dung kenh RIENG de khong dong vao tin nhan dang xu ly cua consumer.
// ------------------------------------------------------------

function describeDead(msg) {
  const h = msg.properties.headers || {};
  const death = Array.isArray(h['x-death']) ? h['x-death'][0] : null;
  const originQueue = h['x-first-death-queue'] || death?.queue || null;
  let event = null;
  try { event = JSON.parse(msg.content.toString()); } catch { /* body hong */ }
  return {
    eventId: event?.eventId ?? null,
    eventType: event?.eventType ?? null,
    orderId: event?.data?.orderId ?? null,
    originQueue,
    reason: h['x-first-death-reason'] || death?.reason || null,
    lastError: originQueue && event ? (failures.get(`${originQueue}:${event.eventId}`) ?? null) : null,
    data: event?.data ?? msg.content.toString()
  };
}

/** Xem noi dung DLQ ma khong lay tin ra (kenh dong lai thi tin tu quay ve hang doi) */
async function peekDlq(limit = 50) {
  if (!connection) throw brokerError('RabbitMQ chua san sang');
  const ch = await connection.createChannel();
  try {
    const items = [];
    for (let i = 0; i < limit; i++) {
      const msg = await ch.get(DLQ, { noAck: false });
      if (!msg) break;
      items.push(describeDead(msg));
    }
    return items;
  } finally {
    await ch.close().catch(() => {});
  }
}

/**
 * Dua tin nhan tu DLQ quay lai dung hang doi da lam hong no, voi x-attempt = 0.
 * Chi go khoi DLQ SAU KHI broker xac nhan da nhan ban gui lai -> khong the mat du lieu.
 */
async function replayDlq(max = 1000) {
  if (!connection) throw brokerError('RabbitMQ chua san sang');
  const ch = await connection.createConfirmChannel();
  const result = { replayed: 0, skipped: 0, items: [] };
  try {
    for (let i = 0; i < max; i++) {
      const msg = await ch.get(DLQ, { noAck: false });
      if (!msg) break;
      const info = describeDead(msg);
      if (!info.originQueue) {               // khong biet tra ve dau -> de nguyen trong DLQ
        result.skipped++;
        continue;
      }
      await new Promise((resolve, reject) => {
        ch.sendToQueue(info.originQueue, msg.content, {
          persistent: true,
          contentType: 'application/json',
          headers: { 'x-attempt': 0, 'x-replayed': true }
        }, (err) => (err ? reject(err) : resolve()));
      });
      ch.ack(msg);
      result.replayed++;
      result.items.push({ orderId: info.orderId, eventId: info.eventId, queue: info.originQueue });
      console.log(`[dlq] da dua ${info.eventId} ve ${info.originQueue}`);
    }
    return result;
  } finally {
    await ch.close().catch(() => {});   // tin chua ack (bi bo qua) tu quay ve DLQ
  }
}

module.exports = {
  connect, publish, consume, queueDepth, markReady, peekDlq, replayDlq,
  EXCHANGE, DLX, DLQ, MAX_RETRY
};
