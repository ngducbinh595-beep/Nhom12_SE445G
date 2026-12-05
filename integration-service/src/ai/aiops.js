// ============================================================
//  AIOPS - PHAN TICH LOG (De bai, muc 4.2, ung dung 2)
//  Lay 20 dong log gan nhat (bo dong healthcheck/polling), hoi LLM nguyen nhan va cach khac phuc.
//  Kiem soat dau ra giong cac phan AI khac:
//    - severity phai la mot trong info | warning | critical
//    - cause va suggestion la chuoi khong rong
//    - evidence (bang chung) phai la dong log THAT; dong bia bi loai
//  Neu khong co dau hieu loi thi KHONG goi AI. Neu AI khong goi duoc thi tra goi y theo luat co dinh.
// ============================================================

const logbuffer = require('../observability/logbuffer');
const { chatJson, provider, modelName } = require('./llm');
const { extractJson } = require('./mapper');

const ERROR_RE = /error|loi\b|that bai|bo cuoc|dlq|khong ket noi|khong phan hoi|unavailable|timeout|econn|mat ket noi|declined|tu choi/i;
const SEVERITIES = ['info', 'warning', 'critical'];

// Luat co dinh dua tren chinh cac dong log cua he thong nay
const RULES = [
  { re: /mat ket noi RabbitMQ|khong ket noi duoc RabbitMQ|BROKER_UNAVAILABLE|RabbitMQ chua san sang/i, severity: 'critical',
    cause: 'Integration Service mat ket noi RabbitMQ.',
    suggestion: 'Kiem tra container: docker compose ps. Neu rabbitmq tat: docker compose start rabbitmq. Service tu noi lai va gan lai consumer; tao don trong luc do se tra 503 va duoc hoan tac.' },
  { re: /tu choi X-API-Key|HTTP 401/i, severity: 'critical',
    cause: 'He thong cu tu choi khoa X-API-Key: service goi sai hoac thieu khoa.',
    suggestion: 'Dat dung LEGACY_API_KEY (file .env) trung voi API_KEY cua mock, roi docker compose up -d. Neu khong can bao mat lop trong, bo SECURE_LEGACY=true.' },
  { re: /bo cuoc sau \d+ lan.*DLQ|-> DLQ/i, severity: 'critical',
    cause: 'Mot tin nhan da that bai het so lan thu lai va nam trong orders.dlq.',
    suggestion: 'Tim he thong dich dang loi trong dong log ngay truoc do (thuong la TMS), bat lai, roi POST /api/v1/admin/dlq/replay hoac bam "Xu ly lai" tren Dashboard.' },
  { re: /TMS khong phan hoi/i, severity: 'warning',
    cause: 'TMS khong tra loi: container dung hoac mang loi.',
    suggestion: 'docker compose start mock-tms. Don dang cho retry (toi da 3 lan) se tu thanh cong neu TMS song lai kip; neu khong, tin vao DLQ de xu ly lai sau.' },
  { re: /WMS khong phan hoi/i, severity: 'critical',
    cause: 'WMS khong tra loi nen khong kiem duoc ton kho.',
    suggestion: 'Kiem tra mock-wms (docker compose ps, docker compose logs mock-wms). Tra ton kho va tao don se tra 503 cho den khi WMS song lai.' },
  { re: /CRM khong phan hoi/i, severity: 'warning',
    cause: 'CRM khong tra loi nen chua cong diem.',
    suggestion: 'Bat lai mock-crm. Tin cong diem se duoc thu lai va neu can nam trong DLQ.' },
  { re: /PAYMENT_UNAVAILABLE|Payment khong phan hoi/i, severity: 'critical',
    cause: 'Payment khong tra loi nen khong thu duoc tien.',
    suggestion: 'Kiem tra mock-payment. Don dang tao se bi hoan tac (tra hang ve kho).' },
  { re: /PAYMENT_DECLINED|tu choi/i, severity: 'warning',
    cause: 'Thanh toan bi tu choi.',
    suggestion: 'Kiem tra bien PAYMENT_ALWAYS_FAIL cua mock-payment. Hang da giu duoc tra ve kho tu dong (Saga).' },
  { re: /hoan tac that bai/i, severity: 'critical',
    cause: 'Mot buoc hoan tac (tra hang hoac hoan tien) that bai, du lieu co the lech.',
    suggestion: 'Doi chieu phieu giu hang trong WMS va giao dich trong Payment cho don nay va xu ly tay.' }
];

function matchRule(lines) {
  for (let i = lines.length - 1; i >= 0; i--) {
    const rule = RULES.find(r => r.re.test(lines[i]));
    if (rule) return { rule, line: lines[i] };
  }
  return null;
}

function ruleResult(lines, extra = {}) {
  const hit = matchRule(lines);
  const evidence = hit ? [hit.line] : lines.filter(l => ERROR_RE.test(l)).slice(-2);
  return {
    severity: hit ? hit.rule.severity : 'warning',
    cause: hit ? hit.rule.cause : 'Log co dong loi nhung khong khop luat nao da biet.',
    suggestion: hit ? hit.rule.suggestion : 'Doc cac dong loi duoc trich ben duoi va chay docker compose logs integration-service de xem them.',
    evidence,
    ...extra
  };
}

async function analyze({ lines: n = 20 } = {}) {
  const lines = logbuffer.recent(Math.min(Math.max(Number(n) || 20, 5), 50));
  const base = { logLines: lines.length, analyzedAt: new Date().toISOString() };

  if (!lines.some(l => ERROR_RE.test(l))) {
    return { ...base, severity: 'info', source: 'rule',
      cause: 'Khong thay dau hieu loi trong cac dong log gan nhat.',
      suggestion: 'Khong can xu ly.', evidence: [] };
  }

  const started = Date.now();
  const prompt = [
    'Ban la ky su van hanh he thong. Day la cac dong log gan nhat cua Integration Service:',
    lines.map((l, i) => `${i + 1}. ${l}`).join('\n'),
    '',
    'Hay xac dinh van de dang xay ra. Tra ve JSON dang:',
    '{"severity":"info|warning|critical","cause":"nguyen nhan goc, mot hai cau","suggestion":"cach khac phuc cu the, mot hai cau","evidence":["chep NGUYEN VAN 1-3 dong log lam bang chung"]}',
    'Chi dung thong tin co trong log. Khong bia.'
  ].join('\n');

  try {
    const text = await chatJson('Ban la cong cu AIOps. Chi tra ve JSON hop le, khong giai thich.', prompt);
    const j = extractJson(text);
    if (!j) throw Object.assign(new Error('phan hoi khong phai JSON'), { code: 'AI_INVALID_OUTPUT' });

    const severity = String(j.severity || '').toLowerCase();
    if (!SEVERITIES.includes(severity)) throw Object.assign(new Error(`severity "${j.severity}" khong hop le`), { code: 'AI_INVALID_OUTPUT' });
    const text1 = v => (typeof v === 'string' && v.trim() ? v.trim().slice(0, 600) : null);
    const cause = text1(j.cause), suggestion = text1(j.suggestion);
    if (!cause || !suggestion) throw Object.assign(new Error('thieu cause hoac suggestion'), { code: 'AI_INVALID_OUTPUT' });

    // Bang chung phai la dong log that
    const claimed = Array.isArray(j.evidence) ? j.evidence.filter(e => typeof e === 'string') : [];
    const real = claimed.filter(e => lines.some(l => l.includes(e.trim())));
    const dropped = claimed.length - real.length;
    const evidence = real.length ? real.slice(0, 3) : lines.filter(l => ERROR_RE.test(l)).slice(-2);

    return { ...base, severity, cause, suggestion, evidence, source: 'ai',
      provider: provider(), model: modelName(), elapsedMs: Date.now() - started,
      warnings: dropped ? [`Da loai ${dropped} dong bang chung khong co trong log`] : [] };
  } catch (err) {
    // AI khong dung duoc (khong goi duoc / tra rac): van tra loi duoc theo luat, nhung ghi ro nguon
    return ruleResult(lines, { ...base, source: 'rule-fallback', aiError: err.code || 'AI_ERROR', aiMessage: err.message });
  }
}

module.exports = { analyze, RULES };
