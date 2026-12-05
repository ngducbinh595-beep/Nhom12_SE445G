// ============================================================
//  AI MAPPER - Scenario 5
//  Dung LLM de chuyen du lieu POS cu (ten truong lung tung) sang
//  Canonical Data Model. AI chi DE XUAT; moi ket qua phai qua kiem tra
//  truoc khi he thong dung - vi AI hay tra thieu truong, sai kieu,
//  kem van ban thua, hoac BIA ra gia tri khong co trong du lieu goc.
// ============================================================

const axios = require('axios');

// Canonical Data Model cua dong hang. `name` khong bat buoc vi POS cu thuong khong co ten.
const CANONICAL = {
  sku:       { type: 'string',  required: true },
  name:      { type: 'string',  required: false },
  quantity:  { type: 'integer', required: true },
  unitPrice: { type: 'integer', required: true }
};

const PROVIDER = () => (process.env.AI_PROVIDER || 'ollama').toLowerCase();
const OLLAMA_URL = () => process.env.OLLAMA_URL || 'http://host.docker.internal:11434';
const OLLAMA_MODEL = () => process.env.OLLAMA_MODEL || 'llama3.2:3b';
const OPENAI_MODEL = () => process.env.OPENAI_MODEL || 'gpt-4o-mini';
const MAX_ATTEMPTS = () => Number(process.env.AI_MAX_ATTEMPTS || 2);
const CALL_TIMEOUT_MS = () => Number(process.env.AI_TIMEOUT_MS || 45000);

class AiMappingError extends Error {
  constructor(code, message, status, details = {}) {
    super(message);
    this.code = code; this.status = status; this.details = details;
  }
}

// ---------------- Goi mo hinh ----------------

const SYSTEM_PROMPT =
  'Ban la cong cu chuyen doi du lieu. Chi tra ve MOT doi tuong JSON hop le, khong giai thich, khong markdown.';

function buildUserPrompt(legacyText, feedback) {
  return [
    'Chuyen du lieu ban hang tu POS cu sang Canonical Data Model.',
    'Canonical Data Model gom dung 4 truong:',
    '  sku       : ma san pham (chuoi), vi du "SKU123". POS cu co the goi la MA_SP, MaSP, item_code...',
    '  name      : ten san pham (chuoi), POS cu co the goi la TEN_SP...',
    '  quantity  : so luong (SO NGUYEN), POS cu co the goi la SOLUONG, So_Luong, qty...',
    '  unitPrice : don gia bang dong VND (SO NGUYEN, khong dau cham/phay), POS cu goi la GIABAN, price_vnd...',
    'Quy tac:',
    '  - Chi dung thong tin CO TRONG du lieu goc. TUYET DOI khong tu bia gia tri.',
    '  - Truong nao khong co trong du lieu goc thi de null.',
    '  - So viet dang chuoi hoac co dau cham ngan cach nghin ("1.250.000") phai doi thanh so nguyen (1250000).',
    '  - Bo qua truong khong thuoc Canonical Data Model (ngay ban, ...).',
    `Du lieu POS cu:\n${legacyText}`,
    feedback ? `\nLan truoc ban tra ve ket qua khong dung vi: ${feedback}. Hay sua lai.` : '',
    'Tra ve JSON dang {"sku":...,"name":...,"quantity":...,"unitPrice":...}'
  ].join('\n');
}

async function callOllama(userPrompt) {
  const { data } = await axios.post(`${OLLAMA_URL()}/api/chat`, {
    model: OLLAMA_MODEL(),
    format: 'json',            // BAT BUOC - ep model tra ve JSON thuan
    stream: false,
    options: { temperature: 0 },
    messages: [
      { role: 'system', content: SYSTEM_PROMPT },
      { role: 'user', content: userPrompt }
    ]
  }, { timeout: CALL_TIMEOUT_MS() });
  return data?.message?.content;
}

async function callOpenAI(userPrompt) {
  if (!process.env.OPENAI_API_KEY) {
    throw new AiMappingError('AI_UNAVAILABLE', 'Thieu OPENAI_API_KEY', 503, { provider: 'openai' });
  }
  const { data } = await axios.post('https://api.openai.com/v1/chat/completions', {
    model: OPENAI_MODEL(),
    temperature: 0,
    response_format: { type: 'json_object' },
    messages: [
      { role: 'system', content: SYSTEM_PROMPT },
      { role: 'user', content: userPrompt }
    ]
  }, {
    timeout: CALL_TIMEOUT_MS(),
    headers: { Authorization: `Bearer ${process.env.OPENAI_API_KEY}` }
  });
  return data?.choices?.[0]?.message?.content;
}

async function callModel(userPrompt) {
  try {
    return PROVIDER() === 'openai' ? await callOpenAI(userPrompt) : await callOllama(userPrompt);
  } catch (err) {
    if (err instanceof AiMappingError) throw err;
    const remote = err.response?.data?.error;
    throw new AiMappingError('AI_UNAVAILABLE', 'Khong goi duoc dich vu AI', 503, {
      provider: PROVIDER(),
      reason: (typeof remote === 'string' ? remote : remote?.message) || err.code || err.message
    });
  }
}

// ---------------- Kiem tra ket qua AI ----------------

/** Lay JSON tu van ban AI tra ve - chiu duoc ```json ... ``` va van ban thua quanh no */
function extractJson(text) {
  if (typeof text !== 'string' || !text.trim()) return null;
  const tryParse = (s) => { try { const v = JSON.parse(s); return v && typeof v === 'object' && !Array.isArray(v) ? v : null; } catch { return null; } };

  let v = tryParse(text.trim());
  if (v) return v;
  const fenced = text.match(/```(?:json)?\s*([\s\S]*?)```/i);
  if (fenced && (v = tryParse(fenced[1].trim()))) return v;
  const a = text.indexOf('{'), b = text.lastIndexOf('}');
  if (a !== -1 && b > a && (v = tryParse(text.slice(a, b + 1)))) return v;
  return null;
}

/**
 * Doi mot gia tri ve so nguyen.
 *   2 -> 2 ; "2" -> 2 ; "1.250.000" -> 1250000 ; "1,250,000" -> 1250000 ; "890000 VND" -> 890000
 * Tra ve NaN neu khong hieu duoc (khong doan).
 */
function toInteger(v) {
  if (typeof v === 'number') return Number.isFinite(v) && Number.isInteger(v) ? v : NaN;
  if (typeof v !== 'string') return NaN;
  const s = v.replace(/(vnd|vnđ|₫|đ)/gi, '').replace(/\s+/g, '');
  if (/^\d{1,3}([.,]\d{3})+$/.test(s)) return Number(s.replace(/[.,]/g, ''));   // dau cham/phay ngan cach nghin
  if (/^\d+$/.test(s)) return Number(s);
  return NaN;
}

/** Moi con so xuat hien trong du lieu goc (da chuan hoa) - de doi chieu chong AI bia */
function numbersIn(legacyText) {
  const set = new Set();
  for (const tok of legacyText.match(/\d[\d.,]*/g) || []) {
    const clean = tok.replace(/[.,]+$/, '');
    // thu ca cum ("1.250.000") lan tung manh khi dau phay chi la dau ngan cach phan tu ("1,2")
    for (const piece of [clean, ...clean.split(',')]) {
      const n = toInteger(piece);
      if (!Number.isNaN(n)) set.add(n);
    }
  }
  return set;
}

/**
 * Chuan hoa + kiem tra. Tra ve { value } neu hop le, hoac { problems, retryable }.
 *   missing  : truong bat buoc thieu (AI noi thang la khong co) -> khong thu lai, vi du lieu goc that su thieu
 *   invalid  : sai kieu / sai khoang gia tri / khong co trong du lieu goc -> dang thu lai
 */
function validate(raw, legacyText) {
  const missing = [];
  const invalid = [];
  const out = {};

  for (const [field, rule] of Object.entries(CANONICAL)) {
    const v = raw[field];
    const absent = v === undefined || v === null || (typeof v === 'string' && v.trim() === '');
    if (absent) {
      if (rule.required) missing.push(field); else out[field] = null;
      continue;
    }
    if (rule.type === 'string') {
      if (typeof v !== 'string' && typeof v !== 'number') { invalid.push(`${field} phai la chuoi`); continue; }
      out[field] = String(v).trim();
    } else {
      const n = toInteger(v);
      if (Number.isNaN(n)) { invalid.push(`${field} khong phai so nguyen hop le (${JSON.stringify(v)})`); continue; }
      out[field] = n;
    }
  }

  if (typeof out.quantity === 'number' && out.quantity < 1) invalid.push('quantity phai >= 1');
  if (typeof out.unitPrice === 'number' && out.unitPrice < 0) invalid.push('unitPrice khong duoc am');

  // Doi chieu voi du lieu goc: gia tri AI tra ve phai THUC SU co trong du lieu dau vao
  if (out.sku && !legacyText.toLowerCase().includes(out.sku.toLowerCase())) {
    invalid.push(`sku "${out.sku}" khong co trong du lieu goc`);
  }
  // Ten la truong tuy chon: AI hay bia ten khi POS cu khong co. Ten khong co trong goc -> bo (null), khong tu choi ca don.
  const warnings = [];
  if (out.name && !legacyText.toLowerCase().includes(out.name.toLowerCase())) {
    warnings.push(`name "${out.name}" khong co trong du lieu goc, da bo`);
    out.name = null;
  }
  const nums = numbersIn(legacyText);
  for (const f of ['quantity', 'unitPrice']) {
    if (typeof out[f] === 'number' && !nums.has(out[f])) {
      invalid.push(`${f}=${out[f]} khong co trong du lieu goc`);
    }
  }

  if (invalid.length) return { problems: { invalid, missing }, retryable: true };
  if (missing.length) return { problems: { invalid, missing }, retryable: false };
  return { value: out, warnings };
}

// ---------------- Ham chinh ----------------

/**
 * @param legacy object (JSON) hoac chuoi (XML/van ban) tu POS cu
 * @returns { output, meta }
 * @throws AiMappingError (400 | 422 | 503)
 */
async function mapLegacyRecord(legacy) {
  const legacyText = typeof legacy === 'string' ? legacy.trim() : JSON.stringify(legacy ?? {});
  if (!legacyText || legacyText === '{}') {
    throw new AiMappingError('VALIDATION_ERROR', 'Can gui du lieu POS cu de anh xa', 400);
  }

  const started = Date.now();
  let feedback = '';
  let lastRaw = null;
  let lastProblems = null;
  const attempts = MAX_ATTEMPTS();

  for (let attempt = 1; attempt <= attempts; attempt++) {
    const text = await callModel(buildUserPrompt(legacyText, feedback));
    lastRaw = text;

    const parsed = extractJson(text);
    if (!parsed) {
      feedback = 'khong phai JSON hop le';
      lastProblems = { invalid: ['phan hoi khong phai JSON'], missing: [] };
      continue;
    }
    lastRaw = parsed;

    const res = validate(parsed, legacyText);
    if (res.value) {
      return {
        output: res.value,
        meta: {
          provider: PROVIDER(),
          model: PROVIDER() === 'openai' ? OPENAI_MODEL() : OLLAMA_MODEL(),
          attempts: attempt,
          elapsedMs: Date.now() - started,
          warnings: res.warnings
        }
      };
    }

    lastProblems = res.problems;
    if (!res.retryable) break;     // thieu that su -> hoi lai AI cung khong sinh ra du lieu
    feedback = res.problems.invalid.join('; ');
  }

  const { invalid = [], missing = [] } = lastProblems || {};
  const message = missing.length && !invalid.length
    ? `AI tra ve thieu truong: ${missing.join(', ')}`
    : `AI tra ve ket qua khong hop le: ${invalid.join('; ')}`;
  throw new AiMappingError('AI_INVALID_OUTPUT', message, 422, {
    missing, invalid, raw: lastRaw, elapsedMs: Date.now() - started
  });
}

module.exports = {
  mapLegacyRecord, AiMappingError, CANONICAL,
  // xuat de test
  extractJson, toInteger, validate
};
