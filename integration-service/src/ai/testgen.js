// ============================================================
//  AI SINH TEST CASE (De bai, muc 4.2, ung dung 1)
//  Doc dac ta OpenAPI -> nho LLM de xuat test case -> KIEM TRA tung test case
//  -> tu dung Postman Collection v2.1 va file PyTest tu cac test case hop le.
//
//  Nguyen tac cua ca du an: AI chi DE XUAT. Moi test case phai qua kiem tra:
//    - thao tac (method + path) phai co that trong dac ta
//    - ma ket qua mong doi phai nam trong cac ma ma dac ta khai bao
//    - tham so duong dan phai day du; thao tac can body thi body phai la object
//  Khung Postman/PyTest do CHUONG TRINH dung, nen luon hop le du AI tra gi.
// ============================================================

const fs = require('fs');
const path = require('path');
const yaml = require('js-yaml');
const { chatJson } = require('./llm');
const { AiMappingError, extractJson } = require('./mapper');

const SPEC_FILE = process.env.OPENAPI_FILE || path.join(__dirname, '..', 'openapi.yaml');

function loadSpec() {
  return yaml.load(fs.readFileSync(SPEC_FILE, 'utf8'));
}

/** Cac thao tac duoc danh dau x-ai-testable trong dac ta */
function testableOperations(spec) {
  const ops = [];
  for (const [p, item] of Object.entries(spec.paths || {})) {
    for (const [method, op] of Object.entries(item)) {
      if (!op || typeof op !== 'object' || !op['x-ai-testable']) continue;
      const params = (op.parameters || []).filter(x => x.in === 'path');
      const bodyExample = op.requestBody?.content?.['application/json']?.example ?? null;
      ops.push({
        key: `${method.toUpperCase()} ${p}`,
        method: method.toUpperCase(),
        path: p,
        summary: op.summary || '',
        codes: Object.keys(op.responses || {}).map(Number).filter(Number.isInteger),
        pathParams: Object.fromEntries(params.map(x => [x.name, x.example ?? null])),
        needsBody: Boolean(op.requestBody?.required),
        bodyExample
      });
    }
  }
  return ops;
}

function buildPrompt(ops) {
  const describe = ops.map(o => ({
    operation: o.key,
    summary: o.summary,
    allowedStatusCodes: o.codes,
    pathParams: Object.keys(o.pathParams),
    bodyExample: o.bodyExample
  }));
  return [
    'Ban la ky su kiem thu phan mem. Sinh test case cho cac API sau.',
    'Moi API sinh 2 den 3 test case: it nhat mot truong hop thanh cong va mot truong hop loi.',
    'Moi test case la mot doi tuong gom cac truong:',
    '  operation      : chep NGUYEN VAN mot gia tri "operation" trong danh sach duoi',
    '  name           : ten ngan cua test case',
    '  pathParams     : doi tuong gia tri cho tham so duong dan (neu co), vi du {"sku":"SKU123"}',
    '  body           : doi tuong JSON gui di, hoac null neu API khong co body',
    '  expectedStatus : ma HTTP mong doi, BAT BUOC nam trong allowedStatusCodes cua API do',
    'Khong sinh test cho ma 401 va 429. Chi tra ve JSON dang {"cases":[...]}, khong giai thich.',
    `Danh sach API:\n${JSON.stringify(describe, null, 2)}`
  ].join('\n');
}

/** Tra ve { accepted, rejected }. Khong nem loi: test case xau chi bi loai, kem ly do. */
function validateCases(raw, ops) {
  const byKey = new Map(ops.map(o => [o.key, o]));
  const accepted = [];
  const rejected = [];
  const list = Array.isArray(raw?.cases) ? raw.cases : [];
  const seen = new Set();

  for (const c of list) {
    const label = `${c?.operation ?? '?'} :: ${c?.name ?? '?'}`;
    const op = byKey.get(c?.operation);
    if (!op) { rejected.push({ case: label, reason: 'operation khong co trong dac ta OpenAPI' }); continue; }
    if (typeof c.name !== 'string' || !c.name.trim()) { rejected.push({ case: label, reason: 'thieu name' }); continue; }
    if (!Number.isInteger(c.expectedStatus) || !op.codes.includes(c.expectedStatus)) {
      rejected.push({ case: label, reason: `expectedStatus ${JSON.stringify(c.expectedStatus)} khong nam trong ${JSON.stringify(op.codes)}` });
      continue;
    }
    if ([401, 429].includes(c.expectedStatus)) { rejected.push({ case: label, reason: 'khong sinh test cho 401/429 (do Gateway tra)' }); continue; }

    // tham so duong dan: lay tu AI, thieu thi dung vi du trong dac ta
    const params = {};
    let missing = null;
    for (const [k, example] of Object.entries(op.pathParams)) {
      const v = c.pathParams?.[k] ?? example;
      if (typeof v !== 'string' && typeof v !== 'number') { missing = k; break; }
      params[k] = String(v);
    }
    if (missing) { rejected.push({ case: label, reason: `thieu tham so duong dan ${missing}` }); continue; }

    let body = c.body ?? null;
    if (body !== null && (typeof body !== 'object' || Array.isArray(body))) {
      rejected.push({ case: label, reason: 'body phai la doi tuong JSON hoac null' }); continue;
    }
    if (op.method === 'GET') body = null;
    if (op.needsBody && body === null) { rejected.push({ case: label, reason: 'API bat buoc co body' }); continue; }

    const dedup = `${op.key}|${JSON.stringify(params)}|${JSON.stringify(body)}|${c.expectedStatus}`;
    if (seen.has(dedup)) { rejected.push({ case: label, reason: 'trung test case khac' }); continue; }
    seen.add(dedup);

    accepted.push({ op, name: c.name.trim(), params, body, expectedStatus: c.expectedStatus });
  }
  return { accepted, rejected };
}

const resolvePath = (p, params) => p.replace(/\{(\w+)\}/g, (_, k) => encodeURIComponent(params[k]));

function toPostman(spec, cases) {
  return {
    info: {
      name: `${spec.info?.title || 'API'} - test sinh boi AI`,
      schema: 'https://schema.getpostman.com/json/collection/v2.1.0/collection.json'
    },
    variable: [
      { key: 'baseUrl', value: spec.servers?.[0]?.url || 'http://127.0.0.1:8000' },
      { key: 'token', value: '' }
    ],
    auth: { type: 'bearer', bearer: [{ key: 'token', value: '{{token}}', type: 'string' }] },
    item: cases.map(c => {
      const urlPath = resolvePath(c.op.path, c.params);
      const req = {
        method: c.op.method,
        header: [{ key: 'Content-Type', value: 'application/json' }],
        url: { raw: `{{baseUrl}}${urlPath}`, host: ['{{baseUrl}}'], path: urlPath.split('/').filter(Boolean) }
      };
      if (c.body !== null) req.body = { mode: 'raw', raw: JSON.stringify(c.body, null, 2), options: { raw: { language: 'json' } } };
      return {
        name: `${c.op.key} - ${c.name}`,
        request: req,
        event: [{
          listen: 'test',
          script: { type: 'text/javascript', exec: [`pm.test("Status la ${c.expectedStatus}", function () { pm.response.to.have.status(${c.expectedStatus}); });`] }
        }]
      };
    })
  };
}

function toPytest(cases) {
  const slug = s => s.toLowerCase().replace(/[^a-z0-9]+/g, '_').replace(/^_|_$/g, '').slice(0, 60) || 'case';
  const used = new Map();
  const out = [
    '# Sinh tu dong boi AI tu openapi.yaml, da qua kiem tra. Chay: TOKEN=<jwt> pytest -q',
    'import os',
    'import requests',
    '',
    'BASE = os.getenv("BASE_URL", "http://127.0.0.1:8000")',
    'HEADERS = {"Authorization": "Bearer " + os.getenv("TOKEN", "")}',
    ''
  ];
  for (const c of cases) {
    let fn = `test_${slug(c.op.method + '_' + c.op.path)}_${slug(c.name)}`;
    const n = (used.get(fn) || 0) + 1; used.set(fn, n); if (n > 1) fn += `_${n}`;
    out.push(`def ${fn}():`);
    out.push(`    r = requests.request("${c.op.method}", BASE + ${JSON.stringify(resolvePath(c.op.path, c.params))}, headers=HEADERS${c.body !== null ? `, json=${JSON.stringify(c.body)}` : ''}, timeout=30)`);
    out.push(`    assert r.status_code == ${c.expectedStatus}`, '', '');
  }
  return out.join('\n');
}

async function generateTests() {
  const started = Date.now();
  const spec = loadSpec();
  const ops = testableOperations(spec);
  if (!ops.length) throw new AiMappingError('VALIDATION_ERROR', 'Dac ta OpenAPI khong co thao tac nao danh dau x-ai-testable', 400);

  let lastRejected = [];
  for (let attempt = 1; attempt <= 2; attempt++) {
    const text = await chatJson('Ban la cong cu sinh test. Chi tra ve JSON hop le, khong giai thich.', buildPrompt(ops), { timeoutMs: 100000 });
    const parsed = extractJson(text);
    if (!parsed) { lastRejected = [{ case: '(toan bo)', reason: 'phan hoi khong phai JSON' }]; continue; }
    const { accepted, rejected } = validateCases(parsed, ops);
    lastRejected = rejected;
    if (accepted.length) {
      return {
        collection: toPostman(spec, accepted),
        pytest: toPytest(accepted),
        meta: {
          operations: ops.map(o => o.key),
          accepted: accepted.length,
          rejected,
          attempts: attempt,
          elapsedMs: Date.now() - started
        }
      };
    }
  }
  throw new AiMappingError('AI_INVALID_OUTPUT', 'AI khong sinh duoc test case hop le nao', 422, { rejected: lastRejected });
}

module.exports = { generateTests, validateCases, testableOperations, loadSpec, toPostman, toPytest };
