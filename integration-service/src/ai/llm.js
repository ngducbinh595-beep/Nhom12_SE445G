// ============================================================
//  LLM - lop goi mo hinh dung chung cho AI sinh test va AIOps
//  Cung nha cung cap voi ai/mapper.js: AI_PROVIDER=ollama (mac dinh) hoac openai.
// ============================================================

const axios = require('axios');
const { AiMappingError } = require('./mapper');

const provider = () => (process.env.AI_PROVIDER || 'ollama').toLowerCase();
const modelName = () => (provider() === 'openai'
  ? (process.env.OPENAI_MODEL || 'gpt-4o-mini')
  : (process.env.OLLAMA_MODEL || 'llama3.2:3b'));

/**
 * Gui mot cuoc tro chuyen, ep mo hinh tra JSON. Tra ve chuoi tho cua mo hinh.
 * Nem AiMappingError('AI_UNAVAILABLE', 503) neu khong goi duoc.
 */
async function chatJson(system, user, { timeoutMs } = {}) {
  const timeout = timeoutMs || Number(process.env.AI_TIMEOUT_MS || 45000);
  try {
    if (provider() === 'openai') {
      if (!process.env.OPENAI_API_KEY) throw new AiMappingError('AI_UNAVAILABLE', 'Thieu OPENAI_API_KEY', 503, { provider: 'openai' });
      const { data } = await axios.post('https://api.openai.com/v1/chat/completions', {
        model: modelName(), temperature: 0, response_format: { type: 'json_object' },
        messages: [{ role: 'system', content: system }, { role: 'user', content: user }]
      }, { timeout, headers: { Authorization: `Bearer ${process.env.OPENAI_API_KEY}` } });
      return data?.choices?.[0]?.message?.content;
    }
    const url = process.env.OLLAMA_URL || 'http://host.docker.internal:11434';
    const { data } = await axios.post(`${url}/api/chat`, {
      model: modelName(), format: 'json', stream: false, options: { temperature: 0 },
      messages: [{ role: 'system', content: system }, { role: 'user', content: user }]
    }, { timeout });
    return data?.message?.content;
  } catch (err) {
    if (err instanceof AiMappingError) throw err;
    const remote = err.response?.data?.error;
    throw new AiMappingError('AI_UNAVAILABLE', 'Khong goi duoc dich vu AI', 503, {
      provider: provider(),
      reason: (typeof remote === 'string' ? remote : remote?.message) || err.code || err.message
    });
  }
}

module.exports = { chatJson, provider, modelName };
