// Hachimi DeepSeek 本地适配器
// 把 http://122.51.215.149/api/chat 包装成标准 OpenAI 兼容接口，供 DeepSeek Harness 接入。
//
// 上游差异与适配：
//   1. 上游校验 Origin/Referer 同源 -> 代理自动注入
//   2. 上游即使 stream=false 也只返回 SSE -> 代理按客户端 stream 参数决定透传或组装 JSON
//   3. 上游思考字段为 delta.reasoning  -> 代理映射为 delta.reasoning_content
//   4. 上游中间 chunk 的 id/created 为空 -> 代理用首包元数据补全
//   5. 上游硬编码自己的 system prompt 与工具集（make_html/make_docx/make_pdf），
//      会覆盖调用方传入的 system，并忽略外部 tools 数组 -> 见下方「工具协议桥接」
//
// 工具协议桥接（默认开启，DSH_TOOL_BRIDGE=0 可关闭）：
//   dsh 发来的 tools 数组被转成纯文本工具说明，注入到最后一条 user message
//   （实测 system 会被上游覆盖，只有 user message 能可靠传达到模型）；
//   要求模型以 JSON 输出调用意图，代理再解析成标准 OpenAI tool_calls 返回给 dsh。
//   dsh 回传的 tool 结果 / assistant.tool_calls 历史会被拍平成文本继续喂给上游。
//   dsh 的 system prompt 自带 <｜DSML｜｜...｜｜> 文本协议，会与 JSON 规则冲突，
//   因此注入前先剥离 DSML 段落并压缩上下文；另外提供 DSML 兜底解析 + 一次严格重试。
//   GET /debug/last-request 可查看最近一次桥接的输出来源（json/dsml/retry/text）。
//
// 启动：node server.mjs [--port 15721]

import http from 'node:http';
import { randomUUID } from 'node:crypto';

const UPSTREAM_ORIGIN = process.env.UPSTREAM_ORIGIN || 'http://122.51.215.149';
const UPSTREAM_CHAT = `${UPSTREAM_ORIGIN}/api/chat`;
const UPSTREAM_STATUS = `${UPSTREAM_ORIGIN}/api/status`;
const HOST = process.env.HOST || '127.0.0.1';
const portArg = process.argv.indexOf('--port');
const cliPort = portArg !== -1 ? Number(process.argv[portArg + 1]) : null;
const PORT = Number(cliPort || process.env.PORT || 15721);
const TOOL_BRIDGE = process.env.DSH_TOOL_BRIDGE !== '0';
const UA = process.env.UA ||
  'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/157.0.0.0 Safari/537.36 Edg/157.0.0.0';

const UPSTREAM_HEADERS = {
  accept: '*/*',
  'accept-language': 'zh-CN,zh;q=0.9',
  'content-type': 'application/json',
  origin: UPSTREAM_ORIGIN,
  referer: `${UPSTREAM_ORIGIN}/`,
  'user-agent': UA,
};

let modelsCache = null;
let modelsCacheAt = 0;
// 记录最近一次请求的摘要（不含消息正文），用于诊断 dsh 是否真的发了 tools
let lastRequest = null;
// 记录最近一次桥接的输出来源与重试情况（正文只留头部片段）
let lastBridge = null;

function log(...args) {
  console.log(`[${new Date().toISOString()}]`, ...args);
}

function sendJson(res, status, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(body),
    'access-control-allow-origin': '*',
  });
  res.end(body);
}

function addCors(res) {
  res.setHeader('access-control-allow-origin', '*');
  res.setHeader('access-control-allow-headers', '*');
  res.setHeader('access-control-allow-methods', 'GET,POST,OPTIONS');
}

async function readBody(req) {
  const chunks = [];
  for await (const chunk of req) chunks.push(chunk);
  return Buffer.concat(chunks).toString('utf8');
}

// 从上游 /api/status 获取模型列表，缓存 5 分钟
async function getModels() {
  if (modelsCache && Date.now() - modelsCacheAt < 5 * 60 * 1000) return modelsCache;
  const resp = await fetch(UPSTREAM_STATUS, {
    headers: { accept: '*/*', 'user-agent': UA },
    signal: AbortSignal.timeout(15000),
  });
  if (!resp.ok) throw new Error(`上游 /api/status 返回 ${resp.status}`);
  const data = await resp.json();
  modelsCache = (data.models || []).map((m) => ({
    id: m.id,
    object: 'model',
    created: Math.floor(Date.now() / 1000),
    owned_by: 'deepseek',
  }));
  modelsCacheAt = Date.now();
  return modelsCache;
}

// 把 SSE 字节流切成事件块（兼容 \n\n 与 \r\n\r\n）
async function* sseEvents(body) {
  const reader = body.getReader();
  const decoder = new TextDecoder();
  let buf = '';
  while (true) {
    const { done, value } = await reader.read();
    if (done) break;
    buf += decoder.decode(value, { stream: true }).replace(/\r\n/g, '\n');
    let idx;
    while ((idx = buf.indexOf('\n\n')) !== -1) {
      const raw = buf.slice(0, idx);
      buf = buf.slice(idx + 2);
      if (raw.trim()) yield raw;
    }
  }
  if (buf.trim()) yield buf;
}

function parseEvent(raw) {
  const dataLine = raw.split('\n').find((l) => l.startsWith('data:'));
  if (!dataLine) return null;
  const data = dataLine.slice(5).trim();
  if (!data) return null;
  if (data === '[DONE]') return { done: true };
  try {
    return { obj: JSON.parse(data) };
  } catch {
    return null;
  }
}

// 适配单个 chunk：reasoning -> reasoning_content，补全 id/created
function adaptChunk(obj, meta) {
  if (!obj || !obj.choices) return obj;
  for (const choice of obj.choices) {
    const delta = choice.delta || {};
    if (delta.reasoning !== undefined) {
      if (delta.reasoning_content === undefined) delta.reasoning_content = delta.reasoning;
      delete delta.reasoning;
    }
  }
  if (obj.id) meta.id = obj.id;
  else if (meta.id) obj.id = meta.id;
  if (obj.created) meta.created = obj.created;
  else if (meta.created) obj.created = meta.created;
  return obj;
}

async function collectChunks(body) {
  const objs = [];
  const meta = { id: '', created: 0 };
  for await (const raw of sseEvents(body)) {
    const event = parseEvent(raw);
    if (event && event.obj) objs.push(adaptChunk(event.obj, meta));
  }
  if (!meta.created) meta.created = Math.floor(Date.now() / 1000);
  if (!meta.id) meta.id = `chatcmpl-${randomUUID().replace(/-/g, '').slice(0, 24)}`;
  return { objs, meta };
}

// 把上游 SSE 组装成非流式 chat.completion 响应
function assembleCompletion(objs, meta) {
  let id = meta.id;
  let created = meta.created;
  let model = '';
  let content = '';
  let reasoning = '';
  let finishReason = 'stop';
  let usage = null;

  for (const obj of objs) {
    if (obj.id) id = obj.id;
    if (obj.created) created = obj.created;
    if (obj.model) model = obj.model;
    if (obj.usage) usage = obj.usage;
    const choice = obj.choices && obj.choices[0];
    if (!choice) continue;
    const delta = choice.delta || {};
    if (delta.content) content += delta.content;
    if (delta.reasoning_content) reasoning += delta.reasoning_content;
    else if (delta.reasoning) reasoning += delta.reasoning;
    if (choice.finish_reason) finishReason = choice.finish_reason;
  }

  const message = { role: 'assistant', content };
  if (reasoning) message.reasoning_content = reasoning;

  return {
    id,
    object: 'chat.completion',
    created,
    model,
    choices: [{ index: 0, message, finish_reason: finishReason }],
    usage,
  };
}

// ---------------------------------------------------------------------------
// 工具协议桥接
// ---------------------------------------------------------------------------

// dsh 的 system prompt 里带有 <｜DSML｜｜...｜｜> 文本工具协议。原样注入会与
// 本适配器的 JSON 协议冲突：复杂任务时模型会改吐 DSML 文本（dsh 渲染成
// "| | DSML | |" 之类的碎片），tool_calls 归零、命令不执行。这里剥离协议段落。
function stripDsmlProtocol(text) {
  if (typeof text !== 'string') return '';
  return text
    .split('\n')
    .filter((line) => !/DSML|｜｜|invoke name|parameter name/i.test(line))
    .join('\n')
    .replace(/<\s*\/?\s*[｜|]*\s*DSML[^>]*>/gi, '')
    .replace(/\n{3,}/g, '\n\n')
    .trim()
    .slice(0, 1200);
}

function truncateText(s, max) {
  if (typeof s !== 'string' || s.length <= max) return s;
  return `${s.slice(0, max)}\n...[已截断 ${s.length - max} 字符]`;
}

function toolSpecText(tools, strict = false) {
  const lines = tools.map((t) => {
    const f = t.function || {};
    const props = f.parameters && f.parameters.properties;
    const params = props
      ? Object.entries(props).map(([k, v]) => `${k}:${v.type || 'string'}`).join(', ')
      : '';
    return `- ${f.name}(${params}): ${(f.description || '').slice(0, 240)}`;
  }).join('\n');

  const firstName = (tools[0] && tools[0].function && tools[0].function.name) || 'tool';
  const rules = [
    '[可用工具 / TOOL SPEC]',
    lines,
    '[输出规则 / 必须严格遵守，优先级高于上下文里其它格式说明]',
    '需要执行操作时，整个回复只能是如下一个 JSON 对象，禁止解释、计划文字、Markdown 代码块：',
    '{"tool_calls":[{"name":"工具名","arguments":{"参数名":"参数值"}}]}',
    `示例：{"tool_calls":[{"name":"${firstName}","arguments":{"command":"cd C:\\\\work; git status --short"}}]}`,
    '严禁输出 <｜DSML｜｜...>、<invoke> 或任何标签 / XML 式工具调用；即使别处出现其它格式说明，也一律以本规则为准。',
    '命令参数可以是多行字符串，引号按 JSON 规则转义；Windows 路径里的反斜杠 \\ 必须原样保留。',
    '按任务语义选最匹配的工具名；只有确实需要向用户提问时才用询问类工具。',
    '可一次包含多个调用；只有不需要执行操作时才用自然语言回答。',
  ];
  if (strict) {
    rules.push('【重要】上一次回复格式无效。现在只输出一个 JSON 对象：第一个字符必须是 {，最后一个字符必须是 }。');
  }
  return rules.join('\n');
}

function asText(content) {
  if (typeof content === 'string') return content;
  if (content == null) return '';
  return JSON.stringify(content);
}

// 把 dsh 的 OpenAI 消息（含 tool_calls / role:tool）拍平成上游能理解的文本消息。
// 同时压缩上下文：过长的历史与工具结果会稀释末尾的输出规则。
function flattenMessages(messages, tools, strict = false) {
  const src = Array.isArray(messages) ? messages : [];
  const MAX_HISTORY = 24;
  const trimmed = src.length > MAX_HISTORY
    ? [src[0], ...src.slice(-(MAX_HISTORY - 1))]
    : src;
  const out = [];
  for (const m of trimmed) {
    if (m.role === 'system') {
      // 上游会覆盖 system；这里只保留清洗后的环境信息，并降低其权威感
      const cleaned = stripDsmlProtocol(asText(m.content));
      if (cleaned) out.push({ role: 'user', content: `[环境信息]\n${cleaned}` });
    } else if (m.role === 'tool') {
      const name = m.name || m.tool_call_id || 'tool';
      out.push({ role: 'user', content: `[工具执行结果] ${name}\n${truncateText(asText(m.content), 1500)}` });
    } else if (m.role === 'assistant' && m.tool_calls) {
      const calls = m.tool_calls.map((tc) => ({
        name: tc.function && tc.function.name,
        arguments: (() => {
          try { return typeof tc.function.arguments === 'string'
            ? JSON.parse(tc.function.arguments) : (tc.function.arguments || {}); }
          catch { return tc.function.arguments || {}; }
        })(),
      }));
      out.push({ role: 'assistant', content: JSON.stringify({ tool_calls: calls }) });
    } else if (m.role === 'assistant') {
      out.push({ role: 'assistant', content: truncateText(asText(m.content), 1500) });
    } else {
      out.push({ role: 'user', content: truncateText(asText(m.content), 4000) });
    }
  }

  // 工具说明必须落在 user message（实测 system 会被上游覆盖）
  const spec = toolSpecText(tools, strict);
  const lastUser = out.map((m, i) => (m.role === 'user' ? i : -1)).filter((i) => i >= 0).pop();
  if (lastUser === undefined) out.push({ role: 'user', content: spec });
  else out[lastUser].content += `\n\n${spec}`;
  return out;
}

function buildUpstreamPayload(client, strict = false) {
  const base = {
    model: client.model || 'deepseek-v4.1-flash-1017',
    messages: flattenMessages(client.messages, client.tools, strict),
    stream: true,
    // 关键：关掉上游自带三件套，避免和 dsh 的工具集打架
    tools: false,
  };
  // 重试时用低温抑制格式漂移
  const temp = strict ? 0.1 : client.temperature;
  if (typeof temp === 'number') base.temperature = temp;
  const maxTokens = client.max_tokens || client.max_completion_tokens || 4096;
  base.max_tokens = Math.min(Math.max(maxTokens, 4096), 8192);
  if (typeof client.top_p === 'number') base.top_p = client.top_p;
  return base;
}

// 模型常把 A:\Users\... 写成 A://Users//...，这里还原成 Windows 路径
function normalizeArgs(args) {
  if (!args || typeof args !== 'object' || Array.isArray(args)) return args || {};
  const out = {};
  for (const [k, v] of Object.entries(args)) {
    if (typeof v === 'string' && /^[A-Za-z]:/.test(v)) {
      // 统一成单个反斜杠：A:\\Users/LHC -> A:\Users\LHC
      let s = v.replace(/\\+/g, '/').replace(/\/+/g, '/');
      out[k] = s.replace(/\//g, '\\');
    } else if (v && typeof v === 'object') {
      out[k] = normalizeArgs(v);
    } else {
      out[k] = v;
    }
  }
  return out;
}

function toOpenAiToolCalls(calls, clientTools) {
  const known = new Set(clientTools.map((t) => t.function && t.function.name).filter(Boolean));
  const valid = calls.filter((c) => c && c.name && known.has(c.name));
  if (!valid.length) return null;
  return valid.map((c) => ({
    id: `call_${randomUUID().replace(/-/g, '').slice(0, 24)}`,
    type: 'function',
    function: {
      name: c.name,
      arguments: JSON.stringify(normalizeArgs(c.arguments || {})),
    },
  }));
}

function extractToolCalls(content, clientTools) {
  if (!content || content.indexOf('tool_calls') === -1) return null;
  let s = content.trim();
  const fence = s.match(/```(?:json)?\s*([\s\S]*?)```/i);
  if (fence) s = fence[1].trim();
  const start = s.indexOf('{');
  const end = s.lastIndexOf('}');
  if (start === -1 || end <= start) return null;
  let parsed;
  try { parsed = JSON.parse(s.slice(start, end + 1)); } catch { return null; }
  if (!parsed || !Array.isArray(parsed.tool_calls) || !parsed.tool_calls.length) return null;
  return toOpenAiToolCalls(parsed.tool_calls, clientTools);
}

// 兜底：模型偶尔仍按 dsh 的 DSML 文本协议输出（复杂任务/长上下文时）。
// 直接把 <｜DSML｜｜invoke name="..."> 解析成标准 tool_calls，避免命令被当普通文本丢弃。
function extractDsmlCalls(content, clientTools) {
  if (!content || !/DSML/i.test(content)) return null;
  // 全角竖线 ｜ 统一成 |，并容忍 "| | DSML | |" 这类带空格的渲染碎片
  const s = content.replace(/｜/g, '|');
  const OPEN = '<[\\s|]*DSML[\\s|]*';
  const CLOSE = '<\\s*\\/[\\s|]*DSML[\\s|]*';
  const invokeRe = new RegExp(`${OPEN}invoke\\s+name=["']([^"']+)["'][^>]*>`, 'gi');
  const paramRe = new RegExp(`${OPEN}parameter\\s+name=["']([^"']+)["'][^>]*>([\\s\\S]*?)${CLOSE}parameter\\s*>`, 'gi');
  const endRe = new RegExp(`${CLOSE}invoke\\s*>`, 'i');
  const calls = [];
  let m;
  while ((m = invokeRe.exec(s))) {
    const rest = s.slice(invokeRe.lastIndex);
    const endM = endRe.exec(rest);
    const block = endM ? rest.slice(0, endM.index) : rest;
    const args = {};
    paramRe.lastIndex = 0;
    let p;
    while ((p = paramRe.exec(block))) args[p[1]] = p[2].trim();
    let finalArgs = args;
    if (!Object.keys(args).length) {
      const plain = block.replace(/<[^>]*>/g, '').trim();
      if (plain) finalArgs = { command: plain };
    } else if (Object.keys(args).length === 1 && typeof args.arguments === 'string') {
      // DSML 常见写法：把整个 arguments JSON 塞进名为 arguments 的 parameter。
      // 展开它，否则 dsh 会收到 {"arguments": "..."} 而找不到 command。
      try {
        const parsed = JSON.parse(args.arguments);
        if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) finalArgs = parsed;
      } catch { /* 保持原样 */ }
    }
    calls.push({ name: m[1], arguments: normalizeArgs(finalArgs) });
  }
  return toOpenAiToolCalls(calls, clientTools);
}

// 明显是「想调用工具但格式坏了」时才触发重试，普通聊天不额外请求上游
function needsRetry(content) {
  if (!content || !content.trim()) return true;
  return /DSML|invoke\s+name|<\s*\/?\s*[｜|]|```|tool_calls/i.test(content);
}

function chunk(meta, delta, finishReason = null, usage = null) {
  return {
    id: meta.id,
    object: 'chat.completion.chunk',
    created: meta.created,
    model: meta.model,
    choices: [{ index: 0, delta, finish_reason: finishReason }],
    usage,
    system_fingerprint: '',
  };
}

function startSse(res) {
  res.writeHead(200, {
    'content-type': 'text/event-stream; charset=utf-8',
    'cache-control': 'no-cache',
    connection: 'keep-alive',
    'access-control-allow-origin': '*',
  });
}

function writeSse(res, obj) {
  res.write(`data: ${JSON.stringify(obj)}\n\n`);
}

function writeBridgeStream(res, meta, calls, reasoning) {
  startSse(res);
  if (reasoning) writeSse(res, chunk(meta, { reasoning_content: reasoning }));
  writeSse(res, chunk(meta, { role: 'assistant' }));
  writeSse(res, chunk(meta, {
    tool_calls: calls.map((c, i) => ({ index: i, id: c.id, type: 'function', function: c.function })),
  }));
  writeSse(res, chunk(meta, {}, 'tool_calls', meta.usage));
  res.write('data: [DONE]\n\n');
  res.end();
}

function writeTextStream(res, meta, content, reasoning) {
  startSse(res);
  if (reasoning) writeSse(res, chunk(meta, { reasoning_content: reasoning }));
  if (content) writeSse(res, chunk(meta, { role: 'assistant', content }));
  writeSse(res, chunk(meta, {}, 'stop', meta.usage));
  res.write('data: [DONE]\n\n');
  res.end();
}

function bridgeCompletion(meta, calls, reasoning) {
  const message = { role: 'assistant', content: '' };
  if (reasoning) message.reasoning_content = reasoning;
  message.tool_calls = calls;
  return {
    id: meta.id,
    object: 'chat.completion',
    created: meta.created,
    model: meta.model,
    choices: [{ index: 0, message, finish_reason: 'tool_calls' }],
    usage: meta.usage,
  };
}

// ---------------------------------------------------------------------------

function fetchChat(payload) {
  return fetch(UPSTREAM_CHAT, {
    method: 'POST',
    headers: UPSTREAM_HEADERS,
    body: JSON.stringify(payload),
    signal: AbortSignal.timeout(10 * 60 * 1000),
  });
}

// 上游偶发返回非 SSE（限流 / 网关抖动），自动重试一次，避免整轮对话直接失败
async function fetchWithRetry(payload, attempts = 2) {
  let detail = '未知错误';
  for (let i = 0; i < attempts; i++) {
    const resp = await fetchChat(payload);
    const ct = resp.headers.get('content-type') || '';
    if (resp.ok && ct.includes('text/event-stream')) return resp;
    const text = await resp.text();
    try { detail = JSON.parse(text).error?.message || text; }
    catch { detail = text; }
    detail = `上游返回错误 (${resp.status}): ${String(detail).slice(0, 200)}`;
    log(`上游第 ${i + 1} 次请求失败: ${detail}`);
  }
  throw new Error(detail);
}

async function handleChat(req, res) {
  let client;
  try {
    client = JSON.parse(await readBody(req));
  } catch {
    sendJson(res, 400, { error: { message: 'invalid JSON body', type: 'invalid_request_error' } });
    return;
  }

  const wantStream = client.stream !== false;
  const bridge = TOOL_BRIDGE && Array.isArray(client.tools) && client.tools.length > 0;
  lastRequest = {
    at: new Date().toISOString(),
    stream: wantStream,
    toolsCount: Array.isArray(client.tools) ? client.tools.length : 0,
    toolNames: Array.isArray(client.tools)
      ? client.tools.map((t) => t.function && t.function.name).filter(Boolean).slice(0, 30)
      : [],
    roles: (client.messages || []).map((m) => m.role + (m.tool_calls ? '+tool_calls' : '')),
    hasToolResult: (client.messages || []).some((m) => m.role === 'tool'),
    bridge,
  };
  // 上游只认 SSE；桥接模式另需把工具集拍平成文本并关闭上游内置工具
  const upstreamPayload = bridge
    ? buildUpstreamPayload(client)
    : { ...client, stream: true };

  let upstream;
  try {
    upstream = await fetchWithRetry(upstreamPayload);
  } catch (err) {
    sendJson(res, 502, { error: { message: err.message, type: 'upstream_error' } });
    return;
  }

  if (bridge) {
    let collected;
    try {
      collected = await collectChunks(upstream.body);
    } catch (err) {
      sendJson(res, 502, { error: { message: `上游流读取失败: ${err.message}`, type: 'upstream_error' } });
      return;
    }
    let full = assembleCompletion(collected.objs, collected.meta);
    let msg = full.choices[0].message;
    let calls = extractToolCalls(msg.content, client.tools);
    let source = calls ? 'json' : null;
    if (!calls) {
      // 模型按 DSML 文本协议输出时，直接解析成 tool_calls，不让命令被当普通文本丢弃
      const dsml = extractDsmlCalls(msg.content, client.tools);
      if (dsml) { calls = dsml; source = 'dsml'; }
    }
    let retried = false;
    if (!calls && needsRetry(msg.content)) {
      retried = true;
      log('桥接输出格式无效，追加严格提示并降温重试一次');
      try {
        const r2 = await fetchChat(buildUpstreamPayload(client, true));
        const ct2 = r2.headers.get('content-type') || '';
        if (r2.ok && ct2.includes('text/event-stream')) {
          const c2 = await collectChunks(r2.body);
          full = assembleCompletion(c2.objs, c2.meta);
          msg = full.choices[0].message;
          calls = extractToolCalls(msg.content, client.tools);
          if (!calls) calls = extractDsmlCalls(msg.content, client.tools);
          if (calls) source = 'retry';
        }
      } catch (err) {
        log('桥接重试失败:', err.message);
      }
    }
    const meta = {
      id: full.id,
      created: full.created,
      model: full.model,
      usage: full.usage,
    };
    lastBridge = {
      at: new Date().toISOString(),
      toolsCount: client.tools.length,
      promptChars: JSON.stringify(upstreamPayload.messages).length,
      historyMsgs: (client.messages || []).length,
      source: source || 'text',
      retried,
      finishReason: full.choices[0].finish_reason,
      outputHead: (msg.content || '').slice(0, 300),
    };
    log(`桥接模式: tools=${client.tools.length} -> ${calls ? `tool_calls(${calls.length}, ${source})` : '普通文本'}${retried ? ' [已重试]' : ''}`);

    if (calls) {
      if (wantStream) writeBridgeStream(res, meta, calls, msg.reasoning_content || '');
      else sendJson(res, 200, bridgeCompletion(meta, calls, msg.reasoning_content || ''));
    } else if (wantStream) {
      writeTextStream(res, meta, msg.content || '', msg.reasoning_content || '');
    } else {
      sendJson(res, 200, full);
    }
    return;
  }

  // 非桥接：逐 chunk 透传，保留原有的实时流式体验
  const meta = { id: '', created: 0 };
  if (wantStream) {
    startSse(res);
    try {
      for await (const raw of sseEvents(upstream.body)) {
        const event = parseEvent(raw);
        if (!event) continue;
        if (event.done) {
          res.write('data: [DONE]\n\n');
          continue;
        }
        writeSse(res, adaptChunk(event.obj, meta));
      }
    } catch (err) {
      log('流式转发中断:', err.message);
    }
    res.end();
  } else {
    try {
      const collected = await collectChunks(upstream.body);
      sendJson(res, 200, assembleCompletion(collected.objs, collected.meta));
    } catch (err) {
      sendJson(res, 502, { error: { message: `上游流读取失败: ${err.message}`, type: 'upstream_error' } });
    }
  }
}

const server = http.createServer(async (req, res) => {
  addCors(res);
  const url = new URL(req.url || '/', `http://${HOST}:${PORT}`);

  if (req.method === 'OPTIONS') {
    res.writeHead(204);
    res.end();
    return;
  }

  try {
    if (url.pathname === '/health') {
      sendJson(res, 200, {
        ok: true,
        upstream: UPSTREAM_ORIGIN,
        provider: 'hachimi-deepseek',
        toolBridge: TOOL_BRIDGE,
      });
      return;
    }
    if (url.pathname === '/debug/last-request' && req.method === 'GET') {
      sendJson(res, 200, { toolBridge: TOOL_BRIDGE, lastRequest, lastBridge });
      return;
    }
    if (url.pathname === '/v1/models' && req.method === 'GET') {
      sendJson(res, 200, { object: 'list', data: await getModels() });
      return;
    }
    if (url.pathname === '/v1/chat/completions' && req.method === 'POST') {
      await handleChat(req, res);
      return;
    }
    sendJson(res, 404, { error: { message: 'not found', type: 'invalid_request_error' } });
  } catch (err) {
    log('请求处理失败:', err);
    if (!res.headersSent) sendJson(res, 500, { error: { message: err.message, type: 'server_error' } });
    else res.end();
  }
});

server.listen(PORT, HOST, () => {
  log(`Hachimi DeepSeek 适配器已启动: http://${HOST}:${PORT}/v1`);
  log(`上游: ${UPSTREAM_ORIGIN}`);
  log(`工具协议桥接: ${TOOL_BRIDGE ? '开启（DSH_TOOL_BRIDGE=0 可关闭）' : '关闭'}`);
});
