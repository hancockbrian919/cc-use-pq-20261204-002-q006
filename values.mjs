import { createHash } from 'node:crypto';

export class AuditError extends Error {
  constructor(code, message) {
    super(message);
    this.code = code;
  }
}

export function need(condition, code, message) {
  if (!condition) throw new AuditError(code, message);
}

export function object(value, field, required, optional = []) {
  need(value && typeof value === 'object' && !Array.isArray(value), 'bad_object', field + ' 必须为对象');
  for (const key of required) {
    need(Object.hasOwn(value, key), 'missing_field', field + ' 缺少 ' + key);
  }
  for (const key of Object.keys(value)) {
    need(required.includes(key) || optional.includes(key), 'unknown_field', field + ' 不接受 ' + key);
  }
}

export function id(value, field = 'id') {
  need(typeof value === 'string' && /^[a-z][a-z0-9-]{0,55}$/.test(value), 'bad_id', field + ' 格式无效');
  return value;
}

export function integer(value, min, max, label) {
  need(Number.isSafeInteger(value) && value >= min && value <= max, 'bad_integer', label + ' 超出范围');
  return value;
}

export function enumValue(value, choices, label) {
  need(choices.includes(value), 'bad_choice', label + ' 不在允许值中');
  return value;
}

export function flag(value, field) {
  need(typeof value === 'boolean', 'bad_flag', field + ' 必须为布尔量');
  return value;
}

export function str(value, label, max = 240) {
  need(typeof value === 'string' && value.length > 0 && value.length <= max && value.trim() === value &&
    !/[\u0000-\u001f\u007f]/u.test(value), 'bad_text', label + ' 文本无效');
  return value;
}

export function vector(value, label, parse, min = 1, max = 100, key = (item) => item) {
  need(Array.isArray(value) && value.length >= min && value.length <= max, 'bad_array', label + ' 元素数量无效');
  const items = value.map((item, index) => parse(item, label + '[' + index + ']'));
  need(new Set(items.map(key)).size === items.length, 'duplicate', label + ' 有重复元素');
  return items;
}

export function hex(value, field) {
  need(typeof value === 'string' && /^[0-9a-f]{64}$/.test(value), 'bad_digest', field + ' 需要 64 位小写十六进制');
  return value;
}

export function date(value, field) {
  need(typeof value === 'string' && /^20\d\d-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z$/.test(value),
    'bad_time', field + ' 应为带毫秒的 UTC 时间');
  const out = Date.parse(value);
  need(Number.isFinite(out) && iso(out) === value, 'bad_time', field + ' 日期无效');
  return out;
}

export const iso = (time) => new Date(time).toISOString();
export const order = (a, b) => a < b ? -1 : a > b ? 1 : 0;
export const day = 86_400_000;

export function canonical(value) {
  if (Array.isArray(value)) return '[' + value.map(canonical).join(',') + ']';
  if (value === null || typeof value !== 'object') return JSON.stringify(value);
  return '{' + Object.keys(value).sort().map((key) => JSON.stringify(key) + ':' + canonical(value[key])).join(',') + '}';
}

export function hash(value) {
  return createHash('sha256').update(canonical(value)).digest('hex');
}

export async function fromStdin(stream) {
  const buffers = [];
  let size = 0;
  for await (const piece of stream) {
    size += piece.length;
    need(size <= 768 * 1024, 'input_limit', '单次输入不得超过 768 KiB');
    buffers.push(piece);
  }
  try {
    return JSON.parse(new TextDecoder('utf8', { fatal: true }).decode(Buffer.concat(buffers)));
  } catch {
    throw new AuditError('bad_json', '输入必须为 UTF-8 JSON');
  }
}
