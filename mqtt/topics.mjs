import { need } from '../values.mjs';

const literal = /^\$?[a-zA-Z0-9._-]{1,40}$/;
const single = '+';
const tail = '#';

function split(value, field) {
  need(typeof value === 'string' && value.length && value.length <= 256 && value.split('/').length <= 10,
    'bad_topic', field + ' 超出主题长度或层数');
  return value.split('/');
}

export function name(value, field = 'topic') {
  const parts = split(value, field);
  need(parts.every((part, index) => literal.test(part) && (index === 0 || !part.startsWith('$'))),
    'bad_topic', field + ' 仅支持非空 ASCII 主题层，系统标记只允许在第一层');
  return value;
}

export function filter(value, field = 'filter') {
  const parts = split(value, field);
  need(!value.startsWith('$share/') && parts.every((part, index) =>
    part === single || (part === tail && index === parts.length-1) ||
    (literal.test(part) && (index === 0 || !part.startsWith('$')))),
  'bad_filter', field + ' 主题筛选语法无效或属于尚未支持的共享订阅');
  return value;
}

function allowsSymbol(part, symbol, first) {
  if (part === single || part === tail) return !first || !symbol.startsWith('$');
  return part === symbol;
}

export function matches(pattern, actual) {
  const requested = pattern.split('/');
  const path = actual.split('/');
  for (let cursor = 0; cursor < requested.length; cursor++) {
    const part = requested[cursor];
    if (part === tail) return cursor !== 0 || !path[0].startsWith('$');
    if (cursor >= path.length || !allowsSymbol(part, path[cursor], cursor === 0)) return false;
  }
  return path.length === requested.length;
}

function edge(pattern, index, symbol) {
  if (index < 0 || index >= pattern.length) return -1;
  const part = pattern[index];
  if (!allowsSymbol(part, symbol, index === 0)) return -1;
  return part === tail ? index : index + 1;
}

function accepting(pattern, index) {
  return index >= 0 && (index === pattern.length || pattern[index] === tail);
}

function alphabet(patterns, first) {
  const symbols = new Set();
  for (const pattern of patterns) {
    for (const token of pattern) {
      if (token !== single && token !== tail && (first || !token.startsWith('$'))) symbols.add(token);
    }
  }
  function representative(prefix) {
    const letters = 'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-';
    for (const initial of letters) {
      if (!symbols.has(prefix + initial)) return prefix + initial;
    }
    for (const initial of letters) {
      for (const final of letters) {
        const candidate = prefix + initial + final;
        if (!symbols.has(candidate)) return candidate;
      }
    }
    throw new Error('missing representative');
  }
  symbols.add(representative(''));
  if (first) symbols.add(representative('$'));
  return [...symbols];
}

export function unauthorizedWitness(request, permitted, denied) {
  const patterns = [request, ...permitted, ...denied].map((value) => value.split('/'));
  const ordinary = alphabet(patterns, false);
  const starters = alphabet(patterns, true);
  const frontier = [{ positions: patterns.map(() => 0), steps: [] }];
  const seen = new Set();
  for (let next = 0; next < frontier.length; next++) {
    const { positions, steps } = frontier[next];
    if (steps.length >= 10) continue;
    for (const symbol of steps.length ? ordinary : starters) {
      const advanced = patterns.map((pattern, index) => edge(pattern, positions[index], symbol));
      if (advanced[0] < 0) continue;
      const path = [...steps, symbol];
      if (path.join('/').length > 256) continue;
      if (accepting(patterns[0], advanced[0])) {
        const allowed = permitted.some((_, index) => accepting(patterns[index + 1], advanced[index + 1]));
        const blocked = denied.some((_, index) => {
          const offset = 1 + permitted.length + index;
          return accepting(patterns[offset], advanced[offset]);
        });
        if (blocked || !allowed) return { topic: path.join('/'), reason: blocked ? 'explicit_deny' : 'outside_grant' };
      }
      const key = advanced.join(',') + '/' + path.length + '/' + path.join('/').length;
      if (!seen.has(key)) {
        need(seen.size < 24000, 'filter_complexity', '筛选组合超出可核验范围');
        seen.add(key);
        frontier.push({ positions: advanced, steps: path });
      }
    }
  }
  return null;
}
