import { enumValue, hash, hex, integer, iso, need, object } from '../values.mjs';

export const operations = ['initialize', 'capture', 'propose', 'review', 'open-case', 'resolve-case',
  'duty-grant', 'duty-end'];

function anchorMatches(db, raw) {
  object(raw, 'anchor', ['sequence', 'digest']);
  const sequence = integer(raw.sequence, 0, Number.MAX_SAFE_INTEGER, 'sequence');
  const digest = hex(raw.digest, 'digest');
  need(db.anchor(sequence)?.digest === digest, 'anchor_mismatch', '与独立保存的日志锚点不一致');
}

function details(event) {
  const { body } = event;
  switch (event.action) {
    case 'initialize':
      return { policy: body.raw.id };
    case 'capture':
      return { broker: body.raw.broker, recorder: body.raw.collector, events: body.raw.events.length };
    case 'propose':
      return { candidate: body.impact.next, digest: body.digest };
    case 'review':
      return { approved: body.raw.decision === 'approve', revision: body.revision };
    case 'open-case':
      return { broker: body.evidence.broker, offset: body.evidence.offset };
    case 'resolve-case':
      return { decision: body.raw.decision, confirmed: body.confirmed };
    case 'duty-grant':
      return { grant: body.raw.id, principal: body.raw.principal, broker: body.raw.broker,
        purpose: body.raw.purpose, approval: body.raw.approval.id };
    case 'duty-end':
      return { grant: body.raw.id, operator: body.raw.operator,
        endedAt: body.raw.endedAt ?? null, handoverTo: body.raw.handoverTo ?? null };
    default:
      return {};
  }
}

export function audit(db, raw) {
  object(raw, 'audit', [], ['anchor', 'limit', 'after', 'action']);
  if (Object.hasOwn(raw, 'anchor')) anchorMatches(db, raw.anchor);
  const action = raw.action === undefined ? null : enumValue(raw.action, operations, 'action');
  const after = integer(raw.after ?? 0, 0, Number.MAX_SAFE_INTEGER, 'after');
  const limit = integer(raw.limit ?? 50, 1, 200, 'limit');
  const rows = db.page(after, limit + 1, action);
  const items = rows.slice(0, limit).map((row) => ({
    sequence: row.seq, at: iso(row.at), action: row.action,
    subject: row.subject, digest: row.digest, previous: row.root, details: details(row),
  }));
  return { items, next: rows.length > limit ? items.at(-1).sequence : null, head: db.anchor() };
}

function compareProjection(db, replay, table) {
  let cursor = '';
  let offset = 0;
  let total = 0;
  while (true) {
    const rows = db.projectionPage(table, cursor, offset);
    const mirrored = replay.projectionPage(table, cursor, offset);
    need(hash(rows) === hash(mirrored), 'projection_changed', '重放与物化登记不一致：' + table);
    if (!rows.length) return total;
    const last = rows.at(-1);
    cursor = table === 'revision' ? last.id : last.broker;
    offset = last.offset ?? 0;
    total += rows.length;
  }
}

export function verify(db, raw, replay) {
  object(raw, 'verify', [], ['anchor']);
  if (Object.hasOwn(raw, 'anchor')) anchorMatches(db, raw.anchor);
  let sequence = 0;
  let digest = db.anchor(0).digest;
  let lastTime = 0;
  for (let rows; (rows = db.page(sequence, 120)).length;) {
    for (const row of rows) {
      const { digest: saved, ...unsigned } = row;
      need(row.seq === sequence + 1 && row.at >= lastTime && row.root === digest && hash(unsigned) === saved,
        'broken_chain', '日志链不匹配，位置 ' + row.seq);
      need(operations.includes(row.action), 'unknown_history_action', '历史包含未知操作');
      let result;
      try {
        result = replay.apply(row.action, row.body.raw, row.at);
      } catch (error) {
        need(false, 'history_mismatch', '不能重放操作 ' + row.seq + '：' + (error.code ?? '数据无效'));
      }
      need(result.sequence === row.seq && replay.anchor().digest === saved,
        'history_mismatch', '重放结果与历史凭据不一致');
      sequence = row.seq;
      digest = saved;
      lastTime = row.at;
    }
  }
  const policies = compareProjection(db, replay, 'revision');
  const brokers = compareProjection(db, replay, 'cursor');
  const frames = compareProjection(db, replay, 'frame');
  return { sequence, digest, policies, brokers, frames };
}
