import { knownPolicy } from '../ledger/ingest.mjs';
import { loadState } from '../broker/state.mjs';
import { visibleRetained } from '../broker/retained.mjs';
import { sessionSnapshot } from '../broker/session.mjs';
import { DutyBook } from '../acl/duty.mjs';
import { filter, matches } from '../mqtt/topics.mjs';
import { id, integer, iso, need, object, order } from '../values.mjs';

function affected(record, sessions) {
  const current = [];
  const loses = [];
  for (const session of sessions) {
    const filters = session.filters.filter((entry) => entry.receiveRetained && matches(entry.filter, record.topic));
    if (!filters.length) continue;
    const approved = filters.filter((entry) => entry.allowed);
    if (approved.length) {
      current.push({ session: session.id, qos: Math.min(record.qos, Math.max(...approved.map(({ qos }) => qos))) });
    } else {
      const reasons = [...new Set(filters.map(({ reason }) => reason))].sort(order);
      loses.push({ session: session.id, reasons });
    }
  }
  return { eligibleIfResubscribed: current, excludedByGrant: loses };
}

export function retainedUsage(db, raw, at) {
  object(raw, 'retained-usage', ['broker'], ['filter', 'limit', 'after']);
  const broker = id(raw.broker, 'broker');
  const requested = raw.filter === undefined ? null : filter(raw.filter);
  const after = raw.after ?? '';
  if (after) need(typeof after === 'string' && after.length <= 256, 'bad_cursor', '主题查询游标无效');
  const limit = integer(raw.limit ?? 40, 1, 150, 'limit');
  const policy = knownPolicy(db, at, at);
  const cursor = db.cursor(broker);
  need(policy.brokers.has(broker) || cursor.body, 'unknown_broker', '没有这个代理的登记记录');
  const state = loadState(cursor.body);
  const checked = visibleRetained(state.retained, policy, broker);
  const suppressed = new Map(checked.held.map((item) => [item.topic, item.reason]));
  const book = DutyBook.fromDb(db);
  const sessions = sessionSnapshot(state, policy, broker, book, at);
  const candidates = [...state.retained.values()].filter(({ topic }) => topic > after && (!requested || matches(requested, topic)))
    .sort((a, b) => order(a.topic, b.topic));
  const items = candidates.slice(0, limit).map((record) => {
    const reason = suppressed.get(record.topic);
    const use = affected(record, sessions);
    return {
      topic: record.topic, offset: record.offset, recordedAt: iso(record.at), publisher: record.principal,
      state: reason ? 'held' : 'available', reason: reason ?? null,
      eligibleIfResubscribed: reason ? [] : use.eligibleIfResubscribed,
      eligibleButHeld: reason ? use.eligibleIfResubscribed : [],
      excludedByGrant: use.excludedByGrant,
    };
  });
  return { broker, policy: policy.id, confirmedThrough: cursor.floor,
    items, next: candidates.length > limit ? items.at(-1).topic : null };
}
