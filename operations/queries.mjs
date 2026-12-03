import { permittedPrincipal, publishGate, subscribeGate } from '../acl/policy.mjs';
import { visibleRetained } from '../broker/retained.mjs';
import { sessionSnapshot } from '../broker/session.mjs';
import { loadState } from '../broker/state.mjs';
import { knownPolicy } from '../ledger/ingest.mjs';
import { filter, name } from '../mqtt/topics.mjs';
import { enumValue, flag, id, integer, iso, need, object, order, vector } from '../values.mjs';

function missingRanges(floor, pending, threshold) {
  const missing = [];
  let next = floor + 1;
  for (const row of pending) {
    if (next < row.offset) missing.push({ from: next, to: row.offset - 1 });
    if (missing.length === threshold) break;
    next = row.offset + 1;
  }
  return missing;
}

export function brokerView(db, policy, broker) {
  need(policy.brokers.has(broker) || db.cursor(broker).body, 'unknown_broker', '没有这个代理的登记记录');
  const cursor = db.cursor(broker);
  const state = loadState(cursor.body);
  const pending = db.pending(broker, 1501);
  const retained = visibleRetained(state.retained, policy, broker);
  return {
    broker, authorized: policy.brokers.has(broker),
    confirmedThrough: cursor.floor, lastCapture: cursor.floor ? iso(cursor.at) : null,
    state: pending.length ? 'awaiting_gap' : 'continuous',
    missing: missingRanges(cursor.floor, pending, 25),
    pending: pending.map(({ offset }) => offset),
    sessions: sessionSnapshot(state, policy, broker), retained,
  };
}

export function status(db, raw, at) {
  object(raw, 'status', ['broker']);
  const policy = knownPolicy(db, at, at);
  return { policy: policy.id, ...brokerView(db, policy, id(raw.broker, 'broker')) };
}

export function fleet(db, raw, at) {
  object(raw, 'brokers', []);
  const policy = knownPolicy(db, at, at);
  const brokers = [...policy.brokers.keys()].sort(order).map((broker) => brokerView(db, policy, broker));
  const totals = {
    brokers: brokers.length,
    awaitingGap: brokers.filter(({ state }) => state === 'awaiting_gap').length,
    sessions: brokers.reduce((count, { sessions }) => count + sessions.length, 0),
    visibleRetained: brokers.reduce((count, { retained }) => count + retained.entries.length, 0),
    heldRetained: brokers.reduce((count, { retained }) => count + retained.held.length, 0),
  };
  return { policy: policy.id, totals, brokers };
}

function present(frame) {
  return {
    broker: frame.broker, offset: frame.offset, at: iso(frame.at), source: frame.source, collector: frame.recorder,
    policy: frame.policy, state: frame.applied ? frame.outcome.state : 'pending',
    appliedBy: frame.applied, record: frame.body, outcome: frame.outcome,
  };
}

export function frameRecord(db, raw) {
  object(raw, 'frame', ['broker', 'offset']);
  const broker = id(raw.broker, 'broker');
  const row = db.frame(broker, integer(raw.offset, 1, Number.MAX_SAFE_INTEGER, 'offset'));
  need(row, 'unknown_offset', '该序号未收录');
  return present(row);
}

export function frames(db, raw, at) {
  object(raw, 'frames', ['broker'], ['after', 'limit', 'kind']);
  const broker = id(raw.broker, 'broker');
  const policy = knownPolicy(db, at, at);
  need(policy.brokers.has(broker) || db.cursor(broker).body || db.pending(broker, 1).length,
    'unknown_broker', '没有这个代理的登记记录');
  const after = integer(raw.after ?? 0, 0, Number.MAX_SAFE_INTEGER, 'after');
  const limit = integer(raw.limit ?? 50, 1, 120, 'limit');
  const kind = raw.kind === undefined ? null : enumValue(raw.kind,
    ['connect', 'disconnect', 'subscribe', 'unsubscribe', 'publish'], 'kind');
  const rows = db.framePage(broker, after, limit + 1, kind);
  const items = rows.slice(0, limit).map(present);
  return { broker, items, next: rows.length > limit ? items.at(-1).offset : null };
}

export function canSubscribe(db, raw, at) {
  object(raw, 'check-subscription', ['broker', 'principal', 'filter', 'qos', 'receiveRetained']);
  const broker = id(raw.broker, 'broker');
  const principal = id(raw.principal, 'principal');
  const request = filter(raw.filter);
  const qos = integer(raw.qos, 0, 2, 'qos');
  const retained = flag(raw.receiveRetained, 'receiveRetained');
  const policy = knownPolicy(db, at, at);
  need(policy.brokers.has(broker), 'unknown_broker', '代理未登记');
  const account = permittedPrincipal(policy, broker, principal);
  return { policy: policy.id, broker, principal, filter: request, ...subscribeGate(account, request, qos, retained) };
}

export function grantMap(db, raw, at) {
  object(raw, 'grant-map', ['broker', 'topics'], ['qos']);
  const broker = id(raw.broker);
  const qos = integer(raw.qos ?? 0, 0, 2, 'qos');
  const topics = vector(raw.topics, 'topics', name, 1, 40);
  const policy = knownPolicy(db, at, at);
  need(policy.brokers.has(broker), 'unknown_broker', '代理未登记');
  const accounts = [...policy.principals.values()].filter(({ brokers }) => brokers.includes(broker))
    .sort((a, b) => order(a.id, b.id));
  const entries = [];
  for (const topic of topics) {
    const readers = [];
    const writers = [];
    const retainedReaders = [];
    const retainedWriters = [];
    for (const account of accounts) {
      const publishing = publishGate(account, topic, qos, false);
      const subscribing = subscribeGate(account, topic, qos, false);
      if (publishing.allowed) {
        writers.push(account.id);
        if (account.publish.retained) retainedWriters.push(account.id);
      }
      if (subscribing.allowed) {
        readers.push(account.id);
        if (account.subscribe.retained) retainedReaders.push(account.id);
      }
    }
    entries.push({ topic, readers, writers, retainedReaders, retainedWriters });
  }
  return { broker, policy: policy.id, qos, entries };
}
