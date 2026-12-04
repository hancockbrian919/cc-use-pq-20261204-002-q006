import { permittedPrincipal, publishGate, subscribeGate } from '../acl/policy.mjs';
import { DutyBook } from '../acl/duty.mjs';
import { visibleRetained } from '../broker/retained.mjs';
import { sessionSnapshot } from '../broker/session.mjs';
import { loadState } from '../broker/state.mjs';
import { knownPolicy } from '../ledger/ingest.mjs';
import { filter, matches, name, unauthorizedWitness } from '../mqtt/topics.mjs';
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

export function brokerView(db, policy, broker, at = 0) {
  need(policy.brokers.has(broker) || db.cursor(broker).body, 'unknown_broker', '没有这个代理的登记记录');
  const cursor = db.cursor(broker);
  const state = loadState(cursor.body);
  const pending = db.pending(broker, 1501);
  const retained = visibleRetained(state.retained, policy, broker);
  const book = DutyBook.fromDb(db);
  const duties = book.summaries(broker, at).map((item) => ({
    id: item.id, principal: item.principal, purpose: item.purpose, filters: item.filters,
    status: item.status, validFrom: iso(item.validFrom), validTo: iso(item.validTo),
    closesAt: iso(item.window.closesAt), terminated: item.window.terminated,
    approval: item.approval.id,
  }));
  return {
    broker, authorized: policy.brokers.has(broker),
    confirmedThrough: cursor.floor, lastCapture: cursor.floor ? iso(cursor.at) : null,
    state: pending.length ? 'awaiting_gap' : 'continuous',
    missing: missingRanges(cursor.floor, pending, 25),
    pending: pending.map(({ offset }) => offset),
    sessions: sessionSnapshot(state, policy, broker, book, at), retained, duties,
  };
}

export function status(db, raw, at) {
  object(raw, 'status', ['broker']);
  const policy = knownPolicy(db, at, at);
  return { policy: policy.id, ...brokerView(db, policy, id(raw.broker, 'broker'), at) };
}

export function fleet(db, raw, at) {
  object(raw, 'brokers', []);
  const policy = knownPolicy(db, at, at);
  const brokers = [...policy.brokers.keys()].sort(order).map((broker) => brokerView(db, policy, broker, at));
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
  const book = DutyBook.fromDb(db);
  const duty = book.activeGrants(principal, broker, at).map(({ grant, window }) => ({
    id: grant.id, purpose: grant.purpose, filters: grant.filters, maxQos: grant.maxQos,
    retained: grant.retained, approval: grant.approval.id,
    from: iso(window.startsAt), closesAt: iso(window.closesAt),
    wouldAllow: !unauthorizedWitnessSafe(request, grant.filters) && qos <= grant.maxQos &&
      (!retained || grant.retained),
  }));
  return { policy: policy.id, broker, principal, filter: request, ...subscribeGate(account, request, qos, retained), duty };
}

function unauthorizedWitnessSafe(request, patterns) {
  try {
    return unauthorizedWitness(request, patterns, []);
  } catch {
    return { reason: 'filter_complexity' };
  }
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
  const book = DutyBook.fromDb(db);
  const dutyGrants = book.summaries(broker, at).filter((item) => item.status === 'active');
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
    const dutyReaders = dutyGrants
      .filter((item) => item.filters.some((pattern) => matches(pattern, topic)))
      .map((item) => ({ principal: item.principal, grant: item.id, purpose: item.purpose,
        approval: item.approval.id }))
      .sort((a, b) => order(a.principal, b.principal) || order(a.grant, b.grant));
    entries.push({ topic, readers, writers, retainedReaders, retainedWriters, dutyReaders });
  }
  return { broker, policy: policy.id, qos, entries };
}
