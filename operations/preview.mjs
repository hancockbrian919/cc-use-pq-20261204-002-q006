import { permittedPrincipal, publishGate } from '../acl/policy.mjs';
import { DutyBook } from '../acl/duty.mjs';
import { retainedDecision } from '../broker/retained.mjs';
import { reachable, sessionSnapshot } from '../broker/session.mjs';
import { loadState } from '../broker/state.mjs';
import { knownPolicy } from '../ledger/ingest.mjs';
import { name } from '../mqtt/topics.mjs';
import { flag, id, integer, need, object, order, vector } from '../values.mjs';

function parseProbe(raw, label) {
  object(raw, label, ['id', 'broker', 'publisher', 'topic', 'qos', 'retain', 'bytes', 'mustReach', 'mustExclude']);
  const mustReach = vector(raw.mustReach, label + '.mustReach', id, 0, 80);
  const mustExclude = vector(raw.mustExclude, label + '.mustExclude', id, 0, 80);
  need(!mustReach.some((item) => mustExclude.includes(item)), 'conflicting_probe', '同一会话不能同时要求送达与排除');
  return {
    id: id(raw.id), broker: id(raw.broker, 'broker'), publisher: id(raw.publisher, 'publisher'),
    topic: name(raw.topic), qos: integer(raw.qos, 0, 2, 'qos'), retain: flag(raw.retain, 'retain'),
    bytes: integer(raw.bytes, 0, 16_777_216, 'bytes'), mustReach, mustExclude,
  };
}

function requirements(deliveries, probe) {
  const candidates = new Set(deliveries.map(({ session }) => session));
  return {
    unserved: probe.mustReach.filter((session) => !candidates.has(session)),
    exposed: probe.mustExclude.filter((session) => candidates.has(session)),
  };
}

function reasons(sessions, requirements, deliveries) {
  const victims = requirements.unserved.map((id) => {
    const found = sessions.find((session) => session.id === id);
    let reason;
    if (!found) reason = 'session_missing';
    else if (!found.authorized) reason = 'principal_scope';
    else if (!found.filters.some(({ allowed }) => allowed)) reason = 'filters_denied';
    else reason = 'no_matching_grant';
    return { session: id, reason };
  });
  return {
    unserved: victims,
    exposed: requirements.exposed.map((id) => deliveries.find(({ session }) => session === id)),
  };
}

function checkProbe(db, policy, probe, book, at) {
  const broker = policy.brokers.get(probe.broker);
  need(broker, 'unknown_broker', '核验对象代理未登记');
  const cursor = db.cursor(probe.broker);
  if (db.pending(probe.broker, 1).length) {
    return { id: probe.id, broker: probe.broker, state: 'history_incomplete', confirmedThrough: cursor.floor };
  }
  const state = loadState(cursor.body);
  const publisher = state.sessions.get(probe.publisher);
  const account = publisher && permittedPrincipal(policy, probe.broker, publisher.principal);
  const evaluated = publishGate(account, probe.topic, probe.qos, probe.retain);
  if (!evaluated.allowed) {
    return { id: probe.id, broker: probe.broker, state: 'publish_denied', reason: evaluated.reason };
  }
  const retained = retainedDecision(state.retained, account, broker, probe);
  if (!retained.allowed) {
    return { id: probe.id, broker: probe.broker, state: 'publish_denied', reason: retained.reason };
  }
  const deliveries = reachable(state, policy, probe.broker, probe.topic, probe.qos, book, at);
  const plan = requirements(deliveries, probe);
  const stateName = plan.unserved.length || plan.exposed.length ? 'scope_mismatch' : 'meets_expectation';
  return {
    id: probe.id, broker: probe.broker, state: stateName,
    deliveries, retention: retained.kind, ...reasons(sessionSnapshot(state, policy, probe.broker, book, at), plan, deliveries),
  };
}

export function evaluatePlan(db, raw, at) {
  object(raw, 'delivery-plan', ['cases']);
  const probes = vector(raw.cases, 'cases', parseProbe, 1, 50, ({ id }) => id);
  const policy = knownPolicy(db, at, at);
  const book = DutyBook.fromDb(db);
  const results = probes.map((probe) => checkProbe(db, policy, probe, book, at)).sort((a, b) => order(a.id, b.id));
  return { policy: policy.id, allMatch: results.every(({ state }) => state === 'meets_expectation'), results };
}
