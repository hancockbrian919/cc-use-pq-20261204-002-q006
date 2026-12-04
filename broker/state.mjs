import { permittedPrincipal, publishGate } from '../acl/policy.mjs';
import { order } from '../values.mjs';
import { applyRetained, retainedDecision } from './retained.mjs';
import { deliveryAuthorities, reachable, subscribe, unsubscribe } from './session.mjs';

export function loadState(stored) {
  const raw = stored ?? { sessions: [], retained: [], seen: [] };
  return {
    sessions: new Map(raw.sessions.map(({ filters, ...session }) =>
      [session.id, { ...session, filters: new Map(filters.map((entry) => [entry.filter, entry])) }])),
    retained: new Map(raw.retained.map((entry) => [entry.topic, entry])),
    seen: new Set(raw.seen),
  };
}

export function saveState(state) {
  return {
    sessions: [...state.sessions.values()].sort((a, b) => order(a.id, b.id)).map(({ filters, ...session }) =>
      ({ ...session, filters: [...filters.values()].sort((a, b) => order(a.filter, b.filter)) })),
    retained: [...state.retained.values()].sort((a, b) => order(a.topic, b.topic)),
    seen: [...state.seen].sort(order),
  };
}

function adopt(state, broker, event, account) {
  if (!account) return { state: 'denied', reason: 'principal_scope' };
  if (state.seen.has(event.data.session)) return { state: 'denied', reason: 'session_reused' };
  if (state.sessions.size >= broker.maxSessions) return { state: 'denied', reason: 'session_limit' };
  const id = event.data.session;
  state.sessions.set(id, { id, principal: account.id, activeSince: event.offset, filters: new Map() });
  state.seen.add(id);
  return { state: 'accepted', principal: account.id };
}

function compareDeliveries(expected, observed) {
  if (!observed) return { observed: 'missing', unexpected: [], omitted: [], qosMismatch: [] };
  const bySession = new Map(expected.map((entry) => [entry.session, entry]));
  const actual = new Map(observed.map((entry) => [entry.session, entry]));
  const unexpected = observed.filter(({ session }) => !bySession.has(session));
  const omitted = expected.filter(({ session }) => !actual.has(session)).map(({ session }) => session);
  const qosMismatch = observed.flatMap((item) => {
    const planned = bySession.get(item.session);
    return planned && planned.qos !== item.qos
      ? [{ session: item.session, expected: planned.qos, actual: item.qos }] : [];
  });
  return { observed: 'present', unexpected, omitted, qosMismatch };
}

function publish(state, policy, broker, account, event, book) {
  const data = event.data;
  const authorization = publishGate(account, data.topic, data.qos, data.retain);
  if (!authorization.allowed) {
    return { state: 'denied', reason: authorization.reason, deliveries: [],
      comparison: compareDeliveries([], data.observed) };
  }
  const retention = retainedDecision(state.retained, account, broker, data);
  if (!retention.allowed) {
    return { state: 'denied', reason: retention.reason, deliveries: [],
      comparison: compareDeliveries([], data.observed) };
  }
  const deliveries = reachable(state, policy, broker.id, data.topic, data.qos, book, event.at);
  const authorities = deliveryAuthorities(state, policy, broker.id, data.topic, book, event.at);
  applyRetained(state.retained, account, event, retention);
  return { state: 'accepted', deliveries, authorities, retention: retention.kind,
    comparison: compareDeliveries(deliveries, data.observed) };
}

export function decide(state, policy, brokerId, event, book = null) {
  const broker = policy.brokers.get(brokerId);
  if (!broker) return { state: 'denied', reason: 'retired_broker' };
  const data = event.data;
  if (event.kind === 'connect') {
    return adopt(state, broker, event, permittedPrincipal(policy, brokerId, data.principal));
  }
  const session = state.sessions.get(data.session);
  if (!session) return { state: 'denied', reason: 'session_missing',
    ...(event.kind === 'publish' ? { deliveries: [], comparison: compareDeliveries([], data.observed) } : {}) };
  const account = permittedPrincipal(policy, brokerId, session.principal);
  switch (event.kind) {
    case 'disconnect':
      state.sessions.delete(session.id);
      return { state: 'accepted', principal: session.principal, cause: data.cause };
    case 'subscribe':
      return subscribe(state, policy, brokerId, session, account, data.entries, book, event.at);
    case 'unsubscribe':
      return unsubscribe(session, data.filters);
    case 'publish':
      return publish(state, policy, broker, account, event, book);
    default:
      throw new TypeError('unknown event kind');
  }
}
