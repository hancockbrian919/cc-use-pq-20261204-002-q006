import { matches } from '../mqtt/topics.mjs';
import { order } from '../values.mjs';
import { permittedPrincipal, subscribeGate } from '../acl/policy.mjs';
import { onSubscribe } from './retained.mjs';

export function sessionSnapshot(state, policy, broker) {
  return [...state.sessions.values()].sort((a, b) => order(a.id, b.id)).map((session) => {
    const account = permittedPrincipal(policy, broker, session.principal);
    const filters = [...session.filters.values()].sort((a, b) => order(a.filter, b.filter)).map((rule) =>
      ({ ...rule, ...subscribeGate(account, rule.filter, rule.qos, rule.receiveRetained) }));
    return { id: session.id, principal: session.principal, activeSince: session.activeSince,
      authorized: Boolean(account), filters };
  });
}

export function reachable(state, policy, broker, topic, publishQos) {
  const delivery = [];
  for (const session of sessionSnapshot(state, policy, broker)) {
    const candidates = session.filters.filter((rule) => rule.allowed && matches(rule.filter, topic));
    if (candidates.length) {
      const qos = Math.min(publishQos, Math.max(...candidates.map((rule) => rule.qos)));
      delivery.push({ session: session.id, qos, filters: candidates.map((rule) => rule.filter) });
    }
  }
  return delivery;
}

export function subscribe(state, policy, broker, session, account, entries) {
  const results = [];
  for (const entry of entries) {
    let decision = subscribeGate(account, entry.filter, entry.qos, entry.receiveRetained);
    if (decision.allowed && session.filters.size >= account.maxFilters && !session.filters.has(entry.filter)) {
      decision = { allowed: false, reason: 'session_filter_limit' };
    }
    let retained = [];
    if (decision.allowed) {
      session.filters.set(entry.filter, entry);
      if (entry.receiveRetained) retained = onSubscribe(state.retained, policy, broker, entry);
    }
    results.push({ filter: entry.filter, ...decision, retained });
  }
  const all = results.every(({ allowed }) => allowed);
  const any = results.some(({ allowed }) => allowed);
  return { state: all ? 'accepted' : any ? 'partial' : 'denied', filters: results };
}

export function unsubscribe(session, filters) {
  return { state: 'accepted', filters: filters.map((filter) => ({ filter, removed: session.filters.delete(filter) })) };
}
