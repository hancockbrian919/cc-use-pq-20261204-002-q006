import { matches } from '../mqtt/topics.mjs';
import { order } from '../values.mjs';
import { subscribeAuthority } from '../acl/duty.mjs';
import { onSubscribe } from './retained.mjs';

export function sessionSnapshot(state, policy, broker, book = null, at = null) {
  return [...state.sessions.values()].sort((a, b) => order(a.id, b.id)).map((session) => {
    const account = policy?.principals.get(session.principal);
    const onBroker = account?.brokers.includes(broker) ?? false;
    const filters = [...session.filters.values()].sort((a, b) => order(a.filter, b.filter)).map((rule) =>
      ({ ...rule, ...subscribeAuthority(policy, book, broker, session.principal,
        rule.filter, rule.qos, rule.receiveRetained, at) }));
    return { id: session.id, principal: session.principal, activeSince: session.activeSince,
      authorized: onBroker, filters };
  });
}

export function reachable(state, policy, broker, topic, publishQos, book = null, at = null) {
  const delivery = [];
  for (const session of sessionSnapshot(state, policy, broker, book, at)) {
    const candidates = session.filters.filter((rule) => rule.allowed && matches(rule.filter, topic));
    if (candidates.length) {
      const qos = Math.min(publishQos, Math.max(...candidates.map((rule) => rule.qos)));
      delivery.push({ session: session.id, qos, filters: candidates.map((rule) => rule.filter) });
    }
  }
  return delivery;
}

// Per-filter provenance for every matched subscription: whether the delivery
// rests on the permanent policy grant or on a time-bounded duty approval.
export function deliveryAuthorities(state, policy, broker, topic, book, at) {
  const trace = [];
  for (const session of sessionSnapshot(state, policy, broker, book, at)) {
    for (const rule of session.filters) {
      if (rule.allowed && matches(rule.filter, topic)) {
        trace.push({
          session: session.id, principal: session.principal, filter: rule.filter,
          authority: rule.authority ?? 'policy', grant: rule.grant ?? null, purpose: rule.purpose ?? null,
        });
      }
    }
  }
  return trace;
}

export function subscribe(state, policy, broker, session, account, entries, book = null, at = null) {
  const results = [];
  for (const entry of entries) {
    let decision = subscribeAuthority(policy, book, broker, session.principal,
      entry.filter, entry.qos, entry.receiveRetained, at);
    if (decision.allowed && session.filters.size >= account.maxFilters && !session.filters.has(entry.filter)) {
      decision = { allowed: false, reason: 'session_filter_limit', authority: decision.authority ?? 'policy' };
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
