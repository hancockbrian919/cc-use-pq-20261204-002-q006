import { order } from '../values.mjs';
import { permittedPrincipal, publishGate } from '../acl/policy.mjs';
import { matches } from '../mqtt/topics.mjs';

export function retainedDecision(archive, account, broker, raw) {
  if (!raw.retain) return { allowed: true, kind: 'unchanged' };
  const last = archive.get(raw.topic);
  if (last && last.principal !== account.id) {
    return { allowed: false, reason: 'retained_owner', last: last.offset };
  }
  if (!raw.bytes) {
    return { allowed: true, kind: last ? 'removed' : 'unchanged' };
  }
  if (!last && archive.size >= broker.maxRetained) {
    return { allowed: false, reason: 'retained_limit' };
  }
  return { allowed: true, kind: last ? 'replaced' : 'stored' };
}

export function applyRetained(archive, account, event, decision) {
  const raw = event.data;
  if (decision.kind === 'removed') {
    archive.delete(raw.topic);
  }
  if (decision.kind === 'stored' || decision.kind === 'replaced') {
    archive.set(raw.topic, {
      topic: raw.topic, principal: account.id, qos: raw.qos,
      bytes: raw.bytes, digest: raw.digest, offset: event.offset, at: event.at,
    });
  }
}

export function visibleRetained(archive, policy, broker) {
  const entries = [];
  const held = [];
  for (const record of archive.values()) {
    const group = permittedPrincipal(policy, broker, record.principal);
    const authorization = publishGate(group, record.topic, record.qos, true);
    if (authorization.allowed) entries.push(record);
    else held.push({ offset: record.offset, topic: record.topic, reason: authorization.reason });
  }
  return { entries: entries.sort((a, b) => order(a.topic, b.topic)), held };
}

export function onSubscribe(archive, policy, broker, filter) {
  return visibleRetained(archive, policy, broker).entries
    .filter(({ topic }) => matches(filter.filter, topic))
    .map(({ topic, offset, digest, qos }) => ({ topic, offset, digest, qos: Math.min(qos, filter.qos) }));
}
