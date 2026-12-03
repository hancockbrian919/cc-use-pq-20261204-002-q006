import { date, flag, hash, id, integer, need, object, order, vector } from '../values.mjs';
import { filter, matches, unauthorizedWitness } from '../mqtt/topics.mjs';

function rights(value, field, hasRetain) {
  object(value, field, ['allow', 'deny', 'maxQos', 'retained']);
  const allow = vector(value.allow, field + '.allow', filter, 0, 14).sort(order);
  const deny = vector(value.deny, field + '.deny', filter, 0, 14).sort(order);
  const maxQos = integer(value.maxQos, 0, 2, field + '.maxQos');
  const retained = flag(value.retained, field + '.retained');
  need(!hasRetain || allow.length > 0 || !retained,
    'unused_permission', field + ' 没有获准主题却登记了留存权');
  return { allow, deny, maxQos, retained };
}

function principal(raw, field) {
  object(raw, field, ['id', 'brokers', 'publish', 'subscribe', 'maxFilters']);
  return {
    id: id(raw.id, field + '.id'),
    brokers: vector(raw.brokers, field + '.brokers', id, 1, 32).sort(order),
    publish: rights(raw.publish, field + '.publish', true),
    subscribe: rights(raw.subscribe, field + '.subscribe', true),
    maxFilters: integer(raw.maxFilters, 1, 40, field + '.maxFilters'),
  };
}

function broker(raw, field) {
  object(raw, field, ['id', 'collectors', 'maxSessions', 'maxRetained']);
  return {
    id: id(raw.id, field + '.id'),
    collectors: vector(raw.collectors, field + '.collectors', id, 1, 16).sort(order),
    maxSessions: integer(raw.maxSessions, 1, 500, field + '.maxSessions'),
    maxRetained: integer(raw.maxRetained, 1, 800, field + '.maxRetained'),
  };
}

export function compilePolicy(raw) {
  object(raw, 'policy', ['id', 'effectiveFrom', 'brokers', 'principals']);
  const policy = {
    id: id(raw.id), effective: date(raw.effectiveFrom, 'effectiveFrom'), raw, digest: hash(raw),
    brokers: new Map(vector(raw.brokers, 'policy.brokers', broker, 1, 32, (item) => item.id)
      .map((item) => [item.id, item])),
    principals: new Map(vector(raw.principals, 'policy.principals', principal, 1, 80, (item) => item.id)
      .map((item) => [item.id, item])),
  };
  for (const account of policy.principals.values()) {
    for (const place of account.brokers) {
      need(policy.brokers.has(place), 'unknown_broker', account.id + ' 的代理未登记');
    }
  }
  return policy;
}

export function permittedPrincipal(policy, brokerId, principalId) {
  const account = policy.principals.get(principalId);
  return account?.brokers.includes(brokerId) ? account : null;
}

export function publishGate(account, topic, qos, retained) {
  if (!account) return { allowed: false, reason: 'principal_scope' };
  const grant = account.publish;
  if (grant.deny.some((rule) => matches(rule, topic))) return { allowed: false, reason: 'explicit_deny' };
  if (!grant.allow.some((rule) => matches(rule, topic))) return { allowed: false, reason: 'outside_grant' };
  if (qos > grant.maxQos) return { allowed: false, reason: 'publish_qos' };
  if (retained && !grant.retained) return { allowed: false, reason: 'retain_forbidden' };
  return { allowed: true };
}

export function subscribeGate(account, request, qos, retained) {
  if (!account) return { allowed: false, reason: 'principal_scope' };
  const grant = account.subscribe;
  if (qos > grant.maxQos) return { allowed: false, reason: 'subscribe_qos' };
  if (retained && !grant.retained) return { allowed: false, reason: 'retained_read_forbidden' };
  const witness = unauthorizedWitness(request, grant.allow, grant.deny);
  return witness ? { allowed: false, reason: witness.reason, witness: witness.topic } : { allowed: true };
}

export function brokerDiff(before, after) {
  const keys = new Set([...before.brokers.keys(), ...after.brokers.keys()]);
  return [...keys].sort(order).map((broker) => {
    const left = before.brokers.get(broker);
    const right = after.brokers.get(broker);
    if (!left) return { broker, brokerChange: 'added', principals: [] };
    if (!right) return { broker, brokerChange: 'removed', principals: [] };
    const all = new Set([...before.principals.keys(), ...after.principals.keys()]);
    const principals = [];
    for (const principal of [...all].sort(order)) {
      const first = permittedPrincipal(before, broker, principal);
      const second = permittedPrincipal(after, broker, principal);
      if (hash(first) !== hash(second)) {
        principals.push({ principal, kind: !first ? 'added' : !second ? 'removed' : 'changed' });
      }
    }
    return { broker, brokerChange: hash(left) === hash(right) ? 'unchanged' : 'changed', principals };
  });
}
