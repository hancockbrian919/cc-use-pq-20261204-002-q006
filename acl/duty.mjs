import { filter as parseFilter, unauthorizedWitness } from '../mqtt/topics.mjs';
import { date, flag, id, integer, need, object, order, str, vector } from '../values.mjs';
import { subscribeGate } from './policy.mjs';

export const DUTY_GRANT_ACTION = 'duty-grant';
export const DUTY_END_ACTION = 'duty-end';

export const DUTY_STATES = ['scheduled', 'active', 'ended_early', 'ended', 'expired'];

function approval(raw) {
  object(raw, 'approval', ['id', 'operator'], ['note']);
  return {
    id: id(raw.id, 'approval.id'),
    operator: id(raw.operator, 'approval.operator'),
    note: raw.note === undefined || raw.note === null ? null : str(raw.note, 'approval.note', 240),
  };
}

function moment(value, field) {
  if (typeof value === 'number' && Number.isSafeInteger(value)) return value;
  return date(value, field);
}

export function compileDutyGrant(raw, policy = null) {
  object(raw, 'duty-grant',
    ['id', 'operator', 'principal', 'broker', 'purpose', 'filters', 'maxQos', 'validFrom', 'validTo', 'approval'],
    ['retained', 'note']);
  const grant = {
    id: id(raw.id),
    operator: id(raw.operator, 'operator'),
    principal: id(raw.principal, 'principal'),
    broker: id(raw.broker, 'broker'),
    purpose: str(raw.purpose, 'purpose', 80),
    filters: vector(raw.filters, 'filters', parseFilter, 1, 8),
    maxQos: integer(raw.maxQos, 0, 2, 'maxQos'),
    retained: flag(raw.retained ?? false, 'retained'),
    validFrom: moment(raw.validFrom, 'validFrom'),
    validTo: moment(raw.validTo, 'validTo'),
    approval: approval(raw.approval),
  };
  need(grant.validFrom < grant.validTo, 'duty_window', '临时值班时段必须先后有序');
  if (policy) {
    need(policy.brokers.has(grant.broker), 'unknown_broker', '临时值班批准的库点未登记');
    const account = policy.principals.get(grant.principal);
    need(account && account.brokers.includes(grant.broker), 'duty_principal_scope',
      '值班人未登记或不允许接入该库点');
  }
  return grant;
}

export function compileDutyEnd(raw) {
  object(raw, 'duty-end', ['id', 'operator'], ['endedAt', 'note', 'handoverTo']);
  return {
    id: id(raw.id),
    operator: id(raw.operator, 'operator'),
    endedAt: raw.endedAt === undefined || raw.endedAt === null ? null : moment(raw.endedAt, 'endedAt'),
    note: raw.note === undefined || raw.note === null ? null : str(raw.note, 'note', 240),
    handoverTo: raw.handoverTo === undefined || raw.handoverTo === null ? null : id(raw.handoverTo, 'handoverTo'),
  };
}

function pageAction(db, action, each) {
  let after = 0;
  for (;;) {
    const rows = db.page(after, 200, action);
    for (const row of rows) each(row);
    if (rows.length < 200) break;
    after = rows.at(-1).seq;
  }
}

// Read-only view of every duty approval and handover recorded in the hash chain.
// Rows are the decoded operations table; bodies keep the original request JSON.
export class DutyBook {
  constructor(grants = new Map(), ends = new Map()) {
    this.grants = grants;
    this.ends = ends;
  }

  static fromDb(db) {
    const grants = new Map();
    pageAction(db, DUTY_GRANT_ACTION, (row) => grants.set(row.subject, row));
    const ends = new Map();
    pageAction(db, DUTY_END_ACTION, (row) => ends.set(row.subject, row));
    return new DutyBook(grants, ends);
  }

  grantRow(id) {
    return this.grants.get(id) ?? null;
  }

  endRow(id) {
    return this.ends.get(id) ?? null;
  }

  grant(id) {
    const row = this.grantRow(id);
    return row ? compileDutyGrant(row.body.raw) : null;
  }

  end(id) {
    const row = this.endRow(id);
    return row ? compileDutyEnd(row.body.raw) : null;
  }

  // Effective coverage interval: the scheduled window cut short by an early handover.
  interval(id) {
    const grant = this.grant(id);
    if (!grant) return null;
    const endRow = this.endRow(id);
    const end = endRow ? compileDutyEnd(endRow.body.raw) : null;
    const endedAt = end ? (end.endedAt ?? endRow.at) : null;
    const closesAt = endedAt === null ? grant.validTo : Math.min(grant.validTo, endedAt);
    return { startsAt: grant.validFrom, closesAt, terminated: Boolean(end), endedAt };
  }

  covers(id, at) {
    const window = this.interval(id);
    return Boolean(window && window.startsAt <= at && at < window.closesAt);
  }

  // Grants that authorize this principal on this broker at the given event time.
  activeGrants(principalId, brokerId, at) {
    const found = [];
    for (const [id, row] of this.grants) {
      const grant = compileDutyGrant(row.body.raw);
      if (grant.principal !== principalId || grant.broker !== brokerId) continue;
      const window = this.interval(id);
      if (window.startsAt <= at && at < window.closesAt) {
        const endRow = this.endRow(id);
        found.push({
          grant,
          window,
          end: endRow ? { ...compileDutyEnd(endRow.body.raw), recordedAt: endRow.at, sequence: endRow.seq } : null,
        });
      }
    }
    return found.sort((a, b) => order(a.grant.id, b.grant.id));
  }

  summaries(brokerId = null, at = 0) {
    const items = [];
    for (const [id, row] of this.grants) {
      const grant = compileDutyGrant(row.body.raw);
      if (brokerId && grant.broker !== brokerId) continue;
      const endRow = this.endRow(id);
      items.push({
        id,
        sequence: row.seq,
        registeredAt: row.at,
        principal: grant.principal,
        broker: grant.broker,
        purpose: grant.purpose,
        filters: grant.filters,
        maxQos: grant.maxQos,
        retained: grant.retained,
        validFrom: grant.validFrom,
        validTo: grant.validTo,
        approval: grant.approval,
        status: dutyStatus(grant, endRow, at),
        window: this.interval(id),
        endedBy: endRow ? compileDutyEnd(endRow.body.raw).operator : null,
      });
    }
    return items.sort((a, b) => order(a.broker, b.broker) || order(a.validFrom, b.validFrom) || order(a.id, b.id));
  }
}

export function dutyStatus(grant, endRow, at) {
  if (endRow) {
    const end = compileDutyEnd(endRow.body.raw);
    const endedAt = end.endedAt ?? endRow.at;
    return endedAt < grant.validTo ? 'ended_early' : 'ended';
  }
  if (at < grant.validFrom) return 'scheduled';
  if (at < grant.validTo) return 'active';
  return 'expired';
}

// A standing explicit deny (or missing broker membership) can never be widened
// by a temporary approval: the duty grant only adds the narrow topic purpose.
function permanentDenyBlocks(account, request) {
  if (!account) return false;
  return account.subscribe.deny.some((deny) =>
    unauthorizedWitness(request, [request], [deny]) !== null);
}

// Combined subscription authority for one filter at one adjudication time.
// Permanent whole-version ACL grants keep working exactly as before; a duty
// grant only rescues a range the permanent policy does not cover, inside its
// own broker/principal/window/purpose/QoS/retained scope.
export function subscribeAuthority(policy, book, brokerId, principalId, request, qos, retained, at) {
  const account = policy ? policy.principals.get(principalId) : null;
  const onBroker = account?.brokers.includes(brokerId) ?? false;
  const permanent = subscribeGate(onBroker ? account : null, request, qos, retained);
  if (permanent.allowed) return { ...permanent, authority: 'policy' };
  if (!onBroker || permanent.reason === 'explicit_deny' || permanentDenyBlocks(account, request)) {
    return { ...permanent, authority: 'policy' };
  }
  const candidates = book ? book.activeGrants(principalId, brokerId, at) : [];
  const attempts = [];
  for (const item of candidates) {
    const grant = item.grant;
    if (qos > grant.maxQos) {
      attempts.push({ grant: grant.id, purpose: grant.purpose, reason: 'duty_qos' });
      continue;
    }
    if (retained && !grant.retained) {
      attempts.push({ grant: grant.id, purpose: grant.purpose, reason: 'retained_read_forbidden' });
      continue;
    }
    const witness = unauthorizedWitness(request, grant.filters, []);
    if (!witness) {
      return {
        allowed: true, authority: 'duty', grant: grant.id, purpose: grant.purpose,
        approval: grant.approval.id,
      };
    }
    attempts.push({ grant: grant.id, purpose: grant.purpose, reason: witness.reason, witness: witness.topic });
  }
  return { ...permanent, authority: 'policy', dutyAttempts: attempts };
}
