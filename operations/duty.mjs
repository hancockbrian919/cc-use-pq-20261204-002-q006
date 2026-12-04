import {
  DUTY_GRANT_ACTION, DUTY_END_ACTION, DUTY_STATES, DutyBook, compileDutyEnd, compileDutyGrant,
  dutyStatus,
} from '../acl/duty.mjs';
import { knownPolicy } from '../ledger/ingest.mjs';
import { matches } from '../mqtt/topics.mjs';
import { enumValue, id, iso, need, object, order } from '../values.mjs';

function frameDrift(frame) {
  const proof = frame?.outcome?.comparison;
  return Boolean(frame?.applied && frame.body.kind === 'publish' && proof?.observed === 'present' &&
    (proof.unexpected.length || proof.qosMismatch.length || proof.omitted.length));
}

function scanBrokerFrames(db, broker, each) {
  let after = 0;
  for (;;) {
    const rows = db.framePage(broker, after, 200, null);
    if (!rows.length) break;
    for (const frame of rows) each(frame);
    after = rows.at(-1).offset;
    if (rows.length < 200) break;
  }
}

function openCases(db) {
  const cases = [];
  for (let after = 0; ; ) {
    const rows = db.page(after, 200, 'open-case');
    if (!rows.length) break;
    cases.push(...rows);
    after = rows.at(-1).seq;
    if (rows.length < 200) break;
  }
  return cases;
}

// Register the controlled approval for one borrowed technician's shift:
// one broker (库点), one topic purpose (主题用途), one time window and the
// cited approval (依据哪次批准). The permanent ACL is untouched.
export function registerDuty(db, raw, at) {
  object(raw, 'duty-grant',
    ['id', 'operator', 'principal', 'broker', 'purpose', 'filters', 'maxQos', 'validFrom', 'validTo', 'approval'],
    ['retained', 'note']);
  const policy = knownPolicy(db, at, at);
  const grant = compileDutyGrant(raw, policy);
  need(!db.get(DUTY_GRANT_ACTION, grant.id), 'duty_exists', '临时值班批准编号已登记');
  const op = db.append(DUTY_GRANT_ACTION, grant.id, at, { raw });
  return {
    sequence: op.seq, id: grant.id, digest: op.digest,
    status: dutyStatus(grant, null, at),
    window: { from: iso(grant.validFrom), to: iso(grant.validTo) },
  };
}

// Record an early handover (提前交班) or confirm termination. The termination is
// an immutable ledger fact; later-arriving old-shift captures are adjudicated
// at their own observation time and can never reopen or void it.
export function endDuty(db, raw, at) {
  object(raw, 'duty-end', ['id', 'operator'], ['endedAt', 'note', 'handoverTo']);
  const end = compileDutyEnd(raw);
  const grantRow = db.get(DUTY_GRANT_ACTION, end.id);
  need(grantRow, 'unknown_duty', '没有此临时值班批准');
  need(!db.get(DUTY_END_ACTION, end.id), 'duty_ended', '该临时值班已终止，不能重复交班');
  const grant = compileDutyGrant(grantRow.body.raw);
  if (end.endedAt !== null) {
    need(end.endedAt >= grant.validFrom, 'duty_end_time', '交班时刻早于值班开始时刻');
    need(end.endedAt <= at, 'duty_end_future', '交班时刻不能晚于本次办理时间');
  }
  const op = db.append(DUTY_END_ACTION, end.id, at, { raw });
  const endRow = db.get(DUTY_END_ACTION, end.id);
  const status = dutyStatus(grant, endRow, at);
  const closesAt = DutyBook.fromDb(db).interval(end.id).closesAt;
  return { sequence: op.seq, id: end.id, digest: op.digest, status, closesAt: iso(closesAt) };
}

function linkedReceipts(db, grant) {
  const receipts = [];
  const subscriptions = [];
  scanBrokerFrames(db, grant.broker, (frame) => {
    if (frame.body.kind === 'subscribe') {
      const via = (frame.outcome?.filters ?? [])
        .filter((rule) => rule.authority === 'duty' && rule.grant === grant.id);
      if (via.length) {
        subscriptions.push({
          offset: frame.offset, at: iso(frame.at), session: frame.body.data.session,
          filters: via.map((rule) => ({ filter: rule.filter, allowed: rule.allowed,
            ...(rule.reason ? { reason: rule.reason } : {}) })),
        });
      }
      return;
    }
    if (frame.body.kind !== 'publish' || !frame.applied) return;
    const authorities = (frame.outcome?.authorities ?? []).filter((item) => item.grant === grant.id);
    if (!authorities.length) return;
    receipts.push({
      offset: frame.offset, at: iso(frame.at), topic: frame.body.data.topic,
      sessions: [...new Set(authorities.map((item) => item.session))].sort(order),
      filters: [...new Set(authorities.map((item) => item.filter))].sort(order),
      drift: frameDrift(frame),
    });
  });
  return { subscriptions, receipts };
}

function linkedCases(db, grant) {
  const cases = [];
  for (const opened of openCases(db)) {
    const evidence = opened.body.evidence;
    if (!evidence || evidence.broker !== grant.broker) continue;
    if (!grant.filters.some((pattern) => matches(pattern, evidence.topic))) continue;
    const closed = db.get('resolve-case', opened.body.raw.id);
    cases.push({
      id: opened.body.raw.id,
      offset: evidence.offset,
      topic: evidence.topic,
      operator: opened.body.raw.operator,
      owner: opened.body.raw.owner,
      openedAt: iso(opened.at),
      status: closed ? closed.body.raw.decision : 'open',
      resolvedAt: closed ? iso(closed.at) : null,
      resolution: closed ? { decision: closed.body.raw.decision, operator: closed.body.raw.operator,
        note: closed.body.raw.note } : null,
    });
  }
  return cases.sort((a, b) => order(a.offset, b.offset));
}

export function dutyRecord(db, raw, at) {
  object(raw, 'duty-record', ['id']);
  const grantId = id(raw.id);
  const book = DutyBook.fromDb(db);
  const row = book.grantRow(grantId);
  need(row, 'unknown_duty', '没有此临时值班批准');
  const grant = compileDutyGrant(row.body.raw);
  const endRow = book.endRow(grantId);
  const policy = knownPolicy(db, at, at);
  const window = book.interval(grantId);
  const { subscriptions, receipts } = linkedReceipts(db, grant);
  const cases = linkedCases(db, grant);
  return {
    id: grantId,
    registeredAt: iso(row.at),
    sequence: row.seq,
    digest: row.digest,
    status: dutyStatus(grant, endRow, at),
    grant: {
      ...grant,
      validFrom: iso(grant.validFrom),
      validTo: iso(grant.validTo),
    },
    window: {
      from: iso(window.startsAt), to: iso(grant.validTo), closesAt: iso(window.closesAt),
      terminated: window.terminated,
    },
    end: endRow ? (() => {
      const end = compileDutyEnd(endRow.body.raw);
      return {
        at: iso(endRow.at), sequence: endRow.seq, operator: end.operator, note: end.note,
        handoverTo: end.handoverTo,
        endedAt: end.endedAt === null ? null : iso(end.endedAt),
      };
    })() : null,
    currentPolicy: policy.id,
    principalInPolicy: Boolean(policy.principals.get(grant.principal)?.brokers.includes(grant.broker)),
    subscriptions,
    receipts,
    cases,
    pendingCases: cases.filter((item) => item.status === 'open').map((item) =>
      ({ id: item.id, offset: item.offset, owner: item.owner, topic: item.topic })),
  };
}

export function dutyList(db, raw, at) {
  object(raw, 'duty-list', [], ['broker', 'principal', 'state']);
  const broker = raw.broker === undefined ? null : id(raw.broker, 'broker');
  const principal = raw.principal === undefined ? null : id(raw.principal, 'principal');
  const state = raw.state === undefined ? null : enumValue(raw.state, DUTY_STATES, 'state');
  const book = DutyBook.fromDb(db);
  const items = book.summaries(broker, at).map((summary) => {
    if (principal && summary.principal !== principal) return null;
    if (state && summary.status !== state) return null;
    return {
      id: summary.id,
      sequence: summary.sequence,
      registeredAt: iso(summary.registeredAt),
      principal: summary.principal,
      broker: summary.broker,
      purpose: summary.purpose,
      filters: summary.filters,
      maxQos: summary.maxQos,
      retained: summary.retained,
      validFrom: iso(summary.validFrom),
      validTo: iso(summary.validTo),
      closesAt: iso(summary.window.closesAt),
      terminated: summary.window.terminated,
      approval: summary.approval,
      operator: summary.operator,
      endedBy: summary.endedBy,
      status: summary.status,
    };
  }).filter(Boolean);
  return { at: iso(at), items };
}
