import { enumValue, id, integer, iso, need, object, str } from '../values.mjs';
import { knownPolicy } from '../ledger/ingest.mjs';

function violation(frame) {
  const proof = frame?.outcome?.comparison;
  return frame?.applied && frame.body.kind === 'publish' && proof?.observed === 'present' &&
    (proof.unexpected.length || proof.qosMismatch.length || proof.omitted.length);
}

export function openCase(db, raw, at) {
  object(raw, 'case', ['id', 'broker', 'offset', 'operator', 'owner']);
  id(raw.id);
  id(raw.broker, 'broker');
  id(raw.operator, 'operator');
  id(raw.owner, 'owner');
  integer(raw.offset, 1, Number.MAX_SAFE_INTEGER, 'offset');
  const origin = db.frame(raw.broker, raw.offset);
  need(violation(origin), 'missing_drift', '没有对这条交付的已确认偏差');
  need(!db.get('open-case', raw.id), 'case_exists', '事件编号已登记');
  for (let after = 0, events; (events = db.page(after, 100, 'open-case')).length;) {
    after = events.at(-1).seq;
    const duplicate = events.find(({ body }) =>
      body.raw.broker === raw.broker && body.raw.offset === raw.offset && !db.get('resolve-case', body.raw.id));
    need(!duplicate, 'case_open', '该观察已有未办结事件');
  }
  const evidence = {
    broker: origin.broker, offset: origin.offset, topic: origin.body.data.topic, policy: origin.policy,
    outcome: origin.outcome,
  };
  const op = db.append('open-case', raw.id, at, { raw, evidence });
  return { sequence: op.seq, evidence };
}

function recoveryEvidence(db, original, recoveryOffset, at) {
  const { raw, evidence } = original.body;
  const current = knownPolicy(db, at, at);
  const currentFrame = db.frame(raw.broker, recoveryOffset);
  need(recoveryOffset > raw.offset && currentFrame?.applied && currentFrame.at > original.at,
    'stale_recovery', '恢复证据需要在事件登记之后采集并完成连续核验');
  need(currentFrame.body.kind === 'publish' && currentFrame.body.data.topic === evidence.topic &&
    currentFrame.policy === current.id, 'wrong_recovery_scope', '恢复证据须为同一主题且适用现行策略');
  const proof = currentFrame.outcome;
  need(proof.state === 'accepted' && proof.deliveries.length && proof.comparison.observed === 'present' &&
    !violation(currentFrame), 'unconfirmed_recovery', '未取得实际交付一致的恢复证据');
  return { broker: raw.broker, offset: recoveryOffset, policy: current.id, deliveries: proof.deliveries };
}

export function resolveCase(db, raw, at) {
  object(raw, 'case-close', ['id', 'operator', 'note', 'decision'], ['offset']);
  id(raw.id);
  id(raw.operator, 'operator');
  str(raw.note, 'note');
  enumValue(raw.decision, ['recovered', 'closed'], 'decision');
  const opened = db.get('open-case', raw.id);
  need(opened && !db.get('resolve-case', raw.id), 'case_unavailable', '没有待处理的事件');
  need(raw.operator === opened.body.raw.owner, 'wrong_handler', '仅指定责任人可以处理');
  let confirmed = null;
  if (raw.decision === 'recovered') {
    const offset = integer(raw.offset, 1, Number.MAX_SAFE_INTEGER, 'offset');
    confirmed = recoveryEvidence(db, opened, offset, at);
  } else {
    need(!Object.hasOwn(raw, 'offset'), 'closed_has_recovery', '仅办结不登记恢复证据');
  }
  const event = db.append('resolve-case', raw.id, at, { raw, confirmed, opened: opened.seq });
  return { sequence: event.seq, decision: raw.decision, confirmed };
}

export function caseRecord(db, raw) {
  object(raw, 'case', ['id']);
  const opened = db.get('open-case', id(raw.id));
  need(opened, 'unknown_case', '没有此事件');
  const closed = db.get('resolve-case', raw.id);
  return {
    openedAt: iso(opened.at), ...opened.body,
    closed: closed ? { at: iso(closed.at), ...closed.body } : null,
  };
}
