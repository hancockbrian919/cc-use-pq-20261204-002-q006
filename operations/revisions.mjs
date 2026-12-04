import { brokerDiff, compilePolicy } from '../acl/policy.mjs';
import { DutyBook } from '../acl/duty.mjs';
import { knownPolicy } from '../ledger/ingest.mjs';
import { sessionSnapshot } from '../broker/session.mjs';
import { loadState } from '../broker/state.mjs';
import { visibleRetained } from '../broker/retained.mjs';
import { enumValue, hash, hex, id, iso, need, object } from '../values.mjs';

function candidateAt(db, raw, at) {
  const existing = knownPolicy(db, at, at);
  const newest = knownPolicy(db, Number.MAX_SAFE_INTEGER, at);
  need(existing.id === raw.expected && newest.id === existing.id, 'policy_moved', '现行策略已修改或存在未生效的批准');
  const candidate = compilePolicy(raw.next);
  need(candidate.effective >= at && candidate.effective > existing.effective, 'policy_time', '新策略不能追溯或替换已生效的时间点');
  need(!db.policy(candidate.id), 'policy_exists', '策略版本已登记');
  return { existing, candidate };
}

function retentionChanges(state, existing, candidate, broker) {
  const prior = visibleRetained(state.retained, existing, broker);
  const next = visibleRetained(state.retained, candidate, broker);
  const oldRecords = new Set(prior.entries.map(({ offset }) => offset));
  const newRecords = new Set(next.entries.map(({ offset }) => offset));
  return {
    newlyHeld: next.held.filter(({ offset }) => oldRecords.has(offset)),
    newlyVisible: next.entries.filter(({ offset }) => !oldRecords.has(offset)).map(({ offset, topic }) => ({ offset, topic })),
    stillVisible: prior.entries.filter(({ offset }) => newRecords.has(offset)).length,
  };
}

function sessionChanges(state, existing, candidate, broker, book, at) {
  const before = sessionSnapshot(state, existing, broker, book, at);
  const after = sessionSnapshot(state, candidate, broker, book, at);
  const result = [];
  for (const [i, current] of before.entries()) {
    const next = after[i];
    const changes = current.filters.flatMap((prior, j) => {
      const updated = next.filters[j];
      return updated.allowed !== prior.allowed
        ? [{ filter: prior.filter, previous: prior.allowed, next: updated.allowed, reason: updated.reason ?? null }] : [];
    });
    if (changes.length || next.authorized !== current.authorized) {
      result.push({ session: current.id, principal: current.principal,
        previouslyActive: current.authorized, nextActive: next.authorized, changes });
    }
  }
  return result;
}

export function policyImpact(db, old, next, at = 0) {
  const book = DutyBook.fromDb(db);
  const brokers = brokerDiff(old, next).map((change) => {
    const cursor = db.cursor(change.broker);
    const state = loadState(cursor.body);
    return {
      ...change, through: cursor.floor, pending: db.pending(change.broker, 1501).map(({ offset }) => offset),
      sessions: sessionChanges(state, old, next, change.broker, book, at),
      retained: retentionChanges(state, old, next, change.broker),
    };
  });
  return { old: old.id, next: next.id, candidateDigest: next.digest, effectiveFrom: iso(next.effective), brokers };
}

export function propose(db, raw, at) {
  object(raw, 'proposal', ['id', 'operator', 'expected', 'next']);
  id(raw.id);
  id(raw.operator, 'operator');
  id(raw.expected, 'expected');
  need(!db.get('propose', raw.id), 'proposal_exists', '该提案已登记');
  const { existing, candidate } = candidateAt(db, raw, at);
  const impact = policyImpact(db, existing, candidate, at);
  const digest = hash(impact);
  const event = db.append('propose', raw.id, at, { raw, impact, digest });
  return { sequence: event.seq, id: raw.id, digest, impact };
}

export function review(db, raw, at) {
  object(raw, 'review', ['id', 'operator', 'digest', 'decision']);
  id(raw.id);
  id(raw.operator, 'operator');
  hex(raw.digest, 'digest');
  enumValue(raw.decision, ['approve', 'reject'], 'decision');
  const proposal = db.get('propose', raw.id);
  need(proposal && !db.get('review', raw.id), 'review_unavailable', '没有待处理的提案');
  need(proposal.body.raw.operator !== raw.operator, 'same_operator', '复核与提案人员应不同');
  need(proposal.body.digest === raw.digest, 'wrong_preview', '摘要与原预览不符');
  let revision = null;
  if (raw.decision === 'approve') {
    const { existing, candidate } = candidateAt(db, proposal.body.raw, at);
    const impact = policyImpact(db, existing, candidate, at);
    need(hash(impact) === raw.digest, 'changed_impact', '现行会话、留存或待处理序号已变化，需重新预览');
    revision = candidate;
  }
  const row = db.append('review', raw.id, at, { raw, proposal: proposal.seq, revision: revision?.id ?? null });
  if (revision) db.putPolicy(revision, row);
  return { sequence: row.seq, decision: raw.decision, policy: revision?.id ?? null };
}

export function proposalRecord(db, raw) {
  object(raw, 'proposal-record', ['id']);
  const registered = db.get('propose', id(raw.id));
  need(registered, 'unknown_proposal', '没有此提案');
  const review = db.get('review', raw.id);
  return {
    id: raw.id, registeredAt: iso(registered.at), digest: registered.body.digest, impact: registered.body.impact,
    resolution: review ? { ...review.body.raw, at: iso(review.at), policy: review.body.revision } : null,
  };
}
