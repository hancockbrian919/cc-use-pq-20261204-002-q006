import assert from 'node:assert/strict';
import test from 'node:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { run } from '../service.mjs';
import {
  alarm, batch, connect, east, established, now, other, policy, pub, stop, sub, subscription,
  temperature, time, west,
} from '../examples/fixtures.mjs';

function testStore(t) {
  const dir = mkdtempSync(join(tmpdir(), 'coldmq-operations-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const file = join(dir, 'audit.sqlite');
  const invoke = (action, request, stamp) => run(file, action, request, now(stamp));
  invoke('initialize', policy(), 0);
  return invoke;
}

function draft(id, next) {
  return { id, operator: 'planner', expected: 'base', next };
}

function approval(preview, operator = 'reviewer') {
  return { id: preview.id, operator, digest: preview.digest, decision: 'approve' };
}

const recipients = [{ session: 'operator', qos: 1 }, { session: 'viewer', qos: 1 }];

test('ACL activation rechecks existing subscriptions and retained rights without altering old verdicts', (t) => {
  const call = testStore(t);
  call('capture', batch('existing', [...established(), pub(6, 'sensor', alarm, { retain: true, observed: recipients })]), 6);
  const next = policy('new', 20);
  next.principals[0].publish.retained = false;
  next.principals[1].subscribe.allow = [temperature];
  const preview = call('propose', draft('different-grants', next), 9);
  const eastern = preview.impact.brokers.find(({ broker }) => broker === east);
  assert.deepEqual(eastern.retained.newlyHeld, [{ offset: 6, topic: alarm, reason: 'retain_forbidden' }]);
  assert.equal(eastern.sessions[0].session, 'viewer');
  assert.deepEqual(eastern.sessions[0].changes, [{ filter: alarm, previous: true, next: false, reason: 'outside_grant' }]);
  assert.throws(() => call('review', approval(preview, 'planner'), 10), { code: 'same_operator' });
  assert.throws(() => call('review', { ...approval(preview), digest: '4'.repeat(64) }, 10), { code: 'wrong_preview' });
  assert.equal(call('review', approval(preview), 11).policy, 'new');
  const until = call('status', { broker: east }, 19);
  assert.equal(until.retained.entries[0].topic, alarm);
  assert.equal(until.policy, 'base');
  const after = call('status', { broker: east }, 20);
  assert.equal(after.policy, 'new');
  assert.deepEqual(after.retained.entries, []);
  assert.equal(after.retained.held[0].topic, alarm);
  assert.equal(after.sessions.find(({ id }) => id === 'viewer').filters[0].allowed, false);
  const nextLive = call('capture', batch('new-live', [pub(7, 'sensor', alarm, { observed: [recipients[0]] }, 21)]), 21);
  assert.deepEqual(nextLive.applied[0].deliveries.map(({ session }) => session), ['operator']);
  const original = call('frame', { broker: east, offset: 6 }, 22);
  assert.equal(original.policy, 'base');
  assert.equal(original.outcome.deliveries.length, 2);
  const attended = call('retained-usage', { broker: east }, 22).items[0];
  assert.equal(attended.state, 'held');
  assert.deepEqual(attended.eligibleIfResubscribed, []);
  assert.deepEqual(attended.excludedByGrant, [{ session: 'viewer', reasons: ['outside_grant'] }]);
  assert.equal(call('verify', {}, 22).policies, 2);
});

test('admission of a staged gap invalidates a review even before runtime cursor advances', (t) => {
  const call = testStore(t);
  call('capture', batch('ready', established()), 5);
  const proposal = call('propose', draft('planned', policy('next', 30)), 7);
  call('capture', batch('pending', [pub(8, 'sensor', alarm)]), 9);
  assert.equal(call('status', { broker: east }, 9).confirmedThrough, 5);
  assert.throws(() => call('review', approval(proposal), 10), { code: 'changed_impact' });
  assert.equal(call('proposal-record', { id: proposal.id }, 10).resolution, null);
  const result = call('review', { ...approval(proposal), decision: 'reject' }, 11);
  assert.equal(result.policy, null);
  const corrected = call('propose', draft('revised', policy('next', 30)), 12);
  assert.deepEqual(corrected.impact.brokers.find(({ broker }) => broker === east).pending, [8]);
  call('review', approval(corrected), 13);
  assert.equal(call('proposal-record', { id: corrected.id }, 14).resolution.policy, 'next');
  assert.equal(call('verify', {}, 15).sequence, 7);
});

test('one batch can straddle activation but recorder authority is tied to each observation', (t) => {
  const call = testStore(t);
  const next = policy('new', 20);
  next.brokers[0].collectors = ['regional'];
  const preview = call('propose', draft('collector-change', next), 3);
  call('review', approval(preview), 4);
  const failure = batch('local-mixed', [connect(1, 'sensor', 'device', 19), connect(2, 'viewer', 'workshop', 21)]);
  assert.throws(() => call('capture', failure, 22), { code: 'collector_denied' });
  assert.equal(call('status', { broker: east }, 22).confirmedThrough, 0);
  const switched = call('capture', { ...failure, collector: 'regional' }, 23);
  assert.deepEqual(switched.applied.map(({ policy }) => policy), ['base', 'new']);
  assert.equal(call('frame', { broker: east, offset: 1 }, 24).collector, 'regional');
  assert.equal(call('broker-history', { broker: east, asOf: time(21) }, 24).result.confirmedThrough, 0);
  assert.equal(call('broker-history', { broker: east, asOf: time(23) }, 24).result.confirmedThrough, 2);
});

test('actual delivered difference must be closed with a matching new audited delivery', (t) => {
  const call = testStore(t);
  call('capture', batch('base-stream', [...established(), pub(6, 'sensor', alarm, { observed: [
    { session: 'operator', qos: 0 }, { session: 'unlisted', qos: 1 },
  ] })]), 7);
  const row = call('frame', { broker: east, offset: 6 }, 7);
  assert.deepEqual(row.outcome.comparison.unexpected, [{ session: 'unlisted', qos: 1 }]);
  assert.deepEqual(row.outcome.comparison.omitted, ['viewer']);
  assert.deepEqual(row.outcome.comparison.qosMismatch, [{ session: 'operator', expected: 1, actual: 0 }]);
  const open = { id: 'route-check', broker: east, operator: 'desk', owner: 'handler', offset: 6 };
  call('open-case', open, 8);
  const done = { id: open.id, operator: 'handler', decision: 'recovered', offset: 6, note: '重新抽核实际交付' };
  assert.throws(() => call('resolve-case', done, 9), { code: 'stale_recovery' });
  call('capture', batch('next-frames', [
    pub(7, 'sensor', temperature, { observed: [] }, 10),
    pub(8, 'sensor', alarm, {}, 11),
    pub(9, 'sensor', alarm, { observed: recipients }, 12),
  ]), 12);
  assert.throws(() => call('resolve-case', { ...done, offset: 7 }, 13), { code: 'wrong_recovery_scope' });
  assert.throws(() => call('resolve-case', { ...done, offset: 8 }, 13), { code: 'unconfirmed_recovery' });
  assert.throws(() => call('resolve-case', { ...done, offset: 9, operator: 'desk' }, 13), { code: 'wrong_handler' });
  const completed = call('resolve-case', { ...done, offset: 9 }, 14);
  assert.equal(completed.confirmed.offset, 9);
  const review = call('case-record', { id: open.id }, 15);
  assert.equal(review.evidence.offset, 6);
  assert.equal(review.closed.confirmed.deliveries.length, 2);
  assert.equal(call('verify', {}, 15).sequence, 5);
});

test('coverage does not infer a pass from silence nor mark confirmed blocked traffic as missing', (t) => {
  const call = testStore(t);
  call('capture', batch('first', [...established(), pub(6, 'sensor', alarm, { observed: recipients }),
    pub(7, 'sensor', alarm), pub(8, 'sensor', other, { observed: [] }),
    pub(10, 'sensor', alarm, { observed: [] })]), 10);
  const outcome = call('coverage', { broker: east, start: 5, end: 11 }, 11);
  assert.deepEqual(outcome.missing, [{ start: 9, end: 9 }, { start: 11, end: 11 }]);
  assert.equal(outcome.state, 'incomplete');
  assert.equal(outcome.counts.matched, 1);
  assert.equal(outcome.counts.blocked_consistently, 1);
  assert.equal(outcome.counts.without_observation, 1);
  assert.equal(outcome.counts.pending, 1);
  assert.equal(outcome.policyBreakdown[0].key, 'base');
  assert.equal(outcome.collectorBreakdown[0].key, 'field-east');
  call('capture', batch('gap-filler', [pub(9, 'sensor', temperature, { observed: [] })]), 12);
  const fresh = call('coverage', { broker: east, start: 6, end: 10, filter: 'shed/a/alarm' }, 12);
  assert.equal(fresh.state, 'drift_visible');
  assert.equal(fresh.counts.different, 1);
  assert.deepEqual(fresh.missing, []);
  const distinctions = call('deviations', { broker: east, from: 6, through: 10, subscriber: 'viewer' }, 12);
  assert.equal(distinctions.missingObservationForKnownPublish, 1);
  assert.deepEqual(distinctions.deviations.map(({ offset }) => offset), [10]);
  assert.deepEqual(distinctions.deviations[0].changes, [{ session: 'viewer', side: 'missing' }]);
});

test('preflight lists grant owners separately from current eligible recipients and performs no writes', (t) => {
  const call = testStore(t);
  call('capture', batch('known', established()), 5);
  const id = 'example';
  const raw = { id, broker: east, publisher: 'sensor', topic: alarm, qos: 1,
    retain: false, bytes: 20, mustReach: ['viewer'], mustExclude: ['absent'] };
  const before = call('verify', {}, 6);
  const acceptable = call('delivery-plan', { cases: [raw] }, 7);
  assert.equal(acceptable.allMatch, true);
  const failed = call('delivery-plan', { cases: [{ ...raw, mustReach: ['unknown'], mustExclude: ['operator'] }] }, 7);
  assert.equal(failed.allMatch, false);
  assert.equal(failed.results[0].state, 'scope_mismatch');
  assert.deepEqual(failed.results[0].unserved, [{ session: 'unknown', reason: 'session_missing' }]);
  assert.equal(failed.results[0].exposed[0].session, 'operator');
  const grants = call('grant-map', { broker: east, topics: [alarm], qos: 1 }, 8).entries[0];
  assert.deepEqual(grants.writers, ['backup', 'device']);
  assert.deepEqual(grants.readers, ['duty', 'workshop']);
  assert.deepEqual(grants.retainedReaders, ['workshop']);
  assert.deepEqual(call('verify', {}, 9), before);
  call('capture', batch('late', [pub(7, 'sensor', alarm)]), 10);
  const incomplete = call('delivery-plan', { cases: [raw] }, 10);
  assert.equal(incomplete.results[0].state, 'history_incomplete');
});

test('bounded pagination preserves event and audit offset order', (t) => {
  const call = testStore(t);
  call('capture', batch('first', established()), 5);
  call('capture', batch('next', [pub(6, 'sensor', alarm, { observed: recipients }), stop(7, 'operator'),
    pub(8, 'sensor', alarm, { observed: [recipients[1]] })]), 8);
  const request = { broker: east, limit: 1, kind: 'publish' };
  const first = call('frames', request, 9);
  const next = call('frames', { ...request, after: first.next }, 9);
  assert.equal(first.next, 6);
  assert.equal(first.items[0].outcome.deliveries.length, 2);
  assert.equal(next.items[0].offset, 8);
  assert.equal(next.items[0].outcome.deliveries.length, 1);
  assert.equal(next.next, null);
  const audit = call('audit', { action: 'capture', limit: 1 }, 9);
  assert.equal(audit.items[0].details.events, 5);
  const following = call('audit', { action: 'capture', limit: 1, after: audit.next, anchor: audit.head }, 9);
  assert.equal(following.items[0].details.events, 3);
  assert.equal(following.next, null);
  assert.throws(() => call('status', { broker: east }, 7), { code: 'read_time' });
});

test('retained-use eligibility separates a held record from an already denied subscriber', (t) => {
  const call = testStore(t);
  call('capture', batch('ready', [...established(), pub(6, 'sensor', alarm, { retain: true })]), 6);
  const newPolicy = policy('new-keeper', 18);
  newPolicy.principals[0].publish.retained = false;
  const review = call('propose', draft('pause-retained', newPolicy), 8);
  call('review', approval(review), 9);
  const active = call('retained-usage', { broker: east, filter: 'shed/a/#' }, 17).items[0];
  assert.deepEqual(active.eligibleIfResubscribed, [{ session: 'viewer', qos: 1 }]);
  const held = call('retained-usage', { broker: east, filter: alarm }, 18).items[0];
  assert.deepEqual(held.eligibleButHeld, [{ session: 'viewer', qos: 1 }]);
  assert.deepEqual(held.eligibleIfResubscribed, []);
  assert.deepEqual(held.excludedByGrant, []);
  assert.equal(call('retained-usage', { broker: east, after: alarm }, 19).items.length, 0);
});
