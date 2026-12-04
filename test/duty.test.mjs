import assert from 'node:assert/strict';
import test from 'node:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { run } from '../service.mjs';
import {
  batch, connect, dutyAlarm, dutyGrantId, dutyGrantRequest, dutyPolicy, dutyTemp,
  dutyOtherAlarm, east, now, pub, sub, subscription, time,
} from '../examples/fixtures.mjs';

function testStore(t, policy = dutyPolicy()) {
  const dir = mkdtempSync(join(tmpdir(), 'coldmq-duty-test-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const file = join(dir, 'audit.sqlite');
  const invoke = (action, request, stamp) => run(file, action, request, now(stamp));
  invoke('initialize', policy, 0);
  return { file, call: invoke };
}

const driftObserved = [{ session: 'lin-session', qos: 0 }];

test('duty grant registration is validated, chained, audited and replayable', (t) => {
  const { call } = testStore(t);
  const registered = call('duty-grant', dutyGrantRequest(), 90);
  assert.equal(registered.sequence, 2);
  assert.equal(registered.status, 'scheduled');
  const audit = call('audit', { action: 'duty-grant', limit: 10 }, 91);
  assert.equal(audit.items[0].action, 'duty-grant');
  assert.deepEqual(audit.items[0].details, {
    grant: dutyGrantId, principal: 'lin', broker: east,
    purpose: 'a-depot-temperature-alarm', approval: 'approval-q006-1',
  });
  const verified = call('verify', {}, 92);
  assert.equal(verified.sequence, 2);
  assert.equal(verified.policies, 1);

  assert.throws(() => call('duty-grant', dutyGrantRequest(), 93), { code: 'duty_exists' });
  assert.throws(() => call('duty-grant',
    dutyGrantRequest({ id: 'duty-ghost', principal: 'nobody' }), 94), { code: 'duty_principal_scope' });
  assert.throws(() => call('duty-grant',
    dutyGrantRequest({ id: 'duty-unknown-broker', broker: 'nowhere' }), 95), { code: 'unknown_broker' });
  assert.throws(() => call('duty-grant',
    dutyGrantRequest({ id: 'duty-bad-window', validFrom: time(500), validTo: time(100) }), 96),
  { code: 'duty_window' });
  assert.throws(() => call('duty-grant',
    dutyGrantRequest({ id: 'duty-bad-filter', filters: ['shed/a/+alarm'] }), 97), { code: 'bad_filter' });

  call('duty-end', { id: dutyGrantId, operator: 'coop-desk', endedAt: time(200) }, 200);
  assert.throws(() => call('duty-end', { id: dutyGrantId, operator: 'coop-desk' }, 201), { code: 'duty_ended' });
  assert.throws(() => call('duty-end', { id: 'missing-grant', operator: 'coop-desk' }, 202),
    { code: 'unknown_duty' });
  assert.throws(() => call('duty-end',
    { id: 'duty-never-registered', operator: 'x', endedAt: time(50) }, 203), { code: 'unknown_duty' });
  call('duty-grant', dutyGrantRequest({ id: 'duty-other-window' }), 210);
  assert.throws(() => call('duty-end',
    { id: 'duty-other-window', operator: 'x', endedAt: time(50) }, 211), { code: 'duty_end_time' });
  assert.throws(() => call('duty-end',
    { id: 'duty-other-window', operator: 'x', endedAt: time(999) }, 212), { code: 'duty_end_future' });
  assert.equal(call('verify', {}, 213).sequence, 4); // initialize, grant, end, second grant
});

test('same principal keeps a long-term subscription alongside a duty subscription and handover cuts only the duty purpose', (t) => {
  const { call } = testStore(t);
  call('duty-grant', dutyGrantRequest(), 90);
  call('capture', batch('early-high', [pub(8, 'sensor', dutyAlarm, { observed: driftObserved }, 108)]), 120);
  call('duty-end', { id: dutyGrantId, operator: 'coop-desk', endedAt: time(200), handoverTo: 'chen' }, 200);

  const fill = call('capture', batch('old-shift', [
    connect(1, 'sensor', 'sensor', 101),
    connect(2, 'lin-session', 'lin', 102),
    sub(3, 'lin-session', [subscription(dutyTemp, 1), subscription(dutyAlarm, 1)], 103),
    pub(4, 'sensor', dutyAlarm, { observed: [{ session: 'lin-session', qos: 1 }] }, 104),
    pub(5, 'sensor', dutyTemp, { observed: [{ session: 'lin-session', qos: 1 }] }, 105),
    pub(6, 'sensor', dutyOtherAlarm, { observed: [] }, 106),
    pub(7, 'sensor', dutyAlarm, { observed: [{ session: 'lin-session', qos: 1 }] }, 107),
  ]), 250);
  assert.equal(fill.through, 8);
  const subFilters = Object.fromEntries(fill.applied[2].filters.map((item) => [item.filter, item]));
  assert.equal(subFilters[dutyTemp].authority, 'policy');
  assert.equal(subFilters[dutyAlarm].allowed, true);
  assert.equal(subFilters[dutyAlarm].authority, 'duty');
  assert.equal(subFilters[dutyAlarm].grant, dutyGrantId);
  assert.deepEqual(fill.applied[3].deliveries,
    [{ session: 'lin-session', qos: 1, filters: [dutyAlarm] }]);
  assert.equal(fill.applied[3].authorities[0].purpose, 'a-depot-temperature-alarm');
  assert.deepEqual(fill.applied[4].deliveries,
    [{ session: 'lin-session', qos: 1, filters: [dutyTemp] }]);
  assert.deepEqual(fill.applied[5].deliveries, []);
  assert.deepEqual(fill.applied[7].comparison.qosMismatch,
    [{ session: 'lin-session', expected: 1, actual: 0 }]);

  call('open-case', { id: 'duty-drift', broker: east, offset: 8, operator: 'desk', owner: 'lin' }, 255);
  const next = call('capture', batch('next-shift', [
    connect(9, 'chen-session', 'chen', 205),
    sub(10, 'chen-session', [subscription(dutyTemp, 1)], 206),
    pub(11, 'sensor', dutyTemp, { observed: [
      { session: 'chen-session', qos: 1 }, { session: 'lin-session', qos: 1 }] }, 207),
    pub(12, 'sensor', dutyAlarm, { observed: [] }, 208),
  ]), 260);
  assert.deepEqual(next.applied[2].deliveries, [
    { session: 'chen-session', qos: 1, filters: [dutyTemp] },
    { session: 'lin-session', qos: 1, filters: [dutyTemp] },
  ]);
  assert.deepEqual(next.applied[3].deliveries, []);
  assert.deepEqual(next.applied[3].authorities, []);

  const record = call('duty-record', { id: dutyGrantId }, 261);
  assert.equal(record.status, 'ended_early');
  assert.equal(record.window.closesAt, time(200));
  assert.deepEqual(record.receipts.map(({ offset }) => offset), [4, 7, 8]);
  assert.equal(record.receipts[2].drift, true);
  assert.deepEqual(record.pendingCases, [{ id: 'duty-drift', offset: 8, owner: 'lin', topic: dutyAlarm }]);
  const caseRecord = call('case-record', { id: 'duty-drift' }, 261);
  assert.equal(caseRecord.closed, null);
  assert.equal(caseRecord.raw.owner, 'lin');
  assert.equal(caseRecord.evidence.outcome.authorities[0].grant, dutyGrantId);

  const view = call('status', { broker: east }, 261);
  const lin = view.sessions.find(({ id }) => id === 'lin-session');
  assert.ok(lin, 'the old connection stays online after shift end');
  const linFilters = Object.fromEntries(lin.filters.map((rule) => [rule.filter, rule]));
  assert.equal(linFilters[dutyTemp].allowed, true);
  assert.equal(linFilters[dutyTemp].authority, 'policy');
  assert.equal(linFilters[dutyAlarm].allowed, false);
  assert.equal(linFilters[dutyAlarm].reason, 'outside_grant');
  assert.equal(view.duties[0].status, 'ended_early');

  const history = call('broker-history', { broker: east, asOf: time(250) }, 261);
  assert.equal(history.observedOperations, 5);
  assert.equal(history.result.confirmedThrough, 8);
  assert.equal(history.result.duties[0].status, 'ended_early');

  const verified = call('verify', {}, 262);
  assert.equal(verified.sequence, 7);
  assert.equal(verified.frames, 12);
});

test('natural expiry and narrow scope stop duty delivery without touching the long-term grant', (t) => {
  const { call } = testStore(t);
  call('duty-grant', dutyGrantRequest({ validFrom: time(100), validTo: time(200) }), 90);
  const result = call('capture', batch('window-stream', [
    connect(1, 'sensor', 'sensor', 101),
    connect(2, 'lin-session', 'lin', 102),
    sub(3, 'lin-session', [subscription(dutyAlarm, 1), subscription(dutyTemp, 1)], 103),
    pub(4, 'sensor', dutyAlarm, { observed: [{ session: 'lin-session', qos: 1 }] }, 104),
    pub(5, 'sensor', dutyOtherAlarm, { observed: [] }, 105),
    pub(6, 'sensor', dutyAlarm, { observed: [] }, 201),
    pub(7, 'sensor', dutyTemp, { observed: [{ session: 'lin-session', qos: 1 }] }, 202),
  ]), 210);
  assert.equal(result.through, 7);
  assert.deepEqual(result.applied[3].deliveries,
    [{ session: 'lin-session', qos: 1, filters: [dutyAlarm] }]);
  assert.deepEqual(result.applied[4].deliveries, []); // other depot purpose outside scope
  assert.deepEqual(result.applied[5].deliveries, []); // after scheduled expiry
  assert.deepEqual(result.applied[6].deliveries,
    [{ session: 'lin-session', qos: 1, filters: [dutyTemp] }]); // long-term untouched
  assert.equal(call('duty-list', { broker: east, state: 'expired' }, 211).items.length, 1);
  assert.equal(call('duty-list', { broker: east, state: 'active' }, 211).items.length, 0);
});

test('a standing explicit deny cannot be widened by a duty approval', (t) => {
  const policy = dutyPolicy('deny-base');
  policy.principals[1].subscribe = {
    allow: ['shed/a/#'], deny: ['shed/a/internal/#'], maxQos: 1, retained: false,
  };
  const { call } = testStore(t, policy);
  call('duty-grant', dutyGrantRequest({ id: 'duty-deny', filters: ['shed/a/internal/#'] }), 90);
  const result = call('capture', batch('deny-stream', [
    connect(1, 'sensor', 'sensor', 101),
    connect(2, 'lin-session', 'lin', 102),
    sub(3, 'lin-session', [subscription('shed/a/internal/#', 1)], 103),
    pub(4, 'sensor', 'shed/a/internal/alarm', { observed: [] }, 104),
  ]), 110);
  assert.equal(result.applied[2].filters[0].allowed, false);
  assert.equal(result.applied[2].filters[0].reason, 'explicit_deny');
  assert.deepEqual(result.applied[3].deliveries, []);
  assert.deepEqual(result.applied[3].authorities, []);
  const record = call('duty-record', { id: 'duty-deny' }, 111);
  assert.deepEqual(record.receipts, []);
});

test('check-subscription annotates the active duty approval while keeping the policy verdict', (t) => {
  const { call } = testStore(t);
  call('duty-grant', dutyGrantRequest(), 90);
  const tempCheck = call('check-subscription',
    { broker: east, principal: 'lin', filter: dutyTemp, qos: 1, receiveRetained: false }, 150);
  assert.equal(tempCheck.allowed, true);
  assert.equal(tempCheck.duty.length, 1);
  assert.equal(tempCheck.duty[0].id, dutyGrantId);
  assert.equal(tempCheck.duty[0].wouldAllow, false, 'the alarm-purpose grant does not cover temperature topics');
  const alarmCheck = call('check-subscription',
    { broker: east, principal: 'lin', filter: dutyAlarm, qos: 1, receiveRetained: false }, 150);
  assert.equal(alarmCheck.allowed, false);
  assert.equal(alarmCheck.reason, 'outside_grant');
  assert.equal(alarmCheck.duty.length, 1);
  assert.equal(alarmCheck.duty[0].id, dutyGrantId);
  assert.equal(alarmCheck.duty[0].wouldAllow, true);
  const map = call('grant-map', { broker: east, topics: [dutyAlarm], qos: 1 }, 150).entries[0];
  assert.deepEqual(map.readers, []);
  assert.deepEqual(map.dutyReaders, [{ principal: 'lin', grant: dutyGrantId,
    purpose: 'a-depot-temperature-alarm', approval: 'approval-q006-1' }]);
});

test('command aliases route to the duty workflow and store canonical actions', (t) => {
  const { file, call } = testStore(t);
  run(file, 'grant-duty', dutyGrantRequest(), now(90));
  const listed = run(file, 'duty-grants', { broker: east }, now(150));
  assert.equal(listed.items.length, 1);
  assert.equal(listed.items[0].id, dutyGrantId);
  const recorded = run(file, 'duty-records', { id: dutyGrantId }, now(151));
  assert.equal(recorded.status, 'active');
  const audit = call('audit', { action: 'duty-grant' }, 152);
  assert.equal(audit.items[0].action, 'duty-grant');
});
