// q006 end-to-end verification: a borrowed technician keeps ONE long-term
// subscription and holds ONE time-boxed temporary duty subscription for the same
// principal. We register the duty approval through the real CLI, reconstruct the
// shift stream (including a late gap-fill that arrives after early handover),
// open the one pending deviation and trace its owner, then re-check actual
// receipts after handover to see which topic purpose was affected.
//
// Run: npm run duty   (or node --disable-warning=ExperimentalWarning examples/duty-handover.mjs)
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  batch, connect, dutyAlarm, dutyGrantId, dutyGrantRequest, dutyPolicy, dutyTemp,
  dutyOtherAlarm, east, pub, sub, subscription, time,
} from './fixtures.mjs';

const dir = mkdtempSync(join(tmpdir(), 'coldmq-duty-'));
const dbPath = join(dir, 'duty.sqlite');

function call(command, input, seconds) {
  const answer = spawnSync(process.execPath, ['--disable-warning=ExperimentalWarning', 'bin/coldmq.mjs',
    '--db', dbPath, '--at', time(seconds), command], { input: JSON.stringify(input), encoding: 'utf8', timeout: 5000 });
  if (answer.status !== 0) throw new Error(command + ' failed: ' + (answer.stderr || answer.error));
  return JSON.parse(answer.stdout);
}

function callFailure(command, input, seconds) {
  const answer = spawnSync(process.execPath, ['--disable-warning=ExperimentalWarning', 'bin/coldmq.mjs',
    '--db', dbPath, '--at', time(seconds), command], { input: JSON.stringify(input), encoding: 'utf8', timeout: 5000 });
  assert.notEqual(answer.status, 0, command + ' should be rejected');
  return JSON.parse(answer.stderr).error;
}

const report = { checks: [] };
function check(name, actual, expected) {
  assert.deepEqual(actual, expected, name);
  report.checks.push(name);
}

try {
  // 0. Base ACL: `lin` has only the permanent long-term temperature filter.
  call('initialize', dutyPolicy(), 0);

  // 1. Register the temporary duty approval before the shift: one broker (east),
  //    one purpose (shed/a/alarm), window [100s, 400s), cited approval.
  const registered = call('duty-grant', dutyGrantRequest(), 90);
  assert.equal(registered.id, dutyGrantId);
  assert.equal(registered.status, 'scheduled');
  report.registeredSequence = registered.sequence;

  // 2. An old-shift alarm frame is filed early but sits in a gap (offsets 1-7
  //    missing), so it stays pending until the prerequisite records arrive.
  const earlyDrift = pub(8, 'sensor', dutyAlarm,
    { observed: [{ session: 'lin-session', qos: 0 }] }, 108);
  const early = call('capture', batch('early-high-offset-8', [earlyDrift]), 120);
  assert.equal(early.through, 0);
  assert.deepEqual(early.applied, []);

  // 3. Early handover at second 200 (scheduled end is 400): the termination is
  //    recorded as its own immutable ledger operation.
  const handed = call('duty-end', {
    id: dutyGrantId, operator: 'coop-desk', endedAt: time(200),
    note: '借调技术员提前交班，下一班接手原温度组', handoverTo: 'chen',
  }, 200);
  assert.equal(handed.status, 'ended_early');
  assert.equal(handed.closesAt, time(200));
  report.handover = handed;

  // 4. The old-shift records only arrive NOW (after termination) and fill the
  //    gap. Their collection times (101-108) lie inside the pre-handover window,
  //    so they are adjudicated with the duty approval valid at that time; the
  //    late capture cannot void the termination.
  const oldShift = [
    connect(1, 'sensor', 'sensor', 101),
    connect(2, 'lin-session', 'lin', 102),
    sub(3, 'lin-session', [subscription(dutyTemp, 1), subscription(dutyAlarm, 1)], 103),
    pub(4, 'sensor', dutyAlarm, { observed: [{ session: 'lin-session', qos: 1 }] }, 104),
    pub(5, 'sensor', dutyTemp, { observed: [{ session: 'lin-session', qos: 1 }] }, 105),
    pub(6, 'sensor', dutyOtherAlarm, { observed: [] }, 106),
    pub(7, 'sensor', dutyAlarm, { observed: [{ session: 'lin-session', qos: 1 }] }, 107),
  ];
  const filled = call('capture', batch('old-shift-gap-fill', oldShift), 250);
  assert.equal(filled.through, 8);
  assert.deepEqual(filled.applied.map(({ offset }) => offset), [1, 2, 3, 4, 5, 6, 7, 8]);

  const subscribeOutcome = filled.applied[2];
  assert.equal(subscribeOutcome.state, 'accepted');
  const subByFilter = Object.fromEntries(subscribeOutcome.filters.map((item) => [item.filter, item]));
  assert.equal(subByFilter[dutyTemp].allowed, true);
  assert.equal(subByFilter[dutyTemp].authority, 'policy');
  assert.equal(subByFilter[dutyAlarm].allowed, true);
  assert.equal(subByFilter[dutyAlarm].authority, 'duty');
  assert.equal(subByFilter[dutyAlarm].grant, dutyGrantId);

  check('during-shift temp-purpose alarm reaches lin via duty grant',
    filled.applied[3].deliveries,
    [{ session: 'lin-session', qos: 1, filters: [dutyAlarm] }]);
  check('during-shift long-term temperature reaches lin via permanent policy',
    filled.applied[4].deliveries,
    [{ session: 'lin-session', qos: 1, filters: [dutyTemp] }]);
  check('grant scope stays inside the assigned depot topic purpose',
    filled.applied[5].deliveries, []);
  assert.deepEqual(filled.applied[7].comparison.qosMismatch,
    [{ session: 'lin-session', expected: 1, actual: 0 }]);
  check('the pending drift keeps duty authority provenance at its event time',
    filled.applied[7].authorities,
    [{ session: 'lin-session', principal: 'lin', filter: dutyAlarm, authority: 'duty',
      grant: dutyGrantId, purpose: 'a-depot-temperature-alarm' }]);

  // 5. Register the one deviation for review; the owner is the previous shift
  //    technician who held the duty approval when the frame was collected.
  const caseOpened = call('open-case', {
    id: 'duty-drift-q006', broker: east, offset: 8, operator: 'desk', owner: 'lin',
  }, 255);
  assert.equal(caseOpened.evidence.offset, 8);

  // 6. Next shift `chen` joins the original long-term temperature group and
  //    receives; lin's old connection is still online and also keeps receiving
  //    the permanent temperature purpose. After the early handover, however, a
  //    new alarm on the duty-scoped topic must not reach lin's temp filter.
  const nextShift = [
    connect(9, 'chen-session', 'chen', 205),
    sub(10, 'chen-session', [subscription(dutyTemp, 1)], 206),
    pub(11, 'sensor', dutyTemp, { observed: [
      { session: 'chen-session', qos: 1 }, { session: 'lin-session', qos: 1 }] }, 207),
    pub(12, 'sensor', dutyAlarm, { observed: [] }, 208),
  ];
  const next = call('capture', batch('next-shift-original-group', nextShift), 260);
  assert.equal(next.through, 12);
  check('next shift and previous holder both receive the long-term temperature purpose',
    next.applied[2].deliveries,
    [{ session: 'chen-session', qos: 1, filters: [dutyTemp] },
      { session: 'lin-session', qos: 1, filters: [dutyTemp] }]);
  check('post-handover duty-purpose alarm has no recipient through the expired temp filter',
    next.applied[3].deliveries, []);
  assert.deepEqual(next.applied[3].authorities, []);

  // 7. Re-check through the tool views at the controlled current time.
  const record = call('duty-record', { id: dutyGrantId }, 261);
  assert.equal(record.status, 'ended_early');
  assert.equal(record.window.closesAt, time(200));
  assert.deepEqual(record.receipts.map(({ offset }) => offset), [4, 7, 8]);
  assert.equal(record.receipts[2].drift, true);
  assert.deepEqual(record.subscriptions.map(({ offset }) => offset), [3]);
  assert.deepEqual(record.pendingCases, [{
    id: 'duty-drift-q006', offset: 8, owner: 'lin', topic: dutyAlarm,
  }]);

  const caseRecord = call('case-record', { id: 'duty-drift-q006' }, 261);
  assert.equal(caseRecord.closed, null, 'the deviation is still awaiting review');
  assert.equal(caseRecord.raw.owner, 'lin');
  assert.equal(caseRecord.evidence.outcome.authorities[0].grant, dutyGrantId);

  const status = call('status', { broker: east }, 261);
  const lin = status.sessions.find(({ id }) => id === 'lin-session');
  const chen = status.sessions.find(({ id }) => id === 'chen-session');
  assert.ok(lin, 'lin connection remains online after handover');
  assert.ok(chen);
  const linFilters = Object.fromEntries(lin.filters.map((rule) => [rule.filter, rule]));
  assert.equal(linFilters[dutyTemp].allowed, true);
  assert.equal(linFilters[dutyTemp].authority, 'policy');
  assert.equal(linFilters[dutyAlarm].allowed, false);
  assert.equal(linFilters[dutyAlarm].reason, 'outside_grant');
  assert.equal(chen.filters[0].allowed, true);
  assert.equal(status.duties[0].status, 'ended_early');

  const deviations = call('deviations', { broker: east, from: 1, through: 12 }, 261);
  const driftEntry = deviations.deviations.find(({ offset }) => offset === 8);
  assert.deepEqual(driftEntry.changes,
    [{ session: 'lin-session', side: 'qos', expectedQos: 1, actualQos: 0 }]);

  const frame12 = call('frame', { broker: east, offset: 12 }, 261);
  assert.deepEqual(frame12.outcome.deliveries, []);
  const frame4 = call('frame', { broker: east, offset: 4 }, 261);
  assert.equal(frame4.outcome.authorities[0].authority, 'duty');

  const list = call('duty-list', { broker: east }, 261);
  assert.equal(list.items.length, 1);
  assert.equal(list.items[0].status, 'ended_early');

  // Alias routing through the CLI works too.
  const aliasRecord = call('duty-records', { id: dutyGrantId }, 261);
  assert.equal(aliasRecord.id, dutyGrantId);

  // Historical rebuild at the moment the late batch had just been admitted keeps
  // the termination visible and the confirmed cursor advanced.
  const history = call('broker-history', { broker: east, asOf: time(250) }, 261);
  assert.equal(history.result.confirmedThrough, 8);
  assert.equal(history.result.duties[0].status, 'ended_early');

  // 8. Contract failures are rejected with stable error codes and roll back.
  assert.equal(callFailure('duty-grant', dutyGrantRequest(), 270), 'duty_exists');
  assert.equal(callFailure('duty-end', { id: dutyGrantId, operator: 'coop-desk' }, 271), 'duty_ended');
  assert.equal(callFailure('duty-grant', dutyGrantRequest({ id: 'duty-ghost', principal: 'nobody' }), 272),
    'duty_principal_scope');
  assert.equal(callFailure('duty-grant',
    dutyGrantRequest({ id: 'duty-bad-window', validFrom: time(500), validTo: time(100) }), 273),
    'duty_window');

  // 9. Full replay still reproduces every materialized projection.
  const verified = call('verify', {}, 274);
  assert.equal(verified.sequence, 7);
  assert.equal(verified.frames, 12);
  assert.equal(verified.policies, 1);

  report.summary = {
    samePrincipal: 'lin holds long-term shed/+/temp plus temporary duty shed/a/alarm',
    registeredSequence: registered.sequence,
    handoverStatus: handed.status,
    affectedPurpose: { purpose: 'a-depot-temperature-alarm', filter: dutyAlarm,
      verdict: '临时值班用途在提前交班后停止收件（offset 12 无投递）' },
    unaffectedPurpose: { filter: 'shed/+/temp',
      verdict: '长期订阅用途继续按原许可投递，下一班 chen 与 lin 均收到 offset 11' },
    deviation: { id: 'duty-drift-q006', offset: 8, owner: 'lin', state: 'open_pending_review' },
    lateOldRecords: 'gap-fill at 250 adjudicated at event time 101-108; termination at 200 stands',
    verify: verified,
    checks: report.checks.length + 14,
  };
  console.log('DUTY_HANDOVER_VERIFY ' + JSON.stringify(report.summary));
} finally {
  rmSync(dir, { recursive: true, force: true });
}
