import assert from 'node:assert/strict';
import test from 'node:test';
import { spawn } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { run } from '../service.mjs';
import {
  alarm, batch, connect, east, established, now, other, policy, pub, stop, sub, subscription,
  temperature, time, un, west,
} from '../examples/fixtures.mjs';

function fixture(t, initial = policy()) {
  const directory = mkdtempSync(join(tmpdir(), 'coldmq-streams-'));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  const path = join(directory, 'audit.sqlite');
  const call = (command, raw, seconds) => run(path, command, raw, now(seconds));
  call('initialize', initial, 0);
  return { path, call };
}

test('gap blocks authorization and retained state until actual prerequisite arrives', (t) => {
  const { call } = fixture(t);
  const sample = pub(6, 'sensor', alarm, { retain: true, observed: [
    { session: 'operator', qos: 1 }, { session: 'viewer', qos: 1 },
  ] });
  const arrival = call('capture', batch('early-six', [sample]), 7);
  assert.equal(arrival.through, 0);
  assert.deepEqual(arrival.applied, []);
  const pending = call('status', { broker: east }, 7);
  assert.equal(pending.state, 'awaiting_gap');
  assert.deepEqual(pending.missing, [{ from: 1, to: 5 }]);
  assert.deepEqual(pending.sessions, []);
  assert.deepEqual(pending.retained.entries, []);
  const pendingFrame = call('frame', { broker: east, offset: 6 }, 7);
  assert.equal(pendingFrame.state, 'pending');
  assert.equal(pendingFrame.appliedBy, null);
  const release = call('capture', batch('earlier-five', established()), 8);
  assert.equal(release.through, 6);
  assert.deepEqual(release.applied.map(({ offset }) => offset), [1, 2, 3, 4, 5, 6]);
  const row = call('frame', { broker: east, offset: 6 }, 9);
  assert.equal(row.source, arrival.sequence);
  assert.equal(row.appliedBy, release.sequence);
  assert.deepEqual(row.outcome.deliveries.map(({ session }) => session), ['operator', 'viewer']);
  assert.equal(row.outcome.retention, 'stored');
  const before = call('broker-history', { broker: east, asOf: time(7) }, 9);
  assert.equal(before.observedOperations, 2);
  assert.equal(before.result.state, 'awaiting_gap');
  assert.deepEqual(before.result.retained.entries, []);
  const current = call('broker-history', { broker: east, asOf: time(8) }, 9);
  assert.equal(current.result.confirmedThrough, 6);
  assert.equal(current.result.retained.entries[0].offset, 6);
});

test('a conflict rejects the whole admitted batch without creating an offset or losing the pending fact', (t) => {
  const { call } = fixture(t);
  call('capture', batch('previous', [pub(6, 'sensor', alarm)]), 7);
  const changed = pub(6, 'sensor', other);
  assert.throws(() => call('capture', batch('collision', [...established(), changed]), 8), { code: 'offset_collision' });
  const state = call('status', { broker: east }, 8);
  assert.equal(state.confirmedThrough, 0);
  assert.deepEqual(state.pending, [6]);
  assert.throws(() => call('frame', { broker: east, offset: 1 }, 8), { code: 'unknown_offset' });
  assert.equal(call('frame', { broker: east, offset: 6 }, 8).record.data.topic, alarm);
  assert.equal(call('verify', {}, 8).sequence, 2);
  const actual = call('capture', batch('fixed', established()), 9);
  assert.equal(actual.through, 6);
});

test('repeat exact batch and equivalent offset do not redispatch or change the original source', (t) => {
  const { call } = fixture(t);
  const ready = batch('start', established());
  const initial = call('capture', ready, 5);
  const duplicate = call('capture', structuredClone(ready), 6);
  assert.equal(duplicate.duplicate, true);
  assert.equal(duplicate.sequence, initial.sequence);
  const resend = call('capture', batch('repeat', established(), east, 'regional'), 7);
  assert.equal(resend.applied.length, 0);
  assert.ok(resend.filed.every(({ disposition, original }) => disposition === 'duplicate' && original === initial.sequence));
  const source = call('frame', { broker: east, offset: 3 }, 8);
  assert.equal(source.collector, 'field-east');
  assert.equal(source.source, initial.sequence);
  ready.events.pop();
  assert.throws(() => call('capture', ready, 8), { code: 'batch_collision' });
});

test('broker boundaries separate recorder authorization, cursor and retained records', (t) => {
  const { call } = fixture(t);
  assert.throws(() => call('capture', batch('wrong', [connect(1, 'sensor', 'device')], west, 'field-east'), 4),
    { code: 'collector_denied' });
  call('capture', batch('east-ready', established()), 5);
  call('capture', batch('west-ready', [connect(1, 'sensor', 'device'), connect(2, 'viewer', 'workshop'),
    pub(3, 'sensor', alarm, { retain: true })], west), 6);
  assert.equal(call('frame', { broker: west, offset: 2 }, 6).outcome.reason, 'principal_scope');
  assert.deepEqual(call('frame', { broker: west, offset: 3 }, 6).outcome.deliveries, []);
  const listing = call('brokers', {}, 6);
  assert.equal(listing.totals.sessions, 4);
  assert.equal(listing.totals.visibleRetained, 1);
  assert.deepEqual(listing.brokers.map(({ confirmedThrough }) => confirmedThrough), [5, 3]);
  assert.equal(listing.brokers[1].retained.entries[0].topic, alarm);
  assert.deepEqual(listing.brokers[0].retained.entries, []);
});

test('recording order checks both neighboring accepted offsets and prevents unbounded gaps', (t) => {
  const { call } = fixture(t);
  call('capture', batch('later', [pub(3, 'sensor', alarm, {}, 4)]), 6);
  const misordered = connect(2, 'sensor', 'device', 5);
  assert.throws(() => call('capture', batch('time-conflict', [misordered]), 7), { code: 'capture_order' });
  assert.throws(() => call('capture', batch('large-gap', [connect(1501, 'sensor', 'device', 5)]), 7), { code: 'gap_limit' });
  call('capture', batch('filler', [connect(2, 'viewer', 'workshop', 3), connect(1, 'sensor', 'device', 2)]), 8);
  assert.equal(call('status', { broker: east }, 8).confirmedThrough, 3);
  assert.equal(call('frame', { broker: east, offset: 3 }, 8).state, 'accepted');
});

test('partial subscribe, overlapping matching filters and unsubscribe drive a single delivery result', (t) => {
  const { call } = fixture(t);
  const frames = established().slice(0, 2);
  frames.push(sub(3, 'viewer', [subscription('shed/a/#'), subscription(alarm, 1), subscription('shed/+/alarm', 2),
    subscription('shed/a/alarm/#', 2)]));
  frames.push(pub(4, 'sensor', alarm, { qos: 2, observed: [{ session: 'viewer', qos: 1 }] }));
  frames.push(un(5, 'viewer', ['shed/a/alarm/#', 'nonexistent/#']));
  frames.push(pub(6, 'sensor', alarm, { qos: 2, observed: [{ session: 'viewer', qos: 1 }] }));
  const audit = call('capture', batch('partial', frames), 7);
  assert.equal(audit.applied[2].state, 'partial');
  assert.deepEqual(audit.applied[2].filters.map(({ allowed }) => allowed), [false, true, false, true]);
  assert.equal(audit.applied[2].filters[0].witness, 'shed/a/internal');
  const delivery = audit.applied[3];
  assert.deepEqual(delivery.deliveries, [{ session: 'viewer', qos: 2, filters: [alarm, 'shed/a/alarm/#'] }]);
  assert.deepEqual(delivery.comparison.qosMismatch, [{ session: 'viewer', expected: 2, actual: 1 }]);
  assert.deepEqual(audit.applied[4].filters.map(({ removed }) => removed), [true, false]);
  assert.deepEqual(audit.applied[5].comparison.qosMismatch, []);
});

test('retained owner is preserved even when another producer may publish the same topic', (t) => {
  const { call } = fixture(t);
  const rows = [connect(1, 'sensor', 'device'), connect(2, 'secondary', 'backup'),
    pub(3, 'sensor', alarm, { retain: true }), pub(4, 'secondary', alarm, { retain: true }),
    pub(5, 'secondary', alarm, { retain: true, bytes: 0 }), connect(6, 'viewer', 'workshop'),
    sub(7, 'viewer', [subscription(alarm, 1, true)]), pub(8, 'sensor', alarm, { retain: true, bytes: 0 }),
    sub(9, 'viewer', [subscription(alarm, 1, true)])];
  const result = call('capture', batch('retained', rows), 10);
  assert.equal(result.applied[2].retention, 'stored');
  assert.equal(result.applied[3].reason, 'retained_owner');
  assert.equal(result.applied[4].reason, 'retained_owner');
  assert.equal(result.applied[6].filters[0].retained[0].offset, 3);
  assert.equal(result.applied[7].retention, 'removed');
  assert.deepEqual(result.applied[8].filters[0].retained, []);
  assert.equal(call('verify', {}, 10).frames, 9);
});

test('session and retained limits do not erase accepted state on failure', (t) => {
  const config = policy();
  config.brokers[0].maxSessions = 2;
  config.brokers[0].maxRetained = 1;
  config.principals[1].maxFilters = 1;
  const { call } = fixture(t, config);
  const steps = [connect(1, 'sensor', 'device'), connect(2, 'viewer', 'workshop'),
    connect(3, 'too-many', 'duty'), sub(4, 'viewer', [subscription(alarm), subscription(temperature)]),
    pub(5, 'sensor', alarm, { retain: true }), pub(6, 'sensor', temperature, { retain: true }),
    stop(7, 'viewer'), connect(8, 'viewer', 'workshop'), connect(9, 'different', 'duty')];
  const result = call('capture', batch('limits', steps), 10);
  assert.equal(result.applied[2].reason, 'session_limit');
  assert.equal(result.applied[3].filters[1].reason, 'session_filter_limit');
  assert.equal(result.applied[5].reason, 'retained_limit');
  assert.equal(result.applied[7].reason, 'session_reused');
  const catalog = call('status', { broker: east }, 11);
  assert.deepEqual(catalog.sessions.map(({ id }) => id), ['different', 'sensor']);
  assert.equal(catalog.retained.entries.length, 1);
  assert.equal(catalog.retained.entries[0].topic, alarm);
});

function cli(path, request) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ['--disable-warning=ExperimentalWarning', 'bin/coldmq.mjs',
      '--db', path, '--at', time(5), 'capture']);
    let stdout = '';
    let stderr = '';
    child.stdout.on('data', (part) => { stdout += part; });
    child.stderr.on('data', (part) => { stderr += part; });
    child.on('error', reject);
    child.on('close', (status) => resolve({ status, stdout, stderr }));
    child.stdin.end(JSON.stringify(request));
  });
}

test('independent CLI processes serialize identical batches and expose original ordering', async (t) => {
  const { path, call } = fixture(t);
  const input = batch('concurrent', established());
  const result = await Promise.all([cli(path, input), cli(path, input)]);
  assert.deepEqual(result.map(({ status }) => status), [0, 0], JSON.stringify(result));
  const receipts = result.map(({ stdout }) => JSON.parse(stdout));
  assert.deepEqual(receipts.map(({ duplicate }) => duplicate).sort(), [false, true]);
  assert.deepEqual(receipts.map(({ sequence }) => sequence), [2, 2]);
  assert.equal(call('verify', {}, 6).frames, 5);
  assert.equal(call('status', { broker: east }, 6).confirmedThrough, 5);
});

test('replay detects a corrupt projection separately from a broken operation digest', (t) => {
  const { call, path } = fixture(t);
  call('capture', batch('base', established()), 5);
  const audited = call('verify', {}, 6);
  const anchor = { sequence: audited.sequence, digest: audited.digest };
  assert.equal(audited.frames, 5);
  assert.equal(audited.policies, 1);
  assert.throws(() => call('verify', { anchor: { ...anchor, digest: '5'.repeat(64) } }, 6), { code: 'anchor_mismatch' });
  const edited = new DatabaseSync(path);
  try {
    edited.prepare("UPDATE frame SET outcome=json_set(outcome,'$.state','invented') WHERE broker=? AND offset=3").run(east);
    assert.throws(() => call('verify', { anchor }, 6), { code: 'projection_changed' });
    edited.prepare("UPDATE operations SET body=json_set(body,'$.digest','altered') WHERE seq=2").run();
    assert.throws(() => call('verify', {}, 6), { code: 'broken_chain' });
  } finally {
    edited.close();
  }
});
