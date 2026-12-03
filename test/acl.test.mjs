import assert from 'node:assert/strict';
import test from 'node:test';
import { compilePolicy, permittedPrincipal, publishGate, subscribeGate, brokerDiff } from '../acl/policy.mjs';
import { decode } from '../mqtt/records.mjs';
import { filter, matches, name, unauthorizedWitness } from '../mqtt/topics.mjs';
import { alarm, batch, connect, east, now, policy, pub, sub, subscription, west } from '../examples/fixtures.mjs';

test('literal and filter grammar separates topics, system channels and share syntax', () => {
  for (const good of ['shed/a/alarm', '$SYS/broker', 'x.y/z-7', 'a', 'A']) {
    assert.equal(name(good), good);
  }
  for (const invalid of ['shed//temp', 'shed/a/#', '#', 'shed/+/temp', '/a', '$SYS/$NODE', ' ']) {
    assert.throws(() => name(invalid), { code: 'bad_topic' }, invalid);
  }
  for (const invalid of ['shed/+a', 'shed/#/alarm', '$share/staff/shed/#', '//', 'shed/a+b', 'shed/a/$b']) {
    assert.throws(() => filter(invalid), { code: 'bad_filter' }, invalid);
  }
  for (const accepted of ['shed/#', '+/+/temp', '$SYS/#', '#']) assert.equal(filter(accepted), accepted);
});

test('single, suffix and system matching respect whole topic levels', () => {
  assert.equal(matches('shed/a/#', 'shed/a'), true);
  assert.equal(matches('shed/a/#', 'shed/a/alarm'), true);
  assert.equal(matches('shed/a/#', 'shed/ab/alarm'), false);
  assert.equal(matches('shed/+/alarm', 'shed/a/alarm'), true);
  assert.equal(matches('shed/+/alarm', 'shed/a/floor/alarm'), false);
  assert.equal(matches('#', '$SYS/a'), false);
  assert.equal(matches('+/a', '$SYS/a'), false);
  assert.equal(matches('$SYS/#', '$SYS/a'), true);
  assert.equal(matches('shed/a', 'Shed/a'), false);
});

test('filter containment spans union of grants and honors deny overlap', () => {
  assert.equal(unauthorizedWitness('shed/a/#', ['shed/a', 'shed/a/+/#'], []), null);
  assert.equal(unauthorizedWitness('shed/a/+', ['shed/+/#'], ['shed/b/#']), null);
  const conflict = unauthorizedWitness('shed/a/#', ['shed/#'], ['shed/a/private/#']);
  assert.deepEqual(conflict, { topic: 'shed/a/private', reason: 'explicit_deny' });
  const outside = unauthorizedWitness('shed/+/alarm', ['shed/a/#'], []);
  assert.ok(matches('shed/+/alarm', outside.topic));
  assert.equal(matches('shed/a/#', outside.topic), false);
  assert.equal(outside.reason, 'outside_grant');
  assert.deepEqual(unauthorizedWitness('$SYS/#', ['#'], []), { topic: '$SYS', reason: 'outside_grant' });
  assert.equal(unauthorizedWitness('#', ['#'], ['$SYS/#']), null);
});

test('a minimal fallback finds a feasible witness near the topic length limit', () => {
  const base = Array.from({ length: 6 }, () => 'b'.repeat(40)).join('/');
  const root = base + '/' + 'z'.repeat(9);
  assert.equal(root.length, 255);
  const shortened = root.slice(0, -1);
  assert.equal(shortened.length, 254);
  const requested = shortened + '/+';
  assert.doesNotThrow(() => filter(requested));
  const outside = unauthorizedWitness(requested, [shortened + '/a'], []);
  assert.equal(outside.topic.length, 256);
  assert.equal(matches(requested, outside.topic), true);
  assert.equal(matches(shortened + '/a', outside.topic), false);
});

test('principal grants couple brokerage, topic, QoS and retained status independently', () => {
  const compiled = compilePolicy(policy());
  const maker = permittedPrincipal(compiled, east, 'device');
  const technician = permittedPrincipal(compiled, east, 'workshop');
  const operator = permittedPrincipal(compiled, east, 'duty');
  assert.equal(permittedPrincipal(compiled, west, 'workshop'), null);
  assert.deepEqual(publishGate(maker, alarm, 2, true), { allowed: true });
  assert.deepEqual(publishGate(maker, 'shed/b/alarm', 1, false), { allowed: false, reason: 'outside_grant' });
  assert.deepEqual(subscribeGate(technician, 'shed/a/#', 1, true),
    { allowed: false, reason: 'explicit_deny', witness: 'shed/a/internal' });
  assert.deepEqual(subscribeGate(operator, 'shed/+/alarm', 2, false), { allowed: false, reason: 'subscribe_qos' });
  assert.deepEqual(subscribeGate(operator, 'shed/+/alarm', 1, true), { allowed: false, reason: 'retained_read_forbidden' });
  assert.deepEqual(subscribeGate(operator, 'shed/+/alarm', 1, false), { allowed: true });
});

test('policy references and difference preserve unaffected brokers', () => {
  const raw = policy();
  const cp = compilePolicy(raw);
  const changed = policy('new', 100);
  changed.brokers[0].collectors = ['regional'];
  changed.principals[1].subscribe.allow = ['shed/a/temp'];
  const impact = brokerDiff(cp, compilePolicy(changed));
  assert.deepEqual(impact.find(({ broker }) => broker === east),
    { broker: east, brokerChange: 'changed', principals: [{ principal: 'workshop', kind: 'changed' }] });
  assert.deepEqual(impact.find(({ broker }) => broker === west), { broker: west, brokerChange: 'unchanged', principals: [] });
  changed.principals[0].brokers.push('undeclared');
  assert.throws(() => compilePolicy(changed), { code: 'unknown_broker' });
  const duplicated = policy();
  duplicated.principals.push(duplicated.principals[0]);
  assert.throws(() => compilePolicy(duplicated), { code: 'duplicate' });
});

test('batch decode rejects topic ambiguity, duplicate offsets, future time and extra payload', () => {
  const hello = connect(1, 'source', 'device');
  const valid = decode(batch('ok', [hello, pub(2, 'source', alarm)]), now(2));
  assert.equal(valid.events[0].at, now(1));
  assert.equal(valid.events[1].data.bytes, 24);
  assert.throws(() => decode(batch('dup', [hello, hello]), now(3)), { code: 'duplicate' });
  assert.throws(() => decode(batch('early', [hello]), now(0)), { code: 'future_record' });
  assert.throws(() => decode(batch('old', [hello]), now(8*86400)), { code: 'old_record' });
  const wrong = sub(2, 'source', [subscription('shed/#/temp')]);
  assert.throws(() => decode(batch('wrong', [wrong]), now(3)), { code: 'bad_filter' });
  const plaintext = pub(2, 'source', alarm, { payload: '明文' });
  assert.throws(() => decode(batch('plaintext', [plaintext]), now(3)), { code: 'unknown_field' });
});

test('a delivery sample distinguishes absent and explicitly empty observations', () => {
  const records = decode(batch('trace', [
    pub(1, 'source', alarm), pub(2, 'source', alarm, { observed: [] }),
    pub(3, 'source', alarm, { observed: [{ session: 'zed', qos: 2 }, { session: 'alpha', qos: 0 }] }),
  ]), now(5)).events;
  assert.equal(records[0].data.observed, undefined);
  assert.deepEqual(records[1].data.observed, []);
  assert.deepEqual(records[2].data.observed.map(({ session }) => session), ['alpha', 'zed']);
  const bad = pub(1, 'source', alarm, { observed: [{ session: 'one', qos: 0 }, { session: 'one', qos: 1 }] });
  assert.throws(() => decode(batch('dup', [bad]), now(2)), { code: 'duplicate' });
});
