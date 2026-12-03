import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { alarm, batch, east, established, policy, pub, time } from './fixtures.mjs';

const dir = mkdtempSync(join(tmpdir(), 'coldmq-case-'));
const path = join(dir, 'audit.sqlite');
const observed = [{ session: 'operator', qos: 1 }, { session: 'viewer', qos: 1 }];

function call(command, input, seconds) {
  const answer = spawnSync(process.execPath, ['--disable-warning=ExperimentalWarning', 'bin/coldmq.mjs',
    '--db', path, '--at', time(seconds), command], { input: JSON.stringify(input), encoding: 'utf8', timeout: 5000 });
  if (answer.status !== 0) throw new Error(command + ' ' + (answer.stderr || answer.error));
  return JSON.parse(answer.stdout);
}

try {
  call('initialize', policy(), 0);
  call('capture', batch('first-seen', [pub(6, 'sensor', alarm, { retain: true, observed: [observed[0]] })]), 6);
  const gap = call('status', { broker: east }, 7);
  assert.equal(gap.state, 'awaiting_gap');
  assert.deepEqual(gap.missing, [{ from: 1, to: 5 }]);
  const settled = call('capture', batch('earlier', established()), 8);
  assert.equal(settled.through, 6);
  const absent = settled.applied.at(-1).comparison.omitted;
  assert.deepEqual(absent, ['viewer']);
  call('open-case', { id: 'delivery-check', broker: east, offset: 6, operator: 'desk', owner: 'reviewer' }, 9);
  call('capture', batch('clean', [pub(7, 'sensor', alarm, { observed }, 10)]), 10);
  const recovered = call('resolve-case', { id: 'delivery-check', operator: 'reviewer', decision: 'recovered',
    offset: 7, note: '复核同一告警的新投递' }, 11);
  assert.equal(recovered.confirmed.offset, 7);

  const revised = policy('next', 15);
  revised.principals[0].publish.retained = false;
  const preview = call('propose', { id: 'retain-change', operator: 'desk', expected: 'base', next: revised }, 12);
  call('review', { id: 'retain-change', operator: 'reviewer', digest: preview.digest, decision: 'approve' }, 13);
  const held = call('status', { broker: east }, 15);
  assert.equal(held.retained.held[0].offset, 6);
  const archive = call('broker-history', { broker: east, asOf: time(11) }, 15);
  assert.equal(archive.result.retained.entries[0].offset, 6);
  const check = call('verify', {}, 15);
  assert.equal(check.sequence, 8);
  console.log(JSON.stringify({ gap: gap.state, released: settled.through, discrepancy: absent[0],
    recovered: recovered.decision, held: held.retained.held.length, verified: check.sequence }));
} finally {
  rmSync(dir, { recursive: true, force: true });
}
