import { knownPolicy } from '../ledger/ingest.mjs';
import { matches, filter } from '../mqtt/topics.mjs';
import { id, integer, iso, need, object, order } from '../values.mjs';

function coverageClass(frame) {
  if (!frame.applied) return 'pending';
  const actual = frame.outcome.comparison;
  if (!actual || actual.observed !== 'present') return 'without_observation';
  if (actual.unexpected.length || actual.omitted.length || actual.qosMismatch.length) return 'different';
  return frame.outcome.state === 'accepted' ? 'matched' : 'blocked_consistently';
}

function counters() {
  return { matched: 0, different: 0, pending: 0, without_observation: 0, blocked_consistently: 0 };
}

function mergeRange(ranges, start, end) {
  const previous = ranges.at(-1);
  if (previous && previous.end + 1 >= start) previous.end = Math.max(previous.end, end);
  else ranges.push({ start, end });
}

function assessRows(rows, start, end, pattern) {
  const summary = counters();
  const missing = [];
  const evidence = [];
  const policies = new Map();
  const collectors = new Map();
  let head = start;
  for (const row of rows) {
    if (head < row.offset) mergeRange(missing, head, row.offset - 1);
    head = row.offset + 1;
    if (row.body.kind !== 'publish' || (pattern && !matches(pattern, row.body.data.topic))) continue;
    const status = coverageClass(row);
    if (!policies.has(row.policy)) policies.set(row.policy, counters());
    if (!collectors.has(row.recorder)) collectors.set(row.recorder, counters());
    summary[status]++;
    policies.get(row.policy)[status]++;
    collectors.get(row.recorder)[status]++;
    if (status !== 'matched' && status !== 'blocked_consistently') {
      evidence.push({ offset: row.offset, at: iso(row.at), topic: row.body.data.topic, status, policy: row.policy });
    }
  }
  if (head <= end) mergeRange(missing, head, end);
  return { summary, missing, evidence, policies, collectors };
}

function display(summary) {
  return [...summary].sort(([a], [b]) => order(a, b))
    .map(([key, values]) => ({ key, ...values }));
}

export function coverage(db, raw, at) {
  object(raw, 'coverage', ['broker', 'start', 'end'], ['filter', 'exampleLimit']);
  const broker = id(raw.broker, 'broker');
  const start = integer(raw.start, 1, Number.MAX_SAFE_INTEGER - 1, 'start');
  const end = integer(raw.end, start, Math.min(Number.MAX_SAFE_INTEGER - 1, start + 999), 'end');
  const sample = integer(raw.exampleLimit ?? 20, 0, 100, 'exampleLimit');
  const pattern = Object.hasOwn(raw, 'filter') ? filter(raw.filter) : null;
  const policy = knownPolicy(db, at, at);
  const cursor = db.cursor(broker);
  need(policy.brokers.has(broker) || cursor.body || db.pending(broker, 1).length,
    'unknown_broker', '没有这个代理');
  const records = db.framePage(broker, start - 1, end - start + 1).filter(({ offset }) => offset <= end);
  const facts = assessRows(records, start, end, pattern);
  const checked = facts.summary.matched + facts.summary.different + facts.summary.blocked_consistently;
  const missingCount = facts.missing.reduce((sum, item) => sum + item.end - item.start + 1, 0);
  const state = facts.summary.different > 0 ? 'drift_visible' :
    missingCount || facts.summary.pending || facts.summary.without_observation ? 'incomplete' :
    checked ? 'supported' : 'no_matching_publication';
  return {
    broker, range: { start, end }, filter: pattern, currentPolicy: policy.id,
    confirmedThrough: cursor.floor, state, knownFrames: records.length, missingCount,
    counts: facts.summary, missing: facts.missing,
    policyBreakdown: display(facts.policies), collectorBreakdown: display(facts.collectors),
    examples: facts.evidence.slice(0, sample), additionalExamples: Math.max(0, facts.evidence.length - sample),
  };
}
