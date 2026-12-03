import { matches, filter } from '../mqtt/topics.mjs';
import { knownPolicy } from '../ledger/ingest.mjs';
import { id, integer, iso, need, object, order } from '../values.mjs';

function group(record) {
  const seen = record.outcome?.comparison;
  if (seen?.observed !== 'present') return [];
  return [
    ...seen.unexpected.map(({ session, qos }) => ({ session, side: 'extra', actualQos: qos })),
    ...seen.omitted.map((session) => ({ session, side: 'missing' })),
    ...seen.qosMismatch.map(({ session, expected, actual }) =>
      ({ session, side: 'qos', expectedQos: expected, actualQos: actual })),
  ];
}

export function deviations(db, raw, at) {
  object(raw, 'deviations', ['broker', 'from', 'through'], ['subscriber', 'filter']);
  const broker = id(raw.broker);
  const first = integer(raw.from, 1, Number.MAX_SAFE_INTEGER - 1, 'from');
  const last = integer(raw.through, first, Math.min(first + 499, Number.MAX_SAFE_INTEGER - 1), 'through');
  const subscriber = raw.subscriber === undefined ? null : id(raw.subscriber, 'subscriber');
  const selected = raw.filter === undefined ? null : filter(raw.filter);
  const policy = knownPolicy(db, at, at);
  const cursor = db.cursor(broker);
  need(policy.brokers.has(broker) || cursor.body || db.pending(broker, 1).length, 'unknown_broker', '没有这个代理');
  const rows = db.framePage(broker, first - 1, last - first + 1).filter(({ offset, body }) =>
    offset <= last && body.kind === 'publish' && (!selected || matches(selected, body.data.topic)));
  let omittedProofs = 0;
  const changes = [];
  for (const frame of rows) {
    if (frame.outcome?.comparison?.observed !== 'present') {
      omittedProofs++;
      continue;
    }
    const comparisons = group(frame).filter(({ session }) => !subscriber || session === subscriber);
    if (!comparisons.length) continue;
    changes.push({
      offset: frame.offset, observedAt: iso(frame.at), topic: frame.body.data.topic,
      policy: frame.policy, changes: comparisons.sort((a, b) => order(a.session, b.session) || order(a.side, b.side)),
    });
  }
  return {
    broker, confirmedThrough: cursor.floor, requested: { from: first, through: last },
    incompleteRange: cursor.floor < last, missingObservationForKnownPublish: omittedProofs, deviations: changes,
  };
}
