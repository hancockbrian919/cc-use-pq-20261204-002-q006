import { knownPolicy } from '../ledger/ingest.mjs';
import { operations } from './audit.mjs';
import { brokerView } from './queries.mjs';
import { date, hash, id, iso, need, object } from '../values.mjs';

function replayUntil(original, destination, cutoff) {
  let after = 0;
  let previous = original.anchor(0).digest;
  let remaining = 12000;
  for (let rows; (rows = original.page(after, 120)).length;) {
    for (const row of rows) {
      if (row.at > cutoff) return after;
      const { digest, ...unsigned } = row;
      need(row.seq === after + 1 && row.root === previous && hash(unsigned) === digest,
        'broken_chain', '历史日志与签名摘要不一致');
      need(operations.includes(row.action), 'unknown_history_action', '历史出现未知办理动作');
      need(--remaining >= 0, 'history_limit', '历史操作超出一次复核范围');
      let outcome;
      try {
        outcome = destination.apply(row.action, row.body.raw, row.at);
      } catch (error) {
        need(false, 'historical_replay_failed', '无法逐项复查已登记操作：' + (error.code ?? row.seq));
      }
      need(outcome.sequence === row.seq && destination.anchor().digest === row.digest,
        'historical_replay_failed', '该时间前的办理动作未得到原结果');
      after = row.seq;
      previous = row.digest;
    }
  }
  return after;
}

export function brokerHistory(db, raw, at, replay) {
  object(raw, 'broker-history', ['broker', 'asOf']);
  const broker = id(raw.broker, 'broker');
  const asOf = date(raw.asOf, 'asOf');
  need(asOf <= at, 'future_history', '历史时刻不得晚于当前时间');
  const sequence = replayUntil(db, replay, asOf);
  const result = replay.read((snapshot) => {
    const policy = knownPolicy(snapshot, asOf, asOf);
    return { policy: policy.id, result: brokerView(snapshot, policy, broker, asOf), anchor: snapshot.anchor() };
  });
  return { ...result, asOf: iso(asOf), observedOperations: sequence };
}
