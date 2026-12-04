import { compilePolicy } from '../acl/policy.mjs';
import { DutyBook } from '../acl/duty.mjs';
import { decide, loadState, saveState } from '../broker/state.mjs';
import { decode } from '../mqtt/records.mjs';
import { canonical, hash, id, need, order } from '../values.mjs';

export function knownPolicy(db, effective, known) {
  const policy = db.policyAt(effective, known);
  need(policy, 'no_policy', '指定时间没有生效政策');
  return compilePolicy(policy);
}

export function initialize(db, raw, at) {
  const policy = compilePolicy(raw);
  need(!db.policyAt(Number.MAX_SAFE_INTEGER, at), 'already_initialized', '已登记初始政策');
  need(policy.effective <= at, 'future_initial', '初始政策不能在未来生效');
  const op = db.append('initialize', policy.id, at, { raw });
  db.putPolicy(policy, op);
  return { sequence: op.seq, policy: policy.id, digest: policy.digest };
}

function authorizeSource(policy, which, recorder) {
  const broker = policy.brokers.get(which);
  need(broker, 'unknown_broker', '采集对应的代理未登记');
  need(broker.collectors.includes(recorder), 'collector_denied', '采集人不适用于该代理和采集时间');
  return broker;
}

function trackFrame(db, broker, event, collector, policy, receipt) {
  const former = db.frame(broker, event.offset);
  if (former) {
    need(canonical(event) === canonical(former.body), 'offset_collision', '同一代理序号对应了不同事实');
    return { offset: event.offset, disposition: 'duplicate', original: former.source };
  }
  const [before, after] = db.adjacency(broker, event.offset);
  need((!before || before.at <= event.at) && (!after || after.at >= event.at), 'capture_order',
    '代理序号和采集时刻的先后关系不一致');
  db.putFrame(broker, event, policy.id, collector, receipt);
  return { offset: event.offset, disposition: 'filed' };
}

function drain(db, broker, original, receipt) {
  let last = original.floor;
  let effective = original.at;
  const state = loadState(original.body);
  const applied = [];
  const policies = new Map();
  const duties = DutyBook.fromDb(db);
  for (let next = db.frame(broker, last + 1); next; next = db.frame(broker, last + 1)) {
    let selected = policies.get(next.policy);
    if (!selected) {
      selected = compilePolicy(db.policy(next.policy));
      policies.set(next.policy, selected);
    }
    const outcome = decide(state, selected, broker, next.body, duties);
    db.applyFrame(broker, next.offset, receipt, outcome);
    applied.push({ offset: next.offset, policy: next.policy, ...outcome });
    last = next.offset;
    effective = next.at;
  }
  if (last !== original.floor) db.saveCursor(broker, last, effective, saveState(state));
  return { through: last, applied };
}

export function accept(db, raw, at) {
  const key = id(raw?.id, 'batch.id');
  const digest = hash(raw);
  const previous = db.get('capture', key);
  if (previous) {
    need(previous.body.digest === digest, 'batch_collision', '该批次编号已有不同原件');
    return { sequence: previous.seq, duplicate: true,
      through: db.cursor(previous.body.raw.broker).floor, filed: [] };
  }
  const batch = decode(raw, at);
  const versions = new Map();
  const events = [...batch.events].sort((a, b) => order(a.offset, b.offset));
  for (const event of events) {
    if (!versions.has(event.at)) versions.set(event.at, knownPolicy(db, event.at, at));
    authorizeSource(versions.get(event.at), batch.broker, batch.collector);
  }
  const baseline = db.cursor(batch.broker);
  const capacity = 1500;
  need(events.every(({ offset }) => offset <= baseline.floor + capacity),
    'gap_limit', '序号距连续边界过大，须先完成前面的证据');
  const receipt = db.append('capture', batch.id, at, { raw, digest });
  const filed = events.map((event) => trackFrame(db, batch.broker, event, batch.collector, versions.get(event.at), receipt));
  return { sequence: receipt.seq, duplicate: false, filed, ...drain(db, batch.broker, baseline, receipt) };
}
