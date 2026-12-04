import { Ledger } from './ledger/sqlite.mjs';
import { accept, initialize } from './ledger/ingest.mjs';
import { audit, verify } from './operations/audit.mjs';
import { caseRecord, openCase, resolveCase } from './operations/incidents.mjs';
import { canSubscribe, fleet, frameRecord, frames, grantMap, status } from './operations/queries.mjs';
import { propose, proposalRecord, review } from './operations/revisions.mjs';
import { deviations } from './operations/deviations.mjs';
import { evaluatePlan } from './operations/preview.mjs';
import { coverage } from './operations/coverage.mjs';
import { brokerHistory } from './operations/history.mjs';
import { retainedUsage } from './operations/retained-usage.mjs';
import { dutyList, dutyRecord, endDuty, registerDuty } from './operations/duty.mjs';
import { need } from './values.mjs';

const actions = Object.freeze({
  initialize, capture: accept, propose, review, 'open-case': openCase, 'resolve-case': resolveCase,
  'duty-grant': registerDuty, 'duty-end': endDuty,
});

const views = Object.freeze({
  audit, status, brokers: fleet, 'check-subscription': canSubscribe, 'grant-map': grantMap,
  coverage, deviations, 'delivery-plan': evaluatePlan, 'retained-usage': retainedUsage, frame: frameRecord, frames, 'case-record': caseRecord, 'proposal-record': proposalRecord,
  'duty-record': dutyRecord, 'duty-list': dutyList,
});

// Aliases for the temporary duty workflow; they route to the canonical handlers,
// and the hash-chained audit always stores the canonical action name.
export const commandAliases = Object.freeze({
  'grant-duty': 'duty-grant',
  'register-duty': 'duty-grant',
  'duty-subscription': 'duty-grant',
  'duty-assign': 'duty-grant',
  'assign-duty': 'duty-grant',
  'temp-grant': 'duty-grant',
  'temporary-duty': 'duty-grant',
  'duty-handover': 'duty-end',
  'handover': 'duty-end',
  'shift-handover': 'duty-end',
  'shift-end': 'duty-end',
  'end-duty': 'duty-end',
  'close-duty': 'duty-end',
  'duty-stop': 'duty-end',
  'revoke-duty': 'duty-end',
  'duty-revoke': 'duty-end',
  'duty-records': 'duty-record',
  'duty-status': 'duty-list',
  'duty-grants': 'duty-list',
  'duty-list-grants': 'duty-list',
  duties: 'duty-list',
});

export const commands = Object.freeze({
  initialize: '登记初始 ACL 策略',
  capture: '收录某个代理的合成观察批次',
  propose: '预览 ACL 修改影响',
  review: '复核并发布候选策略',
  'proposal-record': '查提案历史及复核结论',
  'check-subscription': '按现行权限核对整个订阅范围（附临时值班批准）',
  'grant-map': '按具体主题审阅主体的发布与订阅权限',
  status: '查代理、会话、留存和序号缺口',
  brokers: '汇总所有登记代理的状态',
  coverage: '核对档案序号区间内的抽样覆盖及交付偏差',
  deviations: '查逐主题或逐会话的实际交付偏差',
  'delivery-plan': '按现行资料预检声明的交付与隔离范围',
  'broker-history': '按当时已受理日志复查代理状态',
  'retained-usage': '核对留存记录及重新订阅时的资格',
  frame: '查询单条合成记录和交付诊断',
  frames: '分页查询代理历史',
  'open-case': '登记一条实际交付偏差',
  'resolve-case': '核对恢复证据或办结',
  'case-record': '查偏差事件及证据',
  'duty-grant': '登记临时值班订阅批准（库点、主题用途、时段、批准依据）',
  'duty-end': '提前交班或终止临时值班批准',
  'duty-record': '查一项临时值班批准的时段、依据、收件与关联偏差',
  'duty-list': '按库点/值班人/状态列出临时值班批准',
  audit: '分页列出审核历史',
  verify: '重放并核对事件及物化状态',
});

function createReplay() {
  const db = new Ledger(':memory:');
  return {
    apply: (name, request, time) => db.transaction(true, () => actions[name](db, request, time)),
    anchor: () => db.anchor(),
    projectionPage: (table, key, offset) => db.projectionPage(table, key, offset),
    read: (callback) => db.transaction(false, () => callback(db)),
    close: () => db.close(),
  };
}

export function run(path, command, raw, time) {
  const name = commandAliases[command] ?? command;
  need(Object.hasOwn(commands, name), 'command_unknown', '未知命令');
  const db = new Ledger(path);
  try {
    if (Object.hasOwn(actions, name)) {
      return db.transaction(true, () => actions[name](db, raw, time));
    }
    if (!['verify', 'broker-history'].includes(name)) {
      return db.transaction(false, () => {
        need(time >= (db.last()?.at ?? 0), 'read_time', '使用已收录状态时，读取不可早于数据库最后办理时刻');
        return views[name](db, raw, time);
      });
    }
    const replay = createReplay();
    try {
      return db.transaction(false, () => name === 'verify' ? verify(db, raw, replay) : brokerHistory(db, raw, time, replay));
    } finally {
      replay.close();
    }
  } finally {
    db.close();
  }
}
