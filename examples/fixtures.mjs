import { createHash } from 'node:crypto';

const makeDigest = (label) => createHash('sha256').update(label).digest('hex');
const origin = Date.parse('2026-12-03T05:00:00.000Z');
export const now = (offset) => origin + 1000 * offset;
export const time = (offset) => new Date(now(offset)).toISOString();
export const alarm = 'shed/a/alarm';
export const temperature = 'shed/a/temp';
export const other = 'shed/b/alarm';
export const east = 'county-east';
export const west = 'county-west';
const grant = (allow = [], deny = [], retained = false, maxQos = 2) => ({ allow, deny, retained, maxQos });

export function policy(id = 'base', starts = 0) {
  return {
    id, effectiveFrom: time(starts),
    brokers: [
      { id: east, collectors: ['field-east', 'regional'], maxSessions: 10, maxRetained: 10 },
      { id: west, collectors: ['field-west', 'regional'], maxSessions: 10, maxRetained: 10 },
    ],
    principals: [
      { id: 'device', brokers: [east, west], maxFilters: 6, publish: grant(['shed/a/#'], [], true), subscribe: grant() },
      { id: 'workshop', brokers: [east], maxFilters: 6, publish: grant(),
        subscribe: grant(['shed/a/#'], ['shed/a/internal/#'], true) },
      { id: 'duty', brokers: [east, west], maxFilters: 8, publish: grant(),
        subscribe: grant(['shed/+/alarm', 'shed/+/temp'], [], false, 1) },
      { id: 'backup', brokers: [east], maxFilters: 5, publish: grant(['shed/a/#'], [], true), subscribe: grant() },
    ],
  };
}

const frame = (offset, kind, data, captured = offset) => ({ offset, at: time(captured), kind, data });

export function connect(offset, session, principal, captured) {
  return frame(offset, 'connect', { session, principal }, captured);
}

export function sub(offset, session, entries, captured) {
  return frame(offset, 'subscribe', { session, entries }, captured);
}

export function subscription(filter, qos = 1, receiveRetained = false) {
  return { filter, qos, receiveRetained };
}

export function stop(offset, session, captured) {
  return frame(offset, 'disconnect', { session, cause: 'normal' }, captured);
}

export function un(offset, session, filters, captured) {
  return frame(offset, 'unsubscribe', { session, filters }, captured);
}

export function pub(offset, session, topic, options = {}, captured) {
  const data = { session, topic, qos: 1, retain: false, bytes: 24, digest: makeDigest('sample-' + offset), ...options };
  if (!data.bytes) delete data.digest;
  return frame(offset, 'publish', data, captured);
}

export function batch(id, events, broker = east, collector = broker === west ? 'field-west' : 'field-east') {
  return { id, broker, collector, events };
}

export function established() {
  return [
    connect(1, 'sensor', 'device'),
    connect(2, 'viewer', 'workshop'),
    sub(3, 'viewer', [subscription(alarm, 1, true)]),
    connect(4, 'operator', 'duty'),
    sub(5, 'operator', [subscription('shed/+/alarm')]),
  ];
}

// q006 scenario: one borrowed technician `lin` keeps a permanent (long-term)
// subscription to depot temperature topics while a separate time-boxed duty
// approval covers the assigned depot's alarm purpose. `chen` is the next shift.
export const dutyAlarm = 'shed/a/alarm';
export const dutyTemp = 'shed/a/temp';
export const dutyOtherAlarm = 'shed/b/alarm';
export const dutyGrantId = 'duty-lin-east-a';

export function dutyPolicy(id = 'duty-base', starts = 0) {
  return {
    id, effectiveFrom: time(starts),
    brokers: [
      { id: east, collectors: ['field-east', 'regional'], maxSessions: 10, maxRetained: 10 },
      { id: west, collectors: ['field-west', 'regional'], maxSessions: 10, maxRetained: 10 },
    ],
    principals: [
      { id: 'sensor', brokers: [east], maxFilters: 6, publish: grant(['shed/a/#'], [], true), subscribe: grant() },
      { id: 'lin', brokers: [east], maxFilters: 6, publish: grant(),
        subscribe: grant(['shed/+/temp'], [], false, 1) },
      { id: 'chen', brokers: [east], maxFilters: 6, publish: grant(),
        subscribe: grant(['shed/+/temp'], [], false, 1) },
    ],
  };
}

export function dutyGrantRequest(overrides = {}) {
  return {
    id: dutyGrantId,
    operator: 'coop-desk',
    principal: 'lin',
    broker: east,
    purpose: 'a-depot-temperature-alarm',
    filters: [dutyAlarm],
    maxQos: 1,
    retained: false,
    validFrom: time(100),
    validTo: time(400),
    approval: { id: 'approval-q006-1', operator: 'coop-manager', note: '合作社借调值班批准' },
    ...overrides,
  };
}
