import { date, day, enumValue, flag, hex, id, integer, need, object, order, vector } from '../values.mjs';
import { filter, name } from './topics.mjs';

function connect(raw) {
  object(raw, 'connect', ['session', 'principal']);
  return { session: id(raw.session, 'session'), principal: id(raw.principal, 'principal') };
}

function disconnect(raw) {
  object(raw, 'disconnect', ['session', 'cause']);
  return { session: id(raw.session, 'session'), cause: enumValue(raw.cause, ['normal', 'lost'], 'cause') };
}

function subscription(raw) {
  object(raw, 'subscribe', ['session', 'entries']);
  return {
    session: id(raw.session, 'session'),
    entries: vector(raw.entries, 'filters', (entry, label) => {
      object(entry, label, ['filter', 'qos', 'receiveRetained']);
      return {
        filter: filter(entry.filter, label),
        qos: integer(entry.qos, 0, 2, label + '.qos'),
        receiveRetained: flag(entry.receiveRetained, label + '.receiveRetained'),
      };
    }, 1, 16, (item) => item.filter),
  };
}

function unsubscribe(raw) {
  object(raw, 'unsubscribe', ['session', 'filters']);
  return { session: id(raw.session, 'session'), filters: vector(raw.filters, 'filters', filter, 1, 16) };
}

function actualDeliveries(raw) {
  return vector(raw, 'observed', (item, label) => {
    object(item, label, ['session', 'qos']);
    return { session: id(item.session, label), qos: integer(item.qos, 0, 2, label + '.qos') };
  }, 0, 500, (item) => item.session).sort((a, b) => order(a.session, b.session));
}

function publish(raw) {
  object(raw, 'publish', ['session', 'topic', 'qos', 'retain', 'bytes'], ['digest', 'observed']);
  const bytes = integer(raw.bytes, 0, 16_777_216, 'bytes');
  const data = {
    session: id(raw.session, 'session'), topic: name(raw.topic), qos: integer(raw.qos, 0, 2, 'qos'),
    retain: flag(raw.retain, 'retain'), bytes,
  };
  if (bytes) data.digest = hex(raw.digest, 'digest');
  else need(!Object.hasOwn(raw, 'digest'), 'unexpected_digest', '空消息不带摘要');
  if (Object.hasOwn(raw, 'observed')) data.observed = actualDeliveries(raw.observed);
  return data;
}

const handlers = { connect, disconnect, subscribe: subscription, unsubscribe, publish };

function event(raw, field) {
  object(raw, field, ['offset', 'at', 'kind', 'data']);
  const kind = enumValue(raw.kind, Object.keys(handlers), 'kind');
  return {
    offset: integer(raw.offset, 1, Number.MAX_SAFE_INTEGER - 1, 'offset'), at: date(raw.at, 'at'),
    kind, data: handlers[kind](raw.data),
  };
}

export function decode(raw, received) {
  object(raw, 'batch', ['id', 'broker', 'collector', 'events']);
  const events = vector(raw.events, 'events', event, 1, 120, (item) => item.offset);
  for (const item of events) {
    need(item.at <= received, 'future_record', '观察不可晚于收录时刻');
    need(received - item.at <= 7 * day, 'old_record', '观察早于七日补录范围');
  }
  return {
    id: id(raw.id), broker: id(raw.broker, 'broker'),
    collector: id(raw.collector, 'collector'), events,
  };
}
