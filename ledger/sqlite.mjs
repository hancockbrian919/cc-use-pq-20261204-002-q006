import { DatabaseSync } from 'node:sqlite';
import { canonical, hash, need } from '../values.mjs';

const schema = `
  CREATE TABLE IF NOT EXISTS operations(
    seq INTEGER PRIMARY KEY, at INTEGER NOT NULL, action TEXT NOT NULL,
    subject TEXT NOT NULL, body TEXT NOT NULL CHECK(json_valid(body)), root TEXT NOT NULL,
    digest TEXT NOT NULL UNIQUE
  ) STRICT;
  CREATE INDEX IF NOT EXISTS operation_key ON operations(action,subject,seq);
  CREATE TABLE IF NOT EXISTS revision(
    id TEXT PRIMARY KEY, effective INTEGER NOT NULL UNIQUE,
    source INTEGER NOT NULL REFERENCES operations(seq),
    body TEXT NOT NULL CHECK(json_valid(body))
  ) STRICT;
  CREATE TABLE IF NOT EXISTS frame(
    broker TEXT NOT NULL, offset INTEGER NOT NULL, at INTEGER NOT NULL,
    source INTEGER NOT NULL REFERENCES operations(seq),
    recorder TEXT NOT NULL, body TEXT NOT NULL CHECK(json_valid(body)),
    policy TEXT NOT NULL REFERENCES revision(id), applied INTEGER REFERENCES operations(seq),
    outcome TEXT CHECK(outcome IS NULL OR json_valid(outcome)), PRIMARY KEY(broker,offset)
  ) STRICT;
  CREATE INDEX IF NOT EXISTS frame_applied ON frame(broker,applied,offset);
  CREATE TABLE IF NOT EXISTS cursor(
    broker TEXT PRIMARY KEY, floor INTEGER NOT NULL, at INTEGER NOT NULL,
    body TEXT NOT NULL CHECK(json_valid(body))
  ) STRICT;
`;

const empty = '0'.repeat(64);
const decode = (row) => row ? { ...row, body: JSON.parse(row.body) } : null;

export class Ledger {
  #db;

  constructor(path) {
    this.#db = new DatabaseSync(path);
    try {
      this.#db.exec('PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA busy_timeout=5000; PRAGMA foreign_keys=ON;');
      this.#db.exec(schema);
    } catch (error) {
      this.#db.close();
      throw error;
    }
  }

  close() {
    this.#db.close();
  }

  transaction(write, callback) {
    this.#db.exec(write ? 'BEGIN IMMEDIATE' : 'BEGIN');
    try {
      const value = callback();
      this.#db.exec('COMMIT');
      return value;
    } catch (error) {
      this.#db.exec('ROLLBACK');
      throw error;
    }
  }

  last() {
    return decode(this.#db.prepare('SELECT * FROM operations ORDER BY seq DESC LIMIT 1').get());
  }

  get(action, subject) {
    return decode(this.#db.prepare('SELECT * FROM operations WHERE action=? AND subject=? ORDER BY seq DESC LIMIT 1')
      .get(action, subject));
  }

  append(action, subject, now, body) {
    const last = this.last();
    need(!last || last.at <= now, 'operation_time', '办理时刻早于已登记的最后操作');
    const seq = (last?.seq ?? 0) + 1;
    const root = last?.digest ?? empty;
    const row = { seq, at: now, action, subject, body, root };
    const digest = hash(row);
    this.#db.prepare('INSERT INTO operations VALUES (?,?,?,?,?,?,?)')
      .run(seq, now, action, subject, canonical(body), root, digest);
    return { ...row, digest };
  }

  page(after, limit, action = null) {
    const stmt = this.#db.prepare('SELECT * FROM operations WHERE seq>? AND (? IS NULL OR action=?) ORDER BY seq LIMIT ?');
    return stmt.all(after, action, action, limit).map(decode);
  }

  anchor(sequence) {
    if (sequence === undefined) return this.anchor(this.last()?.seq ?? 0);
    const value = sequence === 0 ? { digest: empty } : this.#db.prepare('SELECT digest FROM operations WHERE seq=?').get(sequence);
    return value ? { sequence, digest: value.digest } : null;
  }

  putPolicy(policy, operation) {
    this.#db.prepare('INSERT INTO revision VALUES (?,?,?,?)')
      .run(policy.id, policy.effective, operation.seq, canonical(policy.raw));
  }

  policyAt(effective, known) {
    return decode(this.#db.prepare(
      'SELECT r.* FROM revision r JOIN operations o ON r.source=o.seq WHERE r.effective<=? AND o.at<=? ORDER BY r.effective DESC LIMIT 1',
    ).get(effective, known))?.body ?? null;
  }

  policy(id) {
    return decode(this.#db.prepare('SELECT * FROM revision WHERE id=?').get(id))?.body ?? null;
  }

  cursor(broker) {
    return decode(this.#db.prepare('SELECT * FROM cursor WHERE broker=?').get(broker))
      ?? { broker, floor: 0, at: 0, body: null };
  }

  saveCursor(broker, floor, now, value) {
    this.#db.prepare('INSERT INTO cursor VALUES (?,?,?,?) ON CONFLICT(broker) ' +
      'DO UPDATE SET floor=excluded.floor,at=excluded.at,body=excluded.body')
      .run(broker, floor, now, canonical(value));
  }

  putFrame(broker, event, policy, collector, operation) {
    this.#db.prepare('INSERT INTO frame VALUES (?,?,?,?,?,?,?,NULL,NULL)')
      .run(broker, event.offset, event.at, operation.seq, collector, canonical(event), policy);
  }

  frame(broker, offset) {
    const row = decode(this.#db.prepare('SELECT * FROM frame WHERE broker=? AND offset=?').get(broker, offset));
    if (row) row.outcome = row.outcome ? JSON.parse(row.outcome) : null;
    return row;
  }

  applyFrame(broker, offset, operation, outcome) {
    const update = this.#db.prepare('UPDATE frame SET applied=?,outcome=? WHERE broker=? AND offset=? AND applied IS NULL')
      .run(operation.seq, canonical(outcome), broker, offset);
    need(update.changes === 1, 'reduction_conflict', '该记录不能重复确认');
  }

  pending(broker, limit) {
    return this.#db.prepare('SELECT offset,at,source FROM frame WHERE broker=? AND applied IS NULL ORDER BY offset LIMIT ?')
      .all(broker, limit);
  }

  framePage(broker, after, limit, type = null) {
    return this.#db.prepare('SELECT * FROM frame WHERE broker=? AND offset>? ' +
      "AND (? IS NULL OR json_extract(body,'$.kind')=?) ORDER BY offset LIMIT ?")
      .all(broker, after, type, type, limit)
      .map((row) => ({ ...decode(row), outcome: row.outcome ? JSON.parse(row.outcome) : null }));
  }

  adjacency(broker, offset) {
    return [
      this.#db.prepare('SELECT offset,at FROM frame WHERE broker=? AND offset<? ORDER BY offset DESC LIMIT 1').get(broker, offset),
      this.#db.prepare('SELECT offset,at FROM frame WHERE broker=? AND offset>? ORDER BY offset LIMIT 1').get(broker, offset),
    ];
  }

  projectionPage(table, key, offset) {
    if (table === 'frame') {
      return this.#db.prepare('SELECT * FROM frame WHERE (broker,offset)>(?,?) ORDER BY broker,offset LIMIT 100').all(key, offset);
    }
    if (table === 'cursor') {
      return this.#db.prepare('SELECT * FROM cursor WHERE broker>? ORDER BY broker LIMIT 100').all(key);
    }
    return this.#db.prepare('SELECT * FROM revision WHERE id>? ORDER BY id LIMIT 100').all(key);
  }
}
