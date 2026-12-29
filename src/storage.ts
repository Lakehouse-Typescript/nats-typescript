import { mkdirSync } from "node:fs";
import { join } from "node:path";
import {
  DatabaseSync,
  type SQLInputValue,
  type StatementSync,
} from "node:sqlite";
import { matches } from "./subjects.js";

// The state machine owns these tables. Every row needs a non-null primary key
// so SQLite sessions can capture inserts, updates and removals for replication.
export const tables = [
  "streams",
  "messages",
  "dedup",
  "consumers",
  "pending",
  "initial",
] as const;
const schema = `
CREATE TABLE IF NOT EXISTS streams (
  name TEXT PRIMARY KEY NOT NULL, config TEXT NOT NULL, created INTEGER NOT NULL,
  seq INTEGER NOT NULL, lastTime INTEGER DEFAULT 0, lastId TEXT DEFAULT '',
  bytes INTEGER DEFAULT 0, count INTEGER DEFAULT 0
);
CREATE TABLE IF NOT EXISTS messages (
  stream TEXT NOT NULL, seq INTEGER NOT NULL, subject TEXT NOT NULL, ts INTEGER NOT NULL,
  data BLOB NOT NULL, hdr BLOB NOT NULL, size INTEGER NOT NULL, PRIMARY KEY(stream,seq)
);
CREATE INDEX IF NOT EXISTS by_subject ON messages(stream,subject,seq);
CREATE INDEX IF NOT EXISTS by_time ON messages(stream,ts);
CREATE TABLE IF NOT EXISTS dedup (
  stream TEXT NOT NULL, id TEXT NOT NULL, seq INTEGER NOT NULL, ts INTEGER NOT NULL, PRIMARY KEY(stream,id)
);
CREATE INDEX IF NOT EXISTS by_expiry ON dedup(stream,ts);
CREATE TABLE IF NOT EXISTS consumers (
  stream TEXT NOT NULL, name TEXT NOT NULL, config TEXT NOT NULL, created INTEGER NOT NULL,
  cursor INTEGER NOT NULL, delivered INTEGER DEFAULT 0, lastStream INTEGER DEFAULT 0,
  ackD INTEGER DEFAULT 0, ackS INTEGER DEFAULT 0, lastActive INTEGER DEFAULT 0, lastAck INTEGER DEFAULT 0,
  PRIMARY KEY(stream,name)
);
CREATE TABLE IF NOT EXISTS pending (
  stream TEXT NOT NULL, consumer TEXT NOT NULL, seq INTEGER NOT NULL, delivery INTEGER NOT NULL,
  firstDelivery INTEGER NOT NULL, attempts INTEGER NOT NULL, deadline INTEGER NOT NULL, PRIMARY KEY(stream,consumer,seq)
);
CREATE INDEX IF NOT EXISTS due ON pending(stream,consumer,deadline);
CREATE TABLE IF NOT EXISTS initial (
  stream TEXT NOT NULL, consumer TEXT NOT NULL, seq INTEGER NOT NULL, PRIMARY KEY(stream,consumer,seq)
);
CREATE TABLE IF NOT EXISTS identity (id INTEGER PRIMARY KEY, value TEXT NOT NULL);
`;

export class Storage {
  readonly db: DatabaseSync;
  private statements = new Map<string, StatementSync>();
  constructor(directory: string, identity: string) {
    if (directory !== ":memory:")
      mkdirSync(directory, { recursive: true, mode: 0o700 });
    const file =
      directory === ":memory:"
        ? directory
        : join(directory, "jetstream.sqlite");
    this.db = new DatabaseSync(file);
    try {
      this.db.exec(
        "PRAGMA locking_mode=EXCLUSIVE; PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA temp_store=MEMORY;",
      );
      this.db.exec(schema);
      this.run("INSERT OR IGNORE INTO identity VALUES(1,?)", identity);
      if (
        this.one<{ value: string }>("SELECT value FROM identity")?.value !==
        identity
      )
        throw new Error(
          "Data directory belongs to another server or cluster configuration",
        );
      this.db.function(
        "subject_match",
        { deterministic: true },
        (pattern, subject) => Number(matches(String(pattern), String(subject))),
      );
    } catch (error) {
      this.db.close();
      throw error;
    }
  }
  private sql(query: string) {
    let stmt = this.statements.get(query);
    if (!stmt) {
      stmt = this.db.prepare(query);
      if (this.statements.size >= 256)
        this.statements.delete(this.statements.keys().next().value!);
      this.statements.set(query, stmt);
    }
    return stmt;
  }
  one<T>(sql: string, ...args: SQLInputValue[]): T | undefined {
    return this.sql(sql).get(...args) as T | undefined;
  }
  all<T>(sql: string, ...args: SQLInputValue[]): T[] {
    return this.sql(sql).all(...args) as T[];
  }
  value(sql: string, ...args: SQLInputValue[]) {
    const row = this.sql(sql).get(...args);
    return row ? Number(Object.values(row)[0] ?? 0) : 0;
  }
  run(sql: string, ...args: SQLInputValue[]) {
    return Number(this.sql(sql).run(...args).changes);
  }
  drop(name: string) {
    for (const table of tables.slice(1))
      this.run("DELETE FROM " + table + " WHERE stream=?", name);
    return this.run("DELETE FROM streams WHERE name=?", name);
  }
  transaction<T>(fn: () => T) {
    this.db.exec("BEGIN IMMEDIATE");
    try {
      const value = fn();
      this.db.exec("COMMIT");
      return value;
    } catch (error) {
      this.db.exec("ROLLBACK");
      throw error;
    }
  }
  // Stage a proposal without making uncommitted state visible to readers.
  stage<T>(fn: () => T) {
    const session = this.db.createSession();
    this.db.exec("BEGIN");
    try {
      const value = fn();
      // Patchsets identify deletions by primary key. Retention and purge
      // therefore avoid replicating the old payload a second time.
      return { value, changes: session.patchset() };
    } finally {
      session.close();
      this.db.exec("ROLLBACK");
    }
  }
  close() {
    this.db.close();
  }
}
