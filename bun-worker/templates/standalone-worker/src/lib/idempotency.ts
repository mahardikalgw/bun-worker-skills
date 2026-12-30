import { Database } from "bun:sqlite";

export type ClaimResult = "claimed" | "in-flight" | "done";

export interface IdempotencyStore {
  /** Atomically claim a key. "done"/"in-flight" mean: do not run side effects. */
  claim(key: string, ttlMs: number): ClaimResult;
  complete(key: string): void;
  release(key: string): void;
  close(): void;
}

export class MemoryIdempotencyStore implements IdempotencyStore {
  private map = new Map<string, { state: "in-flight" | "done"; expiresAt: number }>();
  claim(key: string, ttlMs: number): ClaimResult {
    const now = Date.now();
    const existing = this.map.get(key);
    if (existing && existing.expiresAt > now) return existing.state;
    this.map.set(key, { state: "in-flight", expiresAt: now + ttlMs });
    return "claimed";
  }
  complete(key: string): void {
    const e = this.map.get(key);
    if (e) e.state = "done";
  }
  release(key: string): void { this.map.delete(key); }
  close(): void { this.map.clear(); }
}

/** Single-process durable option for standalone deploys (bun:sqlite). */
export class SqliteIdempotencyStore implements IdempotencyStore {
  private db: Database;
  constructor(path: string) {
    this.db = new Database(path, { create: true });
    this.db.run(
      "CREATE TABLE IF NOT EXISTS idempotency (key TEXT PRIMARY KEY, state TEXT NOT NULL, expires_at INTEGER NOT NULL)",
    );
  }
  claim(key: string, ttlMs: number): ClaimResult {
    const now = Date.now();
    const row = this.db.query("SELECT state, expires_at FROM idempotency WHERE key = ?").get(key) as
      | { state: string; expires_at: number }
      | null;
    if (row && row.expires_at > now) return row.state as ClaimResult;
    this.db.run("INSERT OR REPLACE INTO idempotency (key, state, expires_at) VALUES (?, 'in-flight', ?)", [
      key,
      now + ttlMs,
    ]);
    return "claimed";
  }
  complete(key: string): void {
    this.db.run("UPDATE idempotency SET state = 'done' WHERE key = ?", [key]);
  }
  release(key: string): void { this.db.run("DELETE FROM idempotency WHERE key = ?", [key]); }
  close(): void { this.db.close(); }
}
