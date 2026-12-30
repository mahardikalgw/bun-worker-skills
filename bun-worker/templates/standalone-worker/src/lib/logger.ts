export type LogFields = Record<string, unknown>;

export class Logger {
  constructor(private base: LogFields = {}) {}
  child(fields: LogFields): Logger {
    return new Logger({ ...this.base, ...fields });
  }
  private emit(level: string, msg: string, fields?: LogFields): void {
    // Structured JSON, one object per line. Never log secrets/PII payloads.
    console.log(JSON.stringify({ ts: new Date().toISOString(), level, msg, ...this.base, ...fields }));
  }
  info(msg: string, fields?: LogFields): void { this.emit("info", msg, fields); }
  warn(msg: string, fields?: LogFields): void { this.emit("warn", msg, fields); }
  error(msg: string, fields?: LogFields): void { this.emit("error", msg, fields); }
}

export const log = new Logger();
