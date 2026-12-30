# Job recipes — notification, report generation, data sync

Read the matching section before writing that kind of handler. All three
share: envelope `{id, idempotencyKey, type, payload, attempts,
correlationId, enqueuedAt}`, handler signature from SKILL.md §5, and
RetryableError vs PermanentError discipline (SKILL.md §3.3).

The producer side matters as much as the handler: deterministic
idempotency keys, a stable `type` string, and `correlationId` generated
once per logical job (not per send attempt).

---

## 1. Notification — email / push

Payloads (validate before use; unknown fields are fine, missing required
fields are PermanentError):

```ts
// type: "notification.email.send"
interface EmailJob {
  recipient: string;        // validated email shape, non-empty
  subject: string;
  templateId?: string;      // preferred over raw html from the queue
  html?: string;            // only if producer is trusted/internal
  text?: string;
  from?: string;            // must be an allowed sender/domain, else default
}
// type: "notification.push.send"
interface PushJob {
  deviceTokens: string[];   // non-empty, bounded size (e.g. <= 500/batch)
  title: string;
  body: string;
  data?: Record<string, string>;
}
```

Idempotency key: `notification.email.send:<recipient>:<jobId>` or
`notification.push.send:<jobId>` — the producer's logical notification id,
never a fresh UUID per attempt.

Handler rules:
- Claim idempotency **before** contacting the mail/push provider. Sending
  email twice because of a redelivery is the classic duplicate-notification
  bug; the claim prevents it.
- Downstream client behind an interface in the job file
  (`interface Mailer { send(msg): Promise<{providerId: string}> }`), real
  impl reads provider config from env. Provider name (SES, Resend, SMTP,
  FCM, APNs, web-push…) comes from the user (§0) — never hardcode one.
- Error mapping: provider 5xx / network / 429 → RetryableError (respect
  `Retry-After` if present: cap it into the nack delay); provider 4xx
  (invalid recipient, rejected sender) → PermanentError → DLQ.
  Push: expired/invalid token errors from the provider are permanent
  *for that token* — drop the token, succeed the job, don't DLQ the batch.
- Large token lists: chunk sends (provider batch limits), succeed only
  when all chunks done; a mid-chunk retryable failure retries the job —
  idempotency claim already held means re-running re-sends earlier chunks.
  Mitigate: key per-chunk sub-jobs at produce time, or accept and document
  the window. State the choice.
- Log: recipient domain (not full address if avoidable), templateId,
  providerId, token count. Never log body/html or tokens.
- No marketing/consent logic unless asked — delivery only.

Tests: fake Mailer/PushClient recording calls; assert duplicate delivery
→ one send; 429 → retryable; invalid recipient → DLQ, provider not called
with garbage; token-batch chunking count.

## 2. Report generation

Payload:

```ts
// type: "report.generate"
interface ReportJob {
  reportId: string;         // logical id — idempotency key basis
  kind: string;             // e.g. "monthly-summary" — selects the builder
  params: Record<string, unknown>;  // date range, entity ids… validated per kind
  format: "pdf" | "csv" | "xlsx" | "json";
  deliverTo?: string;       // email/storage destination identifier, not a secret
}
```

Idempotency key: `report.generate:<reportId>:<format>`.

Design as stages, because generation is usually the long job:
1. **Fetch** source data (downstream API/DB via injected client).
2. **Build** in memory / temp file (pure-ish; testable with fixtures).
3. **Store/deliver**: upload to object storage or email it (reuse the
   notification port/provider if email-best — don't grow a second mailer).
Stage 3 only after 1–2 succeed; record the produced artifact id in the
idempotency record so a redelivery returns/skips instead of regenerating
(or regenerates to the *same* destination key — overwrite is the safe
idempotent behavior for storage: deterministic object key
`<reportId>.<format>`).

Rules:
- Timeout: reports routinely exceed 60s. Set per-job timeout explicitly
  (`JOB_TIMEOUT_MS` override in registry) and visibility timeout ≥ 2×
  that on CMQ; for Cloudflare, the forwarder batch retry window must
  cover it — flag if the job truly exceeds provider limits and split
  fetch/build/deliver into staged job types.
- Memory: stream/paginate large datasets; never load unbounded result
  sets into one array. Cap rows by params validation.
- Retryable: source API 5xx/timeout, storage 5xx. Permanent: unknown
  `kind`, invalid params/range, unsupported format.
- Log: reportId, kind, format, rowCount, artifactId/size, duration.
  Never log report contents.
- Partial artifact safety: write to a temp/staging key, then "publish"
  (rename/copy/commit) at the end; a crashed attempt must not leave a
  half-written file at the final destination.

Tests: fake source client + fake storage; fixture dataset → expected
artifact metadata (format-specific assertions only where cheap: CSV
header/row count, JSON shape); duplicate → same artifact id, build once;
source 5xx → retryable; unknown kind → DLQ.

## 3. Data synchronization

Payload:

```ts
// type: "sync.run"        (batch, scheduled or manual trigger)
// or type: "sync.entity"   (single record, event-driven)
interface SyncRunJob {
  syncId: string;           // logical run id
  source: string;           // selects the source adapter
  cursor?: string;          // opaque resume token (updated_at + id, etc.)
  entityIds?: string[];     // bounded explicit list for targeted syncs
}
```

Idempotency: `sync.run:<syncId>` for the run claim; **per-entity**
idempotency inside: upsert keyed by the natural/stable id of the record
(`sync.entity:<source>:<externalId>:<updatedAt-or-version>`). A run-level
claim alone is wrong — a crashed run must resume/replay safely per entity.

Design:
- **Pull → transform → upsert**, in that order, page by page
  (cursor/keyset pagination, page size config, e.g. 200).
- **Upsert, never blind insert**: destination last-writer logic is
  `WHERE incoming.version > stored.version` (or `updated_at` compare).
  Older redelivered records must be no-ops, not regressions. Deletes:
  tombstone handling — only apply if the source sends explicit deletes
  or a full-snapshot diff is the agreed model; state which.
- **Cursor advancement**: persist cursor only after the page is fully
  upserted. Crash mid-page → replay page (upserts idempotent) → advance.
  Never advance-then-process.
- **Direction is config**: source adapter and destination adapter are
  injected interfaces (`SourceClient.fetchPage(cursor)`,
  `DestClient.upsertMany(records)`); real impls from user-provided APIs.
  No direct DB coupling to another project unless the user explicitly
  provides that DB through env (§0.4).
- Retryable: source/dest 5xx, timeouts, rate-limit (honor Retry-After
  capped). Permanent: unknown source, invalid cursor shape, record
  failing schema validation → skip that record, log it, continue the
  page (collect `skippedInvalid`), succeed the page; DLQ only whole-job
  permanent failures. Document the record-level skip vs DLQ choice.
- Conflicts/order: out-of-order entity jobs are expected; version guard
  handles it. Concurrent runs of the same `source`: guard with a run
  lock key/claim so two `sync.run`s don't interleave pages — second run
  nacks or overlaps-safely by cursor compare; pick one, document it.
- Log per page: source, cursor, fetched, upserted, skippedInvalid,
  unchanged, duration. End-of-run summary line always.

Tests: fake source pages + fake dest map; replay same page twice → dest
unchanged counts; older version after newer → no regression; crash-after-
upsert-before-cursor → replay converges; invalid record skipped, page ok.

---

## Choosing/extending

If the user's job fits none of these, follow the same skeleton: envelope
type + validated payload → deterministic idempotency key → handler with
injected downstream interfaces → error classification → tests per
SKILL.md §6. New recipes go in this file.
