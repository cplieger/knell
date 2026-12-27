# How knell works

This page explains how knell decides a beat is missing, which notices it sends and when, and how its HTTP endpoints answer. It is for operators who want to know exactly what a notice means or why a ping was refused.

## Deadlines start at boot

Every beat's deadline counts from the moment knell starts. A beat that never pings at all is reported missing one deadline after start, so a restart can never quietly disarm the switch.

The other side of this is that every restart re-arms each beat's full deadline. A knell instance that restarts more often than a beat's deadline never reports that beat. The `KnellRestartChurn` alert rule in [Monitoring and alerts](monitoring.md) covers this case.

knell checks every beat every 15 seconds. That check is called a sweep below.

## The notices

A live outage and one that is already over are reported differently. No notice announces a resolved outage as a beat that is down right now. Each notice is a one-line Discord message plus a card with the figures. The card shows how long the beat was silent, when the silence began and the `NODE_NAME` of the instance that saw it. Every notice asks Discord to confirm that it saved the message, so one it did not save counts as a failed send.

### Missing

knell sends a missing notice when a beat first passes its deadline. With `MISSING_REPEAT` unset, blank or 0, that is the only notice for the live outage. With a positive duration, the notice repeats as described below. If delivery fails, because Discord or the network is down, the next sweep tries again, about every 15 seconds, until one send succeeds or the beat pings again. The beat is marked notified only after a delivered send.

With `MISSING_REPEAT` set to a positive duration, knell sends the missing notice again each time that interval passes after the last delivered one, for as long as the beat stays missing. Each repeat shows the whole silence so far. A failed repeat is retried on the next sweep. A repeat lost to a shutdown is not logged as a lost notice, because the first notice for that outage was delivered.

### Recovered

knell sends a recovered notice on the first accepted ping after a missing notice. Delivery makes up to three attempts, waiting a little longer and adding a small random delay between attempts. It also honors Discord's `Retry-After` value on a rate limit. A recovered notice is sent once. If those attempts fail, nothing retries it and it never arrives. It then counts on `knell_notifications_dropped_total{kind="recovered"}`, not as a failure you can wait out.

### Outage history

An outage that starts while an earlier missing notice is still waiting gets its own record, so it is never merged into the earlier one and lost. A record whose outage ended before it could be delivered is reported once, in the past tense. The notice says why it is late:

- "delivery was delayed" means sends failed, so check the webhook.
- "no delivery was ever attempted" means no sweep saw the outage before a ping ended it, or a sweep deferred it, so the webhook is not the place to look.

The second wording is used only while nothing about that outage has failed to send. A history notice that fails and is retried carries the webhook wording when it arrives. It never vouches for a webhook that just refused it.

Several ended outages for one beat become one summary card. It shows the number of outages, the longest one, the last recovery time and how many were delayed or never attempted. It is delivered in a single sweep, so a live outage queued behind a full backlog waits one sweep, not one per record. Because the notice says these outages are over, no recovered notice follows for them.

### Queued records

Each beat queues up to 8 outage records and reports them oldest first. When a beat's queue is full, the newest record is not queued, and the result depends on the outage:

- An outage a ping has already ended is dropped for good. Its record was the last trace of it, so no notice for it will ever arrive. `knell_outage_records_dropped_total{beat}` goes up by one and knell logs one warning for that outage. Rebuild the missed window from `knell_beat_last_seen_timestamp_seconds`.
- An outage still in progress loses nothing. `knell_beat_outages_total{beat}` already counted it, and it is queued and delivered once a slot opens. The full queue only delays the notice until a slot opens, so knell logs it at `debug` and moves no delivery counter.

A stop discards whatever is still queued. Each lost notice is logged with `retryable=false`, which the `KnellNoticeLostForGood` rule reads.

### The webhook URL stays secret

The webhook URL is treated as a credential. It never appears in a log line or an error message, including the errors knell logs when Discord rejects a notice.

## The endpoints

| Endpoint | Port | Purpose |
| --- | --- | --- |
| `POST /api/beats/{id}/ping` | `9190` | Records a ping when it carries `Authorization: Bearer <token>` with a token whose `BEAT_TOKENS` line names the beat, and answers `204` with no body |
| `GET /api/openapi.json` | `9190` | The API's OpenAPI document, with no token |
| `GET /api/reference` | `9190` | The API's reference page, rendered from that document, with no token. [API reference](api-reference.md) is the same page in Markdown |
| `GET /.well-known/api-catalog` | `9190` | The RFC 9727 API catalog, which links the document and the reference page, with no token |
| `GET /healthz` | `9191` | Liveness, `200` or `503` with `reasons`. [Knowing the app is alive](monitoring.md#knowing-the-app-is-alive) says what each means |
| `GET /readyz` | `9191` | Readiness, `200` or `503` with `reasons`. [Knowing the app is alive](monitoring.md#knowing-the-app-is-alive) says what each means |
| `GET /metrics` | `9191` | Prometheus metrics |

### Answers a ping can get

| Status | Meaning |
| --- | --- |
| `204` | The ping was recorded |
| `400` | `non_canonical_path`: the URL has a repeated slash, a `.` or `..` segment written plain or percent-encoded, a `\` written plain or percent-encoded, or a segment holding a percent-encoded `/`. `idempotency_key_unsupported`: the ping carries an `Idempotency-Key` header, and nothing is recorded |
| `401` | `unauthorized`: the token is missing or matches no line of `BEAT_TOKENS` that knell kept, or the ping carries more than one `Authorization` header |
| `403` | `beat_not_allowed`: the token is valid, but its line does not name this beat. `host_not_allowed`: the `Host` is a name `ALLOWED_HOSTS` does not list |
| `404` | `unknown_beat`: the token is valid and the id is not in `BEATS`. `not_found`: the URL is not `/api/beats/<id>/ping`, such as an extra path segment or the `/beat/<id>` of knell 4.0 and earlier |
| `405` | `method_not_allowed`: any method other than `POST`, with `Allow: POST` |
| `409` | `wire_mismatch`: the ping carries a `Wire-Version` header other than this release's. `account_mismatch`: the ping carries an `Account-Expect` header. Nothing is recorded |
| `429` | `too_many_token_failures`, with a `Retry-After` hint: the sender's address is throttled for its own or many addresses' wrong tokens. A valid ping is still recorded, within its token's request rate. `rate_limited`, with a `Retry-After` hint: the token sent more than 600 pings at once, or more than 10 a second after that, and nothing is recorded |
| `431` | The request headers are larger than 8704 bytes |
| `503` | `shutting_down`: knell is shutting down |

Every answer but `204` and `431` is a JSON body with `code`, `message`, `remediation` and `request_id`. `code` is the word the table names, and `remediation` says what to change before sending again.

Only `POST` records. `GET` and `HEAD` are answered `405` and never feed the switch. Nothing that merely fetches a URL can keep a beat looking alive, such as a link preview, a crawler, an uptime prober or an image on a web page.

An address that sends 10 wrong tokens within 15 minutes is throttled. Once all addresses together pass 60, every address is throttled except a sender whose ping was answered `204` recently and that has sent no wrong token in the last 15 minutes. A throttled address gets the same `429` whatever token it sends, so a guess is never confirmed. A valid ping behind that `429` is still recorded, within its token's request rate, so throttling never makes a beat look missing. [Security](hardening.md#failed-tokens) has the details.

### Request bodies and headers

knell never reads a ping's body, so a webhook-shaped sender such as an Alertmanager `webhook_configs` target or a CI notification hook can point at it unchanged, as long as it sends none of the `Idempotency-Key`, `Wire-Version` and `Account-Expect` headers. A ping that carries one is refused with `400` or `409` and records nothing, once knell has admitted its token. A sender whose address is throttled gets the `429` before those checks, and a ping whose token covers its beat is still recorded behind it, within its token's request rate. A [GitLab webhook](https://docs.gitlab.com/user/project/integrations/webhooks/) sends `Idempotency-Key` with every delivery, so it cannot ping knell directly. A body of any size or type still records the ping and answers `204`. When more than 256 KiB of it is left unread, Go's HTTP server closes that connection after the answer.

Headers are limited the other way round, because knell must read them before it knows anything about the caller. It reads at most 8704 bytes of request headers and answers `431` to a larger block. A proxy that adds many `X-Forwarded-*`, tracing and cookie headers can produce a block that large. If pings start failing that way, trim the headers the proxy adds.

### Probe logging

`/healthz`, `/readyz` and `/metrics` are logged as machine probes, at `debug` whatever the status. Set `LOG_LEVEL=debug` to confirm a probe or scrape reaches knell. knell logs `health state changed` once each time its health verdict changes, `health.loop.stalled` at `warn` with a `loop_id` when a watch loop stops turning, and `health.loop.resumed` when it turns again, and a failed scrape shows as `up` 0 in Prometheus. A scrape that never reaches knell produces no request log.

## Several instances

You can run knell on several hosts and point each sender at all of them. Each instance sends its own notices and publishes its own metrics. In your metrics stack, `sum by (beat) (knell_beat_fresh)` counts how many instances see each beat as on time. `KnellBeatQuorumLow`, commented in `alerts/promql.yaml`, alerts when that count falls below the number of instances you require. Run more instances than that number, and one instance going down or falling behind lowers the count without an alert.
