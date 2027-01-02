# How tocsin works

This page explains how tocsin decides a beat is missing, which notices it sends and when, and how its HTTP endpoints answer. It is for operators who want to know exactly what a notice means or why a ping was refused.

## What counts as silence

A beat is missing once tocsin has listened for longer than its deadline and heard nothing. Silence counts from the beat's last ping, or from tocsin's first start for a beat that has never pinged. A job that never checks in is therefore reported one deadline after tocsin starts.

Time when tocsin itself did not run is not silence, because nobody listened. tocsin keeps the silence in its [state folder](configuration.md#the-state-folder), so it goes on after a restart from where it stood. If tocsin is down for two hours, no beat turns late because of it, and a weekly job is still reported after a week of silence. A notice about such an outage says that tocsin was restarted, because its silence is then shorter than the time between its dates.

When tocsin cannot use its state folder, every start gives each beat its full deadline again. A tocsin that restarts more often than a beat's deadline then never reports that beat. The `TocsinRestartChurn` alert rule in [Monitoring and alerts](monitoring.md) covers this case.

tocsin measures silence with a clock that a wrong or corrected date does not change. Dates appear only in the text of a notice.

tocsin looks at every beat every 15 seconds.

## The notices

A live outage and one that is already over are reported differently. No notice announces a resolved outage as a beat that is down right now. Each notice has a title, a sentence on what to check, and the figures, one in each line: how long the beat was silent, when the silence began and the `NODE_NAME` of the instance that saw it. Discord is asked to confirm that it saved the message, so one it did not save counts as a failed send.

### Missing

tocsin sends a missing notice when a beat passes its deadline. With `MISSING_REPEAT_INTERVAL` unset, blank or 0, that is the only notice for the live outage. With `10m` or more, the notice repeats as described below. [Missing notice repeat](configuration.md#missing-notice-repeat) says what any other value does.

With `MISSING_REPEAT_INTERVAL` at `10m` or more, tocsin sends the missing notice again each time that interval passes after the last delivered one, for as long as the beat stays missing. Each repeat shows the whole silence so far.

### Recovered

tocsin sends a recovered notice on the first accepted ping after a missing notice that arrived. It keeps trying until this one has arrived too. If the beat goes missing again before that, the old outage is reported in a history notice, so that no message says "recovered" about a beat that is missing.

### Outage history

An outage that ended before its missing notice arrived is reported once, in the past tense. The notice says what was told of it before:

- "not attempted" means the outage was over before tocsin looked, so the service is not the place to look.
- "perhaps" means an earlier notice failed, or tocsin stopped before the answer came. Check the service.
- "yes" means that its missing notice arrived.

Several ended outages of one beat become one notice with their number, the longest one, the last recovery time and how many of them were told before. No recovered notice follows for them.

### When a notice fails

Each attempt has 10 seconds. After a failure tocsin waits 2 seconds, then 4, then 15 between attempts, or as long as the service asks for in `Retry-After`, up to 60 seconds. When the service refuses the key or the address (`forbidden` or `not_found`), the wait grows up to 5 minutes. Before each attempt tocsin chooses anew what to send. So a beat that has pinged meanwhile is not reported missing, and each notice shows the silence as it is then.

Each service has a sender of its own, so all of this happens for each one apart.

The log line `notice.message.failed` names the service, and its `error` field says why:

| The error says | What to do |
| --- | --- |
| `busy`, `unreachable` | Wait. The service is down or asks for a pause |
| `forbidden`, `not_found` | Check the key and the address. The webhook may be deleted |
| `rejected` | The service does not take the message. Check a `TITLE`, a `CONTENT` or a template of your own |
| `redirected` | The address leads to another one. Set that one, because tocsin follows no redirect |
| `certificate` | tocsin does not trust the server's certificate |
| `not_allowed` | An `http://` address leads to the internet. Use `https://` |
| `proxy` | Check the [outbound proxy](configuration.md#outbound-proxy) |

The beat whose last attempt is longest ago goes first. For one beat, an outage that still runs goes before everything older, so an old notice that keeps failing never holds up a new one. Its reminders take turns with the older ones.

### How many outages wait

Each beat keeps up to 8 ended outages for each service until they are told. When one more ends, that newest one is dropped, because the oldest ones are the ones to act on. Its end is never told. `tocsin_outage_records_dropped_total{beat,service}` goes up by one and tocsin logs one warning with both dates of the outage. An outage that still runs is never dropped.

## What a restart keeps

In its state folder, tocsin keeps for each beat how long it has been silent, the outage that runs, the ended outages that wait, and what each service was told of them. It notes that a missing notice is about to go out before it sends one. If tocsin is killed at any point after that, and the file could be written, the outage is told again at worst, never lost. When the file is over 15 minutes old at the start, because tocsin was off or could not save, tocsin also tells you of a running outage once more.

tocsin writes the file at once when something was told, within 5 seconds of a ping, once a minute anyway, and when it stops. If tocsin is killed, it can forget the pings of the last 5 seconds. A slow or full disk holds up no ping and no notice for longer than 2 seconds.

When tocsin could not use its state folder at its start, a stop forgets what still waits, and also which outages you were told of. Their end is then never told. tocsin logs each such beat with `retryable` set to `false`, which the `TocsinNoticeLostForGood` rule reads.

### Addresses and keys stay secret

An address can hold a key, as Discord's does. tocsin writes the server's name into a failure line, and nothing else of an address or a key into any log line or error.

## The endpoints

| Endpoint | Port | Purpose |
| --- | --- | --- |
| `POST /api/beats/{id}/ping` | `29330` | Records a ping when it carries `Authorization: Bearer <token>` with a token whose `TOCSIN_BEAT_TOKENS` line names the beat, and answers `204` with no body |
| `GET /api/version` | `29330` | The version of the API, with no token |
| `GET /api/openapi.json` | `29330` | The API's OpenAPI document, with no token |
| `GET /api/reference` | `29330` | The API's reference page, rendered from that document, with no token. [API reference](api-reference.md) is the same page in Markdown |
| `GET /.well-known/api-catalog` | `29330` | The RFC 9727 API catalog, which links the document and the reference page, with no token |
| `GET /healthz` | `29331` | Health, `200` or `503` with `reasons`. [Knowing the app is alive](monitoring.md#knowing-the-app-is-alive) says what each means |
| `GET /readyz` | `29331` | Readiness, `200` or `503` with `reasons`. [Knowing the app is alive](monitoring.md#knowing-the-app-is-alive) says what each means |
| `GET /metrics` | `29331` | Prometheus metrics |

### Answers a ping can get

| Status | Meaning |
| --- | --- |
| `204` | The ping was recorded |
| `400` | `non_canonical_path`: the URL has a repeated slash, a `.` or `..` segment written plain or percent-encoded, a `\` written plain or percent-encoded, or a segment holding a percent-encoded `/`. `idempotency_key_unsupported`: the ping carries an `Idempotency-Key` header, and nothing is recorded |
| `401` | `unauthorized`: the token is missing or matches no line of `TOCSIN_BEAT_TOKENS` that tocsin kept, or the ping carries more than one `Authorization` header. The `settings.beat_tokens.dropped` warning at the start names each line tocsin could not use |
| `403` | `beat_not_allowed`: the token is valid, but its line does not name this beat. `host_not_allowed`: the `Host` is a name `ALLOWED_HOSTS` does not list |
| `404` | `unknown_beat`: the token is valid and the id is not in `BEATS`. `not_found`: the URL is not `/api/beats/<id>/ping`, such as an extra path segment or the `/beat/<id>` of knell 4.0 and earlier |
| `405` | `method_not_allowed`: any method other than `POST`, with `Allow: POST` |
| `409` | `wire_mismatch`: the ping carries a `Wire-Version` header other than this release's. `account_mismatch`: the ping carries an `Account-Expect` header. Nothing is recorded |
| `429` | `too_many_token_failures`, with a `Retry-After` hint: the sender's address is throttled for its own or many addresses' wrong tokens. A valid ping is still recorded, within its token's request rate. `rate_limited`, with a `Retry-After` hint: the token sent more than 600 pings at once, or more than 10 a second after that, and nothing is recorded |
| `431` | The request headers are larger than 8704 bytes |
| `503` | `shutting_down`: tocsin is shutting down |

Every answer but `204` and `431` is a JSON body with `code`, `message`, `remediation` and `request_id`. `code` is the word the table names, and `remediation` says what to change before sending again.

Only `POST` records. `GET` and `HEAD` are answered `405` and never feed the switch. Nothing that merely fetches a URL can keep a beat looking alive, such as a link preview, a crawler, an uptime prober or an image on a web page.

An address that sends 10 wrong tokens within 15 minutes is throttled. Once all addresses together pass 60, every address is throttled except a sender whose ping was answered `204` recently and that has sent no wrong token in the last 15 minutes. A throttled address gets the same `429` whatever token it sends, so a guess is never confirmed. A valid ping behind that `429` is still recorded, within its token's request rate, so throttling never makes a beat look missing. [Security](hardening.md#failed-tokens) has the details.

### Request bodies and headers

tocsin never reads a ping's body, so a webhook-shaped sender such as an Alertmanager `webhook_configs` target or a CI notification hook can point at it unchanged, as long as it sends none of the `Idempotency-Key`, `Wire-Version` and `Account-Expect` headers. A ping that carries one is refused with `400` or `409` and records nothing, once tocsin has admitted its token. A sender whose address is throttled gets the `429` before those checks, and a ping whose token covers its beat is still recorded behind it, within its token's request rate. A [GitLab webhook](https://docs.gitlab.com/user/project/integrations/webhooks/) sends `Idempotency-Key` with every delivery, so it cannot ping tocsin directly. A body of any size or type still records the ping and answers `204`. When more than 256 KiB of it is left unread, Go's HTTP server closes that connection after the answer.

Headers are limited the other way round, because tocsin must read them before it knows anything about the caller. It reads at most 8704 bytes of request headers and answers `431` to a larger block. A proxy that adds many `X-Forwarded-*`, tracing and cookie headers can produce a block that large. If pings start failing that way, trim the headers the proxy adds.

### Probe logging

`/healthz`, `/readyz` and `/metrics` are logged as machine probes, at `debug` whatever the status. Set `LOG_LEVEL=debug` to confirm a probe or scrape reaches tocsin. tocsin logs `health state changed` once each time its health verdict changes, `health.loop.stalled` at `warn` with a `loop_id` when a watch loop stops turning, and `health.loop.resumed` when it turns again, and a failed scrape shows as `up` 0 in Prometheus. A scrape that never reaches tocsin produces no request log.

## Several instances

You can run tocsin on several hosts and point each sender at all of them. Each instance sends its own notices and publishes its own metrics. In your metrics stack, `sum by (beat) (tocsin_beat_fresh)` counts how many instances see each beat as on time. `TocsinBeatQuorumLow`, commented in `alerts/promql.yaml`, alerts when that count falls below the number of instances you require. Run more instances than that number, and one instance going down or falling behind lowers the count without an alert.
