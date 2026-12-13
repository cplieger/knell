# Monitoring and alerts

This page lists what knell logs and the metrics it publishes, and how to load the alert rules that watch knell itself. [The Grafana dashboard](dashboard.md) has its own page. It is for anyone who runs knell. The Discord notices need nothing else, and the rules below need a metric store or Loki. [Watching your alert pipeline](alert-pipeline.md) shows how to make knell watch your Alertmanager.

## What you get

| You run | You get | You set up |
| --- | --- | --- |
| Prometheus, Mimir or VictoriaMetrics, with Alertmanager | Every Discord notice, the eight PromQL alerts about knell itself, `up` and the [dashboard](dashboard.md) | A scrape job named `knell` for port `9191`, and [`alerts/promql.yaml`](../alerts/promql.yaml) on a ruler that does not run beside knell |
| Loki and Alertmanager, no metric store | Every Discord notice, and the two LogQL alerts: knell exited with an error, or a notice was lost for good | [`alerts/logql.yaml`](../alerts/logql.yaml) on Loki's ruler, with `LOG_LEVEL` at `info` |
| Grafana-managed alerting only | The same rules, imported into Grafana | A Prometheus or Loki data source, and the rules |
| Docker or Unraid only | Every Discord notice, and Docker health | An uptime prober on `/healthz`, because nothing else tells you that knell itself stopped |

## Metrics

`GET /metrics` is always on, on its own port, `OPS_LISTEN_ADDR`, `9191` by default. It has no login, so publish that port to your monitoring network only, and keep it off the internet. Port `9190` answers pings only, and a scrape that reaches it gets `404`. When `ALLOWED_HOSTS` is set, add the name your scraper uses, such as the compose service name `knell`, or knell refuses the scrape with `403` and the down alerts fire. The `beat` label carries the ids you configured in `BEATS`.

| Metric | Type | Notes |
| --- | --- | --- |
| `knell_beat_fresh{beat}` | gauge | `1` while the beat is within its deadline, `0` when overdue. Silence counts from process start, so an unpinged beat reads `1` for one deadline |
| `knell_beat_last_seen_timestamp_seconds{beat}` | gauge | Unix time of the last accepted ping, or of process start until the first ping |
| `knell_beat_deadline_seconds{beat}` | gauge | The configured deadline. Add it to the last-seen gauge to get when a beat fires. Compare it across instances to catch a `BEATS` mismatch |
| `knell_beats_received_total{beat}` | counter | Accepted pings. Unknown ids are refused and not counted |
| `knell_beat_outages_total{beat}` | counter | Outages detected, counted when the deadline passes and independent of delivery. Count outages with this one |
| `knell_outage_records_dropped_total{beat}` | counter | Ended-outage records discarded because the beat's queue was full, one per record. No notice for that outage will ever arrive |
| `knell_notifications_sent_total{kind}` | counter | Delivered notices by kind, `missing`, `recovered` or `history`, one per message, a repeat counting as `missing`. A history notice covering several outages counts once |
| `knell_notifications_failed_total{kind}` | counter | Sends that failed after their retries, one per message, with the record still queued. In practice `missing` and `history`, which the next sweep retries |
| `knell_notifications_dropped_total{kind}` | counter | Notices that will never be delivered, one per message. In practice `recovered`, the one kind sent once. Nothing retries a drop |
| `knell_listener_accept_errors_total` | counter | Failed accepts on the ping listener, port `9190`, usually an exhausted file-descriptor budget. The server retries each one. A shutdown is not counted |
| `knell_pre_route_refusals_total{reason}` | counter | Requests refused before routing: `non_canonical_beat_path` or `host_not_allowed`. A diagnostic, see below |
| `knell_auth_failures_total{reason}` | counter | Refused tokens. `invalid_token` matched no line, `beat_not_allowed` named a beat its line does not cover, and `throttled` was answered `429` without a covering token |
| `knell_beats_recorded_while_throttled_total{beat}` | counter | Valid pings knell recorded although it answered them `429`: the sender's address passed its own limit, or the shared limit was full while the address was not exempt |
| `knell_http_requests_total{method,path,status}` | counter | Requests the ping listener served, by route template, never the raw path. Host and malformed-path refusals have `path="unmatched"`. The operations listener's own `/healthz`, `/readyz` and `/metrics` requests are not counted |
| `knell_http_request_duration_seconds` | histogram | Ping listener request latency across all routes, with no labels |
| `knell_build_info{version}` | gauge | Always `1`. `version` is the running release. A rule joins on it to read `process_*` for knell alone, whatever the scrape job is named |

The page also carries the Go runtime and process families (`go_*`, `process_*`) under the names Go's official Prometheus client uses, so stock Go dashboards work.

Every `kind`, `reason` and configured `beat` series, and the accept-error counter, starts at zero, so `increase()` sees the first event after a cold start. `knell_http_requests_total` is the exception, because a status series appears with its first request.

A lost outage record counts on `knell_outage_records_dropped_total`, not on the notification counters, because a record is not a message. Rebuild its window from `knell_beat_last_seen_timestamp_seconds`. `failed` means wait, the notice is retried. Either `dropped` counter means nothing will arrive.

### Why a ping stopped landing

`knell_pre_route_refusals_total` has no alert rule of its own on purpose. A sender whose pings are refused is not feeding its beat, so that beat passes its deadline and `KnellBeatOverdue` fires anyway. Read the counter when a beat has gone missing and you need to know why. Its reasons are a malformed URL or a `Host` missing from `ALLOWED_HOSTS`. A token knell refuses shows on `knell_auth_failures_total` instead.

One refusal is missing from it by design. A request whose headers exceed the 8704-byte limit is answered `431` by Go's HTTP server before knell sees it, so it appears in no knell metric and no log line. A missing beat with no refusal recorded and no ping in `knell_http_requests_total` points to that case.

## Logs

knell writes logfmt to standard error, so `docker logs knell` and any Docker log collector read it with no configuration. Go renders the level in capitals, `level=ERROR`. At startup it logs one `watching beat` line per beat, one `configuration loaded` line with the settings it runs with and then `listening`.

Every line that reports a lost or delayed notice carries a `retryable` field. `retryable=true` means the next sweep tries again, so the notice is late. `retryable=false` means nothing will retry it, so rebuild the missed window yourself.

The LogQL rules read two things in the log. One is the `knell exited with error` line, which knell writes once when it exits with an error. The other is the `retryable=false` field. Keep `LOG_LEVEL` at `info` for those rules.

## Alerting

knell is the alert path for the things it watches, so rules about knell itself have to come from a second vantage point. That is your metrics stack scraping `/metrics` and your log stack reading its container log.

The eight PromQL rules in [`alerts/promql.yaml`](../alerts/promql.yaml) go to Prometheus, Mimir or any ruler that reads Prometheus rules, and the two LogQL rules in [`alerts/logql.yaml`](../alerts/logql.yaml) go to Loki's ruler. Load both files. They are complementary, and no alert appears in both. [Loading metric alert rules](https://github.com/cplieger/docs/blob/main/docs/monitoring.md#loading-metric-alert-rules) and [Loading an app's alert rules](https://github.com/cplieger/docs/blob/main/docs/monitoring.md#loading-an-apps-alert-rules) show how. The two log rules exist because their conditions leave no series. Either knell exits before it opens its port, or a stop discards notices.

| Alert | Fires when | Severity |
| --- | --- | --- |
| `KnellTargetDown` | `up{job="knell"} == 0` for 15m, so knell is not being scraped and every beat it watches is unmonitored | critical |
| `KnellTargetAbsent` | `absent(up{job="knell"})` for 15m, so knell is not a scrape target at all | critical |
| `KnellBeatOverdue` | `knell_beat_fresh == 0` for 5m, so a beat is overdue and its missing notice may not have reached you | warning |
| `KnellAcceptFailing` | the ping listener failed to accept connections in the last 15 minutes (`knell_listener_accept_errors_total`), so pings stop landing while the process stays up | critical |
| `KnellNotifyFailing` | a send failed after retries, or a notice or an outage record was dropped for good | warning |
| `KnellRestartChurn` | knell restarted more than once inside a beat's deadline window | warning |
| `KnellAuthFailures` | more than 15 tokens were refused, or more than 1,000 throttled answers given, in 15 minutes | warning |
| `KnellPingsThrottled` | knell answered a valid ping `429` in the last 15 minutes, because its sender's address was throttled | warning |
| `KnellExitedWithError` | knell logged its own exit: a refused configuration, a port it could not bind, an unknown command, or a stop that outlived its grace | critical |
| `KnellNoticeLostForGood` | a log line reports a notice nothing will retry, including the queued records a stop discards, which move no counter | warning |

`KnellTargetDown` and `KnellTargetAbsent` are the floor under every other rule, because all the others read a knell metric and go quiet together when knell stops being scraped. They are critical because a dead-man switch that is itself dead reports nothing.

They are two rules because neither covers the other. `up == 0` catches a target that is configured and failing, and keeps its labels so the alert names the node. `absent(up{job="knell"})` catches a target that stopped existing, for example a dropped scrape target, a removed scrape config, or a deleted Kubernetes pod or ServiceMonitor. There `up` has no series and `up == 0` cannot match.

Use an exact `job` matcher, never a regex. A regex `absent()` asks whether any matching target is up. With several observers, one survivor would then hide every dead one, and its result carries no `job` label to route on. With several observers, alert per node on the `instance` label of the `up == 0` rule. Evaluate both rules somewhere other than the box knell runs on.

In the healthy case `KnellBeatOverdue` repeats knell's own Discord notice. It exists for a wedged sender or a Discord outage, so route it to a different receiver or drop it.

`KnellAuthFailures` counts refused tokens. One address that keeps retrying past its limit fires it only past 1,000 throttled answers in 15 minutes, a rate no job retries at, which marks a guessing run. One address is held to 10 refusals per 15 minutes, so a single stale job stays quiet here, and its own missing notice pages. Read the access lines with status `401` or `403`, which name each address. Someone may be guessing, a leaked token may be trying beats its line does not name, or jobs still send an old token. Replace a leaked token in `BEAT_TOKENS`.

`KnellPingsThrottled` means a sender saw a failure although knell recorded its ping, so no beat is missed. The causes, commonest first:

1. Another job on the same address sends a token knell does not have. The `401` access lines name the address. Fix that job's token.
2. A client sharing the address keeps failing. Behind a reverse proxy, set `TRUSTED_PROXIES`, or every client behind it shares one address. Otherwise move the job off the shared address.
3. A spray of wrong tokens from many addresses filled the global limit while the sender was not exempt, such as its first ping after knell restarted. Only a ping answered `200` makes an address exempt, so a sender answered `429` stays throttled until the spray ends. `KnellAuthFailures` fires too.
4. Someone guessed a token. A throttled request is still checked, so a guesser replaying a list of candidates keeps a beat fresh once one is right, though it never learns which. `KnellAuthFailures` fires on a fast spray, and a slow one from one address shows only here, once a guess lands. Only tokens from `openssl rand -hex 16` rule this out, so replace a short or memorable token.

`KnellAcceptFailing` reads `knell_listener_accept_errors_total`. A refused connection produces no request and moves no request series, and the usual cause is an exhausted file-descriptor budget. Every beat then crosses its deadline, and a sender seeing a refused connection has no way to report it. The counter sees what `up` misses. Scrapes reach port `9191`, and the server retries each failed accept, so `up{job="knell"}` may never hold 0 for 15 minutes.

`KnellExitedWithError` fires before knell binds its ports. Startup fails fast on purpose, because a dead-man switch with the wrong configuration is worse than none. A `BEATS` entry that is not `id:deadline`, a webhook that is not https, a missing or unreadable `BEAT_TOKENS_FILE` file, a taken port and a mistyped container command all end here. No metric can carry this, because the process publishes no `/metrics` and a crash-looping container is never scraped. The target rules report the silence 15 minutes later, without a cause. The log line has the cause on its `error` attribute.

`KnellNotifyFailing` has three `or` legs on purpose. The `failed` leg means the notice is late and the 15-second sweep retries it, so you wait. Either `dropped` leg means nothing will arrive, and you rebuild the window from `knell_beat_last_seen_timestamp_seconds`. Drop the third leg and a permanently lost outage record pages nobody.

`KnellNoticeLostForGood` covers what the counters cannot reach. It keys on the `retryable=false` field every notice-loss line carries, which includes the losses a stop causes. Queued records and pending recovered notices die with the process and move no counter. A send cancelled mid-flight is in no counter either. The rule also matches a recovered notice whose send failed, and a teardown that outlived its grace while still holding notices. It overlaps `KnellNotifyFailing` on purpose, because the log line names the beat and the counters do not.

Keep `LOG_LEVEL` at its `info` default for `KnellNoticeLostForGood` to mean that. The loss lines sit at `info`, `warn` and `error`. At `LOG_LEVEL=warn` the notices abandoned mid-send are hidden. At `LOG_LEVEL=error` the shutdown losses are hidden too, and the rule covers only the one loss a counter already reports. `KnellExitedWithError` keys on `ERROR` and works at every level. Go renders the level in capitals, so the matchers read `level=ERROR`, never `level=error`.

Every restart re-arms each beat's full deadline, so an instance restarting more often than a beat's deadline never fires that beat's alert. `KnellRestartChurn` covers this. The shipped window is 26h, so set it to your longest beat deadline.

With several instances, point each sender at all of them, then uncomment `KnellBeatQuorumLow` in `alerts/promql.yaml` and use it in place of `KnellBeatOverdue`. It alerts when `sum by (beat) (knell_beat_fresh)`, the number of instances that still see a beat on time, falls below its count. Set the count to the number of instances you require. One instance can be down or overdue without an alert only when you run more instances than that count.

Thresholds and windows are starting points. Set the churn window to your longest beat deadline, match the `job` selector to your scrape config, and change the `container` selector to the label your log collector sets. Grafana Alloy's Docker log discovery sets `container` with no configuration. Promtail and other collectors may use `job` or `service`.

## Knowing the app is alive

| Route | Method | Port | Login | Answers |
| --- | --- | --- | --- | --- |
| `/healthz` | `GET`, `HEAD` | `OPS_LISTEN_ADDR`, `9191` by default | none. `ALLOWED_HOSTS` applies, except to knell's own `knell health` check, unless `OPS_LISTEN_ADDR` names a host other than `localhost` | `200 {"status":"ok"}`, or `503 {"status":"unhealthy","reasons":[...]}` |
| `/readyz` | `GET`, `HEAD` | the same port | none. `ALLOWED_HOSTS` applies as it does to `/healthz` | `200` while knell accepts pings, or `503`, with no body |
| `/metrics` | `GET` | the same port | none. Keep the port on your monitoring network | Prometheus text format |

**What healthy means.** knell answers `/healthz` itself, so a `200` proves port `9191` accepts and serves requests. A ping port that stops accepting shows on `knell_listener_accept_errors_total` and `KnellAcceptFailing`, not here.

Nothing answers before the listeners are up. From the moment knell begins to shut down, it answers `503`. It keeps answering until the ping port has drained. If port `9191` stops on its own, knell stops too and exits with an error. Your restart policy then brings both ports back. knell keeps this verdict in memory, so a read-only root filesystem never makes it unhealthy. Discord being unreachable never makes knell unhealthy. It shows on `knell_notifications_failed_total` and in the log.

**What ready means.** `/readyz` answers `200` once both ports are bound and knell records pings, and `503` from the moment knell begins to shut down, when it stops recording them, until the ping port has drained. It follows the same verdict as `/healthz` and differs only in its answer, a bare status code. Discord being unreachable never makes knell unready, because knell still records pings and holds the notices until Discord answers.

**Docker health.** The image checks itself every 30 seconds with `knell health`, which asks `/healthz` on port `9191` on the container's loopback, or on the address `OPS_LISTEN_ADDR` names. A check fails when no answer comes within 4 seconds. Docker marks the container unhealthy after 3 failures, and allows 15 seconds after a start. Docker's health status notifies nobody on its own, and Docker does not restart an unhealthy container.

**Who is told.**

| You run | A dead knell | A wedged knell |
| --- | --- | --- |
| Prometheus with these rules | `KnellTargetDown`, or `KnellTargetAbsent` once the target is gone | `KnellAcceptFailing` for a ping port that cannot accept |
| Loki only | `KnellExitedWithError` when it exits with an error. Nothing reports a kill, so add an uptime prober on `/healthz` | an uptime prober on `/healthz` |
| Docker or Unraid only | an uptime prober on `/healthz`, or something that watches Docker health | the same |

One wedge reaches the down alerts instead. At `LOG_LEVEL=debug`, a log destination that stops reading blocks the loop that judges beats, and it also blocks every scrape, because each scrape's access line waits for the same output. The scrape then fails, so `KnellTargetDown` fires. At `info` neither writes a line per request or per check.

**Probing from outside.** Check `GET http://<host>:9191/healthz` and pass on status 200 only. Do not match the body. Use a 5-second timeout, check every 60 seconds, alert after 3 failures, and wait 15 seconds after a first start. Address knell by a name in `ALLOWED_HOSTS`, or knell refuses the request with `403`. Run the prober somewhere other than the host knell runs on, so it can report that host going down. Publish `9191` to the address the prober reaches, such as `"192.0.2.10:9191:9191"`, and never to the internet. In Kubernetes, point the readiness probe at `GET /readyz` on port `9191`. With `ALLOWED_HOSTS` set, give the probe an `httpHeaders` entry whose `Host` value is a name `ALLOWED_HOSTS` lists. A liveness probe that must ignore readiness uses a `tcpSocket` probe on port `9191`.
