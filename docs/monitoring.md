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

`GET /metrics` is always on, on its own port, `OPS_LISTEN_ADDR`, `9191` by default. It has no login, so publish that port to your monitoring network only, and keep it off the internet. Port `9190` answers pings and the API's description only, and a scrape that reaches it gets `404`. List the name your scraper uses, such as the compose service name `knell`, in `ALLOWED_HOSTS`. Otherwise knell refuses the scrape with `403` and the down alerts fire. The `beat` label carries the ids you configured in `BEATS`.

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
| `knell_beats_recorded_while_throttled_total{beat}` | counter | Valid pings knell recorded but answered `429`. The address passed its own limit, or the shared limit was full and the address was not exempt |
| `knell_http_requests_total{method,path,status}` | counter | Ping listener requests served, by route template, never the raw path. Host and malformed-path refusals, and requests that match no endpoint or use another method than it takes, have `path="unmatched"`. Requests to the `OPS_LISTEN_ADDR` port are not counted |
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

The eight PromQL rules in [`alerts/promql.yaml`](../alerts/promql.yaml) go to Prometheus, Mimir or any ruler that reads Prometheus rules, and the two LogQL rules in [`alerts/logql.yaml`](../alerts/logql.yaml) go to Loki's ruler. Load both files. They are complementary, and no alert appears in both. [Loading metric alert rules](https://github.com/cplieger/docs/blob/main/docs/monitoring.md#loading-metric-alert-rules) and [Loading an app's alert rules](https://github.com/cplieger/docs/blob/main/docs/monitoring.md#loading-an-apps-alert-rules) show how. The two log rules exist because their conditions leave no series. Either knell exits with an error, most often before it opens its port, or a stop discards notices.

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

[What the alerts mean](alerts.md) says what each rule means when it fires and what to check, except `KnellTargetDown`, `KnellTargetAbsent` and `KnellRestartChurn`, which this page explains below.

`KnellTargetDown` and `KnellTargetAbsent` are the floor under every other rule, because all the others read a knell metric and go quiet together when knell stops being scraped. They are critical because a dead-man switch that is itself dead reports nothing.

They are two rules because neither covers the other. `up == 0` catches a target that is configured and failing, and keeps its labels so the alert names the node. `absent(up{job="knell"})` catches a target that stopped existing, for example a dropped scrape target, a removed scrape config, or a deleted Kubernetes pod or ServiceMonitor. There `up` has no series and `up == 0` cannot match.

Use an exact `job` matcher, never a regex. A regex `absent()` asks whether any matching target is up. With several observers, one survivor would then hide every dead one, and its result carries no `job` label to route on. With several observers, alert per node on the `instance` label of the `up == 0` rule. Evaluate both rules somewhere other than the box knell runs on.

Every restart re-arms each beat's full deadline, so an instance restarting more often than a beat's deadline never fires that beat's alert. `KnellRestartChurn` covers this. The shipped window is 26h, so set it to your longest beat deadline.

With several instances, point each sender at all of them, then uncomment `KnellBeatQuorumLow` in `alerts/promql.yaml` and use it in place of `KnellBeatOverdue`. It alerts when `sum by (beat) (knell_beat_fresh)`, the number of instances that still see a beat on time, falls below its count. Set the count to the number of instances you require. One instance can be down or overdue without an alert only when you run more instances than that count.

Thresholds and windows are starting points. Set the churn window to your longest beat deadline, match the `job` selector to your scrape config, and change the `container` selector to the label your log collector sets. Grafana Alloy's Docker log discovery sets `container` with no configuration. Promtail and other collectors may use `job` or `service`.

## Knowing the app is alive

| Route | Method | Port | Login | Answers |
| --- | --- | --- | --- | --- |
| `/healthz` | `GET`, `HEAD` | `OPS_LISTEN_ADDR`, `9191` by default | none. `ALLOWED_HOSTS` applies, except to knell's own `knell health` check, unless `OPS_LISTEN_ADDR` names a host other than `localhost` | `200 {"status":"ok"}`, or `503 {"status":"unhealthy","reasons":[...]}`. `HEAD` gets the status only |
| `/readyz` | `GET`, `HEAD` | the same port | none. `ALLOWED_HOSTS` applies as it does to `/healthz` | `200 {"status":"ok"}`, or `503 {"status":"unhealthy","reasons":[...]}`. `HEAD` gets the status only |
| `/metrics` | `GET` | the same port | none. Keep the port on your monitoring network | Prometheus text format |

**What healthy means.** knell answers `/healthz` itself, so a `200` proves port `9191` accepts and serves requests. It also proves both watch loops still turn: the one that judges beats and the one that sends notices. Each loop has an allowance: 45 seconds, three of its 15-second ticks, for the one that judges beats, and 105 seconds, those 45 plus the 60-second limit on one notice's retries, for the one that sends notices. `/healthz` checks each allowance on every request, so a loop past its allowance is in `reasons` at once. knell also checks its loops every 5 seconds: a check that finds a loop past its allowance logs `health.loop.stalled` at `warn` with `loop_id` `beat_observer` or `notice_sender`, and turns the health verdict unhealthy, so both endpoints answer `503` until the first check that finds the loop turning again, which logs `health.loop.resumed`. A loop that goes past its allowance and turns again between two checks shows only in the `reasons` of the `/healthz` requests made in between, and logs no `health.loop` line. If the verdict stays healthy but is not refreshed for 15 seconds, both endpoints answer `503` and say so in `reasons`. A ping port that stops accepting shows on `knell_listener_accept_errors_total` and `KnellAcceptFailing`, not here.

Nothing answers before the listeners are up. From the moment knell begins to shut down, it answers `503`. It keeps answering until the ping port has drained. If port `9191` stops on its own, knell stops too and exits with an error. Your restart policy then brings both ports back. knell keeps this verdict in memory, so a read-only root filesystem never makes it unhealthy. Discord being unreachable never makes knell unhealthy, because each send has a time limit and the sender loop counts as turning before and after every send. It shows on `knell_notifications_failed_total` and in the log.

**What ready means.** `/readyz` answers `200` once both ports are bound and knell records pings. It answers `503` from the moment knell begins to shut down, when it stops recording them, until the ping port has drained. It follows the same verdict as `/healthz`, so a stopped watch loop makes knell unready too, from knell's next 5-second check, but its `reasons` never name the loop. Discord being unreachable never makes knell unready, because knell still records pings. A missing notice that fails, whether Discord refused it or never answered, is tried again at later sweeps while the beat stays missing. If the beat comes back first, that outage is reported later in a history notice. A recovered notice gets one send of up to 3 attempts. If all of them fail, it is lost and counted on `knell_notifications_dropped_total{kind="recovered"}`. One cut short by a shutdown is logged instead. A beat keeps a bounded number of ended outages, so a long outage can lose notices too: [Metrics](#metrics) names the counters that show it.

**Docker health.** The image checks itself every 30 seconds with `knell health`, which asks `/healthz` on port `9191` on the container's loopback, or on the address `OPS_LISTEN_ADDR` names. A check fails on any answer other than `2xx`, or when no answer comes within 4 seconds. Docker marks the container unhealthy after 3 failed checks in a row, healthy again at the next check that passes, and allows 15 seconds after a start, so a stall shorter than three checks may never show. `docker ps` shows the health state the checks set, and `docker inspect` keeps the recent results. Each result names only the status code, such as `answered 503 Service Unavailable`, or why no answer came. While knell answers `503`, a `GET` on `/healthz` lists the `reasons`. A check answered `403` means `OPS_LISTEN_ADDR` names a host name that `ALLOWED_HOSTS` does not list. Docker's health status notifies nobody on its own, and Docker does not restart an unhealthy container.

**Who is told.**

| You run | A dead knell | A wedged knell |
| --- | --- | --- |
| Prometheus with these rules | `KnellTargetDown`, or `KnellTargetAbsent` once the target is gone | `KnellAcceptFailing` for a ping port that cannot accept |
| Loki only | `KnellExitedWithError` when it exits with an error. Nothing reports a kill, so add an uptime prober on `/healthz` | an uptime prober on `/healthz` |
| Docker or Unraid only | an uptime prober on `/healthz`, or something that watches Docker health | the same |

One wedge reaches the down alerts instead. At `LOG_LEVEL=debug`, a log destination that stops reading blocks the loop that judges beats, and it also blocks every scrape, because each scrape's access line waits for the same output. The scrape then fails, so `KnellTargetDown` fires. At `info` neither writes a line per request or per check.

**Probing from outside.** Check `GET http://<host>:9191/healthz` and pass on status 200 only. Do not match the body. Use a 5-second timeout, check every 60 seconds, alert after 3 failures, and wait 15 seconds after a first start. Address knell by a name in `ALLOWED_HOSTS`, or knell refuses the request with `403`. Run the prober somewhere other than the host knell runs on, so it can report that host going down. Publish `9191` to the address the prober reaches, such as `"192.0.2.10:9191:9191"`, and never to the internet.

In Kubernetes, point the readiness probe at `GET /readyz` on port `9191`. Give the probe an `httpHeaders` entry whose `Host` value is a name `ALLOWED_HOSTS` lists, or knell refuses it with `403`. A liveness probe that must ignore readiness uses a `tcpSocket` probe on port `9191`.
