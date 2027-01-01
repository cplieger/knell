# Monitoring and alerts

This page lists what tocsin logs and the metrics it publishes, and how to load the alert rules that watch tocsin itself. [The Grafana dashboard](dashboard.md) has its own page. It is for anyone who runs tocsin. The notices need nothing else, and the rules below need a metric store or Loki. [Watching your alert pipeline](alert-pipeline.md) shows how to make tocsin watch your Alertmanager.

## What you get

| You run | You get | You set up |
| --- | --- | --- |
| Prometheus, Mimir or VictoriaMetrics, with Alertmanager | Every notice, the nine PromQL alerts about tocsin itself, `up` and the [dashboard](dashboard.md) | A scrape job named `tocsin` for port `9191`, and [`alerts/promql.yaml`](../alerts/promql.yaml) on a ruler that does not run beside tocsin |
| Loki and Alertmanager, no metric store | Every notice, and the two LogQL alerts: tocsin exited with an error, or a notice was lost for good | [`alerts/logql.yaml`](../alerts/logql.yaml) on Loki's ruler, with `LOG_LEVEL` at `info` |
| Grafana-managed alerting only | The same rules, imported into Grafana | A Prometheus or Loki data source, and the rules |
| Docker or Unraid only | Every notice, and Docker health | An uptime prober on `/healthz`, because nothing else tells you that tocsin itself stopped |

## Metrics

`GET /metrics` is always on, on its own port, `OPS_LISTEN_ADDR`, `9191` by default. It has no login, so publish that port to your monitoring network only, and keep it off the internet. Port `9190` answers pings and the API's description only, and a scrape that reaches it gets `404`. List the name your scraper uses, such as the compose service name `tocsin`, in `ALLOWED_HOSTS`. Otherwise tocsin refuses the scrape with `403` and the down alerts fire. The `beat` label carries the ids you configured in `BEATS`.

| Metric | Type | Notes |
| --- | --- | --- |
| `tocsin_beat_fresh{beat}` | gauge | `1` while the beat is within its deadline, `0` when overdue. [What counts as silence](how-it-works.md#what-counts-as-silence) says how tocsin measures it |
| `tocsin_beat_last_seen_timestamp_seconds{beat}` | gauge | Unix time of the last accepted ping, also one before a restart. Until the first ping, the time tocsin started |
| `tocsin_beat_deadline_seconds{beat}` | gauge | The configured deadline. Add it to the last-seen gauge to get when a beat fires. Compare it across instances to catch a `BEATS` mismatch |
| `tocsin_beats_received_total{beat}` | counter | Accepted pings. Unknown ids are refused and not counted |
| `tocsin_beat_outages_total{beat}` | counter | Outages detected, counted when the deadline passes and independent of delivery. Count outages with this one |
| `tocsin_outage_records_dropped_total{beat,service}` | counter | Outages dropped because 8 older ones of the beat were waiting to be told. No notice of them will ever arrive there |
| `tocsin_notifications_sent_total{kind,service}` | counter | Delivered notices by service, such as `discord`, and kind, `missing`, `recovered` or `history`, one per message, a repeat counting as `missing`. A history notice covering several outages counts once |
| `tocsin_notifications_failed_total{kind,service}` | counter | Attempts to send a notice that failed. tocsin tries each notice again until it arrives |
| `tocsin_notifications_oldest_wait_seconds{service}` | gauge | How long the oldest notice has waited to arrive, `0` when none waits |
| `tocsin_state_saved_timestamp_seconds` | gauge | Unix time of the last successful write of the [state file](configuration.md#the-state-folder), `0` before the first. |
| `tocsin_listener_accept_errors_total` | counter | Failed accepts on the ping listener, port `9190`, usually an exhausted file-descriptor budget. The server retries each one. A shutdown is not counted |
| `tocsin_pre_route_refusals_total{reason}` | counter | Requests refused before routing: `non_canonical_beat_path` or `host_not_allowed`. A diagnostic, see below |
| `tocsin_auth_failures_total{reason}` | counter | Refused tokens. `invalid_token` matched no line, `beat_not_allowed` named a beat its line does not cover, and `throttled` was answered `429` without a covering token |
| `tocsin_beats_recorded_while_throttled_total{beat}` | counter | Valid pings tocsin recorded but answered `429`. The address passed its own limit, or the shared limit was full and the address was not exempt |
| `tocsin_http_requests_total{method,path,status}` | counter | Ping listener requests served, by route template, never the raw path. Host and malformed-path refusals, and requests that match no endpoint or use another method than it takes, have `path="unmatched"`. Requests to the `OPS_LISTEN_ADDR` port are not counted |
| `tocsin_http_request_duration_seconds` | histogram | Ping listener request latency across all routes, with no labels |
| `tocsin_build_info{version}` | gauge | Always `1`. `version` is the running release. A rule joins on it to read `process_*` for tocsin alone, whatever the scrape job is named |

The page also carries the Go runtime and process families (`go_*`, `process_*`) under the names Go's official Prometheus client uses, so stock Go dashboards work.

Every `kind`, `reason`, configured `beat` and configured `service` series, and the accept-error counter, starts at zero, so `increase()` sees the first event after a cold start. `tocsin_http_requests_total` is the exception, because a status series appears with its first request.

`failed` means wait, because the notice is tried again. `tocsin_outage_records_dropped_total` means that no notice of that outage will arrive. The log line of that moment names the beat and both dates.

### Why a ping stopped landing

`tocsin_pre_route_refusals_total` has no alert rule of its own on purpose. A sender whose pings are refused is not feeding its beat, so that beat passes its deadline and `TocsinBeatOverdue` fires anyway. Read the counter when a beat has gone missing and you need to know why. Its reasons are a malformed URL or a `Host` missing from `ALLOWED_HOSTS`. A token tocsin refuses shows on `tocsin_auth_failures_total` instead.

One refusal is missing from it by design. A request whose headers exceed the 8704-byte limit is answered `431` by Go's HTTP server before tocsin sees it, so it appears in no tocsin metric and no log line. A missing beat with no refusal recorded and no ping in `tocsin_http_requests_total` points to that case.

## Logs

tocsin writes logfmt to standard error, so `docker logs tocsin` and any Docker log collector read it with no configuration. Go renders the level in capitals, `level=ERROR`. At startup it logs one `watching beat` line per beat, one `configuration loaded` line with the settings it runs with and then `listening`.

A notice that does not arrive logs `notice failed, it will be tried again`. Its `error` field names the reason, the status and the server. Behind them it has the cause that the service names, or a plain sentence when no answer came. Where the cause of that is known, `cause` beside it has a short word, such as `refused`, `dns`, `timeout` or `tls`. An example is `webhook: rejected (status 400) at discord.com: 50035, embeds.0.description BASE_TYPE_MAX_LENGTH`. The number, the field and the field's code are Discord's own. Its [list of error codes](https://docs.discord.com/developers/topics/opcodes-and-status-codes#json) explains the number, and its section on [error messages](https://docs.discord.com/developers/reference#error-messages) explains the rest.

Every line about a notice that failed or was lost carries a `retryable` field. `retryable=true` means that tocsin tries it again, also after a restart when it can use its state folder. `retryable=false` means nothing will retry it, so rebuild the missed window yourself.

The LogQL rules read two things in the log. One is the `tocsin exited with error` line, which tocsin writes once when it exits with an error. The commands `tocsin health` and `tocsin test` never write it. The other is the `retryable=false` field. Keep `LOG_LEVEL` at `info` for those rules.

tocsin reads the memory limit of its container when it starts, and keeps to most of it. Below 64 MiB it does not, because too little would be left. A `memlimit.limit.near` warning in the log means that the container needs more memory. The variable `GOMEMLIMIT` sets a limit of your own in its place, such as `GOMEMLIMIT=100MiB`.

## Alerting

tocsin is the alert path for the things it watches, so rules about tocsin itself have to come from a second vantage point. That is your metrics stack scraping `/metrics` and your log stack reading its container log.

The nine PromQL rules in [`alerts/promql.yaml`](../alerts/promql.yaml) go to Prometheus, Mimir or any ruler that reads Prometheus rules, and the two LogQL rules in [`alerts/logql.yaml`](../alerts/logql.yaml) go to Loki's ruler. Load both files. They are complementary, and no alert appears in both. [Loading metric alert rules](https://github.com/cplieger/docs/blob/main/docs/monitoring.md#loading-metric-alert-rules) and [Loading an app's alert rules](https://github.com/cplieger/docs/blob/main/docs/monitoring.md#loading-an-apps-alert-rules) show how. Fetch both files from the tag of your version, at `https://raw.githubusercontent.com/escarcelle/tocsin/<tag>/alerts/promql.yaml` and `logql.yaml` beside it. The two log rules exist because their conditions leave no series. Either tocsin exits with an error, most often before it opens its port, or a stop discards notices.

| Alert | Fires when | Severity |
| --- | --- | --- |
| `TocsinTargetDown` | `up{job="tocsin"} == 0` for 15m, so tocsin is not being scraped and every beat it watches is unmonitored | critical |
| `TocsinTargetAbsent` | `absent(up{job="tocsin"})` for 15m, so tocsin is not a scrape target at all | critical |
| `TocsinBeatOverdue` | `tocsin_beat_fresh == 0` for 5m, so a beat is overdue and its missing notice may not have reached you | warning |
| `TocsinAcceptFailing` | the ping listener failed to accept connections in the last 15 minutes (`tocsin_listener_accept_errors_total`), so pings stop landing while the process stays up | critical |
| `TocsinNotifyFailing` | a notice has waited for about 3 minutes, or an outage was dropped before it could be told | warning |
| `TocsinStateNotSaved` | tocsin has not written its state file for 10 to 15 minutes | warning |
| `TocsinRestartChurn` | tocsin restarted more than once inside a beat's deadline window | warning |
| `TocsinAuthFailures` | more than 15 tokens were refused, or more than 1,000 throttled answers given, in 15 minutes | warning |
| `TocsinPingsThrottled` | tocsin answered a valid ping `429` in the last 15 minutes, because its sender's address was throttled | warning |
| `TocsinExitedWithError` | tocsin logged its own exit: a refused configuration, a port it could not bind, an unknown command, or a stop that outlived its grace | critical |
| `TocsinNoticeLostForGood` | a log line reports a notice nothing will retry, including the ended outages a stop discards when tocsin could not use its state folder at its start, which move no counter | warning |

[What the alerts mean](alerts.md) says what each rule means when it fires and what to check, except `TocsinTargetDown`, `TocsinTargetAbsent` and `TocsinRestartChurn`, which this page explains below.

`TocsinTargetDown` and `TocsinTargetAbsent` are the floor under every other rule, because all the others read a tocsin metric and go quiet together when tocsin stops being scraped. They are critical because a dead-man switch that is itself dead reports nothing.

They are two rules because neither covers the other. `up == 0` catches a target that is configured and failing, and keeps its labels so the alert names the node. `absent(up{job="tocsin"})` catches a target that stopped existing, for example a dropped scrape target, a removed scrape config, or a deleted Kubernetes pod or ServiceMonitor. There `up` has no series and `up == 0` cannot match.

Use an exact `job` matcher, never a regex. A regex `absent()` asks whether any matching target is up. With several observers, one survivor would then hide every dead one, and its result carries no `job` label to route on. With several observers, alert per node on the `instance` label of the `up == 0` rule. Evaluate both rules somewhere other than the box tocsin runs on.

When tocsin cannot use its state folder, every restart gives each beat its full deadline again, so an instance restarting more often than a beat's deadline never fires that beat's alert. Otherwise the silence goes on, but tocsin hears no ping while it is down. `TocsinRestartChurn` covers both. The shipped window is 26h, so set it to your longest beat deadline.

With several instances, point each sender at all of them, then uncomment `TocsinBeatQuorumLow` in `alerts/promql.yaml` and use it in place of `TocsinBeatOverdue`. It alerts when `sum by (beat) (tocsin_beat_fresh)`, the number of instances that still see a beat on time, falls below its count. Set the count to the number of instances you require. One instance can be down or overdue without an alert only when you run more instances than that count.

Thresholds and windows are starting points. Set the churn window to your longest beat deadline, match the `job` selector to your scrape config, and change the `container` selector to the label your log collector sets. Grafana Alloy's Docker log discovery sets `container` with no configuration. Promtail and other collectors may use `job` or `service`.

## Knowing the app is alive

| Route | Method | Port | Login | Answers |
| --- | --- | --- | --- | --- |
| `/healthz` | `GET`, `HEAD` | `OPS_LISTEN_ADDR`, `9191` by default | none. A name in the URL other than `localhost` has to be in `ALLOWED_HOSTS` | `200 {"status":"ok"}`, or `503 {"status":"unhealthy","reasons":[...]}`. `HEAD` gets the status only |
| `/readyz` | `GET`, `HEAD` | the same port | as for `/healthz` | `200 {"status":"ok"}`, or `503 {"status":"unhealthy","reasons":[...]}`. `HEAD` gets the status only |
| `/metrics` | `GET` | the same port | none. Keep the port on your monitoring network | Prometheus text format |

**What healthy means.** tocsin answers `/healthz` itself, so a `200` proves port `9191` accepts and serves requests. It also proves the watch loops still turn: the one that judges beats and the one that sends notices, of which there is one for each service. Each loop has an allowance: 45 seconds, three of its 15-second ticks, for the one that judges beats, and 57 seconds, those 45 plus 10 for one attempt to send and 2 for writing the state file before it, for the one that sends notices. `/healthz` checks each allowance on every request, so a loop past its allowance is in `reasons` at once. tocsin also checks its loops every 5 seconds: a check that finds a loop past its allowance logs `health.loop.stalled` at `warn` with `loop_id` `beat_observer`, or `notice_sender_` and the service, such as `notice_sender_discord`, and turns the health verdict unhealthy, so both endpoints answer `503` until the first check that finds the loop turning again, which logs `health.loop.resumed`. A loop that goes past its allowance and turns again between two checks shows only in the `reasons` of the `/healthz` requests made in between, and logs no `health.loop` line. If the verdict stays healthy but is not refreshed for 15 seconds, both endpoints answer `503` and say so in `reasons`. A ping port that stops accepting shows on `tocsin_listener_accept_errors_total` and `TocsinAcceptFailing`, not here.

Nothing answers before the listeners are up. From the moment tocsin begins to shut down, it answers `503`. It keeps answering until the ping port has drained. If port `9191` stops on its own, tocsin stops too and exits with an error. Your restart policy then brings both ports back. tocsin keeps this verdict in memory, so a read-only root filesystem never makes it unhealthy.

**A `/data` that tocsin cannot write** makes `/healthz` answer `503` with the reason `tocsin cannot save its state to /data`: two minutes after the last save, or from the start when tocsin found a folder it could not use. tocsin watches and sends its notices all the same, and `/readyz` stays `200`. Free the disk, and `/healthz` is well again at the next save, within a minute. After a deleted folder, or one tocsin could not use at its start, repair it and restart tocsin. [The state folder](configuration.md#the-state-folder) has each case. `TocsinStateNotSaved` tells you of it. Let no tool restart tocsin for this reason: each restart makes it count a silence from the last state it saved, or from nothing, so it can miss a job that has stopped. A service that cannot be reached never makes tocsin unhealthy, because each send has a time limit and the sender loop counts as turning before and after every send. It shows on `tocsin_notifications_failed_total` and in the log.

**What ready means.** `/readyz` answers `200` once both ports are bound and tocsin records pings. It answers `503` from the moment tocsin begins to shut down, when it stops recording them, until the ping port has drained. It follows the same verdict as `/healthz`, so a stopped watch loop makes tocsin unready too, from tocsin's next 5-second check, but its `reasons` never name the loop. A service that cannot be reached never makes tocsin unready, because tocsin still records pings. A notice that fails is tried again until it arrives. A beat keeps at most 8 ended outages, so a long Discord outage can lose some: [Metrics](#metrics) names the counter that shows it.

**Docker health.** The image checks itself every 30 seconds with `tocsin health`, which asks `/healthz` on port `9191` on the container's loopback, or on the address `OPS_LISTEN_ADDR` names. A check fails on any answer other than `2xx`, or when no answer comes within 5 seconds. Docker marks the container unhealthy after 3 failed checks in a row, healthy again at the next check that passes, and allows 15 seconds after a start, so a stall shorter than three checks may never show. `docker ps` shows the health state the checks set, and `docker inspect` keeps the recent results. Each result names only the status code, such as `answered 503 Service Unavailable`, or why no answer came. While tocsin answers `503`, a `GET` on `/healthz` lists the `reasons`. A check answered `403` means `OPS_LISTEN_ADDR` names a host name that `ALLOWED_HOSTS` does not list. Docker's health status notifies nobody on its own, and Docker does not restart an unhealthy container.

**Who is told.**

| You run | A dead tocsin | A wedged tocsin |
| --- | --- | --- |
| Prometheus with these rules | `TocsinTargetDown`, or `TocsinTargetAbsent` once the target is gone | `TocsinAcceptFailing` for a ping port that cannot accept |
| Loki only | `TocsinExitedWithError` when it exits with an error. Nothing reports a kill, so add an uptime prober on `/healthz` | an uptime prober on `/healthz` |
| Docker or Unraid only | an uptime prober on `/healthz`, or something that watches Docker health | the same |

One wedge reaches the down alerts instead. At `LOG_LEVEL=debug`, a log destination that stops reading blocks the loop that judges beats, and it also blocks every scrape, because each scrape's access line waits for the same output. The scrape then fails, so `TocsinTargetDown` fires. At `info` neither writes a line per request or per check.

**Probing from outside.** Check `GET http://<host>:9191/healthz` and pass on status 200 only. Do not match the body. Use a 5-second timeout, check every 60 seconds, alert after 3 failures, and wait 15 seconds after a first start. When `<host>` is a name, list it in `ALLOWED_HOSTS`, or tocsin refuses the request with `403`. Run the prober somewhere other than the host tocsin runs on, so it can report that host going down. Publish `9191` to the address the prober reaches, such as `"192.0.2.10:9191:9191"`, and never to the internet.

In Kubernetes, point the readiness probe at `GET /readyz` on port `9191`. It calls the pod by its IP address, which needs no entry in `ALLOWED_HOSTS`. A liveness probe that must ignore readiness uses a `tcpSocket` probe on port `9191`.
