# Monitoring and alerts

This page lists what tocsin logs and the metrics it publishes, how to load the alert rules that watch tocsin itself and what each one means, and how to read the Grafana dashboard. It is for anyone who runs tocsin. If one of its alerts has just fired, go to [Alerting](#alerting) and click its name. The notices need nothing else, and the rules below need a metric store or Loki. [Watching your alert pipeline](alert-pipeline.md) shows how to make tocsin watch your Alertmanager.

## What you get

| You run | You get | You set up |
| --- | --- | --- |
| Prometheus, Mimir or VictoriaMetrics, with Alertmanager | Every notice, the nine PromQL alerts about tocsin itself, `up` and the [dashboard](#dashboard) | A scrape job named `tocsin` for port `29331`, and [`alerts/promql.yaml`](../alerts/promql.yaml) on a ruler that does not run beside tocsin |
| Loki and Alertmanager, no metric store | Every notice, and the two LogQL alerts: tocsin exited with an error, or a notice was lost for good | [`alerts/logql.yaml`](../alerts/logql.yaml) on Loki's ruler, with `LOG_LEVEL` at `info` and the label [`service_name`](#the-label-service_name) |
| Grafana-managed alerting only | The same rules, imported into Grafana | A Prometheus or Loki data source, and the rules |
| Docker or Unraid only | Every notice, and Docker health | An uptime prober on `/healthz`, because nothing else tells you that tocsin itself stopped |

## Metrics

`GET /metrics` is always on, on its own port, `OPS_LISTEN_ADDR`, `29331` by default. It has no login, so publish that port to your monitoring network only, and keep it off the internet. Port `29330` answers pings and the API's description only, and a scrape that reaches it gets `404`. List the name your scraper uses, such as the compose service name `tocsin`, in `ALLOWED_HOSTS`. Otherwise tocsin refuses the scrape with `403` and `TocsinDown` fires. The `beat` label carries the ids you configured in `BEATS`.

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
| `tocsin_condition{code,id}` | gauge | `1` while something is wrong with tocsin itself, else `0`. The one `code` is `state_not_saved`: the last write of the state file failed, or tocsin could not use the folder when it started. A write that hangs shows in `tocsin_state_saved_timestamp_seconds` alone. `id` is always empty |
| `tocsin_listener_accept_errors_total` | counter | Failed accepts on the ping listener, port `29330`, usually an exhausted file-descriptor budget. The server retries each one. A shutdown is not counted |
| `tocsin_pre_route_refusals_total{reason}` | counter | Requests refused before routing: `non_canonical_beat_path` or `host_not_allowed`. A diagnostic, see below |
| `tocsin_auth_failures_total{reason}` | counter | Refused tokens. `invalid_token` matched no line, `beat_not_allowed` named a beat its line does not cover, and `throttled` was answered `429` without a covering token |
| `tocsin_beats_recorded_while_throttled_total{beat}` | counter | Valid pings tocsin recorded but answered `429`. The address passed its own limit, or the shared limit was full and the address was not exempt |
| `tocsin_http_requests_total{method,path,status}` | counter | Ping listener requests served, by route template, never the raw path. Host and malformed-path refusals, and requests that match no endpoint or use another method than it takes, have `path="unmatched"`. Requests to the `OPS_LISTEN_ADDR` port are not counted |
| `tocsin_http_request_duration_seconds` | histogram | Ping listener request latency across all routes, with no labels |
| `tocsin_errors_logged_total{event}` | counter | Lines tocsin logged at the level error, by the [name of the line](#logs). `other` stands for a line without a name, which only Go's HTTP server writes |
| `tocsin_build_info{version}` | gauge | Always `1`. `version` is the running release. A rule joins on it to read `process_*` for tocsin alone, whatever the scrape job is named |

The page also carries the Go runtime and process families (`go_*`, `process_*`) under the names Go's official Prometheus client uses, so stock Go dashboards work.

Every `kind`, `reason`, configured `beat` and configured `service` series, and the accept-error counter, starts at zero, so `increase()` sees the first event after a cold start. `tocsin_http_requests_total` and `tocsin_errors_logged_total` are the exceptions, because a series of theirs appears with its first request or line.

`failed` means wait, because the notice is tried again. `tocsin_outage_records_dropped_total` means that no notice of that outage will arrive. The log line of that moment names the beat and both dates.

### Why a ping stopped landing

`tocsin_pre_route_refusals_total` has no alert rule of its own on purpose. A sender whose pings are refused is not feeding its beat, so that beat passes its deadline and `TocsinBeatOverdue` fires anyway. Read the counter when a beat has gone missing and you need to know why. Its reasons are a malformed URL or a `Host` missing from `ALLOWED_HOSTS`. A token tocsin refuses shows on `tocsin_auth_failures_total` instead.

One refusal is missing from it by design. A request whose headers exceed the 8704-byte limit is answered `431` by Go's HTTP server before tocsin sees it, so it appears in no tocsin metric and no log line. A missing beat with no refusal recorded and no ping in `tocsin_http_requests_total` points to that case.

## Logs

tocsin writes one JSON object per line to standard error, so `docker logs tocsin` and any Docker log collector read it with no configuration. Times are in UTC and the level is in capitals, such as `"level":"ERROR"`. Set `LOG_FORMAT=text` for plain `key=value` lines. The shipped rules read both forms.

In each line of tocsin itself, `msg` is the name of the line, which stays the same in every case, so a search or an alert can rely on it. Everything else is a field. Where the name does not say enough, `detail` has a sentence on what it means or what to do. At startup tocsin logs one `watch.beat.loaded` line per beat, one `settings.values.loaded` line with the settings it runs with and then `app.server.started`.

These are the lines of tocsin itself. The level is the one the line is written at.

| Line | Level | Meaning |
| --- | --- | --- |
| `app.start.failed` | error | The start ended with an error before tocsin watched anything. `stage` is `command`, `settings`, `state`, `setup` or `ports`, and `error` has the cause |
| `app.start.cancelled` | info | A stop arrived before both ports were bound, so the start ended as a shutdown |
| `app.server.started` | info | Both ports are bound. `addr` is the one for pings and `ops_addr` the other |
| `app.run.failed` | error | tocsin served and then ended with an error. `stage` is `server`, or `stop` when the stop itself went wrong |
| `app.stop.started` | info | The shutdown began. `detail` says why |
| `app.stop.finished` | info | The last line of a clean stop. When a log ends without it and without `app.start.failed` or `app.run.failed`, the container was killed |
| `settings.values.loaded` | info | The settings tocsin runs with. [Startup summary](configuration.md#startup-summary) lists the fields |
| `settings.value.refused` | warn | `MISSING_REPEAT_INTERVAL`, `LOG_LEVEL` or `LOG_FORMAT`, named in `setting`, has a value tocsin cannot use, and its default counts |
| `settings.node_name.unknown` | warn | `NODE_NAME` is not set and the host has no name to use in its place |
| `settings.trusted_proxies.dropped` | warn | The entries of `TRUSTED_PROXIES` at `positions` are malformed and trust nobody |
| `settings.beat_tokens.dropped` | warn | Lines of `TOCSIN_BEAT_TOKENS` are not usable. `lines` has the first four numbers |
| `settings.beat_tokens.empty` | warn | No line of `TOCSIN_BEAT_TOKENS` is usable, so every ping is refused |
| `settings.beat_tokens.missing` | warn | The `beats` have no usable token, so no job can ping them |
| `settings.beat_token.ignored` | warn | The `BEAT_TOKEN` of knell 3 is still set |
| `notify.service.left_out` | warn | A service cannot work with its settings and gets no notice. `reason` names them |
| `notify.service.refused` | warn | The address of a service leads where tocsin sends nothing |
| `notify.variable.unknown` | warn | A `NOTIFY_` variable belongs to no service |
| `notify.template.refused` | warn | A template of your own is not usable |
| `notify.templates.unusable` | warn | The folder of your own templates cannot be read |
| `notice.message.delivered` | info | A service took a notice |
| `notice.message.failed` | error | A service did not take a notice. tocsin tries again |
| `notice.message.abandoned` | info | A stop cut off a notice that was on its way |
| `outage.record.dropped` | warn | More than 8 ended outages waited for a service, and the end of the newest is never told |
| `outage.records.unsaved` | warn | The last save before a stop failed, so the next start may not know these outages |
| `outage.records.lost` | warn | A stop without a usable state folder forgot these outages |
| `watch.beat.loaded` | info | A beat tocsin watches, with its `deadline` |
| `watch.loop.stopped` | info | The watch loop ended in a stop. `owed_outages` counts what was still to be told |
| `watch.loop.unfinished` | warn | The watch loop did not end within the time for a stop |
| `proxy.peer.untrusted` | warn | A ping came through a proxy that `TRUSTED_PROXIES` does not list. `peer` is its address |
| `state.file.restored` | info | tocsin read its state folder. `beats` counts what it remembers |
| `state.folder.unusable` | error | tocsin cannot use its state folder and runs without a memory |
| `state.folder.reach_wide` | warn | Other users can reach the state folder |
| `state.file.unreadable` | error | The state file was damaged. It was put aside and a new one begins |
| `state.temps.kept` | warn | An old temporary file could not be removed |
| `condition.state.began` | error | tocsin cannot write its state file and keeps trying. `code` is `state_not_saved`. In `facts`, `reason` says why: `full`, `no_access`, `read_only`, `missing` when the folder is gone, or `other`, and `error` has what the disk answered |
| `condition.state.changed` | error | It still cannot, now for another `reason` |
| `condition.state.ended` | info | The state file is written again. `stood_seconds` says how long it was not |
| `state.store.slow` | warn | A missing notice went out before it was noted in the state file |

The libraries tocsin uses add lines of their own, such as `lifecycle.app.started`, the first line of each start, and the access line of each request. `path` in an access line names the beat of a ping, also a misspelled one. When somebody puts one of your tokens there by mistake, it reads as `{id}`, unless the token has nothing but digits and fewer than 20 of them. An address that tocsin does not know, and a request that it refuses before it looks at the beat, such as a `GET` or one under a wrong host name, stand there as they were sent, up to 128 bytes.

A notice that does not arrive logs `notice.message.failed`. Its `error` field names the reason, the status and the server. Behind them it has the cause that the service names, or a plain sentence when no answer came. Where the cause of that is known, `cause` beside it has a short word, such as `refused`, `dns`, `timeout` or `tls`. An example is `webhook: rejected (status 400) at discord.com: 50035, embeds.0.description BASE_TYPE_MAX_LENGTH`. The number, the field and the field's code are Discord's own. Its [list of error codes](https://docs.discord.com/developers/topics/opcodes-and-status-codes#json) explains the number, and its section on [error messages](https://docs.discord.com/developers/reference#error-messages) explains the rest.

Every line about a notice that failed or was lost carries a `retryable` field. When it is `true`, tocsin tries the notice again, also after a restart when it can use its state folder. When it is `false`, nothing will retry it, so rebuild the missed window yourself.

The LogQL rules read two things in the log. One is `app.start.failed` or `app.run.failed`, of which tocsin writes one when it exits with an error. The commands `tocsin health` and `tocsin test` never write them. The other is a `retryable` field that is `false`. Keep `LOG_LEVEL` at `info` for those rules.

tocsin reads the memory limit of its container when it starts, and keeps to most of it. Below 64 MiB it does not, because too little would be left. A `memlimit.limit.near` warning in the log means that the container needs more memory. The variable `GOMEMLIMIT` sets a limit of your own in its place, such as `GOMEMLIMIT=100MiB`.

### The label `service_name`

The LogQL rules select `{service_name="tocsin"}`, and `tocsin` is the image's title, its label `org.opencontainers.image.title`. Your log collector has to copy that title into the label `service_name`. In Grafana Alloy, add this rule to the `discovery.relabel` block of your Docker containers, after every other rule there that sets `service_name`:

```alloy
rule {
	source_labels = ["__meta_docker_container_label_org_opencontainers_image_title"]
	regex         = "(tocsin)"
	target_label  = "service_name"
}
```

The rule changes only containers whose image has the title `tocsin`. With another collector, set the same label for tocsin's container. Without it, neither rule finds a line.

## Alerting

tocsin is the alert path for the things it watches, so rules about tocsin itself have to come from a second vantage point. That is your metrics stack scraping `/metrics` and your log stack reading its container log.

The nine PromQL rules in [`alerts/promql.yaml`](../alerts/promql.yaml) go to Prometheus, Mimir or any ruler that reads Prometheus rules, and the two LogQL rules in [`alerts/logql.yaml`](../alerts/logql.yaml) go to Loki's ruler. Load both files, the second one once your log collector sets [the label `service_name`](#the-label-service_name). They are complementary, and no alert appears in both. One fault can fire one of each: a dropped outage fires `TocsinNotifyFailing` and `TocsinNoticeLostForGood`. [Loading metric alert rules](https://github.com/cplieger/docs/blob/main/docs/monitoring.md#loading-metric-alert-rules) and [Loading an app's alert rules](https://github.com/cplieger/docs/blob/main/docs/monitoring.md#loading-an-apps-alert-rules) show how. Fetch both files from the tag of your version, at `https://raw.githubusercontent.com/escarcelle/tocsin/<tag>/alerts/promql.yaml` and `logql.yaml` beside it. The two log rules exist because of what leaves no series: an end with an error, most often before tocsin opens its port, and the notices that a stop discards.

| Alert | Fires when | Severity |
| --- | --- | --- |
| [`TocsinDown`](#tocsindown) | a target of the scrape job `tocsin` has not answered for 5m, or the job has had no target for that long, so nothing shows whether tocsin still watches your jobs | critical |
| [`TocsinErrorLogged`](#tocsinerrorlogged) | tocsin logged a line at the level error in the last 15 minutes that no other rule covers | warning |
| [`TocsinBeatOverdue`](#tocsinbeatoverdue) | `tocsin_beat_fresh == 0` for 5m, so a beat is overdue and its missing notice may not have reached you | warning |
| [`TocsinAcceptFailing`](#tocsinacceptfailing) | the ping listener could not accept a connection in the last 15 minutes (`tocsin_listener_accept_errors_total`). While that goes on, no ping lands, although the process stays up | critical |
| [`TocsinNotifyFailing`](#tocsinnotifyfailing) | a notice has waited for about 3 minutes, or an outage was dropped before it could be told | warning |
| [`TocsinStateNotSaved`](#tocsinstatenotsaved) | tocsin has not written its state file for 10 to 15 minutes | warning |
| [`TocsinRestartChurn`](#tocsinrestartchurn) | tocsin restarted more than once inside a beat's deadline window | warning |
| [`TocsinAuthFailures`](#tocsinauthfailures) | more than 15 tokens were refused, or more than 1,000 throttled answers given, in 15 minutes | warning |
| [`TocsinPingsThrottled`](#tocsinpingsthrottled) | tocsin answered a valid ping `429` in the last 15 minutes, because its sender's address was throttled | warning |
| [`TocsinExitedWithError`](#tocsinexitedwitherror) | tocsin logged its own exit: a refused configuration, a port it could not bind, an unknown command, or a stop that outlived its grace | critical |
| [`TocsinNoticeLostForGood`](#tocsinnoticelostforgood) | a log line reports a notice nothing will retry, including the ended outages a stop discards when tocsin could not use its state folder at its start, which move no counter | warning |

Thresholds and windows are starting points. Set the churn window to your longest beat deadline, keep the scrape job name `tocsin`, and set the label [`service_name`](#the-label-service_name) for the log rules.

Each name in the table leads to what the alert means and what to check.

### `TocsinDown`

A tocsin has not answered its scrape for 5 minutes, or the scrape job has no target any more. So nothing shows whether it still watches your jobs. Check in this order:

1. Is the container running? If it restarts, `docker logs tocsin` has the reason. `TocsinExitedWithError` fires too when tocsin ended with an error, but not when it was killed.
2. Does `docker exec tocsin /tocsin health` succeed? It asks tocsin from inside the container.
3. If it does, the way from your scraper to tocsin is broken. Does the scraper still have a job named `tocsin`? Ask the address it uses from its own network, such as `http://tocsin:29331/metrics` in the same Docker network. A `403` means that the name is missing in `ALLOWED_HOSTS`.

`TocsinDown` is the floor under every other rule in `alerts/promql.yaml`, because they all read a tocsin metric and go quiet together when tocsin stops being scraped. It is critical because a dead-man switch that is itself dead reports nothing.

Its expression is `up{job="tocsin"} == 0 or absent(up{job="tocsin"})`, two halves because neither covers the other. `up == 0` catches a target that is configured and failing, and keeps its labels so the alert names the node. `absent(up{job="tocsin"})` catches a target that stopped existing, for example a dropped scrape target, a removed scrape config, or a deleted Kubernetes pod or ServiceMonitor. There `up` has no series and `up == 0` cannot match.

Use an exact `job` matcher, never a regex. A regex `absent()` asks whether any matching target is up. With several observers, one survivor would then hide every dead one, and its result carries no `job` label to route on. With several observers, route on the `instance` label, which the alert has for a target that fails. Evaluate the rule somewhere other than the box tocsin runs on.

### `TocsinErrorLogged`

`TocsinErrorLogged` means that tocsin logged a line at the level error in the last 15 minutes. Its `event` label is the [name of the line](#logs), so search the log for it. The rule leaves out the lines that another rule covers, so one fault alerts once. Those are a failed start or end, a notice that failed, a state file that cannot be written, and the accept errors of Go's HTTP server. What is left:

- `state.file.unreadable`: the state file was damaged. tocsin put it aside under the name in `kept_as` and began a new memory, so it no longer knows which outages you were told of.
- A name that ends in `panicked`: a fault in tocsin itself. Please [report it](https://github.com/escarcelle/tocsin/issues) with the line.

### `TocsinBeatOverdue`

A beat is past its deadline. Look at the job that the `beat` label names: did it run? `tocsin_beat_last_seen_timestamp_seconds` has the time of the last ping that counted. If the job runs and its pings do not count, [Why a ping stopped landing](#why-a-ping-stopped-landing) has the causes.

In the healthy case this alert repeats tocsin's own notice. It exists for a wedged sender or a service that is down, so route it to a different receiver or drop it. If tocsin's notice did not reach you, look at `TocsinNotifyFailing` as well.

### `TocsinAcceptFailing`

The ping port `29330` could not take a connection in the last 15 minutes. The usual cause is an exhausted file-descriptor budget. Compare `process_open_fds` with `process_max_fds`, and search the log for `Accept error`, which names the cause. A restart of tocsin frees the descriptors. If they run out again, look for a client that keeps its connections open, or raise `nofile` under `ulimits` in `compose.yaml`.

The server tries again by itself, so a failure that stays alone needs nothing. While it goes on, no ping lands, every beat crosses its deadline, and a sender that sees a refused connection has no way to report it.

The rule reads `tocsin_listener_accept_errors_total`, which sees what `up` misses. Scrapes reach port `29331`, and a refused connection moves no request series, so `up{job="tocsin"}` may never hold 0 for 5 minutes.

### `TocsinNotifyFailing`

A notice has not arrived at the service that the `service` label names, or the end of an outage was dropped. Search the log for `notice.message.failed`, `notify.service.left_out` and `outage.record.dropped`, which have the cause.

The rule has two `or` legs on purpose. The first leg means that a notice has waited for about 3 minutes to arrive, also when others get through meanwhile. The `service` label names where. A service that tocsin left out because of a wrong setting counts too, and the start of the log names the variable. Otherwise tocsin keeps trying, so read [why it fails](how-it-works.md#when-a-notice-fails). Failed attempts that the next one makes good do not fire it. The second leg means that the end of an outage will never be told, because 8 older ones of the same beat were waiting. The log line of that moment has both dates of the lost outage, as [`TocsinNoticeLostForGood`](#tocsinnoticelostforgood) describes.

### `TocsinStateNotSaved`

`TocsinStateNotSaved` means that tocsin has not written its [state file](configuration.md#the-state-folder) for 10 to 15 minutes. tocsin still watches and still sends its notices. If it restarts now, it goes back to the last state it saved: it can tell you of an outage again, and after days it can call a healthy job missing. When the folder is gone, it forgets everything. Read the log:

- `state.folder.unusable` at the start: the folder or the file belongs to another user, the file is from a newer tocsin, or five damaged files are kept there already. Fix it, or move the five `state.json.unreadable-` files away, and restart tocsin.
- `condition.state.began` with the code `state_not_saved` later: the disk is full, the mount turned read-only or the folder is gone, as `reason` says. tocsin writes again by itself once it can. Repair the disk before you restart tocsin. A folder that was deleted on the host has to be made again first, and tocsin takes the new one at its next start.

### `TocsinRestartChurn`

tocsin has restarted more than once within the window of the rule. Two updates in a day do that too, and then nothing is wrong. Otherwise look for the reason:

1. Read the last lines before each `lifecycle.app.started` in `docker logs tocsin`. `app.start.failed` and `app.run.failed` have the cause in `error`.
2. If the log just stops, something killed tocsin. Search the kernel log of the host for an out-of-memory kill, such as with `journalctl -k | grep -i oom`. `docker inspect` is no help here, because Docker clears `OOMKilled` at the next start.
3. Look for `state.folder.unusable` after a start. Then tocsin cannot use `/data`, and [`TocsinStateNotSaved`](#tocsinstatenotsaved) says what to do.

When tocsin cannot use its state folder, every restart gives each beat its full deadline again, so an instance restarting more often than a beat's deadline never fires that beat's alert. Otherwise the silence goes on, but tocsin hears no ping while it is down. This rule covers both. The shipped window is 26h, so set it to your longest beat deadline.

### `TocsinAuthFailures`

tocsin refused many tokens in the last 15 minutes. `tocsin_auth_failures_total` says why, in `reason`. The access lines with status `401` or `403` name each address. A throttled one is answered `429`, and its access lines are in the log only at `LOG_LEVEL=debug`. Someone may be guessing, a leaked token may be trying beats its line does not name, or jobs still send an old token. Replace a leaked token in `TOCSIN_BEAT_TOKENS`, or in the file that `TOCSIN_BEAT_TOKENS_FILE` names.

One address is held to 10 refusals per 15 minutes, so a single stale job stays quiet here, and its own missing notice pages. One address that keeps retrying past its limit fires the rule only past 1,000 throttled answers in 15 minutes, a rate no job retries at, which marks a guessing run.

### `TocsinPingsThrottled`

`TocsinPingsThrottled` means a sender saw a failure although tocsin recorded its ping, so no beat is missed. The causes, commonest first:

1. Another job on the same address sends a token tocsin does not have. The `401` access lines name the address. Fix that job's token.
2. A client sharing the address keeps failing. Behind a reverse proxy, set `TRUSTED_PROXIES`, or every client behind it shares one address. Otherwise move the job off the shared address.
3. A spray of wrong tokens from many addresses filled the global limit while the sender was not exempt, such as its first ping after tocsin restarted. Only a ping answered `204` makes an address exempt, so a sender answered `429` stays throttled until the spray ends. `TocsinAuthFailures` fires too.
4. Someone guessed a token. A throttled request is still checked, so a guesser replaying a list of candidates keeps a beat fresh once one is right, though it never learns which. `TocsinAuthFailures` fires on a fast spray, and a slow one from one address shows only here, once a guess lands. Only tokens from `openssl rand -hex 16` rule this out, so replace a short or memorable token.

### `TocsinExitedWithError`

tocsin ended with an error and watches nothing until it starts again. Search `docker logs tocsin` for `app.start.failed` or `app.run.failed`: `stage` says what it was doing, and `error` has the cause.

Most such exits happen at startup, before tocsin binds its ports, and fail fast on purpose, because a dead-man switch with the wrong configuration is worse than none. A `BEATS` entry that is not `id:deadline`, no service that works, a missing or unreadable `TOCSIN_BEAT_TOKENS_FILE` file, nothing mounted at `/data`, a taken port and a mistyped container command all end here.

A stop that outlived its grace ends here too. A startup failure leaves no metric, because the process publishes no `/metrics` and a crash-looping container is never scraped. `TocsinDown` reports the silence 5 minutes later, without a cause. A failed start writes `app.start.failed`, and an end after the start `app.run.failed`.

### `TocsinNoticeLostForGood`

A notice is lost, and nothing will send it again. Search the log of that time for `retryable` with the value `false`. `outage.record.dropped` names the beat and has the start and the end of the outage, in `since` and `recovered`. The other lines have no dates, so look up in the history of `tocsin_beat_last_seen_timestamp_seconds` when the job was missing. Without a metric store, look at what the job itself logged around that time. `watch.loop.unfinished` names no beat either, so look at all of them.

It is rare: a ninth outage of one beat while 8 are waiting, or a stop that outlived its grace. When tocsin could not use its state folder at its start, each stop loses the ended outages that still wait, and they move no counter. The rule overlaps `TocsinNotifyFailing` on purpose, because the log line names the beat.

Keep `LOG_LEVEL` at its `info` default for this rule, because its lines sit at `info` and `warn`. At `LOG_LEVEL=warn` a notice that a stop cut off mid-send is hidden, and at `LOG_LEVEL=error` every loss is. `TocsinExitedWithError` reads lines at the level error, so it works at every level.

### Several instances

With several instances, point each sender at all of them, then uncomment `TocsinBeatQuorumLow` in `alerts/promql.yaml` and use it in place of `TocsinBeatOverdue`. It alerts when `sum by (beat) (tocsin_beat_fresh)`, the number of instances that still see a beat on time, falls below its count. Set the count to the number of instances you require. One instance can be down or overdue without this alert only when you run more instances than that count.

## Dashboard

[`grafana-dashboard.json`](../grafana-dashboard.json) imports as the tocsin dashboard. It reads the [metrics tocsin publishes](#metrics) from a Prometheus data source. It needs Grafana 13.2 or newer. When you run more than one tocsin, the tocsin variable picks the instance to show. Tocsins that share one instance, told apart by a label such as `hostname`, are read as one group. Overview and History count each beat once and show it Fresh while any of them has it fresh. The tocsin health tab shows one tile per tocsin, named by its `hostname` label. It has three tabs:

- Overview counts the beats past their deadline, which mirrors `TocsinBeatOverdue`, and the beats watched, with the pings and outages in the selected range. Below them, the Needs attention row has one hidden tile for each other rule in `alerts/promql.yaml`, and appears only while one of those alerts fires. The Beats row below it holds the Beats table. It shows whether each beat is Fresh or Missing, its last accepted ping, its deadline, the share of the deadline left and its outages in the range.
- History shows when each beat was fresh or missing and ranks the beats by their outages in the range. It also charts the notices sent, failed or lost.
- tocsin health shows the scrape, the ping listener's accept errors, and the requests refused before routing and why. It also shows the tokens refused by reason, the valid pings answered `429`, when tocsin last started, and the request latency and status codes.

The tiles and the count of beats past their deadline read each rule's `ALERTS` series, which Prometheus and the Mimir ruler store beside your metrics. The Needs attention row stays hidden while those rules are not loaded. Without them, the count shows the beats that have been past their deadline for 7 minutes. The two LogQL rules read the log, so the dashboard has no tile for them.

The dashboard is versioned with the image, and the `grafana-dashboard.json` of release `<tag>` matches the metrics that image serves. The page of each stable version has it with its checksum, at `https://github.com/escarcelle/tocsin/releases/download/<tag>/grafana-dashboard.json`. For a test version, take the file from the tag, at `https://raw.githubusercontent.com/escarcelle/tocsin/<tag>/grafana-dashboard.json`. The file sets `metadata.name` to `tocsin`, which Grafana uses as the dashboard UID. Importing a newer copy over the old one then updates it in place.

## Knowing the app is alive

| Route | Method | Port | Login | Answers |
| --- | --- | --- | --- | --- |
| `/healthz` | `GET`, `HEAD` | `OPS_LISTEN_ADDR`, `29331` by default | none. A name in the URL other than `localhost` has to be in `ALLOWED_HOSTS` | `200 {"status":"ok"}`, or `503 {"status":"unhealthy","reasons":[...]}`. `HEAD` gets the status only |
| `/readyz` | `GET`, `HEAD` | the same port | as for `/healthz` | `200 {"status":"ok"}`, or `503 {"status":"unhealthy","reasons":[...]}`. `HEAD` gets the status only |
| `/metrics` | `GET` | the same port | none. Keep the port on your monitoring network | Prometheus text format |

**What healthy means.** tocsin answers `/healthz` itself, so a `200` proves port `29331` accepts and serves requests. It also proves the watch loops still turn: the one that judges beats and the one that sends notices, of which there is one for each service. Each loop has an allowance: 45 seconds, three of its 15-second ticks, for the one that judges beats, and 57 seconds, those 45 plus 10 for one attempt to send and 2 for writing the state file before it, for the one that sends notices. `/healthz` checks each allowance on every request, so a loop past its allowance is in `reasons` at once. tocsin also checks its loops every 5 seconds: a check that finds a loop past its allowance logs `health.loop.stalled` at `warn` with `loop_id` `beat_observer`, or `notice_sender_` and the service, such as `notice_sender_discord`, and turns the health verdict unhealthy, so both endpoints answer `503` until the first check that finds the loop turning again, which logs `health.loop.resumed`. A loop that goes past its allowance and turns again between two checks shows only in the `reasons` of the `/healthz` requests made in between, and logs no `health.loop` line. If the verdict stays healthy but is not refreshed for 15 seconds, both endpoints answer `503` and say so in `reasons`. A ping port that stops accepting shows on `tocsin_listener_accept_errors_total` and `TocsinAcceptFailing`, not here.

Nothing answers before the listeners are up. From the moment tocsin begins to shut down, it answers `503`. It keeps answering until the ping port has drained. If port `29331` stops on its own, tocsin stops too and exits with an error. Your restart policy then brings both ports back. tocsin keeps this verdict in memory, so a read-only root filesystem never makes it unhealthy.

**A `/data` that tocsin cannot write** makes `/healthz` answer `503` with the reason `tocsin cannot save its state to /data`: two minutes after the last save, or from the start when tocsin found a folder it could not use. tocsin watches and sends its notices all the same, and `/readyz` stays `200`. Free the disk, and `/healthz` is well again at the next save, within a minute. After a deleted folder, or one tocsin could not use at its start, repair it and restart tocsin. [The state folder](configuration.md#the-state-folder) has each case. `TocsinStateNotSaved` tells you of it. Let no tool restart tocsin for this reason: each restart makes it count a silence from the last state it saved, or from nothing, so it can miss a job that has stopped. A service that cannot be reached never makes tocsin unhealthy, because each send has a time limit and the sender loop counts as turning before and after every send. It shows on `tocsin_notifications_failed_total` and in the log.

**What ready means.** `/readyz` answers `200` once both ports are bound and tocsin records pings. It answers `503` from the moment tocsin begins to shut down, when it stops recording them, until the ping port has drained. It follows the same verdict as `/healthz`, so a stopped watch loop makes tocsin unready too, from tocsin's next 5-second check, but its `reasons` never name the loop. A service that cannot be reached never makes tocsin unready, because tocsin still records pings. A notice that fails is tried again until it arrives. A beat keeps at most 8 ended outages, so a long Discord outage can lose some: [Metrics](#metrics) names the counter that shows it.

**Docker health.** The image checks itself every 30 seconds with `tocsin health`, which asks `/healthz` on port `29331` on the container's loopback, or on the address `OPS_LISTEN_ADDR` names. A check fails on any answer other than `2xx`, or when no answer comes within 5 seconds. Docker marks the container unhealthy after 3 failed checks in a row, healthy again at the next check that passes, and allows 15 seconds after a start, so a stall shorter than three checks may never show. `docker ps` shows the health state the checks set, and `docker inspect` keeps the recent results. Each result names only the status code, such as `answered 503 Service Unavailable`, or why no answer came. While tocsin answers `503`, a `GET` on `/healthz` lists the `reasons`. A check answered `403` means `OPS_LISTEN_ADDR` names a host name that `ALLOWED_HOSTS` does not list. Docker's health status notifies nobody on its own, and Docker does not restart an unhealthy container.

**Who is told.**

| You run | A dead tocsin | A wedged tocsin |
| --- | --- | --- |
| Prometheus with these rules | `TocsinDown` | `TocsinAcceptFailing` for a ping port that cannot accept |
| Loki only | `TocsinExitedWithError` when it exits with an error. Nothing reports a kill, so add an uptime prober on `/healthz` | an uptime prober on `/healthz` |
| Docker or Unraid only | an uptime prober on `/healthz`, or something that watches Docker health | the same |

One wedge reaches `TocsinDown` instead. At `LOG_LEVEL=debug`, a log destination that stops reading blocks the loop that judges beats, and it also blocks every scrape, because each scrape's access line waits for the same output. The scrape then fails, so the alert fires. At `info` neither writes a line per request or per check.

**Probing from outside.** Check `GET http://<host>:29331/healthz` and pass on status 200 only. Do not match the body. Use a 5-second timeout, check every 60 seconds, alert after 3 failures, and wait 15 seconds after a first start. When `<host>` is a name, list it in `ALLOWED_HOSTS`, or tocsin refuses the request with `403`. Run the prober somewhere other than the host tocsin runs on, so it can report that host going down. Publish `29331` to the address the prober reaches, such as `"192.0.2.10:29331:29331"`, and never to the internet.

In Kubernetes, point the readiness probe at `GET /readyz` on port `29331`. It calls the pod by its IP address, which needs no entry in `ALLOWED_HOSTS`. A liveness probe that must ignore readiness uses a `tcpSocket` probe on port `29331`.
