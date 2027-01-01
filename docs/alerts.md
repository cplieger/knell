# What the alerts mean

This page says what nine of tocsin's alert rules mean when they fire, and what to check. It is for anyone who loads the rules in [`alerts/`](../alerts/). [Monitoring and alerts](monitoring.md#alerting) lists every rule and how to load it, and explains `TocsinDown` and `TocsinRestartChurn`.

## `TocsinBeatOverdue`

In the healthy case `TocsinBeatOverdue` repeats tocsin's own notice. It exists for a wedged sender or a service that is down, so route it to a different receiver or drop it.

## `TocsinAcceptFailing`

`TocsinAcceptFailing` reads `tocsin_listener_accept_errors_total`. A refused connection produces no request and moves no request series, and the usual cause is an exhausted file-descriptor budget. Every beat then crosses its deadline, and a sender seeing a refused connection has no way to report it. The counter sees what `up` misses. Scrapes reach port `29331`, and the server retries each failed accept, so `up{job="tocsin"}` may never hold 0 for 15 minutes.

## `TocsinNotifyFailing`

`TocsinNotifyFailing` has two `or` legs on purpose. The first leg means that a notice has waited for about 3 minutes to arrive, also when others get through meanwhile. The `service` label names where. A service that tocsin left out because of a wrong setting counts too, and the start of the log names the variable. Otherwise tocsin keeps trying, so read [why it fails](how-it-works.md#when-a-notice-fails). Failed attempts that the next one makes good do not fire it. The second leg means that the end of an outage will never be told, because 8 older ones of the same beat were waiting. The log line of that moment has both dates of the lost outage.

## `TocsinStateNotSaved`

`TocsinStateNotSaved` means that tocsin has not written its [state file](configuration.md#the-state-folder) for 10 to 15 minutes. tocsin still watches and still sends its notices. If it restarts now, it goes back to the last state it saved: it can tell you of an outage again, and after days it can call a healthy job missing. When the folder is gone, it forgets everything. Read the log:

- `state.folder.unusable` at the start: the folder or the file belongs to another user, the file is from a newer tocsin, or five damaged files are kept there already. Fix it, or move the five `state.json.unreadable-` files away, and restart tocsin.
- `state.store.failed` later: the disk is full, the mount turned read-only or the folder is gone. tocsin writes again by itself once it can. Repair the disk before you restart tocsin. A folder that was deleted on the host has to be made again first, and tocsin takes the new one at its next start.

## `TocsinErrorLogged`

`TocsinErrorLogged` means that tocsin logged a line at the level error in the last 15 minutes. Its `event` label is the [name of the line](monitoring.md#logs), so search the log for it. The rule leaves out the lines that another rule covers, so one fault alerts once. Those are a failed start or end, a notice that failed, a state file that cannot be written, and the accept errors of Go's HTTP server. What is left:

- `state.file.unreadable`: the state file was damaged. tocsin put it aside under the name in `kept_as` and began a new memory, so it no longer knows which outages you were told of.
- A name that ends in `panicked`: a fault in tocsin itself. Please [report it](https://github.com/escarcelle/tocsin/issues) with the line.

## `TocsinAuthFailures`

`TocsinAuthFailures` counts refused tokens. One address that keeps retrying past its limit fires it only past 1,000 throttled answers in 15 minutes, a rate no job retries at, which marks a guessing run. One address is held to 10 refusals per 15 minutes, so a single stale job stays quiet here, and its own missing notice pages. Read the access lines with status `401` or `403`, which name each address. Someone may be guessing, a leaked token may be trying beats its line does not name, or jobs still send an old token. Replace a leaked token in `TOCSIN_BEAT_TOKENS`.

## `TocsinPingsThrottled`

`TocsinPingsThrottled` means a sender saw a failure although tocsin recorded its ping, so no beat is missed. The causes, commonest first:

1. Another job on the same address sends a token tocsin does not have. The `401` access lines name the address. Fix that job's token.
2. A client sharing the address keeps failing. Behind a reverse proxy, set `TRUSTED_PROXIES`, or every client behind it shares one address. Otherwise move the job off the shared address.
3. A spray of wrong tokens from many addresses filled the global limit while the sender was not exempt, such as its first ping after tocsin restarted. Only a ping answered `204` makes an address exempt, so a sender answered `429` stays throttled until the spray ends. `TocsinAuthFailures` fires too.
4. Someone guessed a token. A throttled request is still checked, so a guesser replaying a list of candidates keeps a beat fresh once one is right, though it never learns which. `TocsinAuthFailures` fires on a fast spray, and a slow one from one address shows only here, once a guess lands. Only tokens from `openssl rand -hex 16` rule this out, so replace a short or memorable token.

## `TocsinExitedWithError`

`TocsinExitedWithError` fires when tocsin exits with an error. Most such exits happen at startup, before tocsin binds its ports, and fail fast on purpose, because a dead-man switch with the wrong configuration is worse than none. A `BEATS` entry that is not `id:deadline`, no service that works, a missing or unreadable `TOCSIN_BEAT_TOKENS_FILE` file, nothing mounted at `/data`, a taken port and a mistyped container command all end here.

A stop that outlived its grace ends here too. A startup failure leaves no metric, because the process publishes no `/metrics` and a crash-looping container is never scraped. `TocsinDown` reports the silence 15 minutes later, without a cause. The line `app.start.failed` names the `stage` of the start that failed and has the cause in `error`. An end after the start writes `app.run.failed` with the same fields.

## `TocsinNoticeLostForGood`

`TocsinNoticeLostForGood` covers what the counters cannot reach. It keys on a `retryable` field that is `false`, which every line about a notice that is lost for good carries. That is rare: a ninth outage of one beat while 8 are waiting, or a stop that outlived its grace. When tocsin could not use its state folder at its start, each stop loses the ended outages that still wait, and they move no counter. The rule overlaps `TocsinNotifyFailing` on purpose, because the log line names the beat.

Keep `LOG_LEVEL` at its `info` default for `TocsinNoticeLostForGood` to mean that. The loss lines sit at `info`, `warn` and `error`. At `LOG_LEVEL=warn` a notice that a stop cut off mid-send is hidden. At `LOG_LEVEL=error` every loss is hidden. `TocsinExitedWithError` reads lines at the level error, so it works at every level.
