# What the alerts mean

This page says what eight of knell's alert rules mean when they fire, and what to check. It is for anyone who loads the rules in [`alerts/`](../alerts/). [Monitoring and alerts](monitoring.md#alerting) lists every rule and how to load it, and explains `KnellTargetDown`, `KnellTargetAbsent` and `KnellRestartChurn`.

## `KnellBeatOverdue`

In the healthy case `KnellBeatOverdue` repeats knell's own notice. It exists for a wedged sender or a service that is down, so route it to a different receiver or drop it.

## `KnellAcceptFailing`

`KnellAcceptFailing` reads `knell_listener_accept_errors_total`. A refused connection produces no request and moves no request series, and the usual cause is an exhausted file-descriptor budget. Every beat then crosses its deadline, and a sender seeing a refused connection has no way to report it. The counter sees what `up` misses. Scrapes reach port `9191`, and the server retries each failed accept, so `up{job="knell"}` may never hold 0 for 15 minutes.

## `KnellNotifyFailing`

`KnellNotifyFailing` has two `or` legs on purpose. The first leg means that a notice has waited for about 3 minutes to arrive, also when others get through meanwhile. The `service` label names where. A service that knell left out because of a wrong setting counts too, and the start of the log names the variable. Otherwise knell keeps trying, so read [why it fails](how-it-works.md#when-a-notice-fails). Failed attempts that the next one makes good do not fire it. The second leg means that the end of an outage will never be told, because 8 older ones of the same beat were waiting. The log line of that moment has both dates of the lost outage.

## `KnellStateNotSaved`

`KnellStateNotSaved` means that knell has a [state folder](configuration.md#the-state-folder) and has not written its file for 10 to 15 minutes. knell still watches and still sends its notices. If it restarts now, it goes back to the last state it saved: it can tell you of an outage again, and after days it can call a healthy job missing. It also fires when knell had a folder and has none any more, for a day after the last save, such as after a mount was lost. Taking the folder away on purpose does the same. Read the log:

- `state.folder.absent` at the start: nothing is mounted at `/data`. Put the mount back, or let the alert end after a day.
- `state.folder.unusable` at the start: the folder or the file belongs to another user, the file is from a newer knell, or a second knell uses the folder. Fix it and restart knell.
- `state.store.failed` later: the disk is full or the mount turned read-only. knell writes again by itself once it can. Repair the disk before you restart knell.

## `KnellAuthFailures`

`KnellAuthFailures` counts refused tokens. One address that keeps retrying past its limit fires it only past 1,000 throttled answers in 15 minutes, a rate no job retries at, which marks a guessing run. One address is held to 10 refusals per 15 minutes, so a single stale job stays quiet here, and its own missing notice pages. Read the access lines with status `401` or `403`, which name each address. Someone may be guessing, a leaked token may be trying beats its line does not name, or jobs still send an old token. Replace a leaked token in `BEAT_TOKENS`.

## `KnellPingsThrottled`

`KnellPingsThrottled` means a sender saw a failure although knell recorded its ping, so no beat is missed. The causes, commonest first:

1. Another job on the same address sends a token knell does not have. The `401` access lines name the address. Fix that job's token.
2. A client sharing the address keeps failing. Behind a reverse proxy, set `TRUSTED_PROXIES`, or every client behind it shares one address. Otherwise move the job off the shared address.
3. A spray of wrong tokens from many addresses filled the global limit while the sender was not exempt, such as its first ping after knell restarted. Only a ping answered `204` makes an address exempt, so a sender answered `429` stays throttled until the spray ends. `KnellAuthFailures` fires too.
4. Someone guessed a token. A throttled request is still checked, so a guesser replaying a list of candidates keeps a beat fresh once one is right, though it never learns which. `KnellAuthFailures` fires on a fast spray, and a slow one from one address shows only here, once a guess lands. Only tokens from `openssl rand -hex 16` rule this out, so replace a short or memorable token.

## `KnellExitedWithError`

`KnellExitedWithError` fires when knell exits with an error. Most such exits happen at startup, before knell binds its ports, and fail fast on purpose, because a dead-man switch with the wrong configuration is worse than none. A `BEATS` entry that is not `id:deadline`, no service that works, a missing or unreadable `BEAT_TOKENS_FILE` file, a taken port and a mistyped container command all end here.

A stop that outlived its grace ends here too. A startup failure leaves no metric, because the process publishes no `/metrics` and a crash-looping container is never scraped. The target rules report the silence 15 minutes later, without a cause. The log line has the cause on its `error` attribute.

## `KnellNoticeLostForGood`

`KnellNoticeLostForGood` covers what the counters cannot reach. It keys on the `retryable=false` field, which every line about a notice that is lost for good carries. With a state folder that is rare: a ninth outage of one beat while 8 are waiting, or a stop that outlived its grace. Without one, each stop loses the ended outages that still wait, and they move no counter. The rule overlaps `KnellNotifyFailing` on purpose, because the log line names the beat.

Keep `LOG_LEVEL` at its `info` default for `KnellNoticeLostForGood` to mean that. The loss lines sit at `info`, `warn` and `error`. At `LOG_LEVEL=warn` a notice that a stop cut off mid-send is hidden. At `LOG_LEVEL=error` every loss is hidden. `KnellExitedWithError` keys on `ERROR` and works at every level. Go renders the level in capitals, so the matchers read `level=ERROR`, never `level=error`.
