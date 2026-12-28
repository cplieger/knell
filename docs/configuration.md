# Configuration

This page lists every rule knell applies to its settings, for operators writing a `BEATS` list, wiring secret files or putting knell behind a proxy. The README's [Configuration reference](../README.md#configuration-reference) has the summary table.

knell reads environment variables once, at startup, and has no config file and no reload. Change a value, then recreate the container.

## Beats and deadlines

`BEATS` is a comma-separated list of `id:deadline` entries, such as `api:20m,backup:26h`.

- An id matches `[A-Za-z0-9][A-Za-z0-9_-]{0,63}`. It starts with a letter or digit, then has up to 63 letters, digits, `_` or `-`. Each id appears once.
- A deadline is a Go duration with an explicit unit, `s`, `m` or `h`, of at least `30s`. Go durations have no day unit, so use `26h` for a daily job.
- A list holds at most 64 beats.
- Whitespace around an entry and around its colon is ignored, so `api:20m, backup:26h` is the same list.
- A blank segment between commas is skipped, so a trailing comma is fine.

The deadline is the silence knell tolerates. A job that runs once a day with a 26h deadline gets two hours of slack before it is reported missing.

## Missing notice repeat

`MISSING_REPEAT` sends a beat's missing notice again while the beat stays missing, such as `6h`. Unset, blank or `0`, knell sends one missing notice per outage.

- It is a Go duration with an explicit unit, of at least `10m`. A shorter interval reposts one outage faster than anyone can act on it.
- It applies to every beat in `BEATS`.
- The interval counts from the last delivered missing notice. Each repeat reports the whole silence so far.
- A repeat that fails to send is retried on the next sweep, like the first notice.
- The first ping after the outage ends the repeats and sends the recovered notice.

## Webhook URL

`DISCORD_WEBHOOK_URL` is the webhook every notice is posted to. Its path is the credential Discord issues, `/api/webhooks/<id>/<token>`. A [blank](#secret-files) value stops startup. knell then trims spaces and non-printing characters from both ends of the value. A non-printing character is one that Unicode does not class as a letter, mark, number, punctuation or symbol, such as a tab, a no-break space, a zero-width space or a control character. knell accepts the URL only when:

- something is left after the trim,
- the scheme is `https`,
- it has a host, and a port between 1 and 65535 when it names one,
- it has a path other than `/`, because a host-only URL cannot deliver anything,
- it contains no space, no non-printing character, no default-ignorable character and no byte that is not valid UTF-8. Percent-encode such a character if the credential holds it.

A default-ignorable character is one Unicode marks `Default_Ignorable_Code_Point`, such as a zero-width space, U+3164 HANGUL FILLER, U+034F COMBINING GRAPHEME JOINER or a variation selector. Most text shows it as nothing. The trim removes only the non-printing ones, so a Hangul filler, a combining grapheme joiner or a variation selector at an end stops startup.

knell never sends the part of the URL from a `#` on, because an HTTP request carries no fragment. A URL that passes these rules still starts when it holds a `#`, and knell logs one `config.webhook.fragment_dropped` warning, with `webhook` set to `env` or `file` and never the value. Write a `#` that belongs to the credential as `%23`.

Any other `https` path is accepted, so a Discord-compatible relay works too, provided it accepts Discord's `content` plus `embeds` message shape.

## Outbound proxy

knell sends its notices to `DISCORD_WEBHOOK_URL` through a proxy when `HTTPS_PROXY` is set. It reads the proxy settings once, at startup. With none set, it connects to the webhook directly.

- `HTTPS_PROXY` is used for the `https` webhook. `HTTP_PROXY` is read and checked too, but knell sends nothing over `http`.
- Each must be an `http://`, `https://`, `socks5://` or `socks5h://` address with a host and an optional port, such as `http://proxy.example:3128` or `socks5://proxy.example:1080`. Both SOCKS forms let the proxy resolve the webhook's host name. A user name and password before the host, such as `http://user:password@proxy.example:3128`, are sent to the proxy.
- `NO_PROXY` lists hosts, domains or IP ranges, separated by commas, that are reached directly. Localhost and loopback addresses are never proxied. knell does not check `NO_PROXY`. It skips an entry it cannot read, so that host goes through the proxy.
- The lowercase forms `http_proxy`, `https_proxy` and `no_proxy` win over the uppercase ones when both are set.
- A malformed `HTTP_PROXY` or `HTTPS_PROXY` stops startup. That covers an address without `http://`, such as `proxy.example:3128`, and a `socks4://` address. It also covers an address with a path other than `/`, a query or a fragment, and a port outside 1 to 65535. The error names the setting at fault and why it was refused, and never shows its value, because a proxy address can hold a password. Two of the refusals are easy to trip over:
  - The host must be an IP address or a name made of letters, digits, hyphens and underscores. Write an internationalized name in its `xn--` form and an IPv4 address in dotted decimal. `127.1` is refused, and so is a name whose last part is a number, such as `proxy.123`.
  - The login must fit the scheme. An `http://` or `https://` user name cannot hold a colon. A `socks5://` or `socks5h://` user name cannot be empty, and neither it nor the password may be over 255 bytes.
- When the outbound proxy fails a delivery, the failure line says `webhook transport failed at the outbound proxy` and names the reason. A SOCKS5 proxy's failures read the same reasons as an `http://` or `https://` proxy's:
  - `proxy_auth_required`: the proxy answered 407, or a SOCKS5 proxy refused the login or accepted none of the methods knell offered. Check the login in `HTTPS_PROXY` and the methods the proxy accepts.
  - `proxy_refused`: the proxy would not open the tunnel. An `http://` or `https://` proxy answered with anything but 200, a 407 or a server error, or with a server error that a retry cannot change: 501, 505, 506, 508, 510 or 511. A SOCKS5 proxy refused the connection by its rules, does not support the request, or answered in a way knell does not recognise. A SOCKS4 proxy behind a `socks5://` address answers that way.
  - `proxy_unavailable`: the proxy answered with any other server error, or a SOCKS5 proxy could not reach the webhook host or failed on its side.
  - `proxy_dial_failed`: the connection to the proxy failed or closed before the tunnel was up.
  - `proxy_lookup_failed`: the proxy's host name did not resolve.
  - `proxy_tls_failed`: the TLS handshake with an `https://` proxy failed. Check its certificate, or whether the proxy speaks plain HTTP and needs `http://` instead.

  knell tries again after each of these. A proxy that stalls without answering reaches knell's 10-second limit for one attempt first, so that line names no proxy reason. The line never shows the proxy's address or login.

## Beat tokens

`BEAT_TOKENS` gives each beat its own token. A sender presents it as `Authorization: Bearer <token>` on `POST /api/beats/<id>/ping`, and it is the only credential that endpoint checks. knell reads the file `BEAT_TOKENS_FILE` names when that variable is set, and `BEAT_TOKENS` otherwise. It does not start when the value it reads is [blank](#secret-files). A value that is not blank starts knell even when no line in it is usable, and knell then refuses every ping, as the drop rules below describe.

```text
cron-backup:3f9c0a1b2c3d4e5f6a7b8c9d0e1f2a3b
backup+backup-offsite:9a0b1c2d3e4f5a6b7c8d9e0f1a2b3c4d
```

- Each line is `<beats>:<token>`, where `<beats>` is one id from `BEATS`, or several joined with `+` for a sender that pings each of them. The line splits at its first colon, so write the beat ids first.
- A token pings only the beats its line names. A valid token on another beat is answered `403 beat_not_allowed`.
- Every beat in `BEATS` needs a line. knell logs a warning naming each beat that no kept line covers, and reports that beat missing at its deadline.
- Give each token its own line. Two lines may name one beat, which lets you move a job to a new token without a gap.
- A token is one or more ASCII letters, digits or `-`, `.`, `_`, `~`, `+` and `/` characters, followed by any number of `=` signs. This is the token68 form a bearer token takes in an `Authorization` header.
- A token is 16 to 512 characters long, its `=` signs included. `openssl rand -hex 16` makes a 32-character token.
- knell checks each token exactly as written and never trims or repairs it.
- Save a token file with LF line endings. The file reader removes at most one LF or CRLF at the end of the file. A carriage return left anywhere else stays in its token, so knell drops that line.

knell reads the lines in this order and drops each line a step refuses:

1. It skips a line that is empty or holds only ASCII spaces, tabs, carriage returns, vertical tabs or form feeds.
2. It drops a line unless the line has a colon, beat ids that are all in `BEATS`, and a token in token68 form of at least 16 characters.
3. It keeps the first 128 of the remaining lines, whatever beats they name, and drops every later line.
4. Of the lines step 3 keeps, it drops each one whose token is over 512 characters. It also drops each one whose token appears on an earlier line of that group, so a repeated token keeps only its first line.

knell starts with the lines it kept. It logs one `BEAT_TOKENS lines dropped` warning, whose `lines` field holds the first four dropped line numbers, never a token, and `dropped_count` the total. When knell keeps no line, it logs `BEAT_TOKENS kept no token`, refuses every ping and reports every beat missing at its deadline.

A dropped line grants none of the beats it names. A sender whose token knell kept on no line is refused like any wrong token, with `401`, or with `429` once its address is [throttled](hardening.md#failed-tokens). A repeated token that knell kept on its first line pings only that line's beats.

To check the token form before you start knell, run this command in a Linux shell on a token file with LF line endings. It prints the number of each line step 1 keeps that has no colon, or whose token breaks the token form or the length limits. It does not check the beat ids, the 128-line limit or repeated tokens.

```sh
LC_ALL=C awk '/^[ \t\r\v\f]*$/ {next} {t = substr($0, index($0, ":") + 1)} !index($0, ":") || t !~ /^[A-Za-z0-9._~+\/-]+=*$/ || length(t) < 16 || length(t) > 512 {print "check line " NR}' tokens.txt
```

In compose, write several lines as a YAML block, `BEAT_TOKENS: |`. Prefer `BEAT_TOKENS_FILE` with a Docker secret, so the tokens stay out of `docker inspect` output.

knell reads a ping's `Authorization: Bearer` header with the same token68 form, so a token outside it could never match.

The 512-character limit keeps a token inside knell's 8704-byte request-header limit, with room for the rest of the request. Each token68 character is one byte.

knell v3's `BEAT_TOKEN` and `BEAT_TOKEN_FILE` are no longer read. With `BEAT_TOKENS_FILE` unset, `BEAT_TOKENS` unset or blank, and `BEAT_TOKEN` or `BEAT_TOKEN_FILE` set, the refusal says so. When `BEAT_TOKENS` or `BEAT_TOKENS_FILE` supplies the tokens and `BEAT_TOKEN` or `BEAT_TOKEN_FILE` is still set, knell starts and warns you to unset it.

## Pinging from a job

- Give each job its own header file, as the [quick start](../README.md#quick-start) shows, readable only by the account that runs the job. `curl -H @file` needs curl 7.55 or later.
- A job that runs directly on knell's host, outside a container, can use `127.0.0.1:9190`.
- In a bash script, `set -o pipefail` beside `set -e` stops the script when a command inside a pipe fails. A job that fails sends no ping, and knell never learns why.
- Let the ping be tried again for some minutes, with `--retry` in curl. A job that pings once a day, just while knell restarts, is reported missing otherwise, and knell cannot tell that from a job that failed. With curl 7.71 or later, `--retry-all-errors` in place of `--retry-connrefused` also covers a host that is still starting. It retries a wrong token too, so the first check takes four minutes to fail.

## Secret files

`DISCORD_WEBHOOK_URL_FILE` and `BEAT_TOKENS_FILE` read the same values from a file, such as [a Docker secret](https://github.com/cplieger/docs/blob/main/docs/hardening.md#secrets-in-files) under `/run/secrets/`.

- A value is blank when it is empty or when every character in it has the Unicode `White_Space` or `Default_Ignorable_Code_Point` property, such as a space, a tab, a line ending, a zero-width space or U+3164 HANGUL FILLER. A blank value stops startup on either channel.
- A `_FILE` variable that is set but empty or only white space, names a missing or unreadable file, or names a blank file stops startup. Only an unset `_FILE` falls back to the plain variable.
- The user the container runs as must be able to read the file. That is the one `user:` names, or 65534 without it.
- The path must be clean, with no `..` segment, no doubled `/` and no trailing `/`.
- The file holds at most 1 MiB. At most one trailing line ending, LF or CRLF, is removed.
- When both the `_FILE` variable and the plain variable are set, even to an empty value, the file wins, and knell logs `envx.secret.key_ignored` at `warn` naming the plain variable to unset, even when the file then stops startup.
- With the `_FILE` variable unset, a blank plain variable stops startup with an error saying it is blank. The error saying it is required means both the plain variable and its `_FILE` variable are unset.
- The webhook checks and the token parsing run only after a successful read of a value that is not blank. A value made only of characters such as U+0600 ARABIC NUMBER SIGN is not blank. As a webhook URL, nothing is left of it after the trim, so startup stops. As `BEAT_TOKENS`, its line is dropped, so knell starts with no token and refuses every ping.

## Node name

`NODE_NAME` names this instance in every notice. It defaults to the container hostname, or `unknown` when the hostname is blank. It holds at most 256 bytes, because it prefixes every notice and Discord caps a message at 2000 characters.

## Listen addresses

knell opens two listeners, so the port you publish for pings never serves `/metrics`.

- `LISTEN_ADDR` is the `host:port` of the pings, `:9190` by default.
- `OPS_LISTEN_ADDR` is the `host:port` of `/healthz`, `/readyz` and `/metrics`, `:9191` by default. The built-in `knell health` check asks this one.
- Spaces, control characters and format characters such as a zero-width space are removed from both ends of a value. An unset value, or one with nothing left, uses the default.
- The two must use different ports. `OPS_LISTEN_ADDR` on `LISTEN_ADDR`'s port stops startup, so if your `LISTEN_ADDR` is `:9191`, set `OPS_LISTEN_ADDR` to another port.
- A port another process holds stops startup, with the error naming the setting.

## Host allowlist

`ALLOWED_HOSTS` is a comma-separated list of exact `Host` names to serve, such as `knell.internal,192.0.2.10`. Each entry is a bare hostname or IP with an optional port, with no scheme, path or CIDR.

- Unset, port `9190` answers a ping whose `Host` is an IP address or `localhost`, such as `192.0.2.10:9190` or `localhost:9190`, and port `9191` answers only knell's own requests. A job on the Docker host can ping `localhost:9190` with no entry.
- Set, port `9190` also answers the names it lists, and port `9191` answers the names and addresses it lists. Any other `Host` is refused with `403 host_not_allowed`. This is what blocks DNS rebinding from a browser inside your network.
- Port `9191` serves `/healthz`, `/readyz` and `/metrics`, and answers an IP address only when the list holds it. List every name and address your probes and your Prometheus scraper use, such as the compose service name `knell`.
- knell's own requests are always served. Those are a request from loopback to a loopback `Host`, and one from the address a listener binds to that same address as `Host`.
- An entry no `Host` could ever match, such as one with a scheme, a path or a CIDR, is dropped. The other entries still apply. knell starts and logs one `ALLOWED_HOSTS entries ignored` warning, which names the positions of the first four dropped entries, never their text, and counts them all in `ignored_count`. A ping sent to the name that entry meant is refused until you fix it, unless that name is an IP address or `localhost`. A list whose every entry is dropped acts as an unset one.
- The built-in `knell health` check is one of those requests when the host in `OPS_LISTEN_ADDR` is empty, `0.0.0.0`, `::`, `localhost` or an IP address without a zone. When `OPS_LISTEN_ADDR` names any other host, such as `knell.lan:9191`, the check sends that name as `Host`, so list it in `ALLOWED_HOSTS`.

## Trusted proxies

`TRUSTED_PROXIES` lists the reverse proxies in front of knell as comma-separated IP addresses, one per proxy, such as `192.0.2.7,198.51.100.5`. For those addresses knell believes the `X-Forwarded-For` header, so the `client_ip` on each access log line names the real sender.

- Unset, knell honors no forwarded header and `client_ip` is the connecting address.
- Set it when a TLS proxy sits in front. Otherwise every access line names the proxy instead of an address you can block, and every client behind the proxy shares one failure limit. The first time a ping with a configured token comes through a proxy it does not trust, and the forwarded header names a public address, knell logs a warning. Check that the `peer` it names is your proxy before you trust it.
- List exactly those hops, each by its own address.
- A malformed entry, or one naming a subnet such as `192.0.2.0/24`, is logged and dropped, and startup goes on.

## The state folder

knell keeps its memory in the file `state.json` in the folder `/data`. Mount a folder of the host there that belongs to the user the container runs as: the one `user:` names, or 65534 without it. `mkdir -p -m 700 data && sudo chown 1000:1000 data` prepares it for the shipped compose file, also when Docker has created it already. `state.restored` in the log says that knell uses it. Use a folder on a local disk: knell reads it before it opens its ports, so a network share that hangs would keep it from starting. One folder serves one knell.

| At the start knell finds | It does |
| --- | --- |
| No `/data` | Runs without a memory and logs `state.folder.absent` once |
| An empty folder | Begins a new memory |
| A file it cannot read as its own form | Renames it to `state.json.broken`, logs `state.file.broken` and begins a new memory |
| A folder or file of another user, a link in place of the file, a file from a newer knell or over 1 MiB, or a second knell on the folder | Changes nothing there, logs `state.folder.unusable` with the reason, and runs without a memory |

knell always starts and always watches, whatever it finds. When other users can reach the folder, knell logs one `state.folder.reach_wide` warning with who can.

`state.json` holds the ids of your beats, dates and lengths, and no token and no webhook URL. To make knell forget everything, stop it and delete the file. A beat you take out of `BEATS` is forgotten at the next start.

A deadline you change counts for the silence so far. When the new deadline is longer, an outage nobody was told of ends without a notice, and one you were told of is told again once the new deadline passes.

## Log level

`LOG_LEVEL` is `debug`, `info`, `warn` or `error`, and `info` by default. An unknown value falls back to `info` with a warning. Keep `info` if you load the `KnellNoticeLostForGood` alert rule, because the lines it reads sit at `info` and `warn`. [What the alerts mean](alerts.md#knellnoticelostforgood) describes that rule.

## Startup summary

After the settings pass, knell logs one `watching beat` line per beat and one `configuration loaded` line. That line carries `beats`, `node`, `webhook` and `beat_tokens` as `env` or `file`, and the `beat_token_entries` count. It also carries `allowed_hosts` as `allowlist(N)`, the `trusted_proxies` count, `log_level` and `missing_repeat` as a Go duration, `0s` when unset. `N` counts the `ALLOWED_HOSTS` entries knell kept. It never carries a credential. A misspelled `ALLOWED_HOSTS` looks the same as an unset one, `allowed_hosts=allowlist(0)`, so check that field after you set it. While `ALLOWED_HOSTS` lists no host, knell also logs a warning at startup.

## What stops startup

knell refuses to start rather than run with a setting it cannot honor. A dead man's switch running with the wrong configuration is worse than one that does not start. These stop it:

- a `BEATS` entry that is not `id:deadline` with a valid id and a deadline of at least `30s`,
- a duplicate `BEATS` id, or more than 64 beats,
- no webhook URL to read: `DISCORD_WEBHOOK_URL_FILE` unset and `DISCORD_WEBHOOK_URL` unset or blank,
- a webhook URL that breaks a rule of [Webhook URL](#webhook-url) once its ends are trimmed,
- a `MISSING_REPEAT` that is not a Go duration, is negative, or is above `0` and below `10m`,
- a `NODE_NAME` over 256 bytes,
- an `HTTP_PROXY` or `HTTPS_PROXY`, or its lowercase form, that is not an `http://`, `https://`, `socks5://` or `socks5h://` address,
- a proxy address with an invalid host or port, a login its scheme cannot carry, a path other than `/`, a query or a fragment,
- no `BEAT_TOKENS` to read: `BEAT_TOKENS_FILE` unset and `BEAT_TOKENS` unset or blank,
- a `_FILE` variable that is set but unusable,
- an `OPS_LISTEN_ADDR` on `LISTEN_ADDR`'s port,
- a listen address it cannot bind.

Each one logs `knell exited with error` with an `error` field naming the setting and the fix.

A stop, such as `docker stop` or Ctrl-C, that arrives before knell has bound both of its ports ends the start as a shutdown instead, even when a step fails in the same instant. knell exits 0 and logs `server.startup.stopped` at the `info` level. A setting that is still wrong stops the next start.
