# Configuration

This page lists every rule tocsin applies to its settings, for operators writing a `BEATS` list, wiring secret files or putting tocsin behind a proxy. The README's [Configuration reference](../README.md#configuration-reference) has the summary table.

tocsin reads environment variables once, at startup, and has no config file and no reload. Change a value, then recreate the container.

## Beats and deadlines

`BEATS` is a comma-separated list of `id:deadline` entries, such as `api:20m,backup:26h`.

- An id matches `[A-Za-z0-9][A-Za-z0-9_-]{0,63}`. It starts with a letter or digit, then has up to 63 letters, digits, `_` or `-`. Each id appears once.
- A deadline is a Go duration with an explicit unit, `s`, `m` or `h`, of at least `30s`. Go durations have no day unit, so use `26h` for a daily job.
- A list holds at most 64 beats.
- Whitespace around an entry and around its colon is ignored, so `api:20m, backup:26h` is the same list.
- A blank segment between commas is skipped, so a trailing comma is fine.

The deadline is the silence tocsin tolerates. A job that runs once a day with a 26h deadline gets two hours of slack before it is reported missing.

## Missing notice repeat

`MISSING_REPEAT_INTERVAL` sends a beat's missing notice again while the beat stays missing, such as `6h`. Unset, blank or `0`, tocsin sends one missing notice per outage.

- It is a Go duration with an explicit unit, of at least `10m`. A shorter interval reposts one outage faster than anyone can act on it.
- With a value that is not a duration, is negative, or is above `0` and below `10m`, tocsin starts and sends one missing notice per outage. It logs one `settings.value.refused` warning that names the setting.
- It applies to every beat in `BEATS`.
- The interval counts from the last delivered missing notice. Each repeat reports the whole silence so far.
- A repeat that fails to send is retried on the next sweep, like the first notice.
- The first ping after the outage ends the repeats and sends the recovered notice.

## Where the notices go

A service is on when one of its variables is set. Set the variables of several, and each gets every notice. tocsin keeps for each of them what it was told, so one that is down gets its notices later and holds up no other. [How many outages wait](how-it-works.md#how-many-outages-wait) has the limit.

| Service | Needed | If you want |
| --- | --- | --- |
| Discord | `NOTIFY_DISCORD_ADDRESS`, the webhook URL of the channel | `NOTIFY_DISCORD_THREAD`, the ID of a thread |
| ntfy | `NOTIFY_NTFY_TOPIC` | `NOTIFY_NTFY_ADDRESS`, your own server in place of `https://ntfy.sh`. `NOTIFY_NTFY_KEY`, an access token |
| Gotify | `NOTIFY_GOTIFY_ADDRESS`, the server. `NOTIFY_GOTIFY_KEY`, the token of an app | |
| Telegram | `NOTIFY_TELEGRAM_KEY`, the token of your bot. `NOTIFY_TELEGRAM_CHAT`, the number of the chat | `NOTIFY_TELEGRAM_TOPIC`, the topic of a group |
| Pushover | `NOTIFY_PUSHOVER_KEY`, the token of an application. `NOTIFY_PUSHOVER_USER`, your user key | |
| Slack | `NOTIFY_SLACK_ADDRESS`, the URL of an incoming webhook | |
| Mattermost | `NOTIFY_MATTERMOST_ADDRESS`, the URL of an incoming webhook | |
| Rocket.Chat | `NOTIFY_ROCKETCHAT_ADDRESS`, the URL of an incoming integration | |
| Home Assistant | `NOTIFY_HOME_ASSISTANT_ADDRESS`, the URL of an automation's webhook trigger | |
| Apprise | `NOTIFY_APPRISE_ADDRESS`, your Apprise server with `/notify/` and the name of the configuration | `NOTIFY_APPRISE_TAG`, a tag. `NOTIFY_APPRISE_KEY`, the whole `Authorization` header |
| Notifiarr | `NOTIFY_NOTIFIARR_KEY`, the key of the Passthrough integration. `NOTIFY_NOTIFIARR_CHANNEL`, the ID of the Discord channel | |
| A program of your own | `NOTIFY_GENERIC_ADDRESS`, where it takes a `POST` with JSON | `NOTIFY_GENERIC_KEY`, a key, which stands where you write `{{my.key}}` in the next ones. `NOTIFY_GENERIC_METHOD`, `NOTIFY_GENERIC_QUERY`, `NOTIFY_GENERIC_HEADERS`, `NOTIFY_GENERIC_FORMAT` and `NOTIFY_GENERIC_DATA`, the parts of the request. A query and the headers are one `name: value` in each line |

In `compose.yaml`, each variable is a line under `environment:`. This one takes a token from a [Docker secret](https://github.com/cplieger/docs/blob/main/docs/hardening.md#secrets-in-files) and sends to Discord too:

```yaml
    environment:
      NOTIFY_DISCORD_ADDRESS:  # an empty value is taken from .env
      NOTIFY_NTFY_ADDRESS: "https://ntfy.example.com"
      NOTIFY_NTFY_TOPIC: "tocsin"
      NOTIFY_NTFY_KEY_FILE: "/run/secrets/ntfy_token"
```

For Telegram, let `@BotFather` make a bot, which gives you its token. Write to your bot once. Then open `https://api.telegram.org/bot<token>/getUpdates` in a browser. The number of the chat stands there after `"chat":{"id":`.

- Every variable also has a `_FILE` form, such as `NOTIFY_NTFY_KEY_FILE`. [Secret files](#secret-files) has the rules.
- Every service but the program of your own has a `TITLE` and a `CONTENT` too, such as `NOTIFY_NTFY_TITLE`. They hold what a notice says, with [names in braces](https://github.com/cplieger/go/blob/dev/webhook/docs/templates.md#names-in-braces) for the parts tocsin fills in.
- An address is written in full, with `https://`. A user name, a `#`, a space or a character that does not show is refused. Write such a character percent-encoded if it belongs to the address.
- `http://` works for a server on your own network whose name leads to private IP addresses alone. With IPv6, a server at home often has a public one too, and then it needs `https://`. tocsin refuses `http://` at the start for Discord, Slack and any public IP address.
- For another `http://` name, tocsin looks up once where it leads, right after it has started. When that is a public IP address, it logs one `notify.service.refused` warning, and it refuses each notice as long as the name leads there. The service stays on, because the name can lead elsewhere later.
- When a notice to an `http://` address goes through your `HTTP_PROXY`, the proxy looks the name up. tocsin cannot tell where it leads then, and the notice travels unencrypted.
- A variable that begins with `NOTIFY_` and belongs to no service is ignored, and tocsin logs one `notify.variable.unknown` warning with its name.
- A service that lacks a needed variable, or has one with a wrong value, is left out. tocsin logs one `notify.service.left_out` warning with the variable and what is wrong. tocsin keeps what that service misses, up to [8 outages of each beat](how-it-works.md#how-many-outages-wait), and tells it once it works again. When no service is left, tocsin does not start.

The `services` field of the `settings.values.loaded` line names the services that are on.

To try them, run `docker exec tocsin /tocsin test`. It sends each service one notice that says it is a test, and prints which of them took it. The exit code is 0 when all did, and 1 when one did not or was left out, or when a `NOTIFY_` variable belongs to no service. The notice has the lowest level, so your phone may show it without a sound. The test reads your files and templates as they are now, and a running tocsin uses what it read at its start. Restart tocsin after you changed one.

To see a real missing notice, add a beat with a deadline of `30s` that nothing pings. The notice comes within a minute.

### A service of your own

tocsin takes the form of each service from a template, a small JSON file. Put a file of your own into the folder `webhooks` in the [state folder](#the-state-folder), such as `/data/webhooks/my-chat.json`. Its variables are then `NOTIFY_MY_CHAT_ADDRESS` and so on. The name of the file and that of a field have at most 31 characters together. [Template files](https://github.com/cplieger/go/blob/dev/webhook/docs/templates.md) describes the form.

A file with the name of a service above replaces that service's template. tocsin logs one `notify.template.refused` warning for a file it cannot use, and then that service is off. When tocsin cannot read the folder at all, it logs `notify.templates.unusable` and goes on with the templates that come with it.

## Outbound proxy

tocsin sends its notices through a proxy when `HTTPS_PROXY` or `HTTP_PROXY` is set. It reads the proxy settings once, at startup. With none set, it connects to the service directly.

- `HTTPS_PROXY` is used for a service at an `https://` address, `HTTP_PROXY` for one at an `http://` address.
- Each must be an `http://`, `https://`, `socks5://` or `socks5h://` address with a host and an optional port, such as `http://proxy.example:3128` or `socks5://proxy.example:1080`. Both SOCKS forms let the proxy resolve the service's host name. A user name and password before the host, such as `http://user:password@proxy.example:3128`, are sent to the proxy.
- `NO_PROXY` lists hosts, domains or IP ranges, separated by commas, that are reached directly. Localhost and loopback addresses are never proxied. tocsin does not check `NO_PROXY`. It skips an entry it cannot read, so that host goes through the proxy.
- The lowercase forms `http_proxy`, `https_proxy` and `no_proxy` win over the uppercase ones when both are set.
- A malformed `HTTP_PROXY` or `HTTPS_PROXY` stops startup. That covers an address without `http://`, such as `proxy.example:3128`, and a `socks4://` address. It also covers an address with a path other than `/`, a query or a fragment, and a port outside 1 to 65535. The error names the setting at fault and why it was refused, and never shows its value, because a proxy address can hold a password. Two of the refusals are easy to trip over:
  - The host must be an IP address or a name made of letters, digits, hyphens and underscores. Write an internationalized name in its `xn--` form and an IPv4 address in dotted decimal. `127.1` is refused, and so is a name whose last part is a number, such as `proxy.123`.
  - The login must fit the scheme. An `http://` or `https://` user name cannot hold a colon. A `socks5://` or `socks5h://` user name cannot be empty, and neither it nor the password may be over 255 bytes.
- When the proxy fails a delivery, the failure line says `webhook: proxy`. Check the host and the port in the setting, the login, and whether the proxy may reach the service.

  tocsin tries again after each of these. A proxy that stalls without answering reaches tocsin's 10-second limit for one attempt first, so that line names no proxy reason. The line never shows the proxy's address or login.

## Beat tokens

`TOCSIN_BEAT_TOKENS` gives each beat its own token. A sender presents it as `Authorization: Bearer <token>` on `POST /api/beats/<id>/ping`, and it is the only credential that endpoint checks. tocsin reads the file `TOCSIN_BEAT_TOKENS_FILE` names when that variable is set, and `TOCSIN_BEAT_TOKENS` otherwise. It does not start when the value it reads is [blank](#secret-files). A value that is not blank starts tocsin even when no line in it is usable, and tocsin then refuses every ping, as the drop rules below describe.

```text
cron-backup:3f9c0a1b2c3d4e5f6a7b8c9d0e1f2a3b
backup+backup-offsite:9a0b1c2d3e4f5a6b7c8d9e0f1a2b3c4d
```

- Each line is `<beats>:<token>`, where `<beats>` is one id from `BEATS`, or several joined with `+` for a sender that pings each of them. The line splits at its first colon, so write the beat ids first.
- A token pings only the beats its line names. A valid token on another beat is answered `403 beat_not_allowed`.
- Every beat in `BEATS` needs a line. tocsin logs one `settings.beat_tokens.missing` warning naming each beat that no kept line covers, and reports that beat missing at its deadline.
- Give each token its own line. Two lines may name one beat, which lets you move a job to a new token without a gap.
- A token is one or more ASCII letters, digits or `-`, `.`, `_`, `~`, `+` and `/` characters, followed by any number of `=` signs. This is the token68 form a bearer token takes in an `Authorization` header.
- A token is 16 to 512 characters long, its `=` signs included. `openssl rand -hex 16` makes a 32-character token.
- tocsin checks each token exactly as written and never trims or repairs it.
- Save a token file with LF line endings. The file reader removes at most one LF or CRLF at the end of the file. A carriage return left anywhere else stays in its token, so tocsin drops that line.

tocsin reads the lines in this order and drops each line a step refuses:

1. It skips a line that is empty or holds only ASCII spaces, tabs, carriage returns, vertical tabs or form feeds.
2. It drops a line unless the line has a colon, beat ids that are all in `BEATS`, and a token in token68 form of at least 16 characters.
3. It keeps the first 128 of the remaining lines, whatever beats they name, and drops every later line.
4. Of the lines step 3 keeps, it drops each one whose token is over 512 characters. It also drops each one whose token appears on an earlier line of that group, so a repeated token keeps only its first line.

tocsin starts with the lines it kept. It logs one `settings.beat_tokens.dropped` warning, whose `lines` field holds the first four dropped line numbers, never a token, and `dropped_count` the total. When tocsin keeps no line, it logs `settings.beat_tokens.empty`, refuses every ping and reports every beat missing at its deadline.

A dropped line grants none of the beats it names. A sender whose token tocsin kept on no line is refused like any wrong token, with `401`, or with `429` once its address is [throttled](hardening.md#failed-tokens). A repeated token that tocsin kept on its first line pings only that line's beats.

To check the token form before you start tocsin, run this command in a Linux shell on a token file with LF line endings. It prints the number of each line step 1 keeps that has no colon, or whose token breaks the token form or the length limits. It does not check the beat ids, the 128-line limit or repeated tokens.

```sh
LC_ALL=C awk '/^[ \t\r\v\f]*$/ {next} {t = substr($0, index($0, ":") + 1)} !index($0, ":") || t !~ /^[A-Za-z0-9._~+\/-]+=*$/ || length(t) < 16 || length(t) > 512 {print "check line " NR}' tokens.txt
```

In compose, write several lines as a YAML block, `TOCSIN_BEAT_TOKENS: |`. Prefer `TOCSIN_BEAT_TOKENS_FILE` with a Docker secret, so the tokens stay out of `docker inspect` output.

tocsin reads a ping's `Authorization: Bearer` header with the same token68 form, so a token outside it could never match.

The 512-character limit keeps a token inside tocsin's 8704-byte request-header limit, with room for the rest of the request. Each token68 character is one byte.

knell 3's `BEAT_TOKEN` and `BEAT_TOKEN_FILE` are no longer read. With `TOCSIN_BEAT_TOKENS_FILE` unset, `TOCSIN_BEAT_TOKENS` unset or blank, and `BEAT_TOKEN` or `BEAT_TOKEN_FILE` set, the refusal says so. When `TOCSIN_BEAT_TOKENS` or `TOCSIN_BEAT_TOKENS_FILE` supplies the tokens and `BEAT_TOKEN` or `BEAT_TOKEN_FILE` is still set, tocsin starts and warns you to unset it.

## Pinging from a job

- Give each job its own header file, as the [quick start](../README.md#quick-start) shows, readable only by the account that runs the job. `curl -H @file` needs curl 7.55 or later.
- A job that runs directly on tocsin's host, outside a container, can use `127.0.0.1:29330`.
- In a bash script, `set -o pipefail` beside `set -e` stops the script when a command inside a pipe fails. A job that fails sends no ping, and tocsin never learns why.
- Let the ping be tried again for some minutes, with `--retry` in curl. A job that pings once a day, just while tocsin restarts, is reported missing otherwise, and tocsin cannot tell that from a job that failed. With curl 7.71 or later, `--retry-all-errors` in place of `--retry-connrefused` also covers a host that is still starting. It retries a wrong token too, so the first check takes four minutes to fail.

## Secret files

`TOCSIN_BEAT_TOKENS_FILE`, `NOTIFY_DISCORD_ADDRESS_FILE` and the `_FILE` form of every `NOTIFY_` variable read the same values from a file, such as [a Docker secret](https://github.com/cplieger/docs/blob/main/docs/hardening.md#secrets-in-files) under `/run/secrets/`.

- A value is blank when it is empty or when every character in it has the Unicode `White_Space` or `Default_Ignorable_Code_Point` property, such as a space, a tab, a line ending, a zero-width space or U+3164 HANGUL FILLER. A blank value is refused on either channel.
- A `_FILE` variable that is set but empty or only white space, names a missing or unreadable file, or names a blank file is refused. Only an unset `_FILE` falls back to the plain variable.
- A refused `TOCSIN_BEAT_TOKENS` stops startup. A refused value of a service leaves that service out.
- The user the container runs as must be able to read the file. That is the one `user:` names, or 65532 without it.
- The path must be clean, with no `..` segment, no doubled `/` and no trailing `/`.
- The file holds at most 1 MiB. At most one trailing line ending, LF or CRLF, is removed.
- When both the `_FILE` variable and the plain variable are set, even to an empty value, the file wins, and tocsin logs `envx.secret.key_ignored` at `warn` naming the plain variable to unset, even when the file is then refused.
- A value made only of characters such as U+0600 ARABIC NUMBER SIGN is not blank. As `TOCSIN_BEAT_TOKENS`, its line is dropped, so tocsin starts with no token and refuses every ping.

## Node name

`NODE_NAME` names this instance in every notice. It defaults to the container hostname, or `unknown` when the hostname is blank.

## Listen addresses

tocsin opens two listeners, so the port you publish for pings never serves `/metrics`.

- `LISTEN_ADDR` is the `host:port` of the pings, `:29330` by default.
- `OPS_LISTEN_ADDR` is the `host:port` of `/healthz`, `/readyz` and `/metrics`, `:29331` by default. The built-in `tocsin health` check asks this one.
- Spaces, control characters and format characters such as a zero-width space are removed from both ends of a value. An unset value, or one with nothing left, uses the default.
- The two must use different ports. `OPS_LISTEN_ADDR` on `LISTEN_ADDR`'s port stops startup, so if your `LISTEN_ADDR` is `:29331`, set `OPS_LISTEN_ADDR` to another port.
- A port another process holds stops startup, with the error naming the setting.

## Host allowlist

Both ports answer a request that calls them by an IP address or `localhost`, such as `http://192.0.2.10:29330/api/beats/backup/ping`. A name in the URL, such as `tocsin` in `http://tocsin:29331/metrics`, has to be listed in `ALLOWED_HOSTS`, a comma-separated list such as `tocsin,tocsin.example.com`. Any other name gets `403 host_not_allowed`. This is what blocks DNS rebinding from a browser inside your network.

- List every name your jobs, your probes and your Prometheus scraper use, such as the compose service name `tocsin`. A port after a name needs no entry of its own.
- An entry no `Host` could ever match, such as one with a scheme, a path or a CIDR, is dropped, and the other entries still apply. The start logs `httpserver.ops_hosts.dropped` with their `positions`, counted from 1, and never their text.
- `OPS_LISTEN_ADDR` may name a host, such as `tocsin.lan:29331`. The built-in `tocsin health` check then calls tocsin by that name, so list it.

## Trusted proxies

`TRUSTED_PROXIES` lists the reverse proxies in front of tocsin, separated by commas. An entry is the address of a proxy, such as `192.0.2.7`, or its network, such as `172.18.0.0/16`. For those addresses tocsin believes the `X-Forwarded-For` header, so the `client_ip` on each access log line names the real sender, provided each proxy writes the address it saw into that header.

- Unset, tocsin honors no forwarded header and `client_ip` is the connecting address.
- Set it when a TLS proxy sits in front. Otherwise every access line names the proxy instead of an address you can block, and every client behind the proxy shares one failure limit. The first time a ping with a configured token comes through a proxy it does not trust, and the forwarded header names a public address, tocsin logs one `proxy.peer.untrusted` warning. Check that the `peer` it names is your proxy before you trust it.
- Every machine in a network you list can claim to be any sender. Prefer the proxy's own address where it does not change.
- A network never covers the addresses under which Docker and Podman can pass on a stranger's request, the network's gateway and the container's own. A proxy that runs on the Docker host itself can arrive from the gateway's address. List that address by itself then, and keep port `29330` off the internet, because whoever reaches the port may arrive from it too and name any sender.
- A malformed entry is dropped, and the start goes on. The log shows `settings.trusted_proxies.dropped` with its position, never its text.

## The state folder

tocsin keeps its memory in the file `state.json` in the folder `/data`. Mount a folder of the host there that belongs to the user the container runs as: the one `user:` names, or 65532 without it. `mkdir -p -m 700 data && sudo chown 1000:1000 data` prepares it for the shipped compose file, also when Docker has created it already. `state.file.restored` in the log says that tocsin uses it. Use a folder on a local disk: tocsin reads it before it opens its ports, so a network share that hangs would keep it from starting. One folder serves one tocsin.

| At the start tocsin finds | It does |
| --- | --- |
| No `/data` | Ends with an error that says which line your compose file lacks |
| An empty folder | Begins a new memory |
| A file it cannot read as its own form | Renames it to `state.json.unreadable-` and the time, logs one `state.file.unreadable` error with both names, and begins a new memory. It deletes none of these files. With five of them there, it leaves the next one where it is, logs `state.folder.unusable`, runs without a memory and shows unhealthy. Move the five away and restart tocsin |
| A folder or file of another user, a link in place of the file, or a file from a newer tocsin or over 16 MiB | Changes nothing there, logs `state.folder.unusable` with the reason, and runs without a memory. The container shows unhealthy |
| Another tocsin that runs on the folder | Ends with an error that names the folder, because both would send every notice |

Beside the first and the last case tocsin always starts and always watches, whatever it finds.

When the folder goes away or the disk fails while tocsin runs, tocsin watches on from memory and still sends every notice. It logs one `condition.state.began` error with the code `state_not_saved` and the reason, keeps trying, and logs `condition.state.ended` once it can write. After two minutes without a save the container shows unhealthy. If the folder was deleted on the host, create it again and then restart tocsin, because a running container keeps the deleted one. What tocsin knew went with the folder, so it begins a new memory then.

 When other users can reach the folder, tocsin logs one `state.folder.reach_wide` warning with who can.

`state.json` holds the ids of your beats, dates, lengths, the names of your services, and no token, key or address. To make tocsin forget everything, stop it and delete the file. A beat you take out of `BEATS` and a service you turn off are forgotten at the next start. A service you add hears at once of the beats that are missing.

A deadline you change counts for the silence so far. When the new deadline is longer, an outage nobody was told of ends without a notice, and one you were told of is told again once the new deadline passes.

## Log level and form

`LOG_LEVEL` is `debug`, `info`, `warn` or `error`, and `info` by default. An unknown value falls back to `info` with a warning. Keep `info` if you load the `TocsinNoticeLostForGood` alert rule, because the lines it reads sit at `info` and `warn`. [Monitoring and alerts](monitoring.md#tocsinnoticelostforgood) describes that rule.

`LOG_FORMAT` is `json` or `text`, and `json` by default: each line is one JSON object. `text` writes the same fields as `key=value`, which is easier to read by eye. An unknown value falls back to `json` with a warning. Times are in UTC in both forms. [Logs](monitoring.md#logs) lists the lines.

## Startup summary

The first line of each start, `lifecycle.app.started`, names the version. `docker exec tocsin /tocsin version` prints it too.

After the settings pass, tocsin logs one `watch.beat.loaded` line per beat and one `settings.values.loaded` line. That line carries `beats`, `node`, the names of the `services`, `beat_tokens` as `env` or `file`, and the `beat_token_entries` count. It also carries `allowed_hosts` as `allowlist(N)`, the `trusted_proxies` count, `log_level` and `missing_repeat` as a Go duration, `0s` when unset. `N` counts the `ALLOWED_HOSTS` entries tocsin kept. It never carries a credential. A misspelled `ALLOWED_HOSTS` looks the same as an unset one, `allowlist(0)` in `allowed_hosts`, so check that field after you set it.

## Commands

`docker exec tocsin /tocsin help` prints every command in one line each: `health`, `help`, `test` and `version`. Without a command, tocsin watches, which is what the container does. An unknown command ends with exit code 2 and the same list.

## What stops startup

tocsin does not start when it could not do its work with the settings it has. A dead man's switch that watches the wrong beats, or reaches nobody, is worse than one that does not start. These stop it:

- a `BEATS` entry that is not `id:deadline` with a valid id and a deadline of at least `30s`,
- a duplicate `BEATS` id, or more than 64 beats,
- no service that works: none is set, or each one that is set was [left out](#where-the-notices-go),
- an `HTTP_PROXY` or `HTTPS_PROXY`, or its lowercase form, that is not an `http://`, `https://`, `socks5://` or `socks5h://` address,
- a proxy address with an invalid host or port, a login its scheme cannot carry, a path other than `/`, a query or a fragment,
- no `TOCSIN_BEAT_TOKENS` to read: `TOCSIN_BEAT_TOKENS_FILE` unset and `TOCSIN_BEAT_TOKENS` unset or blank,
- a `TOCSIN_BEAT_TOKENS_FILE` that is set but unusable,
- an `OPS_LISTEN_ADDR` on `LISTEN_ADDR`'s port,
- a listen address it cannot bind,
- nothing mounted at `/data`, the [state folder](#the-state-folder),
- another tocsin that runs on the same state folder.

tocsin logs one `app.start.failed` line, and its `error` field names every wrong setting with its fix. Of two wrong proxy settings, it names one at a time. For a service, the warning above it does. It names a missing folder beside them. A second tocsin on the folder and an address it cannot listen on show once all that is right.

A stop, such as `docker stop` or Ctrl-C, that arrives before tocsin has bound both of its ports ends the start as a shutdown instead, even when a step fails in the same instant. tocsin exits 0 and logs `app.start.cancelled` at the `info` level. A setting that is still wrong stops the next start.
