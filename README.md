# knell

[![Image Size](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/cplieger/knell/badges/size.json)](https://github.com/cplieger/knell/pkgs/container/knell) [![Platforms](https://img.shields.io/badge/platforms-amd64%20%7C%20arm64-blue)](https://github.com/cplieger/knell/pkgs/container/knell) [![base: scratch](https://img.shields.io/badge/base-scratch-000000)](https://github.com/cplieger/knell/blob/main/Dockerfile) [![Mutation](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/cplieger/knell/badges/mutation.json)](https://github.com/cplieger/knell/issues?q=label%3Agremlins-tracker) [![SBOM](https://img.shields.io/badge/SBOM-SPDX-1D4ED8)](https://github.com/cplieger/knell/releases)

<!-- hub-overview BEGIN -->
knell sends you a message when a cron job, backup script or alerting pipeline stops checking in. Each job pings knell over HTTP. knell never runs the jobs.

![The bundled Grafana dashboard's Overview tab showing two beats fresh with none past their deadline, the pings accepted and outages in 7 days, and a table of each beat with its state, last ping, deadline and time left](docs/images/header.png)

## What it does

knell tells you when a scheduled job stops running:

- Tells you when a job misses its deadline, and again when it checks in, on your phone or in your chat.
- Can repeat that notice while the job stays silent.
- Reports a job that never checks in at all.
- Keeps each notice until the service has taken it, also over a restart.
- Sends to one service or to several at once, and one that is down holds up no other.
- Publishes each job's state as Prometheus metrics.

Each watched job is a beat. Its deadline is the longest silence allowed between two pings.

## Who it is for

knell is built for a home lab that wants a small watchdog with no database or web page. It sends to Discord, Notifiarr, ntfy, Gotify, Telegram, Pushover, Slack, Mattermost, Rocket.Chat, Apprise, Home Assistant, or a program of your own that takes a web request. It remembers everything in one small file.

You need one of these services, a Docker host and jobs that can send an HTTP POST. Keep its ports on a network you trust.

Two projects suit a different setup:

- Consider [Healthchecks](https://github.com/healthchecks/healthchecks) if you want a web dashboard, cron schedules and 25+ integrations.
- Consider [Uptime Kuma](https://github.com/louislam/uptime-kuma) if you want status pages and active HTTP, DNS and ping checks.

knell is free software under the GPL-3.0-or-later license.
<!-- hub-overview END -->

## Quick start

The image is on GitHub Container Registry and on Docker Hub as `cplieger/knell`, for `amd64` and `arm64`. This is the [`compose.yaml`](compose.yaml) in this repository.

```yaml
services:
  knell:
    image: ghcr.io/cplieger/knell:latest
    container_name: knell
    restart: unless-stopped
    # Create ./data and run "sudo chown 1000:1000 data" before the first start, or knell forgets
    # everything at a restart. If .env sets PUID and PGID, use those numbers.
    user: "${PUID:-1000}:${PGID:-1000}"

    environment:
      BEATS: "cron-backup:26h,pipeline-watchdog:20m"  # one id:deadline pair per job you watch
      DISCORD_WEBHOOK_URL:  # from .env, the webhook URL of your channel. ntfy, Telegram and others: see README "Where the notices go"
      BEAT_TOKENS: |  # one <beat>:<token> line per job, each token from "openssl rand -hex 16"; knell drops a line it cannot use, such as a placeholder, and logs its number
        cron-backup:CHANGEME
        pipeline-watchdog:CHANGEME-TOO
      NODE_NAME: "server-1"  # names this instance in every notice

    ports:
      # Pings. Publish this port only to a network you trust, see README "Security".
      # /healthz, /readyz and /metrics stay unpublished on 9191: a scraper on this network reaches knell:9191.
      - "9190:9190"

    volumes:
      - "./data:/data"  # what knell remembers over a restart
```

1. In Discord, open Server Settings, then Integrations, and create a webhook for the channel that should get the notices. For another service, take its variables from [Where the notices go](docs/configuration.md#where-the-notices-go) in place of `DISCORD_WEBHOOK_URL`.
2. Copy the webhook URL.
3. Run `openssl rand -hex 16` once per job.
4. Save the file above as `compose.yaml`. Write the line `DISCORD_WEBHOOK_URL=` with the webhook URL behind it into a file named `.env` beside it. Put one `id:deadline` pair per job in `BEATS`, and one `id:token` line per job in `BEAT_TOKENS`.
5. Create the folder for knell's memory with `mkdir -p -m 700 data && sudo chown 1000:1000 data`, then run `docker compose up -d`.
6. As the account that runs the job, create a private file with `install -m 600 /dev/null /path/to/cron-backup.header`. With an editor, write the line `Authorization: Bearer <token>` in it, with that job's own token. curl reads the header from the file, so the token stays out of the process list.
7. End each job with the ping, and run it only when the job succeeded. On a one-line cron job, join it with `&&`. In a script, stop at any earlier failure, for example with `set -e`:

```sh
backup-command && curl -fsS --retry 8 --retry-connrefused -X POST -H @/path/to/cron-backup.header http://192.0.2.10:9190/api/beats/cron-backup/ping
```

Replace `192.0.2.10` with the address of the host that runs knell. Then run the `curl` part once from the job's account to check it. It prints nothing and exits `0`.

`--retry 8 --retry-connrefused` makes curl try for about four minutes. Without it, a job that pings while knell restarts is reported missing although it ran.

Run `docker logs knell`. You should see a `configuration loaded` line and then `listening`. If it shows `knell exited with error` instead, its `error` field or a warning above it names the setting to fix.

When a beat goes quiet past its deadline, you get a message naming the beat, how long it has been silent, when the silence began and which knell instance saw it. When the beat pings again, a recovered message follows.

## Configuration reference

knell reads its settings from environment variables when it starts. An invalid value stops it with an error naming the setting. A service with a wrong value is left out with a warning, as long as another one is left. `LOG_LEVEL` falls back to `info` instead, and `BEAT_TOKENS`, `TRUSTED_PROXIES` and `ALLOWED_HOSTS` drop a malformed line or entry and log it. [Configuration](docs/configuration.md) has the full rules for each setting.

| Variable | Description | Default |
| --- | --- | --- |
| `BEATS` | Comma-separated `id:deadline` list, such as `api:20m,backup:26h`. Deadlines are at least `30s`, at most 64 beats | required |
| `DISCORD_WEBHOOK_URL` | The webhook URL of a Discord channel. `DISCORD_WEBHOOK_URL_FILE` reads it from a secret file instead | one service is required |
| `NOTIFY_<SERVICE>_<FIELD>` | Every other service, such as `NOTIFY_NTFY_TOPIC`. [Where the notices go](docs/configuration.md#where-the-notices-go) lists them. Each has a `_FILE` form too | one service is required |
| `BEAT_TOKENS` | One `<beats>:<token>` line per token, such as `backup+offsite:<token>`. A token pings only the beats its line names. `BEAT_TOKENS_FILE` reads a secret file | required |
| `NODE_NAME` | Names this instance in every notice | container hostname |
| `LISTEN_ADDR` | TCP listen address of the pings, `host:port` | `:9190` |
| `OPS_LISTEN_ADDR` | TCP listen address of `/healthz`, `/readyz` and `/metrics`, `host:port`. It must use another port than `LISTEN_ADDR` | `:9191` |
| `ALLOWED_HOSTS` | Comma-separated exact-match `Host` names or IPs to serve. Unset, port `9190` answers only pings sent to an IP address or `localhost` and knell's own, and port `9191` only knell's own | _(unset)_ |
| `TRUSTED_PROXIES` | Comma-separated IP addresses, one per reverse proxy, whose `X-Forwarded-For` names the real sender | _(unset)_ |
| `MISSING_REPEAT` | Repeats a beat's missing notice at this interval while it stays missing, such as `6h`. At least `10m`. `0` sends one notice per outage | `0` |
| `LOG_LEVEL` | `debug`, `info`, `warn` or `error`. An unknown value falls back to `info` | `info` |
| `HTTP_PROXY` | Proxy for a service you reach over `http://`. `http_proxy` wins when both are set | _(unset)_ |
| `HTTPS_PROXY` | Proxy for a service you reach over `https://`, such as `http://proxy.example:3128`. `https_proxy` wins when both are set | _(unset)_ |
| `NO_PROXY` | Comma-separated hosts, domains or IP ranges reached without the proxy. `no_proxy` wins when both are set | _(unset)_ |

| Port | Description |
| --- | --- |
| `9190` | Pings on `POST /api/beats/<id>/ping`, and the API's own description: its OpenAPI document on `/api/openapi.json`, its reference page on `/api/reference` and its RFC 9727 catalog on `/.well-known/api-catalog`, with no token. `LISTEN_ADDR` moves it |
| `9191` | `/healthz`, `/readyz` and the Prometheus metrics on `/metrics`, with no token. Publish it only to your monitoring network. `OPS_LISTEN_ADDR` moves it |

| Mount | Description |
| --- | --- |
| `/data` | knell's memory, the file `state.json`, and your own [templates](docs/configuration.md#a-service-of-your-own) in the folder `webhooks`. The container's user must own the folder. Without a mount knell runs all the same and forgets everything at a restart. [The state folder](docs/configuration.md#the-state-folder) has the details |

## Security

knell serves plain HTTP, so a beat's token crosses the network in cleartext on every ping, and anything that reads one ping can replay it. Put a [TLS reverse proxy](https://github.com/cplieger/docs/blob/main/docs/reverse-proxy.md) in front, or keep pings on a network you trust to the same standard. To reach knell from the internet, follow [Reaching knell from the internet](docs/hardening.md#reaching-knell-from-the-internet).

A token pings only the beats its `BEAT_TOKENS` line names, so a leaked one keeps only those beats looking alive. `/healthz`, `/readyz` and `/metrics` answer on port `9191` with no token. `/metrics` lists every beat with its last ping, so publish `9191` to your monitoring network only. Set `ALLOWED_HOSTS` to the names you use to reach knell.

The image runs as the non-root user 65534 on `scratch`, unless `user:` names another one, and no key of yours appears in a log line or an error. Of an address they show the server alone. [Security](docs/hardening.md) covers reverse proxies, `ALLOWED_HOSTS` and the hardened compose profile.

## Troubleshooting

Every 30 seconds the image runs `knell health`, which asks `/healthz` inside the container. Unhealthy means knell is shutting down, is not answering, or has a watch loop that stopped, and while it answers `503`, a `GET` on `/healthz` lists the `reasons`. A restarting container has exited, and `docker logs knell` shows why. Docker health alerts nobody. [Knowing the app is alive](docs/monitoring.md#knowing-the-app-is-alive) says what each answer means and how to hear that knell stopped.

- A ping gets an error answer. [Answers a ping can get](docs/how-it-works.md#answers-a-ping-can-get) lists each code. The commonest are `401`, a token that is in no usable `BEAT_TOKENS` line, `403`, a token whose line does not name the beat or a `Host` missing from `ALLOWED_HOSTS`, and `404`, an id that is not in `BEATS`.
- A ping gets `429`. knell throttles the sender's address after wrong tokens, and still records a valid ping. [What the alerts mean](docs/alerts.md#knellpingsthrottled) lists the causes.
- A down beat that never alerts can mean that knell keeps restarting without a state folder, since each start then gives every beat a full deadline.
- `state.folder.unusable` in the log means that knell cannot use `/data` and forgets everything at a restart. [The state folder](docs/configuration.md#the-state-folder) lists the causes.
- While a service is down, knell tries again about every 15 seconds until it has taken each notice. [When a notice fails](docs/how-it-works.md#when-a-notice-fails) lists what the log line can say.
- `notify.variable.unknown` in the log names a variable that no service has, usually a typing mistake.
- `knell exited with error` naming a proxy variable means a malformed address, as [Outbound proxy](docs/configuration.md#outbound-proxy) explains.

## Monitoring

knell publishes Prometheus metrics on `/metrics`, on port `9191`, and writes logfmt logs, one `key=value` line per event, to standard error. Eleven alert rules that watch knell ship in [`alerts/`](alerts/), nine in `alerts/promql.yaml` and two in `alerts/logql.yaml`. Load both. The [Grafana dashboard](docs/dashboard.md), shipped as [`grafana-dashboard.json`](grafana-dashboard.json), needs Grafana 13.2 or newer. [Monitoring and alerts](docs/monitoring.md) lists the metrics and rules, and says who is told when knell itself stops.

## Documentation

- [Configuration](docs/configuration.md) lists every setting, its limits, secret files and what stops startup.
- [How knell works](docs/how-it-works.md) explains deadlines, notices, retries and every answer a ping can get.
- [API reference](docs/api-reference.md) describes every API endpoint, generated from the OpenAPI document knell serves.
- [Monitoring and alerts](docs/monitoring.md) lists the log lines, the metrics and the alert rules.
- [What the alerts mean](docs/alerts.md) explains eight alerts.
- [The Grafana dashboard](docs/dashboard.md) describes each tab and how to update it.
- [Watching your alert pipeline](docs/alert-pipeline.md) makes knell tell you when Alertmanager goes quiet.
- [Security](docs/hardening.md) covers exposure, reverse proxies and the hardened compose profile.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md).

## Disclaimer

This project is built with care and follows security best practices, but it is intended for personal / self-hosted use. No guarantees of fitness for production environments. Use at your own risk.

This project was built with AI assistance. The human maintainer defines architecture, supervises implementation, and makes all final decisions.

## License

GPL-3.0-or-later. See [LICENSE](LICENSE). The image carries the license text of every bundled component under `/usr/share/licenses/`.
