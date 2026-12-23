# knell

[![Image Size](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/cplieger/knell/badges/size.json)](https://github.com/cplieger/knell/pkgs/container/knell) [![Platforms](https://img.shields.io/badge/platforms-amd64%20%7C%20arm64-blue)](https://github.com/cplieger/knell/pkgs/container/knell) [![base: scratch](https://img.shields.io/badge/base-scratch-000000)](https://github.com/cplieger/knell/blob/main/Dockerfile) [![Mutation](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/cplieger/knell/badges/mutation.json)](https://github.com/cplieger/knell/issues?q=label%3Agremlins-tracker) [![SBOM](https://img.shields.io/badge/SBOM-SPDX-1D4ED8)](https://github.com/cplieger/knell/releases)

<!-- hub-overview BEGIN -->
knell sends you a Discord message when a cron job, backup script or alerting pipeline stops checking in. Each job pings knell over HTTP. knell never runs the jobs.

![The bundled Grafana dashboard's Overview tab showing two beats fresh with none past their deadline, the pings accepted and outages in 7 days, and a table of each beat with its state, last ping, deadline and time left](docs/images/header.png)

## What it does

knell tells you when a scheduled job stops running:

- Posts to Discord when a job misses its deadline, and again when it checks in.
- Can repeat that post while the job stays silent.
- Reports a job that never checks in at all, one deadline after knell starts.
- Reports an outage that ended while Discord was down, once Discord answers again.
- Publishes each job's state as Prometheus metrics.

Each watched job is a beat. Its deadline is the longest silence allowed between two pings.

## Who it is for

knell is built for a home lab that gets its alerts in Discord and wants a small watchdog with no database or web page. It sends only to a Discord webhook or a relay that accepts Discord's message format. It keeps its state in memory, so a restart starts every deadline over.

You need a Discord webhook, a Docker host and jobs that can send an HTTP POST. Keep its ports on a network you trust.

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

    environment:
      BEATS: "cron-backup:26h,pipeline-watchdog:20m"  # one id:deadline pair per job you watch
      DISCORD_WEBHOOK_URL: "https://discord.com/"  # replace with your full Discord webhook URL, or knell refuses to start
      BEAT_TOKENS: |  # one <beat>:<token> line per job, each token from "openssl rand -hex 16"; knell drops a line it cannot use, such as a placeholder, and logs its number
        cron-backup:CHANGEME
        pipeline-watchdog:CHANGEME-TOO
      NODE_NAME: "server-1"  # names this instance in every notice

    ports:
      # Pings. Publish this port only to a network you trust, see README "Security".
      # /healthz, /readyz and /metrics stay unpublished on 9191: a scraper on this network reaches knell:9191.
      - "9190:9190"
```

1. In Discord, open Server Settings, then Integrations, and create a webhook for the channel that should get the notices.
2. Copy the webhook URL.
3. Run `openssl rand -hex 16` once per job.
4. Save the file above as `compose.yaml`. Put the webhook URL in `DISCORD_WEBHOOK_URL`, one `id:deadline` pair per job in `BEATS`, and one `id:token` line per job in `BEAT_TOKENS`.
5. Run `docker compose up -d`.
6. As the account that runs the job, save the header line `Authorization: Bearer <token>`, with that job's own token, in a file only that account can read, one file per job. Create the file empty and private first, for example with `install -m 600 /dev/null /path/to/cron-backup.header`, then write the line in it with an editor. curl reads the header from the file (curl 7.55 or later), so the token stays out of the job's command line and the process list.
7. End each job with the ping, run only when the job succeeded, and put the beat's id in the URL and the file's full path after `-H @`. On a one-line cron job, join it with `&&`. In a script, stop at any earlier failure, for example with `set -e` and, in bash, `set -o pipefail`. A job that fails sends no ping, and knell never learns why:

```sh
backup-command && curl -fsS -X POST -H @/path/to/cron-backup.header http://192.0.2.10:9190/api/beats/cron-backup/ping
```

Replace `192.0.2.10` with the address of the host that runs knell, as other devices on your network reach it. A job that runs directly on that host, outside a container, can use `127.0.0.1:9190`. Then run the `curl` part once from the job's account and environment to check it: it prints nothing and exits `0`.

Run `docker logs knell`. You should see a `configuration loaded` line and then `listening`. If it shows `knell exited with error` instead, its `error` field names the setting to fix, usually a placeholder you have not replaced yet.

When a beat goes quiet past its deadline, the channel gets a message naming the beat, how long it has been silent, when the silence began and which knell instance saw it. When the beat pings again, a recovered message follows.

## Configuration reference

knell reads its settings from environment variables when it starts and never reloads them. An invalid value stops it at startup with an error naming the setting. The exceptions are `LOG_LEVEL`, which falls back to `info`, and `BEAT_TOKENS`, `TRUSTED_PROXIES` and `ALLOWED_HOSTS`, which log and drop a malformed line or entry. A required setting stops startup when its value is blank. A set `_FILE` form replaces the plain variable. A `BEAT_TOKENS` value that is not blank but has no usable line still starts knell, which then refuses every ping. [Configuration](docs/configuration.md) has the full rules for each setting.

| Variable | Description | Default |
| --- | --- | --- |
| `BEATS` | Comma-separated `id:deadline` list, such as `api:20m,backup:26h`. Deadlines are at least `30s`, at most 64 beats | required |
| `DISCORD_WEBHOOK_URL` | The `https` webhook URL notices are posted to. `DISCORD_WEBHOOK_URL_FILE` reads it from a secret file instead | required |
| `BEAT_TOKENS` | One `<beats>:<token>` line per token, such as `backup+offsite:<token>`. A token pings only the beats its line names. `BEAT_TOKENS_FILE` reads a secret file | required |
| `NODE_NAME` | Names this instance in every notice, at most 256 bytes | container hostname |
| `LISTEN_ADDR` | TCP listen address of the pings, `host:port` | `:9190` |
| `OPS_LISTEN_ADDR` | TCP listen address of `/healthz`, `/readyz` and `/metrics`, `host:port`. It must use another port than `LISTEN_ADDR` | `:9191` |
| `ALLOWED_HOSTS` | Comma-separated exact-match `Host` names or IPs to serve. Unset, port `9190` answers only pings sent to an IP address or `localhost` and knell's own, and port `9191` only knell's own | _(unset)_ |
| `TRUSTED_PROXIES` | Comma-separated IP addresses, one per reverse proxy, whose `X-Forwarded-For` names the real sender | _(unset)_ |
| `MISSING_REPEAT` | Repeats a beat's missing notice at this interval while it stays missing, such as `6h`. At least `10m`. `0` sends one notice per outage | `0` |
| `LOG_LEVEL` | `debug`, `info`, `warn` or `error`. An unknown value falls back to `info` | `info` |
| `HTTP_PROXY` | Checked at start like `HTTPS_PROXY`. knell sends nothing over `http`, so it routes nothing. `http_proxy` wins when both are set | _(unset)_ |
| `HTTPS_PROXY` | Proxy for the notices sent to the `https` webhook, such as `http://proxy.example:3128`. `https_proxy` wins when both are set | _(unset)_ |
| `NO_PROXY` | Comma-separated hosts, domains or IP ranges reached without the proxy. `no_proxy` wins when both are set | _(unset)_ |

| Port | Description |
| --- | --- |
| `9190` | Pings on `POST /api/beats/<id>/ping`, and the API's own description: its OpenAPI document on `/api/openapi.json`, its reference page on `/api/reference` and its RFC 9727 catalog on `/.well-known/api-catalog`, with no token. `LISTEN_ADDR` moves it |
| `9191` | `/healthz`, `/readyz` and the Prometheus metrics on `/metrics`, with no token. Publish it only to your monitoring network. `OPS_LISTEN_ADDR` moves it |

knell needs no volume.

## Security

knell serves plain HTTP, so a beat's token crosses the network in cleartext on every ping, and anything that reads one ping can replay it. Put a [TLS reverse proxy](https://github.com/cplieger/docs/blob/main/docs/reverse-proxy.md) in front, or keep pings on a network you trust to the same standard. To reach knell from the internet, follow [Reaching knell from the internet](docs/hardening.md#reaching-knell-from-the-internet).

A token pings only the beats its `BEAT_TOKENS` line names, so a leaked one keeps only those beats looking alive. `/healthz`, `/readyz` and `/metrics` answer on port `9191` with no token. `/metrics` lists every beat with its last ping, so publish `9191` to your monitoring network only. Set `ALLOWED_HOSTS` to the names you use to reach knell.

The image runs as the non-root user 65534 on `scratch`, and the webhook URL never appears in a log line or an error. [Security](docs/hardening.md) covers reverse proxies, `ALLOWED_HOSTS` and the hardened compose profile.

## Troubleshooting

Every 30 seconds the image runs `knell health`, which asks `/healthz` inside the container. Unhealthy means knell is shutting down, is not answering, or has a watch loop that stopped, and while it answers `503`, a `GET` on `/healthz` lists the `reasons`. A restarting container has exited, and `docker logs knell` shows why. Docker health alerts nobody. [Knowing the app is alive](docs/monitoring.md#knowing-the-app-is-alive) says what each answer means and how to hear that knell stopped.

- A `401` means no kept `BEAT_TOKENS` line holds the token, or the sender's header is not one `Authorization: Bearer <token>` line, so check the `BEAT_TOKENS lines dropped` warning and the sender's header.
- A `403` with `beat_not_allowed` means the token's line does not name that beat, and `host_not_allowed` that the sender's name is missing from `ALLOWED_HOSTS`.
- A `400` with `non_canonical_path` means a repeated slash, a `.` or `..` segment, a `\` written plain or percent-encoded, or a percent-encoded `/` inside a segment in the URL, and `idempotency_key_unsupported` an `Idempotency-Key` header, which knell refuses. A `404` with `unknown_beat` means an id not in `BEATS`, and `not_found` a URL that is not `/api/beats/<id>/ping`, such as the `/beat/<id>` of knell 4.0 and earlier.
- A `405` means the sender did not use `POST`.
- A `409` means the sender added a `Wire-Version` or `Account-Expect` header, which knell refuses.
- A `429` with `too_many_token_failures` means knell is throttling the sender's address. A valid ping is still recorded, within its token's request rate, and [What the alerts mean](docs/alerts.md#knellpingsthrottled) lists the causes. `rate_limited` means one token sent more than 600 pings at once, or more than 10 a second after that.
- A down beat that never alerts can mean knell keeps restarting, since each start gives every beat a full deadline.
- While Discord is down, knell retries a missing notice at each sweep, about every 15 seconds, while the beat stays missing.
- `knell exited with error` naming a proxy variable means a malformed address, as [Outbound proxy](docs/configuration.md#outbound-proxy) explains.

## Monitoring

knell publishes Prometheus metrics on `/metrics`, on port `9191`, and writes logfmt logs, one `key=value` line per event, to standard error. Ten alert rules that watch knell ship in [`alerts/`](alerts/), eight in `alerts/promql.yaml` and two in `alerts/logql.yaml`. Load both. The [Grafana dashboard](docs/dashboard.md), shipped as [`grafana-dashboard.json`](grafana-dashboard.json), needs Grafana 13.2 or newer. [Monitoring and alerts](docs/monitoring.md) lists the metrics and rules, and says who is told when knell itself stops.

## Documentation

- [Configuration](docs/configuration.md) lists every setting, its limits, secret files and what stops startup.
- [How knell works](docs/how-it-works.md) explains deadlines, notices, retries and every answer a ping can get.
- [API reference](docs/api-reference.md) describes every API endpoint, generated from the OpenAPI document knell serves.
- [Monitoring and alerts](docs/monitoring.md) lists the log lines, the metrics and the alert rules.
- [What the alerts mean](docs/alerts.md) explains seven alerts.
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
