# tocsin

**_tocsin_** /tɔk.sɛ̃/ _n. m. An alarm rung on a bell with fast, repeated strokes. From Occitan "strike the bell"._

[![Image Size](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/escarcelle/tocsin/badges/size.json)](https://github.com/escarcelle/tocsin/pkgs/container/tocsin) [![Platforms](https://img.shields.io/badge/platforms-amd64%20%7C%20arm64-blue)](https://github.com/escarcelle/tocsin/pkgs/container/tocsin) [![base: scratch](https://img.shields.io/badge/base-scratch-000000)](https://github.com/escarcelle/tocsin/blob/dev/Dockerfile) [![Mutation](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/escarcelle/tocsin/badges/mutation.json)](https://github.com/escarcelle/tocsin/issues?q=is%3Aissue+%22Changes+that+no+test+notices%22) [![SBOM](https://img.shields.io/badge/SBOM-SPDX-1D4ED8)](https://github.com/escarcelle/tocsin/releases)

This README may describe changes that are not released yet. For the newest stable release, follow the [README on the `main` branch](https://github.com/escarcelle/tocsin/blob/main/README.md).

<!-- hub-overview BEGIN -->
tocsin sends you a message when a cron job, backup script or alerting pipeline stops checking in. Each job pings tocsin over HTTP. tocsin never runs the jobs.

![The bundled Grafana dashboard's Overview tab showing two beats fresh with none past their deadline, the pings accepted and outages in 7 days, and a table of each beat with its state, last ping, deadline and time left](docs/images/header.png)

## What it does

tocsin tells you when a scheduled job stops running:

- Tells you when a job misses its deadline, and again when it checks in, on your phone or in your chat.
- Can repeat that notice while the job stays silent.
- Reports a job that never checks in at all.
- Keeps up to 8 outages of each job until every service has them, also over a restart.
- Publishes each job's state as Prometheus metrics.

Each watched job is a beat. Its deadline is the longest silence allowed between two pings.

## Who it is for

tocsin is built for a home lab that wants a small watchdog with no database or web page. It sends to Discord, Notifiarr, ntfy, Gotify, Telegram, Pushover, Slack, Mattermost, Rocket.Chat, Apprise, Home Assistant or a program of your own. It remembers everything in one small file.

You need one of these services, a Docker host and jobs that can send an HTTP POST. Keep its ports on a network you trust.

Two projects suit a different setup:

- Consider [Healthchecks](https://github.com/healthchecks/healthchecks) if you want a web dashboard, cron schedules and 25+ integrations.
- Consider [Uptime Kuma](https://github.com/louislam/uptime-kuma) if you want status pages and active HTTP, DNS and ping checks.

tocsin is free software under the GPL-3.0-or-later license.
<!-- hub-overview END -->

## Quick start

The image is on GitHub Container Registry, for `amd64` and `arm64`. This is the [`compose.yaml`](compose.yaml) in this repository. It takes `dev`, the newest test version. [Apps that have moved](https://github.com/cplieger/docs/blob/main/docs/images.md#apps-that-have-moved) shows how to check where the image comes from.

```yaml
services:
  tocsin:
    image: ghcr.io/escarcelle/tocsin:dev
    container_name: tocsin
    restart: unless-stopped
    # Create ./data and run "sudo chown 1000:1000 data" before the first start, or tocsin forgets
    # everything at a restart. If .env sets PUID and PGID, use those numbers.
    user: "${PUID:-1000}:${PGID:-1000}"

    environment:
      BEATS: "cron-backup:26h,pipeline-watchdog:20m"  # one id:deadline pair per job you watch
      NOTIFY_DISCORD_ADDRESS:  # from .env, the webhook URL of your channel. ntfy, Telegram and others: see README "Where the notices go"
      TOCSIN_BEAT_TOKENS: |  # one <beat>:<token> line per job, each token from "openssl rand -hex 16"; tocsin drops a line it cannot use, such as a placeholder, and logs its number
        cron-backup:CHANGEME
        pipeline-watchdog:CHANGEME-TOO
      NODE_NAME: "server-1"  # names this instance in every notice
      ALLOWED_HOSTS: "tocsin"  # the name jobs and a scraper on this network use. An IP address needs none

    ports:
      # Pings. Publish this port only to a network you trust, see README "Security".
      # /healthz, /readyz and /metrics stay unpublished on 29331: a scraper on this network reaches tocsin:29331.
      - "29330:29330"

    volumes:
      - "./data:/data"  # what tocsin remembers over a restart
```

1. In Discord, open Server Settings, then Integrations, and create a webhook for the channel that should get the notices. [Where the notices go](docs/configuration.md#where-the-notices-go) lists the variables of every other service.
2. Copy the webhook URL.
3. Run `openssl rand -hex 16` once per job.
4. Save the file above as `compose.yaml`. Put one `id:deadline` pair per job in `BEATS`, and one `id:token` line per job in `TOCSIN_BEAT_TOKENS`. Beside it, write `NOTIFY_DISCORD_ADDRESS=` and the webhook URL into a file named `.env`.
5. Create the folder for tocsin's memory with `mkdir -p -m 700 data && sudo chown 1000:1000 data`, then run `docker compose up -d`.
6. As the account that runs the job, create a private file with `install -m 600 /dev/null /path/to/cron-backup.header`. Write the line `Authorization: Bearer <token>` in it, with that job's token, which so stays out of the process list.
7. End each job with the ping, and run it only when the job succeeded. Join it to a one-line job with `&&`, and stop a script at any earlier failure, for example with `set -e`:

```sh
backup-command && curl -fsS --retry 8 --retry-connrefused -X POST -H @/path/to/cron-backup.header http://192.0.2.10:29330/api/beats/cron-backup/ping
```

Replace `192.0.2.10` with the address of the host that runs tocsin. Run the `curl` part once from the job's account. It prints nothing and exits `0`.

`--retry 8 --retry-connrefused` makes curl try for about four minutes. Without it, a job that pings while tocsin restarts is reported missing although it ran.

Run `docker logs tocsin`. You should see `settings.values.loaded` and then `app.server.started`. If it shows `app.start.failed` instead, its `error` field or a warning above it names each setting to fix.

Run `docker exec tocsin /tocsin test` to get a notice that says it is a test.

When a beat goes quiet past its deadline, you get a message that names the beat and how long it has been silent, and another one when it pings again.

## Configuration reference

tocsin reads its settings from environment variables when it starts. An invalid value stops it with an error that names every wrong setting. A service with a wrong value is left out with a warning, as long as another one is left. `MISSING_REPEAT_INTERVAL`, `LOG_LEVEL` and `LOG_FORMAT` fall back to their defaults with a warning instead, and `TOCSIN_BEAT_TOKENS`, `TRUSTED_PROXIES` and `ALLOWED_HOSTS` drop a malformed line or entry and log it. [Configuration](docs/configuration.md) has the full rules for each setting.

| Variable | Description | Default |
| --- | --- | --- |
| `BEATS` | Comma-separated `id:deadline` list, such as `api:20m,backup:26h`. Deadlines are at least `30s`, at most 64 beats | required |
| `NOTIFY_DISCORD_ADDRESS` | The webhook URL of a Discord channel. `NOTIFY_DISCORD_ADDRESS_FILE` reads it from a secret file instead | one service is required |
| `NOTIFY_<SERVICE>_<FIELD>` | Every other service, such as `NOTIFY_NTFY_TOPIC`. [Where the notices go](docs/configuration.md#where-the-notices-go) lists them. Each has a `_FILE` form too | one service is required |
| `TOCSIN_BEAT_TOKENS` | One `<beats>:<token>` line per token, such as `backup+offsite:<token>`. A token pings only the beats its line names. `TOCSIN_BEAT_TOKENS_FILE` reads a secret file | required |
| `NODE_NAME` | Names this instance in every notice | container hostname |
| `LISTEN_ADDR` | TCP listen address of the pings, `host:port` | `:29330` |
| `OPS_LISTEN_ADDR` | TCP listen address of `/healthz`, `/readyz` and `/metrics`, `host:port`. It must use another port than `LISTEN_ADDR` | `:29331` |
| `ALLOWED_HOSTS` | Comma-separated host names your jobs, probes and scraper use in the URL, such as `tocsin`. An IP address and `localhost` need no entry | _(unset)_ |
| `TRUSTED_PROXIES` | Comma-separated addresses or networks of your reverse proxies, whose `X-Forwarded-For` names the real sender | _(unset)_ |
| `MISSING_REPEAT_INTERVAL` | Repeats a beat's missing notice at this interval while it stays missing, such as `6h`. At least `10m`. `0` sends one notice per outage | `0` |
| `LOG_LEVEL` | `debug`, `info`, `warn` or `error`. An unknown value falls back to `info` | `info` |
| `LOG_FORMAT` | The form of the log, `json` or `text`. An unknown value falls back to `json` | `json` |
| `HTTP_PROXY` | Proxy for a service you reach over `http://`. `http_proxy` wins when both are set | _(unset)_ |
| `HTTPS_PROXY` | Proxy for a service you reach over `https://`, such as `http://proxy.example:3128`. `https_proxy` wins when both are set | _(unset)_ |
| `NO_PROXY` | Comma-separated hosts, domains or IP ranges reached without the proxy. `no_proxy` wins when both are set | _(unset)_ |

| Port | Description |
| --- | --- |
| `29330` | Pings on `POST /api/beats/<id>/ping`, and the API's own description: its version on `/api/version`, its OpenAPI document on `/api/openapi.json`, its reference page on `/api/reference` and its RFC 9727 catalog on `/.well-known/api-catalog`, with no token. `LISTEN_ADDR` moves it |
| `29331` | `/healthz`, `/readyz` and the Prometheus metrics on `/metrics`, with no token. Publish it only to your monitoring network. `OPS_LISTEN_ADDR` moves it |

| Mount | Description |
| --- | --- |
| `/data` | tocsin's memory, the file `state.json`, and your own [templates](docs/configuration.md#a-service-of-your-own) in the folder `webhooks`. The container's user must own the folder. Without a mount tocsin does not start. [The state folder](docs/configuration.md#the-state-folder) has the details |

## Security

tocsin serves plain HTTP, so a beat's token crosses the network in cleartext on every ping, and anything that reads one ping can replay it. Put a [TLS reverse proxy](https://github.com/cplieger/docs/blob/main/docs/reverse-proxy.md) in front, or keep pings on a network you trust. To reach tocsin from the internet, follow [Reaching tocsin from the internet](docs/hardening.md#reaching-tocsin-from-the-internet).

A leaked token keeps only the beats of its `TOCSIN_BEAT_TOKENS` line looking alive. `/healthz`, `/readyz` and `/metrics` answer on port `29331` with no token. `/metrics` lists every beat with its last ping, so publish `29331` to your monitoring network only. Set `ALLOWED_HOSTS` to the names you use to reach tocsin.

The image runs as the non-root user 65532 on `scratch`, unless `user:` names another one, and no key of yours appears in a log line or an error. Of an address they show the server alone. [Security](docs/hardening.md) covers reverse proxies, `ALLOWED_HOSTS` and the hardened compose profile.

## Troubleshooting

Every 30 seconds the image runs `tocsin health`, which asks `/healthz` inside the container. Unhealthy means tocsin is shutting down, is not answering, has a watch loop that stopped, or cannot save its state to `/data`, and while it answers `503`, a `GET` on `/healthz` lists the `reasons`. A restarting container has exited, and `docker logs tocsin` shows why. Docker health alerts nobody. [Knowing the app is alive](docs/monitoring.md#knowing-the-app-is-alive) says what each answer means and how to hear that tocsin stopped.

- A ping gets an error answer. [Answers a ping can get](docs/how-it-works.md#answers-a-ping-can-get) lists each code. `401` is a token in no usable `TOCSIN_BEAT_TOKENS` line, and `404` an id that is not in `BEATS`. `403` is a token whose line does not name the beat, or a `Host` missing from `ALLOWED_HOSTS`.
- A ping gets `429`. tocsin throttles the sender's address after wrong tokens, and still records a valid ping. [Monitoring and alerts](docs/monitoring.md#tocsinpingsthrottled) lists the causes.
- A down beat never alerts. tocsin may keep restarting without a state folder it can use, and each start then gives every beat a full deadline.
- `nothing is mounted at /data` in the log means that tocsin has no folder to remember in, so it does not start. Add the line under `volumes` in the [quick start](#quick-start).
- `state.folder.unusable` in the log means that tocsin cannot use `/data` and forgets everything at a restart. [The state folder](docs/configuration.md#the-state-folder) lists the causes.
- `notice.message.failed` in the log says why. [When a notice fails](docs/how-it-works.md#when-a-notice-fails) lists the reasons.

## Monitoring

tocsin publishes Prometheus metrics on `/metrics`, on port `29331`, and writes its log in JSON, one object per line, to standard error. Eleven alert rules that watch tocsin ship in [`alerts/`](alerts/), nine in `alerts/promql.yaml` and two in `alerts/logql.yaml`. Load both. The [Grafana dashboard](docs/monitoring.md#dashboard), shipped as [`grafana-dashboard.json`](grafana-dashboard.json), needs Grafana 13.2 or newer. [Monitoring and alerts](docs/monitoring.md) lists the metrics and rules, and says who is told when tocsin itself stops.

## Documentation

- [Configuration](docs/configuration.md) lists every setting and its limits.
- [How tocsin works](docs/how-it-works.md) explains deadlines, notices and every answer a ping can get.
- [API reference](docs/api-reference.md) describes every API endpoint.
- [Monitoring and alerts](docs/monitoring.md) lists log lines and metrics, explains each alert and describes the Grafana dashboard.
- [Watching your alert pipeline](docs/alert-pipeline.md) makes tocsin tell you when Alertmanager goes quiet.
- [Security](docs/hardening.md) covers exposure, reverse proxies and the hardened compose profile.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md).

## Disclaimer

This project is built with care and follows security best practices, but it is intended for personal / self-hosted use. No guarantees of fitness for production environments. Use at your own risk.

This project was built with AI assistance. The human maintainer defines architecture, supervises implementation, and makes all final decisions.

## License

GPL-3.0-or-later. See [LICENSE](LICENSE). The image carries the license text of every bundled component under `/usr/share/licenses/`.
