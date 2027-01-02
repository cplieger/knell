# Security

This page covers what tocsin exposes, how to put it behind a reverse proxy and how to run it with a hardened compose profile. It is for operators who publish tocsin's port beyond one host.

## What is exposed

tocsin listens on two ports and serves plain HTTP on both. Pings use `29330` (`LISTEN_ADDR`), and `/healthz`, `/readyz` and `/metrics` use `29331` (`OPS_LISTEN_ADDR`).

- `POST /api/beats/<id>/ping` needs a token from `TOCSIN_BEAT_TOKENS` that names that beat. Without one, a stranger who can reach the port could send forged pings that keep a dead job looking alive.
- `/api/version`, `/api/openapi.json`, `/api/reference` and `/.well-known/api-catalog` need no token. They describe the API and hold no beat id, token or state.
- `/healthz`, `/readyz` and `/metrics` need no token, so probes and scrapes keep working. `/metrics` publishes every beat id with its last ping and its state. Anyone who can reach port `29331` can list the beats and see which one is about to fire.

The compose example maps `29330` on every host interface, so publish it to a trusted network only. It leaves `29331` unpublished. A scraper on the network it shares with tocsin reaches `tocsin:29331`. To probe from another host, publish `29331` to the address that host reaches, such as `"192.0.2.10:29331:29331"`, and never to the internet.

## Tokens on the wire

tocsin has no TLS of its own, so a token crosses the network in cleartext on every ping. Anything that can read one ping can replay it until you replace that token. Put a TLS reverse proxy in front of tocsin, or keep pings on a network you trust to that same standard. Never ping with `curl -v`, which prints the `Authorization` header into the job's log.

Each beat has its own token, so a leaked or replayed token keeps only the beats its line names looking alive. Make every token with `openssl rand -hex 16`, because tocsin checks a token's length, not how hard it is to guess.

## Failed tokens

tocsin limits failed tokens per client address, and counts an IPv6 address as its /64.

- An address that sends 10 wrong tokens within 15 minutes is throttled.
- All addresses together may send 60 wrong tokens within 15 minutes. Past that, every address is throttled except one whose ping was answered `204` recently and that has sent no wrong token in the last 15 minutes.
- A throttled address gets `429` with a `Retry-After` hint, whatever token it sends, so a guesser cannot tell a right token from a wrong one. Behind that `429`, tocsin still checks the token and records a valid ping within its token's request rate, so throttling never makes a beat look missing.
- Only a ping answered `204` makes an address exempt. A sender answered `429` stays throttled until the limit it hit clears.
- The limit stops a guesser from confirming a token, not from keeping a beat alive with a right one it sends blind. Only a token from `openssl rand -hex 16` rules that out.
- A throttled request writes no `info` access line, so a guessing run cannot flood the log.

`TocsinAuthFailures` and `TocsinPingsThrottled` report both cases, as [Monitoring and alerts](monitoring.md#tocsinauthfailures) describes.

## Reaching tocsin from the internet

Expose tocsin to the internet only through a TLS reverse proxy, and set it up like this:

1. Publish only the proxy. The proxy terminates TLS and forwards to tocsin's port `29330`.
2. Never publish `29331`. Your scraper and prober reach it on the network they share with tocsin.
3. Set `TRUSTED_PROXIES` to the proxy's own address. When that address changes, enter a network that only the proxy and tocsin share, because every machine in it can name any sender. Without the setting, every client behind the proxy shares one failure limit. The first time a ping with a configured token comes through the proxy with a public address in its forwarded header, tocsin logs one `proxy.peer.untrusted` warning. Check that the `peer` it names is your proxy before you trust it.
4. Set `ALLOWED_HOSTS` to the public name and every name your local jobs, prober and scraper use, such as `tocsin.example.com,tocsin`. It covers both ports.
5. Give each beat its own token from `openssl rand -hex 16`, in `TOCSIN_BEAT_TOKENS_FILE`.

Caddy hides the `Authorization` header in its access log unless you set [`log_credentials`](https://caddyserver.com/docs/caddyfile/options#log-credentials). This Caddyfile site does the forwarding:

```caddyfile
tocsin.example.com {
	reverse_proxy tocsin:29330
}
```

## Behind a reverse proxy

[Running an app behind a reverse proxy](https://github.com/cplieger/docs/blob/main/docs/reverse-proxy.md) sets tocsin up behind Caddy, nginx, Traefik or Nginx Proxy Manager. Set `TRUSTED_PROXIES` to the addresses of your proxies. Otherwise every access line names the proxy instead of an address you can block, and every client behind it shares one failure limit. List only those hops, as [Telling the app about the proxy](https://github.com/cplieger/docs/blob/main/docs/reverse-proxy.md#telling-the-app-about-the-proxy) explains.

A proxy that adds many headers can push a ping past tocsin's 8704-byte header limit, which answers `431`. Trim the headers the proxy adds if that happens.

## Browsers and DNS rebinding

A trusted network is not enough against a browser. A web page an operator opens can make their browser reach tocsin under a hostname an attacker controls. tocsin refuses every name but `localhost` that `ALLOWED_HOSTS` does not list, which blocks that. List every name your senders, probes and Prometheus scraper use. An IP address needs no entry, because no attacker's page can take one for its name.

Check that the list took effect in the `settings.values.loaded` line tocsin logs at startup. When its field `allowed_hosts` is `allowlist(2)`, tocsin kept two entries. The number is lower than your list when two entries name the same host, or when tocsin dropped an entry. A warning gives the position of a dropped one. `allowlist(0)` means the list holds no entry, which is also what a misspelled variable name looks like.

## Secrets

The address of a service can be a credential, because the path of a Discord webhook is its token. tocsin sends nothing over `http` to the internet, and of an address it writes the server alone to a log line. Use the `_FILE` form of a variable, such as `NOTIFY_DISCORD_ADDRESS_FILE` and `TOCSIN_BEAT_TOKENS_FILE`, to keep a credential out of `docker inspect` output, as [Configuration](configuration.md#secret-files) describes.

## What the image contains

The image is built on `scratch`. It holds the static tocsin binary, and a CA certificate bundle for the HTTPS connections to the services. It also carries the license text of every bundled component under `/usr/share/licenses/`. It has no shell. tocsin runs as the numeric non-root user and group 65532 unless `user:` names another one. It writes one file, `state.json` in the mounted `/data`.

## Hardened compose profile

Add these lines to the `tocsin` service to run it with a read-only root filesystem, no Linux capabilities and no privilege escalation. Its only writable place is `/data`, which stays writable under `read_only` because it is a mount. tocsin needs no `tmpfs`.

```yaml
    read_only: true
    cap_drop: [ALL]
    security_opt:
      - no-new-privileges:true
```

[The hardened example](https://github.com/cplieger/docs/blob/main/docs/hardening.md#the-hardened-example) runs knell, as tocsin was called before, with every setting, including secret files and resource limits. Its ports, its user and the names of its settings are the old ones, so take yours from this page and from [`compose.yaml`](../compose.yaml).
