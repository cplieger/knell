// Package webapi assembles knell's ping listener: its httpwire API (New) in
// the standard middleware stack. The operations listener is
// httpserver.ListenOps, wired in main.
package webapi

import (
	"log/slog"
	"net/http"
	"net/netip"
	"strings"
	"time"

	"github.com/cplieger/go/httpserver/v3"
	"github.com/cplieger/go/httpwire"
	"github.com/cplieger/knell/docs"
	"github.com/cplieger/knell/internal/config"
	"github.com/cplieger/knell/internal/obs"
	"github.com/cplieger/knell/internal/watch"
)

// loggedPathCap tightens httpserver's 512-byte cap on the access line's path
// attribute; every path knell legitimately serves is short.
const loggedPathCap = 128

// bearerScheme is the Authorization scheme senders present the beat token
// under, matched without regard to case (RFC 9110 section 11.1).
const bearerScheme = "Bearer"

// beatsNamespace is the path every beats row sits under.
const beatsNamespace = "/api/beats"

// The per-token request rate: far above any sender, so only a runaway or a
// leaked token meets it. One bucket per BEAT_TOKENS entry.
const (
	keyRateBurst    = 600
	keyRateInterval = 100 * time.Millisecond
	keyRateKeys     = config.MaxBeatTokenEntries
)

// Beater records pings. Implemented by watch.Watcher.
type Beater interface {
	// Beat records id when admission is open and reports the outcome:
	// BeatUnknown for an unknown id, BeatClosed once the watcher has closed
	// admission (nothing recorded either way), BeatRecorded otherwise.
	Beat(id string) watch.BeatOutcome
}

// Deps carries what the composition root supplies to the ping listener.
type Deps struct {
	// Hosts is the exact-match Host allowlist (ALLOWED_HOSTS), what breaks DNS
	// rebinding. A nil policy accepts every Host.
	Hosts *httpserver.HostPolicy
	// Limiter bounds failed tokens per client and across clients
	// (NewLimiter). Required.
	Limiter *httpserver.FailureLimiter
	// KeyRate bounds each token's request rate (NewKeyRate). Required.
	KeyRate httpwire.KeyLimiter
	// Tokens are the configured beat tokens, and Covers[i] the beat ids token
	// i may ping. The zero TokenSet matches nothing, so every ping is refused.
	Tokens httpserver.TokenSet
	Covers [][]string
	// Beats are the configured beat ids, so a covered verdict always names
	// one.
	Beats []string
	// TrustedProxies holds the reverse-proxy addresses client_ip is resolved
	// against. Empty honors no X-Forwarded-For, the spoof-proof default.
	TrustedProxies []netip.Prefix
}

// NewKeyRate returns the per-token rate limiter the ping listener uses.
func NewKeyRate() (*httpserver.KeyedRateLimiter, error) {
	return httpserver.NewKeyedRateLimiter(httpserver.KeyedRate{Burst: keyRateBurst, Interval: keyRateInterval, MaxKeys: keyRateKeys})
}

// New assembles the ping listener's handler: the API table only, so
// /healthz, /readyz and /metrics answer 404 there. It fails when the table,
// its bindings or deps do not build an API. The beat endpoint keeps no
// lifecycle state of its own: watch.Watcher decides admission under the
// mutex that guards the beat mutation.
func New(b Beater, deps *Deps) (http.Handler, error) {
	api, err := newAPI(b, deps)
	if err != nil {
		return nil, err
	}
	return httpserver.Chain(api,
		httpserver.SecurityHeaders(),
		httpserver.NoStore(),
		// WithRecordRouteMetric is the only scrape view of a 400, 404, 405 or 503
		// ping; refused tokens also move knell_auth_failures_total.
		httpserver.Logging(
			httpserver.WithMaxLoggedPath(loggedPathCap),
			// A throttled client gets no Info line per attempt, so a guessing
			// run past its limit cannot flood the log.
			httpserver.WithLogLevel(throttledAtDebug),
			// Empty unless TRUSTED_PROXIES is set: trusting a forwarded header
			// with no proxy in front is how the field becomes spoofable.
			httpserver.WithClientIP(deps.TrustedProxies...),
			httpserver.WithRecordRouteMetric(func(m httpserver.RequestMetric) {
				obs.RecordHTTP(m.Method, m.Path, m.Status, m.Latency)
			}),
		),
		httpserver.Recoverer(httpserver.WithRecoverResponder(Errors)),
		deps.Hosts.Middleware(),
		// Inside the Host policy, so a refused Host is refused as a Host (403)
		// and not as a non-canonical path.
		httpserver.CanonicalPaths(Errors),
	), nil
}

func newAPI(b Beater, deps *Deps) (*httpwire.API, error) {
	beats := make(map[string]bool, len(deps.Beats))
	for _, id := range deps.Beats {
		beats[id] = true
	}
	g := &beatGuard{
		beater: b, tokens: deps.Tokens, covers: deps.Covers, beats: beats,
		limiter: deps.Limiter, keyRate: deps.KeyRate, trusted: deps.TrustedProxies,
	}
	return httpwire.New(Table(), append(descriptionBindings(), httpwire.Bind("beats.ping", g.ping)),
		httpwire.WithSchema(docs.OpenAPI),
		httpwire.WithReference(docs.Reference),
		httpwire.WithGuard(g),
		httpwire.WithKeyRate(deps.KeyRate),
		httpwire.WithCursorOwner(httpwire.Principal.Credential),
	)
}

// inBeatsNamespace reports whether p is /api/beats or a path under it.
func inBeatsNamespace(p string) bool {
	return p == beatsNamespace || strings.HasPrefix(p, beatsNamespace+"/")
}

// throttledAtDebug logs a 429 at Debug and every other request at Info.
func throttledAtDebug(_ *http.Request, status int) slog.Level {
	if status == http.StatusTooManyRequests {
		return slog.LevelDebug
	}
	return slog.LevelInfo
}

// MetricsHandler is the /metrics body: never cached, since a stale beat_fresh
// would hide the quorum alert, and gzipped for a scraper that asks.
func MetricsHandler() http.Handler {
	return httpserver.Chain(obs.Handler(),
		httpserver.NoStore(),
		httpserver.Gzip(httpserver.WithGzipTypes("text/plain")),
	)
}

// HostPolicyOptions is the ping listener's ALLOWED_HOSTS policy shape: exempt
// for knell's own probe (httpserver.WithLoopbackExempt), admitting a Host that
// is an IP address or localhost (httpserver.WithDirectHosts) so a job that
// pings knell directly needs no entry, and refusing through Errors.
func HostPolicyOptions() []httpserver.HostAllowlistOption {
	return []httpserver.HostAllowlistOption{
		httpserver.WithLoopbackExempt(true),
		httpserver.WithDirectHosts(true),
		httpserver.WithHostResponder(Errors),
	}
}
