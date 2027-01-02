// Package webapi assembles tocsin's ping listener: its httpwire API (New) in
// the standard middleware stack. The operations listener is
// httpserver.ListenOps, wired in main.
package webapi

import (
	"log/slog"
	"net/http"
	"net/netip"
	"slices"
	"strings"
	"time"

	"github.com/cplieger/go/httpserver/v3"
	"github.com/cplieger/go/httpwire"
	"go.escarcelle.dev/tocsin/docs"
	"go.escarcelle.dev/tocsin/internal/config"
	"go.escarcelle.dev/tocsin/internal/obs"
	"go.escarcelle.dev/tocsin/internal/watch"
)

// loggedPathCap tightens httpserver's 512-byte cap on the access line's path
// attribute; every path tocsin legitimately serves is short.
const loggedPathCap = 128

// beatsNamespace is the path every beats row sits under.
const beatsNamespace = "/api/beats"

// The per-token request rate: far above any sender, so only a runaway or a
// leaked token meets it. One bucket per TOCSIN_BEAT_TOKENS entry.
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
	// Hosts are the ALLOWED_HOSTS entries. New builds the ping listener's Host
	// policy from them, what breaks DNS rebinding: a listed name, or any Host
	// that is an IP address or localhost (httpserver.WithDirectHosts), so a
	// job that pings tocsin directly, tocsin's own requests included, needs no
	// entry. An entry no Host can match is dropped, as config warned. No entry
	// admits only those direct Hosts.
	Hosts []string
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
	// TrustedProxies answers the reverse proxies trusted now, whose
	// X-Forwarded-For names the client. Nil trusts none.
	TrustedProxies func() []netip.Prefix
}

// client says who sent r, through the proxies trusted now.
func (d *Deps) client(r *http.Request) httpserver.ClientResolution {
	if d.TrustedProxies == nil {
		return httpserver.ResolveClient(r)
	}
	return httpserver.ResolveClient(r, d.TrustedProxies()...)
}

// showsID reports whether the id in a ping's path may stand in the log: a beat of
// tocsin's, or a misspelt one. What is as long as a token may be one that somebody
// put into the address.
func (d *Deps) showsID(id string) bool {
	return len(id) < config.MinTokenLength || slices.Contains(d.Beats, id)
}

// NewKeyRate returns the per-token rate limiter the ping listener uses.
func NewKeyRate() (*httpserver.KeyedRateLimiter, error) {
	return httpserver.NewKeyedRateLimiter(httpserver.KeyedRate{Burst: keyRateBurst, Interval: keyRateInterval, MaxKeys: keyRateKeys})
}

// New assembles the ping listener's handler: the API table only, so
// /healthz, /readyz and /metrics answer 404 there. It fails when the table,
// its bindings or deps do not build an API. The beat endpoint keeps no
// lifecycle state of its own: watch.Watcher decides admission under the
// mutex that guards the beat mutation. Every writer in front of the API
// refuses through the API's responder, so a refusal of a path the API claims
// carries the API's Wire-Version.
func New(b Beater, deps *Deps) (http.Handler, error) {
	api, err := newAPI(b, deps)
	if err != nil {
		return nil, err
	}
	errs := errorsThrough(api.Responder())
	hosts, _ := httpserver.ParseHostSetting("ALLOWED_HOSTS", deps.Hosts, httpserver.WithDirectHosts(true))
	return httpserver.Chain(api,
		httpserver.SecurityHeaders(),
		httpserver.NoStore(),
		// WithRecordRouteMetric is the only scrape view of a 400, 404, 405 or 503
		// ping; refused tokens also move tocsin_auth_failures_total.
		httpserver.Logging(
			httpserver.WithMaxLoggedPath(loggedPathCap),
			httpserver.WithPathValue("id", deps.showsID),
			// A throttled client gets no Info line per attempt, so a guessing
			// run past its limit cannot flood the log.
			httpserver.WithLogLevel(throttledAtDebug),
			// Empty unless TRUSTED_PROXIES is set: trusting a forwarded header
			// with no proxy in front is how the field becomes spoofable.
			httpserver.WithClientIPFunc(func(r *http.Request) string { return deps.client(r).IP.String() }),
			httpserver.WithRecordRouteMetric(func(m httpserver.RequestMetric) {
				obs.RecordHTTP(m.Method, m.Path, m.Status, m.Latency)
			}),
		),
		httpserver.Recoverer(httpserver.WithRecoverResponder(errs)),
		hosts.Middleware(errs),
		// Inside the Host policy, so a refused Host is refused as a Host (403)
		// and not as a non-canonical path.
		httpserver.CanonicalPaths(errs),
	), nil
}

func newAPI(b Beater, deps *Deps) (*httpwire.API, error) {
	beats := make(map[string]bool, len(deps.Beats))
	for _, id := range deps.Beats {
		beats[id] = true
	}
	g := &beatGuard{
		beater: b, tokens: deps.Tokens, covers: deps.Covers, beats: beats,
		limiter: deps.Limiter, keyRate: deps.KeyRate, client: deps.client,
	}
	return httpwire.New(Table(), []httpwire.Binding{httpwire.Bind("beats.ping", g.ping)},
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
