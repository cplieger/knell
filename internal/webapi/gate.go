package webapi

import (
	"context"
	"log/slog"
	"net/http"
	"net/netip"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/cplieger/go/core/errcode"
	"github.com/cplieger/go/core/textsafe"
	"github.com/cplieger/go/httpserver/v3"
	"github.com/cplieger/go/httpwire"
	"go.escarcelle.dev/tocsin/internal/obs"
	"go.escarcelle.dev/tocsin/internal/watch"
)

// The failure limits. Per client key: 10 failed tokens per 15 minutes, the
// online-guessing bound access/ratelimit uses for an IP. Across every key not
// exempt: 60 per 15 minutes, so a spray over many addresses (a /48 holds
// 65,536 /64 keys) checks at most 5,760 tokens a day. Each token's 16 most
// recent senders are exempt from the global window while their own window is
// empty, so a spray cannot hold them behind 429.
const (
	failuresPerKey    = 10
	failuresPerGlobal = 60
	failureWindow     = 15 * time.Minute
	maxFailureKeys    = 10000
	trustedPerToken   = 16
	minTrustWindow    = time.Hour
)

// NewLimiter returns the failure limiter the ping listener uses. A sender
// stays trusted for trustWindow after its last recorded ping, never less than
// an hour.
func NewLimiter(trustWindow time.Duration) (*httpserver.FailureLimiter, error) {
	return newLimiter(trustWindow, nil)
}

// newLimiter is NewLimiter on clock now, nil meaning time.Now.
func newLimiter(trustWindow time.Duration, now func() time.Time) (*httpserver.FailureLimiter, error) {
	return httpserver.NewFailureLimiter(httpserver.FailureLimits{
		Now:           now,
		PerKey:        failuresPerKey,
		PerKeyWindow:  failureWindow,
		Global:        failuresPerGlobal,
		GlobalWindow:  failureWindow,
		MaxKeys:       maxFailureKeys,
		TrustPerGroup: trustedPerToken,
		TrustWindow:   max(trustWindow, minTrustWindow),
	})
}

// verdict is what one ping's credential proves about its beat. It is decided
// before anything is written, and only the client's throttle state decides
// whether the client may learn it.
type verdict uint8

const (
	// verdictNone: no configured token matches.
	verdictNone verdict = iota
	// verdictCovers: a token matches, and it covers the configured beat.
	verdictCovers
	// verdictNotCovered: a token matches, the beat is configured, and the
	// token does not cover it.
	verdictNotCovered
	// verdictUnknownID: a token matches and the id is not in BEATS.
	verdictUnknownID
)

// failure reports whether v is a credential failure, the only class the
// limiter charges.
func (v verdict) failure() bool { return v == verdictNone || v == verdictNotCovered }

// bearerChallenge is the 401's WWW-Authenticate (RFC 9110 section 11.6.1).
var bearerChallenge = textsafe.Challenge{Scheme: "Bearer"}.String()

// beatGuard admits each ping: the credential's verdict, then one limiter
// decision, then the answer. It admits a covering token as a key principal
// whose credential is the token's TOCSIN_BEAT_TOKENS entry and whose Ext is the
// client key the limiter charges.
type beatGuard struct {
	beater  Beater
	tokens  httpserver.TokenSet
	covers  [][]string
	beats   map[string]bool
	limiter *httpserver.FailureLimiter
	keyRate httpwire.KeyLimiter
	client  func(*http.Request) httpserver.ClientResolution
	// untrustedProxy warns once per process about a forwarded ping from a
	// peer outside TRUSTED_PROXIES.
	untrustedProxy sync.Once
}

var _ httpwire.Guard = (*beatGuard)(nil)

// verdictOf matches the bearer credential textsafe.BearerCredential reads
// from r against every configured token and reads the routed id.
func (g *beatGuard) verdictOf(r *http.Request) (v verdict, entry int) {
	presented, ok := textsafe.BearerCredential(r.Header)
	if !ok {
		return verdictNone, -1
	}
	i, ok := g.tokens.Match(presented)
	if !ok {
		return verdictNone, -1
	}
	id := r.PathValue("id")
	switch {
	case !g.beats[id]:
		return verdictUnknownID, i
	case slices.Contains(g.covers[i], id):
		return verdictCovers, i
	}
	return verdictNotCovered, i
}

// warnUntrustedProxy warns once when a ping with a configured token arrives
// forwarded from a peer outside TRUSTED_PROXIES, since every client behind it
// then shares one failure limit. A token is required so a client without one
// can neither raise the warning nor use it up.
func (g *beatGuard) warnUntrustedProxy(res httpserver.ClientResolution, v verdict) {
	if v == verdictNone || !res.UntrustedForwarding || !res.IgnoredPublic {
		return
	}
	g.untrustedProxy.Do(func() {
		slog.Warn("proxy.peer.untrusted", "peer", res.Peer.String(),
			"detail", "A ping came through a proxy tocsin does not trust. Set TRUSTED_PROXIES to its address, or every client behind it shares one failure limit")
	})
}

func (*beatGuard) Codes(a httpwire.Access) []errcode.Code { return GuardCodes(a) }

// Admit decides a ping before anything is read. Every verdict asks the
// limiter once. A throttled client gets the same 429 whatever it presented,
// and a ping whose token covers its beat is recorded behind it within the
// token's rate, so throttling never causes a missing notice and a guess stays
// unconfirmed. That recording is why the 429's code is tocsin's own and not
// NoEffect.
func (g *beatGuard) Admit(r *http.Request, _ string, a httpwire.Access, _ bool) httpwire.Admission {
	if a.Class == httpwire.Public {
		return httpwire.Admitted(r.Context(), httpwire.Anonymous(), "")
	}
	v, entry := g.verdictOf(r)
	res := g.client(r)
	if throttled, wait := g.limiter.Decide(res.IP, v.failure()); throttled {
		// Off the request: only a matching token reaches this write, so the
		// 429 must not wait on it.
		go g.warnUntrustedProxy(res, v)
		g.throttled(r.PathValue("id"), v, entry)
		// httpwire rounds the header up to whole seconds; the floor gives
		// retry_after_ms the same one-second minimum.
		return refuse(&httpwire.Error{Code: codeFailureThrottle, Message: "too many failed beat token attempts", RetryAfter: max(wait, time.Second)}, "")
	}
	g.warnUntrustedProxy(res, v)
	switch v {
	case verdictNone:
		obs.RecordAuthFailure(obs.AuthInvalidToken)
		return refuse(&httpwire.Error{Code: codeUnauthorized, Message: "missing or invalid beat token"}, bearerChallenge)
	case verdictNotCovered:
		obs.RecordAuthFailure(obs.AuthBeatNotAllowed)
		return refuse(&httpwire.Error{Code: codeBeatNotAllowed, Message: "this token does not cover this beat"}, "")
	case verdictUnknownID:
		return refuse(errUnknownBeat(), "")
	case verdictCovers:
	}
	return httpwire.Admitted(r.Context(), httpwire.KeyPrincipal(strconv.Itoa(entry), res.IP), schemeBeatToken)
}

func refuse(e *httpwire.Error, challenge string) httpwire.Admission {
	return httpwire.Refuse(httpwire.Anonymous(), e, challenge)
}

func errUnknownBeat() *httpwire.Error {
	return &httpwire.Error{Code: codeUnknownBeat, Message: "no beat at this URL"}
}

// throttled counts a throttled ping and records a covering one when its
// token's rate admits it, charging the bucket httpwire's key rate charges.
// The recording runs off the request so the 429 never waits on a
// verdict-dependent write.
func (g *beatGuard) throttled(id string, v verdict, entry int) {
	switch v {
	case verdictCovers:
		go func() {
			if _, ok := g.keyRate.Take(strconv.Itoa(entry)); !ok {
				return
			}
			if g.beater.Beat(id) == watch.BeatRecorded {
				obs.RecordBeatRecordedWhileThrottled(id)
			}
		}()
	case verdictNone, verdictNotCovered:
		obs.RecordAuthFailure(obs.AuthThrottled)
	case verdictUnknownID:
	}
}

// ping records an admitted ping, and trusts its sender once it is recorded.
func (g *beatGuard) ping(ctx context.Context, c httpwire.Call[pingParams, httpwire.None, httpwire.None, httpwire.None]) (httpwire.None, error) {
	switch g.beater.Beat(string(c.Params.ID)) {
	case watch.BeatRecorded:
		p := httpwire.PrincipalOf(ctx)
		client, _ := p.Ext().(netip.Addr)
		g.limiter.MarkGood(p.Credential(), client)
		return httpwire.None{}, nil
	case watch.BeatClosed:
		return httpwire.None{}, &httpwire.Error{Code: codeShuttingDown, Message: "tocsin is shutting down and is no longer accepting beats"}
	case watch.BeatUnknown:
	}
	return httpwire.None{}, errUnknownBeat()
}
