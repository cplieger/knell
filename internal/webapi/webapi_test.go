package webapi

import (
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/cplieger/go/health/v2"
	"github.com/cplieger/go/httpserver/v3"
	"github.com/cplieger/go/slogx/capture"
	"github.com/cplieger/knell/internal/obs"
	"github.com/cplieger/knell/internal/state"
	"github.com/cplieger/knell/internal/watch"
)

// fakeBeater accepts a fixed id set and records what was recorded. closed
// stands in for a watcher that has shut admission (watch.Watcher.StopAccepting).
type fakeBeater struct {
	known  map[string]bool
	seen   []string
	mu     sync.Mutex
	calls  int
	closed bool
}

// Beat is safe for concurrent use: a throttled ping records on its own
// goroutine after the client already has its answer.
func (f *fakeBeater) Beat(id string) watch.BeatOutcome {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.closed {
		return watch.BeatClosed
	}
	if !f.known[id] {
		return watch.BeatUnknown
	}
	f.seen = append(f.seen, id)
	return watch.BeatRecorded
}

// recorded is a copy of the ids f recorded.
func (f *fakeBeater) recorded() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.seen)
}

func (f *fakeBeater) setClosed(closed bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = closed
}

// waitCalls waits until Beat has been called n times, for a throttled ping
// whose record runs after its answer.
func (f *fakeBeater) waitCalls(t *testing.T, n int) {
	t.Helper()
	eventually(t, func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		return f.calls >= n
	}, fmt.Sprintf("Beat called %d times", n))
}

// eventually polls ok until it holds or a 5 s deadline passes.
func eventually(t *testing.T, ok func() bool, what string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for: %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// ids lists the beats f knows.
func (f *fakeBeater) ids() []string {
	ids := make([]string, 0, len(f.known))
	for id := range f.known {
		ids = append(ids, id)
	}
	return ids
}

// depsFor builds the ping listener's Deps for one token covering every one of
// beats, the beats being the configured ones, with a fresh limiter. An empty
// token is the zero TokenSet, which matches nothing.
func depsFor(token string, beats ...string) *Deps {
	d := &Deps{Hosts: testHosts, Covers: [][]string{beats}, Beats: beats, Limiter: mustLimiter(time.Hour), KeyRate: mustKeyRate()}
	if token != "" {
		set, refused := httpserver.NewTokenSet([]string{token})
		if len(refused.Positions) > 0 {
			panic("NewTokenSet dropped the fixture token; it must be usable")
		}
		d.Tokens = set
	}
	return d
}

// testHosts is the fixtures' ALLOWED_HOSTS: httptest's default Host, so a
// request a test builds is admitted as a listed name.
var testHosts = []string{"example.com"}

// withProxies and withHosts set one more field of d.
func withProxies(d *Deps, trusted []netip.Prefix) *Deps { d.TrustedProxies = trusted; return d }
func withHosts(d *Deps, hosts []string) *Deps           { d.Hosts = hosts; return d }

// mustLimiter is NewLimiter for a fixture.
func mustLimiter(trust time.Duration) *httpserver.FailureLimiter {
	l, err := NewLimiter(trust)
	if err != nil {
		panic(err)
	}
	return l
}

// mustKeyRate is NewKeyRate for a fixture.
func mustKeyRate() *httpserver.KeyedRateLimiter {
	l, err := NewKeyRate()
	if err != nil {
		panic(err)
	}
	return l
}

// mustNew is New for a fixture.
func mustNew(b Beater, d *Deps) http.Handler {
	h, err := New(b, d)
	if err != nil {
		panic(err)
	}
	return h
}

// beatPath is the beats.ping path for id.
func beatPath(id string) string { return "/api/beats/" + id + "/ping" }

// testBeatToken is the credential every test handler is built with. BEAT_TOKENS
// is required in production (internal/config refuses to start without it), so
// there is no ungated handler to test against: a test that is not about the gate
// itself presents this token and gets the endpoint's real behaviour.
const testBeatToken = "unit-test-beat-token"

// newTestHandler assembles knell's surface around b with a healthy liveness
// endpoint; token is the required beat credential, exactly as in production. Beat acceptance is whatever b reports: a fakeBeater with
// closed=true is a watcher that has shut admission (watch.Watcher.StopAccepting),
// which is the endpoint's only shutdown state.
func newTestHandler(b *fakeBeater, token string) http.Handler {
	return newTestHandlerHealthz(b, token, http.StatusOK)
}

// newTestHandlerHealthz is newTestHandler with the liveness status under
// test control, so a test can drive a FAILING probe: /healthz answers 503
// whenever the health verdict is unhealthy (boot, or after the pre-drain flip).
func newTestHandlerHealthz(b *fakeBeater, token string, healthzStatus int) http.Handler {
	return surface(mustNew(b, depsFor(token, b.ids()...)), testOps(staticHealthz(healthzStatus), nil))
}

// surface stands in for knell's two listeners in one handler: GET /healthz
// and /metrics reach ops, as a request to the operations port does, and every
// other path reaches ping. TestPingListenerServesNoOperationsRoute pins that
// the ping handler itself serves neither.
func surface(ping, ops http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" || r.URL.Path == "/metrics" {
			ops.ServeHTTP(w, r)
			return
		}
		ping.ServeHTTP(w, r)
	})
}

// newBeatRequest builds a request presenting testBeatToken, for a test that
// must reach the behaviour behind the bearer check.
func newBeatRequest(method, target string, body io.Reader) *http.Request {
	req := httptest.NewRequest(method, target, body)
	req.Header.Set("Authorization", "Bearer "+testBeatToken)
	return req
}

// testOps stands in for the operations listener httpserver.ListenOps serves
// in production: GET /healthz and /metrics behind the ops Host policy, which
// ListenOps admits a LoopbackRequest beside and refuses through OpsErrors. A nil
// hosts checks no Host. The listener's own behaviour is httpserver's to test;
// main_test.go wires the real one.
func testOps(healthz http.Handler, hosts *httpserver.HostPolicy) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /healthz", healthz)
	mux.Handle("GET /metrics", MetricsHandler())
	if hosts == nil {
		return mux
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hosts.Allows(r) || httpserver.LoopbackRequest(r) {
			mux.ServeHTTP(w, r)
			return
		}
		OpsErrors()(w, r, http.StatusForbidden, hostNotAllowed, "host not allowed")
	})
}

// staticHealthz stands in for health.Handler with a fixed verdict.
func staticHealthz(status int) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
	})
}

func TestBeatEndpoint(t *testing.T) {
	tests := []struct {
		name       string
		path       string
		body       string
		wantCode   string
		wantStatus int
		wantSeen   int
	}{
		{name: "post known", path: "/api/beats/api/ping", body: `{"alerts":[]}`, wantStatus: http.StatusNoContent, wantSeen: 1},
		{name: "post unknown", path: "/api/beats/ghost/ping", wantStatus: http.StatusNotFound, wantCode: "unknown_beat"},
		{name: "nested path rejected", path: "/api/beats/api/ping/extra", wantStatus: http.StatusNotFound, wantCode: "not_found"},
		// These pin what an arbitrary request path can do to a metric label: an
		// escaped slash is refused before routing as non-canonical, a control
		// character or quote is refused by the configured-id lookup rather than
		// sanitized, and a percent-encoded spelling of a configured id is the
		// same id.
		{name: "escaped slash in id rejected", path: "/api/beats/a%2Fb/ping", wantStatus: http.StatusBadRequest, wantCode: "non_canonical_path"},
		{name: "nul byte in id rejected", path: "/api/beats/api%00/ping", wantStatus: http.StatusNotFound, wantCode: "unknown_beat"},
		{name: "newline in id rejected", path: "/api/beats/api%0Ax/ping", wantStatus: http.StatusNotFound, wantCode: "unknown_beat"},
		{name: "quote in id rejected", path: "/api/beats/api%22x/ping", wantStatus: http.StatusNotFound, wantCode: "unknown_beat"},
		{name: "percent-encoded known id recorded", path: "/api/beats/%61pi/ping", wantStatus: http.StatusNoContent, wantSeen: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := &fakeBeater{known: map[string]bool{"api": true}}
			h := newTestHandler(b, testBeatToken)
			req := newBeatRequest(http.MethodPost, tt.path, strings.NewReader(tt.body))
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tt.wantStatus {
				t.Fatalf("POST %s = %d, want %d (body %s)", tt.path, rec.Code, tt.wantStatus, rec.Body.String())
			}
			if len(b.seen) != tt.wantSeen {
				t.Errorf("recorded beats = %v, want %d", b.seen, tt.wantSeen)
			}
			// RFC 9110 section 15.3.5: a 204 has no content.
			if tt.wantStatus == http.StatusNoContent && rec.Body.Len() != 0 {
				t.Errorf("204 body = %q, want none", rec.Body.String())
			}
			if tt.wantCode != "" && !strings.Contains(rec.Body.String(), `"code":"`+tt.wantCode+`"`) {
				t.Errorf("%s body = %s, want the %s coded envelope", tt.path, rec.Body.String(), tt.wantCode)
			}
		})
	}
}

// TestMissesAnswer404Envelope pins every misspelling of a sender URL, the
// retired /beat paths included, to the coded 404: a 3xx is success to the
// documented `curl -fsS` sender, so a truncated or stale URL that redirected
// would exit 0 with nothing recorded. None records or mints a per-beat
// series.
func TestMissesAnswer404Envelope(t *testing.T) {
	paths := []string{"/", "/api", "/api/", "/api/beats", "/api/beats/api", "/api/beats/api/ping/y", "/beat", "/beat/api", "/beats/api/ping"}
	for _, method := range []string{http.MethodPost, http.MethodGet} {
		for _, path := range paths {
			t.Run(method+" "+path, func(t *testing.T) {
				b := &fakeBeater{known: map[string]bool{"api": true}}
				h := newTestHandler(b, testBeatToken)
				beatSeriesBefore := beatSeriesLines(scrapeExposition(t, h))

				rec := beatRequest(t, h, method, path)

				if rec.Code != http.StatusNotFound {
					t.Fatalf("%s %s = %d, want 404 (body %s)", method, path, rec.Code, rec.Body.String())
				}
				if got := rec.Header().Get("Location"); got != "" {
					t.Errorf("%s %s carries Location: %q, want no redirect", method, path, got)
				}
				if !strings.Contains(rec.Body.String(), `"code":"not_found"`) {
					t.Errorf("%s %s body = %s, want the not_found coded envelope a sender can parse", method, path, rec.Body.String())
				}
				if len(b.seen) != 0 {
					t.Errorf("recorded beats = %v, want none", b.seen)
				}
				if got := beatSeriesLines(scrapeExposition(t, h)); len(got) != len(beatSeriesBefore) {
					t.Errorf("%s %s changed the per-beat series set (%d -> %d)", method, path, len(beatSeriesBefore), len(got))
				}
			})
		}
	}
}

// beatSeriesLines returns every per-beat series line in an exposition, so a test
// can pin that a refusal minted no new one.
func beatSeriesLines(exposition string) []string {
	var lines []string
	for line := range strings.SplitSeq(exposition, "\n") {
		if strings.HasPrefix(line, "knell_beat") {
			lines = append(lines, line)
		}
	}
	return lines
}

// The two series a non-canonical refusal must move, spelled once: the
// pre-route class shares the request counter's "unmatched" path label with
// scanner traffic, and knell's reason counter is what separates them.
const (
	nonCanonicalRouteSeries  = `knell_http_requests_total{method="POST",path="` + unmatchedPathLabel + `",status="400"}`
	nonCanonicalReasonSeries = `knell_pre_route_refusals_total{reason="non_canonical_beat_path"}`
)

// TestNonCanonicalBeatPathsAnswerNonCanonicalPath pins the redirect class no
// route pattern can close: ServeMux cleans repeated slashes and dot segments
// before matching, so without httpserver.CanonicalPaths each spelling answers
// 307, which `curl -fsS` treats as success with nothing recorded. Each must be
// the coded 400 with no Location and no beat, and stay countable by its reason.
func TestNonCanonicalBeatPathsAnswerNonCanonicalPath(t *testing.T) {
	// "//api/beats/api/ping" enters the beats namespace only after cleaning;
	// "/api/beats/api/../ghost/ping" leaves one id for another; an escaped dot
	// segment decodes to one; the rest are the repeated-slash and dot-segment
	// spellings a URL join produces.
	for _, target := range []string{
		"/api/beats//ping", "//api/beats/api/ping", "/api//beats/api/ping", "/api/beats/./api/ping",
		"/api/beats/api/../ghost/ping", "/api/beats/%2E%2E/ping", "/api/beats/api/ping//",
	} {
		t.Run(target, func(t *testing.T) {
			b := &fakeBeater{known: map[string]bool{"api": true}}
			h := newTestHandler(b, testBeatToken)
			// Deltas, not absolutes: the metrics registry is a package-level
			// singleton shared by the whole test binary (and by a -count=2
			// rerun). The reason series has to be present ALREADY, before any
			// refusal in this subtest - that is the seeding contract, and
			// mustSeriesValue is what fails if it is ever lost.
			before := scrapeExposition(t, h)
			unmatchedBefore, _ := seriesValue(t, before, nonCanonicalRouteSeries)
			reasonBefore := mustSeriesValue(t, before, nonCanonicalReasonSeries)

			rec := beatRequest(t, h, http.MethodPost, target)

			if rec.Code != http.StatusBadRequest {
				t.Fatalf("POST %s = %d, want 400: a 3xx is a SUCCESS status to `curl -fsS`, so a malformed sender URL would exit 0 having recorded nothing (body %s)",
					target, rec.Code, rec.Body.String())
			}
			if got := rec.Header().Get("Location"); got != "" {
				t.Errorf("POST %s carries Location: %q, want no redirect", target, got)
			}
			if !strings.Contains(rec.Body.String(), `"non_canonical_path"`) {
				t.Errorf("POST %s body = %s, want the non_canonical_path coded envelope a sender can parse", target, rec.Body.String())
			}
			if got, want := rec.Header().Get("Wire-Version"), apiWireVersion(t, h, testHosts[0]); got == "" || got != want {
				t.Errorf("POST %s Wire-Version = %q, want the API's %q: CanonicalPaths must refuse through the API's responder", target, got, want)
			}
			if len(b.seen) != 0 {
				t.Errorf("POST %s recorded %v, want nothing: a non-canonical path names no beat", target, b.seen)
			}
			// The refusal answers before the mux routes, so the ROUTE metric
			// can only bucket it as "unmatched" beside scanner traffic. What
			// tells the two apart is knell's own pre-route refusal counter,
			// keyed by cause: an operator investigating a beat that stopped
			// arriving reads it to see that a sender is pinging a malformed URL.
			after := scrapeExposition(t, h)
			if got := mustSeriesValue(t, after, nonCanonicalRouteSeries); got != unmatchedBefore+1 {
				t.Errorf("%s = %v, want %v: a pre-route refusal is still one served request",
					nonCanonicalRouteSeries, got, unmatchedBefore+1)
			}
			if got := mustSeriesValue(t, after, nonCanonicalReasonSeries); got != reasonBefore+1 {
				t.Errorf("%s = %v, want %v: without it a malformed sender URL is indistinguishable from a port scan",
					nonCanonicalReasonSeries, got, reasonBefore+1)
			}
		})
	}

	// The canonical spelling still records: the guard must refuse the rewritten
	// shapes only, never a well-formed ping.
	b := &fakeBeater{known: map[string]bool{"api": true}}
	h := newTestHandler(b, testBeatToken)
	if rec := beatRequest(t, h, http.MethodPost, "/api/beats/api/ping"); rec.Code != http.StatusNoContent {
		t.Fatalf("POST /api/beats/api/ping = %d, want 204: the canonical ping must still record (body %s)", rec.Code, rec.Body.String())
	}
	if len(b.seen) != 1 {
		t.Errorf("recorded beats = %v, want one: the canonical ping must still record", b.seen)
	}
}

// TestSeparatorInSegmentBeatPathNeverRecordsOrRedirects pins that a
// percent-encoded slash or backslash, or a raw backslash, in any segment of a
// beat path is refused by CanonicalPaths as non_canonical_path before routing,
// so it never records a beat or answers a redirect.
func TestSeparatorInSegmentBeatPathNeverRecordsOrRedirects(t *testing.T) {
	for _, target := range []string{"/api/beats%2Fapi/ping", "/api%2Fbeats/api/ping", "/api/beats/a%2Fb/ping", "/api/beats/ghost%5C/ping", "/api/beats/ghost\\/ping", "/api\\beats/api/ping"} {
		t.Run(target, func(t *testing.T) {
			b := &fakeBeater{known: map[string]bool{"api": true}}
			h := newTestHandler(b, testBeatToken)

			rec := beatRequest(t, h, http.MethodPost, target)

			if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), `"code":"non_canonical_path"`) {
				t.Errorf("POST %s = %d %s, want 400 non_canonical_path", target, rec.Code, rec.Body.String())
			}
			if loc := rec.Header().Get("Location"); loc != "" {
				t.Errorf("POST %s answered Location %q: a redirect is a success to `curl -fsS`", target, loc)
			}
			if len(b.seen) != 0 {
				t.Errorf("POST %s recorded %v, want nothing: the escaped view must not re-arm the switch under a decoded id", target, b.seen)
			}
		})
	}
}

// TestSeparatorInSegmentRefusalDrawsNoFailedAuthToken pins that a refusal
// before routing never reaches the guard: after a flood of wrong tokens on a
// separator spelling, the canonical path throttles at the same attempt as on
// a fresh handler.
func TestSeparatorInSegmentRefusalDrawsNoFailedAuthToken(t *testing.T) {
	send := func(h http.Handler, target string) int {
		req := httptest.NewRequest(http.MethodPost, target, strings.NewReader(""))
		req.Header.Set("Authorization", "Bearer wrong")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec.Code
	}
	// firstThrottled is the wrong-token attempt on the canonical path that
	// first answers 429, or 0 when none does.
	firstThrottled := func(h http.Handler) int {
		for i := 1; i <= failuresPerKey+1; i++ {
			if send(h, "/api/beats/api/ping") == http.StatusTooManyRequests {
				return i
			}
		}
		return 0
	}
	want := firstThrottled(newTestHandler(&fakeBeater{known: map[string]bool{"api": true}}, testBeatToken))
	if want == 0 {
		t.Fatalf("a fresh handler answered no 429 within %d wrong tokens", failuresPerKey+1)
	}
	for _, target := range []string{"/api/beats/a%2Fb/ping", "/api/beats/ghost%5C/ping", "/api/beats/ghost\\/ping"} {
		t.Run(target, func(t *testing.T) {
			b := &fakeBeater{known: map[string]bool{"api": true}}
			h := newTestHandler(b, testBeatToken)
			for i := range failuresPerKey * 3 {
				if got := send(h, target); got != http.StatusBadRequest {
					t.Fatalf("attempt %d = %d, want 400", i+1, got)
				}
			}
			if got := firstThrottled(h); got != want {
				t.Errorf("the canonical path first throttled at attempt %d, want %d as on a fresh handler: the refused spellings drew from the failure window", got, want)
			}
			if len(b.seen) != 0 {
				t.Errorf("recorded %v, want nothing", b.seen)
			}
		})
	}
}

// TestNonCanonicalPathOutsideTheBeatNamespaceIsRefusedWithoutCountingABeat
// pins the other edge of the reason counter: CanonicalPaths refuses every
// non-canonical path, but only a spelling under /api/beats moves non_canonical_beat_path.
// Counted wider, scanner traffic would drown the only series that separates a
// malformed sender URL from a port scan. Off the namespace no answer names a
// beat, and none redirects.
func TestNonCanonicalPathOutsideTheBeatNamespaceIsRefusedWithoutCountingABeat(t *testing.T) {
	// Non-canonical spellings of a real route and of no route at all. Neither
	// the raw nor the cleaned form sits under /api/beats, which is what keeps each
	// one off the beat reason.
	tests := []struct {
		name string
		path string
	}{
		{name: "double slash before a routed path", path: "//healthz"},
		{name: "double slash after a routed path", path: "/healthz//"},
		{name: "dot segment on an unrouted path", path: "/nope/../ghost"},
		{name: "dot segment on the document", path: "/api/./openapi.json"},
		{name: "double slash before the retired beat path", path: "//beat/api"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := &fakeBeater{known: map[string]bool{"api": true}}
			h := newTestHandler(b, testBeatToken)
			// Deltas against the shared registry, as above; the reason series
			// is seeded at 0, so mustSeriesValue reads it before any refusal.
			before := scrapeExposition(t, h)
			reasonBefore := mustSeriesValue(t, before, nonCanonicalReasonSeries)

			// The path is assigned rather than passed as a target: "//healthz"
			// is a protocol-relative URL, so httptest.NewRequest would read
			// "healthz" as the host and leave the path empty. No credential is
			// presented, because the bearer gate covers the beats row only, so
			// any refusal here could only be CanonicalPaths'.
			req := httptest.NewRequest(http.MethodPost, "/", nil)
			req.URL.Path = tt.path
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			if strings.Contains(rec.Body.String(), "unknown_beat") {
				t.Errorf("POST %s = %d %s, want no unknown_beat envelope: nothing here addresses a beat, so naming one sends an operator after a sender that does not exist",
					tt.path, rec.Code, rec.Body.String())
			}
			if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), `"non_canonical_path"`) {
				t.Errorf("POST %s = %d %s, want 400 non_canonical_path", tt.path, rec.Code, rec.Body.String())
			}
			if loc := rec.Header().Get("Location"); loc != "" {
				t.Errorf("POST %s answered Location %q, want no redirect", tt.path, loc)
			}
			after := scrapeExposition(t, h)
			if got := mustSeriesValue(t, after, nonCanonicalReasonSeries); got != reasonBefore {
				t.Errorf("POST %s moved %s to %v, want %v: counting non-beat traffic there drowns the one signal that names a malformed sender URL",
					tt.path, nonCanonicalReasonSeries, got, reasonBefore)
			}
		})
	}
}

// FuzzBeatPathNeverRedirectsOrRecordsNonCanonically pins CanonicalPaths'
// class for arbitrary bytes, beyond the spellings the table names. ServeMux
// cleans slashes and dot segments before matching, so an unguarded spelling
// answers 307, which `curl -fsS` treats as success with nothing recorded.
// Invariants: a beats request never redirects, its status stays in knell's
// coded set, and only the exact canonical spelling records a beat. The
// harness sets only the decoded path, so a "%2e" seed is a literal percent.
func FuzzBeatPathNeverRedirectsOrRecordsNonCanonically(f *testing.F) {
	for _, seed := range []string{
		"/api/beats/api/ping", "/api/beats", "/api/beats/", "/api/beats//ping", "//api/beats/api/ping",
		"/api/beats/./api/ping", "/api/beats/api/../ghost/ping", "/api/beats/api/ping//", "/api/beats/api/ping/",
		"/api/beats/%2e%2e/ghost", "/api/beats/api/../../beats/api/ping", "/api/beats/../beats/api/ping",
		"/api/beats/.", "/api/beats/..", "", "/", "/healthz", "/api/beats/" + strings.Repeat("a", 300) + "/ping",
		"/api/beats/\x80/ping", "/api/beats/a\nb/ping", "/api/beats/api/./ping", "/api/beats///api/ping",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, path string) {
		// Serial by construction (the fuzz function runs one input at a time):
		// capture.Default swaps the process-global slog default, and keeps a
		// million-exec run from writing an access line per input to stderr.
		capture.Default(t)
		b := &fakeBeater{known: map[string]bool{"api": true}}
		h := newTestHandler(b, testBeatToken)

		// Built by hand rather than via a target string: httptest.NewRequest
		// panics on a target it cannot parse. It presents the credential, so a
		// refusal here is never the guard's 401.
		req := newBeatRequest(http.MethodPost, "/", strings.NewReader(""))
		req.URL.Path = path
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		// The cleaned spelling comes from the library function errorsThrough counts
		// the reason with, so this exemption cannot drift from the counter's.
		clean, _ := httpserver.CanonicalRequestPath(path)
		if !inBeatsNamespace(path) && !inBeatsNamespace(clean) {
			return
		}
		switch rec.Code {
		case http.StatusNoContent, http.StatusBadRequest, http.StatusNotFound, http.StatusMethodNotAllowed:
		default:
			t.Fatalf("path %q = %d, want one of 204/400/404/405: every beats spelling answers a coded envelope (body %s)",
				path, rec.Code, rec.Body.String())
		}
		if loc := rec.Header().Get("Location"); loc != "" {
			t.Fatalf("path %q answered %d with Location %q: a 3xx is a SUCCESS status to `curl -fsS`",
				path, rec.Code, loc)
		}
		if recorded := len(b.seen) != 0; recorded != (path == "/api/beats/api/ping") {
			t.Fatalf("path %q recorded=%v (seen %v), want a beat recorded only for the canonical spelling",
				path, recorded, b.seen)
		}
	})
}

func TestMetricsExposition(t *testing.T) {
	// Declare a beat so the per-beat series exist even when this package's
	// tests run in isolation (labeled metrics emit no output until a first
	// series is recorded). The notification counters need no touch: the
	// obs package declares every kind, which seeds it at 0.
	obs.InitService("webapi-chat", []string{"webapi-test"})
	obs.InitBeat("webapi-test", 20*time.Minute, time.Unix(0, 0))
	// The freshness verdict is published by the watch state machine, not by
	// InitBeat, so this test mints the gauge series itself.
	obs.SetBeatFresh("webapi-test", true)

	h := newTestHandler(&fakeBeater{}, testBeatToken)
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics = %d", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{
		"knell_beats_received_total",
		"knell_beat_fresh",
		"knell_notifications_sent_total",
		"process_start_time_seconds",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("exposition missing %s", want)
		}
	}
}

func TestMetricsExpositionGzip(t *testing.T) {
	obs.InitBeat("webapi-gzip-test", 20*time.Minute, time.Unix(0, 0))
	h := newTestHandler(&fakeBeater{}, testBeatToken)
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	req.Header.Set("Accept-Encoding", "gzip")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics = %d", rec.Code)
	}
	if got := rec.Header().Get("Content-Encoding"); got != "gzip" {
		t.Fatalf("Content-Encoding = %q, want gzip for a scraper offering it", got)
	}
	zr, err := gzip.NewReader(rec.Body)
	if err != nil {
		t.Fatalf("gzip.NewReader: %v", err)
	}
	body, err := io.ReadAll(zr)
	if err != nil {
		t.Fatalf("decompressing /metrics: %v", err)
	}
	if !strings.Contains(string(body), "knell_beats_received_total") {
		t.Errorf("decompressed exposition missing knell_beats_received_total:\n%s", body)
	}
}

// TestNoStoreOnEveryRoute pins that no response knell serves is cacheable: a
// cached ping response would let a sender believe a beat was recorded when the
// request never reached the observer (false MISSING notice), and a cached
// /metrics exposition would report a stale beat_fresh=1 to the scraper, which is
// the direction that masks the quorum alert.
func TestNoStoreOnEveryRoute(t *testing.T) {
	h := newTestHandler(&fakeBeater{known: map[string]bool{"api": true}}, testBeatToken)
	for _, tc := range []struct{ method, path string }{
		{http.MethodPost, "/api/beats/api/ping"},
		{http.MethodGet, "/metrics"},
		{http.MethodGet, "/api/openapi.json"},
		{http.MethodGet, "/api/reference"},
		{http.MethodGet, "/.well-known/api-catalog"},
	} {
		t.Run(tc.path, func(t *testing.T) {
			rec := beatRequest(t, h, tc.method, tc.path)
			if got := rec.Header().Get("Cache-Control"); got != "no-store" {
				t.Errorf("Cache-Control on %s %s = %q, want %q", tc.method, tc.path, got, "no-store")
			}
		})
	}

	t.Run("throttled 429", func(t *testing.T) {
		h := newTestHandler(&fakeBeater{known: map[string]bool{"api": true}}, testBeatToken)
		var rec *httptest.ResponseRecorder
		for range failuresPerKey + 1 {
			req := httptest.NewRequest(http.MethodPost, "/api/beats/api/ping", strings.NewReader(""))
			req.Header.Set("Authorization", "Bearer wrong")
			rec = httptest.NewRecorder()
			h.ServeHTTP(rec, req)
		}
		if rec.Code != http.StatusTooManyRequests {
			t.Fatalf("attempt %d = %d, want 429: this case needs the throttle to have fired (body %s)",
				failuresPerKey+1, rec.Code, rec.Body.String())
		}
		if got := rec.Header().Get("Cache-Control"); got != "no-store" {
			t.Errorf("Cache-Control on the throttled 429 = %q, want %q: a cache may not re-serve \"you are throttled\" to a sender whose budget has refilled",
				got, "no-store")
		}
		if got := rec.Header().Get("X-Content-Type-Options"); got != "nosniff" {
			t.Errorf("X-Content-Type-Options on the throttled 429 = %q, want %q", got, "nosniff")
		}
	})
}

// TestDescriptionRowsAnswer pins that the description adapter's three rows
// are served where the document says: the document and the reference under
// /api, and the API catalog at the root, linking both.
func TestDescriptionRowsAnswer(t *testing.T) {
	h := newTestHandler(&fakeBeater{known: map[string]bool{"api": true}}, testBeatToken)
	for path, wantType := range map[string]string{
		"/api/openapi.json":        "application/json",
		"/api/reference":           "text/html",
		"/.well-known/api-catalog": "application/linkset+json",
	} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusOK || !strings.HasPrefix(rec.Header().Get("Content-Type"), wantType) {
			t.Errorf("GET %s = %d %q, want 200 %s", path, rec.Code, rec.Header().Get("Content-Type"), wantType)
		}
		if path == "/.well-known/api-catalog" && (!strings.Contains(rec.Body.String(), "/api/openapi.json") || !strings.Contains(rec.Body.String(), "/api/reference")) {
			t.Errorf("API catalog %s links neither the document nor the reference", rec.Body.String())
		}
	}
}

// panicBeater panics on every ping, standing in for a bug anywhere below the
// beat handler.
type panicBeater struct{}

func (panicBeater) Beat(string) watch.BeatOutcome { panic("beat exploded") }

func TestPanicUnderBeatHandlerAnswers500AndIsLogged(t *testing.T) {
	// Serial (no t.Parallel): capture.Default swaps the process-global slog
	// default, and it must be installed BEFORE New, because httpserver resolves
	// slog.Default() when the chain is built.
	//
	rec := capture.Default(t)
	h := mustNew(panicBeater{}, depsFor(testBeatToken, "api"))

	req := newBeatRequest(http.MethodPost, "/api/beats/api/ping", strings.NewReader(""))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	if w.Code != http.StatusInternalServerError {
		t.Fatalf("panicking beat handler = %d, want 500: an unrecovered panic resets the sender's connection", w.Code)
	}
	if got := rec.CountLevel(slog.LevelError, "httpwire: a row's handler panicked"); got != 1 {
		t.Errorf("panic log lines at Error = %d, want exactly 1: %v", got, rec.Messages())
	}
	if !rec.HasAttr("http", "status", "500") {
		t.Errorf("access line does not report the 500; records = %v", rec.Records())
	}
}

// countingReader counts Read calls so a test can assert the body is never
// read.
type countingReader struct {
	reads int
}

func (c *countingReader) Read([]byte) (int, error) {
	c.reads++
	return 0, io.EOF
}

// TestBodyNeverReadForAnyVerdict pins that the row declares no body: the
// binder reads none whatever the guard decides, so an unread body cannot
// tell a right token from a wrong one, and a hostile body ties up nothing.
func TestBodyNeverReadForAnyVerdict(t *testing.T) {
	set, refused := httpserver.NewTokenSet([]string{"token-for-api", "token-for-other"})
	if len(refused.Positions) > 0 {
		t.Fatalf("NewTokenSet dropped positions %v", refused.Positions)
	}
	for name, tc := range map[string]struct {
		path, token string
		want        int
		closed      bool
		throttle    bool
	}{
		"covered":     {path: beatPath("api"), token: "token-for-api", want: http.StatusNoContent},
		"not covered": {path: beatPath("other"), token: "token-for-api", want: http.StatusForbidden},
		"unknown id":  {path: beatPath("ghost"), token: "token-for-api", want: http.StatusNotFound},
		"wrong token": {path: beatPath("api"), token: "wrong", want: http.StatusUnauthorized},
		"throttled":   {path: beatPath("api"), token: "token-for-api", throttle: true, want: http.StatusTooManyRequests},
		"closed":      {path: beatPath("api"), token: "token-for-api", closed: true, want: http.StatusServiceUnavailable},
	} {
		t.Run(name, func(t *testing.T) {
			b := &fakeBeater{known: map[string]bool{"api": true, "other": true}, closed: tc.closed}
			h := mustNew(b, &Deps{Hosts: testHosts, Tokens: set, Covers: [][]string{{"api"}, {"other"}}, Beats: []string{"api", "other"}, Limiter: mustLimiter(time.Hour), KeyRate: mustKeyRate()})
			if tc.throttle {
				for range failuresPerKey {
					req := httptest.NewRequest(http.MethodPost, tc.path, nil)
					req.Header.Set("Authorization", "Bearer wrong")
					h.ServeHTTP(httptest.NewRecorder(), req)
				}
			}
			body := &countingReader{}
			req := httptest.NewRequest(http.MethodPost, tc.path, body)
			req.Header.Set("Authorization", "Bearer "+tc.token)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Fatalf("status = %d, want %d (body %s)", rec.Code, tc.want, rec.Body.String())
			}
			if body.reads != 0 {
				t.Errorf("body reads = %d, want 0", body.reads)
			}
			if tc.throttle {
				b.waitCalls(t, 1)
			}
		})
	}
}

// TestBeatBodyIsIgnored pins that a large payload costs a sender nothing: a
// heartbeat's body is irrelevant, so a 2 MiB one still records.
func TestBeatBodyIsIgnored(t *testing.T) {
	b := &fakeBeater{known: map[string]bool{"api": true}}
	h := newTestHandler(b, testBeatToken)
	req := newBeatRequest(http.MethodPost, beatPath("api"), strings.NewReader(strings.Repeat("x", 2<<20)))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want 204 (body %s)", rec.Code, rec.Body.String())
	}
	if len(b.seen) != 1 {
		t.Errorf("recorded beats = %v, want one", b.seen)
	}
}

// TestPingWithAWireClientHeaderIsRefused pins the headers httpwire refuses on
// beats.ping, which docs/how-it-works.md lists for webhook senders: each answers
// its coded refusal and records nothing, even with a covering token.
func TestPingWithAWireClientHeaderIsRefused(t *testing.T) {
	tests := map[string]struct {
		header, value string
		wantStatus    int
		wantCode      string
	}{
		"Idempotency-Key":             {"Idempotency-Key", `"retry-1"`, http.StatusBadRequest, "idempotency_key_unsupported"},
		"Wire-Version of another API": {"Wire-Version", "0000000000000000", http.StatusConflict, "wire_mismatch"},
		"Account-Expect":              {"Account-Expect", `""`, http.StatusConflict, "account_mismatch"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			b := &fakeBeater{known: map[string]bool{"api": true}}
			h := newTestHandler(b, testBeatToken)
			req := newBeatRequest(http.MethodPost, beatPath("api"), http.NoBody)
			req.Header.Set(tt.header, tt.value)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tt.wantStatus || !strings.Contains(rec.Body.String(), `"code":"`+tt.wantCode+`"`) {
				t.Fatalf("ping with %s = %d %s, want %d %s", tt.header, rec.Code, rec.Body.String(), tt.wantStatus, tt.wantCode)
			}
			if len(b.seen) != 0 {
				t.Errorf("recorded beats = %v, want none", b.seen)
			}
		})
	}
}

// FuzzBeatTokenAcceptsOnlyTheExactBearerHeader fuzzes the header the beat gate
// reads. The invariant is a security equality: for any value, the request is
// authorized iff it is the Bearer scheme in any case (RFC 9110 §11.1), one or
// more spaces, then exactly the token (RFC 6750 §2.1); an unauthorized ping
// records no beat, the 401 names its challenge (RFC 9110 §11.6.1), and its body
// never echoes the token.
func FuzzBeatTokenAcceptsOnlyTheExactBearerHeader(f *testing.F) {
	const token = "s3cret"
	const expected = "Bearer " + token
	f.Add(expected)
	f.Add("")
	f.Add("bearer s3cret")
	f.Add("BEARER s3cret")
	f.Add("Bearer s3cret ")
	f.Add(" Bearer s3cret")
	f.Add("Bearer  s3cret")
	f.Add("Bearer\ts3cret")
	f.Add("Bearer s3cretx")
	f.Add("Bearer s3cre")
	f.Add("Bearer s3cret\x00")
	f.Add("Basic czNjcmV0OA==")
	f.Add("Bearer s3cret, Bearer s3cret")
	f.Add(strings.Repeat("Bearer s3cret", 40))
	f.Fuzz(func(t *testing.T, auth string) {
		b := &fakeBeater{known: map[string]bool{"api": true}}
		h := newTestHandler(b, token)
		req := httptest.NewRequest(http.MethodPost, "/api/beats/api/ping", strings.NewReader(""))
		req.Header.Set("Authorization", auth)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		wantStatus, wantSeen := http.StatusUnauthorized, 0
		const scheme = "Bearer "
		if len(auth) >= len(scheme) && strings.EqualFold(auth[:len(scheme)], scheme) && strings.TrimLeft(auth[len(scheme):], " ") == token {
			wantStatus, wantSeen = http.StatusNoContent, 1
		}
		if rec.Code != wantStatus {
			t.Fatalf("Authorization %q = %d, want %d (only %q, its scheme in any case and 1*SP, may pass the gate)", auth, rec.Code, wantStatus, expected)
		}
		if len(b.seen) != wantSeen {
			t.Fatalf("Authorization %q recorded %d beats, want %d (an unauthorized ping must never feed the switch)", auth, len(b.seen), wantSeen)
		}
		if wantStatus == http.StatusUnauthorized {
			if got := rec.Header().Get("WWW-Authenticate"); got != "Bearer" {
				t.Fatalf("Authorization %q: WWW-Authenticate = %q, want Bearer", auth, got)
			}
			if strings.Contains(rec.Body.String(), token) {
				t.Fatalf("401 body %q echoes the configured token", rec.Body.String())
			}
		}
	})
}

func TestTokenGateScopedToBeatEndpoint(t *testing.T) {
	// /healthz and /metrics must stay reachable without the beat token:
	// the docker healthcheck and the Prometheus scraper carry no
	// Authorization header, and gating them would break liveness and the
	// quorum ground truth.
	h := testOps(staticHealthz(http.StatusOK), nil)

	for _, path := range []string{"/healthz", "/metrics"} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Errorf("GET %s without token = %d, want 200 (the token gates only the beats row)", path, rec.Code)
		}
	}
}

// TestPingListenerServesNoOperationsRoute pins the ops-port split: the ping
// listener is the one an operator publishes to the internet, and /metrics
// lists every beat with its last ping, so neither operations route may answer
// there, with or without a token.
func TestPingListenerServesNoOperationsRoute(t *testing.T) {
	h := mustNew(&fakeBeater{known: map[string]bool{"api": true}}, depsFor(testBeatToken, "api"))
	for _, path := range []string{"/healthz", "/metrics"} {
		for _, auth := range []string{"", "Bearer " + testBeatToken} {
			req := httptest.NewRequest(http.MethodGet, path, nil)
			if auth != "" {
				req.Header.Set("Authorization", auth)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusNotFound {
				t.Errorf("GET %s on the ping listener (auth %t) = %d, want 404", path, auth != "", rec.Code)
			}
			if strings.Contains(rec.Body.String(), "knell_") || strings.Contains(rec.Body.String(), "status") {
				t.Errorf("GET %s on the ping listener answered an operations body: %q", path, rec.Body.String())
			}
		}
	}
}

// TestEmptyBeatTokenFailsClosed pins that the zero TokenSet matches nothing,
// the bare scheme included.
func TestEmptyBeatTokenFailsClosed(t *testing.T) {
	b := &fakeBeater{known: map[string]bool{"api": true}}
	h := mustNew(b, depsFor("", b.ids()...))

	for _, auth := range []string{"", "Bearer ", "Bearer", "Bearer anything"} {
		t.Run("auth "+auth, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/api/beats/api/ping", strings.NewReader(""))
			if auth != "" {
				req.Header.Set("Authorization", auth)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("Authorization %q against an empty configured token = %d, want 401 (body %s)",
					auth, rec.Code, rec.Body.String())
			}
		})
	}
	if len(b.seen) != 0 {
		t.Errorf("recorded beats = %v, want none: an empty configured token must refuse every ping, never admit one", b.seen)
	}
}

// TestEveryRejectedMethodAnswersTheSameRefusal pins that every method but
// POST on the ping path gets the coded 405 with a truthful Allow: POST and
// records nothing. A recording GET is reachable from a link preview or
// crawler and would keep the switch armed with no heartbeat behind it.
func TestEveryRejectedMethodAnswersTheSameRefusal(t *testing.T) {
	for _, method := range []string{
		http.MethodGet, http.MethodHead, http.MethodPut, http.MethodDelete,
		http.MethodPatch, http.MethodOptions,
		// ServeMux skips path cleaning for CONNECT and routes it by
		// r.URL.Host, so it is matched by another code path.
		http.MethodConnect, "WHATEVER",
	} {
		t.Run(method, func(t *testing.T) {
			b := &fakeBeater{known: map[string]bool{"api": true}}
			h := newTestHandler(b, testBeatToken)
			req := newBeatRequest(method, "/api/beats/api/ping", nil)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			if rec.Code != http.StatusMethodNotAllowed {
				t.Errorf("%s /api/beats/api/ping = %d, want 405", method, rec.Code)
			}
			if got := rec.Header().Get("Allow"); got != "POST" {
				t.Errorf("%s /api/beats/api/ping Allow = %q, want \"POST\": a rejected method must not be told that a method which does not record a beat is permitted", method, got)
			}
			if !strings.Contains(rec.Body.String(), `"method_not_allowed"`) {
				t.Errorf("%s /api/beats/api/ping body = %q, want the coded method_not_allowed envelope", method, rec.Body.String())
			}
			if len(b.seen) != 0 {
				t.Errorf("%s /api/beats/api/ping recorded %v, want nothing recorded on a refused method", method, b.seen)
			}
		})
	}
}

// FuzzLoggedPathIsBounded pins knell's wiring of httpserver's logged-path
// bound: r.URL.Path is attacker-controlled and Logging runs before the token
// gate, so the bound is all that limits an unauthenticated caller's text in the
// log carrying the undelivered-notice warnings. It drives the assembled
// handler, so a middleware that rewrote the path before Logging is caught too.
// The seeds cover the cap from both sides and multibyte and non-UTF-8 paths.
func FuzzLoggedPathIsBounded(f *testing.F) {
	const prefix = "/api/beats/"
	f.Add("/api/beats/api/ping")
	f.Add("")
	f.Add("/")
	f.Add(prefix + strings.Repeat("a", 64))
	f.Add(prefix + strings.Repeat("a", loggedPathCap-len(prefix)))
	f.Add(prefix + strings.Repeat("a", loggedPathCap-len(prefix)+1))
	f.Add(prefix + strings.Repeat("a", 1<<20))
	f.Add(prefix + strings.Repeat("\u20ac", 200))
	f.Add(prefix + strings.Repeat("\U0001F600", 100))
	f.Add(prefix + strings.Repeat("\x80", 200))
	f.Add(strings.Repeat("\x80", 200))
	f.Fuzz(func(t *testing.T, path string) {
		// Serial by construction (the fuzz function runs one input at a time):
		// capture.Default swaps the process-global slog default, and the
		// handler must be built after it because httpserver.Logging resolves
		// slog.Default() when the chain is built.
		logs := capture.Default(t)
		h := newTestHandler(&fakeBeater{known: map[string]bool{"api": true}}, testBeatToken)

		// Built by hand rather than via a target string: httptest.NewRequest
		// panics on a target it cannot parse, and arbitrary bytes are exactly
		// the input this target exists for.
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.URL.Path = path
		h.ServeHTTP(httptest.NewRecorder(), req)

		got, ok := logs.AttrValue("http", "path")
		if !ok {
			t.Fatalf("path %q produced no access line with a path attribute: records = %v", path, logs.Records())
		}
		// The placeholder means a path POLICY broke. knell installs none, so
		// it must never appear whatever arrives.
		if got == "(path-redaction-failed)" {
			t.Fatalf("path %q logged the redaction-failure placeholder: knell installs no path policy, so nothing can fail", path)
		}
		if len(got) > loggedPathCap+len(truncationMarker) {
			t.Fatalf("path %q logged %d bytes, want at most %d: an unauthenticated caller must not size log lines", path, len(got), loggedPathCap+len(truncationMarker))
		}
		// Truncating mid-rune would put invalid UTF-8 into the log stream.
		if utf8.ValidString(path) && !utf8.ValidString(got) {
			t.Fatalf("path %q logged %q, which is not valid UTF-8: truncation must land on a rune boundary", path, got)
		}
		if len(path) <= loggedPathCap {
			if got != path {
				t.Fatalf("path %q logged as %q, want it verbatim: the bound must not cost an operator the beat id", path, got)
			}
			return
		}
		kept, cut := strings.CutSuffix(got, truncationMarker)
		if !cut {
			t.Fatalf("path %q logged as %q, want the truncation marker so an operator can tell a bounded path from a real one", path, got)
		}
		if !strings.HasPrefix(path, kept) {
			t.Fatalf("path %q logged a kept prefix %q that is not a prefix of the request path: truncation must not alter what it keeps", path, kept)
		}
	})
}

// fakeClock is a manual clock for the shutdown tests. watch.Run reads it from
// its sweep and gauge goroutines while the test advances it, so the mutex is
// what keeps these tests race-clean.
type fakeClock struct {
	now time.Time
	mu  sync.Mutex
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// deliveringNotifier is a watch.Notifier that delivers everything successfully.
// A delivered send is what flips a beat to alerted, so a watcher wired to it
// reaches the states a live deployment reaches. It counts nothing: the tests
// below assert on the exposition, which is the operator-visible ground truth.
type deliveringNotifier struct{}

func (*deliveringNotifier) BeatMissing(context.Context, string, state.Outage) error {
	return nil
}

func (*deliveringNotifier) BeatRecovered(context.Context, string, state.Outage) error {
	return nil
}

func (*deliveringNotifier) BeatOutageHistory(context.Context, string, []state.Outage) error {
	return nil
}

// scrapeExposition returns the /metrics body served through the routed handler,
// asserting the scrape itself succeeded. Called with a cancelled application
// context it doubles as the check that the exposition keeps serving through the
// drain: only the beat endpoint refuses.
func scrapeExposition(t *testing.T, h http.Handler) string {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics = %d, want 200: the exposition is the quorum ground truth and must keep serving", rec.Code)
	}
	return rec.Body.String()
}

// seriesValue reads one exposition sample by its full "name{labels}" prefix.
func seriesValue(t *testing.T, exposition, series string) (float64, bool) {
	t.Helper()
	for line := range strings.SplitSeq(exposition, "\n") {
		rest, ok := strings.CutPrefix(line, series)
		if !ok {
			continue
		}
		v, err := strconv.ParseFloat(strings.TrimSpace(rest), 64)
		if err != nil {
			t.Fatalf("parsing %q: %v", line, err)
		}
		return v, true
	}
	return 0, false
}

// mustSeriesValue is seriesValue for a sample that has to exist.
func mustSeriesValue(t *testing.T, exposition, series string) float64 {
	t.Helper()
	v, ok := seriesValue(t, exposition, series)
	if !ok {
		t.Fatalf("%s missing from the exposition:\n%s", series, exposition)
	}
	return v
}

// beatRequest sends one authenticated ping through the routed handler.
func beatRequest(t *testing.T, h http.Handler, method, path string) *httptest.ResponseRecorder {
	t.Helper()
	req := newBeatRequest(method, path, strings.NewReader(""))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// newShutdownHarness builds the routed handler over the real state machine for
// one beat on a fake clock. The returned func closes admission as the pre-drain
// hook does, the only trigger the endpoint's refusal keys on. Each caller passes
// its own beat id because the metrics registry is shared. capture.Default is
// installed before New because httpserver.Logging resolves slog.Default() as
// the chain is built, and it swaps the process-global default, so every caller
// stays serial.
func newShutdownHarness(t *testing.T, id string) (http.Handler, func(), *fakeClock, time.Time) {
	t.Helper()
	capture.Default(t)
	start := time.Unix(1_700_000_000, 0).UTC()
	clock := &fakeClock{now: start}
	loops, err := health.NewLoops(health.NewStatus(health.WithLogger(slog.New(slog.DiscardHandler))), health.LoopsOptions{})
	if err != nil {
		t.Fatal(err)
	}
	watcher, err := watch.New([]watch.Beat{{ID: id, Deadline: time.Minute}}, []watch.Service{{Name: "chat", Notifier: &deliveringNotifier{}}}, loops,
		watch.Cadence{Tick: time.Hour, SendBudget: time.Hour}, clock.Now, start, watch.Memory{})
	if err != nil {
		t.Fatal(err)
	}
	h := surface(mustNew(watcher, depsFor(testBeatToken, id)), testOps(staticHealthz(http.StatusOK), nil))
	return h, watcher.StopAccepting, clock, start
}

// assertBeatRefused drives one ping into a handler whose watcher has already
// closed admission and pins the whole refusal envelope: 503, the shutting_down
// code so a sender can tell a refusal from a 404, and no echo of the beat id —
// configured or not — so the refusal leaks as little as the 404 path does about
// which ids exist.
func assertBeatRefused(t *testing.T, h http.Handler, method, path string) {
	t.Helper()
	rec := beatRequest(t, h, method, path)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("%s %s with admission closed = %d, want 503 (body %s)", method, path, rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	if !strings.Contains(body, "shutting_down") {
		t.Errorf("503 body = %s, want the shutting_down code so a sender can tell a refusal from a 404", body)
	}
	if id, ok := strings.CutPrefix(path, "/api/beats/"); ok && strings.Contains(body, strings.TrimSuffix(id, "/ping")) {
		t.Errorf("503 body = %s, must not echo the beat id", body)
	}
}

// TestRefusedBeatLeavesMetricsUnchanged pins the exposition across the
// refusal. A ping accepted during the drain moves lastSeen, moves
// knell_beats_received_total, and republishes knell_beat_fresh as 1 — a false
// "all good" sample for the quorum rules, behind a sender that no longer exists
// (and for an alerted beat, a recovered notification queued on a channel nobody
// reads again). The tally the endpoint carries into the drain must stay the one
// watch.Run already reported.
func TestRefusedBeatLeavesMetricsUnchanged(t *testing.T) {
	const id = "webapi-shutdown-metrics"
	h, closeAdmission, clock, start := newShutdownHarness(t, id)

	receivedSeries := `knell_beats_received_total{beat="` + id + `"}`
	lastSeenSeries := `knell_beat_last_seen_timestamp_seconds{beat="` + id + `"}`
	freshSeries := `knell_beat_fresh{beat="` + id + `"}`

	// The normal path first, so the refusal below is not a handler that was
	// broken for every ping: while the app is live a ping is recorded. The
	// counter is read as a DELTA — the registry is a package-level singleton, so
	// a repeated run (go test -count=2) carries the previous run's total.
	receivedBefore, _ := seriesValue(t, scrapeExposition(t, h), receivedSeries)
	if rec := beatRequest(t, h, http.MethodPost, beatPath(id)); rec.Code != http.StatusNoContent {
		t.Fatalf("POST %s before cancellation = %d, want 204 (body %s)", beatPath(id), rec.Code, rec.Body.String())
	}
	exposition := scrapeExposition(t, h)
	if got := mustSeriesValue(t, exposition, receivedSeries); got != receivedBefore+1 {
		t.Fatalf("%s after one live ping = %v, want %v", receivedSeries, got, receivedBefore+1)
	}
	if got := mustSeriesValue(t, exposition, lastSeenSeries); got != float64(start.Unix()) {
		t.Fatalf("%s after one live ping = %v, want %d", lastSeenSeries, got, start.Unix())
	}

	// Publish the beat overdue, the state a sweep leaves behind for a silent
	// beat: it is the sample the quorum rules alert on, and the one an accepted
	// ping would flip back to 1.
	obs.SetBeatFresh(id, false)
	// Advance the clock so a recorded ping would be VISIBLE in lastSeen rather
	// than landing on the same second as the live one.
	clock.advance(time.Hour)

	// The composition root's pre-drain close, and the only trigger the
	// refusal may key on.
	closeAdmission()

	assertBeatRefused(t, h, http.MethodPost, beatPath(id))

	// Nothing may have moved: this is the tally watch.Run already reported.
	exposition = scrapeExposition(t, h)
	if got := mustSeriesValue(t, exposition, receivedSeries); got != receivedBefore+1 {
		t.Errorf("%s after a refused ping = %v, want it still %v: a refused ping must not be counted",
			receivedSeries, got, receivedBefore+1)
	}
	if got := mustSeriesValue(t, exposition, lastSeenSeries); got != float64(start.Unix()) {
		t.Errorf("%s after a refused ping = %v, want it still %d: a refused ping must not move lastSeen",
			lastSeenSeries, got, start.Unix())
	}
	if got := mustSeriesValue(t, exposition, freshSeries); got != 0 {
		t.Errorf("%s after a refused ping = %v, want it still 0: a refused ping must not republish a silent beat as fresh, which is exactly the sample the quorum rules read",
			freshSeries, got)
	}
}

// TestRefusedUnknownBeatMintsNoSeries pins label cardinality on the refusal
// path: an unknown id is a metric label an unauthenticated caller controls, so a
// refused ping must mint no series at all, exactly like the 404 path it replaces
// during the drain.
func TestRefusedUnknownBeatMintsNoSeries(t *testing.T) {
	const id = "webapi-shutdown-ghost-guard"
	const ghost = "webapi-shutdown-ghost-unknown"
	h, closeAdmission, _, _ := newShutdownHarness(t, id)

	closeAdmission()

	// A token-holder's unknown id is answered as unknown without asking the
	// watcher.
	if rec := beatRequest(t, h, http.MethodPost, beatPath(ghost)); rec.Code != http.StatusNotFound {
		t.Fatalf("POST %s = %d, want 404 (body %s)", beatPath(ghost), rec.Code, rec.Body.String())
	}
	if exposition := scrapeExposition(t, h); strings.Contains(exposition, ghost) {
		t.Errorf("exposition mentions %s: a refused ping must mint no series, like the 404 path", ghost)
	}
}

// httpRequestSeries returns every knell_http_requests_total label-set present in
// the exposition, keyed by its raw "{...}" text. Used to assert what the metric
// CAN grow into, not just what one request recorded.
func httpRequestSeries(exposition string) map[string]bool {
	out := map[string]bool{}
	for line := range strings.SplitSeq(exposition, "\n") {
		if !strings.HasPrefix(line, "knell_http_requests_total{") {
			continue
		}
		labels, _, ok := strings.Cut(line, " ")
		if !ok {
			continue
		}
		out[labels] = true
	}
	return out
}

// TestRefusedPingIsVisibleInTheRequestCounter pins the request metric's purpose:
// knell_beats_received_total counts accepted pings only, so each refusal (a
// rotated token's 401, a misspelled id's 404, a wrong method's 405, a 503 during
// the drain) needs its own method, path and status series to be alertable before
// a missing notice arrives a deadline later. Each case also records no beat.
// An answer on the row carries the row's pattern; a miss or a wrong method
// matches no row and is counted as unmatched.
func TestRefusedPingIsVisibleInTheRequestCounter(t *testing.T) {
	const id = "api"
	const row = `path="/api/beats/{id}/ping"`
	const unmatched = `path="` + unmatchedPathLabel + `"`

	tests := map[string]struct {
		token      string
		method     string
		path       string
		wantSeries string
		wantStatus int
		wantSeen   int
		closed     bool
	}{
		"accepted ping": {
			token: testBeatToken, method: http.MethodPost, path: beatPath(id),
			wantStatus: http.StatusNoContent, wantSeen: 1,
			wantSeries: `knell_http_requests_total{method="POST",` + row + `,status="204"}`,
		},
		"unauthorized ping": {
			token: "a-different-token-entirely", method: http.MethodPost, path: beatPath(id),
			wantStatus: http.StatusUnauthorized,
			wantSeries: `knell_http_requests_total{method="POST",` + row + `,status="401"}`,
		},
		"unknown beat id": {
			token: testBeatToken, method: http.MethodPost, path: beatPath("ghost"),
			wantStatus: http.StatusNotFound,
			wantSeries: `knell_http_requests_total{method="POST",` + row + `,status="404"}`,
		},
		"nested beat path": {
			token: testBeatToken, method: http.MethodPost, path: beatPath(id) + "/x",
			wantStatus: http.StatusNotFound,
			wantSeries: `knell_http_requests_total{method="POST",` + unmatched + `,status="404"}`,
		},
		"head refused": {
			token: testBeatToken, method: http.MethodHead, path: beatPath(id),
			wantStatus: http.StatusMethodNotAllowed,
			wantSeries: `knell_http_requests_total{method="HEAD",` + unmatched + `,status="405"}`,
		},
		"get refused": {
			token: testBeatToken, method: http.MethodGet, path: beatPath(id),
			wantStatus: http.StatusMethodNotAllowed,
			wantSeries: `knell_http_requests_total{method="GET",` + unmatched + `,status="405"}`,
		},
		"ping during drain": {
			token: testBeatToken, closed: true, method: http.MethodPost, path: beatPath(id),
			wantStatus: http.StatusServiceUnavailable,
			wantSeries: `knell_http_requests_total{method="POST",` + row + `,status="503"}`,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			b := &fakeBeater{known: map[string]bool{id: true}, closed: tt.closed}
			h := newTestHandler(b, tt.token)

			// Deltas, not absolutes: the registry is a package-level singleton
			// shared by the whole test binary (and by a -count=2 rerun).
			before, _ := seriesValue(t, scrapeExposition(t, h), tt.wantSeries)

			req := newBeatRequest(tt.method, tt.path, strings.NewReader(""))
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tt.wantStatus {
				t.Fatalf("%s %s = %d, want %d (body %s)", tt.method, tt.path, rec.Code, tt.wantStatus, rec.Body.String())
			}

			exposition := scrapeExposition(t, h)
			got, ok := seriesValue(t, exposition, tt.wantSeries)
			if !ok {
				t.Fatalf("%s missing from the exposition after %s %s answered %d: this refusal class is unalertable without it\n%s",
					tt.wantSeries, tt.method, tt.path, tt.wantStatus, exposition)
			}
			if got != before+1 {
				t.Errorf("%s = %v, want %v (one request, one increment)", tt.wantSeries, got, before+1)
			}
			if len(b.seen) != tt.wantSeen {
				t.Errorf("recorded beats = %v, want %d: the request counter must not change what gets recorded", b.seen, tt.wantSeen)
			}
		})
	}
}

// hostileRequest is one caller-controlled method/path pair driven at the routed
// handler to see whether either value can reach a metric label.
type hostileRequest struct{ method, path string }

// hostileRequestSet is the caller-controlled traffic the cardinality guard
// drives. Every token below is distinct, so a naive implementation mints a new
// series per request and the assertions fail loudly rather than subtly.
func hostileRequestSet() []hostileRequest {
	var hostile []hostileRequest
	add := func(method, path string) {
		hostile = append(hostile, hostileRequest{method, path})
	}
	for i := range 12 {
		suffix := strconv.Itoa(i)
		// Distinct beat ids: all must collapse onto the row's TEMPLATE,
		// known and unknown alike (an unknown id answers 404 and must mint
		// nothing, the same rule that protects the per-beat series).
		add(http.MethodPost, beatPath("ghost"+suffix))
		// Distinct method tokens on the row's path.
		add("XYZZY"+suffix, "/api/beats/api/ping")
		// Distinct unmatched paths: scanner traffic.
		add(http.MethodGet, "/wp-admin/"+suffix+"/setup.php")
		// A distinct method AND a distinct unmatched path at once.
		add("BLARG"+suffix, "/nope/"+suffix)
	}
	// Percent-encoded and traversal-shaped spellings of a real route: r.URL.Path
	// varies without bound while the pattern does not.
	add(http.MethodPost, "/api/beats/%61pi/ping")
	add(http.MethodGet, "/api/beats/a%2Fb/ping")
	add(http.MethodGet, "//healthz")
	add(http.MethodGet, "/./metrics")
	// A 300-byte method token: LENGTH must not widen the label set either, and
	// no local middleware caps it any more — the closed method set is what
	// buckets it, exactly as it buckets a short bogus token.
	add(strings.Repeat("A", 300), "/api/beats/api/ping")
	// A lowercase spelling of a standard method is NOT that method (methods are
	// case-sensitive, RFC 9110 §9.1), so it must bucket rather than hand a
	// caller a second spelling of the GET series.
	add("get", "/api/beats/api/ping")
	return hostile
}

// assertNoCallerTokens pins that nothing a caller sent appears ANYWHERE in the
// exposition. This catches a label leak even if the per-series membership checks
// were relaxed.
func assertNoCallerTokens(t *testing.T, exposition string, requests []hostileRequest, allowedMethods, allowedPaths map[string]bool) {
	t.Helper()
	for _, req := range requests {
		for _, token := range []string{req.method, req.path} {
			if !allowedMethods[token] && !allowedPaths[token] && strings.Contains(exposition, token) {
				t.Errorf("exposition contains the caller-supplied token %q: a request value reached a metric label\n%s", token, exposition)
			}
		}
	}
}

// assertRequestSeriesVocabulary pins that every series, pre-existing or new, is
// spelled from the closed method set crossed with the route table.
func assertRequestSeriesVocabulary(t *testing.T, series, allowedMethods, allowedPaths map[string]bool) {
	t.Helper()
	for s := range series {
		labels := strings.TrimSuffix(strings.TrimPrefix(s, "knell_http_requests_total{"), "}")
		for pair := range strings.SplitSeq(labels, ",") {
			name, value, ok := strings.Cut(pair, "=")
			if !ok {
				t.Errorf("unparseable label pair %q in %q", pair, s)
				continue
			}
			value = strings.Trim(value, `"`)
			switch name {
			case "method":
				if !allowedMethods[value] {
					t.Errorf("series %s carries method=%q, which is not one the route table can produce: an unauthenticated caller can mint series without bound", s, value)
				}
			case "path":
				if !allowedPaths[value] {
					t.Errorf("series %s carries path=%q, which is not a registered route template", s, value)
				}
			}
		}
	}
}

// TestRequestMetricLabelsBoundedByTheRouteTable is the cardinality guard on the
// request counter. httpserver.Logging sits outside the API, so the route-metric
// hook sees UNAUTHENTICATED input, and a minted series is permanent. Labels must
// be bounded by the route table plus a closed method set: the path collapses onto
// a row's template or "unmatched", and httpserver keeps the nine standard methods
// and buckets every other token into "other".
func TestRequestMetricLabelsBoundedByTheRouteTable(t *testing.T) {
	// The complete label vocabulary knell's surface can produce: httpserver's
	// closed method set (nine standard methods plus the "other" bucket) crossed
	// with this route table's templates plus the "unmatched" marker. Anything
	// outside this is a caller-controlled value that reached a label.
	allowedMethods := map[string]bool{
		http.MethodGet: true, http.MethodHead: true, http.MethodPost: true,
		http.MethodPut: true, http.MethodDelete: true, http.MethodConnect: true,
		http.MethodOptions: true, http.MethodTrace: true, http.MethodPatch: true,
		otherMethodLabel: true,
	}
	allowedPaths := map[string]bool{
		"/api/beats/{id}/ping": true, "/api/openapi.json": true, "/api/reference": true, "/.well-known/api-catalog": true,
		"/healthz": true, "/metrics": true,
		unmatchedPathLabel: true,
	}

	b := &fakeBeater{known: map[string]bool{"api": true}}
	h := newTestHandler(b, testBeatToken)
	before := httpRequestSeries(scrapeExposition(t, h))

	hostile := hostileRequestSet()
	for _, req := range hostile {
		beatRequest(t, h, req.method, req.path)
	}

	exposition := scrapeExposition(t, h)
	after := httpRequestSeries(exposition)

	assertNoCallerTokens(t, exposition, hostile, allowedMethods, allowedPaths)
	assertRequestSeriesVocabulary(t, after, allowedMethods, allowedPaths)

	// The vocabulary can produce at most 10 methods x 7 paths x the handful of
	// statuses knell answers; the hostile requests above must land inside that,
	// not grow it. The bound is deliberately loose — the membership checks above
	// are the precise guard, this catches unbounded GROWTH regardless of
	// spelling.
	const maxNewSeries = 8
	if grew := len(after) - len(before); grew > maxNewSeries {
		t.Errorf("%d hostile requests added %d new series (want at most %d): the label set must be bounded by the route table, not by the caller\n%s",
			len(hostile), grew, maxNewSeries, exposition)
	}
}

// TestUnroutedRequestsAreCountedUnderTheCollapsedSeries pins the unmatched case
// of httpserver's labels as knell wires them: a request matching no route is
// still counted, its path collapsed to "unmatched" and its method kept. A hook
// that skipped unmatched requests would hide scanner floods and misrouted
// senders from the series knell's alert rules read. The method stays because
// the method set is closed, so a 404 flood stays visible per method.
func TestUnroutedRequestsAreCountedUnderTheCollapsedSeries(t *testing.T) {
	tests := map[string]struct {
		method, path string
		wantMethod   string
		wantStatus   string
	}{
		// Scanner traffic: no row matches, so the API answers the not_found
		// envelope and the path label is unmatched.
		"off-route probe": {
			method: http.MethodGet, path: "/wp-admin/setup.php",
			wantMethod: http.MethodGet, wantStatus: "404",
		},
		// An unrouted request whose METHOD is also caller-chosen text: the path
		// collapses and the method buckets, so the pair stays bounded on both
		// axes without either one disappearing.
		"off-route probe with a bogus method": {
			method: "XYZZY", path: "/nope",
			wantMethod: otherMethodLabel, wantStatus: "404",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			b := &fakeBeater{known: map[string]bool{"api": true}}
			h := newTestHandler(b, testBeatToken)
			want := `knell_http_requests_total{method="` + tt.wantMethod +
				`",path="` + unmatchedPathLabel + `",status="` + tt.wantStatus + `"}`
			// Deltas, not absolutes: the registry is a package-level singleton
			// shared by the whole test binary (and by a -count=2 rerun).
			before, _ := seriesValue(t, scrapeExposition(t, h), want)

			if rec := beatRequest(t, h, tt.method, tt.path); rec.Code != http.StatusNotFound && rec.Code != http.StatusMethodNotAllowed {
				t.Fatalf("%s %s = %d, want an unrouted refusal (body %s)", tt.method, tt.path, rec.Code, rec.Body.String())
			}
			got, ok := seriesValue(t, scrapeExposition(t, h), want)
			if !ok {
				t.Fatalf("%s missing from the exposition after %s %s: unrouted traffic is unalertable without it", want, tt.method, tt.path)
			}
			if got != before+1 {
				t.Errorf("%s = %v, want %v (one unrouted request, one increment)", want, got, before+1)
			}
		})
	}
}

// TestAccessLogMethodIsBoundedForRefusedRequests pins httpserver's method bound
// as knell wires it. net/http accepts any token as a method, bounded only by
// the server's header read limit (MaxHeaderBytes + 4096, about 12.5 KiB here),
// and Logging runs before the token gate, so without the bound one caller
// writes kilobytes of its own text into every access line and pushes the
// lost-notice WARNs out of the retained log window.
func TestAccessLogMethodIsBoundedForRefusedRequests(t *testing.T) {
	// Serial (no t.Parallel): capture.Default swaps the process-global slog
	// default, and must be installed BEFORE New, because httpserver.Logging
	// resolves slog.Default() when the chain is built.
	logs := capture.Default(t)
	h := newTestHandler(&fakeBeater{known: map[string]bool{"api": true}}, testBeatToken)

	overlong := strings.Repeat("A", 300)

	// Both subtests share the capture above, so neither may take t.Parallel.
	t.Run("overlong method is bounded", func(t *testing.T) {
		rec := beatRequest(t, h, overlong, "/api/beats/api/ping")

		// The refusal is the row path's 405 with a truthful Allow. It also gates the access-line assertions below: a request refused
		// somewhere else writes a line about something else.
		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("%d-byte bogus method = %d, want 405 (body %s)", len(overlong), rec.Code, rec.Body.String())
		}
		if got := rec.Header().Get("Allow"); got != "POST" {
			t.Errorf("Allow = %q, want \"POST\": bounding the logged method must not change the refusal", got)
		}

		// The logged method is the placeholder, never the caller's bytes.
		if !logs.HasAttr("http", "method", overlongMethodMarker) {
			t.Errorf("access line does not report method=%s; records = %v", overlongMethodMarker, logs.Records())
		}
		if logs.HasAttr("http", "method", overlong) {
			t.Errorf("access line carries the caller's %d-byte method verbatim: an unauthenticated caller writes the text of knell's own log lines; records = %v",
				len(overlong), logs.Records())
		}
	})

	// A real method passes through untouched: this is a bound, not a rewrite.
	t.Run("real method passes through", func(t *testing.T) {
		rec := beatRequest(t, h, http.MethodPost, "/api/beats/api/ping")
		if rec.Code != http.StatusNoContent {
			t.Fatalf("post known = %d, want 204 (body %s)", rec.Code, rec.Body.String())
		}
		if !logs.HasAttr("http", "method", http.MethodPost) {
			t.Errorf("access line does not report method=POST for an ordinary ping; records = %v", logs.Records())
		}
	})
}

// TestAccessLogClientIPResolvesOnlyThroughTrustedProxies pins that
// Deps.TrustedProxies reaches httpserver.WithClientIP: config pins the parsing
// and httpserver the spoof model, so neither sees a field that never arrives.
// The trusted half proves the set reaches the option; the empty half pins the
// spoof-proof default an unset TRUSTED_PROXIES keeps.
func TestAccessLogClientIPResolvesOnlyThroughTrustedProxies(t *testing.T) {
	// Serial (no t.Parallel): capture.Default swaps the process-global slog
	// default, and must be installed BEFORE New, because httpserver.Logging
	// resolves slog.Default() when the chain is built.
	logs := capture.Default(t)

	trusted, invalid := httpserver.ParseCIDRs([]string{"192.0.2.1"})
	if len(invalid) > 0 {
		t.Fatalf("ParseCIDRs rejected the entries at indexes %v; the fixture must be a valid trusted-proxy set", invalid)
	}
	b := &fakeBeater{known: map[string]bool{"api": true}}
	h := mustNew(b, withProxies(depsFor(testBeatToken, b.ids()...), trusted))

	// httptest.NewRequest's RemoteAddr is 192.0.2.1:1234, the proxy above, so the forwarded header is a trusted proxy's own report of the sender.
	req := newBeatRequest(http.MethodPost, "/api/beats/api/ping", strings.NewReader(""))
	req.Header.Set("X-Forwarded-For", "203.0.113.7")
	proxied := httptest.NewRecorder()
	h.ServeHTTP(proxied, req)
	if proxied.Code != http.StatusNoContent {
		t.Fatalf("proxied ping = %d, want 204: the fixture must reach the access log through a recorded beat (body %s)", proxied.Code, proxied.Body.String())
	}
	if !logs.HasAttr("http", "client_ip", "203.0.113.7") {
		t.Errorf("access line does not resolve client_ip through the trusted proxy's X-Forwarded-For: an unwired Deps.TrustedProxies leaves every proxied access line naming the proxy; records = %v", logs.Records())
	}

	// The same request with NO trusted set must report the socket peer.
	bare := capture.Default(t)
	plain := mustNew(b, depsFor(testBeatToken, b.ids()...))
	spoofed := newBeatRequest(http.MethodPost, "/api/beats/api/ping", strings.NewReader(""))
	spoofed.Header.Set("X-Forwarded-For", "203.0.113.7")
	plain.ServeHTTP(httptest.NewRecorder(), spoofed)

	if !bare.HasAttr("http", "client_ip", "192.0.2.1") {
		t.Errorf("access line with no trusted set does not report the socket peer; records = %v", bare.Records())
	}
	if bare.HasAttr("http", "client_ip", "203.0.113.7") {
		t.Errorf("access line honors X-Forwarded-For with no trusted proxies: any caller can then choose the address knell attributes its 401s to; records = %v", bare.Records())
	}
}

// The label and marker vocabulary httpserver produces, restated here because these
// tests assert on the exposition and the access line an operator reads. The
// library applies the derivation (WithRecordRouteMetric), not exported strings, so if a
// version bump ever changed one of them, these assertions are where knell finds
// out — which is the point of naming them rather than inlining the literals.
const (
	// otherMethodLabel is the bucket every non-standard method collapses into.
	otherMethodLabel = "other"
	// unmatchedPathLabel is the path label for a request that matched no route.
	// There is deliberately no method twin: only the path collapses.
	unmatchedPathLabel = "unmatched"
	// overlongMethodMarker replaces a method over httpserver's 24-byte log cap.
	// Unforgeable: parentheses are not token characters, so net/http answers a
	// request line spelling it 400 before a handler runs.
	overlongMethodMarker = "(overlong)"
	// truncationMarker is what httpserver appends to a path its cap cut.
	truncationMarker = "...(truncated)"
)

// apiWireVersion is the Wire-Version the ping API answers its own rows with,
// read from its document row under host, a name the handler lists.
func apiWireVersion(t *testing.T, h http.Handler, host string) string {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/api/openapi.json", nil)
	req.Host = host
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/openapi.json = %d, want 200 (body %s)", rec.Code, rec.Body.String())
	}
	return rec.Header().Get("Wire-Version")
}

// hostEntries splits ALLOWED_HOSTS as config.Load does, for New to build the
// ping policy from, so these tests exercise the policy shape knell actually
// serves (IP addresses and localhost admitted, the ALLOWED_HOSTS-naming 403).
// It fails on an entry the policy would drop: the fixture must be usable.
func hostEntries(t *testing.T, entries string) []string {
	t.Helper()
	split := httpserver.SplitHostSetting(entries)
	if _, refused := httpserver.ParseHostSetting("ALLOWED_HOSTS", split); len(refused.Setting) > 0 {
		t.Fatalf("ParseHostSetting(%q) refused the entries at indexes %v; the fixture must be usable", entries, refused.Setting)
	}
	return split
}

// opsHostPolicy builds the ops listener's policy as config.Load does: the same
// entries with no option.
func opsHostPolicy(t *testing.T, entries string) *httpserver.HostPolicy {
	t.Helper()
	policy, refused := httpserver.ParseHostSetting("ALLOWED_HOSTS", httpserver.SplitHostSetting(entries))
	if len(refused.Setting) > 0 {
		t.Fatalf("ParseHostSetting(%q) refused the entries at indexes %v; the fixture must be usable", entries, refused.Setting)
	}
	return policy
}

// TestHostAllowlistBreaksDNSRebinding pins the one defense that stops a
// rebinding page from reading knell's state under the attacker's hostname. The
// attack request is indistinguishable from a legitimate one by every OTHER check
// knell runs on /healthz, /metrics and the API document: the bearer gate
// covers the beats row only, and those must stay reachable without a token.
// Only the textual Host check refuses it, because the attacker controls what
// their hostname resolves to but not what the browser puts in Host — and the
// ping case below proves the allowlist answers before the route's own refusals.
func TestHostAllowlistBreaksDNSRebinding(t *testing.T) {
	b := &fakeBeater{known: map[string]bool{"api": true}}
	hosts := hostEntries(t, "knell.example")
	h := surface(mustNew(b, withHosts(depsFor(testBeatToken, b.ids()...), hosts)),
		testOps(staticHealthz(http.StatusOK), opsHostPolicy(t, "knell.example")))

	tests := map[string]struct {
		host       string
		path       string
		method     string // empty = POST
		remoteAddr string
		localAddr  string // the listener address http.Server records; empty = none
		wantStatus int
		wantSeen   int
	}{
		"allowed host records a beat":   {host: "knell.example", path: "/api/beats/api/ping", wantStatus: http.StatusNoContent, wantSeen: 1},
		"allowed host with port":        {host: "knell.example:9190", path: "/api/beats/api/ping", wantStatus: http.StatusNoContent, wantSeen: 1},
		"allowed host case-insensitive": {host: "KNELL.example", path: "/api/beats/api/ping", wantStatus: http.StatusNoContent, wantSeen: 1},
		"foreign host refused on beat":  {host: "attacker.example", path: "/api/beats/api/ping", wantStatus: http.StatusForbidden},
		// A non-canonical spelling under a foreign Host: the Host policy answers
		// FIRST, so this is host_not_allowed, not CanonicalPaths' 400. Pins
		// that CanonicalPaths stays INSIDE the Host middleware New chains.
		"foreign host refused on a non-canonical beat path": {host: "attacker.example", path: "/api/beats/api/ping//", wantStatus: http.StatusForbidden},
		"allowed host reads the document":                   {host: "knell.example", path: "/api/openapi.json", method: http.MethodGet, wantStatus: http.StatusOK},
		"foreign host refused on the document":              {host: "attacker.example", path: "/api/openapi.json", method: http.MethodGet, wantStatus: http.StatusForbidden},
		"foreign host refused on metrics":                   {host: "attacker.example", path: "/metrics", wantStatus: http.StatusForbidden},
		"foreign host refused on healthz":                   {host: "attacker.example", path: "/healthz", wantStatus: http.StatusForbidden},
		"allowed host serves metrics":                       {host: "knell.example", path: "/metrics", method: http.MethodGet, wantStatus: http.StatusOK},
		"allowed host serves healthz":                       {host: "knell.example", path: "/healthz", method: http.MethodGet, wantStatus: http.StatusOK},
		// The loopback carve-out is what keeps the baked `knell health` probe,
		// which GETs /healthz on loopback, working under an allowlist of
		// browser-facing names. Both halves must be loopback: a rebinding
		// request carries the attacker's hostname, and a remote client forging
		// Host: 127.0.0.1 is not a loopback socket peer.
		"loopback probe exempt": {host: "127.0.0.1:9191", path: "/healthz", method: http.MethodGet, remoteAddr: "127.0.0.1:54321", wantStatus: http.StatusOK},
		// OPS_LISTEN_ADDR=localhost:9191 makes the probe send Host localhost.
		"localhost probe exempt": {host: "localhost:9191", path: "/healthz", method: http.MethodGet, remoteAddr: "127.0.0.1:54321", wantStatus: http.StatusOK},
		// When OPS_LISTEN_ADDR names one address that is neither loopback nor
		// unspecified, the probe connects from and to that address, so the
		// carve-out admits a peer at the listener's own address whose Host is
		// that address, without the address in ALLOWED_HOSTS.
		"single-address probe exempt": {host: "192.0.2.10:9191", path: "/healthz", method: http.MethodGet, remoteAddr: "192.0.2.10:54321", localAddr: "192.0.2.10:9191", wantStatus: http.StatusOK},
		// A peer that is not the listener's own address cannot borrow the
		// carve-out by sending its own IP as Host.
		"peer at another address refused": {host: "192.0.2.10:9191", path: "/healthz", method: http.MethodGet, remoteAddr: "192.0.2.10:54321", localAddr: "192.0.2.20:9191", wantStatus: http.StatusForbidden},
		// A host-name OPS_LISTEN_ADDR makes the probe send that name as Host, and
		// only an IP-literal Host is exempt, so the name must be listed.
		"host-name probe refused when unlisted": {host: "knell.lan:9191", path: "/healthz", method: http.MethodGet, remoteAddr: "192.0.2.10:54321", localAddr: "192.0.2.10:9191", wantStatus: http.StatusForbidden},
		// The ops port admits a remote scraper only by a listed name, so a
		// localhost, loopback or other IP-address Host from a remote peer is
		// refused there.
		"forged loopback host refused on healthz":  {host: "127.0.0.1:9191", path: "/healthz", method: http.MethodGet, remoteAddr: "203.0.113.7:44444", wantStatus: http.StatusForbidden},
		"forged localhost host refused on healthz": {host: "localhost:9191", path: "/healthz", method: http.MethodGet, remoteAddr: "203.0.113.7:44444", wantStatus: http.StatusForbidden},
		"unlisted address refused on metrics":      {host: "192.0.2.10:9191", path: "/metrics", method: http.MethodGet, remoteAddr: "203.0.113.7:44444", wantStatus: http.StatusForbidden},
		// The ping port admits an IP-address or localhost Host (WithDirectHosts),
		// so a job that pings knell directly needs no entry; any other name stays
		// under the list.
		"address host records a beat":   {host: "192.0.2.10:9190", path: "/api/beats/api/ping", remoteAddr: "203.0.113.7:44444", wantStatus: http.StatusNoContent, wantSeen: 1},
		"localhost host records a beat": {host: "localhost:9190", path: "/api/beats/api/ping", remoteAddr: "203.0.113.7:44444", wantStatus: http.StatusNoContent, wantSeen: 1},
		"loopback host records a beat":  {host: "127.0.0.1:9190", path: "/api/beats/api/ping", remoteAddr: "203.0.113.7:44444", wantStatus: http.StatusNoContent, wantSeen: 1},
		"malformed host cannot match":   {host: "knell.example:notaport", path: "/api/beats/api/ping", wantStatus: http.StatusForbidden},
		"bracketed hostname is refused": {host: "[knell.example]", path: "/api/beats/api/ping", wantStatus: http.StatusForbidden},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			before := len(b.seen)
			method := tt.method
			if method == "" {
				method = http.MethodPost
			}
			req := newBeatRequest(method, tt.path, nil)
			req.Host = tt.host
			if tt.remoteAddr != "" {
				req.RemoteAddr = tt.remoteAddr
			}
			if tt.localAddr != "" {
				local, err := net.ResolveTCPAddr("tcp", tt.localAddr)
				if err != nil {
					t.Fatalf("local address %q: %v", tt.localAddr, err)
				}
				req = req.WithContext(context.WithValue(req.Context(), http.LocalAddrContextKey, local))
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			if rec.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d (body %s)", rec.Code, tt.wantStatus, rec.Body.String())
			}
			if tt.wantStatus == http.StatusForbidden && !strings.Contains(rec.Body.String(), "host_not_allowed") {
				t.Errorf("body = %s, want the host_not_allowed coded envelope naming ALLOWED_HOSTS", rec.Body.String())
			}
			if got := len(b.seen) - before; got != tt.wantSeen {
				t.Errorf("recorded beats = %d, want %d: a refused Host must never feed the switch", got, tt.wantSeen)
			}
		})
	}
}

// TestUnsetAllowedHostsAnswersDirectHosts pins the ping port with
// ALLOWED_HOSTS unset: a job pinging by IP address or as localhost is recorded,
// from loopback or a remote peer, and a remote job pinging by any other name
// gets 403 host_not_allowed until the name is listed.
func TestUnsetAllowedHostsAnswersDirectHosts(t *testing.T) {
	b := &fakeBeater{known: map[string]bool{"api": true}}
	h := mustNew(b, withHosts(depsFor(testBeatToken, b.ids()...), hostEntries(t, "")))
	tests := []struct {
		host, peer string
		want       int
	}{
		{"192.0.2.10:9190", "203.0.113.7:44444", http.StatusNoContent},
		{"[2001:db8::1]:9190", "203.0.113.7:44444", http.StatusNoContent},
		{"localhost:9190", "127.0.0.1:44444", http.StatusNoContent},
		{"localhost:9190", "203.0.113.7:44444", http.StatusNoContent},
		{"knell:9190", "203.0.113.7:44444", http.StatusForbidden},
	}
	for _, tt := range tests {
		req := newBeatRequest(http.MethodPost, "/api/beats/api/ping", nil)
		req.Host = tt.host
		req.RemoteAddr = tt.peer
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != tt.want {
			t.Errorf("ping as %q from %s = %d, want %d (body %s)", tt.host, tt.peer, rec.Code, tt.want, rec.Body.String())
		}
		if tt.want == http.StatusForbidden && !strings.Contains(rec.Body.String(), "host_not_allowed") {
			t.Errorf("ping as %q from %s body = %s, want host_not_allowed", tt.host, tt.peer, rec.Body.String())
		}
	}
	if len(b.seen) != 4 {
		t.Errorf("recorded beats = %d, want 4, one per admitted ping", len(b.seen))
	}
}

// scrapeAs is scrapeExposition with an explicit Host, so a handler under an
// ACTIVE allowlist can still be scraped by the test: scrapeExposition sends
// httptest's default Host, which the allowlist refuses.
func scrapeAs(t *testing.T, h http.Handler, host string) string {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	req.Host = host
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics as %q = %d, want 200", host, rec.Code)
	}
	return rec.Body.String()
}

// TestHostRefusalKeepsTheStandardEnvelope pins where the Host allowlist sits in
// the chain: inside the standard wrappers and outside CanonicalPaths, so the
// 403 keeps SecurityHeaders and Cache-Control: no-store and passes through
// httpserver.Logging. Hoisted above Logging, a rebinding attempt would vanish
// from the access log and the request counter while every other test passed.
func TestHostRefusalKeepsTheStandardEnvelope(t *testing.T) {
	b := &fakeBeater{known: map[string]bool{"api": true}}
	hosts := hostEntries(t, "knell.example")
	h := surface(mustNew(b, withHosts(depsFor(testBeatToken, b.ids()...), hosts)),
		testOps(staticHealthz(http.StatusOK), opsHostPolicy(t, "knell.example")))

	// The refusal happens before the mux routes, so the path label is the
	// "unmatched" marker rather than a row template — which is why the cause
	// is also counted by reason on knell's own pre-route refusal counter.
	const (
		series       = `knell_http_requests_total{method="POST",path="unmatched",status="403"}`
		reasonSeries = `knell_pre_route_refusals_total{reason="host_not_allowed"}`
	)
	baseline := scrapeAs(t, h, "knell.example")
	before, _ := seriesValue(t, baseline, series)
	reasonBefore := mustSeriesValue(t, baseline, reasonSeries)

	req := newBeatRequest(http.MethodPost, "/api/beats/api/ping", nil)
	req.Host = "attacker.example"
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want 403 (body %s)", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Cache-Control"); got != "no-store" {
		t.Errorf("Cache-Control = %q, want no-store: the host refusal must stay INSIDE httpserver.NoStore", got)
	}
	if rec.Header().Get("X-Content-Type-Options") == "" {
		t.Errorf("host refusal lost SecurityHeaders: %v", rec.Header())
	}
	if got, want := rec.Header().Get("Wire-Version"), apiWireVersion(t, h, "knell.example"); got == "" || got != want {
		t.Errorf("host refusal Wire-Version = %q, want the API's %q: the writers in front of the API must refuse through its responder, so a client reads the code as its operation's", got, want)
	}
	after := scrapeAs(t, h, "knell.example")
	if got, ok := seriesValue(t, after, series); !ok || got <= before {
		t.Errorf("%s did not move (%v -> %v, present=%v): a refused Host must stay visible to a scrape",
			series, before, got, ok)
	}
	if got := mustSeriesValue(t, after, reasonSeries); got != reasonBefore+1 {
		t.Errorf("%s = %v, want %v: in the unmatched bucket a rebinding attempt is indistinguishable from a port scan unless its cause is counted",
			reasonSeries, got, reasonBefore+1)
	}
	if len(b.seen) != 0 {
		t.Errorf("recorded beats = %v, want none", b.seen)
	}
}

// TestThrottledAuthFailureWritesNoAccessLine pins that a throttled attempt
// writes no Info access line, so a guessing run at wire speed cannot push
// knell's permanently-lost-notice WARNs out of the retained log window: the
// unthrottled attempts each leave one Info line, and the throttled ones only
// Debug lines.
func TestThrottledAuthFailureWritesNoAccessLine(t *testing.T) {
	// Serial (no t.Parallel): capture.Default swaps the process-global slog
	// default, and must be installed BEFORE New, because httpserver.Logging
	// resolves slog.Default() when the chain is built.
	logs := capture.Default(t)
	h := newTestHandler(&fakeBeater{known: map[string]bool{"api": true}}, testBeatToken)

	badBearer := func() int {
		req := httptest.NewRequest(http.MethodPost, "/api/beats/api/ping", strings.NewReader(""))
		req.Header.Set("Authorization", "Bearer wrong")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec.Code
	}

	// The burst reaches the handler, so each of these IS logged: the bound is on
	// the flood, not on reporting a failed authentication at all.
	for i := range failuresPerKey {
		if got := badBearer(); got != http.StatusUnauthorized {
			t.Fatalf("attempt %d = %d, want 401", i+1, got)
		}
	}
	if got := logs.CountLevel(slog.LevelInfo, "http"); got != failuresPerKey {
		t.Fatalf("Info access lines after %d unthrottled 401s = %d, want %d: a refused ping must still be greppable",
			failuresPerKey, got, failuresPerKey)
	}

	const flood = 50
	for i := range flood {
		if got := badBearer(); got != http.StatusTooManyRequests {
			t.Fatalf("throttled attempt %d = %d, want 429", i+1, got)
		}
	}
	if got := logs.CountLevel(slog.LevelInfo, "http"); got != failuresPerKey {
		t.Errorf("%d throttled attempts added %d Info access lines, want 0: a guessing run past its limit must not write knell's log at wire speed",
			flood, got-failuresPerKey)
	}
	if got := logs.CountLevel(slog.LevelDebug, "http"); got != flood {
		t.Errorf("Debug access lines = %d, want %d: a throttled attempt stays visible at Debug", got, flood)
	}
}

// TestFailedAuthDrawsATokenForEverySpellingTheGateAnswers pins that every
// escaped spelling ServeMux still routes to the beats row reaches the guard
// and draws on the client's failure window: an escaped character inside the
// {id} segment (matched on the escaped path), one in a literal segment
// (matched after unescaping it), and both at once.
func TestFailedAuthDrawsATokenForEverySpellingTheGateAnswers(t *testing.T) {
	for _, target := range []string{
		"/api/beats/api/ping", "/api/beats/%61pi/ping", "/api/beats/gh%6Fst/ping",
		"/api/%62eats/api/ping", "/%61pi/beats/api/%70ing", "/api/%62eats/%61pi/ping",
	} {
		t.Run(target, func(t *testing.T) {
			b := &fakeBeater{known: map[string]bool{"api": true}}
			h := newTestHandler(b, testBeatToken)

			var throttled bool
			for i := range failuresPerKey * 3 {
				req := httptest.NewRequest(http.MethodPost, target, strings.NewReader(""))
				req.Header.Set("Authorization", "Bearer wrong")
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, req)
				if rec.Code == http.StatusTooManyRequests {
					throttled = true
					break
				}
				if rec.Code != http.StatusUnauthorized {
					t.Fatalf("attempt %d on %s with a bad bearer = %d, want 401 or 429 (body %s)",
						i+1, target, rec.Code, rec.Body.String())
				}
			}
			if !throttled {
				t.Errorf("POST %s answered %d failed authentications unthrottled: the token is the row's only credential, so every spelling the guard answers must draw from the same bucket",
					target, failuresPerKey*3)
			}
			if len(b.seen) != 0 {
				t.Errorf("recorded %v, want nothing: no failed-auth attempt may record", b.seen)
			}
		})
	}
}
