package webapi

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cplieger/go/core/masked"
	"github.com/cplieger/go/core/slogx/capture"
	"github.com/cplieger/go/httpserver/v3"
	"go.escarcelle.dev/tocsin/internal/watch"
)

// Two tokens: tokenA covers beat a, tokenB covers beat b.
const (
	gateTokenA = "gate-test-token-for-beat-a"
	gateTokenB = "gate-test-token-for-beat-b"
)

// gateClock is a settable clock for the limiter.
type gateClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *gateClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *gateClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// newGateHandler builds the ping listener with tokenA for beat a and tokenB
// for beat b, on a limiter driven by clock.
func newGateHandler(t *testing.T, b *fakeBeater, clock *gateClock) http.Handler {
	t.Helper()
	set, refused := httpserver.NewTokenSet([]masked.Secret{masked.NewSecret(gateTokenA), masked.NewSecret(gateTokenB)})
	if len(refused.Positions) > 0 {
		t.Fatalf("NewTokenSet dropped positions %v; the fixture tokens must be usable", refused.Positions)
	}
	limiter, err := newLimiter(time.Hour, clock.Now)
	if err != nil {
		t.Fatal(err)
	}
	return surface(mustNew(b, &Deps{Hosts: testHosts, Tokens: set, Covers: [][]string{{"a"}, {"b"}}, Beats: []string{"a", "b"}, Limiter: limiter, KeyRate: mustKeyRate()}),
		testOps(staticHealthz(http.StatusOK)))
}

func newGateFixture(t *testing.T) (*fakeBeater, *gateClock, http.Handler) {
	t.Helper()
	b := &fakeBeater{known: map[string]bool{"a": true, "b": true}}
	clock := &gateClock{now: time.Unix(1_700_000_000, 0)}
	return b, clock, newGateHandler(t, b, clock)
}

// ping sends POST /api/beats/<id>/ping with token from client.
func ping(h http.Handler, client, id, token string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, beatPath(id), strings.NewReader(""))
	req.RemoteAddr = client + ":40000"
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// throttle spends client's own failure window.
func throttle(t *testing.T, h http.Handler, client string) {
	t.Helper()
	for i := range failuresPerKey {
		if rec := ping(h, client, "a", "wrong-token-wrong-token"); rec.Code != http.StatusUnauthorized {
			t.Fatalf("failure %d from %s = %d, want 401", i+1, client, rec.Code)
		}
	}
}

// fillGlobal spends what is left of the global window with bad tokens from
// fresh clients, until a fresh client is answered 429.
func fillGlobal(t *testing.T, h http.Handler) {
	t.Helper()
	for i := range failuresPerGlobal + 1 {
		client := "198.51.100." + strconv.Itoa(i/failuresPerKey+1)
		if rec := ping(h, client, "a", "wrong-token-wrong-token"); rec.Code == http.StatusTooManyRequests {
			if i%failuresPerKey == 0 {
				return
			}
			// A client throttled by its own window: start the next one.
			continue
		}
	}
	t.Fatal("the global window never filled")
}

var requestIDValue = regexp.MustCompile(`^[0-9a-f]+$`)

// assertSame429 pins that two throttled answers are the same response: the
// recorded status, the header snapshot taken at WriteHeader and the body
// bytes, apart from the request id that withoutRequestID checks and removes.
func assertSame429(t *testing.T, right, wrong *httptest.ResponseRecorder) {
	t.Helper()
	if right.Code != http.StatusTooManyRequests || wrong.Code != http.StatusTooManyRequests {
		t.Fatalf("statuses = %d and %d, want 429 for both", right.Code, wrong.Code)
	}
	rh, rb := withoutRequestID(t, right)
	wh, wb := withoutRequestID(t, wrong)
	if !maps.EqualFunc(rh, wh, slices.Equal) {
		t.Errorf("headers differ: %v for the right token and %v for the wrong one", rh, wh)
	}
	if rb != wb {
		t.Errorf("bodies differ: %q and %q", rb, wb)
	}
}

// withoutRequestID returns a copy of rec's header snapshot and its body, each
// without the request id, after checking that the one X-Request-Id equals the
// body's only request_id, a top-level member.
func withoutRequestID(t *testing.T, rec *httptest.ResponseRecorder) (http.Header, string) {
	t.Helper()
	h := rec.Result().Header.Clone()
	ids := h.Values("X-Request-Id")
	if len(ids) != 1 || !requestIDValue.MatchString(ids[0]) {
		t.Fatalf("X-Request-Id = %q, want one request id", ids)
	}
	h.Del("X-Request-Id")
	body := rec.Body.String()
	var top map[string]json.RawMessage
	if err := json.Unmarshal([]byte(body), &top); err != nil {
		t.Fatalf("429 body %q is not a JSON object: %v", body, err)
	}
	member := `"request_id":"` + ids[0] + `"`
	if string(top["request_id"]) != `"`+ids[0]+`"` || strings.Count(body, `"request_id"`) != 1 || !strings.Contains(body, member) {
		t.Fatalf("429 body %q, want one top-level request_id equal to X-Request-Id %q", body, ids[0])
	}
	return h, strings.Replace(body, member, `"request_id":""`, 1)
}

func TestPerKeyLimitThrottlesAfterTenFailures(t *testing.T) {
	b, _, h := newGateFixture(t)
	before := scrapeExposition(t, h)
	throttle(t, h, "192.0.2.1")
	rec := ping(h, "192.0.2.1", "a", "wrong-token-wrong-token")
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("failure %d = %d, want 429", failuresPerKey+1, rec.Code)
	}
	if !strings.Contains(rec.Body.String(), `"code":"too_many_token_failures"`) {
		t.Errorf("429 body = %s, want the too_many_token_failures code", rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), `"no_effect":true`) {
		t.Errorf("429 body = %s claims no effect, but a covering ping behind the throttle is still recorded", rec.Body.String())
	}
	if got, err := strconv.Atoi(rec.Header().Get("Retry-After")); err != nil || got < 1 || got > int(failureWindow.Seconds()) {
		t.Errorf("Retry-After = %q, want whole seconds within the window", rec.Header().Get("Retry-After"))
	}
	after := scrapeExposition(t, h)
	for series, want := range map[string]float64{
		`tocsin_auth_failures_total{reason="invalid_token"}`: failuresPerKey,
		`tocsin_auth_failures_total{reason="throttled"}`:     1,
	} {
		if got := mustSeriesValue(t, after, series) - mustSeriesValue(t, before, series); got != want {
			t.Errorf("%s moved by %v, want %v", series, got, want)
		}
	}
	if rec := ping(h, "192.0.2.2", "a", "wrong-token-wrong-token"); rec.Code != http.StatusUnauthorized {
		t.Errorf("another client = %d, want 401: the limit is per client", rec.Code)
	}
	if len(b.seen) != 0 {
		t.Errorf("recorded %v, want nothing", b.seen)
	}
}

// TestThrottledRetryAfterIsAtLeastOneSecond pins the floor on the throttled
// 429: a client whose window frees in under a second is told one second, in
// the header and in the envelope, alike for a right and a wrong token, from
// its own window and from the global one.
func TestThrottledRetryAfterIsAtLeastOneSecond(t *testing.T) {
	for name, fill := range map[string]func(*testing.T, http.Handler){
		"own window":    func(t *testing.T, h http.Handler) { throttle(t, h, "192.0.2.70") },
		"global window": fillGlobal,
	} {
		t.Run(name, func(t *testing.T) {
			b, clock, h := newGateFixture(t)
			fill(t, h)
			clock.advance(failureWindow - 500*time.Millisecond)
			wrong := ping(h, "192.0.2.70", "a", "wrong-token-wrong-token")
			right := ping(h, "192.0.2.70", "a", gateTokenA)
			assertSame429(t, right, wrong)
			if got := wrong.Header().Get("Retry-After"); got != "1" {
				t.Errorf("Retry-After = %q, want 1", got)
			}
			var env struct {
				RetryAfterMS int64 `json:"retry_after_ms"`
			}
			if err := json.Unmarshal(wrong.Body.Bytes(), &env); err != nil || env.RetryAfterMS != time.Second.Milliseconds() {
				t.Errorf("retry_after_ms = %d (%v), want %d: a wait under a second is floored to one", env.RetryAfterMS, err, time.Second.Milliseconds())
			}
			b.waitCalls(t, 1)
		})
	}
}

// TestThrottledRightTokenIsRecordedBehindTheSame429 pins the rule the limiter
// rests on: a throttled client gets one 429 whatever it sends, so a guess is
// never confirmed, and a covering ping is still recorded, so throttling never
// causes a missing notice.
func TestThrottledRightTokenIsRecordedBehindTheSame429(t *testing.T) {
	b, _, h := newGateFixture(t)
	throttle(t, h, "192.0.2.1")
	before := scrapeExposition(t, h)

	right := ping(h, "192.0.2.1", "a", gateTokenA)
	wrong := ping(h, "192.0.2.1", "a", "wrong-token-wrong-token")
	notCovered := ping(h, "192.0.2.1", "a", gateTokenB)
	const unknown = "gate-throttled-unknown-id"
	unknownID := ping(h, "192.0.2.1", unknown, gateTokenA)
	assertSame429(t, right, wrong)
	assertSame429(t, notCovered, wrong)
	assertSame429(t, unknownID, wrong)

	// The fake beater mints no per-beat series, so an absent series is 0.
	const series = `tocsin_beats_recorded_while_throttled_total{beat="a"}`
	was, _ := seriesValue(t, before, series)
	eventually(t, func() bool {
		got, _ := seriesValue(t, scrapeExposition(t, h), series)
		return got-was == 1
	}, "recorded_while_throttled{a} to move by 1")
	b.waitCalls(t, 1)
	if got := b.recorded(); len(got) != 1 || got[0] != "a" {
		t.Errorf("recorded %v, want exactly the one covering ping for a", got)
	}
	if strings.Contains(scrapeExposition(t, h), `beat="`+unknown+`"`) {
		t.Error("a throttled unknown id minted a series")
	}
}

// TestThrottledAnswerIsTheSameOnTheWire pins the parts of a throttled answer
// net/http decides from an unread body: a 300 KiB body and an Expect:
// 100-continue exchange answer alike for a right and a wrong token.
func TestThrottledAnswerIsTheSameOnTheWire(t *testing.T) {
	_, _, h := newGateFixture(t)
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	for range failuresPerKey {
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+beatPath("a"), nil)
		req.Header.Set("Authorization", "Bearer wrong-token-wrong-token")
		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("priming ping = %d, want 401: the throttle below needs every failure to reach the guard", resp.StatusCode)
		}
	}
	send := func(token string, expect bool) (firstLine string, closed bool) {
		conn, err := net.Dial("tcp", srv.Listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = conn.Close() }()
		const size = 300 << 10
		head := "POST /api/beats/a/ping HTTP/1.1\r\nHost: " + testHosts[0] + "\r\nAuthorization: Bearer " + token +
			"\r\nContent-Length: " + strconv.Itoa(size) + "\r\n"
		if expect {
			head += "Expect: 100-continue\r\n"
		}
		if _, err := io.WriteString(conn, head+"\r\n"); err != nil {
			t.Fatal(err)
		}
		if !expect {
			go func() { _, _ = conn.Write(make([]byte, size)) }()
		}
		_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		return resp.Status, resp.Close
	}
	for _, expect := range []bool{false, true} {
		rs, rc := send(gateTokenA, expect)
		ws, wc := send("wrong-token-wrong-token", expect)
		if rs != ws || rc != wc {
			t.Errorf("expect=%t: right token answered %q close=%t, wrong token %q close=%t", expect, rs, rc, ws, wc)
		}
		if !strings.HasPrefix(rs, "429") {
			t.Errorf("expect=%t: answered %q, want 429", expect, rs)
		}
	}
}

func TestVerdictsWhenNotThrottled(t *testing.T) {
	b, _, h := newGateFixture(t)
	before := scrapeExposition(t, h)
	for name, tc := range map[string]struct {
		id, token string
		want      int
	}{
		"a covering token":           {"a", gateTokenA, http.StatusNoContent},
		"a token for another beat":   {"b", gateTokenA, http.StatusForbidden},
		"a valid token, unknown id":  {"ghost", gateTokenA, http.StatusNotFound},
		"a wrong token, unknown id":  {"ghost", "wrong-token-wrong-token", http.StatusUnauthorized},
		"a wrong token, known id":    {"b", "wrong-token-wrong-token", http.StatusUnauthorized},
		"no token":                   {"a", "", http.StatusUnauthorized},
		"an oversize Authorization":  {"a", strings.Repeat("x", httpserver.MaxTokenBytes+1), http.StatusUnauthorized},
		"a token as a prefix of one": {"a", gateTokenA[:len(gateTokenA)-1], http.StatusUnauthorized},
	} {
		t.Run(name, func(t *testing.T) {
			if rec := ping(h, "192.0.2.50", tc.id, tc.token); rec.Code != tc.want {
				t.Errorf("= %d, want %d (body %s)", rec.Code, tc.want, rec.Body.String())
			}
		})
	}
	if len(b.seen) != 1 || b.seen[0] != "a" {
		t.Errorf("recorded %v, want only the covering ping", b.seen)
	}
	after := scrapeExposition(t, h)
	if got := mustSeriesValue(t, after, `tocsin_auth_failures_total{reason="beat_not_allowed"}`) -
		mustSeriesValue(t, before, `tocsin_auth_failures_total{reason="beat_not_allowed"}`); got != 1 {
		t.Errorf("beat_not_allowed moved by %v, want 1", got)
	}
}

// TestBearerHeaderGrammar pins RFC 6750 section 2.1 (the scheme, 1*SP and
// never a tab, the token68 credential, on one Authorization line) and RFC 9110
// section 11.1 (the scheme in any case).
func TestBearerHeaderGrammar(t *testing.T) {
	for name, tc := range map[string]struct {
		lines []string
		want  int
	}{
		"canonical case":        {[]string{"Bearer " + gateTokenA}, http.StatusNoContent},
		"lower case":            {[]string{"bearer " + gateTokenA}, http.StatusNoContent},
		"upper case":            {[]string{"BEARER " + gateTokenA}, http.StatusNoContent},
		"two spaces":            {[]string{"Bearer  " + gateTokenA}, http.StatusNoContent},
		"no space after scheme": {[]string{"Bearer" + gateTokenA}, http.StatusUnauthorized},
		"scheme only":           {[]string{"Bearer   "}, http.StatusUnauthorized},
		"another scheme":        {[]string{"Basic " + gateTokenA}, http.StatusUnauthorized},
		"two lines":             {[]string{"Bearer " + gateTokenA, "Bearer " + gateTokenA}, http.StatusUnauthorized},
		"a tab after scheme":    {[]string{"Bearer\t" + gateTokenA}, http.StatusUnauthorized},
		"a trailing space":      {[]string{"Bearer " + gateTokenA + " "}, http.StatusUnauthorized},
	} {
		t.Run(name, func(t *testing.T) {
			b, _, h := newGateFixture(t)
			req := httptest.NewRequest(http.MethodPost, beatPath("a"), strings.NewReader(""))
			req.RemoteAddr = "192.0.2.60:40000"
			for _, line := range tc.lines {
				req.Header.Add("Authorization", line)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Errorf("= %d, want %d (body %s)", rec.Code, tc.want, rec.Body.String())
			}
			if recorded := len(b.seen) == 1; recorded != (tc.want == http.StatusNoContent) {
				t.Errorf("recorded %v, want a beat only on 204", b.seen)
			}
		})
	}
}

// TestCredentialOutsideToken68IsRefused pins that the guard reads the header
// with textsafe.BearerCredential: a set token outside token68 is never
// presented to the verifier, so its ping is refused and charged as a failure,
// and failuresPerKey of them throttle the client.
func TestCredentialOutsideToken68IsRefused(t *testing.T) {
	const outside = "gate-test-token:outside-token68"
	set, refused := httpserver.NewTokenSet([]masked.Secret{masked.NewSecret(outside)})
	if len(refused.Positions) > 0 {
		t.Fatalf("NewTokenSet dropped positions %v; the fixture token must reach the set", refused.Positions)
	}
	clock := &gateClock{now: time.Unix(1_700_000_000, 0)}
	limiter, err := newLimiter(time.Hour, clock.Now)
	if err != nil {
		t.Fatal(err)
	}
	b := &fakeBeater{known: map[string]bool{"a": true}}
	h := surface(mustNew(b, &Deps{Hosts: testHosts, Tokens: set, Covers: [][]string{{"a"}}, Beats: []string{"a"}, Limiter: limiter, KeyRate: mustKeyRate()}),
		testOps(staticHealthz(http.StatusOK)))
	before := scrapeExposition(t, h)
	for i := range failuresPerKey {
		if rec := ping(h, "192.0.2.61", "a", outside); rec.Code != http.StatusUnauthorized {
			t.Fatalf("ping %d = %d, want 401 (body %s)", i+1, rec.Code, rec.Body.String())
		}
	}
	if rec := ping(h, "192.0.2.61", "a", outside); rec.Code != http.StatusTooManyRequests {
		t.Errorf("ping %d = %d, want 429: each refused ping is charged", failuresPerKey+1, rec.Code)
	}
	if len(b.seen) != 0 {
		t.Errorf("recorded %v, want nothing", b.seen)
	}
	series := `tocsin_auth_failures_total{reason="invalid_token"}`
	if got := mustSeriesValue(t, scrapeExposition(t, h), series) - mustSeriesValue(t, before, series); got != failuresPerKey {
		t.Errorf("%s moved by %v, want %d", series, got, failuresPerKey)
	}
}

// TestConcurrentFailuresCannotPassAFullWindowTogether pins the one limiter
// decision per request: concurrent bad tokens from one client get exactly
// failuresPerKey answers and the rest 429.
func TestConcurrentFailuresCannotPassAFullWindowTogether(t *testing.T) {
	_, _, h := newGateFixture(t)
	const n = 50
	codes := make(chan int, n)
	var wg sync.WaitGroup
	for range n {
		wg.Go(func() { codes <- ping(h, "192.0.2.7", "a", "wrong-token-wrong-token").Code })
	}
	wg.Wait()
	close(codes)
	count := map[int]int{}
	for c := range codes {
		count[c]++
	}
	if count[http.StatusUnauthorized] != failuresPerKey || count[http.StatusTooManyRequests] != n-failuresPerKey {
		t.Errorf("answers = %v, want %d 401 and %d 429", count, failuresPerKey, n-failuresPerKey)
	}
}

// TestGlobalWindowSparesTrustedSenders pins the global window: once a spray
// spends it, a client that is not trusted is throttled, and its covering ping
// still recorded; a sender with a recent recorded ping keeps its 200 until it
// fails once.
func TestGlobalWindowSparesTrustedSenders(t *testing.T) {
	b, _, h := newGateFixture(t)
	if rec := ping(h, "203.0.113.1", "a", gateTokenA); rec.Code != http.StatusNoContent {
		t.Fatalf("trusted sender's first ping = %d, want 200", rec.Code)
	}
	if rec := ping(h, "203.0.113.3", "ghost", gateTokenA); rec.Code != http.StatusNotFound {
		t.Fatalf("unknown id = %d, want 404", rec.Code)
	}
	fillGlobal(t, h)

	if rec := ping(h, "203.0.113.1", "a", gateTokenA); rec.Code != http.StatusNoContent {
		t.Errorf("trusted sender under a full global window = %d, want 200", rec.Code)
	}
	if rec := ping(h, "203.0.113.2", "a", gateTokenA); rec.Code != http.StatusTooManyRequests {
		t.Errorf("new sender under a full global window = %d, want 429", rec.Code)
	}
	if rec := ping(h, "203.0.113.3", "a", gateTokenA); rec.Code != http.StatusTooManyRequests {
		t.Errorf("a 404 for an unknown id earned trust: = %d, want 429", rec.Code)
	}
	if rec := ping(h, "203.0.113.4", "a", "wrong-token-wrong-token"); rec.Code != http.StatusTooManyRequests {
		t.Errorf("new client's bad token under a full global window = %d, want 429", rec.Code)
	}
	// An exempt sender's failure is checked and answered, and costs it the
	// exemption: its next ping is held to the full global window.
	if rec := ping(h, "203.0.113.1", "b", gateTokenA); rec.Code != http.StatusForbidden {
		t.Errorf("trusted sender's failure under a full global window = %d, want 403", rec.Code)
	}
	if rec := ping(h, "203.0.113.1", "a", gateTokenA); rec.Code != http.StatusTooManyRequests {
		t.Errorf("trusted sender after its failure = %d, want 429", rec.Code)
	}
	b.waitCalls(t, 5)
	if got := b.recorded(); len(got) != 5 {
		t.Errorf("recorded %d pings %v, want 5: every covering ping counts, 204 or 429", len(got), got)
	}
}

// TestTrustedSenderLosesItsExemptionAtItsFirstFailure pins that an exempt key
// with a failure in its own window is held to the global window again.
func TestTrustedSenderLosesItsExemptionAtItsFirstFailure(t *testing.T) {
	_, _, h := newGateFixture(t)
	if rec := ping(h, "203.0.113.1", "a", gateTokenA); rec.Code != http.StatusNoContent {
		t.Fatalf("first ping = %d, want 200", rec.Code)
	}
	if rec := ping(h, "203.0.113.1", "b", gateTokenA); rec.Code != http.StatusForbidden {
		t.Fatalf("wrong beat = %d, want 403", rec.Code)
	}
	fillGlobal(t, h)
	if rec := ping(h, "203.0.113.1", "a", gateTokenA); rec.Code != http.StatusTooManyRequests {
		t.Errorf("sender with a failure in its window under a full global window = %d, want 429", rec.Code)
	}
}

// TestTrustExpiresAfterTheTrustWindow pins that trust lasts the trust window
// from the last recorded ping, and a ping inside it refreshes it.
func TestTrustExpiresAfterTheTrustWindow(t *testing.T) {
	_, clock, h := newGateFixture(t)
	if rec := ping(h, "203.0.113.1", "a", gateTokenA); rec.Code != http.StatusNoContent {
		t.Fatalf("first ping = %d", rec.Code)
	}
	clock.advance(50 * time.Minute)
	if rec := ping(h, "203.0.113.1", "a", gateTokenA); rec.Code != http.StatusNoContent {
		t.Fatalf("refreshing ping = %d", rec.Code)
	}
	clock.advance(50 * time.Minute)
	fillGlobal(t, h)
	if rec := ping(h, "203.0.113.1", "a", gateTokenA); rec.Code != http.StatusNoContent {
		t.Errorf("past the first mark plus the window, inside the refreshed one = %d, want 200", rec.Code)
	}
	clock.advance(61 * time.Minute)
	fillGlobal(t, h)
	if rec := ping(h, "203.0.113.1", "a", gateTokenA); rec.Code != http.StatusTooManyRequests {
		t.Errorf("past the refreshed window = %d, want 429", rec.Code)
	}
}

// TestUntrustedForwardingWarnsOnce pins the one unsafe setup tocsin can see:
// a forwarded ping from a peer outside TRUSTED_PROXIES.
func TestUntrustedForwardingWarnsOnce(t *testing.T) {
	logs := capture.Default(t)
	_, _, h := newGateFixture(t)
	for range 3 {
		req := httptest.NewRequest(http.MethodPost, beatPath("a"), nil)
		req.RemoteAddr = "192.0.2.9:40000"
		req.Header.Set("X-Forwarded-For", "8.8.8.8")
		req.Header.Set("Authorization", "Bearer "+gateTokenA)
		h.ServeHTTP(httptest.NewRecorder(), req)
	}
	if got := logs.CountExact(untrustedProxyWarning); got != 1 {
		t.Errorf("untrusted-proxy warnings = %d, want exactly 1", got)
	}
}

// blockingBeater records a ping only once release is closed.
type blockingBeater struct {
	fakeBeater
	entered chan struct{}
	release chan struct{}
	enter   sync.Once
}

func (b *blockingBeater) Beat(id string) watch.BeatOutcome {
	b.enter.Do(func() { close(b.entered) })
	<-b.release
	return b.fakeBeater.Beat(id)
}

// TestThrottledAnswerReachesTheClientBeforeTheRecord pins that the client
// finishes reading the whole throttled 429, with a fixed length, before the
// test lets Beat return, so a handler that records before it answers fails.
func TestThrottledAnswerReachesTheClientBeforeTheRecord(t *testing.T) {
	b := &blockingBeater{entered: make(chan struct{}), release: make(chan struct{})}
	b.known = map[string]bool{"a": true, "b": true}
	clock := &gateClock{now: time.Unix(1_700_000_000, 0)}
	set, refused := httpserver.NewTokenSet([]masked.Secret{masked.NewSecret(gateTokenA), masked.NewSecret(gateTokenB)})
	if len(refused.Positions) > 0 {
		t.Fatalf("NewTokenSet dropped positions %v; the fixture tokens must be usable", refused.Positions)
	}
	limiter, err := newLimiter(time.Hour, clock.Now)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(mustNew(b, &Deps{Hosts: testHosts, Tokens: set, Covers: [][]string{{"a"}, {"b"}}, Beats: []string{"a", "b"}, Limiter: limiter, KeyRate: mustKeyRate()}))
	t.Cleanup(srv.Close)
	release := sync.OnceFunc(func() { close(b.release) })
	t.Cleanup(release)
	post := func(token string) (*http.Response, error) {
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+beatPath("a"), nil)
		req.Header.Set("Authorization", "Bearer "+token)
		return srv.Client().Do(req)
	}
	for range failuresPerKey {
		resp, err := post("wrong-token-wrong-token")
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
	}
	got := make(chan error, 1)
	go func() {
		resp, err := post(gateTokenA)
		if err != nil {
			got <- err
			return
		}
		defer func() { _ = resp.Body.Close() }()
		if _, err := io.ReadAll(resp.Body); err != nil {
			got <- err
			return
		}
		if resp.StatusCode != http.StatusTooManyRequests || resp.ContentLength <= 0 || len(resp.TransferEncoding) > 0 {
			got <- fmt.Errorf("answer = %d, length %d, transfer encoding %v; want a 429 with a fixed length", resp.StatusCode, resp.ContentLength, resp.TransferEncoding)
			return
		}
		got <- nil
	}()
	// Beat is held until release, so the answer must arrive with Beat either
	// not yet entered or still blocked; either order is fine, both must happen.
	answered, entered := false, false
	for !answered || !entered {
		select {
		case <-b.entered:
			entered, b.entered = true, nil
		case err := <-got:
			if err != nil {
				t.Fatal(err)
			}
			answered = true
		case <-time.After(5 * time.Second):
			t.Fatalf("answered=%t, Beat entered=%t: the whole 429 must reach the client while Beat is held, and Beat must run for a throttled covering ping", answered, entered)
		}
	}
	release()
}

// TestTrustIsHeldPerToken pins that one token's senders replace only that
// token's own trusted senders: a 17th key on token A drops A's oldest, never
// token B's sender.
func TestTrustIsHeldPerToken(t *testing.T) {
	_, clock, h := newGateFixture(t)
	if rec := ping(h, "203.0.113.200", "b", gateTokenB); rec.Code != http.StatusNoContent {
		t.Fatalf("token B's sender = %d, want 200", rec.Code)
	}
	for i := range trustedPerToken + 1 {
		clock.advance(time.Second)
		if rec := ping(h, "203.0.113."+strconv.Itoa(i+1), "a", gateTokenA); rec.Code != http.StatusNoContent {
			t.Fatalf("token A sender %d = %d, want 200", i+1, rec.Code)
		}
	}
	fillGlobal(t, h)
	if rec := ping(h, "203.0.113.200", "b", gateTokenB); rec.Code != http.StatusNoContent {
		t.Errorf("token B's sender after 17 senders of token A = %d, want 200: one token's senders may not evict another's", rec.Code)
	}
	if rec := ping(h, "203.0.113.17", "a", gateTokenA); rec.Code != http.StatusNoContent {
		t.Errorf("token A's newest sender = %d, want 200", rec.Code)
	}
	if rec := ping(h, "203.0.113.1", "a", gateTokenA); rec.Code != http.StatusTooManyRequests {
		t.Errorf("token A's oldest sender = %d, want 429: it was replaced by the 17th", rec.Code)
	}
}

// TestVerdictCountsAndCharges pins what each verdict charges and counts: a
// valid token on an unknown id charges nothing, a throttled covering ping is
// no throttled failure, a refused record counts nothing and earns no trust.
func TestVerdictCountsAndCharges(t *testing.T) {
	t.Run("an unknown id with a valid token charges nothing", func(t *testing.T) {
		_, _, h := newGateFixture(t)
		for i := range failuresPerKey + 2 {
			if rec := ping(h, "192.0.2.30", "ghost", gateTokenA); rec.Code != http.StatusNotFound {
				t.Fatalf("typo'd ping %d = %d, want 404", i+1, rec.Code)
			}
		}
		if rec := ping(h, "192.0.2.30", "a", gateTokenA); rec.Code != http.StatusNoContent {
			t.Errorf("the same client's covering ping = %d, want 200: a typo'd URL with a valid token must not throttle its sender", rec.Code)
		}
	})
	t.Run("a throttled covering ping is no throttled failure", func(t *testing.T) {
		b, _, h := newGateFixture(t)
		throttle(t, h, "192.0.2.31")
		const series = `tocsin_auth_failures_total{reason="throttled"}`
		before := mustSeriesValue(t, scrapeExposition(t, h), series)
		ping(h, "192.0.2.31", "a", gateTokenA)
		b.waitCalls(t, 1)
		if got := mustSeriesValue(t, scrapeExposition(t, h), series); got != before {
			t.Errorf("%s moved by %v for a covering ping, want 0", series, got-before)
		}
	})
	t.Run("a refused record counts nothing and earns no trust", func(t *testing.T) {
		b, _, h := newGateFixture(t)
		b.setClosed(true)
		const series = `tocsin_beats_recorded_while_throttled_total{beat="a"}`
		if rec := ping(h, "192.0.2.32", "a", gateTokenA); rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("ping during shutdown = %d, want 503", rec.Code)
		}
		throttle(t, h, "192.0.2.33")
		before, _ := seriesValue(t, scrapeExposition(t, h), series)
		ping(h, "192.0.2.33", "a", gateTokenA)
		b.waitCalls(t, 2)
		if got, _ := seriesValue(t, scrapeExposition(t, h), series); got != before {
			t.Errorf("%s moved for a throttled ping tocsin did not record", series)
		}
		b.setClosed(false)
		fillGlobal(t, h)
		if rec := ping(h, "192.0.2.32", "a", gateTokenA); rec.Code != http.StatusTooManyRequests {
			t.Errorf("client whose only covering ping was answered 503 = %d, want 429: a 503 earns no trust", rec.Code)
		}
	})
}

// TestUntrustedForwardingNeedsAToken pins that a client without a valid token
// can neither raise nor use up the untrusted-proxy warning.
func TestUntrustedForwardingNeedsAToken(t *testing.T) {
	logs := capture.Default(t)
	_, _, h := newGateFixture(t)
	forwarded := func(token string) {
		req := httptest.NewRequest(http.MethodPost, beatPath("a"), nil)
		req.RemoteAddr = "192.0.2.9:40000"
		req.Header.Set("X-Forwarded-For", "8.8.8.8")
		req.Header.Set("Authorization", "Bearer "+token)
		h.ServeHTTP(httptest.NewRecorder(), req)
	}
	forwarded("wrong-token-wrong-token")
	if got := logs.CountExact(untrustedProxyWarning); got != 0 {
		t.Fatalf("a forged header with a wrong token raised %d warnings, want 0", got)
	}
	forwarded(gateTokenA)
	if got := logs.CountExact(untrustedProxyWarning); got != 1 {
		t.Errorf("a relayed ping with a valid token raised %d warnings, want 1", got)
	}
}

const untrustedProxyWarning = "a ping came through a proxy tocsin does not trust. Set TRUSTED_PROXIES to its address, or every client behind it shares one failure limit"

// heldWarning holds the untrusted-proxy warning's write until release is
// closed and drops every other record.
type heldWarning struct {
	entered chan struct{}
	release chan struct{}
	enter   sync.Once
}

func (*heldWarning) Enabled(context.Context, slog.Level) bool { return true }
func (h *heldWarning) WithAttrs([]slog.Attr) slog.Handler     { return h }
func (h *heldWarning) WithGroup(string) slog.Handler          { return h }

func (h *heldWarning) Handle(_ context.Context, r slog.Record) error {
	if r.Message == untrustedProxyWarning {
		h.enter.Do(func() { close(h.entered) })
		<-h.release
	}
	return nil
}

// TestThrottledAnswerNeverWaitsOnTheProxyWarning pins that a throttled
// client's 429 is written while the untrusted-proxy warning, which only a
// matching token raises, is still blocked, and that the warning still fires.
func TestThrottledAnswerNeverWaitsOnTheProxyWarning(t *testing.T) {
	held := &heldWarning{entered: make(chan struct{}), release: make(chan struct{})}
	prev := slog.Default()
	slog.SetDefault(slog.New(held))
	release := sync.OnceFunc(func() { close(held.release) })
	t.Cleanup(func() {
		release()
		slog.SetDefault(prev)
	})
	_, _, h := newGateFixture(t)
	throttle(t, h, "192.0.2.9")
	answered := make(chan int, 1)
	go func() {
		req := httptest.NewRequest(http.MethodPost, beatPath("a"), nil)
		req.RemoteAddr = "192.0.2.9:40000"
		req.Header.Set("X-Forwarded-For", "8.8.8.8")
		req.Header.Set("Authorization", "Bearer "+gateTokenA)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		answered <- rec.Code
	}()
	select {
	case code := <-answered:
		if code != http.StatusTooManyRequests {
			t.Errorf("throttled forwarded ping = %d, want 429", code)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the throttled 429 waited on the untrusted-proxy warning's write")
	}
	select {
	case <-held.entered:
	case <-time.After(5 * time.Second):
		t.Error("a throttled forwarded ping with a matching token never raised the untrusted-proxy warning")
	}
}

// TestKeyRateRefusesPastBurst pins the per-token rate: a token may spend its
// whole burst at once and is then refused rate_limited, recording nothing,
// while another token keeps its own bucket.
func TestKeyRateRefusesPastBurst(t *testing.T) {
	// The rate is far above any sender: 600 at once, then 10 a second.
	const burst, interval = 600, 100 * time.Millisecond
	capture.Default(t)
	b, _, h := newGateFixture(t)
	recorded, refused := 0, false
	start := time.Now()
	for i := 0; i < 20*burst && !refused; i++ {
		rec := ping(h, "192.0.2.60", "a", gateTokenA)
		switch rec.Code {
		case http.StatusNoContent:
			recorded++
		case http.StatusTooManyRequests:
			refused = true
			// A token bucket grants its burst plus one token per interval.
			allowed := burst + int(time.Since(start)/interval) + 1
			if i < burst || i > allowed {
				t.Fatalf("ping %d refused, want the refusal after the burst of %d and by ping %d", i+1, burst, allowed+1)
			}
			if !strings.Contains(rec.Body.String(), `"code":"rate_limited"`) || rec.Header().Get("Retry-After") == "" {
				t.Errorf("refusal = %s Retry-After %q, want rate_limited with a Retry-After", rec.Body.String(), rec.Header().Get("Retry-After"))
			}
		default:
			t.Fatalf("ping %d = %d, want 204 or 429 (body %s)", i+1, rec.Code, rec.Body.String())
		}
	}
	if !refused {
		t.Fatalf("%d pings from one token were never refused", 20*burst)
	}
	if got := len(b.recorded()); got != recorded {
		t.Errorf("recorded %d beats for %d answered 204, want them equal: a refused ping records nothing", got, recorded)
	}
	if rec := ping(h, "192.0.2.60", "b", gateTokenB); rec.Code != http.StatusNoContent {
		t.Errorf("another token's ping = %d, want 204: each token has its own bucket", rec.Code)
	}
}

// TestThrottledCoveringPingsSpendTheKeyRate pins that a covering ping behind a
// throttle is recorded only within its token's rate, from the bucket an
// unthrottled ping of the same token spends.
func TestThrottledCoveringPingsSpendTheKeyRate(t *testing.T) {
	capture.Default(t)
	b, _, h := newGateFixture(t)
	throttle(t, h, "192.0.2.61")
	start := time.Now()
	for i := range keyRateBurst + 50 {
		if rec := ping(h, "192.0.2.61", "a", gateTokenA); rec.Code != http.StatusTooManyRequests {
			t.Fatalf("throttled ping %d = %d, want 429", i+1, rec.Code)
		}
	}
	eventually(t, func() bool {
		rec := ping(h, "192.0.2.62", "a", gateTokenA)
		return rec.Code == http.StatusTooManyRequests && strings.Contains(rec.Body.String(), `"code":"rate_limited"`)
	}, "an unthrottled ping of the same token to be refused rate_limited")
	got := len(b.recorded())
	// A token bucket grants its burst plus one token per interval.
	if allowed := keyRateBurst + int(time.Since(start)/keyRateInterval) + 1; got > allowed {
		t.Errorf("recorded %d of %d throttled covering pings, want at most %d", got, keyRateBurst+50, allowed)
	}
}
