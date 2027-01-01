package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cplieger/go/core/slogx/capture"
	"github.com/cplieger/go/health/v2"
	"go.escarcelle.dev/tocsin/internal/config"
	"go.escarcelle.dev/tocsin/internal/obs"
	"go.escarcelle.dev/tocsin/internal/state"
	"go.escarcelle.dev/tocsin/internal/watch"
)

// stillRunningWarn is the message awaitWatchLoop logs when the watch loop
// outlives the shutdown grace, spelled out here so a reworded production line
// fails the tests that assert on it rather than silently matching nothing.
const stillRunningWarn = "watch loop still running at the end of the shutdown grace"

// opsShutdownGrace is the grace httpserver gives the operations listener once
// the ping listener has drained, so it adds to shutdownGrace.
const opsShutdownGrace = time.Second

// waitForHealthyWithin blocks until /healthz at addr answers 200, or fails
// the test naming the last answer. A refused connection is not yet serving, so
// it keeps polling.
func waitForHealthyWithin(t *testing.T, addr string, timeout time.Duration) {
	t.Helper()
	client := &http.Client{Timeout: time.Second}
	deadline := time.Now().Add(timeout)
	last := "no answer"
	for time.Now().Before(deadline) {
		resp, err := client.Get("http://" + addr + "/healthz")
		if err != nil {
			last = err.Error()
		} else {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
			last = resp.Status
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("/healthz at %s never answered 200 within %s; last answer: %s", addr, timeout, last)
}

// drainLine is the line the health verdict logs when shutdown turns it
// unhealthy: the signal that the drain has begun.
const drainLine = `msg="health state changed" healthy=false draining=true`

// waitForLogWithin blocks until logs holds line, or fails the test.
func waitForLogWithin(t *testing.T, logs *runLog, line string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if strings.Contains(logs.String(), line) {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("no %q line within %s; log:\n%s", line, timeout, logs.String())
}

// prepareLifecycleRun installs the one process-global contract every full
// run() test shares and returns the ping and operations addresses run() will
// bind. It reserves and releases two ephemeral ports (so the test knows the
// addresses before run() chooses them), installs a complete beat/webhook environment with the _FILE and
// token variables explicitly cleared (a leaked one from another test changes
// what run() reads), swaps in a fresh slog default that is restored at test
// end. It is deliberately separate from startLifecycleRun, so a test can
// still observe state (e.g. a boot floor) between this setup and the boot.
func prepareLifecycleRun(t *testing.T, beat string) (addr, opsAddr string) {
	t.Helper()
	addr, opsAddr = unusedLoopbackAddrPair(t)
	installRunEnvOps(t, beat+":1m", addr, opsAddr)
	capture.Default(t)
	return addr, opsAddr
}

// lifecycleRun is one background run() under test: the channel its return
// value lands on, plus whether the test already collected it.
type lifecycleRun struct {
	done    chan error
	stopped bool
}

// startLifecycleRun boots run() in the background, logging to stderr, and
// registers the guard
// every full-lifecycle test needs: a t.Fatalf between the boot and the test's
// own SIGTERM leaves run() serving, and a surviving run reacts to the NEXT
// test's self-signal too, so one real failure makes a later test's oracle
// attributable to the wrong process. Both registrations receive a process-wide SIGTERM, so a surviving
// run steals nothing; the damage is the interference.
func startLifecycleRun(t *testing.T, stderr io.Writer) *lifecycleRun {
	t.Helper()
	r := &lifecycleRun{done: make(chan error, 1)}
	go func() { r.done <- run(nil, stderr) }()
	t.Cleanup(func() {
		if r.stopped {
			return
		}
		// Arm our own SIGTERM guard BEFORE checking whether run has stopped:
		// run() can have returned (its deferred stop() already unregistering
		// its NotifyContext) without the wrapper goroutine having reached
		// `r.done <- run()` yet. In that window the nonblocking receive below
		// sees nothing, and a SIGTERM with no handler registered takes the
		// process's default termination path — killing the test binary mid-run
		// instead of stopping run(), with no failure report.
		signalGuard := make(chan os.Signal, 1)
		signal.Notify(signalGuard, syscall.SIGTERM)
		defer signal.Stop(signalGuard)

		select {
		case <-r.done:
			return
		default:
		}
		if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
			t.Errorf("cleanup signal: %v", err)
			return
		}
		select {
		case <-r.done:
		case <-time.After(10 * time.Second):
			t.Error("run() did not stop during cleanup")
		}
	})
	return r
}

// waitForReturn waits for run() to return within timeout. after names the
// event the return is expected after, so a stalled path names itself.
func (r *lifecycleRun) waitForReturn(t *testing.T, timeout time.Duration, after string) {
	t.Helper()
	select {
	case err := <-r.done:
		r.stopped = true
		if err != nil {
			t.Fatalf("run() = %v, want nil %s", err, after)
		}
	case <-time.After(timeout):
		t.Fatalf("run() did not return %s", after)
	}
}

// startHeldBeatRequest sends an authenticated ping with a 1 KiB body and
// only its first byte, and returns once the ping is recorded. The handler
// never reads the body, so net/http reads the rest after the handler, before
// it writes the answer, and the connection stays active until the body
// completes or the read timeout ends it.
func startHeldBeatRequest(t *testing.T, addr, beat string) net.Conn {
	t.Helper()
	received := `tocsin_beats_received_total{beat="` + beat + `"}`
	before := scrapeCounter(t, received)
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial serving tocsin: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	request := "POST /api/beats/" + beat + "/ping HTTP/1.1\r\nHost: " + addr +
		"\r\nAuthorization: Bearer " + testBeatToken +
		"\r\nContent-Length: 1024\r\n\r\nx"
	if _, err := io.WriteString(conn, request); err != nil {
		t.Fatalf("start slow beat request: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for scrapeCounter(t, received) == before {
		if time.Now().After(deadline) {
			t.Fatalf("the held ping to %s was never recorded", beat)
		}
		time.Sleep(time.Millisecond)
	}
	return conn
}

// TestRunTracksHealthAcrossServeAndDrain pins the verdict /healthz reports to
// `tocsin health` across a run: healthy once the listener is serving (a dropped
// Set(true) would leave the container unhealthy forever while serving
// correctly), unhealthy while run() is still draining a real in-flight ping
// request (a missing or post-Shutdown BeginDrain would call a draining
// container healthy for the whole stop window), and a SIGTERM returns run()
// with a nil error so the container exits 0 instead of looking crashed.
func TestRunTracksHealthAcrossServeAndDrain(t *testing.T) {
	// Serial (no t.Parallel): t.Setenv, a process-global slog default
	// and a process-wide signal.
	addr, opsAddr := prepareLifecycleRun(t, "api")
	logs := &runLog{}

	r := startLifecycleRun(t, logs)
	waitForHealthyWithin(t, opsAddr, 10*time.Second)
	// A 503 here would make an orchestrator hold back the pings tocsin accepts.
	checkProbe(t, "/readyz on a serving switch", opsAddr, "/readyz")

	// Hold one real request open across the shutdown so the interval between
	// pre-drain and the deferred cleanup becomes observable.
	conn := startHeldBeatRequest(t, addr, "api")

	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatalf("signalling self: %v", err)
	}
	waitForLogWithin(t, logs, drainLine, time.Second)
	select {
	case err := <-r.done:
		r.stopped = true
		t.Fatalf("run() returned before its active request drained: %v", err)
	default:
	}
	// The operations listener outlives the ping drain, so a probe during it
	// gets an answer, 503, and never a refused connection.
	if status, body := getHealthz(t, opsAddr); status != http.StatusServiceUnavailable || !strings.Contains(body, notServingReason) {
		t.Errorf("/healthz on the ops port during the ping drain = %d %q, want 503 naming %q: the operations listener must stop only after the ping listener has drained", status, body, notServingReason)
	}
	// Beat admission is closed, so a ping routed here now is refused.
	checkProbe(t, "/readyz during the ping drain", opsAddr, "/readyz", wantNotServing)

	if err := conn.Close(); err != nil {
		t.Fatalf("release slow beat request: %v", err)
	}
	r.waitForReturn(t, 10*time.Second, "after the active request drained")
}

// TestRunPublishesTheBootArmedBaselineFromProcessStart pins that run captures
// processStart before config.Load and hands it to watch.New, so every first
// deadline covers the whole boot, mounted-secret reads included. A baseline
// dropped, zeroed or re-captured after configuration boots every beat overdue
// and fires a false missing notice on each restart; watch's own tests pass
// their own start, so only main can catch it. The loadConfig seam holds
// config.Load across a second boundary because last-seen has second precision.
func TestRunPublishesTheBootArmedBaselineFromProcessStart(t *testing.T) {
	// Serial (no t.Parallel): t.Setenv, a process-global slog default, a
	// process-wide signal.
	_, opsAddr := prepareLifecycleRun(t, "api")

	entered := make(chan struct{})
	held := make(chan struct{})
	release := sync.OnceFunc(func() { close(held) })
	realLoad := loadConfig
	loadConfig = func(ctx context.Context, templates string) (config.Config, error) {
		close(entered)
		<-held
		return realLoad(ctx, templates)
	}
	t.Cleanup(func() { loadConfig = realLoad })
	bootFloor := time.Now().Add(-2 * time.Second)
	r := startLifecycleRun(t, os.Stderr)
	// Registered after startLifecycleRun so it runs first: a held load would
	// keep run() from returning after the signal that cleanup sends.
	t.Cleanup(release)

	select {
	case <-entered:
	case runErr := <-r.done:
		r.stopped = true
		t.Fatalf("run() returned before loading configuration: %v", runErr)
	case <-time.After(5 * time.Second):
		t.Fatal("run() never started loading configuration")
	}

	// Hold configuration loading across this boundary so a baseline captured
	// after config cannot fall on the process-start side of it.
	configBoundary := time.Now().Truncate(time.Second).Add(time.Second)
	time.Sleep(time.Until(configBoundary) + 10*time.Millisecond)
	release()

	waitForHealthyWithin(t, opsAddr, 10*time.Second)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+opsAddr+"/metrics", nil)
	if err != nil {
		t.Fatalf("building the /metrics request: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("scrape /metrics: %v", err)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		t.Fatalf("read /metrics: %v", err)
	}
	if err := resp.Body.Close(); err != nil {
		t.Fatalf("close /metrics body: %v", err)
	}

	const series = `tocsin_beat_last_seen_timestamp_seconds{beat="api"}`
	baseline, found := sampleValue(t, string(body), series)
	if !found {
		t.Fatalf("%s missing from /metrics; a beat with no published baseline has no quorum signal at all:\n%s", series, body)
	}
	floorSeconds := float64(bootFloor.UnixNano()) / float64(time.Second)
	boundarySeconds := float64(configBoundary.UnixNano()) / float64(time.Second)
	if baseline < floorSeconds || baseline >= boundarySeconds {
		t.Errorf("boot-armed baseline = %.9f, want it before the delayed configuration boundary %.9f: capturing it after config shortens every beat's first deadline by the secret-read delay", baseline, boundarySeconds)
	}

	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatalf("signalling self: %v", err)
	}
	r.waitForReturn(t, 10*time.Second, "after a shutdown signal")
}

// sampleValue extracts the value of one "name{labels}" sample out of a
// Prometheus exposition, reporting whether the series was present at all.
func sampleValue(t *testing.T, exposition, series string) (float64, bool) {
	t.Helper()
	value, found := 0.0, false
	for line := range strings.SplitSeq(exposition, "\n") {
		rest, ok := strings.CutPrefix(line, series)
		if !ok {
			continue
		}
		v, err := strconv.ParseFloat(strings.TrimSpace(rest), 64)
		if err != nil {
			t.Fatalf("parsing %q: %v", line, err)
		}
		value, found = v, true
	}
	return value, found
}

// scrapeCounter reads one sample out of the process metrics registry by its
// full "name{labels}" prefix, in process: the registry is a package-level
// singleton, so it is still readable after run() has returned and the listener
// is gone.
func scrapeCounter(t *testing.T, series string) float64 {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	obs.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("in-process /metrics = %d, want 200", rec.Code)
	}
	v, ok := sampleValue(t, rec.Body.String(), series)
	if !ok {
		t.Fatalf("%s missing from the exposition:\n%s", series, rec.Body.String())
	}
	return v
}

// TestRunGatesTheBeatEndpointWithTheConfiguredToken pins the one half of the
// beat-token gate main owns: the wiring of cfg.BeatToken into webapi.New. The
// webapi tests receive the token as an argument, so they cannot catch a
// composition root that passes the wrong field — the gate would then refuse the
// operator's real senders while admitting whatever value was wired instead, and
// one deadline later every configured beat would post a false MISSING notice.
// This test pins the whole verdict set against the value the environment
// actually carried: refused unauthenticated, refused wrong, admitted correct.
func TestRunGatesTheBeatEndpointWithTheConfiguredToken(t *testing.T) {
	// Serial (no t.Parallel): t.Setenv, a process-global slog default, a
	// process-wide signal.
	//
	// A beat id no other test in this package pings, since the metrics
	// registry is a package-level singleton shared by the whole test binary.
	const beat = "token-gate"
	// A token no other boot in this package uses, so the gate cannot pass by
	// admitting the value installRunEnv installs for every other test.
	const token = "lifecycle-token-gate-token"
	addr, opsAddr := prepareLifecycleRun(t, beat)
	// prepareLifecycleRun installs the shared testBeatToken; this overrides it
	// with the value under test.
	t.Setenv("BEAT_TOKENS", beat+":"+token)

	r := startLifecycleRun(t, os.Stderr)
	waitForHealthyWithin(t, opsAddr, 10*time.Second)

	url := "http://" + addr + "/api/beats/" + beat + "/ping"
	unauthorized := postBeat(t, url, "")
	if unauthorized.status != http.StatusUnauthorized {
		t.Errorf("unauthenticated ping = %d, want 401: an unwired token leaves the switch keepable by anyone who can reach the port (body %s)",
			unauthorized.status, unauthorized.body)
	}
	if strings.Contains(unauthorized.body, token) {
		t.Errorf("refusal body = %s, must not echo the configured token", unauthorized.body)
	}

	if wrong := postBeat(t, url, "Bearer not-the-token"); wrong.status != http.StatusUnauthorized {
		t.Errorf("ping with a wrong token = %d, want 401 (body %s)", wrong.status, wrong.body)
	}

	accepted := postBeat(t, url, "Bearer "+token)
	if accepted.status != http.StatusNoContent {
		t.Errorf("ping with the configured token = %d, want 204: the gate must admit the sender the operator configured (body %s)",
			accepted.status, accepted.body)
	}
	if accepted.body != "" {
		t.Errorf("accepted ping body = %q, want none", accepted.body)
	}

	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatalf("signalling self: %v", err)
	}
	r.waitForReturn(t, 10*time.Second, "after a shutdown signal")
}

// TestRunAppliesConfiguredHostAllowlist pins the other half main owns: the
// wiring of cfg.AllowedHosts into webapi.New. The config suite pins env-to-
// entry parsing and the webapi suite receives the entries as an argument, so
// neither can catch a composition root that drops the field — every endpoint
// would stay reachable through an attacker-controlled Host while startup still
// reports allowlist(1).
func TestRunAppliesConfiguredHostAllowlist(t *testing.T) {
	// Serial (no t.Parallel): t.Setenv, a process-global slog default, a
	// process-wide signal.
	addr, opsAddr := prepareLifecycleRun(t, "host-gate")
	// Every other lifecycle boot leaves ALLOWED_HOSTS unset (the policy then
	// lists no host and admits only loopback, IP-address and localhost Hosts),
	// so this is the variable under test.
	t.Setenv("ALLOWED_HOSTS", "tocsin.internal")

	r := startLifecycleRun(t, os.Stderr)
	waitForHealthyWithin(t, opsAddr, 10*time.Second)

	blockedStatus, blockedBody := getHealthzAsHost(t, opsAddr, "attacker.example")
	if blockedStatus != http.StatusForbidden {
		t.Errorf("request with an unlisted Host = %d, want 403: an unwired ALLOWED_HOSTS policy leaves the DNS-rebinding guard disabled (body %s)", blockedStatus, blockedBody)
	}
	if !strings.Contains(blockedBody, "host_not_allowed") {
		t.Errorf("blocked-host body = %s, want the host_not_allowed code", blockedBody)
	}

	if allowedStatus, allowedBody := getHealthzAsHost(t, opsAddr, "tocsin.internal"); allowedStatus != http.StatusOK {
		t.Errorf("request with the configured Host = %d, want 200: the allowlist must admit the hostname the operator configured (body %s)", allowedStatus, allowedBody)
	}
	if status := pingAsHost(t, addr, "tocsin.internal"); status != http.StatusNoContent {
		t.Errorf("ping with the configured Host = %d, want 204: run() must hand cfg.AllowedHosts to the ping listener, or every sender using that name is locked out", status)
	}
	if status, body := getHealthzAsHost(t, opsAddr, "192.0.2.10:9191"); status != http.StatusOK {
		t.Errorf("ops request with an address as Host = %d, want 200: it needs no entry (body %s)", status, body)
	}

	// ALLOWED_HOSTS covers the ping listener too.
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+addr+"/api/beats/host-gate/ping", nil)
	if err != nil {
		t.Fatalf("building the beat request: %v", err)
	}
	req.Host = "attacker.example"
	req.Header.Set("Authorization", "Bearer "+testBeatToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /api/beats/host-gate/ping: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Errorf("ping with an unlisted Host = %d, want 403: ALLOWED_HOSTS covers the ping listener too", resp.StatusCode)
	}

	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatalf("signalling self: %v", err)
	}
	r.waitForReturn(t, 10*time.Second, "after a shutdown signal")
}

// TestRunWarnsOfAServiceThatRefusesEveryNotice gives tocsin an address it never
// sends to: it starts, stays healthy and says so.
func TestRunWarnsOfAServiceThatRefusesEveryNotice(t *testing.T) {
	// Serial (no t.Parallel): t.Setenv, a process-global slog default, a
	// process-wide signal.
	_, opsAddr := prepareLifecycleRun(t, "refused-service")
	t.Setenv("NOTIFY_GENERIC_ADDRESS", "http://169.254.1.1/sentinel")
	logs := &runLog{}
	r := startLifecycleRun(t, logs)
	waitForHealthyWithin(t, opsAddr, 10*time.Second)
	waitForLogWithin(t, logs, "msg=notify.service.refused service=generic", 10*time.Second)
	if strings.Contains(logs.String(), "sentinel") {
		t.Errorf("the log shows the address: %s", logs)
	}
	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatalf("signalling self: %v", err)
	}
	r.waitForReturn(t, 10*time.Second, "after a shutdown signal")
}

// TestRunStartsPastAnUnusableAllowedHostsEntry pins what run() does with an
// ALLOWED_HOSTS entry no Host can match: it starts, logs the entry's position
// and never its text, and both listeners keep the gate engaged on what is left.
// A list of only such entries lists no name.
func TestRunStartsPastAnUnusableAllowedHostsEntry(t *testing.T) {
	for name, tt := range map[string]struct {
		raw          string
		wantPosition string
		listed       string
	}{
		"the other entries still apply":   {raw: "tocsin.internal,,http://x/y", wantPosition: "positions=[3]", listed: "tocsin.internal"},
		"an all-unusable list lists none": {raw: "http://x/y", wantPosition: "positions=[1]"},
	} {
		t.Run(name, func(t *testing.T) {
			// Serial (no t.Parallel): t.Setenv, a process-global slog default,
			// a process-wide signal.
			addr, opsAddr := prepareLifecycleRun(t, "host-gate")
			t.Setenv("ALLOWED_HOSTS", tt.raw)
			logs := &runLog{}

			r := startLifecycleRun(t, logs)
			// The probe is a loopback peer sending a loopback Host, which the
			// gate admits unlisted.
			waitForHealthyWithin(t, opsAddr, 10*time.Second)

			if tt.listed != "" {
				if status, body := getHealthzAsHost(t, opsAddr, tt.listed); status != http.StatusOK {
					t.Errorf("request with the listed Host %q = %d, want 200: an entry that parsed must keep applying beside a dropped one (body %s)", tt.listed, status, body)
				}
				if status := pingAsHost(t, addr, tt.listed); status != http.StatusNoContent {
					t.Errorf("ping with the listed Host %q = %d, want 204: the ping listener must keep the entries that parsed", tt.listed, status)
				}
			}
			for _, host := range []string{"attacker.example", "x"} {
				if status, _ := getHealthzAsHost(t, opsAddr, host); status != http.StatusForbidden {
					t.Errorf("ops request with the unlisted Host %q = %d, want 403: a dropped entry must not switch the gate off", host, status)
				}
			}
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+addr+"/api/beats/host-gate/ping", nil)
			if err != nil {
				t.Fatalf("building the beat request: %v", err)
			}
			req.Host = "attacker.example"
			req.Header.Set("Authorization", "Bearer "+testBeatToken)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("POST /api/beats/host-gate/ping: %v", err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusForbidden {
				t.Errorf("ping with an unlisted Host = %d, want 403: the ping listener applies the same policy", resp.StatusCode)
			}

			waitForLogWithin(t, logs, "httpserver.ops_hosts.dropped", 3*time.Second)
			if got := logs.String(); !strings.Contains(got, "setting=ALLOWED_HOSTS "+tt.wantPosition) || strings.Contains(got, "x/y") {
				t.Errorf("run log = %q, want the dropped entry named by its setting and %s and never by its text, which can hold a credential", got, tt.wantPosition)
			}

			if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
				t.Fatalf("signalling self: %v", err)
			}
			r.waitForReturn(t, 10*time.Second, "after a shutdown signal")
		})
	}
}

// TestRunResolvesClientIPThroughConfiguredTrustedProxies pins the last Deps
// field main wires. Dropped, TRUSTED_PROXIES is still parsed and reported at
// startup while every access line names the proxy instead of an address an
// operator can block. client_ip is visible only in the access line, and run()
// replaces the capture prepareLifecycleRun installs, so the test reads the
// writer it hands run().
func TestRunResolvesClientIPThroughConfiguredTrustedProxies(t *testing.T) {
	// Serial (no t.Parallel): t.Setenv, a process-global slog default
	// and a process-wide signal.
	//
	// A beat id no other test in this package pings, since the metrics registry
	// is a package-level singleton shared by the whole test binary.
	const beat = "client-ip"
	addr, opsAddr := prepareLifecycleRun(t, beat)
	// Loopback, because that is what the socket peer of the request below is:
	// the trusted set has to contain the PEER for a forwarded header to be
	// consulted at all. Every other lifecycle boot leaves the variable unset.
	t.Setenv("TRUSTED_PROXIES", "127.0.0.1")
	logs := &runLog{}

	r := startLifecycleRun(t, logs)
	waitForHealthyWithin(t, opsAddr, 10*time.Second)

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+addr+"/api/beats/"+beat+"/ping", nil)
	if err != nil {
		t.Fatalf("building beat request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+testBeatToken)
	req.Header.Set("X-Forwarded-For", forwardedSender)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("ping %s: %v", req.URL, err)
	}
	if err := resp.Body.Close(); err != nil {
		t.Fatalf("close beat response body: %v", err)
	}
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("ping = %d, want 204: the access line under test is the one a RECORDED beat writes", resp.StatusCode)
	}

	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatalf("signalling self: %v", err)
	}
	r.waitForReturn(t, 10*time.Second, "after a shutdown signal")

	// Poll: run() has returned, so the line is written, but the goroutine
	// draining the pipe still has to be scheduled.
	want := "client_ip=" + forwardedSender
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Contains(logs.String(), want) {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Errorf("no access line reports %s; an unwired Deps.TrustedProxies leaves client_ip on the trusted proxy itself, so a token-guessing run past the throttle is attributed to the proxy and no source address is left to block. Log:\n%s", want, logs.String())
}

// forwardedSender is the address the trusted proxy claims the request came
// from, chosen from the RFC 5737 documentation range and distinct from the
// loopback socket peer so the two possible client_ip values cannot be confused.
const forwardedSender = "203.0.113.7"

// runLog collects what run() logs: a test hands it to startLifecycleRun as
// run()'s stderr. Writes come from run()'s own goroutines while the test body
// reads, so the buffer is mutex-guarded.
type runLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *runLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *runLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

// beatResponse is one ping answer: the status and the body a failure message
// should quote.
type beatResponse struct {
	body   string
	status int
}

// postBeat pings url with the given Authorization header, sending none when
// auth is empty.
func postBeat(t *testing.T, url, auth string) beatResponse {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url, nil)
	if err != nil {
		t.Fatalf("building beat request: %v", err)
	}
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("ping %s: %v", url, err)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<16))
	if err != nil {
		t.Fatalf("read beat response: %v", err)
	}
	if err := resp.Body.Close(); err != nil {
		t.Fatalf("close beat response body: %v", err)
	}
	return beatResponse{status: resp.StatusCode, body: string(body)}
}

// TestAwaitWatchLoopStaysSilentWhenTheLoopStoppedInsideAnExpiredGrace pins the
// teardown hook's guard: httpserver.Run hands the hook a context from the
// deadline srv.Shutdown just spent, so with the loop stopped and the context
// done a single select would pick at random and log a false "watch loop still
// running" on half of ordinary shutdowns. One call catches a collapsed select
// only half the time, so the test repeats it 200 times.
func TestAwaitWatchLoopStaysSilentWhenTheLoopStoppedInsideAnExpiredGrace(t *testing.T) {
	// Serial (no t.Parallel): capture.Default swaps the process-global slog
	// default.
	rec := capture.Default(t)

	stopped := make(chan struct{})
	close(stopped)
	expired, cancel := context.WithCancel(context.Background())
	cancel()

	for range 200 {
		awaitWatchLoop(expired, stopped)
	}

	if n := rec.CountLevel(slog.LevelWarn, stillRunningWarn); n != 0 {
		t.Errorf("%d spurious %q warnings over 200 teardowns with the loop already stopped, want 0: a stopped watch loop must never be reported as still running",
			n, stillRunningWarn)
	}
}

// TestAwaitWatchLoopWarnsOnceWhenTheLoopOutlivesTheGrace pins the WARN itself:
// when the grace is gone and the loop is still running, the abandoned
// deliveries never got logged, and this line is the operator's only trace that
// the shutdown tally is incomplete. Dropping it makes that loss silent.
func TestAwaitWatchLoopWarnsOnceWhenTheLoopOutlivesTheGrace(t *testing.T) {
	// Serial (no t.Parallel): capture.Default swaps the process-global slog
	// default.
	rec := capture.Default(t)

	running := make(chan struct{}) // never closed: the loop outlives the grace
	expired, cancel := context.WithCancel(context.Background())
	cancel()

	awaitWatchLoop(expired, running)

	if n := rec.CountLevel(slog.LevelWarn, stillRunningWarn); n != 1 {
		t.Errorf("%q at WARN = %d, want exactly 1; messages = %v", stillRunningWarn, n, rec.Messages())
	}
	// Both figures carry the diagnosis the line exists for: without "grace"
	// nothing names the constant to raise, and without "waited" the line cannot
	// distinguish a drain that ate the whole budget (waited near zero, the loop
	// never got a chance) from a wedged loop (waited near the grace), so it
	// reads as an accusation against the loop either way.
	if !rec.HasAttr(stillRunningWarn, "grace", shutdownGrace.String()) {
		t.Errorf("still-running warning omits grace=%s: nothing then names the constant an operator would raise; records = %v", shutdownGrace, rec.Records())
	}
	if _, reported := rec.AttrValue(stillRunningWarn, "waited"); !reported {
		t.Errorf("still-running warning omits the waited attr: the line cannot then tell a drain that consumed the whole budget from a wedged watch loop; records = %v", rec.Records())
	}
	if !rec.HasAttr(stillRunningWarn, "retryable", "false") {
		t.Errorf("still-running warning omits retryable=false: this WARN is the only trace of the notices an abandoned loop still held, and the loss family promises the attribute so a log rule can key on consequence; records = %v", rec.Records())
	}
}

// TestAwaitWatchLoopWaitsForALoopThatStopsInsideTheGrace pins that the hook
// actually WAITS: the single sender needs the window to finish abandoning its
// in-flight delivery so its log lines land instead of racing process exit. A
// hook that returned immediately would still pass both cases above, and the
// loss would only ever show up as missing log lines in production.
func TestAwaitWatchLoopWaitsForALoopThatStopsInsideTheGrace(t *testing.T) {
	// Serial (no t.Parallel): capture.Default swaps the process-global slog
	// default.
	rec := capture.Default(t)

	synctest.Test(t, func(t *testing.T) {
		const stopAfter = 50 * time.Millisecond
		stopping := make(chan struct{})
		teardownCtx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		start := time.Now()
		timer := time.AfterFunc(stopAfter, func() { close(stopping) })
		defer timer.Stop()

		awaitWatchLoop(teardownCtx, stopping)

		if waited := time.Since(start); waited != stopAfter {
			t.Errorf("awaitWatchLoop waited %s, want %s: it must wait for the watch loop so the sender's abandoned-delivery lines land before exit",
				waited, stopAfter)
		}
	})

	if rec.CountLevel(slog.LevelWarn, stillRunningWarn) != 0 {
		t.Errorf("messages = %v, want no still-running warning for a loop that stopped inside the grace", rec.Messages())
	}
}

// TestTeardownAfterServeExitMarksUnhealthyThenCancelsAndWaits pins the
// teardown when Serve returns before a signal: httpserver then skips the drain
// hooks, so this path alone closes beat admission, drains the health verdict
// and cancels the watch loop. The stop func closes watcherDone, so a teardown
// that waits before cancelling fails here.
func TestTeardownAfterServeExitMarksUnhealthyThenCancelsAndWaits(t *testing.T) {
	// Serial (no t.Parallel): capture.Default swaps the process-global slog
	// default.
	rec := capture.Default(t)

	st := health.NewStatus()
	st.Set(true)

	exitCtx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	watcherDone := make(chan struct{})
	admissionClosed := 0
	closeAdmission := func() { admissionClosed++ }
	stopCalls := 0
	stop := func() {
		stopCalls++
		close(watcherDone)
	}

	start := time.Now()
	teardownAfterServeExit(exitCtx, st, closeAdmission, stop, watcherDone)
	waited := time.Since(start)

	if admissionClosed != 1 {
		t.Errorf("admission closed %d times, want exactly 1: this path SKIPS httpserver's pre-drain hook, so nothing else closes beat admission, and a connection accepted just before the listener died could still record a ping behind the watch loop's tally", admissionClosed)
	}
	if stopCalls != 1 {
		t.Errorf("stop() called %d times, want exactly 1: an uncancelled watcher keeps alerting behind a server that stopped serving", stopCalls)
	}
	if st.Healthy() {
		t.Error("verdict still healthy after the serve loop exited: /healthz would call a stopping process healthy")
	}
	if !rec.Contains("serve loop exited, tearing down") {
		t.Errorf("messages = %v, want the non-graceful exit named; without it the watch loop's abandoned-delivery lines are read before anything says why", rec.Messages())
	}
	if n := rec.CountLevel(slog.LevelWarn, stillRunningWarn); n != 0 {
		t.Errorf("%q logged %d times, want 0: the loop stopped inside the grace", stillRunningWarn, n)
	}
	if waited > time.Second {
		t.Errorf("teardown took %s, want it to cancel the watch loop before waiting for it", waited)
	}
}

// TestStopBeforeServingEndsAsACleanStop pins the teardown for a signal that
// lands between the binds and RunWithOps: httpserver then closes the listeners
// and runs no hook, so this path alone closes admission and drains the verdict,
// and a stopped watch loop makes it a clean stop rather than a failed exit.
func TestStopBeforeServingEndsAsACleanStop(t *testing.T) {
	// Serial (no t.Parallel): capture.Default swaps the process-global slog
	// default.
	rec := capture.Default(t)

	st := health.NewStatus()
	st.Set(true)
	watcherDone := make(chan struct{})
	close(watcherDone)
	admissionClosed := 0

	if err := stopBeforeServing(st, func() { admissionClosed++ }, watcherDone, nil); err != nil {
		t.Errorf("stopBeforeServing = %v, want nil: a signal before the first request is an ordinary stop, and an error exit makes the restart look like a crash", err)
	}
	if admissionClosed != 1 {
		t.Errorf("admission closed %d times, want exactly 1: no pre-drain hook runs on this path", admissionClosed)
	}
	if st.Healthy() {
		t.Error("verdict still healthy after the stop: /healthz would call a stopping process healthy")
	}
	if !rec.Contains("shutting down") {
		t.Errorf("messages = %v, want the shutdown announced as on a graceful stop", rec.Messages())
	}
}

// TestStopBeforeServingKeepsTheListenerCloseFailure pins that a listener close
// failure RunWithOps reports on the pre-serve stop still fails the exit, after
// the same teardown a clean pre-serve stop runs.
func TestStopBeforeServingKeepsTheListenerCloseFailure(t *testing.T) {
	// Serial (no t.Parallel): capture.Default swaps the process-global slog
	// default.
	capture.Default(t)
	st := health.NewStatus()
	st.Set(true)
	watcherDone := make(chan struct{})
	close(watcherDone)
	closeFailure := errors.New("OPS_LISTEN_ADDR: closing the listener failed")

	if err := stopBeforeServing(st, func() {}, watcherDone, closeFailure); !errors.Is(err, closeFailure) {
		t.Errorf("stopBeforeServing = %v, want the close failure: dropping it would report a stop that leaked a listener as clean", err)
	}
	if st.Healthy() {
		t.Error("verdict still healthy after the stop: the close failure must not skip the teardown")
	}
}

// TestStopBeforeServingReportsALoopThatOutlivesTheGrace pins the overrun arm
// of the pre-serve stop: a watch loop still flushing when the grace ends must
// fail the exit, or exit 0 would vouch for notices the loop was still holding.
func TestStopBeforeServingReportsALoopThatOutlivesTheGrace(t *testing.T) {
	// Serial (no t.Parallel): capture.Default swaps the process-global slog
	// default.
	rec := capture.Default(t)

	synctest.Test(t, func(t *testing.T) {
		st := health.NewStatus()
		st.Set(true)
		stillRunning := make(chan struct{})

		err := stopBeforeServing(st, func() {}, stillRunning, nil)

		if err == nil || !strings.Contains(err.Error(), shutdownGrace.String()) {
			t.Errorf("stopBeforeServing = %v, want the abandoned-loop error naming the grace: a nil exit over an unstopped loop reads as a clean stop", err)
		}
		if n := rec.CountLevel(slog.LevelWarn, stillRunningWarn); n != 1 {
			t.Errorf("%q at WARN = %d, want 1: the overrun must be logged for the operator", stillRunningWarn, n)
		}
	})
}

// TestClassifyAbandonedWatchLoopDeniesACleanExitOverAnAbandonedLoop pins run's
// exit contract for the teardown verdict: an error already in hand names the
// earlier failure and wins, a loop that stopped keeps the stop clean, and a nil
// serve error over an unstopped loop must NOT read as a clean stop -- that exit 0
// would sit on top of the still-running WARN and vouch for notices the loop was
// still holding.
func TestClassifyAbandonedWatchLoopDeniesACleanExitOverAnAbandonedLoop(t *testing.T) {
	t.Parallel()
	sentinel := errors.New("serve failed")
	if got := classifyAbandonedWatchLoop(sentinel, false); !errors.Is(got, sentinel) {
		t.Errorf("error in hand = %v, want the sentinel to win: it names an earlier failure of the same sequence", got)
	}
	if got := classifyAbandonedWatchLoop(nil, true); got != nil {
		t.Errorf("clean stop = %v, want nil: a stopped loop must not fail the exit", got)
	}
	got := classifyAbandonedWatchLoop(nil, false)
	if got == nil {
		t.Fatal("nil over an unstopped loop, want an error: exit 0 would claim a clean stop over abandoned notices")
	}
	if !strings.Contains(got.Error(), shutdownGrace.String()) {
		t.Errorf("abandonment error %q does not name the grace constant an operator would raise", got)
	}
}

func TestWithWatchResultAddsOnlyAWatchLoopFailure(t *testing.T) {
	t.Parallel()
	serveErr := errors.New("serve failed")
	watchErr := errors.New("watch failed")
	result := func(err error) <-chan error {
		ch := make(chan error, 1)
		ch <- err
		return ch
	}
	if got := withWatchResult(serveErr, result(nil)); !errors.Is(got, serveErr) || got.Error() != serveErr.Error() {
		t.Errorf("a loop that returned nil = %v, want the serve error unchanged", got)
	}
	if got := withWatchResult(serveErr, make(chan error)); !errors.Is(got, serveErr) || got.Error() != serveErr.Error() {
		t.Errorf("an abandoned loop = %v, want the serve error unchanged", got)
	}
	if got := withWatchResult(nil, result(watchErr)); !errors.Is(got, watchErr) {
		t.Errorf("a loop that failed = %v, want its error", got)
	}
	if got := withWatchResult(serveErr, result(watchErr)); !errors.Is(got, serveErr) || !errors.Is(got, watchErr) {
		t.Errorf("both failed = %v, want both errors", got)
	}
}

// TestNewServerBoundsWholeRequestsAndRoutesConnectionErrorsThroughSlog pins
// server wiring that is silent when dropped: the read and write bounds (else a
// trickled body holds a goroutine), the MaxHeaderBytes cap (else one caller
// makes tocsin read 1 MiB of headers per connection) and WithSlogErrorLog (else
// "Accept error" lines lose their level). The header cap is read from
// config.MaxRequestHeaderBytes so the two cannot drift. The grace half pins
// that max(read, header + write) leaves awaitWatchLoop its reserve.
func TestNewServerBoundsWholeRequestsAndRoutesConnectionErrorsThroughSlog(t *testing.T) {
	// Serial (no t.Parallel): httpserver.WithSlogErrorLog resolves slog.Default()
	// as NewServer applies it, so the capture must be the default first.
	rec := capture.Default(t)

	srv := newServer(http.NotFoundHandler())

	if srv.ReadHeaderTimeout != requestHeaderTimeout {
		t.Errorf("ReadHeaderTimeout = %s, want %s: net/http arms only the header deadline while the headers are being read (the whole-request read deadline is installed after they are parsed), so httpserver's 10s default is a live slowloris window the read bound never cuts short -- a header term on its own past the whole-request budget the grace-margin check below keeps inside shutdownGrace", srv.ReadHeaderTimeout, requestHeaderTimeout)
	}
	if srv.ReadTimeout != requestReadTimeout {
		t.Errorf("ReadTimeout = %s, want %s: httpserver leaves it unset by default, and an unbounded read lets a trickled beat body hold a handler goroutine indefinitely", srv.ReadTimeout, requestReadTimeout)
	}
	if srv.WriteTimeout != requestWriteTimeout {
		t.Errorf("WriteTimeout = %s, want %s: an unbounded write lets a client that requests /metrics and never reads the response pin the goroutine in Write", srv.WriteTimeout, requestWriteTimeout)
	}
	// srv.Shutdown waits for in-flight requests out of the same budget as the
	// pre-drain and awaitWatchLoop, so the worst-case request must finish with
	// grace left. net/http starts both read deadlines from one instant and arms the
	// write deadline after the headers, so the worst case is the longer of the read
	// bound and header plus write; asserting only one lets the other grow past it.
	const teardownReserve = 3 * time.Second // what the constants' comment promises awaitWatchLoop
	if stop := shutdownGrace + opsShutdownGrace; stop >= 10*time.Second {
		t.Errorf("shutdownGrace + opsShutdownGrace = %s, want under Docker's default 10s stop timeout: the operations listener drains after the ping listener, so the two budgets add, and SIGKILL would cut the abandoned-loop WARN", stop)
	}
	if worst := max(requestReadTimeout, requestHeaderTimeout+requestWriteTimeout); worst > shutdownGrace-teardownReserve {
		t.Errorf("worst-case active request = %s, want <= %s (shutdownGrace %s less the %s the constants' comment reserves for the watch-loop teardown): a bound this size lets one authenticated slow caller eat the grace awaitWatchLoop needs to collect the loop and flush its abandoned-notice WARN", worst, shutdownGrace-teardownReserve, shutdownGrace, teardownReserve)
	}
	if srv.MaxHeaderBytes != config.MaxRequestHeaderBytes {
		t.Errorf("MaxHeaderBytes = %d, want %d: the default is net/http's 1 MiB, so an unauthenticated caller can make this process read a megabyte of header per connection, and the beat token maximum config enforces at startup stops bounding what a ping can actually carry", srv.MaxHeaderBytes, config.MaxRequestHeaderBytes)
	}
	if srv.ErrorLog == nil {
		t.Fatal("ErrorLog is nil, so net/http's connection-level errors go to the standard logger: an accept failure -- a whole-service outage here -- arrives as an unstructured, level-less line")
	}

	srv.ErrorLog.Print("http: Accept error: httpserver: the listener could not accept a connection: too many open files; retrying in 5ms")

	if n := rec.CountLevel(slog.LevelError, "Accept error"); n != 1 {
		t.Errorf("accept-error lines at ERROR = %d, want 1: tocsin's only job is answering pings, so an accept failure is an outage rather than a degradation; records = %v", n, rec.Records())
	}
}

// TestRunServesTheHealthVerdictOnHealthz pins the composition root's /healthz
// wiring: the webapi tests inject a fixed verdict, so only this test sees that
// run() puts the health handler in that slot. With obs.Handler there /healthz
// answers 200 with the wrong body, and an unwired route answers 404. It also
// pins that run() publishes tocsin_build_info, which TocsinRestartChurn joins on.
func TestRunServesTheHealthVerdictOnHealthz(t *testing.T) {
	// Serial (no t.Parallel): t.Setenv, a process-global slog default, a
	// process-wide signal.
	//
	// A beat id no other test in this package pings, since the metrics
	// registry is a package-level singleton shared by the whole test binary.
	addr, opsAddr := prepareLifecycleRun(t, "healthz-probe")

	r := startLifecycleRun(t, os.Stderr)
	waitForHealthyWithin(t, opsAddr, 10*time.Second)

	if status, _ := getHealthz(t, addr); status != http.StatusNotFound {
		t.Errorf("GET /healthz on the ping port = %d, want 404: /healthz and /metrics are served only on OPS_LISTEN_ADDR", status)
	}
	checkProbe(t, "/healthz on a serving switch", opsAddr, "/healthz")
	if got := scrapeCounter(t, `tocsin_build_info{version="`+version+`"}`); got != 1 {
		t.Errorf("tocsin_build_info{version=%q} = %v, want 1: a rule joining on it drops a running tocsin", version, got)
	}

	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatalf("signalling self: %v", err)
	}
	r.waitForReturn(t, 10*time.Second, "after a shutdown signal")
}

// The reasons as an operator reads them in a probe body, written out here so a
// changed constant fails these tests.
const (
	wantNotServing   = "tocsin is starting, shutting down or not running all its loops"
	wantStaleVerdict = "tocsin's health verdict has stopped refreshing"
	wantSenderStop   = "a loop that sends notices has stopped"
	wantObserverStop = "the loop that judges beats has stopped"
	wantUnkept       = "tocsin cannot save its state to /data"
)

type gatedNotifier struct {
	entered chan struct{}
	release chan struct{}
}

func newGatedNotifier() *gatedNotifier {
	return &gatedNotifier{entered: make(chan struct{}, 8), release: make(chan struct{})}
}

func (n *gatedNotifier) hold() error {
	n.entered <- struct{}{}
	<-n.release
	return nil
}

func (n *gatedNotifier) BeatMissing(context.Context, string, state.Outage) error {
	return n.hold()
}

func (n *gatedNotifier) BeatRecovered(context.Context, string, state.Outage) error {
	return n.hold()
}

func (n *gatedNotifier) BeatOutageHistory(context.Context, string, []state.Outage) error {
	return n.hold()
}

// healthProbes is run()'s health wiring around a real Watcher, with fast ticks
// for a synctest bubble: the owner sets the verdict every 100ms, its own lease
// is 300ms, both loops tick every second, the observer's lease is 3s and the
// sender's 6s: one second for the delivery and two for the note before it.
type healthProbes struct {
	st      *health.Status
	loops   *health.Loops
	watcher *watch.Watcher
	healthz http.Handler
	readyz  http.Handler
}

func newHealthProbes(t *testing.T, n watch.Notifier, beat watch.Beat) *healthProbes {
	t.Helper()
	return newHealthProbesKeeping(t, n, beat, watch.Memory{Save: func(map[string]state.Beat, time.Time) error { return nil }})
}

func newHealthProbesKeeping(t *testing.T, n watch.Notifier, beat watch.Beat, memory watch.Memory) *healthProbes {
	t.Helper()
	quiet := slog.New(slog.DiscardHandler)
	st := health.NewStatus(health.WithLogger(quiet))
	loops, err := health.NewLoops(st, health.LoopsOptions{Logger: quiet, Tick: 100 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	w, err := watch.New([]watch.Beat{beat}, []watch.Service{{Name: "chat", Notifier: n}}, loops, watch.Cadence{Tick: time.Second, SendBudget: time.Second}, time.Now, time.Now(), memory)
	if err != nil {
		t.Fatal(err)
	}
	return &healthProbes{
		st: st, loops: loops, watcher: w,
		healthz: healthzHandler(st, loops.Lease(), w.Pulses()),
		readyz:  readyzHandler(st, loops.Lease()),
	}
}

// run starts the watcher and, under ownerCtx, the verdict's owner, and returns
// a wait for the watcher's shutdown tally.
func (p *healthProbes) run(t *testing.T, ctx, ownerCtx context.Context) (wait func()) {
	go func() { _ = p.loops.Run(ownerCtx) }()
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := p.watcher.Run(ctx); err != nil {
			t.Errorf("Run = %v, want nil", err)
		}
	}()
	return func() { <-done }
}

func (p *healthProbes) expect(t *testing.T, state string, healthz, readyz []string) {
	t.Helper()
	for _, probe := range []struct {
		name    string
		h       http.Handler
		reasons []string
	}{{"/healthz", p.healthz, healthz}, {"/readyz", p.readyz, readyz}} {
		w := httptest.NewRecorder()
		probe.h.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil))
		checkVerdict(t, probe.name+" "+state, w.Code, w.Header().Get("Cache-Control"), w.Body.String(), probe.reasons)
	}
}

type probeVerdict struct {
	Status  string   `json:"status"`
	Reasons []string `json:"reasons"`
}

// checkVerdict checks one probe answer: no reasons means 200 "ok", any means 503
// "unhealthy" listing exactly them, and neither may be cached.
func checkVerdict(t *testing.T, where string, code int, cacheControl, body string, reasons []string) {
	t.Helper()
	wantCode, wantStatus := http.StatusOK, "ok"
	if len(reasons) > 0 {
		wantCode, wantStatus = http.StatusServiceUnavailable, "unhealthy"
	}
	if code != wantCode {
		t.Errorf("%s = %d, want %d", where, code, wantCode)
	}
	dec := json.NewDecoder(strings.NewReader(body))
	dec.DisallowUnknownFields()
	var got probeVerdict
	if err := dec.Decode(&got); err != nil {
		t.Errorf("%s body %q is not a verdict: %v", where, body, err)
	} else if err := dec.Decode(new(json.RawMessage)); !errors.Is(err, io.EOF) {
		t.Errorf("%s body %q holds more than one verdict", where, body)
	} else if got.Status != wantStatus || !slices.Equal(got.Reasons, reasons) {
		t.Errorf("%s = %q %q, want %q %q", where, got.Status, got.Reasons, wantStatus, reasons)
	}
	if cacheControl != "no-store" {
		t.Errorf("%s Cache-Control = %q, want no-store: a cached answer outlives the state it reports", where, cacheControl)
	}
}

func checkProbe(t *testing.T, where, addr, path string, reasons ...string) {
	t.Helper()
	status, body, cacheControl := getOps(t, addr, path, "")
	checkVerdict(t, where, status, cacheControl, body, reasons)
}

// TestHealthProbesFollowTheWatchLoops pins what /healthz and /readyz answer as a
// real Watcher runs: unhealthy before anything runs, healthy while it idles past
// both loop leases, a delivery held past the sender's lease named on /healthz
// at once, both probes unhealthy once the owner samples it (/readyz with only
// its general reason), and healthy again only once the owner samples the
// finished delivery. The owner starts 50ms after the
// loops' tickers, so its samples fall between the lease's second boundaries.
func TestHealthProbesFollowTheWatchLoops(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		n := newGatedNotifier()
		p := newHealthProbes(t, n, watch.Beat{ID: "probe-held-delivery", Deadline: 20 * time.Second})
		p.expect(t, "before the loops run", []string{wantNotServing, wantObserverStop, wantSenderStop}, []string{wantNotServing})

		ctx, cancel := context.WithCancel(t.Context())
		// A failed check below must still stop the run: the release lets a held
		// delivery return, and the cancel ends both loops.
		release := sync.OnceFunc(func() { close(n.release) })
		defer cancel()
		defer release()
		time.Sleep(50 * time.Millisecond)
		wait := p.run(t, ctx, ctx)
		time.Sleep(10 * time.Second)
		synctest.Wait()
		p.expect(t, "while the watcher idles past both leases", nil, nil)

		select {
		case <-n.entered:
		case <-time.After(time.Minute):
			t.Fatal("the beat's missing notice was never delivered")
		}
		time.Sleep(6*time.Second + 10*time.Millisecond)
		synctest.Wait()
		p.expect(t, "just past the sender's lease, before the owner samples it", []string{wantSenderStop}, nil)
		time.Sleep(50 * time.Millisecond)
		synctest.Wait()
		p.expect(t, "with a delivery held past the sender's lease", []string{wantNotServing, wantSenderStop}, []string{wantNotServing})

		release()
		synctest.Wait()
		p.expect(t, "once the delivery returns, before the owner samples it", []string{wantNotServing}, []string{wantNotServing})
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		p.expect(t, "after the owner samples the finished delivery", nil, nil)

		p.st.BeginDrain()
		time.Sleep(200 * time.Millisecond)
		synctest.Wait()
		p.expect(t, "after BeginDrain", []string{wantNotServing}, []string{wantNotServing})
		cancel()
		wait()
	})
}

// TestHealthzNamesAFolderNobodyCanWrite pins that /healthz alone fails, with its
// reason, when tocsin started without a usable folder and when two saves have
// failed: tocsin still records pings, which is what /readyz says.
func TestHealthzNamesAFolderNobodyCanWrite(t *testing.T) {
	t.Parallel()
	full := func(map[string]state.Beat, time.Time) error { return errors.New("no space") }
	for name, tc := range map[string]struct {
		memory watch.Memory
		first  []string
	}{
		"no usable folder at the start": {first: []string{wantUnkept}},
		"a disk that fills up":          {memory: watch.Memory{Save: full}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				p := newHealthProbesKeeping(t, newGatedNotifier(), watch.Beat{ID: "probe-unkept", Deadline: time.Hour}, tc.memory)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				time.Sleep(50 * time.Millisecond)
				wait := p.run(t, ctx, ctx)
				time.Sleep(90 * time.Second)
				synctest.Wait()
				p.expect(t, "after the first save", tc.first, nil)
				time.Sleep(time.Minute)
				synctest.Wait()
				p.expect(t, "two minutes without a save", []string{wantUnkept}, nil)
				cancel()
				wait()
			})
		})
	}
}

// TestHealthProbesNameAStoppedVerdictOwner pins the freshness check: an owner
// that stops setting a healthy verdict fails both probes on its own reason once
// its 300ms lease runs out, before any loop's lease does.
func TestHealthProbesNameAStoppedVerdictOwner(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		p := newHealthProbes(t, newGatedNotifier(), watch.Beat{ID: "probe-stopped-owner", Deadline: time.Hour})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		ownerCtx, stopOwner := context.WithCancel(ctx)
		wait := p.run(t, ctx, ownerCtx)
		synctest.Wait()
		p.expect(t, "while the owner runs", nil, nil)

		// The owner's last verdict is the one it set as it started, now.
		stopOwner()
		time.Sleep(290 * time.Millisecond)
		synctest.Wait()
		p.expect(t, "inside the owner's lease after it stopped", nil, nil)
		time.Sleep(20 * time.Millisecond)
		synctest.Wait()
		p.expect(t, "past the owner's lease after it stopped", []string{wantStaleVerdict}, []string{wantStaleVerdict})
		cancel()
		wait()
	})
}

// getOps GETs path on a serving tocsin's ops listener, with host as the Host
// header unless it is empty, and returns the status, the body and the
// Cache-Control header.
func getOps(t *testing.T, addr, path, host string) (status int, body, cacheControl string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+addr+path, nil)
	if err != nil {
		t.Fatalf("building %s request: %v", path, err)
	}
	if host != "" {
		req.Host = host
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("probe %s: %v", path, err)
	}
	defer func() {
		if err := resp.Body.Close(); err != nil {
			t.Errorf("close %s body: %v", path, err)
		}
	}()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<16))
	if err != nil {
		t.Fatalf("read %s body: %v", path, err)
	}
	return resp.StatusCode, string(raw), resp.Header.Get("Cache-Control")
}

func getHealthz(t *testing.T, addr string) (int, string) {
	t.Helper()
	return getHealthzAsHost(t, addr, "")
}

// pingAsHost sends one valid ping of the host-gate beat to the ping listener
// under host and answers its status.
func pingAsHost(t *testing.T, addr, host string) int {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+addr+"/api/beats/host-gate/ping", nil)
	if err != nil {
		t.Fatalf("building the beat request: %v", err)
	}
	req.Host = host
	req.Header.Set("Authorization", "Bearer "+testBeatToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /api/beats/host-gate/ping as %s: %v", host, err)
	}
	_ = resp.Body.Close()
	return resp.StatusCode
}

func getHealthzAsHost(t *testing.T, addr, host string) (int, string) {
	t.Helper()
	status, body, _ := getOps(t, addr, "/healthz", host)
	return status, body
}

// TestSignalBetweenTheBindsAndServingIsACleanStop pins the exit for a signal
// that lands after both binds but before RunWithOps serves: httpserver then
// refuses to serve, runs no hook and returns nil, and run() must still tear
// down and return nil rather than call the unserved watch loop abandoned.
func TestSignalBetweenTheBindsAndServingIsACleanStop(t *testing.T) {
	// Serial (no t.Parallel): t.Setenv, a process-global slog default,
	// a process-wide signal and the beforeServe seam.
	prepareLifecycleRun(t, "api")
	logs := &runLog{}
	realBeforeServe := beforeServe
	beforeServe = func(ctx context.Context, ln net.Listener) net.Listener {
		if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
			t.Errorf("signalling self: %v", err)
		}
		<-ctx.Done()
		return ln
	}
	t.Cleanup(func() { beforeServe = realBeforeServe })

	r := startLifecycleRun(t, logs)
	r.waitForReturn(t, 5*time.Second, "after a signal that landed before serving")
	// The first line proves the signal hit the pre-serve window; without it a
	// run that served anyway would pass too.
	for _, want := range []string{"httpserver.ops_listener.unserved", `msg="shutting down"`, `msg="watch loop stopped"`} {
		waitForLogWithin(t, logs, want, 2*time.Second)
	}
}
