package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// reexecMain is the first argument that turns this test binary into tocsin
// itself. An argument, not an environment variable: `go test` never passes it,
// so an ambient value cannot replace a test run with a boot.
const reexecMain = "tocsin-test-reexec-main"

// TestMain re-executes the test binary as tocsin itself when its first
// argument is reexecMain, so main()'s argv dispatch can be observed from a
// child process. The sentinel is removed
// before main() reads os.Args. Otherwise it clears tocsin's settings, so an
// ambient value cannot change which gate a fixture reaches, and runs the
// package's tests. The child keeps the environment its parent composed.
func TestMain(m *testing.M) {
	// Never the machine's own /data: no test may leave a memory there. A child
	// process takes its folder from the environment.
	stateDir = os.Getenv("TOCSIN_TEST_STATE_DIR")
	if len(os.Args) > 1 && os.Args[1] == reexecMain {
		os.Args = append(os.Args[:1], os.Args[2:]...)
		main()
		return
	}
	for _, key := range tocsinSettings {
		if err := os.Unsetenv(key); err != nil {
			panic(err)
		}
	}
	os.Exit(m.Run())
}

// tocsinSettings is every variable tocsin's configuration reads.
var tocsinSettings = []string{
	"ALLOWED_HOSTS", "BEATS", "BEAT_TOKEN", "BEAT_TOKEN_FILE", "TOCSIN_BEAT_TOKENS",
	"TOCSIN_BEAT_TOKENS_FILE", "NOTIFY_DISCORD_ADDRESS", "NOTIFY_DISCORD_ADDRESS_FILE",
	"LISTEN_ADDR", "LOG_FORMAT", "LOG_LEVEL", "MISSING_REPEAT_INTERVAL", "NODE_NAME",
	"OPS_LISTEN_ADDR", "TRUSTED_PROXIES", "HTTP_PROXY", "HTTPS_PROXY",
	"NO_PROXY", "http_proxy", "https_proxy", "no_proxy",
}

// childEnv builds a re-executed tocsin child's environment: the parent's, with
// LOG_LEVEL pinned to info because several cases use an INFO line as the
// no-boot oracle, and LOG_FORMAT to text, which logFields reads. Each env entry is then applied: "KEY=" removes KEY entirely
// (config.Load refuses a present but empty _FILE variable, which would fail the
// wrong gate), anything else overrides. os/exec keeps the last duplicate, so a
// caller's own LOG_LEVEL still wins.
func childEnv(env []string) []string {
	// atexit_sleep_ms=0: under -race each child would otherwise sleep a
	// second at exit.
	out := append(os.Environ(), "LOG_LEVEL=info", "LOG_FORMAT=text", "GORACE=atexit_sleep_ms=0")
	for _, e := range env {
		if key, val, _ := strings.Cut(e, "="); val == "" {
			out = slices.DeleteFunc(out, func(entry string) bool {
				return strings.HasPrefix(entry, key+"=")
			})
			continue
		}
		out = append(out, e)
	}
	return out
}

// bootEnv is one configuration tocsin boots from, as childEnv entries: the
// beats spec, the webhook, the listen address, and every secret variable
// CLEARED. Single home, so a newly required _FILE gate cannot leave one boot
// test failing at the config gate while its sibling reaches the gate it means
// to exercise -- the CLI half of main_test.go's installRunEnv.
func bootEnv(beats, addr string) []string {
	return bootEnvOps(beats, addr, "127.0.0.1:0")
}

// bootEnvOps is bootEnv with the operations address chosen by the caller.
func bootEnvOps(beats, addr, opsAddr string) []string {
	env := []string{
		"BEATS=" + beats,
		"NOTIFY_DISCORD_ADDRESS=" + testWebhookURL,
		"LISTEN_ADDR=" + addr,
		"OPS_LISTEN_ADDR=" + opsAddr,
	}
	for _, key := range secretEnvKeys {
		env = append(env, key+"=")
	}
	// After the clearing sweep, because TOCSIN_BEAT_TOKENS is in it: the tokens are
	// REQUIRED, so a child that cleared them exits at the configuration gate
	// instead of booting.
	env = append(env, "TOCSIN_BEAT_TOKENS="+beatTokensFor(beats, testBeatToken))
	return env
}

// runMain re-executes this test binary as tocsin with args and env, returning
// the child's exit code and its combined output. An env entry "KEY=" removes
// KEY from the child environment rather than blanking it.
func runMain(t *testing.T, env []string, args ...string) (int, string) {
	t.Helper()
	// Bounded: every case asserts the child EXITS (a probe verdict, a usage
	// error, a rejected boot). If a regression makes it boot instead, the
	// child would otherwise hold CombinedOutput open until the package-wide
	// test timeout panics; the kill turns that into this test's failure.
	// Background, not t.Context(): cancel is registered as a Cleanup, and
	// t.Context() is already cancelled by the time Cleanups run.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, os.Args[0], append([]string{reexecMain}, args...)...)
	cmd.Env = append(childEnv(env), "TOCSIN_TEST_STATE_DIR="+t.TempDir())
	out, err := cmd.CombinedOutput()
	var exitErr *exec.ExitError
	switch {
	case err == nil:
		return 0, string(out)
	case errors.As(err, &exitErr):
		return exitErr.ExitCode(), string(out)
	default:
		t.Fatalf("re-exec %v: %v", args, err)
		return -1, ""
	}
}

// servingTocsin is one tocsin child that has reported its bound listeners: the
// process, the ping and operations addresses it bound, and its stderr, which
// one goroutine reads into lines independently of the health poll until the
// pipe closes; after a read error it keeps scanErr and discards the rest.
// lines and scanErr may be read only after drained is closed.
type servingTocsin struct {
	cmd     *exec.Cmd
	addr    string
	opsAddr string
	lines   []string
	scanErr error
	drained chan struct{}

	reapOnce sync.Once
	waitErr  error
}

// reap waits for the stderr drain, then for the child, once, and gives every
// caller that exit result: cmd.Wait closes the pipe the drain reads, and a
// reaped child cannot be waited for again.
func (k *servingTocsin) reap() error {
	k.reapOnce.Do(func() {
		<-k.drained
		k.waitErr = k.cmd.Wait()
	})
	return k.waitErr
}

// interrupt asks the child for a graceful stop, then returns every line it
// logged and its exit result. A failed stderr read stops the test before its
// caller reads the log; startServingTocsin's Cleanup reports it.
func (k *servingTocsin) interrupt(t *testing.T) ([]string, error) {
	t.Helper()
	if err := k.cmd.Process.Signal(os.Interrupt); err != nil {
		t.Fatalf("signalling tocsin: %v", err)
	}
	err := k.reap()
	if k.scanErr != nil {
		t.FailNow()
	}
	return k.lines, err
}

// logFields parses one slog text line into its top-level key=value fields,
// unquoting quoted keys and values, so text inside a quoted field never reads
// as a field. It reports whether the whole line is one well-formed record:
// slog's TextHandler separates fields with a space and quotes an empty value
// and any value holding a space, "=" or a quote, so a missing separator, a key
// with no value or a bare value it would have quoted is malformed, and fields
// then holds only the fields parsed up to the fault, including one whose
// separator is missing.
func logFields(line string) (map[string]string, bool) {
	fields := map[string]string{}
	rest := line
	for {
		rest = strings.TrimLeft(rest, " ")
		if rest == "" {
			return fields, true
		}
		key, after, ok := cutLogToken(rest, "= ")
		if !ok || !strings.HasPrefix(after, "=") {
			return fields, false
		}
		value, after, ok := cutLogToken(after[1:], " ")
		if !ok {
			return fields, false
		}
		fields[key] = value
		if after != "" && !strings.HasPrefix(after, " ") {
			return fields, false
		}
		rest = after
	}
}

// cutLogToken splits s after its first token: a Go-quoted string, unquoted, or
// the bytes before the first of stops, of which there must be at least one and
// none of them "=" or a quote, since slog quotes a value holding either.
func cutLogToken(s, stops string) (token, rest string, ok bool) {
	if strings.HasPrefix(s, `"`) {
		quoted, err := strconv.QuotedPrefix(s)
		if err != nil {
			return "", "", false
		}
		token, err = strconv.Unquote(quoted)
		return token, s[len(quoted):], err == nil
	}
	i := strings.IndexAny(s, stops)
	if i < 0 {
		i = len(s)
	}
	return s[:i], s[i:], i > 0 && !strings.ContainsAny(s[:i], `="`)
}

// startServingTocsin re-executes this test binary as tocsin with env and blocks
// until it logs its bound listeners, recording their addresses, and its
// /healthz answers 200: the health loops start only after the "app.server.started" line,
// so a probe right after it can read 503. The CLI boot tests share it so the
// boot and the parse of its "app.server.started" record cannot drift apart and hang one
// of them. Port 0 keeps the child off reserved ports, and childEnv's LOG_LEVEL=info
// keeps the lines the oracles read.
func startServingTocsin(t *testing.T, env []string) *servingTocsin {
	t.Helper()
	// Background, not t.Context(): this child must outlive the test body so the
	// caller can signal it and drain its shutdown lines, and its teardown is
	// registered as a Cleanup, by which point t.Context() is already cancelled.
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, os.Args[0], reexecMain)
	cmd.Env = append(childEnv(env), "TOCSIN_TEST_STATE_DIR="+t.TempDir())
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatalf("stderr pipe: %v", err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start tocsin: %v", err)
	}

	child := &servingTocsin{cmd: cmd, drained: make(chan struct{})}
	// The one place a stderr read error is reported, whichever path ended the
	// test: the drain is complete once reap returns.
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = child.reap()
		if child.scanErr != nil {
			t.Errorf("reading tocsin's stderr: %v; log so far:\n%s", child.scanErr, strings.Join(child.lines, "\n"))
		}
	})
	// ready closes at the first "app.server.started" line, with addr and opsAddr set
	// from it when the whole record parses, or when the scan stops, so a
	// malformed record or a failed read ends the wait at once instead of at the
	// child's deadline.
	ready := make(chan struct{})
	announce := sync.OnceFunc(func() { close(ready) })
	go func() {
		defer close(child.drained)
		heard := false
		scanner := bufio.NewScanner(stderr)
		for scanner.Scan() {
			line := scanner.Text()
			child.lines = append(child.lines, line)
			if fields, ok := logFields(line); !heard && fields["msg"] == "app.server.started" {
				heard = true
				if ok {
					child.addr, child.opsAddr = fields["addr"], fields["ops_addr"]
				}
				announce()
			}
		}
		child.scanErr = scanner.Err()
		announce()
		if child.scanErr != nil {
			_, _ = io.Copy(io.Discard, stderr)
		}
	}()
	<-ready
	if child.addr == "" || child.opsAddr == "" {
		_ = cmd.Process.Kill()
		<-child.drained
		t.Fatalf("tocsin never reported both bound listeners in a well-formed listening record; log:\n%s", strings.Join(child.lines, "\n"))
	}
	waitForHealthyWithin(t, child.opsAddr, 10*time.Second)
	return child
}

// TestHealthSubcommandAsksTheListenerWithoutBooting pins the Docker
// healthcheck contract: `tocsin health` GETs /healthz on OPS_LISTEN_ADDR's
// port, on loopback or on the one address OPS_LISTEN_ADDR names, exits with
// that verdict, and never falls through into the server. LISTEN_ADDR's port
// serves no /healthz, so a probe aimed there fails.
func TestHealthSubcommandAsksTheListenerWithoutBooting(t *testing.T) {
	t.Run("nothing listening", func(t *testing.T) {
		code, out := runMain(t, []string{"OPS_LISTEN_ADDR=" + unusedLoopbackAddr(t)}, "health")
		if code != 1 {
			t.Errorf("tocsin health with no listener = exit %d, want 1: %s", code, out)
		}
		if strings.Contains(out, "app.server.started") {
			t.Errorf("tocsin health booted the server: %s", out)
		}
	})

	t.Run("serving tocsin", func(t *testing.T) {
		addr, opsAddr := unusedLoopbackAddrPair(t)
		startServingTocsin(t, bootEnvOps("cli-health-probe:1m", addr, opsAddr))
		_, port, err := net.SplitHostPort(opsAddr)
		if err != nil {
			t.Fatalf("split %q: %v", opsAddr, err)
		}
		code, out := runMain(t, []string{"OPS_LISTEN_ADDR=:" + port}, "health")
		if code != 0 {
			t.Errorf("tocsin health against a serving tocsin = exit %d, want 0: %s", code, out)
		}
		_, pingPort, err := net.SplitHostPort(addr)
		if err != nil {
			t.Fatalf("split %q: %v", addr, err)
		}
		if code, out := runMain(t, []string{"OPS_LISTEN_ADDR=:" + pingPort}, "health"); code != 1 {
			t.Errorf("tocsin health aimed at the ping port = exit %d, want 1: /healthz is served only on the operations port: %s", code, out)
		}
	})
}

// unusedLoopbackAddrPair reserves two loopback ports at once and releases
// them, for a run told both listener addresses before it binds. Two separate
// reservations can return one port, which tocsin refuses as one socket.
func unusedLoopbackAddrPair(t *testing.T) (addr, opsAddr string) {
	t.Helper()
	first, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Skipf("cannot reserve a port: %v", err)
	}
	defer func() { _ = first.Close() }()
	return first.Addr().String(), unusedLoopbackAddr(t)
}

// unusedLoopbackAddr reserves and releases a loopback port, for a child that
// must be told its address before it binds.
func unusedLoopbackAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Skipf("cannot reserve a port: %v", err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatalf("releasing the reserved port: %v", err)
	}
	return addr
}

// TestHelpListsEveryCommand pins that `tocsin help` names every command on
// standard output and starts nothing.
func TestHelpListsEveryCommand(t *testing.T) {
	code, out := runMain(t, nil, "help")
	if code != 0 {
		t.Errorf("tocsin help = exit %d, want 0", code)
	}
	var got []string
	for line := range strings.Lines(out) {
		command, _, _ := strings.Cut(line, "  ")
		got = append(got, strings.TrimSpace(command))
	}
	if want := []string{"tocsin", "tocsin health", "tocsin help", "tocsin test", "tocsin version"}; !slices.Equal(got, want) {
		t.Errorf("tocsin help lists %q, want %q", got, want)
	}
}

// TestTheLogIsJSONAtFirst reads the first line of a start without LOG_FORMAT.
func TestTheLogIsJSONAtFirst(t *testing.T) {
	_, out := runMain(t, []string{"LOG_FORMAT="}, "serve")
	first, _, _ := strings.Cut(out, "\n")
	var line struct {
		Time time.Time `json:"time"`
		Msg  string    `json:"msg"`
	}
	if err := json.Unmarshal([]byte(first), &line); err != nil || line.Msg != "lifecycle.app.started" || line.Time.Location() != time.UTC {
		t.Errorf("first line = %q (%v), want lifecycle.app.started in JSON with its time in UTC", first, err)
	}
}

// TestUnknownSubcommandExitsTwoWithoutBooting pins that an unrecognized argv
// is a usage error, not an accidental boot: a mistyped healthcheck command
// must not start a second switch on the same port. It exits through the
// line every failed start writes, which TocsinExitedWithError reads.
func TestUnknownSubcommandExitsTwoWithoutBooting(t *testing.T) {
	// The argument stands in for a credential a miswired command line
	// expanded into argv: the exit line must not echo it.
	const canary = "https://relay.example/hooks/argvcanary"
	code, out := runMain(t, nil, canary)
	if code != 2 {
		t.Errorf("tocsin %s = exit %d, want 2: %s", canary, code, out)
	}
	if !strings.Contains(out, `level=ERROR msg=app.start.failed stage=command `) {
		t.Errorf("output = %q, want the usage failure on the one exit line: a mistyped container command crash-loops while publishing no metrics at all, so this line is the only trace of the cause", out)
	}
	if !strings.Contains(out, "unknown command") || !strings.Contains(out, "\ntocsin health ") {
		t.Errorf("output = %q, want the error and the commands there are", out)
	}
	for _, leak := range []string{"argvcanary", "relay.example"} {
		if strings.Contains(out, leak) {
			t.Errorf("output = %q, echoes %q from the rejected argument", out, leak)
		}
	}
	if strings.Contains(out, "app.server.started") {
		t.Errorf("an unknown subcommand booted the server: %s", out)
	}
}

// TestSignalledTocsinLogsTheCleanStopAsItsLastLineAndExitsZero pins the graceful
// stop as an operator reads it: app.stop.finished as the last line and exit 0 tell a
// stop that finished apart from one killed at the container stop timeout, which
// also logs app.stop.started and goes quiet.
func TestSignalledTocsinLogsTheCleanStopAsItsLastLineAndExitsZero(t *testing.T) {
	child := startServingTocsin(t, bootEnv("cli-clean-stop:1m", "127.0.0.1:0"))
	lines, err := child.interrupt(t)
	log := strings.Join(lines, "\n")

	if err != nil {
		t.Errorf("tocsin after an interrupt = %v, want exit 0; a clean stop reported as a failure makes an ordinary restart look like a crash. log:\n%s", err, log)
	}
	if !strings.Contains(log, `msg=app.stop.started`) {
		t.Errorf("log never announced the shutdown:\n%s", log)
	}
	last := ""
	if len(lines) > 0 {
		last = lines[len(lines)-1]
	}
	if fields, ok := logFields(last); !ok || fields["msg"] != "app.stop.finished" {
		t.Errorf("last log line = %q, want the clean-stop line; without it a stop that finished under its own power and one killed at the container stop timeout leave identical logs. log:\n%s", last, log)
	}
}

// TestConfiguredLogLevelReachesTheRunningProcess pins that run() applies the
// parsed level to the handler it installed before config parsing. Without that
// call the process stays at INFO while the startup summary reports DEBUG; the
// config suite pins parsing only and in-process tests cannot see run()'s
// handler, so a child process is the oracle, reading the access line httpserver
// logs at DEBUG for the 200 /healthz probe startServingTocsin waits on.
func TestConfiguredLogLevelReachesTheRunningProcess(t *testing.T) {
	// LOG_LEVEL=debug is appended AFTER childEnv's pinned info and os/exec keeps
	// the last duplicate, so it is the variable under test.
	child := startServingTocsin(t, append(bootEnv("cli-log-level:1m", "127.0.0.1:0"), "LOG_LEVEL=debug"))
	lines, err := child.interrupt(t)
	if err != nil {
		t.Errorf("tocsin after an interrupt = %v, want exit 0. log:\n%s", err, strings.Join(lines, "\n"))
	}
	if !slices.ContainsFunc(lines, func(line string) bool {
		return strings.Contains(line, "level=DEBUG") && strings.Contains(line, "path=/healthz") && strings.Contains(line, "status=200")
	}) {
		t.Errorf("no DEBUG line for the /healthz probe, so the parsed LOG_LEVEL never reached the handler: the level an operator turns up to diagnose an outage is reported as applied in the startup summary and silently discarded. log:\n%s",
			strings.Join(lines, "\n"))
	}
}

// TestRejectedConfigExitsOneWithoutLeakingTheWebhook pins the boot-failure
// contract end to end: a rejected configuration exits 1 (so the container
// restarts instead of idling as a dead switch), says so, and never echoes the
// webhook URL — the credential is in its path.
func TestRejectedConfigExitsOneWithoutLeakingTheWebhook(t *testing.T) {
	code, out := runMain(t, []string{
		"BEATS=api:20m",
		"NOTIFY_DISCORD_ADDRESS=" + testBrokenWebhookURL,
		"NOTIFY_DISCORD_ADDRESS_FILE=",
		"TOCSIN_BEAT_TOKENS=",
		"TOCSIN_BEAT_TOKENS_FILE=",
	})
	if code != 1 {
		t.Errorf("tocsin with a login in the webhook URL = exit %d, want 1: %s", code, out)
	}
	if !strings.Contains(out, `level=ERROR msg=app.start.failed stage=settings `) {
		t.Errorf("output = %q, want the boot failure as a level-carrying STRUCTURED line: a rejected configuration crash-loops publishing no metrics, so this line is the operator's only trace, and a bare stderr print keeps the words while losing the level a Loki rule keys on", out)
	}
	if !strings.Contains(out, "no service for the notices is left") {
		t.Errorf("output = %q, want the missing service to be the rejection", out)
	}
	if strings.Contains(out, testWebhookSecret) {
		t.Errorf("the boot-failure output leaks the webhook URL: %s", out)
	}
}
