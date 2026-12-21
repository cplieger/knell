package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cplieger/go/slogx/capture"
	"github.com/cplieger/knell/internal/config"
)

// startStoppedLine is the INFO line a start a stop ended logs, spelled out
// here so a reworded production line fails these tests.
const startStoppedLine = "shutting down during start-up"

// countLines counts the log lines that hold every one of parts.
func countLines(log string, parts ...string) int {
	n := 0
	for line := range strings.SplitSeq(log, "\n") {
		all := true
		for _, p := range parts {
			if !strings.Contains(line, p) {
				all = false
				break
			}
		}
		if all {
			n++
		}
	}
	return n
}

// TestStartStoppedLetsTheStopWinOverAFailedStep pins the stop rule for a
// failed start-up step: while ctx is live the failure is the start's error,
// with its cause still unwrappable; once ctx has ended, the start is a
// shutdown, even for a port conflict that met the stop in the same instant
// (it is reported at the next start, if it persists).
func TestStartStoppedLetsTheStopWinOverAFailedStep(t *testing.T) {
	// Serial (no t.Parallel): capture.Default swaps the process-global slog
	// default.
	rec := capture.Default(t)
	bindFailure := &net.OpError{Op: "listen", Net: "tcp", Err: os.NewSyscallError("bind", syscall.EADDRINUSE)}

	got := startStopped(t.Context(), bindFailure)
	if !errors.Is(got, syscall.EADDRINUSE) {
		t.Fatalf("startStopped(live ctx) = %v, want the bind failure with its errno", got)
	}
	if rec.Contains(startStoppedLine) {
		t.Errorf("a failure with no stop reported itself as a shutdown: %v", rec.Messages())
	}

	stopped, cancel := context.WithCancelCause(context.Background())
	cancel(errors.New("test stop"))
	if got := startStopped(stopped, bindFailure); got != nil {
		t.Errorf("startStopped(ended ctx) = %v, want nil: the stop wins", got)
	}
	if n := rec.CountLevel(slog.LevelInfo, startStoppedLine); n != 1 {
		t.Errorf("%d %q INFO lines, want 1; messages: %v", n, startStoppedLine, rec.Messages())
	}
	if !rec.AttrContains(startStoppedLine, "cause", "test stop") {
		t.Errorf("the shutdown line does not name the stop's cause; messages: %v", rec.Messages())
	}
}

// TestRunServer_aStopEndsAFailedConfigurationAsAShutdown runs the start with a
// refused configuration: with no stop it is the configuration error, after a
// stop it is a shutdown with no ERROR. Not t.Parallel: t.Setenv and slog's
// default are process-global.
func TestRunServer_aStopEndsAFailedConfigurationAsAShutdown(t *testing.T) {
	installRunEnv(t, "api:20m", "127.0.0.1:0")
	t.Setenv("BEATS", "not a beat")
	rec := capture.Default(t)

	err := runServer(t.Context(), func() {}, new(slog.LevelVar), time.Now())
	if err == nil || !strings.HasPrefix(err.Error(), "configuration: ") {
		t.Fatalf("runServer(live ctx) = %v, want the configuration refusal", err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := runServer(ctx, cancel, new(slog.LevelVar), time.Now()); err != nil {
		t.Errorf("runServer(after a stop) = %v, want nil: the stop wins over the refused configuration", err)
	}
	if n := rec.CountLevel(slog.LevelInfo, startStoppedLine); n != 1 {
		t.Errorf("%d %q INFO lines, want 1; messages: %v", n, startStoppedLine, rec.Messages())
	}
}

// TestRunServer_aStopDuringABindIsAShutdown stops the start while
// httpserver's Listen or ListenOps waits out a port in use: the start ends as
// a shutdown once the stop lands, not when the retry window closes, and the
// ping listener an ops bind failure leaves behind is closed. Not t.Parallel:
// t.Setenv and slog's default are process-global.
func TestRunServer_aStopDuringABindIsAShutdown(t *testing.T) {
	for _, busySetting := range []string{"LISTEN_ADDR", "OPS_LISTEN_ADDR"} {
		t.Run(busySetting, func(t *testing.T) {
			busy, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer busy.Close()
			addr, opsAddr := busy.Addr().String(), "127.0.0.1:0"
			if busySetting == "OPS_LISTEN_ADDR" {
				addr, opsAddr = unusedLoopbackAddr(t), busy.Addr().String()
			}
			installRunEnvOps(t, "api:20m", addr, opsAddr)
			rec := capture.Default(t)

			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				done := make(chan error, 1)
				go func() { done <- runServer(ctx, cancel, new(slog.LevelVar), time.Now()) }()
				synctest.Wait()
				select {
				case err := <-done:
					t.Fatalf("runServer with %s in use returned %v before the stop", busySetting, err)
				default:
				}
				cancel()
				synctest.Wait()
				select {
				case err := <-done:
					if err != nil {
						t.Errorf("runServer stopped during the %s bind = %v, want nil", busySetting, err)
					}
				default:
					t.Error("runServer did not end when the stop landed during the bind")
					<-done // the retry window runs out on the fake clock, so the goroutine ends
				}
			})
			if n := rec.CountLevel(slog.LevelInfo, startStoppedLine); n != 1 {
				t.Errorf("%d %q INFO lines, want 1; messages: %v", n, startStoppedLine, rec.Messages())
			}
			if rec.CountLevel(slog.LevelError, "") != 0 {
				t.Errorf("a stopped bind logged an ERROR line: %v", rec.Messages())
			}
			if busySetting == "OPS_LISTEN_ADDR" {
				ln, err := net.Listen("tcp", addr)
				if err != nil {
					t.Fatalf("the ping listener is still open after the stopped ops bind: %v", err)
				}
				_ = ln.Close()
			}
		})
	}
}

// TestRun_aStopSignalDuringTheConfigurationLoadIsAShutdown sends a real
// SIGTERM while run() is held inside its configuration load, then lets the
// load finish with LISTEN_ADDR in use: run() caught the signal before the
// load, so the start ends as a shutdown at the bind instead of the bind
// refusal at the end of the retry window. The test's own SIGTERM registration
// keeps the process alive if run() has none yet. Serial (no t.Parallel):
// t.Setenv and a process-wide signal.
func TestRun_aStopSignalDuringTheConfigurationLoadIsAShutdown(t *testing.T) {
	busy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer busy.Close()
	installRunEnv(t, "api:20m", busy.Addr().String())
	// run() installs its own slog default; this restores the test's at the end.
	capture.Default(t)

	entered := make(chan struct{})
	held := make(chan struct{})
	realLoad := loadConfig
	loadConfig = func(maxNodeNameBytes int) (config.Config, error) {
		close(entered)
		<-held
		return realLoad(maxNodeNameBytes)
	}
	t.Cleanup(func() { loadConfig = realLoad })

	guard := make(chan os.Signal, 1)
	signal.Notify(guard, syscall.SIGTERM)
	defer signal.Stop(guard)

	logs := &runLog{}
	done := make(chan error, 1)
	go func() { done <- run(nil, logs) }()
	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("run() returned before loading configuration: %v", err)
	case <-time.After(5 * time.Second):
		close(held)
		t.Fatal("run() never started loading configuration")
	}
	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		close(held)
		t.Fatalf("signalling self: %v", err)
	}
	select {
	case <-guard:
	case <-time.After(5 * time.Second):
		close(held)
		t.Fatal("the SIGTERM never arrived")
	}
	close(held)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run() = %v, want nil: a stop during the configuration load ends the start as a shutdown", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("run() did not return after the stop")
	}
	out := logs.String()
	if n := countLines(out, "level=INFO", startStoppedLine); n != 1 {
		t.Errorf("%d %q INFO lines, want 1; log:\n%s", n, startStoppedLine, out)
	}
	if strings.Contains(out, "level=ERROR") {
		t.Errorf("a stopped start logged an ERROR line; log:\n%s", out)
	}
}
