package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cplieger/go/core/slogx/capture"
	"github.com/cplieger/knell/internal/config"
)

// startUpStopLine is the INFO line runServer logs when a stop ends the start,
// spelled out here so a reworded production line fails these tests.
const startUpStopLine = "server.startup.stopped"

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

// errLoad is the configuration failure the loadConfig seam returns.
var errLoad = errors.New("test load failure")

// TestRunServer_aStopDuringAFailingConfigurationLoadIsAShutdown holds a
// configuration load that will fail, stops the start while it is held, then
// lets the load fail: the start ends as a shutdown naming the stop's cause,
// with no ERROR. With no stop the same load is the start's error, its cause
// kept. Not t.Parallel: the loadConfig seam and slog's default are
// process-global.
func TestRunServer_aStopDuringAFailingConfigurationLoadIsAShutdown(t *testing.T) {
	rec := capture.Default(t)
	realLoad := loadConfig
	t.Cleanup(func() { loadConfig = realLoad })
	loadConfig = func(context.Context, string) (config.Config, error) { return config.Config{}, errLoad }

	useStateDir(t, t.TempDir())
	err := runServer(t.Context(), func() {}, new(slog.LevelVar), time.Now())
	if !errors.Is(err, errLoad) || !strings.HasPrefix(err.Error(), "configuration: ") {
		t.Fatalf("runServer with no stop = %v, want the configuration failure with its cause", err)
	}
	if rec.Contains(startUpStopLine) {
		t.Errorf("a refusal with no stop reported itself as a shutdown: %v", rec.Messages())
	}

	entered := make(chan struct{})
	held := make(chan struct{})
	release := sync.OnceFunc(func() { close(held) })
	loadConfig = func(context.Context, string) (config.Config, error) {
		close(entered)
		<-held
		return config.Config{}, errLoad
	}
	ctx, cancel := context.WithCancelCause(t.Context())
	done := make(chan error, 1)
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		done <- runServer(ctx, func() { cancel(nil) }, new(slog.LevelVar), time.Now())
	}()
	// Registered after the loadConfig restore so it runs first: runServer
	// ends before its seam is restored.
	t.Cleanup(func() {
		cancel(nil)
		release()
		select {
		case <-finished:
		case <-time.After(10 * time.Second):
			t.Error("runServer still running at the test's end")
		}
	})
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("runServer never started loading configuration")
	}
	cancel(errors.New("test stop"))
	release()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("runServer stopped during a failing load = %v, want nil: the stop wins over the refused configuration", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("runServer did not return after the held load failed")
	}
	if n := rec.CountLevel(slog.LevelInfo, startUpStopLine); n != 1 {
		t.Errorf("%d %q INFO lines, want 1; messages: %v", n, startUpStopLine, rec.Messages())
	}
	if !rec.AttrContains(startUpStopLine, "cause", "test stop") {
		t.Errorf("the shutdown line does not name the stop's cause; messages: %v", rec.Messages())
	}
	if rec.CountLevel(slog.LevelError, "") != 0 {
		t.Errorf("a stopped start logged an ERROR line: %v", rec.Messages())
	}
}

// closeFailingListener is a ping listener whose Close reports errCloseFailure
// after closing the real one.
type closeFailingListener struct{ net.Listener }

var errCloseFailure = errors.New("test close failure")

func (l closeFailingListener) Close() error {
	_ = l.Listener.Close()
	return errCloseFailure
}

// TestRunServer_aFailureAfterBothBindsStaysAFailure lands a stop after both
// binds, before serving, with a ping listener whose close fails: the start-up
// check ends once both listeners are bound, so runServer returns the close
// failure and logs no start-up stop. Not t.Parallel: t.Setenv, the beforeServe
// seam and slog's default are process-global.
func TestRunServer_aFailureAfterBothBindsStaysAFailure(t *testing.T) {
	installRunEnv(t, "api:20m", "127.0.0.1:0")
	rec := capture.Default(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	realBeforeServe := beforeServe
	beforeServe = func(_ context.Context, ln net.Listener) net.Listener {
		cancel()
		return closeFailingListener{ln}
	}
	t.Cleanup(func() { beforeServe = realBeforeServe })

	err := runServer(ctx, cancel, new(slog.LevelVar), time.Now())
	if !errors.Is(err, errCloseFailure) {
		t.Fatalf("runServer after a stop with a failing listener close = %v, want the close failure", err)
	}
	if rec.Contains(startUpStopLine) {
		t.Errorf("a failure after both binds reported itself as a start-up stop: %v", rec.Messages())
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
					_ = busy.Close() // frees the port, so a bind that ignores the stop ends too
					<-done
				}
			})
			if n := rec.CountLevel(slog.LevelInfo, startUpStopLine); n != 1 {
				t.Errorf("%d %q INFO lines, want 1; messages: %v", n, startUpStopLine, rec.Messages())
			}
			if rec.CountLevel(slog.LevelError, "") != 0 {
				t.Errorf("a stopped bind logged an ERROR line: %v", rec.Messages())
			}
			if busySetting == "OPS_LISTEN_ADDR" {
				ln, err := net.Listen("tcp", addr)
				if err != nil {
					t.Fatalf("cannot bind the ping address again after the stopped ops bind (the ping listener was left open, or another process took the reserved port): %v", err)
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
// keeps the process alive if run() has none yet, and startLifecycleRun's
// cleanup stops and waits for a run() a failure leaves behind. Serial (no
// t.Parallel): t.Setenv and a process-wide signal.
func TestRun_aStopSignalDuringTheConfigurationLoadIsAShutdown(t *testing.T) {
	busy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = busy.Close() })
	installRunEnv(t, "api:20m", busy.Addr().String())
	// run() installs its own slog default; this restores the test's at the end.
	capture.Default(t)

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

	guard := make(chan os.Signal, 1)
	signal.Notify(guard, syscall.SIGTERM)
	t.Cleanup(func() { signal.Stop(guard) })

	logs := &runLog{}
	r := startLifecycleRun(t, logs)
	// Registered after startLifecycleRun so it runs first: a held load would
	// keep run() from returning after the signal that cleanup sends.
	t.Cleanup(release)
	select {
	case <-entered:
	case err := <-r.done:
		r.stopped = true
		t.Fatalf("run() returned before loading configuration: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("run() never started loading configuration")
	}
	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatalf("signalling self: %v", err)
	}
	select {
	case <-guard:
	case <-time.After(5 * time.Second):
		t.Fatal("the SIGTERM never arrived")
	}
	release()
	r.waitForReturn(t, 15*time.Second, "after a stop during the configuration load")
	out := logs.String()
	if n := countLines(out, "level=INFO", startUpStopLine); n != 1 {
		t.Errorf("%d %q INFO lines, want 1; log:\n%s", n, startUpStopLine, out)
	}
	if strings.Contains(out, "level=ERROR") {
		t.Errorf("a stopped start logged an ERROR line; log:\n%s", out)
	}
}
