// Package main is the knell entry point: a dead-man switch that listens for
// heartbeat pings and tells the operator when a beat falls silent.
// main.go is the composition root plus what only the process boundary owns:
// the two listeners, the `knell health` and `knell test` dispatch, the health verdict
// lifecycle, and shutdown/exit-code classification; everything else lives in
// internal/*.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/cplieger/go/core/filesafe"
	"github.com/cplieger/go/core/lifecycle"
	"github.com/cplieger/go/core/memlimit"
	"github.com/cplieger/go/core/slogx"
	"github.com/cplieger/go/health/v2"
	"github.com/cplieger/go/httpclient/v2"
	"github.com/cplieger/go/httpserver/v3"
	"github.com/cplieger/knell/internal/config"
	"github.com/cplieger/knell/internal/notify"
	"github.com/cplieger/knell/internal/obs"
	"github.com/cplieger/knell/internal/state"
	"github.com/cplieger/knell/internal/watch"
	"github.com/cplieger/knell/internal/webapi"
)

// shutdownGrace bounds the ping listener's stop: pre-drain, request drain and
// watch-loop teardown share this one budget. With opsShutdownGrace after it,
// the stop ends 1s inside Docker's default 10s stop timeout, so the "watch
// loop still running" WARN has time to flush before SIGKILL.
const shutdownGrace = 8 * time.Second

// The three request bounds must each fit inside shutdownGrace with margin for
// teardown: httpserver spends one grace budget across pre-drain, srv.Shutdown and
// onShutdown, so the worst-case active request (2s header + 3s read = 5s)
// leaves at least 3s of the grace for awaitWatchLoop.
const (
	requestHeaderTimeout = 2 * time.Second
	requestReadTimeout   = 3 * time.Second
	requestWriteTimeout  = 3 * time.Second
)

// loadConfig is a seam over config.Load so a test can hold configuration
// loading open after run has captured its boot baseline.
var loadConfig = config.Load

// stateDir is where an operator mounts the folder of knell's memory. It is a
// variable so a test can point it elsewhere.
var stateDir = "/data"

// templateFolder holds an operator's own go/webhook templates, inside stateDir.
const templateFolder = "webhooks"

// beforeServe is a seam a test uses to land a stop between the binds and
// RunWithOps, or to wrap the ping listener there.
var beforeServe = func(_ context.Context, ln net.Listener) net.Listener { return ln }

func main() {
	if versionCommand(os.Args[1:], os.Stdout) {
		return
	}
	// The Docker healthcheck: the scratch image has no shell and no curl.
	if len(os.Args) > 1 && os.Args[1] == "health" {
		os.Exit(probeHealth(os.Stderr, config.OpsListenAddr(), healthProbeTimeout))
	}
	// Not through run: its exit line is what KnellExitedWithError reads.
	if len(os.Args) == 2 && os.Args[1] == "test" {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		code := sendTestNotices(ctx, os.Stdout, os.Stderr)
		stop()
		os.Exit(code)
	}

	memlimit.Set(memlimit.Config{})
	if err := run(os.Args[1:], os.Stderr); err != nil {
		slog.Error("knell exited with error", "error", err)
		os.Exit(exitCode(err))
	}
	// Logged at info once run has drained, so with info enabled a stop that
	// finished and one killed at the container stop timeout differ by this
	// line.
	slog.Info("stopped")
}

// healthProbeTimeout sits inside the Dockerfile's 5s HEALTHCHECK --timeout, so
// a hung listener fails the check with a written reason instead of a kill.
const healthProbeTimeout = 4 * time.Second

// The reasons /healthz and /readyz list for each failing check. notServingReason
// is the verdict's: before the listeners are bound, from the start of a
// shutdown, and while a watch loop has stopped.
const (
	notServingReason      = "knell is starting, shutting down or not running all its loops"
	staleVerdictReason    = "knell's health verdict has stopped refreshing"
	observerStoppedReason = "the loop that judges beats has stopped"
	senderStoppedReason   = "a loop that sends notices has stopped"
	unkeptReason          = "knell cannot save its state to /data"
)

// errUnknownCommand is the usage error main exits 2 for; every other failure
// exits 1.
var errUnknownCommand = errors.New("unknown command")

func exitCode(err error) int {
	if errors.Is(err, errUnknownCommand) {
		return 2
	}
	return 1
}

// run wires the app and serves until a shutdown signal or a serve error. It
// returns nil on a clean signal-driven shutdown, a stop during start-up
// included, and otherwise the start-up or serve failure. args are the
// command-line arguments after the program name; any argument is an unknown
// command.
func run(args []string, stderr io.Writer) error {
	// The boot-armed clock's baseline is process start: mounted-secret reads
	// delay the point watch.New is reached, and every beat's first deadline
	// must count from here.
	processStart := time.Now()

	// Caught before the logger and the configuration, so a stop during
	// start-up ends the start as runServer's shutdown instead of the signal's
	// default action.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Install the handler before config parsing so config warnings render
	// through the configured handler; apply the parsed level after.
	levelVar := slogx.Setup(slogx.Options{Output: stderr, Cause: httpclient.CauseWord})
	lifecycle.Begin(nil, "knell", version)
	if len(args) > 0 {
		// The argument is not echoed: a miswired command line can put a
		// credential in it.
		return fmt.Errorf("%w: the subcommands are health, test and version", errUnknownCommand)
	}
	return runServer(ctx, stop, levelVar, processStart)
}

// runServer starts knell on ctx and serves until ctx ends or serving fails.
// stop must cancel ctx.
func runServer(ctx context.Context, stop context.CancelFunc, levelVar *slog.LevelVar, processStart time.Time) (err error) {
	// Until both listeners are bound, a step that fails once a stop has landed
	// ends the start as a shutdown, so a fault in the same instant shows at
	// the next start. Listen refuses an ended ctx, so a stop while the earlier
	// steps succeed ends the start there.
	bound := false
	defer func() {
		if !bound && err != nil && ctx.Err() != nil {
			slog.Info("server.startup.stopped", "cause", context.Cause(ctx))
			err = nil
		}
	}()

	cfg, err := loadConfig(ctx, filepath.Join(stateDir, templateFolder))
	err = startFault(err)
	if err != nil {
		return err
	}
	levelVar.Set(cfg.LogLevel)
	logConfig(&cfg)
	obs.SetBuildInfo(version)

	st := health.NewStatus()
	loops, err := health.NewLoops(st, health.LoopsOptions{})
	if err != nil {
		return fmt.Errorf("health: %w", err)
	}
	memory, closeMemory, err := openMemory(ctx)
	if err != nil {
		return err
	}
	defer closeMemory()
	watcher, err := watch.New(watchBeats(cfg.Beats, cfg.MissingRepeat), watchServices(&cfg), loops,
		watch.Cadence{Tick: watch.DefaultTick, SendBudget: notify.SendBudget}, time.Now, processStart, memory)
	if err != nil {
		return fmt.Errorf("health: %w", err)
	}

	limiter, err := webapi.NewLimiter(trustWindow(cfg.Beats))
	if err != nil {
		return fmt.Errorf("failure limiter: %w", err)
	}
	keyRate, err := webapi.NewKeyRate()
	if err != nil {
		return fmt.Errorf("key rate: %w", err)
	}
	// The watcher is the single owner of beat admission, so the endpoint holds
	// no lifecycle state and no context of its own.
	api, err := webapi.New(watcher, &webapi.Deps{
		Tokens:         cfg.BeatTokens.Set,
		Covers:         cfg.BeatTokens.Covers,
		Beats:          beatIDs(cfg.Beats),
		Limiter:        limiter,
		KeyRate:        keyRate,
		Hosts:          cfg.AllowedHosts,
		TrustedProxies: cfg.TrustedProxies,
	})
	if err != nil {
		return fmt.Errorf("api: %w", err)
	}
	srv := newServer(api)

	// Bind both up front so a port-in-use error surfaces synchronously, and
	// before the verdict goes healthy.
	ln, err := httpserver.Listen(ctx, httpserver.ListenSetting{Name: "LISTEN_ADDR", Addr: cfg.ListenAddr})
	if err != nil {
		return err
	}
	ops, err := httpserver.ListenOps(ctx, httpserver.OpsConfig{
		Metrics:      webapi.MetricsHandler(),
		Healthz:      healthzHandler(st, loops.Lease(), watcher.Pulses()),
		Readyz:       readyzHandler(st, loops.Lease()),
		Errors:       webapi.OpsErrors(),
		Setting:      "OPS_LISTEN_ADDR",
		Addr:         cfg.OpsListenAddr,
		HostsSetting: "ALLOWED_HOSTS",
		Hosts:        cfg.AllowedHosts,
	})
	if err != nil {
		_ = ln.Close()
		return err
	}
	bound = true
	ln = countAcceptErrors(ln)
	slog.Info("listening", "addr", ln.Addr().String(), "ops_addr", ops.Addr().String())
	// The verdict's owner starts only now, so knell reads unhealthy until both
	// listeners are bound, and each loop's lease counts from here.
	go func() { _ = loops.Run(ctx) }()
	// No start waits for a name server.
	go warnRefused(ctx, &cfg)

	watchResult := make(chan error, 1)
	watcherDone := make(chan struct{})
	go func() {
		defer close(watcherDone)
		watchResult <- watcher.Run(ctx)
	}()

	// The verdict flip rides the pre-drain phase, not onShutdown: one budget
	// covers pre-drain -> Shutdown -> onShutdown, so a later flip would let
	// the `knell health` probe call a draining container healthy.
	// Set by the hooks below; any hook that runs finishes before RunWithOps returns.
	var tornDown bool
	preDrain := httpserver.WithPreDrain(func(context.Context) {
		// Close beat admission first: a ping answered 200 after cancellation
		// is a heartbeat with no sender behind it.
		tornDown = true
		watcher.StopAccepting()
		beginTeardown(st, "shutting down")
	})
	// Both teardown paths report whether the watch loop actually finished, so
	// the exit cannot claim a clean stop over an abandoned loop.
	var watchLoopStopped bool
	onShutdown := func(teardownCtx context.Context) {
		watchLoopStopped = awaitWatchLoop(teardownCtx, watcherDone)
	}
	// The non-graceful exit where Serve returns before a signal: httpserver
	// invokes either this hook or the graceful ones, never both.
	serveExit := httpserver.WithServeExit(func(exitCtx context.Context) {
		tornDown = true
		watchLoopStopped = teardownAfterServeExit(exitCtx, st, watcher.StopAccepting, stop, watcherDone)
	})
	ln = beforeServe(ctx, ln)
	err = httpserver.RunWithOps(ctx, ops, httpserver.Served{
		Server: srv, Listener: ln,
		Options: []httpserver.RunOption{httpserver.WithTeardown(onShutdown), httpserver.WithShutdownGrace(shutdownGrace), preDrain, serveExit},
	})
	// A signal between the binds and RunWithOps makes it close every listener
	// and return nil or only a close failure, running none of the hooks above:
	// no error carries the cancellation, so the ended ctx identifies this stop.
	if !tornDown && ctx.Err() != nil {
		return withWatchResult(stopBeforeServing(st, watcher.StopAccepting, watcherDone, err), watchResult)
	}
	return withWatchResult(classifyAbandonedWatchLoop(classifyServeError(err), watchLoopStopped), watchResult)
}

// startFault is why knell cannot start: a wrong configuration, nothing mounted
// at stateDir, or both. The folder comes first, because templates of the
// operator's own lie in it, and a service whose template is missing is unknown.
func startFault(configuration error) error {
	if configuration != nil {
		configuration = fmt.Errorf("configuration: %w", configuration)
	}
	if _, err := os.Stat(stateDir); !errors.Is(err, fs.ErrNotExist) {
		return configuration
	}
	folder := fmt.Errorf("nothing is mounted at %s, so knell would forget every outage at a restart. "+
		"Add ./data:%s to the volumes of knell in your compose file, and give that folder to the user the container runs as", stateDir, stateDir)
	if configuration == nil {
		return folder
	}
	return fmt.Errorf("%w. %w", folder, configuration)
}

// openMemory reads what an earlier knell knew. Another knell on the folder stops
// the start, since both would tell of everything. A folder that cannot be used
// does not: knell watches without it.
func openMemory(ctx context.Context) (memory watch.Memory, closeMemory func(), err error) {
	file, restored, err := state.Open(ctx, stateDir)
	if errors.Is(err, filesafe.ErrLeaseHeld) {
		return watch.Memory{}, nil, fmt.Errorf("another knell runs on the folder %s. Give each knell a folder of its own", stateDir)
	}
	if err != nil {
		slog.Error("state.folder.unusable", "folder", stateDir, "effect", "knell watches but forgets everything at a restart", "error", err)
		return watch.Memory{}, file.Close, nil
	}
	slog.Info("state.restored", "folder", stateDir, "beats", len(restored))
	return watch.Memory{Restored: restored, Save: file.Save}, file.Close, nil
}

// withWatchResult joins the watch loop's own error to err once the loop has
// returned; an abandoned loop has none to add.
func withWatchResult(err error, watchResult <-chan error) error {
	select {
	case watchErr := <-watchResult:
		if watchErr != nil {
			return errors.Join(err, watchErr)
		}
	default:
	}
	return err
}

// stopBeforeServing is the teardown for a stop that came before anything was
// served: the watch loop is already cancelled, so it closes beat admission,
// drains the verdict and waits out the loop's shutdown tally within the grace.
// A non-nil serveErr is returned once that wait is over.
func stopBeforeServing(st *health.Status, closeAdmission func(), watcherDone <-chan struct{}, serveErr error) error {
	closeAdmission()
	beginTeardown(st, "shutting down")
	teardownCtx, cancel := context.WithTimeout(context.Background(), shutdownGrace)
	defer cancel()
	return classifyAbandonedWatchLoop(serveErr, awaitWatchLoop(teardownCtx, watcherDone))
}

func healthzHandler(st *health.Status, owner health.Lease, p watch.Pulses) http.Handler {
	checks := make([]health.Check, 0, 4+len(p.Send))
	checks = append(checks,
		health.Check{Signal: st, Reason: notServingReason},
		health.Check{Signal: st.Fresh(owner.Duration()), Reason: staleVerdictReason},
		health.Check{Signal: p.Observe, Reason: observerStoppedReason},
	)
	for _, send := range p.Send {
		checks = append(checks, health.Check{Signal: send, Reason: senderStoppedReason})
	}
	checks = append(checks, health.Check{Signal: p.Keep, Reason: unkeptReason})
	return health.CheckHandler(checks...)
}

func readyzHandler(st *health.Status, owner health.Lease) http.Handler {
	return health.CheckHandler(
		health.Check{Signal: st, Reason: notServingReason},
		health.Check{Signal: st.Fresh(owner.Duration()), Reason: staleVerdictReason},
	)
}

// newServer builds knell's HTTP server in one place a test can build without a
// listener. WithSlogErrorLog resolves slog.Default() as NewServer applies it,
// so this must run after run() installs the process handler.
func newServer(handler http.Handler) *http.Server {
	srv := httpserver.New(handler, httpserver.WithSlogErrorLog(slog.LevelError))
	// Load-bearing for the shutdown-grace invariant: while headers are
	// being read net/http has armed only the header deadline, so
	// httpserver's 10s default would be a live slowloris window otherwise.
	srv.ReadHeaderTimeout = requestHeaderTimeout
	srv.ReadTimeout = requestReadTimeout
	srv.WriteTimeout = requestWriteTimeout
	srv.MaxHeaderBytes = config.MaxRequestHeaderBytes
	return srv
}

// teardownAfterServeExit runs the teardown for the non-graceful exit where
// Serve returns before a signal. httpserver runs no pre-drain or teardown hook
// there and has already drained the accepted handlers, so this is the only
// place that closes beat admission, marks the process unhealthy, cancels the
// watcher and waits for it within what the drain left of the grace.
func teardownAfterServeExit(exitCtx context.Context, st *health.Status, closeAdmission func(), stop context.CancelFunc, watcherDone <-chan struct{}) bool {
	closeAdmission()
	beginTeardown(st, "serve loop exited, tearing down")
	stop()
	return awaitWatchLoop(exitCtx, watcherDone)
}

// watchBeats translates the config DTOs into the watch package's own input
// type, so the state machine never depends on how configuration was parsed.
func watchBeats(cfg []config.Beat, repeat time.Duration) []watch.Beat {
	beats := make([]watch.Beat, len(cfg))
	for i, b := range cfg {
		beats[i] = watch.Beat{ID: b.ID, Deadline: b.Deadline, Repeat: repeat}
	}
	return beats
}

// watchServices gives each service that works its notifier. One that was left out
// gets none, so what it misses is kept for it.
func watchServices(cfg *config.Config) []watch.Service {
	services := make([]watch.Service, 0, len(cfg.Services)+len(cfg.LeftOut))
	for _, s := range cfg.Services {
		services = append(services, watch.Service{Name: s.Template.ID, Notifier: notify.New(s, cfg.Node, cfg.Proxy)})
	}
	for _, name := range cfg.LeftOut {
		services = append(services, watch.Service{Name: name})
	}
	return services
}

// warnRefused warns of each service whose address refuses every notice as it stands.
func warnRefused(ctx context.Context, cfg *config.Config) {
	for _, s := range cfg.Services {
		notify.New(s, cfg.Node, cfg.Proxy).WarnRefused(ctx)
	}
}

// classifyServeError turns httpserver.Run's outcome into run's own contract, so
// the error names the grace constant instead of a bare expired context.
func classifyServeError(err error) error {
	if errors.Is(err, httpserver.ErrShutdownGraceExpired) {
		return fmt.Errorf("the shutdown sequence outlived the %s shutdown grace (in-flight requests still draining, or a stalled pre-drain hook): %w", shutdownGrace, err)
	}
	return err
}

// classifyAbandonedWatchLoop turns a teardown that ran out of budget into
// run's own contract: an abandoned loop never logged its shutdown tally, so
// returning nil here would print "stopped" on top of awaitWatchLoop's WARN.
func classifyAbandonedWatchLoop(err error, watchLoopStopped bool) error {
	if err != nil || watchLoopStopped {
		return err
	}
	return fmt.Errorf("the watch loop was still running at the end of the %s shutdown grace, so the notices it still held were abandoned without its shutdown tally being logged", shutdownGrace)
}

// beginTeardown marks the process unhealthy and then announces the teardown.
// Order is load-bearing: a blocked container log driver can stall inside
// slog.Info, so flipping first makes the `knell health` probe fail closed
// even if the announcement then blocks.
func beginTeardown(st *health.Status, msg string) {
	st.BeginDrain()
	slog.Info(msg)
}

// awaitWatchLoop blocks until the watch loop has finished, or until the
// teardown budget runs out.
//
// AwaitDone, not a two-case select: teardownCtx carries the same deadline
// srv.Shutdown just spent, so an expired context would make a select report a
// stopped loop as hung about half the time.
func awaitWatchLoop(teardownCtx context.Context, watcherDone <-chan struct{}) bool {
	start := time.Now()
	if httpserver.AwaitDone(teardownCtx, watcherDone) {
		return true
	}
	slog.Warn("watch loop still running at the end of the shutdown grace",
		"waited", time.Since(start).Truncate(time.Millisecond).String(),
		"grace", shutdownGrace.String(),
		"retryable", false)
	return false
}

// logConfig logs the active configuration at startup. The service's
// values are secret and never logged; only its name is reported.
func logConfig(cfg *config.Config) {
	for _, b := range cfg.Beats {
		slog.Info("watching beat", "beat", b.ID, "deadline", b.Deadline.String())
	}
	slog.LogAttrs(context.Background(), slog.LevelInfo, "configuration loaded", cfg.LogValue().Group()...)
}

// trustWindow is how long a sender stays exempt from the global failure
// window after its last recorded ping: two of the longest deadlines, so a
// beat's own sender stays trusted between its pings.
func trustWindow(beats []config.Beat) time.Duration {
	var longest time.Duration
	for _, b := range beats {
		longest = max(longest, b.Deadline)
	}
	return 2 * longest
}

// beatIDs lists the configured beat ids.
func beatIDs(beats []config.Beat) []string {
	ids := make([]string, len(beats))
	for i, b := range beats {
		ids[i] = b.ID
	}
	return ids
}
