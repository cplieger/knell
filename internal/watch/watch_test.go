package watch

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cplieger/go/health/v2"
	"github.com/cplieger/go/slogx/capture"
)

// quietLoops is a health.Loops that logs nothing.
func quietLoops(t *testing.T) *health.Loops {
	t.Helper()
	quiet := slog.New(slog.DiscardHandler)
	loops, err := health.NewLoops(health.NewStatus(health.WithLogger(quiet)), health.LoopsOptions{Logger: quiet})
	if err != nil {
		t.Fatal(err)
	}
	return loops
}

// mustNew is New on a quietLoops that never runs: the loops' ticks still arrive
// every tick, and nothing reads the verdict.
func mustNew(t *testing.T, beats []Beat, n Notifier, tick time.Duration, now func() time.Time, start time.Time) *Watcher {
	t.Helper()
	w, err := New(beats, n, quietLoops(t), Cadence{Tick: tick, SendBudget: tick}, now, start)
	if err != nil {
		t.Fatal(err)
	}
	return w
}

// fakeClock is a mutable test clock, safe for concurrent reads.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 7, 23, 12, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// call records one notifier invocation. It stays comparable so a test can
// assert a whole expected sequence with ==; a history call records how many
// ended outages it collapsed, and its payload is kept in histories.
type call struct {
	kind    string
	id      string
	elapsed time.Duration
	outages int
}

// fakeNotifier records calls and fails on demand. onMissing, when set, runs
// inside BeatMissing to interleave work with an in-flight send (set it from
// the same goroutine that calls sweep; no concurrent mutation).
type fakeNotifier struct {
	mu        sync.Mutex
	calls     []call
	histories [][]Outage
	fail      error
	onMissing func()
	onHistory func()
}

func (n *fakeNotifier) BeatMissing(_ context.Context, id string, live Transition) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.fail != nil {
		return n.fail
	}
	if n.onMissing != nil {
		n.onMissing()
	}
	n.calls = append(n.calls, call{kind: "missing", id: id, elapsed: live.DownFor()})
	return nil
}

func (n *fakeNotifier) BeatRecovered(_ context.Context, id string, live Transition) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.fail != nil {
		return n.fail
	}
	n.calls = append(n.calls, call{kind: "recovered", id: id, elapsed: live.DownFor()})
	return nil
}

func (n *fakeNotifier) BeatOutageHistory(_ context.Context, id string, outages []Outage) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.fail != nil {
		return n.fail
	}
	if n.onHistory != nil {
		n.onHistory()
	}
	n.histories = append(n.histories, slices.Clone(outages))
	n.calls = append(n.calls, call{kind: "history", id: id, outages: len(outages)})
	return nil
}

func (n *fakeNotifier) setFail(err error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.fail = err
}

func (n *fakeNotifier) snapshot() []call {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.Clone(n.calls)
}

// onlyHistory returns the single history payload the notifier received,
// failing when it saw any other number of history notices.
func onlyHistory(t *testing.T, n *fakeNotifier) []Outage {
	t.Helper()
	n.mu.Lock()
	defer n.mu.Unlock()
	if len(n.histories) != 1 {
		t.Fatalf("history notices = %d, want exactly 1: %v", len(n.histories), n.histories)
	}
	return slices.Clone(n.histories[0])
}

// checkSpans asserts the reported outages' full spans in order, plus the
// per-record shape a past-tense notice depends on: every reported outage is
// closed (a recovery point after its start) and they are chronological.
func checkSpans(t *testing.T, outages []Outage, want ...time.Duration) {
	t.Helper()
	if len(outages) != len(want) {
		t.Fatalf("reported outages = %d (%+v), want %d", len(outages), outages, len(want))
	}
	for i, wantSpan := range want {
		if got := outages[i].DownFor(); got != wantSpan {
			t.Errorf("outage %d DownFor = %s, want %s", i, got, wantSpan)
		}
		if !outages[i].Recovered.After(outages[i].Started) {
			t.Errorf("outage %d recovered at %s, not after its start %s (a history notice must only report ended outages)",
				i, outages[i].Recovered, outages[i].Started)
		}
		if i > 0 && outages[i].Started.Before(outages[i-1].Recovered) {
			t.Errorf("outage %d started at %s, before outage %d recovered at %s (history must be chronological)",
				i, outages[i].Started, i-1, outages[i-1].Recovered)
		}
	}
}

// checkBlame asserts, in order, whether each reported outage blames delivery.
// That bit is what the notice tells an operator to DO about a notice that
// arrived after the fact -- inspect the webhook, or nothing at all -- and a
// flipped bit passes every span, order and count assertion in this file while
// sending that operator to a webhook that was working (or vouching for one that
// was not).
func checkBlame(t *testing.T, outages []Outage, want ...bool) {
	t.Helper()
	if len(outages) != len(want) {
		t.Fatalf("reported outages = %d (%+v), want %d", len(outages), outages, len(want))
	}
	for i, wantUndelivered := range want {
		if got := outages[i].Undelivered; got != wantUndelivered {
			t.Errorf("outage %d undelivered = %t, want %t", i, got, wantUndelivered)
		}
	}
}

// historyPayloads returns every history payload the notifier received, in
// delivery order.
func historyPayloads(n *fakeNotifier) [][]Outage {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := make([][]Outage, 0, len(n.histories))
	for _, h := range n.histories {
		out = append(out, slices.Clone(h))
	}
	return out
}

func newTestWatcher(t *testing.T, beats ...Beat) (*Watcher, *fakeClock, *fakeNotifier) {
	t.Helper()
	clock := newFakeClock()
	notifier := &fakeNotifier{}
	return mustNew(t, beats, notifier, time.Hour, clock.Now, clock.Now()), clock, notifier
}

// recordedBeat pings id and reports only whether it was RECORDED, for the
// tests that care about the configured-id verdict rather than about shutdown
// admission (which TestBeatAfterAdmissionClosedRecordsNothing covers).
func recordedBeat(w *Watcher, id string) bool {
	return w.Beat(id) == BeatRecorded
}

// drainRecoveries synchronously delivers queued recovered transitions, in
// place of the Run loop. Background, not t.Context(): no *testing.T is in
// scope here, and threading one in would only be to source a context.
func drainRecoveries(w *Watcher) {
	for {
		select {
		case ev := <-w.recoveries:
			w.sendRecovered(context.Background(), ev)
		default:
			return
		}
	}
}

// TestBeatAfterAdmissionClosedRecordsNothing pins the atomic shutdown boundary.
// Once admission is closed, a ping in flight changes nothing (lastSeen, the
// alerted state, the counter, the freshness gauge, the recovery queue) and
// reports accepting=false so webapi answers 503. This is the endpoint's only
// shutdown refusal: a separate check in webapi could pass, be descheduled and
// record behind a tally Run had already reported.
func TestBeatAfterAdmissionClosedRecordsNothing(t *testing.T) {
	t.Parallel()

	// Unique beat id: the metric registry is package-global, so a label value
	// no other test uses keeps this test's series isolated under t.Parallel.
	const id = "admission-closed-probe"
	w, clock, n := newTestWatcher(t, Beat{ID: id, Deadline: 10 * time.Minute})

	// Drive the beat into a DELIVERED missing state first: a ping there is the
	// damaging one, because it would also queue a recovered notification onto
	// a channel whose only reader (Run) has already returned.
	clock.Advance(11 * time.Minute)
	w.sweep(t.Context())
	if got := n.snapshot(); len(got) != 1 || got[0].kind != "missing" {
		t.Fatalf("setup sweep = %v, want exactly one missing notification", got)
	}

	lastSeenBefore := w.beats[id].lastSeen
	receivedBefore := beatCounterValue(t, "knell_beats_received_total", id)

	w.StopAccepting()
	clock.Advance(time.Minute)

	// The zero BeatOutcome must be the refusal, not the success: a Beater
	// implementation that returns an unset outcome then fails closed, the way
	// the pre-migration zero pair (false, false) did.
	var unset BeatOutcome
	if unset != BeatClosed {
		t.Errorf("zero BeatOutcome = %v, want BeatClosed: an omitted outcome must not read as a recorded ping", unset)
	}

	if got := w.Beat(id); got != BeatClosed {
		t.Fatalf("Beat after StopAccepting = %v, want BeatClosed", got)
	}
	if got := w.beats[id].lastSeen; !got.Equal(lastSeenBefore) {
		t.Errorf("lastSeen = %v, want %v: a refused ping must not re-arm the switch", got, lastSeenBefore)
	}
	if !w.beats[id].alerted {
		t.Error("alerted cleared by a refused ping: the reported outage must stay reported")
	}
	if got := beatCounterValue(t, "knell_beats_received_total", id); got != receivedBefore {
		t.Errorf("beats_received_total = %v, want %v: a refused ping must not be counted", got, receivedBefore)
	}
	if got := labeledValue(t, "knell_beat_fresh", "beat", id); got != "0" {
		t.Errorf("beat_fresh = %s, want 0: a refused ping must not republish freshness", got)
	}
	if got := len(w.recoveries); got != 0 {
		t.Errorf("queued recoveries = %d, want 0: a refused ping must not queue a notice no reader will take", got)
	}
}

// TestAdmissionClosedBeforeRunExitsStillTalliesUndeliveredWork pins the double
// close: the composition root closes admission in the pre-drain hook and Run
// closes it again on ctx.Done. The second call must be an inert no-op that keeps
// the shutdown tally, the operator's only trace of notices never sent; a
// StopAccepting with a one-shot guard or an early return would lose that line.
func TestAdmissionClosedBeforeRunExitsStillTalliesUndeliveredWork(t *testing.T) {
	// Serial (no t.Parallel): capture.Default swaps the process-global slog
	// default.
	const id = "double-close-probe"
	w, clock, _ := newTestWatcher(t, Beat{ID: id, Deadline: 10 * time.Minute})

	// A queue with something to lose: one ENDED record (a permanent loss) and
	// one ongoing outage behind it, so a dropped or truncated tally is visible
	// in the counts rather than only in the line's presence.
	clock.Advance(11 * time.Minute)
	if !recordedBeat(w, id) {
		t.Fatalf("Beat(%s) = false during setup", id)
	}
	clock.Advance(11 * time.Minute)
	w.collectDue()

	// The pre-drain close, ahead of Run's own.
	w.StopAccepting()
	if got := w.Beat(id); got != BeatClosed {
		t.Fatalf("Beat after the pre-drain close = %v, want BeatClosed", got)
	}

	rec := capture.Default(t)

	// An already-cancelled context: Run takes its ctx.Done arm immediately,
	// which closes admission a SECOND time and then tallies.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := w.Run(ctx); err != nil {
		t.Errorf("Run = %v, want nil", err)
	}

	if !rec.HasAttr("watch loop stopped", "undelivered_records", "2") {
		t.Errorf("shutdown summary does not count both queued records after a double close: %v", rec.Records())
	}
	if !rec.HasAttr("watch loop stopped", "permanent_loss", "1") {
		t.Errorf("shutdown summary does not classify the ended record as permanently lost after a double close: %v", rec.Records())
	}
	if got := w.Beat(id); got != BeatClosed {
		t.Errorf("Beat after the second close = %v, want BeatClosed: closing twice must leave admission closed", got)
	}
}

// parkingHandler holds one message inside slog until a test releases it, and
// records everything through the embedded recorder. Parking a log write is the
// only way to hold the observation goroutine at a point where it is NOT holding
// w.mu: every gate reachable from a test sits inside the critical section, so a
// test that blocks there proves nothing about Run's exit ordering.
type parkingHandler struct {
	slog.Handler
	release chan struct{}
	parked  chan struct{}
	on      string
}

func (h *parkingHandler) Handle(ctx context.Context, r slog.Record) error {
	if r.Message == h.on {
		select {
		case h.parked <- struct{}{}:
		default:
		}
		<-h.release
	}
	return h.Handler.Handle(ctx, r)
}

// TestRunJoinsTheObservationGoroutineBeforeTallying pins the shutdown join:
// observation keeps running through the drain, so without the join Run could
// publish the undelivered tally while observation still owes a mutation. The
// observation goroutine is held in a DEBUG write it makes after releasing w.mu,
// the one point where it is running and unlocked at once.
func TestRunJoinsTheObservationGoroutineBeforeTallying(t *testing.T) {
	// Serial (no t.Parallel): the parking handler is installed as the process
	// slog default.
	const id = "observation-join-probe"
	clock := newFakeClock()
	n := &fakeNotifier{}
	w := mustNew(t, []Beat{{ID: id, Deadline: 10 * time.Minute}}, n, 5*time.Millisecond, clock.Now, clock.Now())

	// Fill the queue to its bound through the production paths: an observation
	// detects each crossing, the ping that follows seals that record, and
	// nothing is ever delivered, so all eight records stay queued and closed.
	for range missingQueueSize {
		clock.Advance(11 * time.Minute)
		w.observeBeats()
		clock.Advance(time.Minute)
		if !recordedBeat(w, id) {
			t.Fatalf("Beat(%s) refused during setup", id)
		}
	}
	if got := len(w.beats[id].pendingMissing); got != missingQueueSize {
		t.Fatalf("queued records = %d, want the queue at its bound %d", got, missingQueueSize)
	}

	// The history send parks, which is what makes the crossing below detectable
	// by the observation goroutine ALONE: the sender observes every beat too,
	// and whichever path detects the overflow first owns its one DEBUG line.
	sending := make(chan struct{}, 1)
	releaseSend := make(chan struct{})
	releaseSendOnce := sync.OnceFunc(func() { close(releaseSend) })
	n.onHistory = func() {
		select {
		case sending <- struct{}{}:
		default:
		}
		<-releaseSend
	}

	_, rec := capture.New()
	parked := make(chan struct{}, 1)
	releaseLog := make(chan struct{})
	releaseLogOnce := sync.OnceFunc(func() { close(releaseLog) })
	// Released through Cleanup as well as inline, so a failed assertion above
	// unwinds the parked goroutines instead of wedging the package's test run.
	t.Cleanup(releaseSendOnce)
	t.Cleanup(releaseLogOnce)
	capture.SwapDefault(t, slog.New(&parkingHandler{
		Handler: rec,
		on:      "pending missing queue full, ongoing outage stays detected and is queued once a slot frees",
		parked:  parked,
		release: releaseLog,
	}))

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	runReturned := make(chan struct{})
	go func() {
		defer close(runReturned)
		if err := w.Run(ctx); err != nil {
			t.Errorf("Run = %v, want nil", err)
		}
	}()

	awaitSignal(t, sending, "the sweep never reached the history send")
	// The ninth crossing: the queue is at its bound, so the record cannot be
	// queued and the observation goroutine owes the deferral line.
	clock.Advance(11 * time.Minute)
	awaitSignal(t, parked, "the observation goroutine never reached the deferral line")

	cancel()
	// Let the sender out of the notifier so Run reaches its ctx.Done arm. The
	// sweep cannot run again: handleTick checks ctx before sweeping.
	releaseSendOnce()

	select {
	case <-runReturned:
		t.Fatal("Run returned while the observation goroutine was still mid-observation outside w.mu: its last mutation lands after the tally that was supposed to report it")
	case <-time.After(100 * time.Millisecond):
	}

	releaseLogOnce()
	awaitSignal(t, runReturned, "Run did not return after the observation goroutine was released")
	if !rec.HasAttr("watch loop stopped", "ongoing_records", "1") {
		t.Errorf("shutdown summary does not count the observed outage as ongoing: %v", rec.Records())
	}
}

// awaitSignal waits for one test handshake, failing with what did not happen
// rather than letting the package run to the go-test timeout.
func awaitSignal[T any](t *testing.T, ch <-chan T, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out after 5s: %s", what)
	}
}

func TestMissingFiresOncePerOutage(t *testing.T) {
	t.Parallel()

	w, clock, n := newTestWatcher(t, Beat{ID: "api", Deadline: 10 * time.Minute})
	w.Beat("api")

	clock.Advance(11 * time.Minute)
	w.sweep(t.Context())
	w.sweep(t.Context())
	clock.Advance(time.Hour)
	w.sweep(t.Context())

	got := n.snapshot()
	if len(got) != 1 || got[0].kind != "missing" || got[0].id != "api" {
		t.Fatalf("calls = %v, want exactly one missing for api", got)
	}
	if got[0].elapsed < 11*time.Minute {
		t.Errorf("silence = %s, want >= 11m", got[0].elapsed)
	}
}

func TestFirstDeadlineCountsFromProcessStartNotConstruction(t *testing.T) {
	t.Parallel()

	// main captures the process-start instant at entry and hands it to New as
	// start, so a beat that never pings alerts one deadline after PROCESS START,
	// not one deadline after the watcher was wired. Startup work (config parse,
	// secret file reads, listener bind) sits between the two, and every other
	// test in this package constructs with start == now, so a regression that
	// baselined off now() instead of start would extend the very first deadline
	// by the startup duration -- silently delaying the boot-armed alert that is
	// knell's whole reason for existing -- without failing anything.
	const id = "process-start-baseline-probe"
	clock := newFakeClock()
	n := &fakeNotifier{}
	start := clock.Now().Add(-9 * time.Minute)
	w := mustNew(t, []Beat{{ID: id, Deadline: 10 * time.Minute}}, n, time.Hour, clock.Now, start)

	clock.Advance(2 * time.Minute)
	w.sweep(t.Context())

	got := n.snapshot()
	if len(got) != 1 || got[0].kind != "missing" || got[0].id != id {
		t.Fatalf("calls = %v, want one missing notice: 11m of process life passed with no ping", got)
	}
	if got[0].elapsed != 11*time.Minute {
		t.Errorf("silence = %s, want 11m measured from the process-start baseline (construction time would report 2m)", got[0].elapsed)
	}
}

func TestRecoveryAfterMissing(t *testing.T) {
	t.Parallel()

	w, clock, n := newTestWatcher(t, Beat{ID: "api", Deadline: 10 * time.Minute})
	w.Beat("api")

	clock.Advance(30 * time.Minute)
	w.sweep(t.Context())

	w.Beat("api")
	drainRecoveries(w)

	got := n.snapshot()
	if len(got) != 2 {
		t.Fatalf("calls = %v, want missing then recovered", got)
	}
	if got[0].kind != "missing" || got[1].kind != "recovered" {
		t.Fatalf("calls = %v, want [missing recovered]", got)
	}
	if got[1].elapsed < 30*time.Minute {
		t.Errorf("downFor = %s, want >= 30m", got[1].elapsed)
	}

	// A second fresh beat must not enqueue another recovery.
	w.Beat("api")
	drainRecoveries(w)
	if got := n.snapshot(); len(got) != 2 {
		t.Errorf("extra beat added notifications: %v", got)
	}
}

func TestFailedMissingRetriesNextSweep(t *testing.T) {
	t.Parallel()

	w, clock, n := newTestWatcher(t, Beat{ID: "api", Deadline: 10 * time.Minute})
	w.Beat("api")
	clock.Advance(11 * time.Minute)

	n.setFail(errors.New("discord down"))
	w.sweep(t.Context())
	w.sweep(t.Context())
	if got := n.snapshot(); len(got) != 0 {
		t.Fatalf("failed sends recorded calls: %v", got)
	}

	n.setFail(nil)
	w.sweep(t.Context())
	got := n.snapshot()
	if len(got) != 1 || got[0].kind != "missing" {
		t.Fatalf("calls = %v, want one missing after recovery of the notifier", got)
	}

	// Delivered once: further sweeps stay silent.
	w.sweep(t.Context())
	if got := n.snapshot(); len(got) != 1 {
		t.Errorf("post-delivery sweep re-sent: %v", got)
	}
}

func TestPingRacingDeliveredMissingEmitsRecoveryAndRearms(t *testing.T) {
	t.Parallel()

	w, clock, n := newTestWatcher(t, Beat{ID: "api", Deadline: 10 * time.Minute})
	w.Beat("api")

	// The ping lands while the missing notification is in flight: Beat sees
	// alerted=false and queues no recovery, so the sweep must emit it.
	clock.Advance(11 * time.Minute)
	n.onMissing = func() { w.Beat("api") }
	w.sweep(t.Context())
	n.onMissing = nil

	got := n.snapshot()
	if len(got) != 2 || got[0].kind != "missing" || got[1].kind != "recovered" {
		t.Fatalf("calls = %v, want [missing recovered]", got)
	}
	if got[1].id != "api" {
		t.Errorf("recovered id = %s, want api", got[1].id)
	}
	if got[1].elapsed < 11*time.Minute {
		t.Errorf("downFor = %s, want >= 11m", got[1].elapsed)
	}

	// The recovery came from the sweep itself; nothing extra may be queued.
	drainRecoveries(w)
	if got := n.snapshot(); len(got) != 2 {
		t.Fatalf("recovery was double-queued: %v", got)
	}

	// The beat is re-armed: a second silence must produce a second missing
	// (before the fix, alerted stayed true and this outage was swallowed).
	clock.Advance(11 * time.Minute)
	w.sweep(t.Context())
	got = n.snapshot()
	if len(got) != 3 || got[2].kind != "missing" {
		t.Fatalf("calls = %v, want a second missing after re-silence", got)
	}
}

func TestBeatsAreIndependent(t *testing.T) {
	t.Parallel()

	w, clock, n := newTestWatcher(t,
		Beat{ID: "fast", Deadline: time.Minute},
		Beat{ID: "slow", Deadline: time.Hour},
	)
	w.Beat("fast")
	w.Beat("slow")

	clock.Advance(2 * time.Minute)
	w.sweep(t.Context())

	got := n.snapshot()
	if len(got) != 1 || got[0].id != "fast" {
		t.Fatalf("calls = %v, want only fast missing", got)
	}
}

func TestRunLoopDeliversSweepAndRecovery(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		clock := newFakeClock()
		n := &fakeNotifier{}
		w := mustNew(t, []Beat{{ID: "api", Deadline: time.Minute}}, n, 5*time.Millisecond, clock.Now, clock.Now())
		w.Beat("api")
		clock.Advance(2 * time.Minute)

		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			if err := w.Run(ctx); err != nil {
				t.Errorf("Run = %v, want nil", err)
			}
		}()

		synctest.Wait()
		synctest.Sleep(5 * time.Millisecond)
		got := n.snapshot()
		if len(got) != 1 || got[0].kind != "missing" {
			t.Fatalf("calls after sweep tick = %v, want one missing", got)
		}

		w.Beat("api")
		synctest.Wait()
		got = n.snapshot()
		if len(got) != 2 || got[1].kind != "recovered" {
			t.Fatalf("calls after recovered beat = %v, want missing then recovered", got)
		}

		cancel()
		synctest.Wait()
		select {
		case <-done:
		default:
			t.Fatal("Run did not stop on ctx cancel")
		}
	})
}

type slowNotifier struct {
	entered chan struct{}
	d       time.Duration
}

func (n slowNotifier) BeatMissing(context.Context, string, Transition) error {
	n.entered <- struct{}{}
	time.Sleep(n.d)
	return nil
}

func (slowNotifier) BeatRecovered(context.Context, string, Transition) error { return nil }

func (slowNotifier) BeatOutageHistory(context.Context, string, []Outage) error { return nil }

// TestSenderPulseHoldsThroughASweepLongerThanItsLease pins that Run's deliveries
// go through the beating notifier: one sweep makes two 4s deliveries, from the
// first tick at 1s, while the sender's lease is 7s (three 1s ticks plus one 4s
// send budget). 3.5s into the second delivery, at 8.5s, the lease still counts
// from the owner's start at 0s unless a beat lands between the two deliveries.
func TestSenderPulseHoldsThroughASweepLongerThanItsLease(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		const send = 4 * time.Second
		loops := quietLoops(t)
		beats := []Beat{{ID: "slow-a", Deadline: time.Minute}, {ID: "slow-b", Deadline: time.Minute}}
		n := slowNotifier{entered: make(chan struct{}, len(beats)), d: send}
		w, err := New(beats, n, loops, Cadence{Tick: time.Second, SendBudget: send}, time.Now, time.Now().Add(-2*time.Minute))
		if err != nil {
			t.Fatal(err)
		}

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan struct{})
		go func() { _ = loops.Run(ctx) }()
		go func() {
			defer close(done)
			if err := w.Run(ctx); err != nil {
				t.Errorf("Run = %v, want nil", err)
			}
		}()
		deadline := time.After(time.Minute)
		for _, delivery := range []string{"first", "second"} {
			select {
			case <-n.entered:
			case <-deadline:
				t.Fatalf("the %s missing notice was never delivered", delivery)
			}
		}
		time.Sleep(send - 500*time.Millisecond)
		if !w.Pulses().Send.Healthy() {
			t.Error("sender pulse stale in the middle of a sweep whose every delivery fits the send budget")
		}
		cancel()
		<-done
		synctest.Wait()
	})
}

type leaseProbe struct {
	lease       *health.Loop
	err         error
	freshInside bool
}

func (p *leaseProbe) deliver() error {
	time.Sleep(2 * time.Millisecond)
	p.freshInside = p.lease.Healthy()
	time.Sleep(500 * time.Millisecond)
	return p.err
}

func (p *leaseProbe) BeatMissing(context.Context, string, Transition) error { return p.deliver() }

func (p *leaseProbe) BeatRecovered(context.Context, string, Transition) error { return p.deliver() }

func (p *leaseProbe) BeatOutageHistory(context.Context, string, []Outage) error {
	return p.deliver()
}

// TestPulsedNotifierBeatsBeforeAndAfterEveryDelivery pins each of the two beats
// on every Notifier method, whether the delivery fails or not, with a sender
// lease of 4s (three 1s ticks plus one 1s budget). A delivery that starts 1ms
// before the lease runs out is still fresh 2ms in only through the beat before
// it, and the lease still holds 4s less 1ms after a 502ms delivery only through
// the beat after it.
func TestPulsedNotifierBeatsBeforeAndAfterEveryDelivery(t *testing.T) {
	t.Parallel()
	const senderLease = 4 * time.Second
	errDelivery := errors.New("discord down")
	deliveries := map[string]func(context.Context, Notifier) error{
		"missing":   func(ctx context.Context, n Notifier) error { return n.BeatMissing(ctx, "lease-probe", Transition{}) },
		"recovered": func(ctx context.Context, n Notifier) error { return n.BeatRecovered(ctx, "lease-probe", Transition{}) },
		"history":   func(ctx context.Context, n Notifier) error { return n.BeatOutageHistory(ctx, "lease-probe", nil) },
	}
	outcomes := map[string]error{"delivered": nil, "failed": errDelivery}
	for name, deliver := range deliveries {
		for outcome, want := range outcomes {
			t.Run(name+"_"+outcome, func(t *testing.T) {
				t.Parallel()
				synctest.Test(t, func(t *testing.T) {
					send := mustNew(t, nil, &fakeNotifier{}, time.Second, time.Now, time.Now()).Pulses().Send
					probe := &leaseProbe{lease: send, err: want}
					n := pulsedNotifier{next: probe, pulse: send}
					send.Beat()
					time.Sleep(senderLease - time.Millisecond)
					if err := deliver(t.Context(), n); !errors.Is(err, want) {
						t.Errorf("delivery = %v, want %v", err, want)
					}
					if !probe.freshInside {
						t.Error("sender lease stale 2ms into a delivery that started 1ms before it ran out: no beat before the delivery")
					}
					time.Sleep(senderLease - time.Millisecond)
					if !send.Healthy() {
						t.Error("sender lease stale within its length after a delivery returned: no beat after the delivery")
					}
				})
			})
		}
	}
}

// TestRunRefusesASecondCall pins Run as single-use: a second Run would be a
// second sender.
func TestRunRefusesASecondCall(t *testing.T) {
	t.Parallel()
	w, _, _ := newTestWatcher(t, Beat{ID: "run-twice-probe", Deadline: 10 * time.Minute})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := w.Run(ctx); err != nil {
		t.Errorf("first Run = %v, want nil", err)
	}
	if err := w.Run(ctx); !errors.Is(err, errRunTwice) {
		t.Errorf("second Run = %v, want %v", err, errRunTwice)
	}
}

// failFirstNotifier fails the FIRST attempted missing send whichever beat it
// is for, and counts every attempt. Which beat comes first is deliberately
// irrelevant: Watcher stores beats in a map and therefore promises no
// iteration order, so a notifier keyed on a named beat would let an
// early-return regression pass whenever map order put the failing beat last.
type failFirstNotifier struct {
	attempts int
}

func (n *failFirstNotifier) BeatMissing(context.Context, string, Transition) error {
	n.attempts++
	if n.attempts == 1 {
		return errors.New("discord down")
	}
	return nil
}

func (*failFirstNotifier) BeatRecovered(context.Context, string, Transition) error {
	return nil
}

func (*failFirstNotifier) BeatOutageHistory(context.Context, string, []Outage) error {
	return nil
}

func TestOneBeatsFailedSendDoesNotStarveTheOthers(t *testing.T) {
	t.Parallel()

	// A failed send is per-beat: it is retried on the next sweep for THAT
	// beat, and the sweep must still deliver every other beat's notice in the
	// same pass. Abandoning the sweep on a plain failure would let one
	// permanently failing beat starve the rest for as long as it keeps
	// failing -- the observers would go quiet about beats that are down.
	clock := newFakeClock()
	n := &failFirstNotifier{}
	w := mustNew(t, []Beat{
		{ID: "starve-probe-a", Deadline: 10 * time.Minute},
		{ID: "starve-probe-b", Deadline: 10 * time.Minute},
		{ID: "starve-probe-c", Deadline: 10 * time.Minute},
	}, n, time.Hour, clock.Now, clock.Now())

	clock.Advance(11 * time.Minute)
	w.sweep(t.Context())

	if n.attempts != 3 {
		t.Errorf("missing delivery attempts = %d, want 3 (one failed beat must not starve the others)", n.attempts)
	}
}

// failFirstHistoryNotifier fails the FIRST attempted history send whichever
// beat it is for, records that beat, and counts every attempt. Which beat comes
// first is deliberately irrelevant: Watcher stores beats in a map and therefore
// promises no iteration order, so a notifier keyed on a named beat would let a
// give-up-on-failure regression pass whenever map order put the failing beat
// last.
type failFirstHistoryNotifier struct {
	failed   string
	attempts int
}

func (n *failFirstHistoryNotifier) BeatOutageHistory(_ context.Context, id string, _ []Outage) error {
	n.attempts++
	if n.attempts == 1 {
		n.failed = id
		return errors.New("discord down")
	}
	return nil
}

func (*failFirstHistoryNotifier) BeatMissing(context.Context, string, Transition) error { return nil }

func (*failFirstHistoryNotifier) BeatRecovered(context.Context, string, Transition) error {
	return nil
}

func TestOneBeatsFailedHistorySendDoesNotStarveTheOthers(t *testing.T) {
	t.Parallel()

	// A failed history send is per-beat: its records stay queued for the next
	// sweep, and the sweep still delivers every other beat's notice in the same
	// pass, or one permanently failing beat would starve the rest. The single-beat
	// history tests cannot tell giving up from carrying on;
	// TestOneBeatsFailedSendDoesNotStarveTheOthers pins the live half.
	const deadline = 10 * time.Minute
	beats := budgetProbeBeats("history-starve-probe", 3, deadline)
	clock := newFakeClock()
	n := &failFirstHistoryNotifier{}
	w := mustNew(t, beats, n, time.Hour, clock.Now, clock.Now())

	// Give every beat one outage that is already over when the sweep runs: a
	// ping, a full deadline of silence, then a late ping. Every beat's queue
	// head is a closed record, so this sweep owes each of them one notice.
	for _, b := range beats {
		if !recordedBeat(w, b.ID) {
			t.Fatalf("Beat(%s) = false", b.ID)
		}
	}
	clock.Advance(deadline + time.Minute)
	for _, b := range beats {
		if !recordedBeat(w, b.ID) {
			t.Fatalf("late Beat(%s) = false", b.ID)
		}
	}

	w.sweep(t.Context())

	if n.attempts != len(beats) {
		t.Fatalf("history delivery attempts = %d, want %d: one beat's failed history send must not starve the others",
			n.attempts, len(beats))
	}
	for _, b := range beats {
		want := 0
		if b.ID == n.failed {
			want = 1
		}
		if got := len(w.beats[b.ID].pendingMissing); got != want {
			t.Errorf("beat %s holds %d queued record(s) after the sweep, want %d (a delivered notice drops its run, a failed one keeps it)",
				b.ID, got, want)
		}
	}
}

// blockingNotifier blocks every BeatMissing until released, simulating a
// send stuck on a slow or unreachable webhook.
type blockingNotifier struct {
	entered chan struct{}
	release chan struct{}
}

func (n *blockingNotifier) BeatMissing(ctx context.Context, _ string, _ Transition) error {
	n.entered <- struct{}{}
	select {
	case <-n.release:
	case <-ctx.Done():
	}
	return ctx.Err()
}

func (*blockingNotifier) BeatRecovered(context.Context, string, Transition) error {
	return nil
}

func (*blockingNotifier) BeatOutageHistory(context.Context, string, []Outage) error {
	return nil
}

func TestFreshnessGaugeUpdatesWhileSenderBlocked(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		// Unique beat ids: the metric registry is package-global.
		clock := newFakeClock()
		n := &blockingNotifier{entered: make(chan struct{}, 8), release: make(chan struct{})}
		w := mustNew(t, []Beat{
			{ID: "blocked-sender-a", Deadline: 10 * time.Minute},
			{ID: "blocked-sender-b", Deadline: 30 * time.Minute},
		}, n, 5*time.Millisecond, clock.Now, clock.Now())

		// Beat a goes overdue before the loop starts; its missing send
		// will block the sender loop indefinitely.
		clock.Advance(11 * time.Minute)

		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			if err := w.Run(ctx); err != nil {
				t.Errorf("Run = %v, want nil", err)
			}
		}()

		time.Sleep(5 * time.Millisecond)
		<-n.entered // sender loop is now stuck inside BeatMissing

		// Beat b passes its own deadline while the sender is blocked.
		// The sweep cannot run, so only the independent gauge ticker can
		// flip b's freshness -- the documented ground-truth path.
		clock.Advance(25 * time.Minute)
		synctest.Sleep(5 * time.Millisecond)

		if got := labeledValue(t, "knell_beat_fresh", "beat", "blocked-sender-b"); got != "0" {
			t.Fatalf("beat_fresh for b while sender blocked = %s, want 0 (gauge ticker must not depend on the sender loop)", got)
		}

		// Cancel before releasing: the blocked send then returns
		// context.Canceled, the sweep stops, and Run exits without the
		// sender ever starting beat b's (also overdue) transition.
		cancel()
		close(n.release)
		synctest.Wait()
		select {
		case <-done:
		default:
			t.Fatal("Run did not stop on ctx cancel")
		}
	})
}

func TestLatePingBeforeSweepPreservesOutage(t *testing.T) {
	t.Parallel()

	w, clock, n := newTestWatcher(t, Beat{ID: "api", Deadline: 10 * time.Minute})
	w.Beat("api")
	start := clock.Now()
	clock.Advance(11 * time.Minute)

	if !recordedBeat(w, "api") {
		t.Fatal("late Beat(api) = false")
	}
	if calls := n.snapshot(); len(calls) != 0 {
		t.Fatalf("late ping notified synchronously: %v", calls)
	}

	// The crossing survives the ping that moved lastSeen, and because the
	// outage was already over when its notice came due, it is reported once
	// as history: a single past-tense notice, no live missing notice and no
	// separate recovered notice for an incident that ended before anyone
	// heard about it.
	w.sweep(t.Context())
	got := n.snapshot()
	if len(got) != 1 || got[0] != (call{kind: "history", id: "api", outages: 1}) {
		t.Fatalf("calls = %v, want one history notice covering one ended outage", got)
	}
	outages := onlyHistory(t, n)
	checkSpans(t, outages, 11*time.Minute)
	if !outages[0].Started.Equal(start) {
		t.Errorf("outage start = %s, want the last ping before it (%s)", outages[0].Started, start)
	}
	if want := start.Add(11 * time.Minute); !outages[0].Recovered.Equal(want) {
		t.Errorf("recovery point = %s, want the late ping's instant %s", outages[0].Recovered, want)
	}
	// No sweep ever saw this outage, so its notice is late for the cadence,
	// not for the webhook: the notice must not blame delivery.
	checkBlame(t, outages, false)
}

func TestLatePingDuringPendingRecoveryPreservesSecondOutage(t *testing.T) {
	t.Parallel()

	w, clock, n := newTestWatcher(t, Beat{ID: "api", Deadline: 10 * time.Minute})
	w.Beat("api")

	// First outage: missing delivered, then a ping queues the recovery,
	// which stays undrained (the Run loop is busy on a slow send).
	clock.Advance(11 * time.Minute)
	w.sweep(t.Context())
	w.Beat("api")

	// A second full deadline passes and a late ping arrives while the
	// first recovery is still queued. Beat must retain the crossed
	// deadline even in the recovering state, and the sweep must hold it
	// behind the pending recovery so Discord observes the transitions in
	// chronological order.
	clock.Advance(11 * time.Minute)
	if !recordedBeat(w, "api") {
		t.Fatal("late Beat(api) = false")
	}
	w.sweep(t.Context())
	got := n.snapshot()
	if len(got) != 1 || got[0].kind != "missing" {
		t.Fatalf("calls = %v, want only the first missing while the recovery is queued", got)
	}

	// Draining the first recovery unblocks the held second outage. The late
	// ping already ended it, so it arrives as history rather than as a
	// second live missing/recovered pair.
	drainRecoveries(w)
	w.sweep(t.Context())
	got = n.snapshot()
	want := []call{
		{kind: "missing", id: "api", elapsed: 11 * time.Minute},
		{kind: "recovered", id: "api", elapsed: 11 * time.Minute},
		{kind: "history", id: "api", outages: 1},
	}
	if len(got) != len(want) {
		t.Fatalf("calls = %v, want missing/recovered/history %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("calls[%d] = %+v, want %+v", i, got[i], want[i])
		}
	}
	checkSpans(t, onlyHistory(t, n), 11*time.Minute)
}

func TestThreeOutagesQueueWhileNoticesAreUndelivered(t *testing.T) {
	t.Parallel()

	w, clock, n := newTestWatcher(t, Beat{ID: "api", Deadline: 10 * time.Minute})
	w.Beat("api")
	n.setFail(errors.New("discord down"))

	// Outage A (11m): sweep-detected, then ended by a ping.
	clock.Advance(11 * time.Minute)
	w.sweep(t.Context())
	if !recordedBeat(w, "api") {
		t.Fatal("Beat(api) = false ending outage A")
	}

	// Outage B (13m): detected by a sweep while A is still queued, so the
	// sweep itself must record a crossing behind an undelivered notice.
	clock.Advance(13 * time.Minute)
	w.sweep(t.Context())
	if !recordedBeat(w, "api") {
		t.Fatal("Beat(api) = false ending outage B")
	}

	// Outage C (17m): no sweep ever sees it -- a late ping records the
	// whole closed outage while A and B are both still queued.
	clock.Advance(17 * time.Minute)
	if !recordedBeat(w, "api") {
		t.Fatal("late Beat(api) = false ending outage C")
	}
	if calls := n.snapshot(); len(calls) != 0 {
		t.Fatalf("calls while the notifier was down = %v, want none delivered", calls)
	}

	// All three outages survive with their own measurements: a two-slot
	// patch drops one of them, and losing a record loses its span for good.
	// They are all over, so one sweep reports all three in one notice
	// instead of eight sweeps replaying stale live failures.
	n.setFail(nil)
	w.sweep(t.Context())
	got := n.snapshot()
	if len(got) != 1 || got[0] != (call{kind: "history", id: "api", outages: 3}) {
		t.Fatalf("calls = %v, want one history notice covering all three outages", got)
	}
	outages := onlyHistory(t, n)
	// checkSpans pins each outage's own span at its own index, which is the
	// per-record independence this scenario exists to prove: a shared or
	// overwritten measurement shows up here as the wrong span on some index.
	checkSpans(t, outages, 11*time.Minute, 13*time.Minute, 17*time.Minute)
	// Both blame states in one batch, which is the point: A's own live notice was
	// attempted and refused (undelivered), while B was queued behind A with no send
	// ever started for it (the failed history notice covered A alone) and C began
	// and ended with no sweep in between, so neither blames delivery. The summary
	// must name both counts instead of blaming the webhook for the two it never
	// tried to deliver.
	checkBlame(t, outages, true, false, false)
}

func TestFailedHistoryDeliveryKeepsRecordsAndRetries(t *testing.T) {
	t.Parallel()

	const id = "history-retry-probe"
	w, clock, n := newTestWatcher(t, Beat{ID: id, Deadline: 10 * time.Minute})
	w.Beat(id)
	n.setFail(errors.New("discord down"))

	// Two ended outages queue up while the webhook is down.
	for range 2 {
		clock.Advance(11 * time.Minute)
		if !recordedBeat(w, id) {
			t.Fatalf("Beat(%s) = false", id)
		}
	}

	// A failed history send must not consume the records it tried to
	// report: losing them would erase both outages with no trace, so they
	// stay queued and the whole run is retried on the next sweep.
	for range 2 {
		w.sweep(t.Context())
		if calls := n.snapshot(); len(calls) != 0 {
			t.Fatalf("failed history send recorded calls: %v", calls)
		}
		if got := len(w.beats[id].pendingMissing); got != 2 {
			t.Fatalf("queued records = %d after a failed history send, want both retained", got)
		}
	}

	n.setFail(nil)
	w.sweep(t.Context())
	got := n.snapshot()
	if len(got) != 1 || got[0] != (call{kind: "history", id: id, outages: 2}) {
		t.Fatalf("calls = %v, want the retried history notice covering both outages", got)
	}
	checkSpans(t, onlyHistory(t, n), 11*time.Minute, 11*time.Minute)
	if got := len(w.beats[id].pendingMissing); got != 0 {
		t.Errorf("queued records = %d after a delivered history notice, want 0", got)
	}
}

// fillMissingQueue drives missingQueueSize outages that each begin AND end
// between two sweeps, leaving the beat's pending-missing queue at its bound
// with already-ended records none of which was delivered. It is the shared
// precondition of every overflow test: one late ping past the deadline closes
// one outage and queues one record, so that relationship and the resulting
// count live here instead of in a copy per test.
func fillMissingQueue(t *testing.T, w *Watcher, clock *fakeClock, id string) {
	t.Helper()
	for range missingQueueSize {
		clock.Advance(11 * time.Minute)
		if !recordedBeat(w, id) {
			t.Fatalf("Beat(%s) = false", id)
		}
	}
	if got := len(w.beats[id].pendingMissing); got != missingQueueSize {
		t.Fatalf("queued records = %d, want the full bound %d", got, missingQueueSize)
	}
}

// queueOutageNoSweepEverSaw drives one full deadline of silence ended by a late
// ping -- the ping path's producer of an unblamed closed record -- and asserts
// the beat is left holding exactly that. It is the precondition of the two tests
// below: both are about what happens to that record afterwards, so a change
// that stopped producing it would otherwise make them pass vacuously.
func queueOutageNoSweepEverSaw(t *testing.T, w *Watcher, clock *fakeClock, id string) {
	t.Helper()
	clock.Advance(11 * time.Minute)
	if !recordedBeat(w, id) {
		t.Fatalf("late Beat(%s) = false", id)
	}
	queued := w.beats[id].pendingMissing
	if len(queued) != 1 {
		t.Fatalf("queued records = %d, want the one closed record the late ping recorded", len(queued))
	}
	if queued[0].undelivered {
		t.Fatal("queued record blames delivery; want unblamed: no send was ever attempted for it")
	}
}

func TestFailedHistorySendBlamesDeliveryForEveryRecordItCovered(t *testing.T) {
	t.Parallel()

	// The multi-record half of the blame rule. A sustained webhook outage is
	// exactly what queues several ended outages behind ONE history notice, and
	// when that notice fails, every record it covered is now late because
	// delivery failed - not just the head. A record left unblamed renders as "the
	// webhook is not the place to look" in the very notice this webhook already
	// refused, so the operator is told to look nowhere for the rest of the batch.
	const (
		id       = "history-blame-run-probe"
		deadline = 10 * time.Minute
		outages  = 3
	)
	w, clock, n := newTestWatcher(t, Beat{ID: id, Deadline: deadline})
	if !recordedBeat(w, id) {
		t.Fatalf("Beat(%s) = false", id)
	}
	// Three outages that each began AND ended between two sweeps, so every
	// record starts out blaming nothing (false).
	for range outages {
		clock.Advance(deadline + time.Minute)
		if !recordedBeat(w, id) {
			t.Fatalf("late Beat(%s) = false", id)
		}
	}
	queued := w.beats[id].pendingMissing
	if len(queued) != outages {
		t.Fatalf("queued records = %d, want %d closed records for the batch", len(queued), outages)
	}
	for i, rec := range queued {
		if rec.undelivered {
			t.Fatalf("queued record %d blames delivery before any send was attempted", i)
		}
	}

	// One history notice covers all three records, and it fails.
	n.setFail(errors.New("discord down"))
	w.sweep(t.Context())
	if calls := n.snapshot(); len(calls) != 0 {
		t.Fatalf("failed history send recorded calls: %v", calls)
	}

	n.setFail(nil)
	w.sweep(t.Context())
	got := onlyHistory(t, n)
	checkSpans(t, got, deadline+time.Minute, deadline+time.Minute, deadline+time.Minute)
	checkBlame(t, got, true, true, true)
}

func TestCanceledHistorySendDoesNotBlameDelivery(t *testing.T) {
	t.Parallel()

	// The twin of the test above, and the reason the upgrade sits behind the
	// context.Canceled arm rather than in front of it: a shutdown abandons the
	// send, it does not fail it. Nothing was refused, so the queued record must
	// keep the reason it was recorded with; rewriting it would turn a shutdown
	// into a webhook incident that never happened.
	const id = "history-cancel-reason-probe"
	w, clock, n := newTestWatcher(t, Beat{ID: id, Deadline: 10 * time.Minute})
	w.Beat(id)
	queueOutageNoSweepEverSaw(t, w, clock, id)

	n.setFail(context.Canceled)
	w.sweep(t.Context())
	if calls := n.snapshot(); len(calls) != 0 {
		t.Fatalf("abandoned history send recorded calls: %v", calls)
	}

	n.setFail(nil)
	w.sweep(t.Context())
	outages := onlyHistory(t, n)
	checkSpans(t, outages, 11*time.Minute)
	if outages[0].Undelivered {
		t.Error("a shutdown-abandoned send blamed delivery; a cancelled send is not a delivery failure and must not rewrite what the record says")
	}
}

func TestPendingMissingQueueOverflowIsAccountedNotSilent(t *testing.T) {
	// Serial (no t.Parallel): it asserts deltas on the package-global
	// notification counters, which the parallel tests also move.
	const id = "missing-overflow-probe"
	w, clock, n := newTestWatcher(t, Beat{ID: id, Deadline: 10 * time.Minute})
	w.Beat(id)

	// Fill the queue to its bound: every late ping past the deadline
	// records one whole closed outage, and no sweep runs to drain them.
	fillMissingQueue(t, w, clock, id)

	// One more outage, of a distinctive length, overflows the queue. That
	// outage already ended, so its record was its last trace: no notice for
	// it will ever arrive. A permanent loss of a RECORD is what the per-record
	// dropped counter reports (failed means a delivery attempt that will retry,
	// which this is not; the per-MESSAGE dropped counter would claim one lost
	// message for a record a history notice would have collapsed with others),
	// and the outage must still count as detected.
	const droppedSilence = 47 * time.Minute
	failedBefore := counterValue(t, "knell_notifications_failed_total", "missing")
	droppedBefore := counterValue(t, "knell_notifications_dropped_total", "missing")
	recordsDroppedBefore := beatCounterValue(t, "knell_outage_records_dropped_total", id)
	outagesBefore := beatCounterValue(t, "knell_beat_outages_total", id)
	clock.Advance(droppedSilence)
	if !recordedBeat(w, id) {
		t.Fatalf("overflow Beat(%s) = false", id)
	}
	if got, want := beatCounterValue(t, "knell_outage_records_dropped_total", id), recordsDroppedBefore+1; got != want {
		t.Errorf("outage_records_dropped_total = %v after the queue-full drop, want %v (a lost outage record must be accounted)", got, want)
	}
	if got := counterValue(t, "knell_notifications_dropped_total", "missing"); got != droppedBefore {
		t.Errorf("dropped{missing} = %v after the queue-full drop, want unchanged %v (that counter counts MESSAGES, and no missing message was ever built for this record)", got, droppedBefore)
	}
	if got := counterValue(t, "knell_notifications_failed_total", "missing"); got != failedBefore {
		t.Errorf("failed{missing} = %v after the queue-full drop, want unchanged %v (nothing was attempted and nothing will retry)", got, failedBefore)
	}
	if got, want := beatCounterValue(t, "knell_beat_outages_total", id), outagesBefore+1; got != want {
		t.Errorf("beat_outages_total = %v after the dropped outage, want %v (a detected outage counts even when its notice is dropped)", got, want)
	}
	if got := len(w.beats[id].pendingMissing); got != missingQueueSize {
		t.Errorf("queued outages = %d after overflow, want the bound %d to hold", got, missingQueueSize)
	}

	// The queued outages all ended, so ONE sweep reports them as a single
	// history notice, and the dropped one contributes nothing.
	w.sweep(t.Context())
	got := n.snapshot()
	if len(got) != 1 || got[0] != (call{kind: "history", id: id, outages: missingQueueSize}) {
		t.Fatalf("calls = %v, want one history notice covering the %d queued outages", got, missingQueueSize)
	}
	outages := onlyHistory(t, n)
	for i, o := range outages {
		if o.DownFor() == droppedSilence {
			t.Errorf("outage %d = %+v reports the dropped outage's interval", i, o)
		}
	}

	// The beat stays armed after an overflow: the next crossing alerts, and
	// as a live outage (present tense), not as more history. The dropped
	// outage stays gone: no later sweep resurrects its notice.
	clock.Advance(11 * time.Minute)
	w.sweep(t.Context())
	got = n.snapshot()
	if len(got) != 2 || got[1].kind != "missing" {
		t.Fatalf("calls = %v, want one live missing notice once the queue drained", got)
	}
	for _, c := range got {
		if c.elapsed == droppedSilence {
			t.Errorf("call %+v delivered the dropped outage; a dropped record must never reach Discord", c)
		}
	}
}

func TestRecoveryPointIsTheFirstPingAfterTheOutage(t *testing.T) {
	t.Parallel()

	w, clock, n := newTestWatcher(t, Beat{ID: "downfor-first-ping", Deadline: 10 * time.Minute})
	w.Beat("downfor-first-ping")
	start := clock.Now()

	// Outage detected at t+11m but the missing send fails, so the
	// transition stays pending while pings resume.
	clock.Advance(11 * time.Minute)
	n.setFail(errors.New("discord down"))
	w.sweep(t.Context())

	// First ping after the outage at t+12m ends it; a later ping at
	// t+17m must NOT move the recovery point (first ping wins).
	clock.Advance(time.Minute)
	if !recordedBeat(w, "downfor-first-ping") {
		t.Fatal("Beat = false")
	}
	clock.Advance(5 * time.Minute)
	if !recordedBeat(w, "downfor-first-ping") {
		t.Fatal("second Beat = false")
	}

	n.setFail(nil)
	w.sweep(t.Context())

	got := n.snapshot()
	if len(got) != 1 || got[0].kind != "history" || got[0].outages != 1 {
		t.Fatalf("calls = %v, want one history notice for the ended outage", got)
	}
	outage := onlyHistory(t, n)[0]
	if want := start.Add(12 * time.Minute); !outage.Recovered.Equal(want) {
		t.Errorf("recovery point = %s, want %s (the FIRST ping after the outage, not a later one)", outage.Recovered, want)
	}
	if got := outage.DownFor(); got != 12*time.Minute {
		t.Errorf("outage span = %s, want exactly 12m (last ping before to first ping after)", got)
	}
}

func TestOutageDetectedWhileTheQueueWasFullDoesNotBlameTheWebhook(t *testing.T) {
	t.Parallel()

	// The one path where a closed record from a ping is an outage a sweep saw: the
	// sweep detected it with the queue full (overflowAccounted) and then freed the
	// slots. "Ended before a sweep detected it" would be false, and blaming delivery
	// has no support, since no send ever existed and the queue fills from knell's
	// own back-pressure too. So the record stays unblamed.
	const id = "overflow-reason-probe"
	w, clock, n := newTestWatcher(t, Beat{ID: id, Deadline: 10 * time.Minute})
	w.Beat(id)

	// Fill the queue with outages no sweep ever sees.
	fillMissingQueue(t, w, clock, id)

	// A new outage begins with the queue full: this sweep detects it and
	// cannot queue it, then delivers the whole ended run as one notice.
	clock.Advance(11 * time.Minute)
	w.sweep(t.Context())
	if !w.beats[id].overflowAccounted {
		t.Fatal("the sweep did not mark the ongoing outage as detected-but-unqueued; this test no longer covers the overflow path")
	}
	if got := len(w.beats[id].pendingMissing); got != 0 {
		t.Fatalf("queued records = %d after the history notice drained the run, want 0", got)
	}

	// The ping that ends it records the whole closed outage, and the next
	// sweep reports it.
	if !recordedBeat(w, id) {
		t.Fatalf("Beat(%s) = false ending the overflowed outage", id)
	}
	w.sweep(t.Context())

	payloads := historyPayloads(n)
	if len(payloads) != 2 {
		t.Fatalf("history notices = %d, want 2 (the drained backlog, then the overflowed outage)", len(payloads))
	}
	// Every record in the drained backlog is unblamed: make zero-fills.
	backlog := make([]bool, missingQueueSize)
	checkBlame(t, payloads[0], backlog...)
	checkSpans(t, payloads[1], 11*time.Minute)
	checkBlame(t, payloads[1], false)
}

func TestQueuedOngoingOutageReportsLiveSilenceWhenPromoted(t *testing.T) {
	t.Parallel()

	const id = "queued-ongoing-probe"
	w, clock, n := newTestWatcher(t, Beat{ID: id, Deadline: 10 * time.Minute})
	w.Beat(id)
	n.setFail(errors.New("discord down"))

	// Outage A: detected, ended by a ping, notice still undelivered.
	clock.Advance(11 * time.Minute)
	w.sweep(t.Context())
	if !recordedBeat(w, id) {
		t.Fatalf("Beat(%s) = false ending outage A", id)
	}

	// Outage B starts and never ends. It queues behind A at 13m of
	// silence, then stays quiet for another 30m while A is undelivered.
	clock.Advance(13 * time.Minute)
	w.sweep(t.Context())
	clock.Advance(30 * time.Minute)
	w.sweep(t.Context())

	// Once the webhook heals, A goes out as history with the interval it
	// actually spanned, and B -- still ongoing when it reaches the head --
	// reports how long the beat has been quiet NOW, not the 13m measured
	// when the crossing was first detected behind A.
	n.setFail(nil)
	w.sweep(t.Context())
	w.sweep(t.Context())
	got := n.snapshot()
	want := []call{
		{kind: "history", id: id, outages: 1},
		{kind: "missing", id: id, elapsed: 43 * time.Minute},
	}
	if len(got) != len(want) {
		t.Fatalf("calls = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("calls[%d] = %+v, want %+v", i, got[i], want[i])
		}
	}
	checkSpans(t, onlyHistory(t, n), 11*time.Minute)
}

// budgetProbeBeats builds n beats named from prefix for the send-budget
// tests. Every id must be unique across the package: the metric registry is
// global, and these tests assert per-beat counter deltas.
func budgetProbeBeats(prefix string, n int, deadline time.Duration) []Beat {
	beats := make([]Beat, n)
	for i := range beats {
		beats[i] = Beat{ID: fmt.Sprintf("%s-%02d", prefix, i), Deadline: deadline}
	}
	return beats
}

// TestEveryBeatCanQueueItsRecoveryWithoutADrop pins the size New gives the
// recovered-transition queue: one slot per beat, since each beat holds at most
// one pending recovery. Beat panics on a full queue rather than dropping a
// recovered notice, so a smaller queue takes the beat handler down when every
// beat recovers at once. Every other recovery test uses a single beat, where a
// capacity of 1 equals len(beats).
func TestEveryBeatCanQueueItsRecoveryWithoutADrop(t *testing.T) {
	// Serial (no t.Parallel): drives the package-global metric registry through
	// the same beat ids on every run.
	const (
		total    = 5
		deadline = 10 * time.Minute
	)
	beats := budgetProbeBeats("recovery-queue-size-probe", total, deadline)
	clock := newFakeClock()
	n := &fakeNotifier{}
	w := mustNew(t, beats, n, time.Hour, clock.Now, clock.Now())
	// Checked BEFORE any ping, because Beat PANICS on a full queue: a mis-sized
	// channel would otherwise take the every-beat ping loop below down with a stack
	// trace out of the beat handler instead of naming the sizing this test pins.
	if got := cap(w.recoveries); got != total {
		t.Fatalf("cap(w.recoveries) = %d, want one slot per configured beat (%d): New must size the recovered-transition queue from the beat count, or Beat's capacity assertion fires on a ping storm across every beat", got, total)
	}

	// Alert every beat, so every ping below queues a recovered transition.
	clock.Advance(deadline + time.Minute)
	w.sweep(t.Context())
	if got := len(n.snapshot()); got != total {
		t.Fatalf("missing notices = %d, want one per beat (%d)", got, total)
	}

	// Every beat pings before the Run loop services anything: every one of
	// those recoveries must find a slot.
	for _, b := range beats {
		if !recordedBeat(w, b.ID) {
			t.Fatalf("Beat(%s) = false", b.ID)
		}
	}
	// Every alerted ping queued its recovery: the capacity is pinned above, so
	// this is the per-ping half — a ping that cleared alerted must have put an
	// event in the channel, not merely returned true.
	if got := len(w.recoveries); got != total {
		t.Errorf("queued recoveries = %d, want one per beat (%d): every ping that closed an alerted outage must enqueue its recovered transition",
			got, total)
	}

	drainRecoveries(w)
	recovered := make(map[string]int, total)
	for _, c := range n.snapshot() {
		if c.kind == "recovered" {
			recovered[c.id]++
		}
	}
	for _, b := range beats {
		if got := recovered[b.ID]; got != 1 {
			t.Errorf("beat %s got %d recovered notices, want exactly 1: its queued recovery was dropped for want of a slot", b.ID, got)
		}
	}
}

// sendsBeforeBudgetCut is how many sends one sweep starts when every send
// burns perSend of the budget: the first starts with the budget untouched,
// and each further one starts while the elapsed time is still within it (the
// cut happens on the check AFTER the budget is exceeded, never mid-send). It
// is derived rather than hardcoded so the expectations below follow
// sweepSendBudget if the constant is ever retuned.
func sendsBeforeBudgetCut(perSend time.Duration) int {
	return int(sweepSendBudget/perSend) + 1
}

// slowSends makes every missing send burn perSend of the sweep's budget, the
// stand-in for a webhook that answers slowly or rate-limits. Set it before
// starting any Run loop: the hook is read from the sender goroutine.
func slowSends(n *fakeNotifier, clock *fakeClock, perSend time.Duration) {
	n.onMissing = func() { clock.Advance(perSend) }
}

func TestSweepStopsAtItsSendBudgetAndDefersTheRest(t *testing.T) {
	// Serial: asserts deltas on the package-global notification counters.
	//
	// When the heartbeat fan-out dies, every beat crosses its deadline in one
	// sweep, and the sweep must stop once its budget is spent rather than hold
	// Run's select through a rate-limited webhook. The beats it never reached stay
	// untouched: not failed, not dropped and not alerted, since nothing was
	// attempted for them.
	const (
		total    = 12
		perSend  = 2 * time.Second
		deadline = 10 * time.Minute
	)
	beats := budgetProbeBeats("budget-cut-probe", total, deadline)
	clock := newFakeClock()
	n := &fakeNotifier{}
	w := mustNew(t, beats, n, time.Hour, clock.Now, clock.Now())

	wantSent := sendsBeforeBudgetCut(perSend)
	if wantSent >= total {
		t.Fatalf("test precondition: %d sends fit in the %s budget at %s each, want fewer than the %d due beats",
			wantSent, sweepSendBudget, perSend, total)
	}

	// One sweep with every beat overdue: the boot-armed clock arms them all
	// from construction, so a single advance puts every beat past its
	// deadline at once -- the delivery storm this budget exists for.
	clock.Advance(deadline + time.Minute)
	slowSends(n, clock, perSend)

	sentBefore := counterValue(t, "knell_notifications_sent_total", "missing")
	failedBefore := counterValue(t, "knell_notifications_failed_total", "missing")
	droppedBefore := counterValue(t, "knell_notifications_dropped_total", "missing")
	outagesBefore := make(map[string]float64, len(beats))
	for _, b := range beats {
		outagesBefore[b.ID] = beatCounterValue(t, "knell_beat_outages_total", b.ID)
	}

	w.sweep(t.Context())

	got := n.snapshot()
	if len(got) != wantSent {
		t.Fatalf("notices in the budget-limited sweep = %d (%v), want %d: the sweep must stop starting sends once its %s budget is spent",
			len(got), got, wantSent, sweepSendBudget)
	}
	notified := make(map[string]bool, len(got))
	for i, c := range got {
		if c.kind != "missing" {
			t.Errorf("calls[%d] = %+v, want a missing notice", i, c)
		}
		notified[c.id] = true
	}
	if len(notified) != len(got) {
		t.Errorf("the sweep sent %d notices across only %d distinct beats: one notice per beat per sweep", len(got), len(notified))
	}

	// A beat the sweep never reached must be in exactly the state it was in
	// before the sweep: not alerted, and still holding the open record its
	// retry comes from. Which beats those are is deliberately not asserted --
	// Watcher stores beats in a map and promises no iteration order.
	for _, b := range beats {
		st := w.beats[b.ID]
		if notified[b.ID] {
			if !st.alerted {
				t.Errorf("beat %s was notified but is not marked alerted, so its outage would be announced twice", b.ID)
			}
			continue
		}
		if st.alerted {
			t.Errorf("beat %s was never reached by the sweep but is marked alerted: its outage would never be announced", b.ID)
		}
		if st.openMissing() == nil {
			t.Errorf("beat %s was never reached by the sweep but has no queued open record, so the next sweep has nothing to send", b.ID)
		}
	}

	if got, want := counterValue(t, "knell_notifications_sent_total", "missing"), sentBefore+float64(wantSent); got != want {
		t.Errorf("sent{missing} = %v, want %v (one per delivered notice: only the beats the sweep reached were delivered)", got, want)
	}
	if got := counterValue(t, "knell_notifications_failed_total", "missing"); got != failedBefore {
		t.Errorf("failed{missing} = %v after a budget-limited sweep, want unchanged %v (a beat the sweep never reached had no delivery attempt to fail)", got, failedBefore)
	}
	if got := counterValue(t, "knell_notifications_dropped_total", "missing"); got != droppedBefore {
		t.Errorf("dropped{missing} = %v after a budget-limited sweep, want unchanged %v (a deferred notice arrives on a later sweep, so nothing is lost for good)", got, droppedBefore)
	}
	// Detection is delivery-independent and happens in collectDue, before the
	// first send: every crossing counts as an outage whether or not this sweep
	// got as far as notifying it.
	for _, b := range beats {
		if got, want := beatCounterValue(t, "knell_beat_outages_total", b.ID), outagesBefore[b.ID]+1; got != want {
			t.Errorf("beat_outages_total{%s} = %v, want %v (a detected outage counts even when its notice is deferred)", b.ID, got, want)
		}
	}
}

func TestBudgetDeferredBeatsAreDeliveredOnALaterSweep(t *testing.T) {
	// Serial (no t.Parallel): asserts deltas on the package-global
	// notification counters, which the parallel tests also move.
	//
	// The whole premise of cutting a sweep short: the beats it did not reach
	// are DEFERRED, not lost. Nothing new retries them -- the existing
	// sweep-level retry does, because alerted flips only on a delivered send --
	// so if a cut beat could not be picked up later the budget would trade a
	// stalled sender for a swallowed outage, which is strictly worse.
	const (
		total    = 12
		perSend  = 2 * time.Second
		deadline = 10 * time.Minute
	)
	beats := budgetProbeBeats("budget-defer-probe", total, deadline)
	clock := newFakeClock()
	n := &fakeNotifier{}
	w := mustNew(t, beats, n, time.Hour, clock.Now, clock.Now())

	clock.Advance(deadline + time.Minute)
	slowSends(n, clock, perSend)

	sentBefore := counterValue(t, "knell_notifications_sent_total", "missing")
	failedBefore := counterValue(t, "knell_notifications_failed_total", "missing")
	droppedBefore := counterValue(t, "knell_notifications_dropped_total", "missing")

	// Keep sweeping at the same slow send rate: each sweep delivers another
	// budget's worth and defers the rest, so the storm drains over a handful
	// of ticks instead of one beat per tick.
	perBeat := make(map[string]int, total)
	sweeps := 0
	for len(perBeat) < total {
		if sweeps > total {
			t.Fatalf("still only %d of %d beats delivered after %d sweeps: deferred beats are not being retried", len(perBeat), total, sweeps)
		}
		w.sweep(t.Context())
		sweeps++
		perBeat = make(map[string]int, total)
		for _, c := range n.snapshot() {
			perBeat[c.id]++
		}
	}
	if sweeps < 2 {
		t.Fatalf("all %d beats were delivered in %d sweep(s): the budget never cut, so this test proves nothing about deferral", total, sweeps)
	}

	for _, b := range beats {
		if got := perBeat[b.ID]; got != 1 {
			t.Errorf("beat %s received %d notices across %d sweeps, want exactly 1 (one message per live outage)", b.ID, got, sweeps)
		}
		st := w.beats[b.ID]
		if !st.alerted {
			t.Errorf("beat %s is not marked alerted after its deferred notice was delivered", b.ID)
		}
		if len(st.pendingMissing) != 0 {
			t.Errorf("beat %s still holds %d queued record(s) after delivery, want 0", b.ID, len(st.pendingMissing))
		}
	}

	if got, want := counterValue(t, "knell_notifications_sent_total", "missing"), sentBefore+float64(total); got != want {
		t.Errorf("sent{missing} = %v after every deferred beat was delivered, want %v", got, want)
	}
	if got := counterValue(t, "knell_notifications_failed_total", "missing"); got != failedBefore {
		t.Errorf("failed{missing} = %v across the deferred sweeps, want unchanged %v (a deferral is not a failed delivery)", got, failedBefore)
	}
	if got := counterValue(t, "knell_notifications_dropped_total", "missing"); got != droppedBefore {
		t.Errorf("dropped{missing} = %v across the deferred sweeps, want unchanged %v (a deferral is not a permanent loss)", got, droppedBefore)
	}
}

// TestBudgetCutRotatesAttemptsAcrossContinuouslyDueBeats pins the sweep's fairness
// mechanism itself (byAttemptThenAge + markAttempted): with every send failing and
// spending more than the whole budget, each sweep attempts exactly one beat and every
// beat stays due, so the rotation must reach every beat before revisiting one. The
// budget tests above cannot catch a regression here: their sends succeed, so an
// attempted beat leaves the due set and any ordering eventually drains the storm.
func TestBudgetCutRotatesAttemptsAcrossContinuouslyDueBeats(t *testing.T) {
	t.Parallel()

	const total = 4
	beats := budgetProbeBeats("budget-rotation-probe", total, 10*time.Minute)
	clock := newFakeClock()
	n := &slowFailNotifier{clock: clock, perSend: sweepSendBudget + time.Second}
	w := mustNew(t, beats, n, time.Hour, clock.Now, clock.Now())
	clock.Advance(11 * time.Minute)

	for sweep := 1; sweep <= 2*total; sweep++ {
		w.sweep(t.Context())
		if got := len(n.attempts); got != sweep {
			t.Fatalf("attempts after sweep %d = %d, want %d (one send spends the whole budget)", sweep, got, sweep)
		}
	}
	perBeat := map[string]int{}
	for _, id := range n.attempts {
		perBeat[id]++
	}
	for _, b := range beats {
		if perBeat[b.ID] != 2 {
			t.Errorf("beat %s attempted %d times across %d sweeps, want exactly 2: least-recently-attempted rotation must reach every continuously-due beat before revisiting one", b.ID, perBeat[b.ID], 2*total)
		}
	}
	for i, id := range n.attempts[total:] {
		if id != n.attempts[i] {
			t.Errorf("second-rotation attempt %d = %s, want %s (the least-recently-attempted beat leads)", i, id, n.attempts[i])
		}
	}
}

// slowFailNotifier makes every missing send fail after burning perSend of the
// budget: the shape a wedged webhook leaves, which keeps every beat due. The
// shared fakeNotifier cannot express it — its fail check precedes the onMissing
// clock hook, so a failing send neither spends budget nor records the attempt.
type slowFailNotifier struct {
	clock    *fakeClock
	perSend  time.Duration
	attempts []string
}

func (n *slowFailNotifier) BeatMissing(_ context.Context, id string, _ Transition) error {
	n.attempts = append(n.attempts, id)
	n.clock.Advance(n.perSend)
	return errors.New("webhook stalled")
}

func (*slowFailNotifier) BeatRecovered(context.Context, string, Transition) error { return nil }

func (*slowFailNotifier) BeatOutageHistory(context.Context, string, []Outage) error { return nil }

func TestSweepStartsTheSendWhoseCheckLandsExactlyOnTheBudget(t *testing.T) {
	t.Parallel()

	// The budget is spent once the elapsed time is PAST it, so a check landing
	// exactly on it still starts one more send. Every other budget test uses a
	// per-send cost that steps over the boundary rather than onto it (three 2s
	// sends against a 5s budget), which is what leaves an off-by-one here
	// invisible: comparing for "reached" instead of "passed" satisfies all of
	// them while cutting one beat early on every storm sweep, delaying that
	// beat's notice by a whole tick.
	const (
		total    = 3
		deadline = 10 * time.Minute
	)
	wantSent := sendsBeforeBudgetCut(sweepSendBudget)
	if wantSent >= total {
		t.Fatalf("test precondition: %d sends fit in the %s budget at %s each, want fewer than the %d due beats",
			wantSent, sweepSendBudget, sweepSendBudget, total)
	}

	beats := budgetProbeBeats("budget-boundary-probe", total, deadline)
	clock := newFakeClock()
	n := &fakeNotifier{}
	w := mustNew(t, beats, n, time.Hour, clock.Now, clock.Now())

	clock.Advance(deadline + time.Minute)
	// Every send burns the WHOLE budget, so the check after the first one sees
	// an elapsed time exactly equal to it.
	slowSends(n, clock, sweepSendBudget)
	w.sweep(t.Context())

	if got := len(n.snapshot()); got != wantSent {
		t.Errorf("notices in the sweep = %d, want %d: the send whose check lands exactly on the %s budget must still start",
			got, wantSent, sweepSendBudget)
	}
}

// newStormWatcher builds the delivery-storm fixture both send-ordering tests
// need: one short-deadline beat (recoverID) alerted on its own BEFORE the
// storm, plus storm beats named from prefix that all cross their deadline
// together. An alerted beat yields no notice, so the recovering beat takes no
// part in the storm sweep and its recovery is the only thing competing with
// it. On return, snapshot()[0] is that beat's pre-storm missing notice and
// every later call belongs to the storm -- the offset
// stormNoticesBeforeRecovery skips.
func newStormWatcher(t *testing.T, prefix, recoverID string, storm int, stormWindow time.Duration) (*Watcher, *fakeClock, *fakeNotifier) {
	t.Helper()
	clock := newFakeClock()
	n := &fakeNotifier{}
	beats := append(
		[]Beat{{ID: recoverID, Deadline: time.Minute}},
		budgetProbeBeats(prefix, storm, stormWindow)...,
	)
	w := mustNew(t, beats, n, time.Hour, clock.Now, clock.Now())
	clock.Advance(2 * time.Minute)
	w.sweep(t.Context())
	if got := n.snapshot(); len(got) != 1 || got[0].kind != "missing" || got[0].id != recoverID {
		t.Fatalf("calls = %v, want one missing notice for %s before the storm", got, recoverID)
	}
	clock.Advance(stormWindow)
	return w, clock, n
}

// stormNoticesBeforeRecovery counts the storm notices delivered ahead of
// recoverID's recovered notice, skipping the pre-storm missing notice
// newStormWatcher leaves as calls[0]. found is false when the recovery never
// arrived at all.
func stormNoticesBeforeRecovery(n *fakeNotifier, recoverID string) (before int, found bool) {
	for _, c := range n.snapshot()[1:] {
		if c.kind == "recovered" && c.id == recoverID {
			return before, true
		}
		before++
	}
	return before, false
}

// TestHandleTickPrioritizesQueuedRecovery pins the drain-before-sweep order of
// Run's ticker arm on the helper it delegates to. Through Run it cannot be
// pinned: with both the ticker and a queued recovery ready, an unbiased select
// may take the recovery arm itself, so a build without the drain often passes.
// Called directly, the deleted drain fails every run.
func TestHandleTickPrioritizesQueuedRecovery(t *testing.T) {
	t.Parallel()

	const (
		storm       = 12
		perSend     = 2 * time.Second
		stormWindow = 10 * time.Minute
		recoverID   = "overrun-recovery-probe"
	)
	w, clock, n := newStormWatcher(t, "overrun-recovery-storm", recoverID, storm, stormWindow)

	// The state the ticker arm sees when a send overran the tick: the whole
	// storm's beat set is due AND a recovery is already sitting in the queue.
	if !recordedBeat(w, recoverID) {
		t.Fatalf("Beat(%s) = false, want the ping recorded so its recovery is queued", recoverID)
	}
	n.onMissing = func() { clock.Advance(perSend) } // spends the sweep budget

	w.handleTick(t.Context())

	stormsBefore, found := stormNoticesBeforeRecovery(n, recoverID)
	if !found {
		t.Fatalf("calls = %v, want the queued recovered notice delivered by the tick's own drain", n.snapshot())
	}
	if stormsBefore != 0 {
		t.Errorf("storm notices ahead of the recovery = %d, want 0: the ticker arm must drain the queued recovery BEFORE the sweep it consumed that tick for",
			stormsBefore)
	}
}

func TestHandleTickSkipsTheSweepOnAnAlreadyCancelledContext(t *testing.T) {
	t.Parallel()

	// The ticker arm drains a queued recovery before sweeping, and that
	// recovery's send is where shutdown is observed, so the context can already
	// be cancelled by the time the sweep would start. It must not start one: a
	// sweep on a dead context detects crossings, counts their outages and marks
	// beats alerted for notices it abandons in the same breath -- and an
	// alerted beat announces nothing after the restart until it crosses its
	// deadline again. Every other handleTick and Run test passes a live
	// context, and the skipped branch has no statement of its own.
	const id = "tick-cancelled-probe"
	w, clock, n := newTestWatcher(t, Beat{ID: id, Deadline: 10 * time.Minute})
	clock.Advance(11 * time.Minute)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	w.handleTick(ctx)

	if got := n.snapshot(); len(got) != 0 {
		t.Errorf("calls = %v, want none: a tick on a cancelled context must not start a sweep", got)
	}
	st := w.beats[id]
	if st.openMissing() != nil {
		t.Error("the cancelled tick queued a missing record, so its sweep ran")
	}
	if st.alerted {
		t.Error("the cancelled tick marked the beat alerted, so its outage would go unannounced after the restart")
	}
}

// TestByAttemptThenAgeOrdersAttemptThenAgeThenHistory pins the sweep's whole
// fairness ordering as a table over the comparison function itself: the
// least-recently-attempted beat leads, the oldest outage breaks an attempt
// tie, and a past-tense notice leads a live one only when both keys tie.
func TestByAttemptThenAgeOrdersAttemptThenAgeThenHistory(t *testing.T) {
	t.Parallel()

	base := time.Date(2026, 7, 23, 12, 0, 0, 0, time.UTC)
	live := func(started, attempted time.Time) dueNotice {
		return dueNotice{
			started:     started,
			lastAttempt: attempted,
			live:        &overdueBeat{id: "live", silence: Transition{Started: started, Observed: started.Add(time.Hour)}},
		}
	}
	history := func(started, attempted time.Time) dueNotice {
		return dueNotice{
			started:     started,
			lastAttempt: attempted,
			history: &beatOutages{id: "past", outages: []Outage{
				{Started: started, Recovered: started.Add(time.Minute)},
			}},
		}
	}

	cases := map[string]struct {
		a, b dueNotice
		want int
	}{
		"never-attempted leads whatever the outage ages say": {
			a:    live(base, time.Time{}),
			b:    live(base.Add(-time.Hour), base),
			want: -1,
		},
		"the beat that took the later turn sorts behind": {
			a:    live(base, base.Add(time.Second)),
			b:    live(base, base),
			want: 1,
		},
		"the older outage leads among equal attempt stamps": {
			a:    live(base.Add(-time.Hour), base),
			b:    live(base, base),
			want: -1,
		},
		"the newer outage sorts behind among equal attempt stamps": {
			a:    live(base, base),
			b:    live(base.Add(-time.Hour), base),
			want: 1,
		},
		"history leads a live notice on a full key tie": {
			a:    history(base, base),
			b:    live(base, base),
			want: -1,
		},
		"a live notice yields to history on the same tie": {
			a:    live(base, base),
			b:    history(base, base),
			want: 1,
		},
		"a full tie between two live notices is stable": {
			a:    live(base, base),
			b:    live(base, base),
			want: 0,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			if got := byAttemptThenAge(tc.a, tc.b); got != tc.want {
				t.Errorf("byAttemptThenAge(a, b) = %d, want %d", got, tc.want)
			}
		})
	}
}

// TestObservationDetectsACrossingWhileTheSenderIsParked pins the property the
// observation ticker exists for: the sender sits inside a Discord post for tens of
// seconds, so a beat crossing its deadline during that post must be detected, counted
// and queued by the observation loop, not left waiting for the post. Detection is
// local and must not be reachable only through the remote call it reports on.
func TestObservationDetectsACrossingWhileTheSenderIsParked(t *testing.T) {
	// Serial (no t.Parallel): asserts a delta on the package-global outage
	// counter, which the parallel tests also move.
	const (
		sender   = "parked-sender-probe"
		observed = "parked-observed-probe"
	)
	w, clock, n := newTestWatcher(t,
		Beat{ID: sender, Deadline: 10 * time.Minute},
		Beat{ID: observed, Deadline: 30 * time.Minute},
	)
	w.Beat(sender)
	w.Beat(observed)

	// The interleave, from inside the in-flight send: the second beat's
	// deadline passes and the observation ticker fires while the sweep is
	// still parked in the first beat's notification.
	var (
		outagesDuringSend float64
		freshDuringSend   string
		queuedDuringSend  int
	)
	n.onMissing = func() {
		clock.Advance(21 * time.Minute)
		w.observeBeats()
		outagesDuringSend = beatCounterValue(t, "knell_beat_outages_total", observed)
		freshDuringSend = labeledValue(t, "knell_beat_fresh", "beat", observed)
		w.mu.Lock()
		queuedDuringSend = len(w.beats[observed].pendingMissing)
		w.mu.Unlock()
	}
	outagesBefore := beatCounterValue(t, "knell_beat_outages_total", observed)
	clock.Advance(11 * time.Minute)
	w.sweep(t.Context())
	n.onMissing = nil

	if got, want := outagesDuringSend, outagesBefore+1; got != want {
		t.Errorf("beat_outages_total{%s} = %v while the sender was parked, want %v: the crossing was not counted until the post returned", observed, got, want)
	}
	if freshDuringSend != "0" {
		t.Errorf("beat_fresh{%s} = %s while the sender was parked, want 0: the quorum gauge stalls behind the webhook", observed, freshDuringSend)
	}
	if queuedDuringSend != 1 {
		t.Errorf("queued records for %s while the sender was parked = %d, want 1: the crossing was not recorded, so its notice waits on the parked send", observed, queuedDuringSend)
	}
}
