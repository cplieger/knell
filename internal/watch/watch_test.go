package watch

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cplieger/go/health/v2"
	"go.escarcelle.dev/tocsin/internal/obs"
	"go.escarcelle.dev/tocsin/internal/state"
)

var errDown = errors.New("discord down")

func refuse(kinds ...obs.Kind) func(sent) error {
	return func(s sent) error {
		if len(kinds) == 0 || slices.Contains(kinds, s.kind) {
			return errDown
		}
		return nil
	}
}

func TestABeatIsToldMissingOnceAndBackOnce(t *testing.T) {
	w, clock, n := newTestWatcher(t, Beat{ID: "a", Deadline: deadline}, Beat{ID: "b", Deadline: time.Hour})
	clock.Advance(5 * time.Minute)
	if got := w.Beat("a"); got != BeatRecorded {
		t.Fatalf("Beat(a) = %v, want BeatRecorded", got)
	}

	// The deadline itself is still on time.
	clock.Advance(deadline)
	_ = w.senders[0].sendDue(t.Context())
	n.expect(t)

	clock.Advance(time.Second)
	_ = w.senders[0].sendDue(t.Context())
	n.expect(t, "missing a 10m1s")
	clock.Advance(20 * time.Minute)
	_ = w.senders[0].sendDue(t.Context())
	n.expect(t)

	w.Beat("a")
	_ = w.senders[0].sendDue(t.Context())
	n.expect(t, "recovered a 30m1s")
	_ = w.senders[0].sendDue(t.Context())
	n.expect(t)

	clock.Advance(deadline + time.Minute)
	_ = w.senders[0].sendDue(t.Context())
	n.expect(t, "missing a 11m0s")
}

func TestTheFirstDeadlineCountsFromTheStartOfTheProcess(t *testing.T) {
	clock, n := newFakeClock(), &fakeNotifier{}
	start := clock.Now()
	clock.Advance(deadline + time.Second)
	w, err := New([]Beat{{ID: "slow-start", Deadline: deadline}}, one(n), quietLoops(t), Cadence{Tick: time.Hour, SendBudget: time.Hour}, clock.Now, start, Memory{})
	if err != nil {
		t.Fatal(err)
	}
	if got := series(t, `tocsin_beat_fresh{beat="slow-start"}`); got != 0 {
		t.Errorf("beat_fresh after a start slower than the deadline = %v, want 0", got)
	}
	_ = w.senders[0].sendDue(t.Context())
	n.expect(t, "missing slow-start 10m1s")
}

func TestAMissingNoticeIsTriedAgainUntilItArrives(t *testing.T) {
	w, clock, n := newTestWatcher(t, Beat{ID: "a", Deadline: deadline})
	n.setAnswer(refuse())
	clock.Advance(11 * time.Minute)
	if err := w.senders[0].sendDue(t.Context()); !errors.Is(err, errDown) {
		t.Fatalf("sendDue = %v, want the notifier's error, which is what makes the sender wait", err)
	}
	n.expect(t, "missing a 11m0s")

	clock.Advance(time.Minute)
	n.setAnswer(nil)
	_ = w.senders[0].sendDue(t.Context())
	n.expect(t, "missing a 12m0s")
}

func TestABackNoticeIsTriedAgainUntilItArrives(t *testing.T) {
	w, clock, n := newTestWatcher(t, Beat{ID: "a", Deadline: deadline})
	clock.Advance(11 * time.Minute)
	_ = w.senders[0].sendDue(t.Context())
	w.Beat("a")
	n.setAnswer(refuse())
	n.told()
	_ = w.senders[0].sendDue(t.Context())
	clock.Advance(time.Minute)
	n.setAnswer(nil)
	_ = w.senders[0].sendDue(t.Context())
	n.expect(t, "recovered a 11m0s", "recovered a 11m0s")
}

func TestAnEndedOutageSaysWhatWasToldOfIt(t *testing.T) {
	w, clock, n := newTestWatcher(t, Beat{ID: "a", Deadline: deadline})
	// Nobody looked while it lasted.
	clock.Advance(11 * time.Minute)
	w.Beat("a")
	_ = w.senders[0].sendDue(t.Context())
	n.expect(t, "history a 11m0s/no")

	// Its notice was refused.
	n.setAnswer(refuse())
	clock.Advance(12 * time.Minute)
	_ = w.senders[0].sendDue(t.Context())
	w.Beat("a")
	n.setAnswer(nil)
	n.told()
	_ = w.senders[0].sendDue(t.Context())
	n.expect(t, "history a 12m0s/perhaps")
}

func TestSeveralEndedOutagesAreOneNotice(t *testing.T) {
	w, clock, n := newTestWatcher(t, Beat{ID: "a", Deadline: deadline})
	n.setAnswer(refuse())
	for i := range 3 {
		clock.Advance(deadline + time.Duration(i+1)*time.Minute)
		w.Beat("a")
	}
	_ = w.senders[0].sendDue(t.Context())
	n.expect(t, "history a 11m0s/no 12m0s/no 13m0s/no")
	n.setAnswer(nil)
	_ = w.senders[0].sendDue(t.Context())
	n.expect(t, "history a 11m0s/perhaps 12m0s/perhaps 13m0s/perhaps")
	_ = w.senders[0].sendDue(t.Context())
	n.expect(t)
}

// Eight old outages wait and the channel refuses every notice of them. A new
// outage is told all the same.
func TestOldNoticesNeverHoldUpANewOutage(t *testing.T) {
	w, clock, n := newTestWatcher(t, Beat{ID: "a", Deadline: deadline})
	n.setAnswer(refuse())
	for range state.MaxEnded {
		clock.Advance(deadline + time.Minute)
		w.Beat("a")
		_ = w.senders[0].sendDue(t.Context())
	}
	n.setAnswer(refuse(obs.KindHistory, obs.KindRecovered))
	n.told()
	clock.Advance(deadline + 5*time.Minute)
	_ = w.senders[0].sendDue(t.Context())
	if got := n.told(); len(got) == 0 || got[0] != "missing a 15m0s" {
		t.Errorf("first notice of a new outage behind eight refused ones: %q, want the new one first", got)
	}
}

// "It is back" for an old outage would be false while a new one runs.
func TestABackNoticeTurnsIntoHistoryWhenTheBeatIsMissingAgain(t *testing.T) {
	w, clock, n := newTestWatcher(t, Beat{ID: "a", Deadline: deadline})
	clock.Advance(11 * time.Minute)
	_ = w.senders[0].sendDue(t.Context())
	n.setAnswer(refuse(obs.KindRecovered))
	w.Beat("a")
	_ = w.senders[0].sendDue(t.Context())
	n.told()
	clock.Advance(12 * time.Minute)
	_ = w.senders[0].sendDue(t.Context())
	n.expect(t, "missing a 12m0s", "history a 11m0s/yes")
}

// The notice of one beat takes its time, and the next beat pings meanwhile.
func TestABeatThatPingsWhileAnotherIsToldIsNotCalledMissing(t *testing.T) {
	w, clock, n := newTestWatcher(t, Beat{ID: "first", Deadline: deadline}, Beat{ID: "second", Deadline: 11 * time.Minute})
	clock.Advance(12 * time.Minute)
	n.setAnswer(func(s sent) error {
		if s.kind == obs.KindMissing {
			w.Beat(map[string]string{"first": "second", "second": "first"}[s.id])
		}
		return nil
	})
	_ = w.senders[0].sendDue(t.Context())
	missing := 0
	for _, line := range n.told() {
		if strings.HasPrefix(line, "missing") {
			missing++
		}
	}
	if missing != 1 {
		t.Errorf("missing notices = %d, want 1: the other beat had pinged before its turn", missing)
	}
}

func TestAPingDuringItsOwnMissingNoticeIsToldAsBack(t *testing.T) {
	w, clock, n := newTestWatcher(t, Beat{ID: "a", Deadline: deadline})
	clock.Advance(11 * time.Minute)
	n.setAnswer(func(s sent) error {
		if s.kind == obs.KindMissing {
			clock.Advance(time.Second)
			w.Beat("a")
		}
		return nil
	})
	_ = w.senders[0].sendDue(t.Context())
	n.expect(t, "missing a 11m0s", "recovered a 11m1s")
}

func TestTheBeatThatHasWaitedLongestGoesFirst(t *testing.T) {
	w, clock, n := newTestWatcher(t, Beat{ID: "old", Deadline: deadline}, Beat{ID: "new", Deadline: deadline})
	clock.Advance(time.Minute)
	w.Beat("new")
	clock.Advance(12 * time.Minute)
	n.setAnswer(refuse())
	_ = w.senders[0].sendDue(t.Context())
	n.expect(t, "missing old 13m0s")
	clock.Advance(time.Minute)
	_ = w.senders[0].sendDue(t.Context())
	n.expect(t, "missing new 13m0s")
	clock.Advance(time.Minute)
	_ = w.senders[0].sendDue(t.Context())
	n.expect(t, "missing old 15m0s")
}

func TestAMissingNoticeRepeatsWhileTheBeatStaysMissing(t *testing.T) {
	logs := captureText(t)
	w, clock, n := newTestWatcher(t, Beat{ID: "a", Deadline: deadline, Repeat: time.Hour})
	clock.Advance(11 * time.Minute)
	_ = w.senders[0].sendDue(t.Context())
	clock.Advance(time.Hour - time.Second)
	_ = w.senders[0].sendDue(t.Context())
	n.expect(t, "missing a 11m0s")
	clock.Advance(time.Second)
	n.setAnswer(refuse())
	_ = w.senders[0].sendDue(t.Context())
	n.setAnswer(func(sent) error { return context.Canceled })
	_ = w.senders[0].sendDue(t.Context())
	if got := logs.Text(); !strings.Contains(got, `msg="notice abandoned, shutting down" beat=a service=chat kind=missing reminder=true outages=1 silence=1h11m0s retryable=true`) {
		t.Errorf("log = %s\nwant an abandoned reminder that is no lost notice", got)
	}
	n.setAnswer(nil)
	clock.Advance(time.Minute)
	_ = w.senders[0].sendDue(t.Context())
	n.expect(t, "missing a 1h11m0s", "missing a 1h11m0s", "missing a 1h12m0s")
	clock.Advance(time.Hour - time.Second)
	_ = w.senders[0].sendDue(t.Context())
	n.expect(t)
	w.Beat("a")
	_ = w.senders[0].sendDue(t.Context())
	n.expect(t, "recovered a 2h11m59s")
}

// pingingLog pings a beat before it writes a line, as a job does while a log
// driver is stalled. A line written under the watcher's lock would never end here.
type pingingLog struct {
	slog.Handler
	ping func()
}

func (l pingingLog) Handle(ctx context.Context, r slog.Record) error {
	l.ping()
	return l.Handler.Handle(ctx, r)
}

func TestAFullListLosesTheNewestOutageAndSaysSo(t *testing.T) {
	logs := captureText(t)
	dropped, outages := moved(t, `tocsin_outage_records_dropped_total{beat="full-list",service="chat"}`), moved(t, `tocsin_beat_outages_total{beat="full-list"}`)
	w, clock, n := newTestWatcher(t, Beat{ID: "full-list", Deadline: deadline})
	n.setAnswer(refuse())
	for i := range state.MaxEnded + 1 {
		clock.Advance(deadline + time.Duration(i+1)*time.Minute)
		w.Beat("full-list")
	}
	if got := dropped(); got != 1 {
		t.Errorf("outage_records_dropped_total = %v, want 1", got)
	}
	if got := outages(); got != state.MaxEnded+1 {
		t.Errorf("beat_outages_total = %v, want %d: a lost outage still counts", got, state.MaxEnded+1)
	}
	if got := logs.Text(); strings.Contains(got, "dropped") {
		t.Errorf("the ping itself logged the loss, so a stalled log driver would hold it up: %s", got)
	}
	slog.SetDefault(slog.New(pingingLog{Handler: slog.Default().Handler(), ping: func() { w.Beat("full-list") }}))
	w.observeBeats()
	if got := logs.Text(); !strings.Contains(got, "the newest is dropped") ||
		!strings.Contains(got, "silence=19m0s since=2026-07-23T13:56:00.000Z recovered=2026-07-23T14:15:00.000Z retryable=false") {
		t.Errorf("log of a lost outage = %q, want the newest outage's silence, its two times and retryable=false", got)
	}
	clock.Advance(deadline + time.Minute)
	w.Beat("full-list")
	stopped, cancel := context.WithCancel(t.Context())
	cancel()
	if err := w.Run(stopped); err != nil {
		t.Errorf("Run = %v, want nil", err)
	}
	if got := strings.Count(logs.Text(), "the newest is dropped"); got != 2 {
		t.Errorf("%d lines of lost outages after a stop, want 2: the last one was lost right before it", got)
	}
	n.setAnswer(nil)
	n.told()
	_ = w.senders[0].sendDue(t.Context())
	n.expect(t, "history full-list 11m0s/no 12m0s/no 13m0s/no 14m0s/no 15m0s/no 16m0s/no 17m0s/no 18m0s/no")
}

func TestAPingAfterAdmissionClosedChangesNothing(t *testing.T) {
	w, clock, _ := newTestWatcher(t, Beat{ID: "closed", Deadline: deadline})
	clock.Advance(time.Minute)
	before, _ := w.snapshot()
	received := series(t, `tocsin_beats_received_total{beat="closed"}`)
	w.StopAccepting()
	w.StopAccepting()
	if got := w.Beat("closed"); got != BeatClosed {
		t.Errorf("Beat after StopAccepting = %v, want BeatClosed", got)
	}
	if after, _ := w.snapshot(); fmt.Sprint(after) != fmt.Sprint(before) {
		t.Errorf("a refused ping changed the state from %v to %v", before, after)
	}
	if got := series(t, `tocsin_beats_received_total{beat="closed"}`); got != received {
		t.Errorf("a refused ping counted as received")
	}
}

func TestTheFreshnessGaugeFollowsSilenceWithoutTheSender(t *testing.T) {
	outages := moved(t, `tocsin_beat_outages_total{beat="gauge"}`)
	w, clock, n := newTestWatcher(t, Beat{ID: "gauge", Deadline: deadline})
	clock.Advance(deadline)
	w.observeBeats()
	if got := series(t, `tocsin_beat_fresh{beat="gauge"}`); got != 1 {
		t.Errorf("beat_fresh at the deadline = %v, want 1", got)
	}
	clock.Advance(time.Second)
	w.observeBeats()
	w.observeBeats()
	if got := series(t, `tocsin_beat_fresh{beat="gauge"}`); got != 0 {
		t.Errorf("beat_fresh past the deadline = %v, want 0", got)
	}
	if got := outages(); got != 1 {
		t.Errorf("beat_outages_total = %v, want 1 for one outage seen twice", got)
	}
	w.Beat("gauge")
	if got := series(t, `tocsin_beat_fresh{beat="gauge"}`); got != 1 {
		t.Errorf("beat_fresh after a ping = %v, want 1", got)
	}
	if got, want := series(t, `tocsin_beat_last_seen_timestamp_seconds{beat="gauge"}`), float64(clock.Now().Unix()); got != want {
		t.Errorf("beat_last_seen = %v, want %v", got, want)
	}
	n.expect(t)
}

func TestAttemptsAreCountedAndLoggedByTheirOutcome(t *testing.T) {
	logs := captureText(t)
	w, clock, n := newTestWatcher(t, Beat{ID: "a", Deadline: deadline})
	for _, kind := range []string{"missing", "recovered"} {
		sentBefore := series(t, `tocsin_notifications_sent_total{kind="`+kind+`",service="chat"}`)
		failedBefore := series(t, `tocsin_notifications_failed_total{kind="`+kind+`",service="chat"}`)
		if kind == "missing" {
			clock.Advance(11 * time.Minute)
		} else {
			w.Beat("a")
		}
		n.setAnswer(refuse())
		_ = w.senders[0].sendDue(t.Context())
		n.setAnswer(func(sent) error { return fmt.Errorf("stopped: %w", context.Canceled) })
		_ = w.senders[0].sendDue(t.Context())
		n.setAnswer(nil)
		_ = w.senders[0].sendDue(t.Context())
		if got := series(t, `tocsin_notifications_failed_total{kind="`+kind+`",service="chat"}`) - failedBefore; got != 1 {
			t.Errorf("%s: failed moved by %v, want 1: a stop is no failed delivery", kind, got)
		}
		if got := series(t, `tocsin_notifications_sent_total{kind="`+kind+`",service="chat"}`) - sentBefore; got != 1 {
			t.Errorf("%s: sent moved by %v, want 1", kind, got)
		}
	}
	text := logs.Text()
	for _, want := range []string{
		`level=ERROR msg="notice failed, it will be tried again" beat=a service=chat kind=missing reminder=false outages=1 silence=11m0s error="discord down" retryable=true`,
		`level=INFO msg="notice abandoned, shutting down" beat=a service=chat kind=recovered reminder=false outages=1 silence=11m0s retryable=false`,
		`level=INFO msg="notice delivered" beat=a service=chat kind=recovered`,
	} {
		if !strings.Contains(text, want) {
			t.Errorf("log lacks %q in:\n%s", want, text)
		}
	}
}

func TestTheWaitAfterAFailureIsShortFirstAndTheChannelsOwnWhenItAsks(t *testing.T) {
	plain := errDown
	asking := fmt.Errorf("delivering: %w", askingError(42*time.Second))
	for _, c := range []struct {
		err                error
		failures, refusals int
		want               time.Duration
	}{
		{plain, 1, 0, 2 * time.Second},
		{plain, 2, 0, 4 * time.Second},
		{plain, 3, 0, DefaultTick},
		{plain, 100, 0, DefaultTick},
		{asking, 1, 0, 42 * time.Second},
		{asking, 100, 0, 42 * time.Second},
		{askingError(time.Hour), 1, 0, time.Minute},
		{askingError(0), 1, 0, 2 * time.Second},
		{errKey{}, 2, 2, 4 * time.Second},
		{errKey{}, 3, 3, 15 * time.Second},
		{errKey{}, 5, 5, time.Minute},
		{errKey{}, 7, 7, 4 * time.Minute},
		{errKey{}, 8, 8, 5 * time.Minute},
		{errKey{}, 10_000, 10_000, 5 * time.Minute},
		{errKey{}, 10_000, 1, DefaultTick},
	} {
		if got := retryDelay(c.err, c.failures, c.refusals); got != c.want {
			t.Errorf("retryDelay(%v, %d, %d) = %s, want %s", c.err, c.failures, c.refusals, got, c.want)
		}
	}
}

// errKey is a service's no to the key.
type errKey struct{}

func (errKey) Error() string    { return "forbidden" }
func (errKey) KeyRefused() bool { return true }

type askingError time.Duration

func (askingError) Error() string               { return "slow down" }
func (e askingError) RetryAfter() time.Duration { return time.Duration(e) }

// run starts w.Run and returns its stop, which waits for the end.
func run(t *testing.T, w *Watcher) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	return func() {
		t.Helper()
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run = %v, want nil", err)
		}
	}
}

func TestRunTellsOnItsTickAndAtOnceWhenABeatComesBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := &fakeNotifier{}
		w := mustNew(t, []Beat{{ID: "a", Deadline: time.Minute}}, n, DefaultTick, time.Now, Memory{})
		stop := run(t, w)
		time.Sleep(time.Minute + DefaultTick + time.Second)
		n.expect(t, "missing a 1m15s")
		w.Beat("a")
		synctest.Wait()
		n.expect(t, "recovered a 1m16s")
		stop()
		if err := w.Run(t.Context()); !errors.Is(err, errRunTwice) {
			t.Errorf("a second Run = %v, want errRunTwice", err)
		}
	})
}

func TestRunWaitsAsLongAsTheChannelAsks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := &fakeNotifier{}
		n.setAnswer(func(sent) error { return askingError(50 * time.Second) })
		w := mustNew(t, []Beat{{ID: "a", Deadline: time.Minute}, {ID: "b", Deadline: time.Minute}}, n, DefaultTick, time.Now, Memory{})
		stop := run(t, w)
		time.Sleep(time.Minute + DefaultTick + time.Second)
		if got := n.told(); len(got) != 1 {
			t.Errorf("attempts = %q, want one, then the wait the channel asked for", got)
		}
		time.Sleep(48 * time.Second)
		n.expect(t)
		time.Sleep(2 * time.Second)
		if got := n.told(); len(got) != 1 {
			t.Errorf("attempts after the wait = %q, want one", got)
		}
		stop()
	})
}

// One notice that arrives shows that the key is good, also when the next one of
// the same round is refused.
func TestADeliveredNoticeEndsTheLongWaits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var at []time.Time
		n := &fakeNotifier{}
		n.setAnswer(func(sent) error {
			at = append(at, time.Now())
			if len(at) == 5 {
				return nil
			}
			return errKey{}
		})
		w := mustNew(t, []Beat{{ID: "a", Deadline: time.Minute}, {ID: "b", Deadline: time.Minute}}, n, DefaultTick, time.Now, Memory{})
		stop := run(t, w)
		time.Sleep(5 * time.Minute)
		stop()
		var waits []time.Duration
		for i := 1; i < min(len(at), 8); i++ {
			waits = append(waits, at[i].Sub(at[i-1]))
		}
		want := []time.Duration{2 * time.Second, 4 * time.Second, 15 * time.Second, 30 * time.Second, 0, 2 * time.Second, 4 * time.Second}
		if !slices.Equal(waits, want) {
			t.Errorf("waits between the attempts = %v, want %v", waits, want)
		}
	})
}

// A webhook that hangs parks the sender. Deadlines are still seen.
func TestObservationGoesOnWhileASendHangs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := &fakeNotifier{}
		release := make(chan struct{})
		outages := moved(t, `tocsin_beat_outages_total{beat="parked-2"}`)
		n.setAnswer(func(sent) error { <-release; return nil })
		w := mustNew(t, []Beat{{ID: "parked-1", Deadline: time.Minute}, {ID: "parked-2", Deadline: 5 * time.Minute}}, n, DefaultTick, time.Now, Memory{})
		stop := run(t, w)
		time.Sleep(6 * time.Minute)
		if got := series(t, `tocsin_beat_fresh{beat="parked-2"}`); got != 0 {
			t.Errorf("beat_fresh of an overdue beat behind a hanging send = %v, want 0", got)
		}
		if got := outages(); got != 1 {
			t.Errorf("beat_outages_total behind a hanging send = %v, want 1", got)
		}
		close(release)
		stop()
	})
}

func TestTheSendersLeaseHoldsThroughOneSlowDeliveryAfterAnother(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const budget = 10 * time.Second
		loops := quietLoops(t)
		n := &fakeNotifier{}
		var beats []Beat
		for i := range 20 {
			beats = append(beats, Beat{ID: fmt.Sprintf("slow-%d", i), Deadline: time.Minute})
		}
		w, err := New(beats, one(n), loops, Cadence{Tick: DefaultTick, SendBudget: budget}, time.Now, time.Now(), Memory{})
		if err != nil {
			t.Fatal(err)
		}
		n.setAnswer(func(sent) error {
			time.Sleep(budget)
			if !w.Pulses().Send[0].Healthy() {
				t.Error("the sender's lease ran out within the budget of one delivery")
			}
			return nil
		})
		stop := run(t, w)
		time.Sleep(5 * time.Minute)
		if got := len(n.told()); got != len(beats) {
			t.Errorf("notices = %d, want %d", got, len(beats))
		}
		stop()
	})
}

func TestNewRefusesLoopsItCannotRegisterBeforePublishing(t *testing.T) {
	loops := quietLoops(t)
	if _, err := loops.AddAll(health.LoopSpec{ID: "notice_sender_chat", Lease: health.Lease{Interval: time.Hour, Cycles: 3}}); err != nil {
		t.Fatal(err)
	}
	clock := newFakeClock()
	if _, err := New([]Beat{{ID: "unpublished", Deadline: deadline}}, one(&fakeNotifier{}), loops, Cadence{Tick: time.Hour, SendBudget: time.Hour}, clock.Now, clock.Now(), Memory{}); err == nil {
		t.Fatal("New took a loop id that is already registered")
	}
	if beatFreshSeries("unpublished") {
		t.Error("a refused New published its beat")
	}
}

func TestAStopWithoutAMemoryNamesWhatIsLost(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := captureText(t)
		n := &fakeNotifier{}
		n.setAnswer(func(s sent) error {
			if s.id == "lost" {
				return errDown
			}
			return nil
		})
		w := mustNew(t, []Beat{{ID: "lost", Deadline: time.Minute}, {ID: "told", Deadline: time.Minute}, {ID: "fine", Deadline: time.Hour}}, n, DefaultTick, time.Now, Memory{})
		stop := run(t, w)
		time.Sleep(3 * time.Minute)
		w.Beat("lost")
		time.Sleep(time.Second)
		stop()
		text := logs.Text()
		if !strings.Contains(text, `msg="watch loop stopped" owed_outages=2 stored=false`) ||
			!strings.Contains(text, `the end of these outages will never be told" beat=lost service=chat outages=1 retryable=false`) ||
			!strings.Contains(text, "beat=told service=chat outages=1") || strings.Contains(text, "beat=fine") {
			t.Errorf("log of the stop:\n%s", text)
		}
	})
}

// Two services: one that refuses everything and one that works. Neither the
// notices nor the count of outages of the second may depend on the first.
func TestAServiceThatFailsHoldsUpNoOther(t *testing.T) {
	clock, down, up := newFakeClock(), &fakeNotifier{}, &fakeNotifier{}
	down.setAnswer(func(sent) error { return errDown })
	w, err := New([]Beat{{ID: "two", Deadline: deadline}}, []Service{{Name: "down", Notifier: down}, {Name: "up", Notifier: up}},
		quietLoops(t), Cadence{Tick: time.Hour, SendBudget: time.Hour}, clock.Now, clock.Now(), Memory{})
	if err != nil {
		t.Fatal(err)
	}
	outages := moved(t, `tocsin_beat_outages_total{beat="two"}`)
	sendAll := func() {
		for _, s := range w.senders {
			_ = s.sendDue(t.Context())
		}
	}

	clock.Advance(deadline + time.Minute)
	sendAll()
	down.expect(t, "missing two 11m0s")
	up.expect(t, "missing two 11m0s")

	w.Beat("two")
	sendAll()
	down.expect(t, "history two 11m0s/perhaps")
	up.expect(t, "recovered two 11m0s")

	down.setAnswer(nil)
	sendAll()
	down.expect(t, "history two 11m0s/perhaps")
	up.expect(t)
	if got := outages(); got != 1 {
		t.Errorf("beat_outages_total moved by %v, want 1: two services are told of one outage", got)
	}
}

// One notice that is refused each time stands in the wait, whatever else gets
// through.
func TestTheOldestWaitIsThatOfTheNoticeThatNeverArrives(t *testing.T) {
	const wait = `tocsin_notifications_oldest_wait_seconds{service="chat"}`
	w, clock, n := newTestWatcher(t, Beat{ID: "refused", Deadline: deadline}, Beat{ID: "taken", Deadline: deadline})
	n.setAnswer(func(s sent) error {
		if s.id == "refused" {
			return errDown
		}
		return nil
	})
	round := func() {
		for range 3 {
			_ = w.senders[0].sendDue(t.Context())
		}
		w.observeBeats()
	}
	round()
	if got := series(t, wait); got != 0 {
		t.Errorf("wait = %v with nothing to tell, want 0", got)
	}
	clock.Advance(deadline + time.Minute)
	round()
	for i := range 4 {
		if got, want := series(t, wait), float64(60*(i+1)); got != want {
			t.Errorf("wait = %v, want the %v seconds since the deadline", got, want)
		}
		clock.Advance(time.Minute)
		w.Beat("taken") // its notice arrives, and hides no other
		round()
	}
	w.Beat("refused")
	clock.Advance(3 * time.Minute)
	round()
	if got := series(t, wait); got != 180 {
		t.Errorf("wait = %v, want the 180 seconds since the outage ended", got)
	}
	n.setAnswer(nil)
	round()
	if got := series(t, wait); got != 0 {
		t.Errorf("wait = %v after everything arrived, want 0", got)
	}
}

// A service that does not answer holds its own sender for the whole time limit.
// The other one is told meanwhile.
func TestAServiceThatHangsHoldsUpNoOther(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stuck, up := &fakeNotifier{}, &fakeNotifier{}
		answer := make(chan struct{})
		stuck.setAnswer(func(sent) error { <-answer; return errDown })
		w, err := New([]Beat{{ID: "hang", Deadline: time.Minute}}, []Service{{Name: "stuck", Notifier: stuck}, {Name: "up", Notifier: up}},
			quietLoops(t), Cadence{Tick: DefaultTick, SendBudget: DefaultTick}, time.Now, time.Now(), Memory{})
		if err != nil {
			t.Fatal(err)
		}
		stop := run(t, w)
		time.Sleep(time.Minute + 2*DefaultTick)
		w.Beat("hang")
		time.Sleep(time.Second)
		if got := up.told(); len(got) != 2 {
			t.Errorf("the service that works was told %q, want missing and recovered", got)
		}
		if got := stuck.told(); len(got) != 1 {
			t.Errorf("the service that hangs was asked %q, want one attempt", got)
		}
		close(answer)
		stop()
	})
}
