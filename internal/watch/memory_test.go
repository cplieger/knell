package watch

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cplieger/go/health/v2/healthtest"
	"go.escarcelle.dev/tocsin/internal/obs"
	"go.escarcelle.dev/tocsin/internal/state"
)

// disk is a state file in memory. A test kills tocsin by building the next one
// from what stands on it.
type disk struct {
	err   error
	beats map[string]state.Beat
	slow  chan struct{}
	// before runs at the start of each save.
	before func(beats map[string]state.Beat)
	saves  int
	mu     sync.Mutex
}

func (d *disk) save(beats map[string]state.Beat, _ time.Time) error {
	if d.slow != nil {
		<-d.slow
	}
	if d.before != nil {
		d.before(beats)
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.err != nil {
		return d.err
	}
	d.beats = beats
	d.saves++
	return nil
}

func (d *disk) content() map[string]state.Beat {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.beats
}

func (d *disk) count() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.saves
}

func (d *disk) setErr(err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.err = err
}

// chat is the record of the one service these tests have.
func chat(owed state.Owed) map[string]state.Owed { return map[string]state.Owed{"chat": owed} }

func (d *disk) memory() Memory {
	return Memory{Restored: d.content(), Save: d.save}
}

// tocsin runs a watcher for beats on d until its stop.
func (d *disk) tocsin(t *testing.T, n Notifier, beats ...Beat) (*Watcher, func()) {
	t.Helper()
	w := mustNew(t, beats, n, DefaultTick, time.Now, d.memory())
	return w, run(t, w)
}

const day = 24 * time.Hour

func TestAWeeklyJobIsToldThoughTocsinStartsEveryDay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, n := &disk{}, &fakeNotifier{}
		weekly := Beat{ID: "weekly", Deadline: 7 * day}
		w, stop := d.tocsin(t, n, weekly)
		w.Beat("weekly")
		began := time.Now()
		for range 7 {
			time.Sleep(day - time.Hour)
			stop()
			n.expect(t)
			// An hour without tocsin is no silence of the job.
			time.Sleep(time.Hour)
			_, stop = d.tocsin(t, n, weekly)
		}
		time.Sleep(day)
		stop()
		if len(n.calls) != 1 || n.calls[0].kind != obs.KindMissing {
			t.Fatalf("notices = %q, want one that the job is missing", n.told())
		}
		o := n.calls[0].outages[0]
		if o.Silence < 7*day || o.Silence > 7*day+time.Minute {
			t.Errorf("silence in the notice = %s, want 7 days", o.Silence)
		}
		if !o.Started.Equal(began) || !o.Restarted {
			t.Errorf("started %s restarted %t, want the date of the ping %s and true", o.Started, o.Restarted, began)
		}
	})
}

func TestABeatThatNeverPingedIsRememberedToo(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, n := &disk{}, &fakeNotifier{}
		for range 4 {
			_, stop := d.tocsin(t, n, Beat{ID: "never", Deadline: 30 * time.Minute})
			time.Sleep(10 * time.Minute)
			stop()
		}
		n.expect(t, "missing never 30m15s")
	})
}

func TestBackIsToldAfterARestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, n := &disk{}, &fakeNotifier{}
		job := Beat{ID: "job", Deadline: 20 * time.Minute}
		_, stop := d.tocsin(t, n, job)
		time.Sleep(30 * time.Minute)
		stop()
		n.expect(t, "missing job 20m15s")
		time.Sleep(5 * time.Minute)

		w, stop := d.tocsin(t, n, job)
		time.Sleep(time.Minute)
		n.expect(t)
		w.Beat("job")
		time.Sleep(time.Second)
		n.expect(t, "recovered job 31m0s")
		stop()
	})
}

// tocsin is killed while the notice is on its way, at each point the file can
// show. The outage is told at worst twice and never not at all.
func TestAKillAroundANoticeLosesNothing(t *testing.T) {
	job := Beat{ID: "job", Deadline: 20 * time.Minute}
	for _, c := range []struct {
		name string
		told state.Told
		want []string
	}{
		{"before the note", state.ToldNo, []string{"missing job 21m0s"}},
		{"after the note", state.ToldPerhaps, []string{"missing job 21m0s"}},
		{"after the answer", state.ToldYes, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now().Add(-time.Hour)
				d := &disk{beats: map[string]state.Beat{"job": {
					LastSeen: start, Silence: 21 * time.Minute,
					Services: chat(state.Owed{Running: &c.told}),
				}}}
				n := &fakeNotifier{}
				w, stop := d.tocsin(t, n, job)
				time.Sleep(DefaultTick + time.Second)
				got := n.told()
				if len(got) != len(c.want) || len(got) == 1 && !strings.HasPrefix(got[0], "missing job 21m15s") {
					t.Errorf("notices after the restart = %q, want %q", got, c.want)
				}
				w.Beat("job")
				time.Sleep(time.Second)
				if got := n.told(); len(got) != 1 || !strings.HasPrefix(got[0], "recovered job 21m16s") {
					t.Errorf("notices after the ping = %q, want it back", got)
				}
				stop()
			})
		})
	}
}

func TestTheNoteStandsInTheFileBeforeTheNoticeGoesOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, n := &disk{}, &fakeNotifier{}
		atSend := make(chan state.Told, 1)
		n.setAnswer(func(sent) error {
			told := state.ToldNo
			if r := d.content()["job"].Services["chat"].Running; r != nil {
				told = *r
			}
			atSend <- told
			return nil
		})
		_, stop := d.tocsin(t, n, Beat{ID: "job", Deadline: time.Minute})
		time.Sleep(2 * time.Minute)
		if told := <-atSend; told != state.ToldPerhaps {
			t.Errorf("the file said told=%s while the notice was sent, want perhaps", told)
		}
		if got := d.content()["job"].Services["chat"].Running; got == nil || *got != state.ToldYes {
			t.Errorf("the file after the answer: %v, want yes", got)
		}
		stop()
	})
}

func TestTheTimeWithoutTocsinIsNoSilence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, n := &disk{}, &fakeNotifier{}
		job := Beat{ID: "job", Deadline: 20 * time.Minute}
		w, stop := d.tocsin(t, n, job)
		w.Beat("job")
		time.Sleep(10 * time.Minute)
		stop()
		time.Sleep(2 * time.Hour)
		w, stop = d.tocsin(t, n, job)
		time.Sleep(5 * time.Minute)
		w.Beat("job")
		time.Sleep(time.Minute)
		n.expect(t)
		stop()
	})
}

// The computer starts with a date three days ahead, or behind, of the stored one.
func TestAWrongDateMakesNoBeatLate(t *testing.T) {
	for _, off := range []time.Duration{3 * day, -3 * day} {
		synctest.Test(t, func(t *testing.T) {
			seen := time.Now().Add(off)
			d := &disk{beats: map[string]state.Beat{
				"quiet": {LastSeen: seen, Silence: time.Minute},
				"told": {
					LastSeen: seen, Silence: time.Hour,
					Services: chat(state.Owed{Running: new(state.ToldYes), RemindIn: 30 * time.Minute}),
				},
			}}
			n := &fakeNotifier{}
			repeat := func(id string) Beat { return Beat{ID: id, Deadline: 20 * time.Minute, Repeat: time.Hour} }
			w, stop := d.tocsin(t, n, repeat("quiet"), repeat("told"))
			time.Sleep(10 * time.Minute)
			w.Beat("quiet")
			n.expect(t)
			time.Sleep(15 * time.Minute)
			w.Beat("quiet")
			time.Sleep(6 * time.Minute)
			n.expect(t, "missing told 1h30m0s")
			stop()
		})
	}
}

func TestADeadlineThatWasChangedHoldsForTheSilenceSoFar(t *testing.T) {
	kept := func(told state.Told) *disk {
		return &disk{beats: map[string]state.Beat{"job": {
			LastSeen: time.Now(), Silence: 30 * time.Minute,
			Services: chat(state.Owed{Running: &told}),
		}}}
	}
	longer := Beat{ID: "job", Deadline: time.Hour, Repeat: time.Minute}
	synctest.Test(t, func(t *testing.T) {
		n := &fakeNotifier{}
		w, stop := kept(state.ToldYes).tocsin(t, n, longer)
		time.Sleep(20 * time.Minute)
		n.expect(t)
		w.Beat("job")
		time.Sleep(time.Second)
		n.expect(t, "recovered job 50m0s")
		stop()
	})
	synctest.Test(t, func(t *testing.T) {
		n := &fakeNotifier{}
		_, stop := kept(state.ToldYes).tocsin(t, n, Beat{ID: "job", Deadline: time.Hour})
		time.Sleep(3 * time.Hour)
		n.expect(t, "missing job 1h0m15s")
		stop()
	})
	synctest.Test(t, func(t *testing.T) {
		n := &fakeNotifier{}
		w, stop := kept(state.ToldNo).tocsin(t, n, longer)
		time.Sleep(20 * time.Minute)
		w.Beat("job")
		time.Sleep(time.Minute)
		n.expect(t)
		stop()
	})
	// The outage that begins at the new deadline is a new one, of which nobody was
	// told, however often a loop looks at it.
	clock := newFakeClock()
	w := mustNew(t, []Beat{{ID: "job", Deadline: time.Hour}}, &fakeNotifier{}, time.Hour, clock.Now, kept(state.ToldNo).memory())
	clock.Advance(40 * time.Minute)
	w.observeBeats()
	w.observeBeats()
	if r := w.beats["job"].records[0].running; r == nil || r.Told != state.ToldNo {
		t.Errorf("the outage at the new deadline = %+v, want one nobody was told of", r)
	}
}

// The stop comes while "it is back" is on its way and the disk is slow.
func TestAStopDuringABackNoticeKeepsIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := captureText(t)
		d, n := &disk{}, &fakeNotifier{}
		job := Beat{ID: "job", Deadline: time.Minute}
		w := mustNew(t, []Beat{job}, n, DefaultTick, time.Now, d.memory())
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { _ = w.Run(ctx); close(done) }()
		time.Sleep(2 * time.Minute)
		n.expect(t, "missing job 1m15s")
		n.setAnswer(func(sent) error { <-ctx.Done(); return ctx.Err() })
		w.Beat("job")
		synctest.Wait()
		cancel()
		<-done
		if got := logs.Text(); !strings.Contains(got, `msg=notice.message.abandoned beat=job service=chat kind=recovered reminder=false outages=1 silence=2m0s retryable=true`) {
			t.Errorf("log = %s\nwant the notice abandoned and retryable: the next tocsin sends it", got)
		}
		n.setAnswer(nil)
		n.told()

		_, stop := d.tocsin(t, n, job)
		time.Sleep(DefaultTick + time.Second)
		n.expect(t, "recovered job 2m0s")
		stop()
	})
}

// Discord keeps refusing the notice of an older outage.
func TestARefusedHistoryHoldsBackNoReminder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		seen := time.Now()
		d := &disk{beats: map[string]state.Beat{"job": {
			LastSeen: seen, Silence: time.Hour,
			Services: chat(state.Owed{
				Running: new(state.ToldYes), RemindIn: time.Minute,
				Ended: []state.Outage{{Started: seen.Add(-time.Hour), Observed: seen, Silence: time.Hour}},
			}),
		}}}
		n := &fakeNotifier{}
		n.setAnswer(func(s sent) error {
			if s.kind == obs.KindHistory {
				return errors.New("refused")
			}
			return nil
		})
		_, stop := d.tocsin(t, n, Beat{ID: "job", Deadline: 20 * time.Minute, Repeat: 10 * time.Minute})
		time.Sleep(12 * time.Minute)
		stop()
		reminders := 0
		for _, line := range n.told() {
			if strings.HasPrefix(line, "missing job") {
				reminders++
			}
		}
		if reminders != 2 {
			t.Errorf("reminders in 12 minutes beside a refused notice = %d, want 2", reminders)
		}
	})
}

// Discord keeps refusing the reminder of an outage that still runs.
func TestARefusedReminderHoldsBackNoHistory(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		seen := time.Now()
		d := &disk{beats: map[string]state.Beat{"job": {
			LastSeen: seen, Silence: time.Hour,
			Services: chat(state.Owed{
				Running: new(state.ToldYes),
				Ended:   []state.Outage{{Started: seen.Add(-time.Hour), Observed: seen, Silence: time.Hour}},
			}),
		}}}
		n := &fakeNotifier{}
		n.setAnswer(func(s sent) error {
			if s.kind == obs.KindMissing {
				return errors.New("refused")
			}
			return nil
		})
		_, stop := d.tocsin(t, n, Beat{ID: "job", Deadline: 20 * time.Minute, Repeat: 10 * time.Minute})
		time.Sleep(time.Minute)
		if got := n.told(); !slices.Contains(got, "history job 1h0m0s/no") {
			t.Errorf("notices beside a refused reminder = %q, want the older outage among them", got)
		}
		stop()
	})
}

// A kill in the seconds after a ping must not lose that the outage is over.
func TestTheEndOfAnOutageIsStoredAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, n := &disk{}, &fakeNotifier{}
		w, stop := d.tocsin(t, n, Beat{ID: "job", Deadline: time.Minute}, Beat{ID: "other", Deadline: time.Hour})
		time.Sleep(2 * time.Minute)
		answered := make(chan struct{})
		n.setAnswer(func(sent) error { <-answered; return nil })
		// The write for this ping makes the next one of a mere ping wait.
		w.Beat("other")
		time.Sleep(time.Second)
		w.Beat("job")
		synctest.Wait()
		if got := d.content()["job"].Services["chat"]; got.Running != nil || len(got.Ended) != 1 {
			t.Errorf("the file right after the ping: running %v, %d ended, want one ended", got.Running, len(got.Ended))
		}
		close(answered)
		stop()
	})
}

// A corrected clock moves every date. Silence is safe from it only while the
// instant it counts from has a monotonic reading.
func TestSilenceCountsOnTheMonotonicClock(t *testing.T) {
	d := &disk{beats: map[string]state.Beat{"kept": {LastSeen: time.Now(), Silence: time.Minute}}}
	w := mustNew(t, []Beat{{ID: "kept", Deadline: time.Hour}, {ID: "new", Deadline: time.Hour}}, &fakeNotifier{}, DefaultTick, time.Now, d.memory())
	monotonic := func(when string) {
		t.Helper()
		for id, st := range w.beats {
			if !strings.Contains(st.since.String(), " m=") {
				t.Errorf("%s: the silence of %s counts from %s, without a monotonic reading", when, id, st.since)
			}
		}
	}
	monotonic("at the start")
	w.Beat("kept")
	w.Beat("new")
	monotonic("after a ping")
}

func TestADiskThatDoesNotAnswerHoldsBackNoNotice(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := captureText(t)
		d, n := &disk{slow: make(chan struct{})}, &fakeNotifier{}
		w, stop := d.tocsin(t, n, Beat{ID: "job", Deadline: time.Minute})
		time.Sleep(time.Minute + DefaultTick + noteWait + time.Second)
		n.expect(t, "missing job 1m17s")
		if !strings.Contains(logs.Text(), "state.store.slow") {
			t.Error("no line says that the notice went out before it was noted")
		}
		if got := w.Beat("job"); got != BeatRecorded {
			t.Errorf("a ping beside a hanging disk = %v, want BeatRecorded", got)
		}
		time.Sleep(time.Second)
		n.expect(t, "recovered job 1m18s")
		time.Sleep(unkeptAfter)
		if w.Pulses().Keep.Healthy() {
			t.Error("a save that never comes back is taken for a good one")
		}
		close(d.slow)
		stop()
	})
}

func TestADiskThatFailsIsToldOnceAndTriedAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := captureText(t)
		d, n := &disk{err: errors.New("no space")}, &fakeNotifier{}
		w, stop := d.tocsin(t, n, Beat{ID: "job", Deadline: time.Hour})
		keep := w.Pulses().Keep
		time.Sleep(time.Minute)
		if !keep.Healthy() {
			t.Error("one save that failed is taken for a folder nobody can write")
		}
		time.Sleep(4 * time.Minute)
		if keep.Healthy() {
			t.Error("five minutes without a save are taken for well")
		}
		for _, line := range []string{"condition.state.began code=state_not_saved", "facts.error=\"no space\" facts.reason=other", "level=ERROR"} {
			if got := strings.Count(logs.Text(), line); got != 1 {
				t.Errorf("lines with %s on a disk that keeps failing = %d, want 1", line, got)
			}
		}
		began, _, _ := w.Conditions(t.Context())
		if len(began) != 1 || obs.Codes.Check(began[0]) != nil {
			t.Fatalf("what is wrong now = %v, want the one condition of a memory that is not saved", began)
		}
		d.setErr(fs.ErrNotExist)
		time.Sleep(2 * time.Minute)
		if got := strings.Count(logs.Text(), "condition.state.changed"); got != 1 || !strings.Contains(logs.Text(), "facts.reason=missing") {
			t.Errorf("the folder is gone now: %d lines say that the reason changed, want 1", got)
		}
		if now, _, _ := w.Conditions(t.Context()); len(now) != 1 || !now[0].Since.Equal(began[0].Since) {
			t.Errorf("with another reason the trouble began at %v, want %v as before", now, began[0].Since)
		}
		d.setErr(nil)
		time.Sleep(2 * time.Minute)
		if d.content() == nil || strings.Count(logs.Text(), "condition.state.ended") != 1 || !strings.Contains(logs.Text(), "standing=0 stood_seconds=420") {
			t.Error("the memory was not written again once the disk was well")
		}
		if !keep.Healthy() {
			t.Error("the disk is well again, and the health does not say so")
		}
		if now, _, _ := w.Conditions(t.Context()); len(now) != 0 {
			t.Errorf("the disk is well again, and something is still wrong: %v", now)
		}
		d.setErr(errors.New("no space"))
		time.Sleep(3 * time.Minute)
		if keep.Healthy() {
			t.Error("a disk that fills up after good saves is taken for well")
		}
		d.setErr(nil)
		time.Sleep(time.Minute + time.Second)
		stop()
		if !strings.Contains(logs.Text(), "stored=true") {
			t.Error("the stop does not say that the memory is stored")
		}
	})
}

func TestWhyTheMemoryIsNotSaved(t *testing.T) {
	for err, want := range map[error]obs.UnsavedReason{
		syscall.ENOSPC: obs.UnsavedFull, syscall.EDQUOT: obs.UnsavedFull,
		syscall.EACCES: obs.UnsavedNoAccess, syscall.EROFS: obs.UnsavedReadOnly,
		syscall.ENOENT: obs.UnsavedMissing, syscall.EIO: obs.UnsavedOther,
	} {
		c := notSaved(fmt.Errorf("writing: %w", err))
		if got, _ := c.Facts.Text(obs.FactReason); got != string(want) {
			t.Errorf("reason of %v = %q, want %q", err, got, want)
		}
		if bad := obs.Codes.Check(*c); bad != nil {
			t.Errorf("the condition of %v: %v", err, bad)
		}
	}
	healthtest.CheckDetail(t, obs.Codes, conditionDetail)
}

func TestHowOftenTheMemoryIsWritten(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, n := &disk{}, &fakeNotifier{}
		w, stop := d.tocsin(t, n, Beat{ID: "job", Deadline: time.Hour})
		var saves []int
		at := func(wait time.Duration) { time.Sleep(wait); synctest.Wait(); saves = append(saves, d.count()) }
		at(9 * time.Second)  // 0: not yet
		at(2 * time.Second)  // 1: ten seconds after the start
		at(58 * time.Second) // 1
		at(2 * time.Second)  // 2: once a minute
		for range 100 {      // ten seconds of pings
			w.Beat("job")
			time.Sleep(100 * time.Millisecond)
		}
		at(0)               // at most every five seconds
		at(6 * time.Second) // and the last ping is stored soon
		if want := []int{0, 1, 1, 2, 4, 5}; !slices.Equal(saves, want) {
			t.Errorf("writes so far = %v, want %v", saves, want)
		}
		stop()
		if got := d.content()["job"]; got.Silence > 7*time.Second {
			t.Errorf("stored silence = %s, want that of the last ping", got.Silence)
		}
	})
}

// The job pings while the note before its missing notice is being written.
func TestAPingDuringTheNoteCallsTheNoticeOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, n := &disk{}, &fakeNotifier{}
		noting, written := make(chan struct{}), make(chan struct{})
		d.before = sync.OnceValue(func() func(map[string]state.Beat) {
			held := false
			return func(beats map[string]state.Beat) {
				if r := beats["job"].Services["chat"].Running; !held && r != nil && *r == state.ToldPerhaps {
					held = true
					close(noting)
					<-written
				}
			}
		})()
		w, stop := d.tocsin(t, n, Beat{ID: "job", Deadline: time.Minute})
		<-noting
		time.Sleep(time.Second)
		w.Beat("job")
		close(written)
		time.Sleep(time.Minute)
		n.expect(t, "history job 1m16s/no")
		stop()
	})
}

// Pings and saves meet at every point. No stored silence may be below zero: the
// next start would throw the whole file away.
func TestASaveUnderPingsStoresNoNegativeSilence(t *testing.T) {
	w := mustNew(t, []Beat{{ID: "job", Deadline: time.Hour}}, &fakeNotifier{}, time.Hour, time.Now, Memory{})
	stop := make(chan struct{})
	var pings sync.WaitGroup
	for range 4 {
		pings.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
					w.Beat("job")
				}
			}
		})
	}
	for range 20_000 {
		if beats, _ := w.snapshot(); beats["job"].Silence < 0 {
			t.Errorf("stored silence = %s", beats["job"].Silence)
			break
		}
	}
	close(stop)
	pings.Wait()
}

// Each beat pings during the note before its notice, thirty times in a row on a
// slow disk. Nothing is sent, and the sender still counts as turning.
func TestNoticesThatAreCalledOffKeepTheSendersLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, n := &disk{}, &fakeNotifier{}
		var beats []Beat
		for i := range 30 {
			beats = append(beats, Beat{ID: fmt.Sprintf("job-%d", i), Deadline: time.Minute})
		}
		var w *Watcher
		ready := make(chan struct{})
		d.before = func(kept map[string]state.Beat) {
			for id, b := range kept {
				if r := b.Services["chat"].Running; r != nil && *r == state.ToldPerhaps {
					<-ready
					time.Sleep(noteWait - time.Millisecond)
					w.Beat(id)
				}
			}
		}
		var stop func()
		w, stop = d.tocsin(t, n, beats...)
		close(ready)
		time.Sleep(DefaultTick) // its first turn
		for i := range 150 {
			time.Sleep(time.Second)
			if !w.Pulses().Send[0].Healthy() {
				t.Fatalf("%d s: the sender's lease ran out while it was calling notices off", i)
			}
		}
		for _, line := range n.told() {
			if strings.HasPrefix(line, "missing") {
				t.Errorf("a notice that was called off went out: %s", line)
			}
		}
		stop()
	})
}

// A service that is added while a beat is silent hears of it at once, the one
// that was there before hears nothing twice, and it stays one outage.
func TestAnAddedServiceIsToldOfTheRunningOutage(t *testing.T) {
	clock, chat, push := newFakeClock(), &fakeNotifier{}, &fakeNotifier{}
	known := map[string]state.Beat{"added": {
		LastSeen: clock.Now().Add(-2 * time.Hour), Silence: 2 * time.Hour,
		Services: map[string]state.Owed{"chat": {Running: new(state.ToldYes)}},
	}}
	outages := moved(t, `tocsin_beat_outages_total{beat="added"}`)
	w, err := New([]Beat{{ID: "added", Deadline: time.Hour}}, []Service{{Name: "chat", Notifier: chat}, {Name: "push", Notifier: push}},
		quietLoops(t), Cadence{Tick: time.Hour, SendBudget: time.Hour}, clock.Now, clock.Now(), Memory{Restored: known})
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range w.senders {
		_ = s.sendDue(t.Context())
	}
	chat.expect(t)
	push.expect(t, "missing added 2h0m0s")
	if got := outages(); got != 0 {
		t.Errorf("beat_outages_total moved by %v, want 0: the tocsin before counted it", got)
	}
}

// An outage counts once, whatever the restart does between its start and its end.
func TestAnOutageCountsOnceOverARestart(t *testing.T) {
	for name, tc := range map[string]struct {
		owed     map[string]state.Owed
		silence  time.Duration
		deadline time.Duration
		want     float64
	}{
		"counted, then the restart":                {chat(state.Owed{Running: new(state.ToldYes)}), 2 * time.Hour, time.Hour, 0},
		"the restart came before the look":         {nil, 2 * time.Hour, time.Hour, 1},
		"told, and the deadline is longer now":     {chat(state.Owed{Running: new(state.ToldYes)}), 2 * time.Hour, 2*time.Hour + time.Minute, 0},
		"not told, and the deadline is longer now": {chat(state.Owed{Running: new(state.ToldNo)}), 2 * time.Hour, 2*time.Hour + time.Minute, 1},
	} {
		t.Run(name, func(t *testing.T) {
			clock := newFakeClock()
			outages := moved(t, `tocsin_beat_outages_total{beat="recount"}`)
			w := mustNew(t, []Beat{{ID: "recount", Deadline: tc.deadline}}, &fakeNotifier{}, time.Hour, clock.Now, Memory{Restored: map[string]state.Beat{
				"recount": {LastSeen: clock.Now().Add(-tc.silence), Silence: tc.silence, Services: tc.owed},
			}})
			clock.Advance(2 * time.Minute)
			w.observeBeats()
			if got := outages(); got != tc.want {
				t.Errorf("beat_outages_total moved by %v, want %v", got, tc.want)
			}
		})
	}
}

// A service that cannot work for a while is told afterwards what it missed.
func TestAServiceLeftOutHearsLaterWhatItMissed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := &disk{}
		job := Beat{ID: "job", Deadline: time.Minute}
		start := func(push Notifier) (*Watcher, func()) {
			w, err := New([]Beat{job}, []Service{{Name: "chat", Notifier: &fakeNotifier{}}, {Name: "push", Notifier: push}},
				quietLoops(t), Cadence{Tick: DefaultTick, SendBudget: DefaultTick}, time.Now, time.Now(), d.memory())
			if err != nil {
				t.Fatal(err)
			}
			return w, run(t, w)
		}
		w, stop := start(nil)
		if n := len(w.Pulses().Send); n != 1 {
			t.Errorf("%d sender loops, want 1: the service left out has none", n)
		}
		time.Sleep(2 * time.Minute)
		if got := series(t, `tocsin_notifications_oldest_wait_seconds{service="push"}`); got < 30 {
			t.Errorf("the service left out has waited %v seconds, want about 60", got)
		}
		w.Beat("job")
		time.Sleep(time.Second)
		stop()

		push := &fakeNotifier{}
		_, stop = start(push)
		time.Sleep(2 * DefaultTick)
		stop()
		if got := push.told(); len(got) != 1 || !strings.HasPrefix(got[0], "history job 2m") {
			t.Errorf("notices after the repair = %q, want the outage it missed", got)
		}
	})
}

// tocsin stops after a deadline has passed and before the next look. What came due
// in between stands in the file.
func TestAStopRightAfterTheDeadlineForgetsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		outages := moved(t, `tocsin_beat_outages_total{beat="edge"}`)
		d := &disk{beats: map[string]state.Beat{"edge": {
			LastSeen: time.Now(), Silence: time.Minute - time.Second,
			Services: chat(state.Owed{Running: new(state.ToldYes)}),
		}}}
		longer := Beat{ID: "edge", Deadline: time.Minute}
		n := &fakeNotifier{}
		_, stop := d.tocsin(t, n, longer)
		time.Sleep(2 * time.Second) // past the deadline, before the first tick
		stop()
		n.expect(t)

		_, stop = d.tocsin(t, n, longer)
		time.Sleep(DefaultTick + time.Second)
		stop()
		if got := n.told(); len(got) != 1 || !strings.HasPrefix(got[0], "missing edge") {
			t.Errorf("notices after the restart = %q, want the outage told again at the longer deadline", got)
		}
		if got := outages(); got != 0 {
			t.Errorf("beat_outages_total moved by %v, want 0: it is the outage the first tocsin counted", got)
		}
	})
}
