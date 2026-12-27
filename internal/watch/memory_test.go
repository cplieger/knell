package watch

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cplieger/knell/internal/obs"
	"github.com/cplieger/knell/internal/state"
)

// disk is a state file in memory. A test kills knell by building the next one
// from what stands on it.
type disk struct {
	err   error
	beats map[string]state.Beat
	slow  chan struct{}
	saves int
	mu    sync.Mutex
}

func (d *disk) save(beats map[string]state.Beat, _ time.Time) error {
	if d.slow != nil {
		<-d.slow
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

func (d *disk) memory() Memory { return Memory{Restored: d.content(), Save: d.save} }

// knell runs a watcher for beats on d until its stop.
func (d *disk) knell(t *testing.T, n Notifier, beats ...Beat) (*Watcher, func()) {
	t.Helper()
	w := mustNew(t, beats, n, DefaultTick, time.Now, d.memory())
	return w, run(t, w)
}

const day = 24 * time.Hour

func TestAWeeklyJobIsToldThoughKnellStartsEveryDay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, n := &disk{}, &fakeNotifier{}
		weekly := Beat{ID: "weekly", Deadline: 7 * day}
		w, stop := d.knell(t, n, weekly)
		w.Beat("weekly")
		began := time.Now()
		for range 7 {
			time.Sleep(day - time.Hour)
			stop()
			n.expect(t)
			// An hour without knell is no silence of the job.
			time.Sleep(time.Hour)
			_, stop = d.knell(t, n, weekly)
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
			_, stop := d.knell(t, n, Beat{ID: "never", Deadline: 30 * time.Minute})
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
		_, stop := d.knell(t, n, job)
		time.Sleep(30 * time.Minute)
		stop()
		n.expect(t, "missing job 20m15s")
		time.Sleep(5 * time.Minute)

		w, stop := d.knell(t, n, job)
		time.Sleep(time.Minute)
		n.expect(t)
		w.Beat("job")
		time.Sleep(time.Second)
		n.expect(t, "recovered job 31m0s")
		stop()
	})
}

// knell is killed while the notice is on its way, at each point the file can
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
					Running: &state.Outage{Started: start, Silence: 21 * time.Minute, Told: c.told},
				}}}
				n := &fakeNotifier{}
				w, stop := d.knell(t, n, job)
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
			if r := d.content()["job"].Running; r != nil {
				told = r.Told
			}
			atSend <- told
			return nil
		})
		_, stop := d.knell(t, n, Beat{ID: "job", Deadline: time.Minute})
		time.Sleep(2 * time.Minute)
		if told := <-atSend; told != state.ToldPerhaps {
			t.Errorf("the file said told=%s while the notice was sent, want perhaps", told)
		}
		if got := d.content()["job"].Running; got == nil || got.Told != state.ToldYes {
			t.Errorf("the file after the answer: %+v, want told=yes", got)
		}
		stop()
	})
}

func TestTheTimeWithoutKnellIsNoSilence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, n := &disk{}, &fakeNotifier{}
		job := Beat{ID: "job", Deadline: 20 * time.Minute}
		w, stop := d.knell(t, n, job)
		w.Beat("job")
		time.Sleep(10 * time.Minute)
		stop()
		time.Sleep(2 * time.Hour)
		w, stop = d.knell(t, n, job)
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
					LastSeen: seen, Silence: time.Hour, RemindIn: 30 * time.Minute,
					Running: &state.Outage{Started: seen, Silence: time.Hour, Told: state.ToldYes},
				},
			}}
			n := &fakeNotifier{}
			repeat := func(id string) Beat { return Beat{ID: id, Deadline: 20 * time.Minute, Repeat: time.Hour} }
			w, stop := d.knell(t, n, repeat("quiet"), repeat("told"))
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
			Running: &state.Outage{Started: time.Now(), Silence: 30 * time.Minute, Told: told},
		}}}
	}
	longer := Beat{ID: "job", Deadline: time.Hour, Repeat: time.Minute}
	synctest.Test(t, func(t *testing.T) {
		n := &fakeNotifier{}
		w, stop := kept(state.ToldYes).knell(t, n, longer)
		time.Sleep(20 * time.Minute)
		n.expect(t)
		w.Beat("job")
		time.Sleep(time.Second)
		n.expect(t, "recovered job 50m0s")
		stop()
	})
	synctest.Test(t, func(t *testing.T) {
		n := &fakeNotifier{}
		w, stop := kept(state.ToldNo).knell(t, n, longer)
		time.Sleep(20 * time.Minute)
		w.Beat("job")
		time.Sleep(time.Minute)
		n.expect(t)
		stop()
	})
}

// The stop comes while "it is back" is on its way and the disk is slow.
func TestAStopDuringABackNoticeKeepsIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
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
		n.setAnswer(nil)
		n.told()

		_, stop := d.knell(t, n, job)
		time.Sleep(DefaultTick + time.Second)
		n.expect(t, "recovered job 2m0s")
		stop()
	})
}

func TestADiskThatDoesNotAnswerHoldsBackNoNotice(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := captureText(t)
		d, n := &disk{slow: make(chan struct{})}, &fakeNotifier{}
		w, stop := d.knell(t, n, Beat{ID: "job", Deadline: time.Minute})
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
		close(d.slow)
		stop()
	})
}

func TestADiskThatFailsIsToldOnceAndTriedAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := captureText(t)
		d, n := &disk{err: errors.New("no space")}, &fakeNotifier{}
		_, stop := d.knell(t, n, Beat{ID: "job", Deadline: time.Hour})
		time.Sleep(5 * time.Minute)
		if got := strings.Count(logs.Text(), "state.store.failed"); got != 1 {
			t.Errorf("lines on a disk that keeps failing = %d, want 1", got)
		}
		d.setErr(nil)
		time.Sleep(2 * time.Minute)
		if d.content() == nil || !strings.Contains(logs.Text(), "state.store.resumed") {
			t.Error("the memory was not written again once the disk was well")
		}
		stop()
		if !strings.Contains(logs.Text(), "stored=true") {
			t.Error("the stop does not say that the memory is stored")
		}
	})
}

func TestHowOftenTheMemoryIsWritten(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, n := &disk{}, &fakeNotifier{}
		w, stop := d.knell(t, n, Beat{ID: "job", Deadline: time.Hour})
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
