// Package watch is the dead-man switch: it tracks when each beat last pinged,
// declares one missing once its deadline of silence passes, and notifies.
//
// Silence is time that knell listened. It is measured on the monotonic clock and
// goes on from the stored length after a restart, so neither a wrong date nor
// knell's own downtime makes a beat late. A beat that never pinged counts from
// the start of the process, so a restart cannot disarm the switch.
//
// A beat has at most one running outage and up to state.MaxEnded ended ones that
// still have to be told, each with what the channel knows of it (state.Told). The
// sender picks the next notice from them just before each attempt, so it never
// reports a beat missing that has pinged meanwhile.
package watch

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cplieger/go/health/v2"
	"github.com/cplieger/knell/internal/obs"
	"github.com/cplieger/knell/internal/state"
)

// Notifier delivers the notices. Each call makes ONE attempt and returns its
// outcome: the watcher decides what is sent next, and when. An error that has a
// RetryAfter() time.Duration method above zero sets the wait before the next
// attempt. Every error but a cancellation is logged VERBATIM, so it must be
// log-safe: the webhook's URL is its own credential.
type Notifier interface {
	// BeatMissing reports that id is still silent. o.Observed is now.
	BeatMissing(ctx context.Context, id string, o state.Outage) error
	// BeatRecovered reports that id, last reported missing, pinged again.
	BeatRecovered(ctx context.Context, id string, o state.Outage) error
	// BeatOutageHistory reports outages of id that are over, oldest first, and
	// never none.
	BeatOutageHistory(ctx context.Context, id string, outages []state.Outage) error
}

// DefaultTick is the cadence of both loops. Deadlines are minutes to hours, so
// it bounds the delay of a notice without a setting.
const DefaultTick = 15 * time.Second

// Beat is one watched beat: an id, the silence that declares it missing, and
// Repeat, the interval at which a delivered missing notice is sent again while
// the beat stays missing (zero sends one per outage).
type Beat struct {
	ID       string
	Deadline time.Duration
	Repeat   time.Duration
}

// Memory is what the watcher keeps over a restart. The zero value keeps nothing.
type Memory struct {
	// Restored is what an earlier run knew.
	Restored map[string]state.Beat
	// Save stores what this run knows. nil keeps nothing.
	Save func(beats map[string]state.Beat, at time.Time) error
}

// beatState is one beat's tracking record, guarded by Watcher.mu.
type beatState struct {
	// since is the instant the silence counts from. lastSeen is the date of the
	// last ping: the two differ once knell has been restarted.
	since    time.Time
	lastSeen time.Time
	// remindAt is when the running outage is told again.
	remindAt time.Time
	// lastAttempt is when a notice of this beat was last attempted. The beat
	// that has waited longest goes first.
	lastAttempt time.Time
	running     *state.Outage
	// ended are the outages that are over and not told, oldest first. The sender
	// keeps pointers to them while it waits for an answer.
	ended     []*state.Outage
	id        string
	deadline  time.Duration
	repeat    time.Duration
	restarted bool
}

// overdue is the one home of the freshness boundary.
func (st *beatState) overdue(silence time.Duration) bool { return silence > st.deadline }

// begin opens an outage and counts it.
func (st *beatState) begin() *state.Outage {
	obs.RecordOutage(st.id)
	return &state.Outage{Started: st.lastSeen}
}

// live is o as a notice sent at now reports it.
func (st *beatState) live(o *state.Outage, now time.Time) state.Outage {
	running := *o
	running.Observed, running.Silence, running.Restarted = now, now.Sub(st.since), st.restarted
	return running
}

// observe publishes the freshness gauge and opens an outage once the deadline
// has passed.
func (st *beatState) observe(now time.Time) {
	silence := now.Sub(st.since)
	late := st.overdue(silence)
	obs.SetBeatFresh(st.id, !late)
	if late && st.running == nil {
		st.running = st.begin()
	}
}

// restore takes over what an earlier run knew of the beat, whose silence goes on
// from its stored length.
func (st *beatState) restore(kept *state.Beat, now time.Time) {
	st.since, st.lastSeen, st.restarted = now.Add(-kept.Silence), kept.LastSeen, true
	st.remindAt = now.Add(min(kept.RemindIn, st.repeat))
	for i := range kept.Ended {
		ended := kept.Ended[i]
		st.ended = append(st.ended, &ended)
	}
	// An outage nobody was told of ends here when the deadline is longer now.
	if r := kept.Running; r != nil && (r.Told != state.ToldNo || st.overdue(kept.Silence)) {
		running := *r
		st.running = &running
	}
}

// keep is the beat's memory at now.
func (st *beatState) keep(now time.Time) state.Beat {
	kept := state.Beat{LastSeen: st.lastSeen, Silence: now.Sub(st.since), Restarted: st.restarted}
	if st.running != nil {
		running := *st.running
		running.Silence, running.Restarted = kept.Silence, st.restarted
		kept.Running = &running
		if st.repeat > 0 {
			kept.RemindIn = max(0, st.remindAt.Sub(now))
		}
	}
	for _, o := range st.ended {
		kept.Ended = append(kept.Ended, *o)
	}
	return kept
}

// Watcher tracks beats and drives their notices. Beat is safe for concurrent
// use, Run is the only sender, and no notice is sent under the lock.
type Watcher struct {
	notifier Notifier
	pulses   Pulses
	now      func() time.Time
	beats    map[string]*beatState
	// wake tells the sender that a beat came back, ahead of its next tick.
	wake   chan struct{}
	keeper *keeper
	// dropped are outages a full list lost, until the observation loop logs them.
	dropped []droppedOutage
	mu      sync.Mutex
	// accepting is guarded by mu, so StopAccepting, Beat and the last snapshot
	// are one sequence.
	accepting bool
	ran       atomic.Bool
}

type droppedOutage struct {
	id string
	state.Outage
}

// pulsedNotifier beats the sender's lease around every delivery, so the lease
// covers one delivery and not a whole wake.
type pulsedNotifier struct {
	next  Notifier
	pulse *health.Loop
}

var _ Notifier = pulsedNotifier{}

func (n pulsedNotifier) BeatMissing(ctx context.Context, id string, o state.Outage) error {
	n.pulse.Beat()
	defer n.pulse.Beat()
	return n.next.BeatMissing(ctx, id, o)
}

func (n pulsedNotifier) BeatRecovered(ctx context.Context, id string, o state.Outage) error {
	n.pulse.Beat()
	defer n.pulse.Beat()
	return n.next.BeatRecovered(ctx, id, o)
}

func (n pulsedNotifier) BeatOutageHistory(ctx context.Context, id string, outages []state.Outage) error {
	n.pulse.Beat()
	defer n.pulse.Beat()
	return n.next.BeatOutageHistory(ctx, id, outages)
}

// Cadence is the watch loops' timing on health.Loops.
type Cadence struct {
	// Tick is how often each loop wakes, and must be positive.
	Tick time.Duration
	// SendBudget is the longest one delivery may take.
	SendBudget time.Duration
}

// New builds a Watcher and registers its two loops on loops, a health.NewLoops
// owner whose Run has not begun, returning the registration's error before
// anything is published. start is the start of the process, from which a beat
// without a memory counts, and now is the ongoing clock.
func New(beats []Beat, notifier Notifier, loops *health.Loops, cadence Cadence, now func() time.Time, start time.Time, memory Memory) (*Watcher, error) {
	registered, err := loops.AddAll(
		health.LoopSpec{ID: "beat_observer", Lease: health.Lease{Interval: cadence.Tick, Cycles: 3}},
		health.LoopSpec{ID: "notice_sender", Lease: health.Lease{Interval: cadence.Tick, Cycles: 3, Timeout: cadence.SendBudget + noteWait, Attempts: 1}},
	)
	if err != nil {
		return nil, err
	}
	pulses := Pulses{Observe: registered[0], Send: registered[1]}
	w := &Watcher{
		notifier:  pulsedNotifier{next: notifier, pulse: pulses.Send},
		pulses:    pulses,
		now:       now,
		beats:     make(map[string]*beatState, len(beats)),
		wake:      make(chan struct{}, 1),
		accepting: true,
	}
	if memory.Save != nil {
		w.keeper = newKeeper(func() error {
			at := w.now()
			return memory.Save(w.snapshot(at), at)
		})
	}
	// Measured, not assumed: a slow start can already be past a deadline.
	built := now()
	for _, b := range beats {
		st := &beatState{id: b.ID, deadline: b.Deadline, repeat: b.Repeat, since: start, lastSeen: start}
		if kept, ok := memory.Restored[b.ID]; ok {
			st.restore(&kept, built)
		}
		w.beats[b.ID] = st
		obs.InitBeat(b.ID, b.Deadline, st.lastSeen)
		obs.SetBeatFresh(b.ID, !st.overdue(built.Sub(st.since)))
	}
	return w, nil
}

// snapshot is every beat's memory at now.
func (w *Watcher) snapshot(now time.Time) map[string]state.Beat {
	w.mu.Lock()
	defer w.mu.Unlock()
	kept := make(map[string]state.Beat, len(w.beats))
	for id, st := range w.beats {
		kept[id] = st.keep(now)
	}
	return kept
}

// BeatOutcome is what recording a ping resulted in.
type BeatOutcome uint8

const (
	// BeatClosed means shutdown has closed admission, and nothing was recorded.
	// It is the zero value, so an omitted outcome fails closed.
	BeatClosed BeatOutcome = iota
	// BeatUnknown means id is not a configured beat. Nothing was recorded and no
	// metric series was made for the id.
	BeatUnknown
	// BeatRecorded means the ping was accepted.
	BeatRecorded
)

// Beat records a ping for id. It waits for neither the webhook nor the disk.
// Admission is decided under the mutex that guards the state, so no ping can fall
// between StopAccepting and the last snapshot.
func (w *Watcher) Beat(id string) BeatOutcome {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.accepting {
		return BeatClosed
	}
	st, ok := w.beats[id]
	if !ok {
		return BeatUnknown
	}
	now := w.now()
	silence := now.Sub(st.since)
	o := st.running
	if o == nil && st.overdue(silence) {
		// It began and ended between two looks of the observation loop.
		o = st.begin()
	}
	if o != nil {
		o.Observed, o.Silence, o.Restarted = now, silence, st.restarted
		st.running = nil
		w.end(st, o)
	}
	st.since, st.lastSeen, st.restarted = now, now, false
	// Under the lock, so an older ping cannot overwrite a newer one.
	obs.RecordBeat(id, now)
	obs.SetBeatFresh(id, true)
	w.keeper.pinged()
	return BeatRecorded
}

// end puts o among the beat's ended outages and wakes the sender. A full list
// loses the newest one: the old ones are the ones to act on. The caller holds
// w.mu.
func (w *Watcher) end(st *beatState, o *state.Outage) {
	if len(st.ended) >= state.MaxEnded {
		obs.RecordOutageRecordDropped(st.id)
		w.dropped = append(w.dropped, droppedOutage{id: st.id, Outage: *o})
		return
	}
	st.ended = append(st.ended, o)
	w.keeper.changed()
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// StopAccepting closes beat admission for the rest of the process's life. Once
// it returns, no ping can change anything. main calls it before the HTTP drain.
func (w *Watcher) StopAccepting() {
	w.mu.Lock()
	w.accepting = false
	w.mu.Unlock()
}

// Pulses are the Watcher's two loops, one health.Signal each.
type Pulses struct {
	// Observe is the observation loop: a lease of three ticks.
	Observe *health.Loop
	// Send is the sender loop: a lease of three ticks plus one delivery.
	Send *health.Loop
}

// Pulses returns the loops New registered, for the probe checks that name them.
func (w *Watcher) Pulses() Pulses { return w.pulses }

var errRunTwice = errors.New("watch: Run called twice on one Watcher")

// Run drives the watcher until ctx is cancelled, then stores its memory a last
// time, reports what is still to be told, and returns nil. A second call on one
// Watcher returns an error, because Run is the only sender.
func (w *Watcher) Run(ctx context.Context) error {
	if w.ran.Swap(true) {
		return errRunTwice
	}
	// The observation has a loop of its own: a send can take seconds, and neither
	// the gauge nor a deadline may wait for the webhook that is failing.
	observed := make(chan struct{})
	go func() {
		defer close(observed)
		for {
			select {
			case <-ctx.Done():
				return
			case <-w.pulses.Observe.C():
				w.observeBeats()
			}
			w.pulses.Observe.Beat()
		}
	}()
	w.keeper.start()
	w.send(ctx)
	// Admission closes before the last snapshot, also when main has not done it.
	w.StopAccepting()
	<-observed
	w.logDropped()
	w.logStopped(w.keeper.stop())
	return nil
}

// observeBeats looks at every beat without sending anything.
func (w *Watcher) observeBeats() {
	w.mu.Lock()
	now := w.now()
	for _, st := range w.beats {
		st.observe(now)
	}
	w.mu.Unlock()
	w.logDropped()
}

// logDropped logs the lost outages outside w.mu: a stalled log driver must not
// hold up the ping that lost one.
func (w *Watcher) logDropped() {
	w.mu.Lock()
	dropped := w.dropped
	w.dropped = nil
	w.mu.Unlock()
	for i := range dropped {
		slog.Warn("too many ended outages waiting, the newest is dropped and no notice of it will ever arrive",
			"beat", dropped[i].id, "waiting", state.MaxEnded, "silence", dropped[i].Silence.String(),
			"since", dropped[i].Started.UTC(), "recovered", dropped[i].Observed.UTC(),
			"retryable", false)
	}
}

// logStopped reports the notices this process did not deliver: they wait in the
// state file when stored says that its last save went well, and are lost
// otherwise.
func (w *Watcher) logStopped(stored bool) {
	w.mu.Lock()
	waiting := map[string]int{}
	total := 0
	for id, st := range w.beats {
		if n := len(st.ended); n > 0 {
			waiting[id] = n
			total += n
		}
	}
	w.mu.Unlock()
	slog.Info("watch loop stopped", "waiting_outages", total, "stored", stored)
	if stored {
		return
	}
	for id, n := range waiting {
		slog.Warn("shutting down without a stored memory, no notice of these ended outages will ever arrive",
			"beat", id, "outages", n, "retryable", false)
	}
}
