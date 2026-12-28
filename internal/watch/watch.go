// Package watch is the dead-man switch: it tracks when each beat last pinged,
// declares one missing once its deadline of silence passes, and notifies.
//
// Silence is time that knell listened. It is measured on the monotonic clock and
// goes on from the stored length after a restart, so neither a wrong date nor
// knell's own downtime makes a beat late. A beat that never pinged counts from
// the start of the process, so a restart cannot disarm the switch.
//
// Each service has a sender and a record of its own of every beat, so one that
// fails holds up no other. In it a beat has at most one running outage and up to
// state.MaxEnded ended ones that still have to be told, each with what the service
// knows of it (state.Told). The sender picks the next notice from them just before
// each attempt, so it never reports a beat missing that has pinged meanwhile.
package watch

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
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
// log-safe: an address can hold its own credential.
type Notifier interface {
	// BeatMissing reports that id is still silent. o.Observed is now.
	BeatMissing(ctx context.Context, id string, o state.Outage) error
	// BeatRecovered reports that id, last reported missing, pinged again.
	BeatRecovered(ctx context.Context, id string, o state.Outage) error
	// BeatOutageHistory reports outages of id that are over, oldest first, and
	// never none.
	BeatOutageHistory(ctx context.Context, id string, outages []state.Outage) error
}

// Service is one place the notices go to. Name is unique among them.
type Service struct {
	Notifier Notifier
	Name     string
}

// DefaultTick is the cadence of every loop. Deadlines are minutes to hours, so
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
	Restored state.Services
	// Save stores what this run knows. nil keeps nothing.
	Save func(known state.Services, at time.Time) error
}

// beatState is what one service knows of one beat, guarded by Watcher.mu.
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
	// again means that the running outage was told under a shorter deadline, and
	// is told once more when the one of today passes.
	again bool
	// reminded means that the last attempt was a reminder, so an ended outage
	// that waits goes next.
	reminded bool
}

// overdue is the one home of the freshness boundary.
func (st *beatState) overdue(silence time.Duration) bool { return silence > st.deadline }

// live is o as a notice sent at now reports it.
func (st *beatState) live(o *state.Outage, now time.Time) state.Outage {
	running := *o
	running.Observed, running.Silence, running.Restarted = now, now.Sub(st.since), st.restarted
	return running
}

// observe opens an outage once the deadline has passed, and reports that it did.
func (st *beatState) observe(now time.Time) bool {
	switch {
	case !st.overdue(now.Sub(st.since)):
	case st.running == nil:
		st.running = &state.Outage{Started: st.lastSeen}
		return true
	case st.again:
		st.again, st.running.Told = false, state.ToldPerhaps
	}
	return false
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
	if kept.Running == nil {
		return
	}
	longer := !st.overdue(kept.Silence)
	if longer && *kept.Running == state.ToldNo {
		return // nobody was told of it, and by the deadline of today it is none
	}
	st.running, st.again = &state.Outage{Started: kept.LastSeen, Told: *kept.Running}, longer
}

// keep is the beat's memory at now.
func (st *beatState) keep(now time.Time) state.Beat {
	kept := state.Beat{LastSeen: st.lastSeen, Silence: now.Sub(st.since)}
	if st.running != nil {
		kept.Running = new(st.running.Told)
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
// use, Run holds the only senders, and no notice is sent under the lock.
type Watcher struct {
	now     func() time.Time
	observe *health.Loop
	ids     []string
	senders []*sender
	keeper  *keeper
	// dropped are outages a full list lost, until the observation loop logs them.
	dropped []droppedOutage
	mu      sync.Mutex
	// accepting is guarded by mu, so StopAccepting, Beat and the last snapshot
	// are one sequence.
	accepting bool
	ran       atomic.Bool
}

type droppedOutage struct {
	id, service string
	state.Outage
}

// Cadence is the watch loops' timing on health.Loops.
type Cadence struct {
	// Tick is how often each loop wakes, and must be positive.
	Tick time.Duration
	// SendBudget is the longest one delivery may take.
	SendBudget time.Duration
}

// New builds a Watcher and registers its loops on loops, a health.NewLoops owner
// whose Run has not begun: one that observes and one for each service, of which
// there is at least one. The registration's error comes before anything is
// published. start is the start of the process, from which a beat
// without a memory counts, and now is the ongoing clock.
func New(beats []Beat, services []Service, loops *health.Loops, cadence Cadence, now func() time.Time, start time.Time, memory Memory) (*Watcher, error) {
	specs := make([]health.LoopSpec, 0, 1+len(services))
	specs = append(specs, health.LoopSpec{ID: "beat_observer", Lease: health.Lease{Interval: cadence.Tick, Cycles: 3}})
	for _, s := range services {
		specs = append(specs, health.LoopSpec{
			ID:    "notice_sender_" + strings.ReplaceAll(s.Name, "-", "_"),
			Lease: health.Lease{Interval: cadence.Tick, Cycles: 3, Timeout: cadence.SendBudget + noteWait, Attempts: 1},
		})
	}
	registered, err := loops.AddAll(specs...)
	if err != nil {
		return nil, err
	}
	w := &Watcher{observe: registered[0], now: now, accepting: true}
	for i, s := range services {
		w.senders = append(w.senders, &sender{
			w: w, Service: s, pulse: registered[i+1],
			beats: make(map[string]*beatState, len(beats)), wake: make(chan struct{}, 1),
		})
	}
	if memory.Save != nil {
		w.keeper = newKeeper(func() error { return memory.Save(w.snapshot()) })
	}
	// Measured, not assumed: a slow start can already be past a deadline.
	built := now()
	for _, b := range beats {
		w.ids = append(w.ids, b.ID)
		for _, s := range w.senders {
			st := &beatState{id: b.ID, deadline: b.Deadline, repeat: b.Repeat, since: start, lastSeen: start}
			if kept, ok := memory.Restored.Beat(s.Name, b.ID); ok {
				st.restore(&kept, built)
			}
			s.beats[b.ID] = st
		}
		st := w.senders[0].beats[b.ID]
		obs.InitBeat(b.ID, b.Deadline, st.lastSeen)
		obs.SetBeatFresh(b.ID, !st.overdue(built.Sub(st.since)))
	}
	for _, s := range w.senders {
		obs.InitService(s.Name, w.ids)
	}
	return w, nil
}

// snapshot is what every service knows and its date. The clock is read under the
// lock: a ping between the two would give its beat a negative silence.
func (w *Watcher) snapshot() (known state.Services, at time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()
	now := w.now()
	known = make(state.Services, len(w.senders))
	for _, s := range w.senders {
		kept := make(map[string]state.Beat, len(s.beats))
		for id, st := range s.beats {
			kept[id] = st.keep(now)
		}
		known[s.Name] = kept
	}
	return known, now
}

// look opens the outage of every beat that is late, in all records at once, so
// that it counts as one. The caller holds w.mu.
func (w *Watcher) look(now time.Time) {
	for _, id := range w.ids {
		opened := false
		for _, s := range w.senders {
			opened = s.beats[id].observe(now) || opened
		}
		if opened {
			obs.RecordOutage(id)
		}
		st := w.senders[0].beats[id]
		obs.SetBeatFresh(id, !st.overdue(now.Sub(st.since)))
	}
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

// Beat records a ping for id. It waits for neither a service nor the disk.
// Admission is decided under the mutex that guards the state, so no ping can fall
// between StopAccepting and the last snapshot.
func (w *Watcher) Beat(id string) BeatOutcome {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.accepting {
		return BeatClosed
	}
	if !slices.Contains(w.ids, id) {
		return BeatUnknown
	}
	now := w.now()
	// It may have begun and ended between two looks of the observation loop.
	w.look(now)
	for _, s := range w.senders {
		st := s.beats[id]
		if o := st.running; o != nil {
			o.Observed, o.Silence, o.Restarted = now, now.Sub(st.since), st.restarted
			st.running = nil
			s.end(st, o)
		}
		st.since, st.lastSeen, st.restarted, st.again = now, now, false, false
	}
	// Under the lock, so an older ping cannot overwrite a newer one.
	obs.RecordBeat(id, now)
	obs.SetBeatFresh(id, true)
	w.keeper.pinged()
	return BeatRecorded
}

// end puts o among the beat's ended outages and wakes the sender. A full list
// loses the newest one: the old ones are the ones to act on. The caller holds
// w.mu.
func (s *sender) end(st *beatState, o *state.Outage) {
	if len(st.ended) >= state.MaxEnded {
		obs.RecordOutageRecordDropped(st.id, s.Name)
		s.w.dropped = append(s.w.dropped, droppedOutage{id: st.id, service: s.Name, Outage: *o})
		return
	}
	st.ended = append(st.ended, o)
	s.w.keeper.changed()
	signal(s.wake)
}

// StopAccepting closes beat admission for the rest of the process's life. Once
// it returns, no ping can change anything. main calls it before the HTTP drain.
func (w *Watcher) StopAccepting() {
	w.mu.Lock()
	w.accepting = false
	w.mu.Unlock()
}

// Pulses are the Watcher's loops, one health.Signal each.
type Pulses struct {
	// Observe is the observation loop: a lease of three ticks.
	Observe *health.Loop
	// Send are the sender loops, one for each service: a lease of three ticks plus
	// one delivery.
	Send []*health.Loop
}

// Pulses returns the loops New registered, for the probe checks that name them.
func (w *Watcher) Pulses() Pulses {
	p := Pulses{Observe: w.observe}
	for _, s := range w.senders {
		p.Send = append(p.Send, s.pulse)
	}
	return p
}

var errRunTwice = errors.New("watch: Run called twice on one Watcher")

// Run drives the watcher until ctx is cancelled, then stores its memory a last
// time, reports what it still owed, and returns nil. A second call on one
// Watcher returns an error, because Run holds the only senders.
func (w *Watcher) Run(ctx context.Context) error {
	if w.ran.Swap(true) {
		return errRunTwice
	}
	// The observation has a loop of its own: a send can take seconds, and neither
	// the gauge nor a deadline may wait for the service that is failing.
	observed := make(chan struct{})
	go func() {
		defer close(observed)
		for {
			select {
			case <-ctx.Done():
				return
			case <-w.observe.C():
				w.observeBeats()
			}
			w.observe.Beat()
		}
	}()
	w.keeper.start()
	var sending sync.WaitGroup
	for _, s := range w.senders {
		sending.Go(func() { s.send(ctx) })
	}
	sending.Wait()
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
	w.look(w.now())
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
		slog.Warn("too many ended outages waiting, the newest is dropped and its end will never be told",
			"beat", dropped[i].id, "service", dropped[i].service, "waiting", state.MaxEnded, "silence", dropped[i].Silence.String(),
			"since", dropped[i].Started.UTC(), "recovered", dropped[i].Observed.UTC(),
			"retryable", false)
	}
}

// logStopped reports the notices this process still owed. With a stored memory
// the next knell sends them. Without one the end of an outage is never told, and
// a running outage nobody knows of is found again only if it outlasts the new
// deadline.
func (w *Watcher) logStopped(stored bool) {
	type debt struct {
		beat, service string
		outages       int
	}
	var owed []debt
	total := 0
	w.mu.Lock()
	for _, s := range w.senders {
		for id, st := range s.beats {
			n := len(st.ended)
			if st.running != nil && st.running.Told != state.ToldNo {
				n++
			}
			if n > 0 {
				owed = append(owed, debt{beat: id, service: s.Name, outages: n})
				total += n
			}
		}
	}
	w.mu.Unlock()
	slog.Info("watch loop stopped", "owed_outages", total, "stored", stored)
	if stored {
		return
	}
	for _, d := range owed {
		if w.keeper != nil {
			slog.Warn("shutting down after a failed save, knell may have forgotten these outages at its next start",
				"beat", d.beat, "service", d.service, "outages", d.outages)
			continue
		}
		slog.Warn("shutting down without a memory, the end of these outages will never be told",
			"beat", d.beat, "service", d.service, "outages", d.outages, "retryable", false)
	}
}
