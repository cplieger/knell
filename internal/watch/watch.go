// Package watch is the dead-man switch: it tracks when each beat last pinged,
// declares one missing once its deadline of silence passes, and notifies.
//
// Silence is time that tocsin listened. It is measured on the monotonic clock and
// goes on from the stored length after a restart, so neither a wrong date nor
// tocsin's own downtime makes a beat late. A beat that never pinged counts from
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
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cplieger/go/health/v2"
	"go.escarcelle.dev/tocsin/internal/obs"
	"go.escarcelle.dev/tocsin/internal/state"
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

// Service is one place the notices go to. Name is unique among them. Without a
// Notifier nothing is sent, and what it has to be told is kept for the tocsin that
// has one again.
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
	Restored map[string]state.Beat
	// Save stores what this run knows. nil keeps nothing.
	Save func(beats map[string]state.Beat, at time.Time) error
	// Unusable is why there is no Save, when the folder could not be used.
	Unusable error
}

// silence is how long one beat has not pinged, guarded by Watcher.mu. It is the
// same for every service.
type silence struct {
	// since is the instant the silence counts from. lastSeen is the date of the
	// last ping: the two differ once tocsin has been restarted.
	since    time.Time
	lastSeen time.Time
	id       string
	records  []*record
	deadline time.Duration
	repeat   time.Duration
	// restarted means that tocsin was started again during the silence.
	restarted bool
	// counted means that the outage that runs is in the metric.
	counted bool
}

// record is what one service knows of one beat, guarded by Watcher.mu.
type record struct {
	*silence
	// remindAt is when the running outage is told again.
	remindAt time.Time
	// lastAttempt is when a notice of this beat was last attempted. The beat
	// that has waited longest goes first.
	lastAttempt time.Time
	running     *state.Outage
	// ended are the outages that are over and not told, oldest first. The sender
	// keeps pointers to them while it waits for an answer.
	ended []*state.Outage
	// again means that the running outage was told under a shorter deadline, and
	// is told once more when the one of today passes.
	again bool
	// reminded means that the last attempt was a reminder, so an ended outage
	// that waits goes next.
	reminded bool
}

// overdue is the one home of the freshness boundary.
func (b *silence) overdue(length time.Duration) bool { return length > b.deadline }

// look publishes the freshness gauge, and opens the outage in every record once
// the deadline has passed.
func (b *silence) look(now time.Time) {
	late := b.overdue(now.Sub(b.since))
	obs.SetBeatFresh(b.id, !late)
	if !late {
		return
	}
	if !b.counted {
		b.counted = true
		obs.RecordOutage(b.id)
	}
	for _, r := range b.records {
		switch {
		case r.running == nil:
			r.running = &state.Outage{Started: b.lastSeen}
		case r.again:
			r.again, r.running.Told = false, state.ToldPerhaps
		}
	}
}

// live is o as a notice sent at now reports it.
func (b *silence) live(o *state.Outage, now time.Time) state.Outage {
	running := *o
	running.Observed, running.Silence, running.Restarted = now, now.Sub(b.since), b.restarted
	return running
}

// restore takes over what an earlier run knew of the beat, whose silence goes on
// from its stored length. An outage in a record was counted by the tocsin that wrote
// it, but for one nobody was told of that is none by the deadline of today.
func (b *silence) restore(kept *state.Beat, names []string, now time.Time) {
	b.since, b.lastSeen, b.restarted = now.Add(-kept.Silence), kept.LastSeen, true
	late := b.overdue(kept.Silence)
	for _, owed := range kept.Services {
		b.counted = b.counted || owed.Running != nil && (late || *owed.Running != state.ToldNo)
	}
	for i, r := range b.records {
		if owed, ok := kept.Services[names[i]]; ok {
			r.restore(&owed, late, now)
		}
	}
}

func (r *record) restore(owed *state.Owed, late bool, now time.Time) {
	r.remindAt = now.Add(min(owed.RemindIn, r.repeat))
	for i := range owed.Ended {
		ended := owed.Ended[i]
		r.ended = append(r.ended, &ended)
	}
	if owed.Running == nil || !late && *owed.Running == state.ToldNo {
		return // nobody was told of it, and by the deadline of today it is none
	}
	r.running, r.again = &state.Outage{Started: r.lastSeen, Told: *owed.Running}, !late
}

// keep is the beat's memory at now.
func (b *silence) keep(names []string, now time.Time) state.Beat {
	kept := state.Beat{LastSeen: b.lastSeen, Silence: now.Sub(b.since), Services: map[string]state.Owed{}}
	for i, r := range b.records {
		if r.running != nil || len(r.ended) > 0 {
			kept.Services[names[i]] = r.keep(now)
		}
	}
	return kept
}

func (r *record) keep(now time.Time) state.Owed {
	var owed state.Owed
	if r.running != nil {
		owed.Running = new(r.running.Told)
		if r.repeat > 0 {
			owed.RemindIn = max(0, r.remindAt.Sub(now))
		}
	}
	for _, o := range r.ended {
		owed.Ended = append(owed.Ended, *o)
	}
	return owed
}

// Watcher tracks beats and drives their notices. Beat is safe for concurrent
// use, Run holds the only senders, and no notice is sent under the lock.
type Watcher struct {
	now     func() time.Time
	observe *health.Loop
	beats   map[string]*silence
	senders []*sender
	names   []string // of the services, in the order of senders and records
	keeper  *keeper
	// unusable is what is wrong for the whole run when the folder could not be used.
	unusable []health.Condition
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
// whose Run has not begun: one that observes and one for each service with a
// Notifier. The registration's error comes before anything is
// published. start is the start of the process, from which a beat without a
// memory counts, and now is the ongoing clock.
func New(beats []Beat, services []Service, loops *health.Loops, cadence Cadence, now func() time.Time, start time.Time, memory Memory) (*Watcher, error) {
	specs := make([]health.LoopSpec, 0, 1+len(services))
	specs = append(specs, health.LoopSpec{ID: "beat_observer", Lease: health.Lease{Interval: cadence.Tick, Cycles: 3}})
	for _, s := range services {
		if s.Notifier == nil {
			continue
		}
		specs = append(specs, health.LoopSpec{
			ID:    "notice_sender_" + strings.ReplaceAll(s.Name, "-", "_"),
			Lease: health.Lease{Interval: cadence.Tick, Cycles: 3, Timeout: cadence.SendBudget + noteWait, Attempts: 1},
		})
	}
	registered, err := loops.AddAll(specs...)
	if err != nil {
		return nil, err
	}
	w := &Watcher{observe: registered[0], now: now, beats: make(map[string]*silence, len(beats)), accepting: true}
	pulses := registered[1:]
	for _, s := range services {
		sender := &sender{w: w, Service: s, wake: make(chan struct{}, 1)}
		if s.Notifier != nil {
			sender.pulse, pulses = pulses[0], pulses[1:]
		}
		w.senders = append(w.senders, sender)
		w.names = append(w.names, s.Name)
		obs.InitService(s.Name)
	}
	if err := w.keep(&memory); err != nil {
		return nil, err
	}
	// Measured, not assumed: a slow start can already be past a deadline.
	built := now()
	for _, beat := range beats {
		b := &silence{id: beat.ID, deadline: beat.Deadline, repeat: beat.Repeat, since: start, lastSeen: start}
		for _, s := range w.senders {
			r := &record{silence: b}
			b.records, s.records = append(b.records, r), append(s.records, r)
			obs.InitOutageRecordsDropped(b.id, s.Name)
		}
		if kept, ok := memory.Restored[b.id]; ok {
			b.restore(&kept, w.names, built)
		}
		w.beats[b.id] = b
		obs.InitBeat(b.id, b.deadline, b.lastSeen)
		obs.SetBeatFresh(b.id, !b.overdue(built.Sub(b.since)))
	}
	return w, nil
}

// keep readies what stores the memory, or what is wrong when nothing can.
func (w *Watcher) keep(memory *Memory) (err error) {
	switch {
	case memory.Save != nil:
		w.keeper, err = newKeeper(func() error { return memory.Save(w.snapshot()) })
	case memory.Unusable != nil:
		w.unusable = []health.Condition{*notSaved(memory.Unusable)}
	}
	return err
}

// Conditions are what is wrong now, for the metrics page. None has an instance.
func (w *Watcher) Conditions(context.Context) ([]health.Condition, map[string][]string, error) {
	if w.keeper == nil {
		return w.unusable, nil, nil
	}
	return w.keeper.conditions(), nil, nil
}

// snapshot is every beat's memory and its date. The clock is read under the lock:
// a ping between the two would give its beat a negative silence.
func (w *Watcher) snapshot() (beats map[string]state.Beat, at time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()
	now := w.now()
	// An outage may have come due since the last look, and a stop follows no other.
	w.look(now)
	kept := make(map[string]state.Beat, len(w.beats))
	for id, b := range w.beats {
		kept[id] = b.keep(w.names, now)
	}
	return kept, now
}

// look looks at every beat. The caller holds w.mu.
func (w *Watcher) look(now time.Time) {
	for _, b := range w.beats {
		b.look(now)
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
	b, ok := w.beats[id]
	if !ok {
		return BeatUnknown
	}
	now := w.now()
	// An outage may have begun and ended between two looks of the observation loop.
	b.look(now)
	for i, r := range b.records {
		if o := r.running; o != nil {
			o.Observed, o.Silence, o.Restarted = now, now.Sub(b.since), b.restarted
			r.running, r.again = nil, false
			w.senders[i].end(r, o)
		}
	}
	b.since, b.lastSeen, b.restarted, b.counted = now, now, false, false
	// Under the lock, so an older ping cannot overwrite a newer one.
	obs.RecordBeat(id, now)
	obs.SetBeatFresh(id, true)
	w.keeper.pinged()
	return BeatRecorded
}

// end puts o among the beat's ended outages and wakes the sender. A full list
// loses the newest one: the old ones are the ones to act on. The caller holds
// w.mu.
func (s *sender) end(r *record, o *state.Outage) {
	if len(r.ended) >= state.MaxEnded {
		obs.RecordOutageRecordDropped(r.id, s.Name)
		s.w.dropped = append(s.w.dropped, droppedOutage{id: r.id, service: s.Name, Outage: *o})
		return
	}
	r.ended = append(r.ended, o)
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

// Pulses are what /healthz asks the Watcher: one health.Signal for each loop, and
// one for what it keeps.
type Pulses struct {
	// Observe is the observation loop: a lease of three ticks.
	Observe *health.Loop
	// Send are the sender loops, one for each service: a lease of three ticks plus
	// one delivery.
	Send []*health.Loop
	// Keep fails while nothing has reached the disk for two saves, and always
	// for a Memory that does not save.
	Keep health.Signal
}

// Pulses returns the signals for the probe checks that name them.
func (w *Watcher) Pulses() Pulses {
	p := Pulses{Observe: w.observe, Keep: health.SignalFunc(w.keeper.keeps)}
	for _, s := range w.senders {
		if s.pulse != nil {
			p.Send = append(p.Send, s.pulse)
		}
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
		if s.Notifier != nil {
			sending.Go(func() { s.send(ctx) })
		}
	}
	<-ctx.Done()
	sending.Wait()
	// Admission closes before the last snapshot, also when main has not done it.
	w.StopAccepting()
	<-observed
	w.logDropped()
	w.logStopped(w.keeper.stop())
	return nil
}

// observeBeats looks at every beat without sending anything, and publishes how
// long each service has waited, also one that is left out for a wrong setting.
func (w *Watcher) observeBeats() {
	w.mu.Lock()
	now := w.now()
	w.look(now)
	for _, s := range w.senders {
		var oldest time.Duration
		for _, r := range s.records {
			oldest = max(oldest, r.wait(now))
		}
		obs.RecordOldestWait(s.Name, oldest)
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
		slog.Warn("outage.record.dropped",
			"beat", dropped[i].id, "service", dropped[i].service, "waiting", state.MaxEnded, "silence", dropped[i].Silence.String(),
			"since", dropped[i].Started.UTC(), "recovered", dropped[i].Observed.UTC(),
			"retryable", false, "detail", "Too many ended outages wait for this service, so the end of the newest is never told")
	}
}

// logStopped reports the notices this process still owed. With a stored memory
// the next tocsin sends them. Without one the end of an outage is never told, and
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
		for _, r := range s.records {
			n := len(r.ended)
			if r.running != nil && r.running.Told != state.ToldNo {
				n++
			}
			if n > 0 {
				owed = append(owed, debt{beat: r.id, service: s.Name, outages: n})
				total += n
			}
		}
	}
	w.mu.Unlock()
	slog.Info("watch.loop.stopped", "owed_outages", total, "stored", stored)
	if stored {
		return
	}
	for _, d := range owed {
		if w.keeper != nil {
			slog.Warn("outage.records.unsaved", "beat", d.beat, "service", d.service, "outages", d.outages,
				"detail", "The last save failed, so tocsin may have forgotten these outages at its next start")
			continue
		}
		slog.Warn("outage.records.lost", "beat", d.beat, "service", d.service, "outages", d.outages, "retryable", false,
			"detail", "tocsin has no memory, so the end of these outages is never told")
	}
}
