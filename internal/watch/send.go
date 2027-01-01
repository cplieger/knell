package watch

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/cplieger/go/health/v2"
	"go.escarcelle.dev/tocsin/internal/obs"
	"go.escarcelle.dev/tocsin/internal/state"
)

// sender brings one service everything it has to be told. Watcher.mu guards its
// records.
type sender struct {
	w     *Watcher
	pulse *health.Loop
	// records has one for each beat.
	records []*record
	// wake says that a beat came back, ahead of the next tick.
	wake chan struct{}
	Service
	// failures counts the failed attempts since a notice arrived or nothing was
	// due, and refusals those at the end of them that keyRefused.
	failures, refusals int
}

// notice is the one thing a beat has to tell next.
type notice struct {
	st   *record
	kind obs.Kind
	// about are the outages it reports: the running one, or ended ones.
	about    []*state.Outage
	reminder bool
}

// due returns what the beat has to tell at now, nil for nothing. The running
// outage goes first, so an old notice the service keeps refusing can never hold
// it up. Its reminders take turns with the old ones.
func (r *record) due(now time.Time) *notice {
	running := r.running
	late := running != nil && r.overdue(now.Sub(r.since))
	remind := late && r.repeat > 0 && !now.Before(r.remindAt)
	switch {
	case late && running.Told != state.ToldYes:
		return &notice{st: r, kind: obs.KindMissing, about: []*state.Outage{running}}
	case remind && (len(r.ended) == 0 || !r.reminded):
		return &notice{st: r, kind: obs.KindMissing, about: []*state.Outage{running}, reminder: true}
	case len(r.ended) == 1 && running == nil && r.ended[0].Told == state.ToldYes:
		return &notice{st: r, kind: obs.KindRecovered, about: []*state.Outage{r.ended[0]}}
	case len(r.ended) > 0:
		// In the past tense, because the beat may be missing again by now.
		return &notice{st: r, kind: obs.KindHistory, about: append([]*state.Outage(nil), r.ended...)}
	}
	return nil
}

// wait is how long the oldest thing the service has yet to hear of this beat has
// waited at now, counted from when it was due, also over a restart.
func (r *record) wait(now time.Time) time.Duration {
	var long time.Duration
	if r.running != nil && r.overdue(now.Sub(r.since)) {
		switch {
		case r.running.Told != state.ToldYes:
			long = now.Sub(r.since) - r.deadline
		case r.repeat > 0:
			long = max(0, now.Sub(r.remindAt))
		}
	}
	if len(r.ended) > 0 {
		long = max(long, now.Sub(r.ended[0].Observed))
	}
	return long
}

// before orders two beats' notices: the beat that has waited longest since its
// last attempt goes first, then the older outage.
func (n *notice) before(other *notice) bool {
	if c := n.st.lastAttempt.Compare(other.st.lastAttempt); c != 0 {
		return c < 0
	}
	return n.about[0].Started.Before(other.about[0].Started)
}

// next takes the notice to attempt now, nil when nothing is due.
func (s *sender) next() *notice {
	s.w.mu.Lock()
	defer s.w.mu.Unlock()
	now := s.w.now()
	s.w.look(now)
	var first *notice
	for _, r := range s.records {
		if n := r.due(now); n != nil && (first == nil || n.before(first)) {
			first = n
		}
	}
	if first != nil {
		first.st.lastAttempt, first.st.reminded = now, first.reminder
	}
	return first
}

// The wait after a failed attempt grows to one tick, and to refusedWait while the
// service refuses the key or the address, which only the operator can mend. All
// beats share it, because they share the service. One the service asks for is held
// to longestWait, so its answer cannot silence tocsin for an hour.
const (
	firstRetry  = 2 * time.Second
	longestWait = time.Minute
	refusedWait = 5 * time.Minute
)

// retryDelay is the wait after the failures-th failed attempt in a row, of which
// the last refusals were a no to the key or the address.
func retryDelay(err error, failures, refusals int) time.Duration {
	if hint, ok := errors.AsType[interface {
		error
		RetryAfter() time.Duration
	}](err); ok && hint.RetryAfter() > 0 {
		return min(hint.RetryAfter(), longestWait)
	}
	switch {
	case refusals > 2:
		return min(DefaultTick<<min(refusals-3, 5), refusedWait)
	case failures > 2:
		return DefaultTick
	}
	return time.Duration(failures) * firstRetry
}

// keyRefused reports whether the service does not take the key or the address.
func keyRefused(err error) bool {
	refused, ok := errors.AsType[interface {
		error
		KeyRefused() bool
	}](err)
	return ok && refused.KeyRefused()
}

// send delivers what is due at each tick and whenever a beat comes back, until
// ctx ends. After a failure it sends nothing until the wait is over.
func (s *sender) send(ctx context.Context) {
	var retry <-chan time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-retry:
			retry = nil
		case <-s.wake:
		case <-s.pulse.C():
		}
		if retry == nil {
			if err := s.sendDue(ctx); err != nil {
				s.failures++
				if keyRefused(err) {
					s.refusals++
				} else {
					s.refusals = 0
				}
				retry = time.After(retryDelay(err, s.failures, s.refusals))
			} else {
				s.failures, s.refusals = 0, 0
			}
		}
		s.pulse.Beat()
	}
}

// sendDue delivers one notice after the other until nothing is due, an attempt
// fails or ctx ends. It chooses anew before each one.
func (s *sender) sendDue(ctx context.Context) error {
	for ctx.Err() == nil {
		// The lease covers one notice, not the whole round.
		s.pulse.Beat()
		n := s.next()
		if n == nil {
			return nil
		}
		if err := s.deliver(ctx, n); err != nil {
			return err
		}
	}
	return nil
}

func (s *sender) deliver(ctx context.Context, n *notice) error {
	reported, ok := s.w.prepare(ctx, n)
	if !ok {
		return nil
	}
	var err error
	switch n.kind {
	case obs.KindMissing:
		err = s.Notifier.BeatMissing(ctx, n.st.id, reported[0])
	case obs.KindRecovered:
		err = s.Notifier.BeatRecovered(ctx, n.st.id, reported[0])
	default:
		err = s.Notifier.BeatOutageHistory(ctx, n.st.id, reported)
	}
	s.w.settle(n, err == nil)
	s.logAttempt(n, reported, err)
	if err == nil {
		s.failures, s.refusals = 0, 0
	}
	return err
}

// prepare returns what the notice says as of now. Before the first notice of a
// running outage it marks the outage as perhaps told and has that stored, so a
// tocsin that is killed in between tells of it again. It reports false when the
// beat has pinged meanwhile or tocsin is stopping, and then nothing is sent.
func (w *Watcher) prepare(ctx context.Context, n *notice) ([]state.Outage, bool) {
	o := n.about[0]
	missing := n.kind == obs.KindMissing
	w.mu.Lock()
	before := o.Told
	if missing {
		o.Told = max(before, state.ToldPerhaps)
	}
	w.mu.Unlock()
	if missing && before == state.ToldNo && !w.keeper.store(ctx) && ctx.Err() == nil {
		slog.Warn("state.store.slow", "beat", n.st.id, "effect", "a missing notice goes out before it is noted in the state file")
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if missing && (n.st.running != o || ctx.Err() != nil) {
		o.Told = before
		w.keeper.changed()
		return nil, false
	}
	reported := make([]state.Outage, len(n.about))
	for i, about := range n.about {
		reported[i] = *about
	}
	if missing {
		reported[0] = n.st.live(o, w.now())
	}
	return reported, true
}

// settle writes the answer to the outages the notice was about, also when a ping
// has ended the running one meanwhile.
func (w *Watcher) settle(n *notice, delivered bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	st := n.st
	switch {
	case n.kind != obs.KindMissing && delivered:
		// A ping can only have added at the end.
		st.ended = st.ended[len(n.about):]
	case delivered:
		n.about[0].Told = state.ToldYes
		if st.running == n.about[0] {
			st.remindAt = w.now().Add(st.repeat)
		}
	case n.kind == obs.KindHistory:
		for _, o := range n.about {
			o.Told = max(o.Told, state.ToldPerhaps)
		}
	}
	w.keeper.changed()
}

// logAttempt logs and counts one attempt. A failed notice is always tried again
// while tocsin runs. After a stop only a stored one is, so an abandoned notice is
// retryable when tocsin has a memory. A reminder is never a loss.
func (s *sender) logAttempt(n *notice, reported []state.Outage, err error) {
	attrs := []any{
		"beat", n.st.id, "service", s.Name, "kind", string(n.kind), "reminder", n.reminder, "outages", len(reported),
		"silence", state.Longest(reported).String(),
	}
	switch {
	case err == nil:
		obs.RecordNotificationSent(s.Name, n.kind)
		slog.Info("notice.message.delivered", attrs...)
	case errors.Is(err, context.Canceled):
		slog.Info("notice.message.abandoned", append(attrs, "retryable", s.w.keeper != nil || n.reminder, "detail", "tocsin stops before the service has answered")...)
	default:
		obs.RecordNotificationFailed(s.Name, n.kind)
		slog.Error("notice.message.failed", append(attrs, "error", err, "retryable", true, "detail", "tocsin tries again")...)
	}
}
