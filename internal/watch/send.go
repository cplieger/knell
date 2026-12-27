package watch

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/cplieger/knell/internal/obs"
	"github.com/cplieger/knell/internal/state"
)

// notice is the one thing a beat has to tell next.
type notice struct {
	st   *beatState
	kind obs.Kind
	// about are the outages it reports: the running one, or ended ones.
	about    []*state.Outage
	reminder bool
}

// due returns what the beat has to tell at now, nil for nothing. The running
// outage goes first, so an old notice the channel keeps refusing can never hold
// it up. Its reminders take turns with the old ones.
func (st *beatState) due(now time.Time) *notice {
	r := st.running
	late := r != nil && st.overdue(now.Sub(st.since))
	remind := late && st.repeat > 0 && !now.Before(st.remindAt)
	switch {
	case late && r.Told != state.ToldYes:
		return &notice{st: st, kind: obs.KindMissing, about: []*state.Outage{r}}
	case remind && (len(st.ended) == 0 || !st.reminded):
		return &notice{st: st, kind: obs.KindMissing, about: []*state.Outage{r}, reminder: true}
	case len(st.ended) == 1 && r == nil && st.ended[0].Told == state.ToldYes:
		return &notice{st: st, kind: obs.KindRecovered, about: []*state.Outage{st.ended[0]}}
	case len(st.ended) > 0:
		// In the past tense, because the beat may be missing again by now.
		return &notice{st: st, kind: obs.KindHistory, about: append([]*state.Outage(nil), st.ended...)}
	}
	return nil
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
func (w *Watcher) next() *notice {
	w.mu.Lock()
	defer w.mu.Unlock()
	now := w.now()
	var first *notice
	for _, st := range w.beats {
		st.observe(now)
		if n := st.due(now); n != nil && (first == nil || n.before(first)) {
			first = n
		}
	}
	if first != nil {
		first.st.lastAttempt, first.st.reminded = now, first.reminder
	}
	return first
}

// The wait after a failed attempt grows to one tick. All beats share it, because
// they share the webhook. One the channel asks for is held to longestWait, so its
// answer cannot silence knell for an hour.
const (
	firstRetry  = 2 * time.Second
	longestWait = time.Minute
)

func retryDelay(err error, failures int) time.Duration {
	if hint, ok := errors.AsType[interface {
		error
		RetryAfter() time.Duration
	}](err); ok && hint.RetryAfter() > 0 {
		return min(hint.RetryAfter(), longestWait)
	}
	if failures > 2 {
		return DefaultTick
	}
	return time.Duration(failures) * firstRetry
}

// send delivers what is due at each tick and whenever a beat comes back, until
// ctx ends. After a failure it sends nothing until the wait is over.
func (w *Watcher) send(ctx context.Context) {
	var retry <-chan time.Time
	failures := 0
	for {
		select {
		case <-ctx.Done():
			return
		case <-retry:
			retry = nil
		case <-w.wake:
		case <-w.pulses.Send.C():
		}
		if retry == nil {
			if err := w.sendDue(ctx); err != nil {
				failures++
				retry = time.After(retryDelay(err, failures))
			} else {
				failures = 0
			}
		}
		w.pulses.Send.Beat()
	}
}

// sendDue delivers one notice after the other until nothing is due, an attempt
// fails or ctx ends. It chooses anew before each one.
func (w *Watcher) sendDue(ctx context.Context) error {
	for ctx.Err() == nil {
		// The lease covers one notice, not the whole round.
		w.pulses.Send.Beat()
		n := w.next()
		if n == nil {
			return nil
		}
		if err := w.deliver(ctx, n); err != nil {
			return err
		}
	}
	return nil
}

func (w *Watcher) deliver(ctx context.Context, n *notice) error {
	reported, ok := w.prepare(ctx, n)
	if !ok {
		return nil
	}
	var err error
	switch n.kind {
	case obs.KindMissing:
		err = w.notifier.BeatMissing(ctx, n.st.id, reported[0])
	case obs.KindRecovered:
		err = w.notifier.BeatRecovered(ctx, n.st.id, reported[0])
	default:
		err = w.notifier.BeatOutageHistory(ctx, n.st.id, reported)
	}
	w.settle(n, err == nil)
	logAttempt(n, reported, err, w.keeper != nil)
	return err
}

// prepare returns what the notice says as of now. Before the first notice of a
// running outage it marks the outage as perhaps told and has that stored, so a
// knell that is killed in between tells of it again. It reports false when the
// beat has pinged meanwhile or knell is stopping, and then nothing is sent.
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
// while knell runs. After a stop only a stored one is, so an abandoned notice is
// retryable when stored says that there is a memory. A reminder is never a loss.
func logAttempt(n *notice, reported []state.Outage, err error, stored bool) {
	attrs := []any{
		"beat", n.st.id, "kind", string(n.kind), "reminder", n.reminder, "outages", len(reported),
		"silence", state.Longest(reported).String(),
	}
	switch {
	case err == nil:
		obs.RecordNotificationSent(n.kind)
		slog.Info("notice delivered", attrs...)
	case errors.Is(err, context.Canceled):
		slog.Info("notice abandoned, shutting down", append(attrs, "retryable", stored || n.reminder)...)
	default:
		obs.RecordNotificationFailed(n.kind)
		slog.Error("notice failed, it will be tried again", append(attrs, "error", err, "retryable", true)...)
	}
}
