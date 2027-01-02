package watch

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/cplieger/go/core/filesafe"
	"github.com/cplieger/go/health/v2"

	"go.escarcelle.dev/tocsin/internal/obs"
)

const (
	// The memory is written at once when what was told changes, at most every
	// pingEvery for pings, and every idleEvery anyway, so a stored silence is
	// never much shorter than the real one.
	firstStore = 10 * time.Second
	pingEvery  = 5 * time.Second
	idleEvery  = time.Minute
	// noteWait is how long a missing notice waits for the disk.
	noteWait = 2 * time.Second
	// unkeptAfter is past the second save in a row that failed or never came back.
	unkeptAfter = 2*idleEvery + noteWait
)

// keeper writes the watcher's memory in a goroutine of its own, so a slow disk
// holds up neither a ping nor a notice. A nil keeper keeps nothing.
type keeper struct {
	save  func() error
	ping  chan struct{}
	now   chan struct{}
	asked chan chan struct{}
	quit  chan struct{}
	done  chan struct{}
	// said writes what is wrong into the log. The goroutine alone calls it.
	said *health.ConditionLog
	// wrong is what the last save failed with, nil after a good one.
	wrong atomic.Pointer[health.Condition]
	// kept is when the last good save ended, at first when run began.
	kept atomic.Pointer[time.Time]
}

func newKeeper(save func() error) (*keeper, error) {
	said, err := health.NewConditionLog(obs.Codes, health.ConditionLogOptions{Detail: conditionDetail})
	if err != nil {
		return nil, err
	}
	return &keeper{
		save: save, said: said,
		ping: make(chan struct{}, 1), now: make(chan struct{}, 1), asked: make(chan chan struct{}),
		quit: make(chan struct{}), done: make(chan struct{}),
	}, nil
}

// conditionDetail is what the condition with this code means for whoever runs tocsin.
func conditionDetail(code string) string {
	if code == obs.CondStateNotSaved {
		return "tocsin watches on from memory and keeps trying. A restart now would go back to the last state it saved, or forget everything when the folder is gone."
	}
	return ""
}

func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// pinged has a ping stored soon.
func (k *keeper) pinged() {
	if k != nil {
		signal(k.ping)
	}
}

// changed has a change of what was told stored at once.
func (k *keeper) changed() {
	if k != nil {
		signal(k.now)
	}
}

// store has everything stored and waits for it, for at most noteWait. It reports
// whether the write came to its end. A nil keeper has nothing to wait for.
func (k *keeper) store(ctx context.Context) bool {
	if k == nil {
		return true
	}
	ctx, cancel := context.WithTimeout(ctx, noteWait)
	defer cancel()
	written := make(chan struct{})
	select {
	case k.asked <- written:
	case <-ctx.Done():
		return false
	}
	select {
	case <-written:
		return true
	case <-ctx.Done():
		return false
	}
}

func (k *keeper) start() {
	if k != nil {
		go k.run()
	}
}

// keeps reports whether what tocsin knows reaches the disk. A nil keeper keeps
// nothing, and one that has not started has missed nothing yet.
func (k *keeper) keeps() bool {
	if k == nil {
		return false
	}
	at := k.kept.Load()
	return at == nil || time.Since(*at) <= unkeptAfter
}

func (k *keeper) keptNow() {
	now := time.Now()
	k.kept.Store(&now)
}

// stop has everything stored a last time and reports whether that went well.
func (k *keeper) stop() bool {
	if k == nil {
		return false
	}
	close(k.quit)
	<-k.done
	return k.wrong.Load() == nil
}

// conditions are what is wrong with the memory now.
func (k *keeper) conditions() []health.Condition {
	if k == nil {
		return nil
	}
	if c := k.wrong.Load(); c != nil {
		return []health.Condition{*c}
	}
	return nil
}

func (k *keeper) run() {
	defer close(k.done)
	k.keptNow()
	timer := time.NewTimer(firstStore)
	defer timer.Stop()
	due := time.Now().Add(firstStore)
	var last time.Time
	for {
		select {
		case <-k.quit:
			k.write()
			return
		case <-k.ping:
			if soon := last.Add(pingEvery); soon.Before(due) {
				due = soon
				timer.Reset(time.Until(due))
			}
			continue
		case written := <-k.asked:
			k.write()
			close(written)
		case <-k.now:
			k.write()
		case <-timer.C:
			k.write()
		}
		last = time.Now()
		due = last.Add(idleEvery)
		timer.Reset(idleEvery)
	}
}

func (k *keeper) write() {
	err := k.save()
	if err == nil {
		k.keptNow()
		obs.RecordStateSaved(time.Now())
		k.wrong.Store(nil)
	} else {
		was, now := k.wrong.Load(), notSaved(err)
		if was != nil {
			now.Since = was.Since
		}
		if was == nil || reasonOf(was) != reasonOf(now) {
			// The line of the condition has the reason alone.
			slog.Warn("state.file.unwritten", "error", err)
		}
		k.wrong.Store(now)
	}
	k.said.Record(k.conditions())
}

func notSaved(err error) *health.Condition {
	c := &health.Condition{Code: obs.CondStateNotSaved, Level: health.LevelProblem, Since: time.Now().UTC().Truncate(time.Second)}
	c.Facts.SetText(obs.FactReason, unsavedReason(err))
	return c
}

func reasonOf(c *health.Condition) string {
	reason, _ := c.Facts.Text(obs.FactReason)
	return reason
}

func unsavedReason(err error) obs.UnsavedReason {
	switch filesafe.CauseOf(err) {
	case filesafe.CauseFull:
		return obs.UnsavedFull
	case filesafe.CausePermission, filesafe.CauseNotOwned:
		return obs.UnsavedNoAccess
	case filesafe.CauseReadOnly:
		return obs.UnsavedReadOnly
	case filesafe.CauseNotFound:
		return obs.UnsavedMissing
	default:
		return obs.UnsavedOther
	}
}
