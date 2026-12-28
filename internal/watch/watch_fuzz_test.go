package watch

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cplieger/knell/internal/obs"
	"github.com/cplieger/knell/internal/state"
)

// FuzzOutagesAreTold drives one beat with a stream of pings, silences, looks,
// sends, webhook faults and restarts. A plain model beside it counts the outages
// that began and ended. Whatever the order, each is told once the webhook works:
// a running one as missing, an ended one as back or as history, and no notice
// calls a beat missing that is on time.
func FuzzOutagesAreTold(f *testing.F) {
	f.Add("pAsps")
	f.Add("fpAsAspAsoss")
	f.Add("ApApAposAs")
	f.Add("fAspAspRos")
	f.Add("AfsRpsoAs")
	f.Add("AsRRpfsRos")
	f.Add("hAshpAsps")
	f.Add(strings.Repeat("Ap", state.MaxEnded+2) + "sAs")
	f.Fuzz(func(t *testing.T, ops string) {
		if len(ops) > 200 {
			t.Skip()
		}
		const id = "fuzz"
		clock, n := newFakeClock(), &fakeNotifier{}
		repeat := time.Duration(0)
		memory := Memory{}
		build := func() *Watcher {
			return mustNew(t, []Beat{{ID: id, Deadline: deadline, Repeat: repeat}}, n, time.Hour, clock.Now, memory)
		}
		w := build()

		var ended []time.Duration // ended and not told
		silence, open, told, down := time.Duration(0), false, false, false
		look := func() {
			if silence > deadline {
				open = true
			}
		}
		n.answer = func(s sent) error {
			var err error
			switch {
			case s.kind == obs.KindMissing:
				if silence <= deadline || s.outages[0].Silence != silence {
					t.Fatalf("ops %q: told missing for %s, silent for %s", ops, s.outages[0].Silence, silence)
				}
			case open && !told:
				t.Fatalf("ops %q: %s went before the running outage", ops, s.kind)
			default:
				got := make([]time.Duration, len(s.outages))
				for i, o := range s.outages {
					got[i] = o.Silence
				}
				if !slices.Equal(got, ended) {
					t.Fatalf("ops %q: %s told %v, waiting are %v", ops, s.kind, got, ended)
				}
			}
			if down {
				err = errors.New("discord down")
			} else if s.kind == obs.KindMissing {
				told = true
			} else {
				ended = nil
			}
			return err
		}
		for _, op := range ops {
			switch op {
			case 'p':
				look()
				w.Beat(id)
				if open && len(ended) < state.MaxEnded {
					ended = append(ended, silence)
				}
				silence, open, told = 0, false, false
			case 'A':
				clock.Advance(deadline + time.Minute)
				silence += deadline + time.Minute
			case 'a':
				clock.Advance(deadline / 3)
				silence += deadline / 3
			case 'l':
				w.observeBeats()
				look()
			case 's':
				look()
				_ = w.senders[0].sendDue(t.Context())
				if !down && (open && !told || len(ended) > 0) {
					t.Fatalf("ops %q: a working webhook left open=%t told=%t ended=%v", ops, open, told, ended)
				}
			case 'R':
				// A restart after an hour without knell.
				restored, _ := w.snapshot()
				memory = Memory{Restored: restored}
				look()
				clock.Advance(time.Hour)
				w = build()
			case 'h':
				repeat = time.Hour - repeat
			case 'f':
				down = true
			case 'o':
				down = false
			}
		}
	})
}

// FuzzBeatIDMintsNoSeriesForUnconfiguredID fuzzes the id webapi hands over from
// the request path. It becomes a label value, so the configured set is all that
// stands between a path and unbounded label cardinality.
func FuzzBeatIDMintsNoSeriesForUnconfiguredID(f *testing.F) {
	const probe = "fuzz-id-boundary-probe"
	for _, id := range []string{probe, "", "a/b", "api\nx", `api"x`, "api\x00", strings.Repeat("x", 300), `knell_beat_fresh{beat="injected"} 1`} {
		f.Add(id)
	}
	f.Fuzz(func(t *testing.T, id string) {
		w, _, _ := newTestWatcher(t, Beat{ID: probe, Deadline: deadline})
		before := exposition()
		want := BeatUnknown
		if id == probe {
			want = BeatRecorded
		}
		if got := w.Beat(id); got != want {
			t.Fatalf("Beat(%q) = %v, want %v", id, got, want)
		}
		if after := exposition(); strings.Count(after, "\n") != strings.Count(before, "\n") {
			t.Fatalf("Beat(%q) changed the number of series", id)
		}
	})
}
