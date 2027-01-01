package watch

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cplieger/go/health/v2"
	"go.escarcelle.dev/tocsin/internal/obs"
	"go.escarcelle.dev/tocsin/internal/state"
)

const deadline = 10 * time.Minute

// quietLoops is a health.Loops that logs nothing and never runs: its ticks still
// arrive, and nothing reads its verdict.
func quietLoops(t *testing.T) *health.Loops {
	t.Helper()
	quiet := slog.New(slog.DiscardHandler)
	loops, err := health.NewLoops(health.NewStatus(health.WithLogger(quiet)), health.LoopsOptions{Logger: quiet})
	if err != nil {
		t.Fatal(err)
	}
	return loops
}

func mustNew(t *testing.T, beats []Beat, n Notifier, tick time.Duration, now func() time.Time, memory Memory) *Watcher {
	t.Helper()
	w, err := New(beats, one(n), quietLoops(t), Cadence{Tick: tick, SendBudget: tick}, now, now(), memory)
	if err != nil {
		t.Fatal(err)
	}
	return w
}

// one is a single service behind n.
func one(n Notifier) []Service { return []Service{{Name: "chat", Notifier: n}} }

// fakeClock is a clock a test moves by hand.
type fakeClock struct {
	now time.Time
	mu  sync.Mutex
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 7, 23, 12, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// sent is one attempt the notifier saw.
type sent struct {
	kind    obs.Kind
	id      string
	outages []state.Outage
}

// fakeNotifier records every attempt. answer, when set, decides each one's
// outcome, and runs while the attempt is on its way.
type fakeNotifier struct {
	answer func(sent) error
	calls  []sent
	mu     sync.Mutex
}

func (n *fakeNotifier) take(s sent) error {
	n.mu.Lock()
	n.calls = append(n.calls, s)
	answer := n.answer
	n.mu.Unlock()
	if answer == nil {
		return nil
	}
	return answer(s)
}

func (n *fakeNotifier) BeatMissing(_ context.Context, id string, o state.Outage) error {
	return n.take(sent{obs.KindMissing, id, []state.Outage{o}})
}

func (n *fakeNotifier) BeatRecovered(_ context.Context, id string, o state.Outage) error {
	return n.take(sent{obs.KindRecovered, id, []state.Outage{o}})
}

func (n *fakeNotifier) BeatOutageHistory(_ context.Context, id string, outages []state.Outage) error {
	return n.take(sent{obs.KindHistory, id, slices.Clone(outages)})
}

func (n *fakeNotifier) setAnswer(answer func(sent) error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.answer = answer
}

// told returns the attempts since the last call, as "kind id silence" lines.
func (n *fakeNotifier) told() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	lines := []string{}
	for _, s := range n.calls {
		line := string(s.kind) + " " + s.id
		for _, o := range s.outages {
			line += " " + o.Silence.String()
			if s.kind == obs.KindHistory {
				line += "/" + o.Told.String()
			}
		}
		lines = append(lines, line)
	}
	n.calls = nil
	return lines
}

func (n *fakeNotifier) expect(t *testing.T, want ...string) {
	t.Helper()
	if want == nil {
		want = []string{}
	}
	if got := n.told(); !slices.Equal(got, want) {
		t.Errorf("notices = %q, want %q", got, want)
	}
}

func newTestWatcher(t *testing.T, beats ...Beat) (*Watcher, *fakeClock, *fakeNotifier) {
	t.Helper()
	clock, n := newFakeClock(), &fakeNotifier{}
	return mustNew(t, beats, n, time.Hour, clock.Now, Memory{}), clock, n
}

func exposition() string {
	rec := httptest.NewRecorder()
	obs.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	return rec.Body.String()
}

// series returns the value of one line of the exposition, such as
// `tocsin_beat_fresh{beat="a"}`.
func series(t *testing.T, name string) float64 {
	t.Helper()
	for line := range strings.Lines(exposition()) {
		if v, ok := strings.CutPrefix(line, name+" "); ok {
			f, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
			if err != nil {
				t.Fatal(err)
			}
			return f
		}
	}
	t.Fatalf("no series %s", name)
	return 0
}

// moved returns how far a counter has moved since the call: the registry is the
// process's, so a second run of a test starts where the first ended.
func moved(t *testing.T, name string) func() float64 {
	t.Helper()
	before := 0.0
	if strings.Contains(exposition(), name+" ") {
		before = series(t, name)
	}
	return func() float64 { return series(t, name) - before }
}

func beatFreshSeries(id string) bool {
	return strings.Contains(exposition(), `tocsin_beat_fresh{beat="`+id+`"}`)
}

// logText is what the default logger wrote since captureText.
type logText struct {
	buf bytes.Buffer
	mu  sync.Mutex
}

func (l *logText) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *logText) Text() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

func captureText(t *testing.T) *logText {
	t.Helper()
	l, old := &logText{}, slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(l, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	return l
}
