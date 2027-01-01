package state

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/cplieger/go/core/filesafe"
)

var saved = time.Date(2026, 12, 27, 20, 0, 0, 0, time.UTC)

func sample() map[string]Beat {
	seen := saved.Add(-3 * time.Hour)
	return map[string]Beat{
		"quiet": {LastSeen: seen, Silence: time.Minute},
		"busy": {
			LastSeen: seen, Silence: 2 * time.Hour,
			Services: map[string]Owed{
				"chat": {
					RemindIn: 5 * time.Minute, Running: new(ToldPerhaps),
					Ended: []Outage{
						{Started: seen.Add(-2 * time.Hour), Observed: seen.Add(-time.Hour), Silence: time.Hour, Told: ToldYes},
						{Started: seen.Add(-time.Hour), Observed: seen, Silence: time.Hour},
					},
				},
				"push": {Running: new(ToldPerhaps)},
			},
		},
	}
}

func mustOpen(t *testing.T, dir string) (*File, map[string]Beat) {
	t.Helper()
	f, beats, err := Open(t.Context(), dir)
	if err != nil {
		t.Fatalf("Open = %v", err)
	}
	return f, beats
}

func TestWhatWasSavedComesBack(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	f, beats := mustOpen(t, dir)
	if len(beats) != 0 {
		t.Errorf("a new folder holds %v, want nothing", beats)
	}
	want := sample()
	if err := f.Save(want, saved); err != nil {
		t.Fatal(err)
	}
	f.Close()

	f, got := mustOpen(t, dir)
	defer f.Close()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("read back %+v, want %+v", got, want)
	}
	info, err := os.Stat(filepath.Join(dir, fileName))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("mode of the file = %v, want 0600", info.Mode().Perm())
	}
}

// The file is a promise to later versions, so its form is pinned as text.
func TestTheFormOfTheFile(t *testing.T) {
	t.Parallel()
	const text = `{
  "saved_at": "2026-12-27T20:00:00Z",
  "beats": {
    "job": {
      "last_seen_at": "2026-12-27T17:00:00Z",
      "services": {
        "ntfy": {
          "running": "yes",
          "ended": [
            {
              "started_at": "2026-12-27T15:00:00Z",
              "ended_at": "2026-12-27T16:00:00Z",
              "silence_ns": 3600000000000,
              "told": "no",
              "restarted": true
            }
          ],
          "remind_in_ns": 1000000000
        }
      },
      "silence_ns": 7200000000000
    }
  },
  "version": 1
}
`
	seen := saved.Add(-3 * time.Hour)
	want := map[string]Beat{"job": {
		LastSeen: seen, Silence: 2 * time.Hour,
		Services: map[string]Owed{"ntfy": {
			Running: new(ToldYes), RemindIn: time.Second,
			Ended: []Outage{{Started: seen.Add(-2 * time.Hour), Observed: seen.Add(-time.Hour), Silence: time.Hour, Restarted: true}},
		}},
	}}
	got, err := encode(want, saved)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != text {
		t.Errorf("file =\n%s\nwant\n%s", got, text)
	}
	if beats, err := decode([]byte(text), saved.Add(staleAfter)); err != nil || !reflect.DeepEqual(beats, want) {
		t.Errorf("decode = %+v, %v, want %+v", beats, err, want)
	}
}

// Saves can fail for days. What such a file says of a running outage is then
// told again, because the beat can have come back meanwhile.
func TestAnOldFileIsNotSureWhatWasTold(t *testing.T) {
	t.Parallel()
	for told, want := range map[Told]Told{ToldNo: ToldNo, ToldPerhaps: ToldPerhaps, ToldYes: ToldPerhaps} {
		for _, off := range []time.Duration{staleAfter + time.Second, -time.Second} {
			data, err := encode(map[string]Beat{"job": {LastSeen: saved, Services: map[string]Owed{"chat": {Running: &told}}}, "quiet": {LastSeen: saved}}, saved)
			if err != nil {
				t.Fatal(err)
			}
			beats, err := decode(data, saved.Add(off))
			if err != nil {
				t.Fatal(err)
			}
			if got := *beats["job"].Services["chat"].Running; got != want {
				t.Errorf("told %s in a file %s away reads as %s, want %s", told, off, got, want)
			}
			if len(beats["quiet"].Services) != 0 {
				t.Error("a beat without an outage got one")
			}
		}
	}
}

func TestAnAbsentFolderIsNoEmptyMemory(t *testing.T) {
	t.Parallel()
	none, _, err := Open(t.Context(), filepath.Join(t.TempDir(), "absent"))
	if err == nil {
		t.Error("Open of an absent folder gave a memory")
	}
	none.Close()
}

func TestABrokenFileIsSetAsideAndBeginsAnew(t *testing.T) {
	t.Parallel()
	for name, content := range map[string]string{
		"cut off":            `{"saved_at": "2026-12-27T20:00:00Z", "beats": {"jo`,
		"empty":              "",
		"another form":       `{"beats": []}`,
		"no version":         `{"beats": {}}`,
		"a word for told":    `{"version": 1, "saved_at": "2026-12-27T20:00:00Z", "beats": {"a": {"last_seen_at": "2026-12-27T17:00:00Z", "services": {"x": {"running": "maybe"}}}}}`,
		"a negative silence": `{"version": 1, "saved_at": "2026-12-27T20:00:00Z", "beats": {"a": {"last_seen_at": "2026-12-27T17:00:00Z", "silence_ns": -1}}}`,
		"a silence too long": `{"version": 1, "saved_at": "2026-12-27T20:00:00Z", "beats": {"a": {"last_seen_at": "2026-12-27T17:00:00Z", "silence_ns": 9000000000000000000}}}`,
		"no date":            `{"version": 1, "saved_at": "2026-12-27T20:00:00Z", "beats": {"a": {"silence_ns": 1}}}`,
		"an end without one": `{"version": 1, "saved_at": "2026-12-27T20:00:00Z", "beats": {"a": {"last_seen_at": "2026-12-27T17:00:00Z", "services": {"x": {"ended": [{"started_at": "2026-12-27T17:00:00Z"}]}}}}}`,
		"too many ended":     `{"version": 1, "saved_at": "2026-12-27T20:00:00Z", "beats": {"a": {"last_seen_at": "2026-12-27T17:00:00Z", "services": {"x": {"ended": [` + strings.TrimSuffix(strings.Repeat(`{"started_at": "2026-12-27T17:00:00Z", "ended_at": "2026-12-27T18:00:00Z"},`, MaxEnded+1), ",") + `]}}}}}`,
		"no beats":           `{"version": 1, "saved_at": "2026-12-27T20:00:00Z"}`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			write(t, dir, fileName, content)
			older := fileName + ".unreadable-20261227T190000Z"
			write(t, dir, older, "an older one")
			f, beats := mustOpen(t, dir)
			defer f.Close()
			if len(beats) != 0 {
				t.Errorf("beats = %v, want none", beats)
			}
			aside, err := filepath.Glob(filepath.Join(dir, fileName+".unreadable-*"))
			if err != nil || len(aside) != 2 {
				t.Fatalf("files set aside = %v, %v, want the older one and the new one", aside, err)
			}
			for _, path := range aside {
				want := content
				if filepath.Base(path) == older {
					want = "an older one"
				}
				if got := read(t, dir, filepath.Base(path)); got != want {
					t.Errorf("%s holds %q, want %q", path, got, want)
				}
			}
			if err := f.Save(sample(), saved); err != nil {
				t.Errorf("Save after a broken file = %v", err)
			}
		})
	}
}

// Each start of a tocsin on a failing disk would else fill it.
func TestTheSixthBrokenFileStays(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	for i := range 5 {
		write(t, dir, fmt.Sprintf("%s.unreadable-2026122%dT190000Z", fileName, i), "an older one")
	}
	write(t, dir, fileName, "broken")
	before := listing(t, dir)
	f, beats, err := Open(t.Context(), dir)
	if err == nil || beats != nil {
		t.Errorf("Open = %v, %v, want an error and no memory", beats, err)
	}
	f.Close()
	if after := listing(t, dir); after != before {
		t.Errorf("the folder changed from %q to %q", before, after)
	}
}

// A tocsin that cannot use the file still watches, so it holds the folder too.
func TestAFileThatCannotBeUsedStillKeepsASecondTocsinOut(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, fileName), []byte(`{"version": 9}`), 0o600); err != nil {
		t.Fatal(err)
	}
	first, _, err := Open(t.Context(), dir)
	if err == nil || first == nil {
		t.Fatalf("Open of a newer file = %v, %v, want an error and the held folder", first, err)
	}
	if _, _, err := Open(t.Context(), dir); !errors.Is(err, filesafe.ErrLeaseHeld) {
		t.Errorf("a second Open = %v, want filesafe.ErrLeaseHeld", err)
	}
	first.Close()
	again, _, err := Open(t.Context(), dir)
	if err == nil || errors.Is(err, filesafe.ErrLeaseHeld) {
		t.Errorf("Open after Close = %v, want the fault of the file alone", err)
	}
	again.Close()
}

// Whatever tocsin cannot judge stays as it is.
func TestAFolderTocsinCannotUseIsLeftAlone(t *testing.T) {
	t.Parallel()
	newer := `{"version": 2, "beats": {}}`
	for name, prepare := range map[string]func(t *testing.T, dir string){
		"a file far too large":       func(t *testing.T, dir string) { write(t, dir, fileName, strings.Repeat(" ", maxFileBytes+1)) },
		"a file from a newer tocsin": func(t *testing.T, dir string) { write(t, dir, fileName, newer) },
		"a link": func(t *testing.T, dir string) {
			write(t, dir, "elsewhere", "{")
			if err := os.Symlink("elsewhere", filepath.Join(dir, fileName)); err != nil {
				t.Fatal(err)
			}
		},
		"a folder in its place": func(t *testing.T, dir string) {
			if err := os.Mkdir(filepath.Join(dir, fileName), 0o700); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			prepare(t, dir)
			before := listing(t, dir)
			f, _, err := Open(t.Context(), dir)
			if err == nil {
				f.Close()
				t.Fatal("Open took it")
			}
			if strings.Contains(err.Error(), dir) {
				t.Errorf("error = %v, want one that names no path", err)
			}
			if after := listing(t, dir); after != before {
				t.Errorf("the folder changed from %q to %q", before, after)
			}
		})
	}
}

func TestASecondTocsinIsRefusedUntilTheFirstEnds(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	first, _ := mustOpen(t, dir)
	if _, _, err := Open(t.Context(), dir); !errors.Is(err, filesafe.ErrLeaseHeld) {
		t.Errorf("a second Open = %v, want ErrLeaseHeld", err)
	}
	first.Close()
	second, _ := mustOpen(t, dir)
	second.Close()
}

func TestSaveReportsAFolderThatIsGone(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(t.TempDir(), "state")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	f, _ := mustOpen(t, dir)
	defer f.Close()
	if err := os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	if err := f.Save(sample(), saved); err == nil {
		t.Error("Save into a folder that is gone = nil, want an error")
	}
}

func TestLongest(t *testing.T) {
	t.Parallel()
	if got := Longest(nil); got != 0 {
		t.Errorf("Longest(nil) = %s, want 0", got)
	}
	if got := Longest([]Outage{{Silence: time.Minute}, {Silence: time.Hour}, {Silence: time.Second}}); got != time.Hour {
		t.Errorf("Longest = %s, want 1h", got)
	}
}

// FuzzDecode gives decode what a damaged disk or a curious hand can leave. What
// it accepts is within every bound the watcher relies on, and comes back the
// same after a save.
func FuzzDecode(f *testing.F) {
	good, err := encode(sample(), saved)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(good)
	f.Add(good[:len(good)/2])
	f.Add([]byte(`{"version": 1, "saved_at": "2026-12-27T20:00:00Z", "beats": {"": {"last_seen_at": "0001-01-02T00:00:00Z", "services": {"": {}}}}}`))
	f.Add([]byte(`{"version": 1, "version": 2, "beats": null}`))
	f.Add([]byte(`{"version": 1e0, "beats": {"a": null}}`))
	f.Fuzz(func(t *testing.T, data []byte) {
		known, err := decode(data, saved)
		if err != nil {
			return
		}
		for id, b := range known {
			if b.Silence < 0 || b.Silence > maxSilence || b.LastSeen.IsZero() {
				t.Fatalf("decode accepted %q: %+v", id, b)
			}
			for service, owed := range b.Services {
				if owed.RemindIn < 0 || len(owed.Ended) > MaxEnded {
					t.Fatalf("decode accepted %q for %q: %+v", id, service, owed)
				}
			}
		}
		again, err := encode(known, saved)
		if err != nil {
			t.Skip() // a year json cannot write
		}
		if back, err := decode(again, saved); err != nil || len(back) != len(known) {
			t.Fatalf("a saved memory does not read back: %v", err)
		}
	})
}

func write(t *testing.T, dir, name, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func read(t *testing.T, dir, name string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// listing is every name in dir with its type and content, the lock file aside.
func listing(t *testing.T, dir string) string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	for _, e := range entries {
		if e.Name() == lockName {
			continue
		}
		b.WriteString(e.Name() + " " + e.Type().String())
		if e.Type().IsRegular() {
			b.WriteString(" " + read(t, dir, e.Name()))
		}
		b.WriteString("\n")
	}
	return b.String()
}
