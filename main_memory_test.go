package main

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.escarcelle.dev/tocsin/internal/obs"
	"go.escarcelle.dev/tocsin/internal/state"
)

// captureText sends the default logger to a buffer until the test ends and
// returns what it holds.
func captureText(t *testing.T) func() string {
	t.Helper()
	logs, old := &runLog{}, slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(logs, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	return logs.String
}

// useStateDir points tocsin at dir for one test.
func useStateDir(t *testing.T, dir string) {
	t.Helper()
	old := stateDir
	stateDir = dir
	t.Cleanup(func() { stateDir = old })
}

// TestOpenMemory gives each folder an operator can mount, and
// pins what tocsin remembers with it and which line says so.
func TestOpenMemory(t *testing.T) {
	// Not parallel: stateDir and the default logger are global.
	good := t.TempDir()
	f, _, err := state.Open(t.Context(), good)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Save(map[string]state.Beat{"job": {LastSeen: time.Now(), Silence: time.Hour}}, time.Now()); err != nil {
		t.Fatal(err)
	}
	f.Close()
	newer := t.TempDir()
	if err := os.WriteFile(filepath.Join(newer, "state.json"), []byte(`{"version": 9}`), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		dir      string
		log      string
		restored int
		saves    bool
	}{
		"good":     {dir: good, log: "level=INFO msg=state.file.restored", restored: 1, saves: true},
		"unusable": {dir: newer, log: "level=ERROR msg=state.folder.unusable"},
	} {
		t.Run(name, func(t *testing.T) {
			useStateDir(t, tc.dir)
			logs := captureText(t)
			memory, closeMemory, err := openMemory(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			defer closeMemory()
			if len(memory.Restored) != tc.restored || (memory.Save != nil) != tc.saves {
				t.Errorf("restored %d, saves %t, want %d and %t", len(memory.Restored), memory.Save != nil, tc.restored, tc.saves)
			}
			if got := logs(); !strings.Contains(got, tc.log) {
				t.Errorf("log = %q, want %q", got, tc.log)
			}
		})
	}
}

// A tocsin without a folder tells of nothing it knew before a restart.
func TestAForgottenFolderStopsTheStart(t *testing.T) {
	// Not parallel: stateDir is global.
	dir := filepath.Join(t.TempDir(), "absent")
	useStateDir(t, dir)
	installRunEnv(t, "api:20m", "127.0.0.1:0")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	want := []string{"nothing is mounted at " + dir, "Add ./data:" + dir + " to the volumes"}
	for _, also := range []string{"", "configuration: "} {
		err := runServer(ctx, cancel, new(slog.LevelVar), time.Now())
		for _, word := range append(want, also) {
			if err == nil || !strings.Contains(err.Error(), word) {
				t.Errorf("the start without a folder ends with %v, want %q in it", err, word)
			}
		}
		// A service whose template lies in the folder is unknown without it.
		t.Setenv("NOTIFY_DISCORD_ADDRESS", "")
		t.Setenv("NOTIFY_MY_CHAT_ADDRESS", "https://chat.example/hook")
	}
}

// A tocsin that cannot use its folder saves nothing for its whole run.
func TestAFolderNobodyCanUseShowsInTheMetrics(t *testing.T) {
	// Not parallel: stateDir, the seams and the settings are global.
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "state.json"), []byte(`{"version": 9}`), 0o600); err != nil {
		t.Fatal(err)
	}
	useStateDir(t, dir)
	installRunEnv(t, "api:20m", "127.0.0.1:0")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	rec, realBeforeServe := httptest.NewRecorder(), beforeServe
	beforeServe = func(_ context.Context, ln net.Listener) net.Listener {
		obs.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", http.NoBody))
		cancel()
		return ln
	}
	t.Cleanup(func() { beforeServe = realBeforeServe })
	if err := runServer(ctx, cancel, new(slog.LevelVar), time.Now()); err != nil {
		t.Fatal(err)
	}
	if want := `tocsin_condition{code="state_not_saved",id=""} 1`; !strings.Contains(rec.Body.String(), want) {
		t.Errorf("the page lacks %s", want)
	}
}

// Two tocsins on one folder would each tell of every outage.
func TestASecondTocsinOnTheFolderDoesNotStart(t *testing.T) {
	// Not parallel: stateDir is global.
	dir := t.TempDir()
	first, _, err := state.Open(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	useStateDir(t, dir)
	installRunEnv(t, "api:20m", "127.0.0.1:0")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if err := runServer(ctx, cancel, new(slog.LevelVar), time.Now()); err == nil || !strings.Contains(err.Error(), "another tocsin runs on the folder "+dir) {
		t.Errorf("the start beside a running tocsin ends with %v, want a word on the other tocsin and the folder", err)
	}
}

// TestTocsinGoesOnFromTheStoredSilence starts tocsin on a file that says a beat was
// silent past its deadline. Not t.Parallel: the seams and the settings are global.
func TestTocsinGoesOnFromTheStoredSilence(t *testing.T) {
	dir := t.TempDir()
	f, _, err := state.Open(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Save(map[string]state.Beat{"api": {LastSeen: time.Now(), Silence: time.Hour}}, time.Now()); err != nil {
		t.Fatal(err)
	}
	f.Close()
	useStateDir(t, dir)
	installRunEnv(t, "api:20m", "127.0.0.1:0")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	rec, realBeforeServe := httptest.NewRecorder(), beforeServe
	beforeServe = func(_ context.Context, ln net.Listener) net.Listener {
		obs.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", http.NoBody))
		cancel()
		return ln
	}
	t.Cleanup(func() { beforeServe = realBeforeServe })
	if err := runServer(ctx, cancel, new(slog.LevelVar), time.Now()); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(rec.Body.String(), `tocsin_beat_fresh{beat="api"} 0`) {
		t.Error("a beat silent for an hour before the restart is fresh after it, with a deadline of 20 minutes")
	}
}
