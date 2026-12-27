package main

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cplieger/knell/internal/state"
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

// useStateDir points knell at dir for one test.
func useStateDir(t *testing.T, dir string) {
	t.Helper()
	old := stateDir
	stateDir = dir
	t.Cleanup(func() { stateDir = old })
}

// TestOpenMemoryNeverStopsTheStart gives each folder an operator can mount, and
// pins what knell remembers with it and which line says so.
func TestOpenMemoryNeverStopsTheStart(t *testing.T) {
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
		"none":     {dir: filepath.Join(t.TempDir(), "absent"), log: "level=INFO msg=state.folder.absent"},
		"good":     {dir: good, log: "level=INFO msg=state.restored", restored: 1, saves: true},
		"unusable": {dir: newer, log: "level=ERROR msg=state.folder.unusable"},
	} {
		t.Run(name, func(t *testing.T) {
			useStateDir(t, tc.dir)
			logs := captureText(t)
			memory, closeMemory := openMemory(context.Background())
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
