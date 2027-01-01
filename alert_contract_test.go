package main

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"strings"
	"testing"

	"github.com/cplieger/go/apptest/alertrules"
	"github.com/cplieger/go/core/slogx"
)

// exitCases are the ways tocsin exits with an error, each a child's
// environment and arguments for runMain.
var exitCases = map[string]struct {
	env  []string
	args []string
}{
	"rejected configuration": {env: []string{
		"BEATS=api:20m",
		"DISCORD_WEBHOOK_URL=" + testBrokenWebhookURL,
		"DISCORD_WEBHOOK_URL_FILE=",
	}},
	"unknown command": {args: []string{"serve"}},
}

// lineWith returns the first line of out containing marker.
func lineWith(out, marker string) (string, bool) {
	for line := range strings.Lines(out) {
		if strings.Contains(line, marker) {
			return line, true
		}
	}
	return "", false
}

// TestTocsinExitedWithErrorMatchesEveryExitLine binds TocsinExitedWithError to
// the line tocsin writes on each way it exits with an error: the rule has no
// series to fall back on, so a reworded line silences it.
func TestTocsinExitedWithErrorMatchesEveryExitLine(t *testing.T) {
	for name, tc := range exitCases {
		t.Run(name, func(t *testing.T) {
			_, out := runMain(t, tc.env, tc.args...)
			line, ok := lineWith(out, "tocsin exited with error")
			if !ok {
				t.Fatalf("no exit line in the output:\n%s", out)
			}
			if !alertrules.Matches(t, "alerts/logql.yaml", "TocsinExitedWithError", line) {
				t.Errorf("TocsinExitedWithError does not select exit line %q", line)
			}
		})
	}
}

// TestLogQLRules checks alerts/logql.yaml against the lines tocsin writes when
// it exits with an error and when it loses a notice for good. Neither
// condition leaves a series a scrape could see, so these lines are all the
// rules have.
func TestLogQLRules(t *testing.T) {
	// Serial (no t.Parallel): swaps the process-global slog default.
	var lines []string
	for _, tc := range exitCases {
		_, out := runMain(t, tc.env, tc.args...)
		lines = append(lines, strings.Split(strings.TrimSpace(out), "\n")...)
	}

	previous := slog.Default()
	t.Cleanup(func() { slog.SetDefault(previous) })
	var buf bytes.Buffer
	slogx.Setup(slogx.Options{Output: &buf})
	expired, cancel := context.WithCancel(t.Context())
	cancel()
	if awaitWatchLoop(expired, make(chan struct{})) {
		t.Fatal("awaitWatchLoop reported a never-finishing loop as stopped")
	}
	lost, ok := lineWith(buf.String(), "watch loop still running")
	if !ok {
		t.Fatalf("no abandoned-loop line in the log:\n%s", buf.String())
	}
	// CheckLogQL asks only that a rule select some line of the pool.
	if !alertrules.Matches(t, "alerts/logql.yaml", "TocsinNoticeLostForGood", lost) {
		t.Errorf("TocsinNoticeLostForGood does not select abandoned-loop line %q", lost)
	}
	lines = append(lines, strings.Split(strings.TrimSpace(buf.String()), "\n")...)

	alertrules.CheckLogQL(t, "alerts", alertrules.LogQL{
		Lines: lines,
		Released: map[string]string{
			"TocsinExitedWithError":   "",
			"TocsinNoticeLostForGood": "",
			"TocsinAcceptFailing":     "removed: moved to alerts/promql.yaml, where it reads tocsin_listener_accept_errors_total",
		},
	})
}

// TestQuorumFixtureIsTheCommentedRule keeps testdata/promql_quorum.yaml, which
// alerts/promql_test.yaml tests, equal to the commented TocsinBeatQuorumLow a
// user uncomments in alerts/promql.yaml.
func TestQuorumFixtureIsTheCommentedRule(t *testing.T) {
	shipped, err := os.ReadFile("alerts/promql.yaml")
	if err != nil {
		t.Fatalf("reading the shipped PromQL rules: %v", err)
	}
	fixture, err := os.ReadFile("testdata/promql_quorum.yaml")
	if err != nil {
		t.Fatalf("reading the quorum fixture: %v", err)
	}
	const start = "# - alert: TocsinBeatQuorumLow"
	var commented []string
	in := false
	for line := range strings.Lines(string(shipped)) {
		trimmed := strings.TrimSpace(line)
		in = in || strings.HasPrefix(trimmed, start)
		if !in {
			continue
		}
		if !strings.HasPrefix(trimmed, "#") {
			break
		}
		commented = append(commented, strings.Replace(strings.TrimRight(line, "\n"), "# ", "", 1))
	}
	if len(commented) == 0 {
		t.Fatal("alerts/promql.yaml has no commented TocsinBeatQuorumLow rule")
	}
	_, rule, found := strings.Cut(string(fixture), "      - alert: TocsinBeatQuorumLow")
	if !found {
		t.Fatal("testdata/promql_quorum.yaml has no TocsinBeatQuorumLow rule")
	}
	want := strings.TrimRight("      - alert: TocsinBeatQuorumLow"+rule, "\n")
	if got := strings.Join(commented, "\n"); got != want {
		t.Errorf("uncommented rule in alerts/promql.yaml:\n%s\nwant the tested fixture:\n%s", got, want)
	}
}
