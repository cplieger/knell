package obs

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cplieger/go/apptest/alertrules"
	"github.com/cplieger/go/health/v2"
	"github.com/cplieger/go/measure/v3"
)

// TestPromQLRules checks alerts/promql.yaml and its promtool cases against
// the registry /metrics serves. TocsinBeatQuorumLow ships commented, where
// CheckPromQL cannot read it, so its uncommented fixture stands beside them.
func TestPromQLRules(t *testing.T) {
	read := func(file string) string {
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatalf("reading the rules: %v", err)
		}
		return string(data)
	}
	_, quorum, found := strings.Cut(read("../../testdata/promql_quorum.yaml"), "groups:\n")
	if !found {
		t.Fatal("the quorum fixture has no groups")
	}
	dir := t.TempDir()
	for name, text := range map[string]string{
		"promql.yaml":      read(promqlRules) + quorum,
		"promql_test.yaml": read(promqlTests),
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0o600); err != nil {
			t.Fatalf("writing %s: %v", name, err)
		}
	}
	alertrules.CheckPromQL(t, dir, alertrules.PromQL{
		Build: servedRegistry,
		Released: map[string]string{
			"TocsinDown":           "",
			"TocsinErrorLogged":    "",
			"TocsinBeatOverdue":    "",
			"TocsinAcceptFailing":  "",
			"TocsinNotifyFailing":  "",
			"TocsinStateNotSaved":  "",
			"TocsinRestartChurn":   "",
			"TocsinAuthFailures":   "",
			"TocsinPingsThrottled": "",
			"TocsinBeatQuorumLow":  "",
		},
		Codes: Codes,
		Read: func(context.Context) ([]health.Condition, map[string][]string, error) {
			c := health.Condition{Code: CondStateNotSaved, Level: health.LevelProblem, Since: time.Unix(1700000000, 0).UTC()}
			c.Facts.SetText(FactReason, UnsavedFull)
			c.Facts.SetText(FactError, "no space")
			return []health.Condition{c}, nil, nil
		},
		NoRule: map[string]string{
			CondStateNotSaved: "TocsinStateNotSaved reads the time of the last save, which stands still as well when a save never comes back",
		},
		QuietErrors: map[string]string{
			"app.run.failed":          "TocsinExitedWithError reads the line; the process is gone before a scrape could",
			"condition.state.began":   "TocsinStateNotSaved is the rule of the only condition",
			"condition.state.changed": "TocsinStateNotSaved is the rule of the only condition",
			"app.start.failed":        "TocsinExitedWithError reads the line; the process is gone before a scrape could",
			"notice.message.failed":   "TocsinNotifyFailing fires once a notice has waited for minutes; most arrive at the next try",
			"other":                   "only net/http writes at ERROR without a name, and its failed accepts have TocsinAcceptFailing",
			"state.folder.unusable":   "TocsinStateNotSaved",
		},
	})
}

func servedRegistry(t testing.TB, read alertrules.ConditionRead) *measure.Registry {
	ServeConditions(read)
	t.Cleanup(func() { conditions.Store(nil) })
	return registry
}
