package obs

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/cplieger/go/apptest/alertrules"
	"github.com/cplieger/go/measure/v3"
)

// TestPromQLRules checks alerts/promql.yaml and its promtool cases against
// the registry /metrics serves.
func TestPromQLRules(t *testing.T) {
	alertrules.CheckPromQL(t, "../../alerts", alertrules.PromQL{
		// The registry of a knell with a state folder, which serves every family.
		Build: func(testing.TB, alertrules.ConditionRead) *measure.Registry { InitState(); return registry },
		Released: map[string]string{
			"KnellTargetDown":     "",
			"KnellTargetAbsent":   "",
			"KnellBeatOverdue":    "",
			"KnellAcceptFailing":  "",
			"KnellNotifyFailing":  "",
			"KnellStateNotSaved":  "",
			"KnellRestartChurn":   "",
			"KnellAuthFailures":   "",
			"KnellPingsThrottled": "",
		},
	})
}

func servedRegistry(testing.TB, alertrules.ConditionRead) *measure.Registry { return registry }

// TestPromQLQuorumRule checks the KnellBeatQuorumLow rule alerts/promql.yaml
// ships commented, which CheckPromQL cannot read there, through its
// uncommented fixture and the shared promtool cases.
func TestPromQLQuorumRule(t *testing.T) {
	dir := t.TempDir()
	for src, dst := range map[string]string{
		"../../testdata/promql_quorum.yaml": "promql.yaml",
		"../../alerts/promql_test.yaml":     "promql_test.yaml",
	} {
		data, err := os.ReadFile(src)
		if err != nil {
			t.Fatalf("reading %s: %v", src, err)
		}
		if err := os.WriteFile(filepath.Join(dir, dst), data, 0o600); err != nil {
			t.Fatalf("writing %s: %v", dst, err)
		}
	}
	alertrules.CheckPromQL(t, dir, alertrules.PromQL{
		Build:    servedRegistry,
		Released: map[string]string{"KnellBeatQuorumLow": ""},
	})
}
