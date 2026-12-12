package obs

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/VictoriaMetrics/metricsql"
	"github.com/cplieger/go/apptest/alertrules"
	"github.com/cplieger/go/measure/v3"
)

// TestPromQLRules checks alerts/promql.yaml and its promtool cases against
// the registry /metrics serves.
func TestPromQLRules(t *testing.T) {
	alertrules.CheckPromQL(t, "../../alerts", alertrules.PromQL{
		Build: servedRegistry,
		Released: map[string]string{
			"KnellTargetDown":     "",
			"KnellTargetAbsent":   "",
			"KnellBeatOverdue":    "",
			"KnellAcceptFailing":  "",
			"KnellNotifyFailing":  "",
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

// TestPromQLRulesReadCarriedAuthReasons fails when a reason matcher on
// knell_auth_failures_total that CheckPromQL matches as a whole, a != or !~
// or a =~ alternation with a pattern alternative (apptest
// docs/alert-rules.md, check 2), names a reason the family does not carry.
// Each alternative must match a carried reason alone, so a grouped
// alternation is refused.
func TestPromQLRulesReadCarriedAuthReasons(t *testing.T) {
	matched := 0
	for _, r := range alertrules.Load(t, "../../alerts/promql.yaml") {
		e, err := metricsql.Parse(r.Expr)
		if err != nil {
			t.Fatalf("%s does not parse: %v", r.Alert, err)
		}
		metricsql.VisitAll(e, func(x metricsql.Expr) {
			m, ok := x.(*metricsql.MetricExpr)
			if !ok {
				return
			}
			for _, g := range m.LabelFilterss {
				if !slices.ContainsFunc(g, isAuthFailuresName) {
					continue
				}
				for _, f := range g {
					if f.Label != reasonLabel {
						continue
					}
					matched++
					if kitChecksAlternatives(f) {
						continue
					}
					for _, problem := range uncarriedReasons(f) {
						t.Errorf("%s %s", r.Alert, problem)
					}
				}
			}
		})
	}
	if matched == 0 {
		t.Error("no rule matches reason on knell_auth_failures_total; the check no longer reads the rules")
	}
}

func isAuthFailuresName(f metricsql.LabelFilter) bool {
	return f.Label == "__name__" && f.Value == "knell_auth_failures_total" && !f.IsRegexp && !f.IsNegative
}

// kitChecksAlternatives reports whether CheckPromQL already value-checks each
// alternative of f: an = literal, a =~ single pattern, or a =~ alternation of
// literals.
func kitChecksAlternatives(f metricsql.LabelFilter) bool {
	if f.IsNegative {
		return false
	}
	alternatives := strings.Split(f.Value, "|")
	return !f.IsRegexp || len(alternatives) == 1 ||
		!slices.ContainsFunc(alternatives, func(a string) bool { return regexp.QuoteMeta(a) != a })
}

// uncarriedReasons lists each alternative of f that matches no reason in
// authReasons, or that does not compile alone.
func uncarriedReasons(f metricsql.LabelFilter) []string {
	wants := []string{f.Value}
	if f.IsRegexp {
		wants = strings.Split(f.Value, "|")
	}
	var problems []string
	for _, want := range wants {
		carried := func(r AuthReason) bool { return string(r) == want }
		if f.IsRegexp {
			re, err := regexp.Compile("^(?s:" + want + ")$")
			if err != nil {
				problems = append(problems, fmt.Sprintf("matches reason=~%q, an alternative that does not compile alone: %v", want, err))
				continue
			}
			carried = func(r AuthReason) bool { return re.MatchString(string(r)) }
		}
		if !slices.ContainsFunc(authReasons, carried) {
			problems = append(problems, fmt.Sprintf("matches reason %q, which knell_auth_failures_total does not carry", want))
		}
	}
	return problems
}
