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

// TestPromQLRulesWriteRegexpsAsValueLists refuses a positive =~ in a shipped
// rule unless it is a plain list of literal values, which CheckPromQL splits
// completely and checks one by one; it matches some grouped or flagged values
// whole (apptest docs/alert-rules.md, check 2).
func TestPromQLRulesWriteRegexpsAsValueLists(t *testing.T) {
	for _, path := range []string{"../../alerts/promql.yaml", "../../testdata/promql_quorum.yaml"} {
		eachFilterGroup(t, path, func(alert string, g []metricsql.LabelFilter) {
			for _, f := range g {
				if f.IsRegexp && !f.IsNegative && !isValueList(f.Value) {
					t.Errorf("%s matches %s=~%q; write it as a plain list of values (a|b|c), which CheckPromQL checks one by one", alert, f.Label, f.Value)
				}
			}
		})
	}
}

// isValueList reports whether every |-piece of v is a non-empty literal.
func isValueList(v string) bool {
	return !slices.ContainsFunc(strings.Split(v, "|"), func(p string) bool { return p == "" || regexp.QuoteMeta(p) != p })
}

// TestPromQLRulesReadCarriedAuthReasons fails when a != or !~ reason matcher
// on knell_auth_failures_total names a reason the family does not carry,
// each !~ alternative alone, since CheckPromQL passes a negative matcher
// while any other reason remains.
func TestPromQLRulesReadCarriedAuthReasons(t *testing.T) {
	matched := 0
	eachFilterGroup(t, "../../alerts/promql.yaml", func(alert string, g []metricsql.LabelFilter) {
		if !slices.ContainsFunc(g, isAuthFailuresName) {
			return
		}
		for _, f := range g {
			if f.Label != reasonLabel {
				continue
			}
			matched++
			if !f.IsNegative {
				continue
			}
			for _, problem := range uncarriedReasons(f) {
				t.Errorf("%s %s", alert, problem)
			}
		}
	})
	if matched == 0 {
		t.Error("no rule matches reason on knell_auth_failures_total; the check no longer reads the rules")
	}
}

// eachFilterGroup calls fn with each label filter group of every selector in
// the alerting rules of the rule file at path.
func eachFilterGroup(t *testing.T, path string, fn func(alert string, g []metricsql.LabelFilter)) {
	t.Helper()
	for _, r := range alertrules.Load(t, path) {
		e, err := metricsql.Parse(r.Expr)
		if err != nil {
			t.Fatalf("%s does not parse: %v", r.Alert, err)
		}
		metricsql.VisitAll(e, func(x metricsql.Expr) {
			if m, ok := x.(*metricsql.MetricExpr); ok {
				for _, g := range m.LabelFilterss {
					fn(r.Alert, g)
				}
			}
		})
	}
}

func isAuthFailuresName(f metricsql.LabelFilter) bool {
	return f.Label == "__name__" && f.Value == "knell_auth_failures_total" && !f.IsRegexp && !f.IsNegative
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
				problems = append(problems, fmt.Sprintf("excludes reason!~%q, an alternative that does not compile alone: %v", want, err))
				continue
			}
			carried = func(r AuthReason) bool { return re.MatchString(string(r)) }
		}
		if !slices.ContainsFunc(authReasons, carried) {
			problems = append(problems, fmt.Sprintf("excludes reason %q, which knell_auth_failures_total does not carry", want))
		}
	}
	return problems
}
