package obs

import (
	"net/http"
	"net/http/httptest"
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

// TestPromQLRulesReadCarriedAuthReasons fails when a =~ alternation on
// knell_auth_failures_total names a reason it does not carry. CheckPromQL
// passes the selector while another alternative matches a served series, yet
// that reason can never fire.
func TestPromQLRulesReadCarriedAuthReasons(t *testing.T) {
	rec := httptest.NewRecorder()
	Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	carried := map[string]bool{}
	for _, m := range regexp.MustCompile(`knell_auth_failures_total\{[^}]*\breason="([^"]+)"`).FindAllStringSubmatch(rec.Body.String(), -1) {
		carried[m[1]] = true
	}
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
					if f.Label != reasonLabel || !f.IsRegexp || f.IsNegative {
						continue
					}
					for reason := range strings.SplitSeq(f.Value, "|") {
						matched++
						if !carried[reason] {
							t.Errorf("%s reads reason %q, which knell_auth_failures_total does not carry", r.Alert, reason)
						}
					}
				}
			}
		})
	}
	if matched == 0 {
		t.Error("no rule matches reasons on knell_auth_failures_total by =~; the check no longer reads the rules")
	}
}

func isAuthFailuresName(f metricsql.LabelFilter) bool {
	return f.Label == "__name__" && f.Value == "knell_auth_failures_total" && !f.IsRegexp && !f.IsNegative
}
