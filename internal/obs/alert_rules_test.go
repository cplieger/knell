package obs

import (
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"

	"github.com/cplieger/go/apptest/alertrules"
	"github.com/cplieger/go/measure/v3"
)

// TestPromQLRules checks alerts/promql.yaml and its promtool cases against
// the registry /metrics serves.
func TestPromQLRules(t *testing.T) {
	alertrules.CheckPromQL(t, "../../alerts", alertrules.PromQL{
		Build: func(testing.TB, alertrules.ConditionRead) *measure.Registry { return registry },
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

// TestPromQLRulesReadCarriedAuthReasons fails when a rule matches a reason
// knell_auth_failures_total does not carry, which CheckPromQL does not check
// since it reads label names only: such a rule can never fire.
func TestPromQLRulesReadCarriedAuthReasons(t *testing.T) {
	rec := httptest.NewRecorder()
	Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	page := rec.Body.String()
	matcher := regexp.MustCompile(`knell_auth_failures_total\{reason=~?"([^"]+)"\}`)
	matched := 0
	for _, r := range alertrules.Load(t, "../../alerts/promql.yaml") {
		for _, m := range matcher.FindAllStringSubmatch(r.Expr, -1) {
			for reason := range strings.SplitSeq(m[1], "|") {
				matched++
				if !strings.Contains(page, `knell_auth_failures_total{reason="`+reason+`"}`) {
					t.Errorf("%s reads reason %q, which knell_auth_failures_total does not carry", r.Alert, reason)
				}
			}
		}
	}
	if matched == 0 {
		t.Error("no rule matches a reason on knell_auth_failures_total; the check no longer reads the rules")
	}
}
