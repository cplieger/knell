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

// quorumFixture is the commented KnellBeatQuorumLow rule of
// alerts/promql.yaml, uncommented; CheckPromQL reads only the rules a ruler
// would load, so the commented one is checked from here.
const quorumFixture = "../../testdata/promql_quorum.yaml"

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

// seriesNameRe matches an identifier not preceded by another identifier's
// characters, so the m of a 15m range is not read as a name.
var seriesNameRe = regexp.MustCompile(`(?:^|[^\w:])([a-zA-Z_:][\w:]*)`)

// TestPromQLRulesReadDeclaredSeries fails when a rule, the commented quorum
// rule included, reads no series that is up or a family knell declares, or
// reads a knell_ family knell does not declare. CheckPromQL checks each
// selector a rule has, so a rule with none (vector(1)) passes it, and it never
// reads the commented rule.
func TestPromQLRulesReadDeclaredSeries(t *testing.T) {
	declared := map[string]bool{"up": true}
	for _, d := range registry.Declarations() {
		declared[d.Name] = true
		if d.Kind == measure.KindHistogram {
			for _, suffix := range []string{"_bucket", "_sum", "_count"} {
				declared[d.Name+suffix] = true
			}
		}
	}
	for _, path := range []string{promqlRules, quorumFixture} {
		for _, r := range alertrules.Load(t, path) {
			reads := false
			for _, m := range seriesNameRe.FindAllStringSubmatch(promqlCode(r.Expr), -1) {
				name := m[1]
				reads = reads || declared[name]
				if strings.HasPrefix(name, "knell_") && !declared[name] {
					t.Errorf("%s: %s reads %s, which knell does not declare", path, r.Alert, name)
				}
			}
			if !reads {
				t.Errorf("%s: %s reads no series that is up or a family knell declares: %s", path, r.Alert, r.Expr)
			}
		}
	}
}

// TestPromQLRulesReadCarriedAuthReasons fails when a rule matches a reason
// knell_auth_failures_total does not carry, which CheckPromQL does not check
// since it reads label names only: such a rule can never fire.
func TestPromQLRulesReadCarriedAuthReasons(t *testing.T) {
	rec := httptest.NewRecorder()
	Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	page := rec.Body.String()
	matcher := regexp.MustCompile(`knell_auth_failures_total\{[^}]*\breason=~?"([^"]+)"`)
	matched := 0
	for _, r := range alertrules.Load(t, "../../alerts/promql.yaml") {
		for _, m := range matcher.FindAllStringSubmatch(r.Expr, -1) {
			for reason := range strings.SplitSeq(m[1], "|") {
				matched++
				carried := regexp.MustCompile(`knell_auth_failures_total\{[^}]*\breason="` + regexp.QuoteMeta(reason) + `"`)
				if !carried.MatchString(page) {
					t.Errorf("%s reads reason %q, which knell_auth_failures_total does not carry", r.Alert, reason)
				}
			}
		}
	}
	if matched == 0 {
		t.Error("no rule matches a reason on knell_auth_failures_total; the check no longer reads the rules")
	}
}
