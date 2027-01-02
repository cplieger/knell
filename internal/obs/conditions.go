package obs

import (
	"context"
	"sync/atomic"

	"github.com/cplieger/go/health/v2"
	"github.com/cplieger/go/measure/v3"
)

// CondStateNotSaved says that the last save of the state file failed.
const CondStateNotSaved = "state_not_saved"

// UnsavedReason is why a save failed, the one fact of CondStateNotSaved. The words
// are those of our apps with a database.
type UnsavedReason = health.Text

// The reasons of CondStateNotSaved.
const (
	UnsavedFull     UnsavedReason = "full"
	UnsavedNoAccess UnsavedReason = "no_access"
	UnsavedReadOnly UnsavedReason = "read_only"
	UnsavedMissing  UnsavedReason = "missing"
	UnsavedOther    UnsavedReason = "other"
)

// The facts of CondStateNotSaved: an UnsavedReason, and the error itself, which the
// log shows and nothing else.
const (
	FactReason = "reason"
	FactError  = "error"
)

// Codes are the conditions tocsin tells of in its log and its metrics.
var Codes = health.Codes{{
	Name: CondStateNotSaved, Level: health.LevelProblem, Urgent: true,
	Meaning: "The state file cannot be written, or its folder could not be used at the start, so a restart would go back to the last state that was saved.",
	Facts: []health.FactSpec{{
		Name: FactReason, Kind: health.FactText, Meaning: "Why it cannot be written.",
		Values: []string{string(UnsavedFull), string(UnsavedNoAccess), string(UnsavedReadOnly), string(UnsavedMissing), string(UnsavedOther)},
	}, {
		Name: FactError, Kind: health.FactText, Reading: true, Meaning: "What the disk answered.",
	}},
}}

// conditionRead answers what is wrong now.
type conditionRead = func(context.Context) ([]health.Condition, map[string][]string, error)

var conditions atomic.Pointer[conditionRead]

// ServeConditions has the metrics page ask read what is wrong each time it is scraped.
func ServeConditions(read conditionRead) { conditions.Store(&read) }

func newConditionFamily() *measure.Collector {
	d := measure.NewGaugeDesc("condition", "1 while the condition with this code holds, else 0.",
		measure.UnitNone, []string{"code", "id"}, measure.WithValues("code", Codes.Names()...))
	return measure.NewCollector(func(ctx context.Context, e *measure.Emitter) error {
		var active []health.Condition
		var configured map[string][]string
		if read := conditions.Load(); read != nil {
			var err error
			if active, configured, err = (*read)(ctx); err != nil {
				return err
			}
		}
		for _, s := range Codes.Series(active, configured) {
			holds := 0.0
			if s.Active {
				holds = 1
			}
			e.Emit(d, holds, s.Code, s.ID)
		}
		return nil
	}, d)
}
