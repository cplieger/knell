// Package notify puts what the watcher found into words and hands it to the one
// service the operator chose, which a go/webhook template describes.
// internal/watch decides what happened, and when to try again.
package notify

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/cplieger/go/webhook"
	"github.com/cplieger/knell/internal/config"
	"github.com/cplieger/knell/internal/state"
	"github.com/cplieger/knell/internal/watch"
)

// SendBudget is the time limit of one delivery, which is go/webhook's own.
const SendBudget = webhook.SendTimeout

// userAgent names knell to the service: some refuse a request without one.
const userAgent = "knell (https://github.com/cplieger/knell)"

// Notifier sends each notice once to one service.
type Notifier struct {
	sender  *webhook.Sender
	node    string
	service config.Service
}

var _ watch.Notifier = (*Notifier)(nil)

// New builds a Notifier. node names this observer in every notice, so the
// reports of several knells can be told apart. proxy picks each request's proxy,
// and nil dials direct.
func New(service config.Service, node string, proxy func(*http.Request) (*url.URL, error)) *Notifier {
	return &Notifier{
		sender:  webhook.NewSender(webhook.Config{Proxy: proxy, UserAgent: userAgent}),
		service: service,
		node:    node,
	}
}

// WarnRefused looks up where the service's address leads, which may take SendBudget,
// and logs one warning when each notice to it would be refused now. The service stays
// on: a name may lead elsewhere later, as after a power cut.
func (n *Notifier) WarnRefused(ctx context.Context) {
	if n.sender.Check(ctx, &n.service.Template, n.service.Values, n.service.Reach) != nil {
		slog.Warn("notify.service.refused", "service", n.service.Template.ID,
			"reason", "its address leads by http:// to a public IP address, which a server at home can have too, or to one knell never sends to",
			"effect", "each notice to it is refused as long as that is so. Use https://")
	}
}

// BeatMissing says that a beat's deadline of silence has passed. It presumes no
// earlier ping: an outage cannot tell "never set up" from "stopped after weeks".
func (n *Notifier) BeatMissing(ctx context.Context, id string, o state.Outage) error {
	return n.send(ctx, webhook.Message{
		Title: n.title("🚨", id, "MISSING"), Kind: "missing", Level: webhook.Critical, Time: o.Observed,
		Text:    restartClause(o.Restarted) + "Nothing has pinged it in time, so check the sender, its path to this observer, and that anything is pinging this beat id at all.",
		Details: liveDetails(o),
	})
}

// BeatRecovered says that a missing beat has pinged again.
func (n *Notifier) BeatRecovered(ctx context.Context, id string, o state.Outage) error {
	return n.send(ctx, webhook.Message{
		Title: n.title("✅", id, "recovered"), Kind: "recovered", Over: true, Time: o.Observed,
		Text:    restartClause(o.Restarted) + "Pings are arriving again. The outage is over.",
		Details: liveDetails(o),
	})
}

// BeatOutageHistory tells of outages that were over before knell could say so,
// in one message in the past tense. outages is never empty, the oldest first.
func (n *Notifier) BeatOutageHistory(ctx context.Context, id string, outages []state.Outage) error {
	last := outages[len(outages)-1]
	m := webhook.Message{
		// Not Over: the beat may be missing again by now.
		Title: n.title("🕓", id, "outage history"), Kind: "history", Level: webhook.Important, Time: last.Observed,
	}
	if len(outages) == 1 {
		m.Text = restartClause(last.Restarted) + lateClause(last.Told)
		m.Details = []webhook.Detail{
			{Name: "Was missing for", Value: length(last.Silence)},
			{Name: "Silence began", Value: noticeTime(last.Started)},
			{Name: "Recovered at", Value: noticeTime(last.Observed)},
			{Name: "Told before", Value: toldWords[last.Told]},
		}
		return n.send(ctx, m)
	}
	m.Text = batchLateClause(outages)
	m.Details = []webhook.Detail{
		{Name: "Outages", Value: strconv.Itoa(len(outages))},
		{Name: "Longest outage", Value: length(state.Longest(outages))},
		{Name: "Last recovered at", Value: noticeTime(last.Observed)},
		{Name: "Told before", Value: toldSplit(outages)},
	}
	return n.send(ctx, m)
}

// Test says that it is a test, so that nobody looks for a silent beat.
func (n *Notifier) Test(ctx context.Context, at time.Time) error {
	return n.send(ctx, webhook.Message{
		Title: fmt.Sprintf("🔔 knell %s: test notice", n.node), Kind: "test", Time: at,
		Text: "Somebody ran the command knell test. It says nothing about your beats. The notice of a missing one goes to this same place.",
	})
}

func (n *Notifier) title(emoji, id, word string) string {
	return fmt.Sprintf("%s knell %s: beat %s %s", emoji, n.node, id, word)
}

func liveDetails(o state.Outage) []webhook.Detail {
	return []webhook.Detail{
		{Name: "Silent for", Value: length(o.Silence)},
		{Name: "Silence began", Value: noticeTime(o.Started)},
	}
}

func length(d time.Duration) string { return d.Truncate(time.Second).String() }

// noticeTime has the date, because a notice may arrive days late, and is in UTC,
// like the times on /metrics.
func noticeTime(t time.Time) string { return t.UTC().Format("2006-01-02 15:04 MST") }

// restartClause explains why a silence can be shorter than its dates say.
func restartClause(restarted bool) string {
	if restarted {
		return "knell was restarted during this silence and counts only the time it was listening. "
	}
	return ""
}

// lateClause says what the service knew of an ended outage before this notice.
func lateClause(told state.Told) string {
	switch told {
	case state.ToldYes:
		return "You were told when it began."
	case state.ToldPerhaps:
		return "An earlier notice of it failed or may not have arrived, so check the service the notices go to."
	default:
		return "No notice of it was attempted before this one, so the service is not the place to look."
	}
}

// batchLateClause is lateClause for a run of ended outages.
func batchLateClause(outages []state.Outage) string {
	if countTold(outages, state.ToldPerhaps) > 0 {
		return "Earlier notices failed or may not have arrived, so check the service the notices go to."
	}
	return "Their missing notices did not fail, so the service is not the place to look."
}

var toldWords = [...]string{state.ToldNo: "not attempted", state.ToldPerhaps: "perhaps", state.ToldYes: "yes"}

// toldSplit counts the outages by what was told of them, such as "1 yes, 3 not
// attempted".
func toldSplit(outages []state.Outage) string {
	var parts []string
	for _, told := range []state.Told{state.ToldYes, state.ToldPerhaps, state.ToldNo} {
		if n := countTold(outages, told); n > 0 {
			parts = append(parts, fmt.Sprintf("%d %s", n, toldWords[told]))
		}
	}
	return strings.Join(parts, ", ")
}

func countTold(outages []state.Outage, told state.Told) int {
	n := 0
	for _, o := range outages {
		if o.Told == told {
			n++
		}
	}
	return n
}

// send makes one attempt. go/webhook's error holds the reason, the status, the
// server and the cause in codes, and nothing of a value, so it is safe to log.
func (n *Notifier) send(ctx context.Context, m webhook.Message) error {
	m.App = "knell"
	m.Details = append(m.Details, webhook.Detail{Name: "Observer", Value: n.node})
	r := n.sender.Send(ctx, &n.service.Template, n.service.Values, m, n.service.Reach)
	switch {
	case r.Err == nil:
		return nil
	case r.Reason == webhook.ReasonCanceled:
		return fmt.Errorf("%w: %w", r.Err, ctx.Err())
	}
	return &refused{error: r.Err, after: r.After, key: r.Reason == webhook.ReasonForbidden || r.Reason == webhook.ReasonNotFound}
}

// refused is a failed attempt with the wait the service asked for.
type refused struct {
	error
	after time.Duration
	key   bool
}

// KeyRefused says that the service does not take the key or the address.
func (r *refused) KeyRefused() bool { return r.key }

func (r *refused) RetryAfter() time.Duration { return r.after }

// Unwrap hides a context.Canceled from inside the transport: to the caller that is
// knell's own stop, which send reports by itself.
func (r *refused) Unwrap() error {
	if errors.Is(r.error, context.Canceled) {
		return nil
	}
	return r.error
}
