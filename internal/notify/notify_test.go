package notify

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/cplieger/go/core/masked"
	"github.com/cplieger/go/core/slogx/capture"
	"github.com/cplieger/go/httpclient/v2"
	"github.com/cplieger/go/webhook"
	"github.com/cplieger/knell/internal/config"
	"github.com/cplieger/knell/internal/state"
)

var (
	// In another zone than UTC, which is what every notice says.
	began = time.Date(2026, 1, 2, 5, 4, 5, 0, time.FixedZone("EET", 2*60*60))
	seen  = began.Add(26*time.Minute + 1500*time.Millisecond)
)

// service sends to a local server through the template id. Its address has a
// secret path, which no error may show.
func service(t *testing.T, id string, answer http.HandlerFunc, more webhook.Values) *Notifier {
	t.Helper()
	srv := httptest.NewServer(answer)
	t.Cleanup(srv.Close)
	templates, _ := webhook.Load(t.Context(), "")
	template, ok := templates.Get(id)
	if !ok {
		t.Fatalf("no template %q", id)
	}
	values := webhook.Values{"address": masked.NewSecret(srv.URL + "/sentinel")}
	maps.Copy(values, more)
	return New(config.Service{
		Template: template, Values: values,
		Reach: webhook.Reach{Home: true, Servers: []string{srv.URL}},
	}, "node_a", nil)
}

// keep answers 204 and decodes each body into got.
func keep(t *testing.T, got any) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(got); err != nil {
			t.Errorf("body: %v", err)
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

func TestNotifier_words_each_notice(t *testing.T) {
	told := func(v state.Told) state.Outage {
		return state.Outage{Started: began, Observed: seen, Silence: seen.Sub(began), Told: v}
	}
	restarted := told(state.ToldNo)
	restarted.Restarted = true
	const since = "Silence began: 2026-01-02 03:04 UTC\n"
	for name, tc := range map[string]struct {
		send                       func(context.Context, *Notifier) error
		title, text, ends, details string
		kind, state, level         string
	}{
		"missing": {
			send:  func(ctx context.Context, n *Notifier) error { return n.BeatMissing(ctx, "db_dump", told(state.ToldNo)) },
			title: "🚨 knell node_a: beat db_dump MISSING", text: "Nothing has pinged it in time",
			ends:    "that anything is pinging this beat id at all.",
			details: "Silent for: 26m1s\n" + since + "Observer: node_a", kind: "missing", state: "new", level: "critical",
		},
		"missing, after a restart of knell": {
			send:  func(ctx context.Context, n *Notifier) error { return n.BeatMissing(ctx, "db_dump", restarted) },
			title: "🚨 knell node_a: beat db_dump MISSING", text: "knell was restarted during this silence",
			ends:    "that anything is pinging this beat id at all.",
			details: "Silent for: 26m1s\n" + since + "Observer: node_a", kind: "missing", state: "new", level: "critical",
		},
		"recovered": {
			send: func(ctx context.Context, n *Notifier) error {
				return n.BeatRecovered(ctx, "db_dump", told(state.ToldYes))
			},
			title: "✅ knell node_a: beat db_dump recovered", text: "Pings are arriving again.",
			ends:    "The outage is over.",
			details: "Silent for: 26m1s\n" + since + "Observer: node_a", kind: "recovered", state: "over", level: "info",
		},
		"test": {
			send:  func(ctx context.Context, n *Notifier) error { return n.Test(ctx, seen) },
			title: "🔔 knell node_a: test notice", text: "Somebody ran the command knell test. It says nothing about your beats.",
			ends:    "goes to this same place.",
			details: "Observer: node_a", kind: "test", state: "new", level: "info",
		},
		"one outage told late": {
			send: func(ctx context.Context, n *Notifier) error {
				return n.BeatOutageHistory(ctx, "db_dump", []state.Outage{told(state.ToldPerhaps)})
			},
			title: "🕓 knell node_a: beat db_dump outage history", text: "An earlier notice of it failed or may not have arrived",
			ends:    "so check the service the notices go to.",
			details: "Was missing for: 26m1s\n" + since + "Recovered at: 2026-01-02 03:30 UTC\nTold before: perhaps\nObserver: node_a",
			kind:    "history", state: "new", level: "important",
		},
		"one outage nobody was told of": {
			send: func(ctx context.Context, n *Notifier) error {
				return n.BeatOutageHistory(ctx, "db_dump", []state.Outage{told(state.ToldNo)})
			},
			title: "🕓 knell node_a: beat db_dump outage history", text: "No notice of it was attempted before this one",
			ends:    "so the service is not the place to look.",
			details: "Was missing for: 26m1s\n" + since + "Recovered at: 2026-01-02 03:30 UTC\nTold before: not attempted\nObserver: node_a",
			kind:    "history", state: "new", level: "important",
		},
		"one outage whose start was told": {
			send: func(ctx context.Context, n *Notifier) error {
				return n.BeatOutageHistory(ctx, "db_dump", []state.Outage{told(state.ToldYes)})
			},
			title: "🕓 knell node_a: beat db_dump outage history", text: "You were told when it began.",
			ends:    "You were told when it began.",
			details: "Was missing for: 26m1s\n" + since + "Recovered at: 2026-01-02 03:30 UTC\nTold before: yes\nObserver: node_a",
			kind:    "history", state: "new", level: "important",
		},
		"several outages after a failed notice": {
			send: func(ctx context.Context, n *Notifier) error {
				return n.BeatOutageHistory(ctx, "db_dump", []state.Outage{told(state.ToldPerhaps), told(state.ToldNo)})
			},
			title: "🕓 knell node_a: beat db_dump outage history", text: "Earlier notices failed or may not have arrived",
			ends:    "so check the service the notices go to.",
			details: "Outages: 2\nLongest outage: 26m1s\nLast recovered at: 2026-01-02 03:30 UTC\nTold before: 1 perhaps, 1 not attempted\nObserver: node_a",
			kind:    "history", state: "new", level: "important",
		},
		"several outages told late": {
			send: func(ctx context.Context, n *Notifier) error {
				return n.BeatOutageHistory(ctx, "db_dump", []state.Outage{told(state.ToldYes), told(state.ToldNo), told(state.ToldNo)})
			},
			title: "🕓 knell node_a: beat db_dump outage history", text: "Their missing notices did not fail",
			ends:    "so the service is not the place to look.",
			details: "Outages: 3\nLongest outage: 26m1s\nLast recovered at: 2026-01-02 03:30 UTC\nTold before: 1 yes, 2 not attempted\nObserver: node_a",
			kind:    "history", state: "new", level: "important",
		},
	} {
		t.Run(name, func(t *testing.T) {
			var got map[string]string
			if err := tc.send(t.Context(), service(t, "generic", keep(t, &got), nil)); err != nil {
				t.Fatalf("send = %v, want nil", err)
			}
			for field, want := range map[string]string{
				"app": "knell", "title": tc.title, "details": tc.details, "kind": tc.kind, "state": tc.state, "level": tc.level,
				"time": "2026-01-02T03:30:06Z",
			} {
				if got[field] != want {
					t.Errorf("%s = %q, want %q", field, got[field], want)
				}
			}
			if !strings.HasPrefix(got["text"], tc.text) || !strings.HasSuffix(got["text"], tc.ends) {
				t.Errorf("text = %q, want it to begin with %q and to end with %q", got["text"], tc.text, tc.ends)
			}
		})
	}
}

// The address is one no message is ever sent to, given as a number, so no name is
// looked up.
func TestNotifier_warns_of_an_address_that_refuses_every_notice(t *testing.T) {
	never := webhook.Values{"address": masked.NewSecret("http://169.254.1.1/sentinel")}
	for name, tc := range map[string]struct {
		values webhook.Values
		want   int
	}{
		"a server at home":  {values: nil, want: 0},
		"one never sent to": {values: never, want: 1},
	} {
		t.Run(name, func(t *testing.T) {
			n := service(t, "generic", func(http.ResponseWriter, *http.Request) { t.Error("the look-up reached the server") }, tc.values)
			logs := capture.Default(t)
			n.WarnRefused(t.Context())
			if got := logs.CountLevel(slog.LevelWarn, "notify.service.refused"); got != tc.want {
				t.Errorf("%d warnings, want %d", got, tc.want)
			}
			if got := fmt.Sprint(logs.Records()); strings.Contains(got, "sentinel") {
				t.Errorf("the log shows the address: %s", got)
			}
		})
	}
}

func TestNotifier_reaches_Discord_and_ntfy(t *testing.T) {
	o := state.Outage{Started: began, Observed: seen, Silence: seen.Sub(began)}

	var discord struct {
		Content  string `json:"content"`
		Mentions struct {
			Parse []string `json:"parse"`
		} `json:"allowed_mentions"`
	}
	n := service(t, "discord", func(w http.ResponseWriter, r *http.Request) {
		// Without it Discord answers 204 even for a message it does not save.
		if r.URL.Query().Get("wait") != "true" {
			t.Errorf("query = %q, want wait=true", r.URL.RawQuery)
		}
		keep(t, &discord)(w, r)
	}, nil)
	if err := n.BeatMissing(t.Context(), "db_dump", o); err != nil {
		t.Fatalf("Discord: %v", err)
	}
	if !strings.Contains(discord.Content, `db\_dump MISSING`) || discord.Mentions.Parse == nil || len(discord.Mentions.Parse) != 0 {
		t.Errorf("Discord got %+v, want the underscore escaped and nobody mentioned", discord)
	}

	var ntfy struct {
		Topic, Title string
		Priority     int
	}
	n = service(t, "ntfy", keep(t, &ntfy), webhook.Values{"topic": masked.NewSecret("alarms")})
	if err := n.BeatMissing(t.Context(), "db_dump", o); err != nil {
		t.Fatalf("ntfy: %v", err)
	}
	if ntfy.Topic != "alarms" || !strings.Contains(ntfy.Title, "db_dump MISSING") || ntfy.Priority != 5 {
		t.Errorf("ntfy got %+v, want the notice as it is with the highest priority", ntfy)
	}
}

func TestNotifier_failure_tells_the_reason_and_the_wait_and_no_address(t *testing.T) {
	o := state.Outage{Started: began, Observed: seen}
	n := service(t, "generic", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "7")
		w.WriteHeader(http.StatusTooManyRequests)
	}, nil)
	err := n.BeatMissing(t.Context(), "api", o)
	wait, ok := errors.AsType[interface {
		error
		RetryAfter() time.Duration
	}](err)
	if !ok || wait.RetryAfter() != 7*time.Second {
		t.Errorf("error = %v, want one that asks for 7s", err)
	}
	if !strings.Contains(err.Error(), "busy (status 429)") || strings.Contains(err.Error(), "sentinel") {
		t.Errorf("error = %q, want the reason and the status, and nothing of the path", err)
	}

	n = service(t, "discord", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"code": 50035, "message": "sentinel", "errors": {"embeds": {"0": {"description": {"_errors": [{"code": "BASE_TYPE_MAX_LENGTH", "message": "sentinel"}]}}}}}`)
	}, nil)
	if err := n.BeatMissing(t.Context(), "api", o); err == nil || strings.Contains(err.Error(), "sentinel") ||
		!strings.Contains(err.Error(), "(status 400)") || !strings.HasSuffix(err.Error(), ": 50035, embeds.0.description BASE_TYPE_MAX_LENGTH") {
		t.Errorf("error = %v, want Discord's own number and the field it blames, and none of its sentences", err)
	}

	n = service(t, "generic", func(w http.ResponseWriter, _ *http.Request) {
		if c, _, err := http.NewResponseController(w).Hijack(); err == nil {
			_ = c.(*net.TCPConn).SetLinger(0) // the close is a reset then
			_ = c.Close()
		}
	}, nil)
	if err := n.BeatMissing(t.Context(), "api", o); httpclient.CauseWord(err) != "reset" {
		t.Errorf("error = %v with the word %q, want one that says the connection was cut", err, httpclient.CauseWord(err))
	}

	ctx, cancel := context.WithCancel(t.Context())
	n = service(t, "generic", func(_ http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body) // else the server does not see the client go
		cancel()
		<-r.Context().Done()
	}, nil)
	if err := n.BeatMissing(ctx, "api", o); !errors.Is(err, context.Canceled) {
		t.Errorf("error = %v, want one that is context.Canceled: knell is stopping", err)
	}
}

// Only a no to the key or the address, which waiting does not mend.
func TestNotifier_says_when_the_key_is_refused(t *testing.T) {
	for status, want := range map[int]bool{
		http.StatusUnauthorized: true, http.StatusForbidden: true, http.StatusNotFound: true,
		http.StatusBadRequest: false, http.StatusTooManyRequests: false, http.StatusInternalServerError: false,
	} {
		n := service(t, "generic", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(status) }, nil)
		err := n.BeatMissing(t.Context(), "api", state.Outage{})
		refused, ok := errors.AsType[interface {
			error
			KeyRefused() bool
		}](err)
		if !ok || refused.KeyRefused() != want {
			t.Errorf("after %d the error is %v and says key refused %v, want %v", status, err, ok && refused.KeyRefused(), want)
		}
	}
}

func TestRefused_is_no_stop_of_knell(t *testing.T) {
	inner := &refused{error: fmt.Errorf("webhook: unreachable: %w", context.Canceled)}
	if errors.Is(inner, context.Canceled) {
		t.Error("a send that the transport gave up reads as a stop of knell")
	}
	if err := (&refused{error: fmt.Errorf("webhook: unreachable: %w", syscall.ECONNREFUSED)}); httpclient.CauseWord(err) != "refused" {
		t.Errorf("the word of %v = %q, want refused", err, httpclient.CauseWord(err))
	}
}
