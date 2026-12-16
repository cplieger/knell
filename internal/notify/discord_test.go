package notify

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/cplieger/go/health/v2"
	"github.com/cplieger/go/httpclient/v2"
	"github.com/cplieger/go/masked"
	"github.com/cplieger/go/slogx/capture"
	"github.com/cplieger/knell/internal/watch"
)

// webhookRecorder captures posted payloads and serves scripted status codes.
type webhookRecorder struct {
	statuses []int
	hits     atomic.Int64
	payloads chan discordMessage
}

func newWebhookRecorder(statuses ...int) *webhookRecorder {
	return &webhookRecorder{statuses: statuses, payloads: make(chan discordMessage, 16)}
}

func (rec *webhookRecorder) handler(t *testing.T) http.HandlerFunc {
	t.Helper()
	return func(w http.ResponseWriter, r *http.Request) {
		hit := rec.hits.Add(1)
		if r.Method != http.MethodPost {
			t.Errorf("method = %s, want POST", r.Method)
		}
		if ct := r.Header.Get("Content-Type"); ct != "application/json" {
			t.Errorf("content-type = %q", ct)
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			t.Errorf("reading body: %v", err)
		}
		var payload discordMessage
		if err := json.Unmarshal(body, &payload); err != nil {
			t.Errorf("payload not JSON: %v", err)
		}
		payload.raw = body
		rec.payloads <- payload
		status := rec.statuses[min(int(hit)-1, len(rec.statuses)-1)]
		w.WriteHeader(status)
	}
}

// newTestNotifier builds a notifier that dials direct.
func newTestNotifier(t *testing.T, webhookURL, node string) *Discord {
	t.Helper()
	return New(masked.NewSecret(webhookURL), node, nil)
}

// captureDeliveryLogs captures slog.Default()'s records for the duration of
// the test and restores the previous default afterwards, so a test can assert
// on httpclient.Do's per-attempt and exhausted lines. Records are asserted at the
// record level (message and raw attribute values) rather than through a
// handler's rendered text, so an assertion does not depend on a rendering step
// production may not use. slog.Default() is process-global, so a caller must
// NOT use t.Parallel.
func captureDeliveryLogs(t *testing.T) *capture.Recorder {
	t.Helper()
	return capture.Default(t)
}

// requireLogged fails the test when httpclient.Do's delivery lines are absent: every
// absence assertion against the log surface is vacuous if the records it scans
// were never emitted.
func requireLogged(t *testing.T, rec *capture.Recorder) {
	t.Helper()
	// Both of httpclient.Do's lines, not just "something logged": the per-attempt
	// retry line and the exhausted line are the surface these leak assertions
	// scan, so a run that emitted neither would satisfy them vacuously.
	if rec.Count("failed, retrying") == 0 || rec.Count("retries exhausted") == 0 {
		t.Fatalf("delivery logs missing httpclient's retry/exhausted lines, the leak assertion would be vacuous; records = %v", rec.Records())
	}
}

// liveSilence builds the value a live notice carries for a beat that has been
// unseen for d: the two instants watch measures the silence between. It exists
// so these tests construct the new watch.Transition parameter; the figure the
// notice renders is still exactly d (Transition.DownFor), so every expected
// string below is unchanged.
func liveSilence(d time.Duration) watch.Transition {
	started := time.Date(2026, 7, 23, 12, 0, 0, 0, time.UTC)
	return watch.Transition{Started: started, Observed: started.Add(d)}
}

// probeNotice is the payload for the tests whose subject is the retry loop, the
// attempt deadline, the rate-limit ceiling or the send budget. What the notice
// says is incidental to all of them, so it carries the minimum a render needs.
func probeNotice() *notice {
	return &notice{kind: kindMissing, id: "probe", guidance: "probe"}
}

func TestBeatMissingDelivers(t *testing.T) {
	t.Parallel()

	rec := newWebhookRecorder(http.StatusNoContent)
	srv := httptest.NewServer(rec.handler(t))
	defer srv.Close()

	d := newTestNotifier(t, srv.URL, "node-1")
	defer d.Close()

	if err := d.BeatMissing(t.Context(), "api", liveSilence(21*time.Minute+30*time.Second)); err != nil {
		t.Fatalf("BeatMissing: %v", err)
	}
	rendered := (<-rec.payloads).text()
	for _, want := range []string{"node-1", "api", "MISSING", "21m30s"} {
		if !strings.Contains(rendered, want) {
			t.Errorf("delivered notice %q missing %q", rendered, want)
		}
	}
}

// TestEveryNoticeSuppressesMentions pins the payload field that is the only
// mention control: escapeMarkdown deliberately leaves "@" alone (a backslash
// before it is not a Discord escape), so without allowed_mentions.parse = []
// a NODE_NAME carrying "@everyone" pings the channel on every notice.
// Discord ignores unknown JSON fields, so a typoed key fails no request and
// only this decode can catch it. One notice suffices: post is the single
// funnel every shape passes through.
func TestEveryNoticeSuppressesMentions(t *testing.T) {
	t.Parallel()

	bodies := make(chan []byte, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		bodies <- body
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)

	d := newTestNotifier(t, srv.URL, "@everyone")
	t.Cleanup(d.Close)

	if err := d.BeatMissing(t.Context(), "api", liveSilence(time.Hour)); err != nil {
		t.Fatalf("BeatMissing: %v", err)
	}
	var payload struct {
		Content         string `json:"content"`
		AllowedMentions *struct {
			Parse *[]string `json:"parse"`
		} `json:"allowed_mentions"`
	}
	if err := json.Unmarshal(<-bodies, &payload); err != nil {
		t.Fatalf("payload not JSON: %v", err)
	}
	if payload.AllowedMentions == nil || payload.AllowedMentions.Parse == nil || len(*payload.AllowedMentions.Parse) != 0 {
		t.Errorf("payload allowed_mentions = %+v, want parse present and empty: it is the only mention control", payload.AllowedMentions)
	}
	if !strings.Contains(payload.Content, "@everyone") {
		t.Errorf("content = %q, want the raw node name: suppression is the payload's job, not the escaper's", payload.Content)
	}
}

func TestMissingNoticeDoesNotPresumeTheBeatEverPinged(t *testing.T) {
	t.Parallel()

	// BeatMissing's wording must fit a beat configured in BEATS and never wired to
	// a sender (a typo'd id, a sender pointed at another observer), because the
	// boot-armed clock fires this notice one deadline after start and notify cannot
	// tell that case from a sender that stopped: Transition carries no "was ever
	// seen" bit. A rewording that presumes a previous ping sends the operator to a
	// sender that never existed while every other assertion here still passes.
	rec := newWebhookRecorder(http.StatusNoContent)
	srv := httptest.NewServer(rec.handler(t))
	t.Cleanup(srv.Close)

	d := newTestNotifier(t, srv.URL, "node-1")
	t.Cleanup(d.Close)

	if err := d.BeatMissing(t.Context(), "api", liveSilence(time.Hour)); err != nil {
		t.Fatalf("BeatMissing: %v", err)
	}
	rendered := (<-rec.payloads).text()
	for _, want := range []string{"check the sender", "anything is pinging this beat id at all"} {
		if !strings.Contains(rendered, want) {
			t.Errorf("the missing notice = %q, want it to say %q: the beat may never have been pinged at all, and this notice is the only place that says so", rendered, want)
		}
	}
}

func TestBeatRecoveredDelivers(t *testing.T) {
	t.Parallel()

	rec := newWebhookRecorder(http.StatusNoContent)
	srv := httptest.NewServer(rec.handler(t))
	defer srv.Close()

	d := newTestNotifier(t, srv.URL, "node-1")
	defer d.Close()

	if err := d.BeatRecovered(t.Context(), "api", liveSilence(45*time.Minute)); err != nil {
		t.Fatalf("BeatRecovered: %v", err)
	}
	rendered := (<-rec.payloads).text()
	for _, want := range []string{"node-1", "api", "recovered", "45m"} {
		if !strings.Contains(rendered, want) {
			t.Errorf("delivered notice %q missing %q", rendered, want)
		}
	}
}

// TestBeatOutageHistoryStatesTheTrueReasonForALateNotice pins the mapping from
// a record's delivery blame to the clause an operator acts on, for every shape of
// batch. Each case asserts BOTH the wording that belongs to its case and the
// wording that belongs to the OTHER one: a want-only assertion still passes if
// the clauses are swapped (they all mention the outage and a duration), and
// swapping them is precisely the bug this prevents — telling an operator to
// inspect a webhook that delivered this message on its first attempt, or
// vouching for one that had just refused it.
func TestBeatOutageHistoryStatesTheTrueReasonForALateNotice(t *testing.T) {
	t.Parallel()

	recovered := time.Date(2026, 7, 23, 14, 7, 0, 0, time.UTC)
	// outage builds one ended outage of span, blaming delivery or not; the spans
	// differ per entry only so the summary's "longest" is unambiguous.
	outage := func(span time.Duration, undelivered bool) watch.Outage {
		return watch.Outage{
			Started:     recovered.Add(-span),
			Recovered:   recovered,
			Undelivered: undelivered,
		}
	}
	const (
		webhookClause = "check the webhook"
		delayedOne    = "This notice is late because delivery was delayed"
		delayedAll    = "Delivery was delayed for every outage"
		// The nothing-attempted clauses. Only a refused delivery may send an
		// operator to the webhook, so these must not contain webhookClause.
		noAttemptOne = "no delivery was ever attempted for it"
		noAttemptAll = "No delivery was ever attempted for any of them"
		notThePlace  = "the webhook is not the place to look"
	)
	// wantFields carries the figures the card states as labelled values rather
	// than as prose, asserted by exact equality: a stronger oracle than the
	// substring it replaces. The Delivery row is what stops the compact field
	// and the description sentence disagreeing about the same fact.
	cases := map[string]struct {
		outages    []watch.Outage
		wantFields map[string]string
		want       []string
		forbid     []string
	}{
		// The reason the split exists: nothing was ever sent for this outage, so
		// the notice must not spend the operator's evening on a healthy webhook.
		"one outage nothing was attempted for": {
			outages: []watch.Outage{outage(12*time.Minute, false)},
			wantFields: map[string]string{
				"Was missing for": "12m0s",
				"Recovered at":    "2026-07-23 14:07 UTC",
				"Delivery":        "never attempted",
			},
			want:   []string{noAttemptOne, notThePlace},
			forbid: []string{webhookClause, delayedOne, "notifications were failing"},
		},
		"one outage whose alert the webhook refused": {
			outages: []watch.Outage{outage(12*time.Minute, true)},
			wantFields: map[string]string{
				"Was missing for": "12m0s",
				"Recovered at":    "2026-07-23 14:07 UTC",
				"Delivery":        "refused",
			},
			want:   []string{delayedOne, webhookClause},
			forbid: []string{noAttemptOne, notThePlace},
		},
		"a batch of outages nothing was attempted for": {
			outages: []watch.Outage{
				outage(12*time.Minute, false),
				outage(47*time.Minute, false),
			},
			wantFields: map[string]string{
				"Outages":           "2",
				"Longest outage":    "47m0s",
				"Last recovered at": "2026-07-23 14:07 UTC",
				"Delivery":          "none attempted",
			},
			want:   []string{noAttemptAll, notThePlace},
			forbid: []string{webhookClause, delayedAll},
		},
		"a batch of outages whose alerts the webhook all refused": {
			outages: []watch.Outage{
				outage(12*time.Minute, true),
				outage(47*time.Minute, true),
			},
			wantFields: map[string]string{
				"Outages":           "2",
				"Longest outage":    "47m0s",
				"Last recovered at": "2026-07-23 14:07 UTC",
				"Delivery":          "all refused",
			},
			want:   []string{delayedAll, webhookClause},
			forbid: []string{noAttemptAll, notThePlace},
		},
		// The batch a real webhook outage produces on a flapping beat: some
		// alerts refused, some outages over before a sweep could see them. Both
		// counts must be stated; picking one for the batch says something false
		// about the other outages.
		"a batch that mixes a refusal with an unattempted outage": {
			outages: []watch.Outage{
				outage(12*time.Minute, true),
				outage(47*time.Minute, true),
				outage(9*time.Minute, false),
			},
			wantFields: map[string]string{
				"Outages":        "3",
				"Longest outage": "47m0s",
				"Delivery":       "2 refused, 1 never attempted",
			},
			want: []string{
				"Delivery was delayed for 2 of them, so check the webhook", "For the other 1, no delivery was ever attempted", webhookClause,
			},
			// No single-case clause may stand in for a mixed batch.
			forbid: []string{delayedAll, noAttemptAll},
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			rec := newWebhookRecorder(http.StatusNoContent)
			srv := httptest.NewServer(rec.handler(t))
			defer srv.Close()

			d := newTestNotifier(t, srv.URL, "node-1")
			defer d.Close()

			if err := d.BeatOutageHistory(t.Context(), "api", tc.outages); err != nil {
				t.Fatalf("BeatOutageHistory: %v", err)
			}
			payload := <-rec.payloads
			rendered := payload.text()
			for _, want := range tc.want {
				if !strings.Contains(rendered, want) {
					t.Errorf("the notice %q is missing %q", rendered, want)
				}
			}
			for _, forbidden := range tc.forbid {
				if strings.Contains(rendered, forbidden) {
					t.Errorf("the notice %q states %q, which belongs to the other case", rendered, forbidden)
				}
			}
			for field, want := range tc.wantFields {
				if got := payload.field(t, field); got != want {
					t.Errorf("the %q field = %q, want %q", field, got, want)
				}
			}
		})
	}
}

func TestTransientFailureRetries(t *testing.T) {
	t.Parallel()

	// The gateway answers (502, 503, 504) retry within the call, like an
	// attempt timeout.
	for _, code := range []int{http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout} {
		t.Run(strconv.Itoa(code), func(t *testing.T) {
			t.Parallel()

			rec := newWebhookRecorder(code, http.StatusNoContent)
			srv := httptest.NewServer(rec.handler(t))
			defer srv.Close()

			d := newTestNotifier(t, srv.URL, "node-1")
			defer d.Close()

			if err := d.BeatMissing(t.Context(), "api", liveSilence(time.Hour)); err != nil {
				t.Fatalf("BeatMissing after retry: %v", err)
			}
			if got := rec.hits.Load(); got != 2 {
				t.Errorf("attempts = %d, want 2", got)
			}
		})
	}
}

func TestPermanentFailureDoesNotRetry(t *testing.T) {
	t.Parallel()

	rec := newWebhookRecorder(http.StatusNotFound)
	srv := httptest.NewServer(rec.handler(t))
	defer srv.Close()

	d := newTestNotifier(t, srv.URL, "node-1")
	defer d.Close()

	err := d.BeatMissing(t.Context(), "api", liveSilence(time.Hour))
	if err == nil {
		t.Fatal("BeatMissing on 404 = nil, want error")
	}
	if got := rec.hits.Load(); got != 1 {
		t.Errorf("attempts = %d, want 1 (no retry on 4xx)", got)
	}
}

// webhookURLRemedies are the fragments a redirect diagnostic must carry:
// DISCORD_WEBHOOK_URL holds the endpoint URL, DISCORD_WEBHOOK_URL_FILE names
// the secret file holding it, so neither is told to "point at" the endpoint.
var webhookURLRemedies = []string{
	"in DISCORD_WEBHOOK_URL,",
	"in the secret file named by DISCORD_WEBHOOK_URL_FILE",
}

func TestUnfollowedRedirectIsNotDelivery(t *testing.T) {
	t.Parallel()

	// A final 3xx (a redirect the client did not follow, here a bare 300
	// with no Location) means the webhook was NOT accepted: httpclient accepts
	// only a 2xx as success, so postAttempt reports an error and the sweep
	// keeps retrying delivery.
	rec := newWebhookRecorder(http.StatusMultipleChoices)
	srv := httptest.NewServer(rec.handler(t))
	defer srv.Close()

	d := newTestNotifier(t, srv.URL, "node-1")
	defer d.Close()

	err := d.BeatMissing(t.Context(), "api", liveSilence(time.Hour))
	if err == nil {
		t.Fatal("BeatMissing on 300 = nil, want error (unfollowed 3xx is not delivery)")
	}
	if got := rec.hits.Load(); got != 1 {
		t.Errorf("attempts = %d, want 1 (non-transient status, no per-attempt retry)", got)
	}
	// The diagnosis must stay factual for THIS case: a bare 300 with no
	// Location involves no hop and no policy refusal, so the message may not
	// blame a cross-origin or method-changing redirect (that shape never
	// reaches this branch — CheckRedirect's error surfaces on the transport
	// path). TestMethodChangingRedirectIsNotDelivery pins the policy itself.
	if !strings.Contains(err.Error(), "nothing was delivered") {
		t.Errorf("err = %v, want it to say nothing was delivered (a bare \"HTTP 300\" reads like a webhook-side rejection)", err)
	}
	for _, remedy := range webhookURLRemedies {
		if !strings.Contains(err.Error(), remedy) {
			t.Errorf("err = %v, want the remedy %q (each setting named with the value it takes)", err, remedy)
		}
	}
	for _, wrong := range []string{"cross-origin", "method-changing"} {
		if strings.Contains(err.Error(), wrong) {
			t.Errorf("err = %v, names %q as the cause, but a bare 300 with no Location was refused by no policy", err, wrong)
		}
	}
}

func TestSafeTransportErrorKeepsTheURLOutWithoutBreakingTheChain(t *testing.T) {
	t.Parallel()

	// net/http's *url.Error is the only error shape that embeds the request URL,
	// and a webhook URL's path is its credential. safeTransportError replaces the
	// message entirely, so its classifications are all that watch's shutdown
	// exemption (errors.Is(err, context.Canceled)) and httpclient's transient
	// classification can read. Nothing here publishes remote text or interpolates d.url, so no
	// text-matching backstop exists.
	const secret = "verysecretchaintoken"
	rawURL := "https://discord.example/api/webhooks/1234567890/" + secret

	// Both positions: the *url.Error at the top, and wrapped below another error.
	for name, in := range map[string]error{
		"bare url error":    &url.Error{Op: "Post", URL: rawURL, Err: context.Canceled},
		"wrapped url error": fmt.Errorf("attempt 3 failed: %w", &url.Error{Op: "Post", URL: rawURL, Err: context.Canceled}),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			if !strings.Contains(in.Error(), secret) {
				t.Fatalf("setup: input %q does not carry the credential, the assertion would be vacuous", in)
			}
			safe := safeTransportError(in)
			if !errors.Is(safe, context.Canceled) {
				t.Errorf("safeTransportError broke the errors.Is chain: %v", safe)
			}
			for _, leak := range []string{secret, "/api/webhooks/", "discord.example"} {
				if strings.Contains(safe.Error(), leak) {
					t.Errorf("safeTransportError kept %q from the request URL: %v", leak, safe)
				}
			}
		})
	}
}

// TestNestedURLErrorsAreFullyReducedBeforeClassification pins that no
// *url.Error is left anywhere in the chain safeTransportError classifies: a
// nested one would let httpclient.LogSafeError unwrap past transportError and
// render its own text. net/http builds that shape when a redirected request
// fails, and the inner cause is written from the response's Location header, so
// it is remote text that can echo the webhook path, which is the credential.
func TestNestedURLErrorsAreFullyReducedBeforeClassification(t *testing.T) {
	t.Parallel()

	const secret = "verysecretnestedtoken"
	remote := errors.New(`failed to parse Location header "/api/webhooks/1234567890/` + secret + `%zz"`)
	nested := &url.Error{
		Op:  "Post",
		URL: "https://discord.example/api/webhooks/1234567890/" + secret,
		Err: &url.Error{
			Op:  "Get",
			URL: "https://redirect.example/api/webhooks/1234567890/" + secret,
			Err: remote,
		},
	}
	if !strings.Contains(nested.Error(), secret) {
		t.Fatal("setup: the input does not carry the credential, the assertion would be vacuous")
	}

	got := safeTransportError(nested)
	if got.Error() != "webhook transport failed" {
		t.Errorf("safeTransportError(nested *url.Error).Error() = %q, want knell's own phrase", got.Error())
	}
	// Two surfaces, failing independently: the error itself, and the reduction
	// httpclient.Do's own attempt lines put it through.
	for surface, rendered := range map[string]error{
		"transport error":                     got,
		"reduced error as httpclient logs it": httpclient.LogSafeError(got),
	} {
		if rendered == nil {
			t.Errorf("%s = nil, want an error (a nil reports an undelivered notification as delivered)", surface)
			continue
		}
		for _, leak := range []string{secret, "/api/webhooks/", "discord.example", "redirect.example", "Location header"} {
			if strings.Contains(rendered.Error(), leak) {
				t.Errorf("%s kept %q from a nested *url.Error: %v", surface, leak, rendered)
			}
		}
	}
	// The remote-text cause is not reachable either: a caller walking the chain
	// to log a cause would print the credential.
	for _, reached := range unwrapAll(got) {
		if errors.Is(reached, remote) || strings.Contains(reached.Error(), secret) {
			t.Errorf("safeTransportError's chain reaches the remote-text cause: %v", reached)
		}
	}
}

// unwrapAll is err and every error an Unwrap walk reaches from it.
func unwrapAll(err error) []error {
	var out []error
	queue := []error{err}
	for len(queue) > 0 {
		e := queue[0]
		queue = queue[1:]
		if e == nil {
			continue
		}
		out = append(out, e)
		switch x := e.(type) {
		case interface{ Unwrap() error }:
			queue = append(queue, x.Unwrap())
		case interface{ Unwrap() []error }:
			queue = append(queue, x.Unwrap()...)
		}
	}
	return out
}

// TestSafeTransportErrorKeepsTheClassificationsCallersRead pins what survives
// the reduction: cancellation and deadline for watch and httpclient's
// terminal-context check, the transient verdict for httpclient's retry, and
// httpclient's redirect refusal, whose Error renders an origin only. Every
// error the chain reaches is checked for the credential.
func TestSafeTransportErrorKeepsTheClassificationsCallersRead(t *testing.T) {
	t.Parallel()

	const secret = "verysecretclasstoken"
	rawURL := "https://discord.example/api/webhooks/1234567890/" + secret
	wrap := func(cause error) error { return &url.Error{Op: "Post", URL: rawURL, Err: cause} }
	refused := &httpclient.RedirectRefusedError{Origin: "https://other.example", Reason: httpclient.RedirectOtherOrigin}

	for name, tc := range map[string]struct {
		in            error
		wantCanceled  bool
		wantDeadline  bool
		wantTransient bool
		wantRedirect  bool
	}{
		"canceled":           {in: wrap(context.Canceled), wantCanceled: true},
		"caller deadline":    {in: wrap(context.DeadlineExceeded), wantDeadline: true},
		"refused connection": {in: wrap(&net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}), wantTransient: true},
		"redirect refusal":   {in: wrap(fmt.Errorf("checking redirect: %w", refused)), wantRedirect: true},
		"remote text":        {in: wrap(errors.New(`parse "/api/webhooks/1234567890/` + secret + `%zz": invalid URL escape`))},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			got := safeTransportError(tc.in)
			if is := errors.Is(got, context.Canceled); is != tc.wantCanceled {
				t.Errorf("errors.Is(got, context.Canceled) = %t, want %t", is, tc.wantCanceled)
			}
			if is := errors.Is(got, context.DeadlineExceeded); is != tc.wantDeadline {
				t.Errorf("errors.Is(got, context.DeadlineExceeded) = %t, want %t", is, tc.wantDeadline)
			}
			if is := httpclient.IsTransient(got); is != tc.wantTransient {
				t.Errorf("httpclient.IsTransient(got) = %t, want %t", is, tc.wantTransient)
			}
			r, ok := errors.AsType[*httpclient.RedirectRefusedError](got)
			if ok != tc.wantRedirect || (ok && r.Reason != httpclient.RedirectOtherOrigin) {
				t.Errorf("errors.AsType[*httpclient.RedirectRefusedError](got) = %v, %t, want the refusal only when the cause held one", r, ok)
			}
			if ok && r.Origin != "" {
				t.Errorf("the recovered refusal keeps Origin %q, want none: a relay can build the hop target from the credential", r.Origin)
			}
			for _, reached := range unwrapAll(got) {
				for _, leak := range []string{secret, "/api/webhooks/", "discord.example"} {
					if strings.Contains(reached.Error(), leak) {
						t.Errorf("an error the chain reaches keeps %q: %v", leak, reached)
					}
				}
			}
		})
	}
}

func TestSafeTransportErrorNeverReducesAFailureToNil(t *testing.T) {
	t.Parallel()

	// postAttempt's return IS httpclient.Do's success signal, so a nil for a
	// *url.Error carrying a nil cause would report an UNDELIVERED notification
	// as delivered: watch would flip the beat to alerted and the missing
	// notice this app exists to send would never be retried.
	const secret = "verysecretclosedtoken"
	rawURL := "https://discord.example/api/webhooks/1234567890/" + secret

	got := safeTransportError(&url.Error{Op: "Post", URL: rawURL})
	if got == nil {
		t.Fatal("safeTransportError(*url.Error with a nil cause) = nil, want an error (a nil reports an undelivered notification as delivered)")
	}
	if strings.Contains(got.Error(), secret) {
		t.Errorf("the reduced error leaks the webhook credential: %v", got)
	}
}

// TestFormattedNotifierNeverRendersTheWebhookCredential covers a notifier that
// reaches a debug line, a test failure or a panic value: the webhook URL is
// held only masked, so no verb renders its credential components.
func TestFormattedNotifierNeverRendersTheWebhookCredential(t *testing.T) {
	t.Parallel()
	const id, token = "1234567890", "verysecretformattoken"
	d := New(masked.NewSecret("https://discord.com/api/webhooks/"+id+"/"+token+"?thread_id=secretthread"), "node-1", nil)
	t.Cleanup(d.Close)

	for _, verb := range []string{"%v", "%+v", "%#v", "%s"} {
		for name, v := range map[string]any{"value": *d, "pointer": d} {
			got := fmt.Sprintf(verb, v)
			for _, part := range []string{id, token, "secretthread"} {
				if strings.Contains(got, part) {
					t.Errorf("Sprintf(%q, %s) = %q, renders the credential component %q", verb, name, got, part)
				}
			}
		}
	}
}

func TestDeliveryLogsNeverLeakWebhookURL(t *testing.T) {
	// Deliberately NOT t.Parallel: slog.Default() is process-global.
	//
	// The returned-error assertions cannot cover the LOG surface: postAttempt
	// constructs the returned error URL-free, while httpclient.Do's per-attempt retry
	// and exhausted lines (both Debug here, via WithExhaustedLevel) log the RAW
	// attempt error through the type-based LogSafeError only. This pins that
	// surface end to end.
	const secret = "verysecretlogtoken"

	rec := captureDeliveryLogs(t)

	// Connection refused is transient, so all maxAttempts run and both the
	// per-attempt and exhausted lines are emitted.
	d := newTestNotifier(t, "http://127.0.0.1:9/api/webhooks/1234567890/"+secret, "node-1")
	t.Cleanup(d.Close)

	if err := d.BeatMissing(t.Context(), "api", liveSilence(time.Hour)); err == nil {
		t.Fatal("BeatMissing against a refused connection = nil, want error")
	}
	requireLogged(t, rec)
	if rec.Contains(secret) || rec.AttrContains("", "", secret) {
		t.Errorf("delivery logs leak the webhook credential; records = %v", rec.Records())
	}
}

// TestStatusBodyNeverPublishesAnUnrecognizedCode covers a relay that echoes a
// credential segment back as a code, in both positions a code is read from.
// Both surfaces are asserted: the returned error, which watch logs as its
// error attribute, and httpclient.Do's retry lines.
func TestStatusBodyNeverPublishesAnUnrecognizedCode(t *testing.T) {
	// Not t.Parallel: slog.Default() is process-global.
	for name, tc := range map[string]struct {
		body   string
		canary string
		detail string
	}{
		"form code":      {body: `{"code":50035,"errors":{"content":{"_errors":[{"code":"BACKUP_RELAY_CANARY"}]}}}`, canary: "BACKUP_RELAY_CANARY", detail: "Discord error code 50035 [content]"},
		"top-level code": {body: `{"code":1401234567}`, canary: "1401234567", detail: "unrecognized Discord error code"},
	} {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()

			rec := captureDeliveryLogs(t)
			d := newTestNotifier(t, srv.URL+"/hooks/"+tc.canary, "node-1")
			t.Cleanup(d.Close)

			err := d.BeatMissing(t.Context(), "api", liveSilence(time.Hour))
			if err == nil {
				t.Fatal("BeatMissing against a persistent 503 = nil, want error")
			}
			requireLogged(t, rec)
			if !strings.Contains(err.Error(), "HTTP 503") {
				t.Fatalf("err = %v, want the HTTP 503 status error", err)
			}
			// The rendered detail proves the body was read and walked.
			if !strings.Contains(err.Error(), tc.detail) {
				t.Errorf("err = %v, want the detail %q", err, tc.detail)
			}
			if strings.Contains(err.Error(), tc.canary) {
				t.Errorf("err = %v, publishes the unrecognized code %q", err, tc.canary)
			}
			if rec.Contains(tc.canary) || rec.AttrContains("", "", tc.canary) {
				t.Errorf("delivery logs publish the unrecognized code %q; records = %v", tc.canary, rec.Records())
			}
		})
	}
}

// TestDeliveryWithholdsAListedCodeTheWebhookURLContains covers the delivery
// path's echo check: a relay answering with a listed code and a listed form
// code that both appear in the configured URL gets neither published.
func TestDeliveryWithholdsAListedCodeTheWebhookURLContains(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"code":50035,"errors":{"content":{"_errors":[{"code":"BASE_TYPE_REQUIRED"}]}}}`))
	}))
	defer srv.Close()

	d := newTestNotifier(t, srv.URL+"/hooks/50035/BASE_TYPE_REQUIRED", "node-1")
	t.Cleanup(d.Close)

	err := d.BeatMissing(t.Context(), "api", liveSilence(time.Hour))
	if err == nil {
		t.Fatal("BeatMissing against a 400 = nil, want error")
	}
	if !strings.Contains(err.Error(), "unrecognized Discord error code [content]") {
		t.Errorf("err = %v, want the detail %q", err, "unrecognized Discord error code [content]")
	}
	for _, echo := range []string{"50035", "BASE_TYPE_REQUIRED"} {
		if strings.Contains(err.Error(), echo) {
			t.Errorf("err = %v, publishes %q, a component of the configured URL", err, echo)
		}
	}
}

// TestWatcherLogsTheSafeDetailOfAFailedDelivery follows a refused notice to
// the line an operator reads: the watcher's error attribute carries the
// rendered detail and not the unlisted code a relay echoed.
func TestWatcherLogsTheSafeDetailOfAFailedDelivery(t *testing.T) {
	// Not t.Parallel: slog.Default() is process-global.
	const canary = "BACKUP_RELAY_CANARY"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"code":50035,"errors":{"content":{"_errors":[{"code":"` + canary + `"}]}}}`))
	}))
	defer srv.Close()

	rec := captureDeliveryLogs(t)
	d := newTestNotifier(t, srv.URL+"/hooks/"+canary, "node-1")
	t.Cleanup(d.Close)

	// Started an hour ago with a one-minute deadline, so the first sweep finds
	// the beat missing.
	w, err := watch.New([]watch.Beat{{ID: "api", Deadline: time.Minute}}, d, quietLoops(t),
		watch.Cadence{Tick: 10 * time.Millisecond, SendBudget: SendBudget}, time.Now, time.Now().Add(-time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := w.Run(ctx); err != nil {
			t.Errorf("Run = %v, want nil", err)
		}
	}()
	const failed = "missing notification failed"
	var logged string
	for deadline := time.Now().Add(time.Minute); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if v, ok := rec.AttrValue(failed, "error"); ok {
			logged = v
			break
		}
	}
	cancel()
	<-done
	if logged == "" {
		t.Fatalf("no %q record with an error attribute; records = %v", failed, rec.Records())
	}
	if !strings.Contains(logged, "HTTP 503") || !strings.Contains(logged, "Discord error code 50035 [content]") {
		t.Errorf("the watcher's error attribute = %q, want the status and the detail Discord error code 50035 [content]", logged)
	}
	if rec.Contains(canary) || rec.AttrContains("", "", canary) {
		t.Errorf("the logs publish the unrecognized code %q; records = %v", canary, rec.Records())
	}
}

func TestStatusBodyEchoingTheRequestPathContributesNothing(t *testing.T) {
	// Not t.Parallel: slog.Default() is process-global.
	//
	// An edge in front of the webhook can answer with an error page echoing the
	// request URI, whose path is the credential. The body is never published in any
	// form, so the class is closed by construction. Both surfaces are asserted:
	// post's returned error, and httpclient.Do's retry lines, which log the attempt
	// error through LogSafeError alone. Only the status survives.
	const secret = "verysecretbodytoken"
	const secretPath = "/api/webhooks/1234567890/" + secret

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("502 Bad Gateway: upstream failed for " + r.URL.Path))
	}))
	defer srv.Close()

	rec := captureDeliveryLogs(t)

	d := newTestNotifier(t, srv.URL+secretPath, "node-1")
	t.Cleanup(d.Close)

	err := d.BeatMissing(t.Context(), "api", liveSilence(time.Hour))
	if err == nil {
		t.Fatal("BeatMissing against a persistent 503 = nil, want error")
	}
	requireLogged(t, rec)
	// The body is read and dropped, so the status is the whole verdict. Pinning
	// it keeps the absence assertions below meaningful: a run that failed before
	// the body was read would satisfy them without the branch under test ever
	// running.
	if !strings.Contains(err.Error(), "HTTP 503") {
		t.Fatalf("err = %v, want the HTTP 503 status error (the body branch must have run)", err)
	}
	// Not one byte of the body, and nothing derived from the request path.
	for _, leak := range []string{secret, "/api/webhook", "1234567890", "Bad Gateway", "upstream failed"} {
		if rec.Contains(leak) || rec.AttrContains("", "", leak) {
			t.Errorf("retry/exhausted logs carry %q from the response body; records = %v", leak, rec.Records())
		}
		if strings.Contains(err.Error(), leak) {
			t.Errorf("delivery error carries %q from the response body: %v", leak, err)
		}
	}
}

func TestSuccessfulResponsesAreDrainedForConnectionReuse(t *testing.T) {
	t.Parallel()

	// A private transport, since on the shared pool another test's churn evicts
	// the idle connection between the two notices. The oracle is reuse: net/http
	// discards an undrained connection, so two notices opening two connections
	// means knell closed a successful response without draining it, and every
	// notice would pay a fresh TLS handshake.
	var connections atomic.Int64
	var requests atomic.Int64
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(make([]byte, 1024))
	}))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)

	d := newTestNotifier(t, srv.URL, "node-1")
	t.Cleanup(d.Close)
	live := liveSilence(time.Hour)

	if err := d.BeatMissing(t.Context(), "api", live); err != nil {
		t.Fatalf("first BeatMissing: %v", err)
	}
	if err := d.BeatMissing(t.Context(), "db", live); err != nil {
		t.Fatalf("second BeatMissing: %v", err)
	}
	if got := requests.Load(); got != 2 {
		t.Errorf("requests = %d, want 2", got)
	}
	if got := connections.Load(); got != 1 {
		t.Errorf("connections = %d, want 1 (a successful response body must be drained so the connection is reusable)", got)
	}
}

func TestStatusBodyReportsDiscordErrorCode(t *testing.T) {
	t.Parallel()

	// Discord names why it rejected a POST as a numeric code and which field it
	// blamed in a nested "errors" object. Only a listed number, reported bare
	// since knell claims no meaning for it, and the blamed paths, mapped onto
	// knell's own payload field names with a listed form code each, are
	// published; every prose string is the other end's. A body with no code
	// leaves the status as the verdict. Each case uses a non-transient status.
	for name, tc := range map[string]struct {
		status  int
		body    string
		want    []string
		notWant []string
	}{
		"unknown webhook": {
			status:  http.StatusNotFound,
			body:    `{"message": "Unknown Webhook", "code": 10015}`,
			want:    []string{"HTTP 404", "Discord error code 10015"},
			notWant: []string{"Unknown Webhook", "10015 ("},
		},
		"invalid token": {
			status:  http.StatusUnauthorized,
			body:    `{"message": "Invalid Webhook Token", "code": 50027}`,
			want:    []string{"Discord error code 50027"},
			notWant: []string{"Invalid Webhook Token", "50027 ("},
		},
		"empty message": {
			status:  http.StatusBadRequest,
			body:    `{"message": "Cannot send an empty message", "code": 50006}`,
			want:    []string{"HTTP 400", "Discord error code 50006"},
			notWant: []string{"Cannot send an empty message"},
		},
		"invalid request body": {
			status:  http.StatusBadRequest,
			body:    `{"message": "Invalid Form Body", "code": 50035, "errors": {"content": {"_errors": [{"code": "BASE_TYPE_MAX_LENGTH", "message": "Must be 2000 or fewer in length."}]}}}`,
			want:    []string{"Discord error code 50035", "content: BASE_TYPE_MAX_LENGTH"},
			notWant: []string{"Invalid Form Body", "2000 or fewer"},
		},
		// The shape the embed makes reachable, and the reason the blamed path
		// is published at all: one of five limits, a bad colour, a malformed
		// timestamp and an empty field name all arrive as the same 50035.
		"invalid embed field names which one": {
			status:  http.StatusBadRequest,
			body:    `{"message": "Invalid Form Body", "code": 50035, "errors": {"embeds": {"0": {"fields": {"0": {"name": {"_errors": [{"code": "BASE_TYPE_REQUIRED", "message": "This field is required"}]}}}}}}}`,
			want:    []string{"Discord error code 50035", "embeds.0.fields.0.name: BASE_TYPE_REQUIRED"},
			notWant: []string{"Invalid Form Body", "This field is required"},
		},
		"listed code is reported bare": {
			status: http.StatusBadRequest,
			body:   `{"message": "Some Future Rejection", "code": 40333}`,
			want:   []string{"Discord error code 40333"},
			// No meaning, and none of Discord's own words: a parenthesis after
			// the number would be knell claiming to say what 40333 means.
			notWant: []string{"Some Future Rejection", "40333 ("},
		},
		"non-JSON body leaves the status alone": {
			status:  http.StatusBadRequest,
			body:    "Bad Request",
			want:    []string{"HTTP 400"},
			notWant: []string{"Bad Request", "Discord error code"},
		},
		"JSON without a code leaves the status alone": {
			status:  http.StatusBadRequest,
			body:    `{"message": "You are being rate limited.", "retry_after": 0.5}`,
			want:    []string{"HTTP 400"},
			notWant: []string{"rate limited", "retry_after", "Discord error code"},
		},
		"non-numeric code is no code": {
			status:  http.StatusBadRequest,
			body:    `{"code": "10015"}`,
			want:    []string{"HTTP 400"},
			notWant: []string{"Discord error code"},
		},
		"empty body leaves the status alone": {
			status:  http.StatusBadRequest,
			body:    "",
			want:    []string{"HTTP 400"},
			notWant: []string{"Discord error code"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()

			// localhost, not 127.0.0.1: every host label is a URL component,
			// and labels "0" and "1" would withhold those embed indexes.
			base := strings.Replace(srv.URL, "127.0.0.1", "localhost", 1)
			d := newTestNotifier(t, base+"/api/webhooks/1234567890/plainsegment", "node-1")
			defer d.Close()

			err := d.BeatMissing(t.Context(), "api", liveSilence(time.Hour))
			if err == nil {
				t.Fatalf("BeatMissing against a %d = nil, want error", tc.status)
			}
			for _, want := range tc.want {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("err = %v, want it to report %q", err, want)
				}
			}
			for _, notWant := range tc.notWant {
				if strings.Contains(err.Error(), notWant) {
					t.Errorf("err = %v, must not report %q", err, notWant)
				}
			}
		})
	}
}

func TestAttemptTimeoutIsRetried(t *testing.T) {
	t.Parallel()

	// A per-attempt deadline is a retryable condition, but httpclient.IsTransient
	// rejects a bare context.DeadlineExceeded as terminal caller cancellation
	// before it consults the Transient interface. httpclient.WithAttemptTimeout is
	// what tells it apart: the retry loop installs the bound itself and marks
	// an expiry that fired while the CALLER's context was still live. Without
	// the option every notification silently reduces to one attempt, and a
	// recovered notice is best-effort-once and would be lost outright.
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1) == 1 {
			// Outlast the first attempt's (shortened) deadline. The body is
			// drained first and the wait carries a hard bound because the
			// request context is NOT a reliable client-disconnect signal here
			// (with an unread body the server never notices the closed
			// connection), and an unbounded wait hangs the test binary
			// rather than failing it.
			_, _ = io.Copy(io.Discard, r.Body)
			select {
			case <-r.Context().Done():
			case <-time.After(2 * time.Second):
			}
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)

	d := newTestNotifier(t, srv.URL, "node-1")
	t.Cleanup(d.Close)
	// The seam is a test affordance, not the policy, so pin the production
	// wiring BEFORE shortening it: a New that drops the assignment leaves the
	// field zero, which httpclient reads as the option's ABSENCE (no per-attempt
	// bound at all), so a stalled webhook is bounded only by the client
	// timeout and its expiry is classified terminal instead of retryable.
	// Nothing below notices, because the assertions run against this
	// notifier's shortened deadline.
	if d.attemptTimeout != attemptTimeout {
		t.Fatalf("New() attemptTimeout = %s, want %s: a non-positive bound is httpclient's option-absent path, so no attempt deadline is applied", d.attemptTimeout, attemptTimeout)
	}
	// Shorten only this notifier's per-attempt deadline: the branch under
	// test cares that the ATTEMPT's bound fired while the caller's budget is
	// still live, not how long it took to fire.
	d.attemptTimeout = 100 * time.Millisecond

	if err := d.post(t.Context(), "missing probe", probeNotice()); err != nil {
		t.Fatalf("post() after a retried attempt timeout = %v, want nil", err)
	}
	if got := hits.Load(); got != 2 {
		t.Errorf("delivery attempts = %d, want 2 (an attempt timeout must be retried)", got)
	}
	// The production constants must keep the attempt context as the effective
	// bound: a Client.Timeout error does not carry context.DeadlineExceeded, so
	// an inverted ordering would preempt the attempt deadline and report the
	// failure as an anonymous client timeout instead of the classified phrase
	// (it is still retried, but the diagnostic is the point).
	if d.client.Timeout <= attemptTimeout {
		t.Errorf("client timeout %s <= per-attempt timeout %s: the transport bound would preempt the attempt context", d.client.Timeout, attemptTimeout)
	}
}

// TestNewUsesProductionAttemptTimeout pins the per-attempt bound against a
// LITERAL, because every other assertion on it compares the wired field with
// the same production constant and therefore moves with any change to it. The
// value is a policy an operator depends on: shrinking it turns a slow-but-
// working webhook into a retried failure, and growing it lets a stalled POST
// eat the client timeout before the retries are spent.
func TestNewUsesProductionAttemptTimeout(t *testing.T) {
	t.Parallel()

	d := newTestNotifier(t, "https://discord.example/api/webhooks/1234567890/plainsegment", "node-1")
	t.Cleanup(d.Close)

	if got, want := d.attemptTimeout, 10*time.Second; got != want {
		t.Errorf("New() attempt timeout = %s, want %s", got, want)
	}
}

func TestAttemptTimeoutReportsSafeDiagnostic(t *testing.T) {
	t.Parallel()

	// The exhausted attempt timeout is the whole incident record an operator
	// reads (httpclient.Do returns it verbatim, watch logs it at Error). Four
	// properties keep it useful and safe, and only driving the real retry loop
	// exercises them: knell's own phrase is carried, httpclient classifies it
	// transient (so every attempt is spent, not just the first), the deadline
	// stays visible to errors.Is for knell's own callers, and no part of the
	// webhook URL reaches the message.
	const secret = "verysecrettimeouttoken"
	d := newTestNotifier(t, "https://discord.example/api/webhooks/1234567890/"+secret, "node-1")
	t.Cleanup(d.Close)
	d.attemptTimeout = time.Millisecond
	var hits atomic.Int32
	d.client.Transport = roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		hits.Add(1)
		<-r.Context().Done()
		return nil, r.Context().Err()
	})

	err := d.post(t.Context(), "missing probe", probeNotice())
	if err == nil {
		t.Fatal("post() with every attempt timing out = nil, want error")
	}
	if got := hits.Load(); got != maxAttempts {
		t.Errorf("delivery attempts = %d, want %d (an attempt timeout must be retried, not terminal)", got, maxAttempts)
	}
	// "webhook transport failed" is safeTransportError's phrase for the cause;
	// the cause's own text is never rendered, because a transport cause can be
	// written from a response header (see
	// FuzzRedirectResponsesNeverCarryLocationText).
	if !strings.Contains(err.Error(), "webhook transport failed") {
		t.Errorf("timeout error = %q, want it to contain knell's own phrase", err)
	}
	if !httpclient.IsAttemptTimeout(err) {
		t.Errorf("httpclient.IsAttemptTimeout(%v) = false, want the per-attempt bound to be marked", err)
	}
	if !httpclient.IsTransient(err) {
		t.Errorf("httpclient.IsTransient(%v) = false, want a retryable attempt timeout", err)
	}
	// The mark WRAPS instead of replacing, so the timeout stays legible to
	// knell's own callers. The old hand-rolled error deliberately hid this to
	// stay retryable; WithAttemptTimeout does not have to.
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("timeout error = %v, want the expired deadline to remain visible to errors.Is", err)
	}
	if strings.Contains(err.Error(), secret) {
		t.Errorf("timeout error leaks the webhook credential: %v", err)
	}
}

func TestRateLimitWaitIsCappedByKnellsOwnCeiling(t *testing.T) {
	t.Parallel()

	// A 429's Retry-After is the OTHER end's number, and honoring it verbatim
	// parks the sweep's single sender: no beat's notice is delivered during that
	// window while /healthz stays green. Two bounds, and only both together
	// bound the park: this ceiling caps ONE wait (and IS the wait when no
	// Retry-After header parses), and sendBudget caps the delivery. Nothing else
	// in the package pins either -- every other assertion here is satisfied by a
	// ceiling of 30s, of 30 minutes, or of 0 (httpclient's own 60s fallback)
	// identically.
	var attempts atomic.Int64
	d := newTestNotifier(t, "https://discord.example/api/webhooks/1234567890/plainsegment", "node-1")
	t.Cleanup(d.Close)
	// The seam is a test affordance, not the policy, so pin the production
	// wiring BEFORE shortening it: a New that drops either assignment leaves the
	// field zero, which is httpclient's option-absent path -- its own 60s cap for the
	// ceiling, and no budget at all for the delivery. Neither shows up in the
	// timing assertions below, which run against this notifier's shortened
	// values.
	if d.rateLimitMaxWait != rateLimitMaxWait {
		t.Fatalf("New() rateLimitMaxWait = %s, want %s: httpclient falls back to its own 60s cap for a non-positive ceiling", d.rateLimitMaxWait, rateLimitMaxWait)
	}
	if d.sendBudget != SendBudget {
		t.Fatalf("New() sendBudget = %s, want %s: a non-positive budget is ContextWithDefaultTimeout's pass-through path, so the delivery keeps whatever the caller brought -- for watch's ctx, no deadline at all", d.sendBudget, SendBudget)
	}
	if rateLimitMaxWait <= 0 || SendBudget > 4*watch.DefaultTick {
		t.Errorf("rateLimitMaxWait = %s gives sendBudget = %s, want a positive ceiling whose delivery budget stays within four %s sweep ticks: the sweep is the single sender, so the budget is what holds every other beat's notice", rateLimitMaxWait, SendBudget, watch.DefaultTick)
	}
	// The budget has a floor: httpclient parks up to rateLimitMaxWait before a
	// retry and then spends up to attemptTimeout on it, so a budget below one park
	// plus one attempt makes maxAttempts behave as 1 behind a header-less 429. A
	// non-positive budget is worse: ContextWithDefaultTimeout passes it through,
	// leaving the delivery and the sweep's single sender with no deadline.
	if SendBudget <= rateLimitMaxWait+attemptTimeout {
		t.Errorf("SendBudget = %s, want more than one %s rate-limit park plus one %s attempt: a budget the retry schedule cannot fit inside is spent on attempt one, so the other %d never run", SendBudget, rateLimitMaxWait, attemptTimeout, maxAttempts-1)
	}
	// Shorten only this notifier's ceiling: the branch under test cares that
	// knell's own ceiling bounds the wait, not how long the production one is.
	const ceiling = 50 * time.Millisecond
	d.rateLimitMaxWait = ceiling
	d.client.Transport = roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		attempts.Add(1)
		if _, copyErr := io.Copy(io.Discard, r.Body); copyErr != nil {
			t.Errorf("reading request body: %v", copyErr)
		}
		header := make(http.Header)
		// An hour: the shape a global rate limit or an edge in front of the
		// webhook answers with, and far past any wait this app can afford.
		header.Set("Retry-After", "3600")
		return &http.Response{
			StatusCode: http.StatusTooManyRequests,
			Status:     "429 Too Many Requests",
			Header:     header,
			Body:       http.NoBody,
			Request:    r,
		}, nil
	})

	// The caller's budget is bounded so an UNCAPPED wait fails this test in
	// seconds instead of hanging the package for the hour the response asked
	// for: httpclient observes the dead context before its next retry, so the
	// attempt count below is what reports the regression. That deadline is also
	// what the door defers to, so this half measures the ceiling alone.
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	start := time.Now()
	err := d.post(ctx, "missing probe", probeNotice())
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("post() against a permanent 429 = nil, want error")
	}
	if got := attempts.Load(); got != int64(maxAttempts) {
		t.Errorf("delivery attempts = %d, want %d: every rate-limited attempt must be spent within the caller's budget, which only knell's own ceiling on the wait guarantees", got, maxAttempts)
	}
	// The ceiling was the wait, and it was actually waited: a ceiling silently
	// reduced to zero would spend the attempts with no back-pressure at all.
	if elapsed < 2*ceiling {
		t.Errorf("delivery took %s, want at least %s (one ceiling-long wait before each of the %d retries)", elapsed, 2*ceiling, maxAttempts-1)
	}
	// The budget, not the sum of the waits, is what the sender pays. The same
	// permanent 429 under a budget shorter than two waits, on a ctx carrying no
	// deadline of its own -- watch's shape, and the only one the door bounds:
	// the loop is cut mid-park, so the last attempt never runs. For a missing or
	// history notice the sweep re-posts it; for the fire-once recovered notice
	// that cut attempt is a permanently dropped message.
	d.sendBudget = ceiling + ceiling/2
	attempts.Store(0)
	err = d.post(t.Context(), "missing probe", probeNotice())
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("post() against a permanent 429 under a %s budget = %v, want the budget's own expiry", d.sendBudget, err)
	}
	if got := attempts.Load(); got >= int64(maxAttempts) {
		t.Errorf("delivery attempts = %d, want fewer than %d: the budget bounds the whole delivery, so it cuts the retry loop instead of waiting out every ceiling", got, maxAttempts)
	}
}

// TestNoticesEscapeDiscordMarkdownInConfiguredValues is the oracle for the
// escaping every notice depends on. Without it, dropping escapeMarkdown at
// either of its two call sites (New for the node, message for the id) leaves
// the whole suite green. It also pins the other half of the rule the embed
// introduced: the escaped forms may occupy only a slot that RENDERS markdown,
// so the title carries the RAW id and no backslash at all.
func TestNoticesEscapeDiscordMarkdownInConfiguredValues(t *testing.T) {
	t.Parallel()

	// The two values a notice interpolates that knell did not write itself: a
	// beat id (config's grammar admits "_") and a node name (arbitrary,
	// byte-capped only and exactly as the operator supplied it, so it can carry
	// Discord's masked-link
	// delimiters). Left literal, Discord CONSUMES the markup characters, so the
	// notice names a beat matching nothing in BEATS and nothing on /api/beats/{id}/ping,
	// and the node reads as something other than the configured identity.
	const (
		id       = "db_backup_nightly"
		node     = "obs*1[x](https://example)"
		wantID   = `db\_backup\_nightly`
		wantNode = `obs\*1\[x\](https://example)`
	)
	outage := watch.Outage{
		Started:     time.Date(2026, 7, 23, 12, 0, 0, 0, time.UTC),
		Recovered:   time.Date(2026, 7, 23, 12, 30, 0, 0, time.UTC),
		Undelivered: true,
	}
	sends := map[string]func(*Discord) error{
		"missing":   func(d *Discord) error { return d.BeatMissing(t.Context(), id, liveSilence(time.Hour)) },
		"recovered": func(d *Discord) error { return d.BeatRecovered(t.Context(), id, liveSilence(time.Hour)) },
		"history one": func(d *Discord) error {
			return d.BeatOutageHistory(t.Context(), id, []watch.Outage{outage})
		},
		"history several": func(d *Discord) error {
			return d.BeatOutageHistory(t.Context(), id, []watch.Outage{outage, outage})
		},
	}
	for name, send := range sends {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			rec := newWebhookRecorder(http.StatusNoContent)
			srv := httptest.NewServer(rec.handler(t))
			defer srv.Close()
			d := newTestNotifier(t, srv.URL, node)
			defer d.Close()

			if err := send(d); err != nil {
				t.Fatalf("sending the %s notice: %v", name, err)
			}
			payload := <-rec.payloads
			for _, want := range []string{wantID, wantNode} {
				if !strings.Contains(payload.Content, want) {
					t.Errorf("the %s notice content = %q, want it to carry %q: Discord eats an unescaped markup character instead of styling it, so the operator cannot copy the beat id or the node name out of the notice", name, payload.Content, want)
				}
			}
			if observer := payload.field(t, "Observer"); !strings.Contains(observer, wantNode) {
				t.Errorf("the %s notice Observer field = %q, want it to carry %q: a field value renders markdown, so the escaped form belongs there", name, observer, wantNode)
			}
			// The title does NOT render markdown, so an escaped id there would
			// publish the backslashes and the operator could not copy the beat
			// id out of the card heading.
			title := payload.onlyEmbed(t).Title
			if !strings.Contains(title, id) {
				t.Errorf("the %s notice title = %q, want the raw beat id %q", name, title, id)
			}
			if strings.Contains(title, `\`) {
				t.Errorf("the %s notice title = %q, want no backslash: the title renders no markdown, so an escape there is published verbatim", name, title)
			}
		})
	}
}

// TestBeatMissingEscapesEveryDiscordMarkdownCharacterInNodeName gives each
// markdownEscaper mapping its own named oracle. The test above pins only the
// asterisk, the brackets and the beat-id underscore, so deleting the
// backslash, tilde, backtick or pipe entry leaves the suite green while the
// configured observer identity is rendered as something else — NODE_NAME is
// byte-capped only and arrives exactly as the operator supplied it, so it can
// carry any of them.
func TestBeatMissingEscapesEveryDiscordMarkdownCharacterInNodeName(t *testing.T) {
	t.Parallel()

	cases := map[string]struct {
		node string
		want string
	}{
		"backslash":       {node: `a\b`, want: `a\\b`},
		"asterisk":        {node: "a*b", want: `a\*b`},
		"underscore":      {node: "a_b", want: `a\_b`},
		"tilde":           {node: "a~b", want: `a\~b`},
		"backtick":        {node: "a`b", want: "a\\`b"},
		"pipe":            {node: "a|b", want: `a\|b`},
		"opening bracket": {node: "a[b", want: `a\[b`},
		"closing bracket": {node: "a]b", want: `a\]b`},

		"CRLF collapses to a space": {node: "a\r\nb", want: "a b"},
		"CR collapses to a space":   {node: "a\rb", want: "a b"},
		"LF collapses to a space":   {node: "a\nb", want: "a b"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			rec := newWebhookRecorder(http.StatusNoContent)
			srv := httptest.NewServer(rec.handler(t))
			t.Cleanup(srv.Close)

			d := newTestNotifier(t, srv.URL, tc.node)
			t.Cleanup(d.Close)

			if err := d.BeatMissing(t.Context(), "api", liveSilence(time.Hour)); err != nil {
				t.Fatalf("BeatMissing: %v", err)
			}
			content := (<-rec.payloads).Content
			if want := "[knell " + tc.want + "]"; !strings.Contains(content, want) {
				t.Errorf("BeatMissing node = %q, want %q", content, want)
			}
		})
	}
}

func TestEscapeMarkdownLeavesEveryOtherCharacterAlone(t *testing.T) {
	t.Parallel()

	// The other half of escapeMarkdown's contract: only Discord's own markup
	// characters are backslash-escaped (line breaks are collapsed and sit below this
	// loop's 0x20 floor). Discord strips a backslash only before its markup, so an
	// entry for anything else publishes the backslash and the operator can no longer
	// copy the value out of the alert.
	const markup = "\\*_~`|[]"
	for r := rune(0x20); r < 0x7f; r++ {
		if strings.ContainsRune(markup, r) {
			continue
		}
		in := "a" + string(r) + "b"
		if got := escapeMarkdown(in); got != in {
			t.Errorf("escapeMarkdown(%q) = %q, want it unchanged: %q is not one of Discord's markup characters, so Discord leaves the backslash visible and the configured beat id or node name cannot be read off the notice", in, got, string(r))
		}
	}
	// Whole values a deployment really configures, including the shapes the
	// loop's single-character cases cannot show: a hyphenated beat id (every
	// README example and both beats of a real deployment) and a non-ASCII node
	// name, since NODE_NAME is byte-capped only and arrives exactly as the
	// operator supplied it.
	for _, in := range []string{"cron-backup", "watchdog-mimir", "caf\u00e9", "obs\u00a01"} {
		if got := escapeMarkdown(in); got != in {
			t.Errorf("escapeMarkdown(%q) = %q, want it unchanged: it carries no Discord markup character", in, got)
		}
	}
}

func TestRequestBuildErrorNeverLeaksWebhookURL(t *testing.T) {
	t.Parallel()

	// A control character makes http.NewRequestWithContext reject the URL;
	// the raw parse error embeds the full URL (with its secret path), so
	// the returned error must be reduced to the cause only.
	d := newTestNotifier(t, "http://127.0.0.1:9/api/webhooks/1234567890/verysecrettoken\x00", "node-1")
	defer d.Close()

	err := d.BeatMissing(t.Context(), "api", liveSilence(time.Hour))
	if err == nil {
		t.Fatal("expected request-build error")
	}
	if strings.Contains(err.Error(), "verysecrettoken") {
		t.Errorf("request-build error leaks webhook secret: %v", err)
	}
}

// roundTripperFunc adapts a function to http.RoundTripper so a test can
// answer a delivery attempt without a listener, a socket or a dial.
type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestCanceledDeliveryErrorIsCanceled(t *testing.T) {
	t.Parallel()

	// watch.sweep and watch.sendRecovered key their shutdown handling on
	// errors.Is(err, context.Canceled): an abandoned send must not count
	// as failed (KnellNotifyFailing would page on every shutdown). That
	// contract crosses post's whole wrap chain (client error -> safeTransportError,
	// whose Error() renders only knell's phrase and whose Is is the only thing
	// carrying the cancellation -> %w wrap), so pin it against the real
	// notifier: dropping transportError.Is fails here, not in watch.
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {
		select {
		case started <- struct{}{}:
		default:
		}
		<-release
	}))
	defer srv.Close()
	defer close(release)

	d := newTestNotifier(t, srv.URL, "node-1")
	defer d.Close()

	ctx, cancel := context.WithCancel(t.Context())
	go func() {
		<-started
		cancel()
	}()

	err := d.BeatMissing(ctx, "api", liveSilence(time.Hour))
	if err == nil {
		t.Fatal("BeatMissing with canceled context = nil, want error")
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v, want errors.Is(err, context.Canceled) to hold through the wrap chain", err)
	}
}

func TestPlainServerErrorIsTerminalPerAttempt(t *testing.T) {
	t.Parallel()

	// A 500, a 507 or an unregistered 5xx can come after Discord posted the
	// message, and the webhook takes no idempotency key, so repeating the
	// POST in the call can post the notice twice. Only the gateway answers
	// (502, 503, 504) retry within the call; for the rest the call fails at
	// once and the watch sweep owns the retry. If one of them joined the
	// in-call retry set, the second scripted status (204) would make this
	// call succeed.
	for _, code := range []int{http.StatusInternalServerError, http.StatusInsufficientStorage, 520} {
		t.Run(strconv.Itoa(code), func(t *testing.T) {
			t.Parallel()

			rec := newWebhookRecorder(code, http.StatusNoContent)
			srv := httptest.NewServer(rec.handler(t))
			defer srv.Close()

			d := newTestNotifier(t, srv.URL, "node-1")
			defer d.Close()

			err := d.BeatMissing(t.Context(), "api", liveSilence(time.Hour))
			if err == nil {
				t.Fatalf("BeatMissing on %d = nil, want error (sweep-level retry owns this failure)", code)
			}
			if got := rec.hits.Load(); got != 1 {
				t.Errorf("attempts = %d, want 1 (%d is not retried within the call)", got, code)
			}
		})
	}
}

func TestSettledServerErrorIsTerminalPerAttempt(t *testing.T) {
	t.Parallel()

	// A 501 repeats on every attempt, so httpclient.IsRetryableStatus rejects it:
	// the call fails at once and the watch sweep owns the retry. If 501 ever
	// joined the in-call retry set, the second scripted status (204) would
	// make this call succeed.
	rec := newWebhookRecorder(http.StatusNotImplemented, http.StatusNoContent)
	srv := httptest.NewServer(rec.handler(t))
	defer srv.Close()

	d := newTestNotifier(t, srv.URL, "node-1")
	defer d.Close()

	err := d.BeatMissing(t.Context(), "api", liveSilence(time.Hour))
	if err == nil {
		t.Fatal("BeatMissing on 501 = nil, want error (sweep-level retry owns this failure)")
	}
	if got := rec.hits.Load(); got != 1 {
		t.Errorf("attempts = %d, want 1 (501 is not in the retry set)", got)
	}
}

func TestMethodChangingRedirectIsNotDelivery(t *testing.T) {
	t.Parallel()

	// A same-host 302 is a hop net/http would follow as a bodyless GET.
	// The client's redirect policy must refuse it, surfacing the 302, which
	// is not a delivery. This is also the only test pinning that New
	// installs a redirect policy at all: with none, net/http would follow
	// the hop, /finish would answer 204, and the send would look delivered
	// even though the payload never reached the webhook.
	var postHits, redirectedHits atomic.Int64
	mux := http.NewServeMux()
	mux.HandleFunc("/start", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			postHits.Add(1)
		}
		http.Redirect(w, r, "/finish", http.StatusFound)
	})
	mux.HandleFunc("/finish", func(w http.ResponseWriter, _ *http.Request) {
		redirectedHits.Add(1)
		w.WriteHeader(http.StatusNoContent)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	d := newTestNotifier(t, srv.URL+"/start", "node-1")
	defer d.Close()

	if err := d.BeatMissing(t.Context(), "api", liveSilence(time.Hour)); err == nil {
		t.Fatal("BeatMissing through a POST-to-GET redirect = nil, want delivery error")
	}
	if got := postHits.Load(); got != 1 {
		t.Errorf("initial POST hits = %d, want 1", got)
	}
	if got := redirectedHits.Load(); got != 0 {
		t.Errorf("redirect target hits = %d, want 0 (the webhook POST must not become GET)", got)
	}
}

func TestCrossHostRedirectIsNotDelivery(t *testing.T) {
	t.Parallel()

	// A 307 preserves the method, so WithPreserveMethod does not refuse it:
	// the origin rule is what stands between a hijacked Location header and
	// posting the notice to an origin the operator never named. The target
	// listens on a different HOSTNAME; TestCrossPortRedirectIsNotDelivery
	// covers the different-port case.
	var targetHits atomic.Int64
	ln, lnErr := net.Listen("tcp", "127.0.0.2:0")
	if lnErr != nil {
		t.Skipf("no second loopback address available: %v", lnErr)
	}
	target := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		targetHits.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	target.Listener.Close()
	target.Listener = ln
	target.Start()
	defer target.Close()

	const secretPath = "/api/webhooks/1234567890/verysecrettoken"
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/relay", http.StatusTemporaryRedirect)
	}))
	defer origin.Close()

	d := newTestNotifier(t, origin.URL+secretPath, "node-1")
	defer d.Close()

	err := d.BeatMissing(t.Context(), "api", liveSilence(time.Hour))
	if err == nil {
		t.Fatal("BeatMissing through a cross-host 307 = nil, want a delivery error")
	}
	if got := targetHits.Load(); got != 0 {
		t.Errorf("cross-host redirect target hits = %d, want 0 (the notice must not reach another origin)", got)
	}
	if strings.Contains(err.Error(), "verysecrettoken") {
		t.Errorf("refused-redirect error leaks the webhook credential: %v", err)
	}
}

func TestCrossPortRedirectIsNotDelivery(t *testing.T) {
	t.Parallel()

	// Both listeners are on 127.0.0.1, so a host-only rule (httpclient.WithSameHost)
	// follows this hop and re-POSTs the notice, with the credential path, to
	// the other port.
	for _, status := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			t.Parallel()

			var targetHits atomic.Int64
			target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				targetHits.Add(1)
				w.WriteHeader(http.StatusNoContent)
			}))
			defer target.Close()

			origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, target.URL+r.URL.Path, status)
			}))
			defer origin.Close()

			d := newTestNotifier(t, origin.URL+"/api/webhooks/1234567890/verysecrettoken", "node-1")
			defer d.Close()

			err := d.BeatMissing(t.Context(), "api", liveSilence(time.Hour))
			if err == nil {
				t.Fatalf("BeatMissing through a cross-port %d = nil, want a delivery error", status)
			}
			if got := targetHits.Load(); got != 0 {
				t.Errorf("cross-port redirect target hits = %d, want 0 (the notice and its credential path must not reach another origin)", got)
			}
			if refused, ok := errors.AsType[*httpclient.RedirectRefusedError](err); !ok || refused.Reason != httpclient.RedirectOtherOrigin {
				t.Errorf("BeatMissing through a cross-port %d = %v, want httpclient's RedirectOtherOrigin refusal in its chain", status, err)
			}
			if !strings.Contains(err.Error(), "redirected to another origin") {
				t.Errorf("refused-redirect error = %q, want it to name the cross-origin redirect", err)
			}
			for _, remedy := range webhookURLRemedies {
				if !strings.Contains(err.Error(), remedy) {
					t.Errorf("refused-redirect error = %q, want the remedy %q (each setting named with the value it takes)", err, remedy)
				}
			}
			if strings.Contains(err.Error(), "verysecrettoken") {
				t.Errorf("refused-redirect error leaks the webhook credential: %v", err)
			}
		})
	}
}

func redirectOnce(t *testing.T, from, to string) (sent int, err error) {
	t.Helper()
	d := New(masked.NewSecret(from), "node-1", nil)
	defer d.Close()
	d.client.Transport = roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		sent++
		if sent > 1 {
			return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody, Request: r}, nil
		}
		header := make(http.Header)
		header.Set("Location", to)
		return &http.Response{StatusCode: http.StatusTemporaryRedirect, Header: header, Body: http.NoBody, Request: r}, nil
	})
	_, err = d.postAttempt(t.Context(), []byte(`{"content":"hop"}`))
	return sent, err
}

// An origin is scheme, host and effective port (RFC 6454 section 4), so only
// a default port written out, a name's ASCII case or the spelling of an IP
// literal's address may differ.
func TestSameOriginSpellingIsFollowed(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct{ name, from, to string }{
		{"explicit https default port", "https://discord.example/a", "https://discord.example:443/b"},
		{"explicit http default port", "http://discord.example:80/a", "http://discord.example/b"},
		{"host case differs", "https://discord.example/a", "https://Discord.EXAMPLE/b"},
		{"IPv6 spelling differs", "https://[2001:db8::a]/a", "https://[2001:DB8:0:0::A]:443/b"},
		{"identical IPv6 zone", "https://[fe80::1%25eth0]/a", "https://[fe80::1%25eth0]/b"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			sent, err := redirectOnce(t, tc.from, tc.to)
			if err != nil {
				t.Errorf("postAttempt through a 307 from %s to %s = %v, want delivery", tc.from, tc.to, err)
			}
			if sent != 2 {
				t.Errorf("requests sent = %d, want 2 (the same-origin hop must be followed)", sent)
			}
		})
	}
}

func TestOtherOriginRedirectIsNotSent(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct{ name, from, to string }{
		{"other port", "https://discord.example/a", "https://discord.example:8443/b"},
		{"other port both explicit", "http://127.0.0.1:8080/a", "http://127.0.0.1:8081/b"},
		{"scheme upgrade", "http://discord.example/a", "https://discord.example/b"},
		{"scheme downgrade on the same port", "https://discord.example/a", "http://discord.example:443/b"},
		{"other host", "https://discord.example/a", "https://other.example/b"},
		{"non-ASCII fold is not a match", "https://k.example/a", "https://\u212a.example/b"},
		{"other IPv6 address", "https://[::1]/a", "https://[::2]/b"},
		{"IPv6 zone dropped", "https://[fe80::1%25eth0]/a", "https://[fe80::1]/b"},
		{"IP literal against a name", "https://127.0.0.1/a", "https://localhost/b"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			sent, err := redirectOnce(t, tc.from, tc.to)
			if sent != 1 {
				t.Errorf("requests sent = %d, want 1 (the hop to another origin must not be sent)", sent)
			}
			if _, ok := errors.AsType[*httpclient.RedirectRefusedError](err); !ok {
				t.Errorf("postAttempt through a 307 from %s to %s = %v, want httpclient's redirect refusal in its chain", tc.from, tc.to, err)
			}
			if err == nil || !strings.Contains(err.Error(), "redirected to another origin") {
				t.Errorf("postAttempt through a 307 from %s to %s = %v, want it to name the refused redirect", tc.from, tc.to, err)
			}
		})
	}
}

func TestZoneChangingRedirectIsNotDelivery(t *testing.T) {
	t.Parallel()

	// Interface names match exactly (net.InterfaceByName), so a zone differing
	// only in case can name another interface.
	sent, err := redirectOnce(t,
		"https://[fe80::1%25eth0]/api/webhooks/1234567890/verysecrettoken",
		"https://[fe80::1%25ETH0]/api/webhooks/1234567890/verysecrettoken")
	if refused, ok := errors.AsType[*httpclient.RedirectRefusedError](err); !ok || refused.Reason != httpclient.RedirectOtherOrigin {
		t.Errorf("postAttempt through a zone-changing 307 = %v, want httpclient's RedirectOtherOrigin refusal in its chain", err)
	}
	if sent != 1 {
		t.Errorf("requests sent = %d, want 1 (the hop to another zone must not be sent)", sent)
	}
}

func TestSameOriginRedirectIsFollowedAndDelivers(t *testing.T) {
	t.Parallel()

	// The other half of the redirect contract: the policy must still FOLLOW
	// the webhook's own same-origin, method-preserving hop. Nothing else in
	// this package pins that -- dropping WithSameOrigin turns the policy into
	// "refuse every redirect" (httpclient returns a refuse-all policy when no host
	// is allowed), which every other test here passes while a redirecting
	// webhook silently stops receiving notices.
	var finishHits atomic.Int64
	var finishBody atomic.Value
	mux := http.NewServeMux()
	mux.HandleFunc("/start", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/finish", http.StatusTemporaryRedirect)
	})
	mux.HandleFunc("/finish", func(w http.ResponseWriter, r *http.Request) {
		finishHits.Add(1)
		if r.Method != http.MethodPost {
			t.Errorf("followed hop method = %s, want POST (body must survive the hop)", r.Method)
		}
		if ref := r.Header.Get("Referer"); ref != "" {
			t.Errorf("followed hop Referer = %q, want none: net/http writes the previous request's full URL there, and for a webhook that path IS the credential", ref)
		}
		// io.ReadAll, not a single Read: one Read may return a short prefix of
		// the replayed body and the payload assertion below would flake.
		body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<16))
		finishBody.Store(string(body))
		w.WriteHeader(http.StatusNoContent)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	d := newTestNotifier(t, srv.URL+"/start", "node-1")
	defer d.Close()

	if err := d.BeatMissing(t.Context(), "api", liveSilence(time.Hour)); err != nil {
		t.Fatalf("BeatMissing through a same-origin 307 = %v, want delivery", err)
	}
	if got := finishHits.Load(); got != 1 {
		t.Errorf("redirect target hits = %d, want 1 (a same-origin hop must be followed)", got)
	}
	if body, _ := finishBody.Load().(string); !strings.Contains(body, "MISSING") {
		t.Errorf("followed hop body = %q, want the notification payload", body)
	}
}

func TestDeliveryIdentifiesKnellToTheWebhookEdge(t *testing.T) {
	t.Parallel()

	// Go sends "Go-http-client/1.1" when User-Agent is unset, which an edge or WAF
	// in front of a webhook often refuses with a non-transient 4xx, so every notice
	// is lost while /metrics looks healthy. A stub transport, since the assertion is
	// a request header. The string is not compared against userAgent, which would
	// pass with the constant emptied.
	var sent http.Header
	d := newTestNotifier(t, "https://discord.example/api/webhooks/1234567890/plainsegment", "node-1")
	t.Cleanup(d.Close)
	d.client.Transport = roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		sent = r.Header.Clone()
		if _, copyErr := io.Copy(io.Discard, r.Body); copyErr != nil {
			t.Errorf("reading request body: %v", copyErr)
		}
		return &http.Response{
			StatusCode: http.StatusNoContent,
			Status:     "204 No Content",
			Header:     make(http.Header),
			Body:       http.NoBody,
			Request:    r,
		}, nil
	})

	if err := d.BeatMissing(t.Context(), "api", liveSilence(time.Hour)); err != nil {
		t.Fatalf("BeatMissing: %v", err)
	}
	ua := sent.Get("User-Agent")
	if ua == "" || strings.HasPrefix(ua, "Go-http-client/") {
		t.Errorf("outbound User-Agent = %q, want knell's own agent (an edge in front of the webhook refuses Go's default, and that 4xx is re-posted forever)", ua)
	}
	if !strings.Contains(ua, "knell") {
		t.Errorf("outbound User-Agent = %q, want it to identify knell", ua)
	}
}

func TestStatusBodyAtTheReadCapKeepsItsDiscordErrorCode(t *testing.T) {
	t.Parallel()

	// The cap decides whether an operator gets Discord's numeric code, so both sides
	// are pinned: one byte past the cap is read (statusDetail's +1) so an over-cap
	// body is dropped rather than decoded, and a body of exactly the cap keeps its
	// code. No other test notices an off-by-one or a lost +1.
	//
	// padTo builds a valid Discord error object of exactly n bytes.
	padTo := func(n int) string {
		body := `{"code":10015,"pad":""}`
		if n < len(body) {
			t.Fatalf("cannot build a %d-byte error object, the envelope alone is %d", n, len(body))
		}
		return `{"code":10015,"pad":"` + strings.Repeat("x", n-len(body)) + `"}`
	}
	for name, tc := range map[string]struct {
		body    string
		want    []string
		notWant []string
	}{
		"a body of exactly the cap keeps its code": {
			body: padTo(maxErrorBodyBytes),
			want: []string{"Discord error code 10015"},
		},
		"one byte past the cap publishes no code": {
			body:    padTo(maxErrorBodyBytes + 1),
			want:    []string{"HTTP 404"},
			notWant: []string{"Discord error code"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			if len(tc.body) > maxErrorBodyBytes+1 || len(tc.body) < maxErrorBodyBytes {
				t.Fatalf("setup: body is %d bytes, want the cap boundary", len(tc.body))
			}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()

			d := newTestNotifier(t, srv.URL+"/api/webhooks/1234567890/plainsegment", "node-1")
			defer d.Close()

			err := d.BeatMissing(t.Context(), "api", liveSilence(time.Hour))
			if err == nil {
				t.Fatal("BeatMissing against a 404 = nil, want error")
			}
			for _, want := range tc.want {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("err = %v, want it to report %q", err, want)
				}
			}
			for _, notWant := range tc.notWant {
				if strings.Contains(err.Error(), notWant) {
					t.Errorf("err = %v, must not report %q", err, notWant)
				}
			}
		})
	}
}

func TestExhaustedDeliveryIsLoggedBelowAlarmLevel(t *testing.T) {
	// Not t.Parallel: slog.Default() is process-global.
	//
	// watch already logs a failed delivery's verdict at Error, so httpclient's
	// exhaustion line is a second record of the same event. WithExhaustedLevel
	// demotes it to Debug; without it every failed notification raises two
	// alarm-level lines for an operator to reconcile during a Discord outage.
	rec := captureDeliveryLogs(t)

	// Connection refused is transient, so all maxAttempts run and the
	// exhausted line is emitted.
	d := newTestNotifier(t, "http://127.0.0.1:9/api/webhooks/1234567890/plainsegment", "node-1")
	t.Cleanup(d.Close)

	if err := d.BeatMissing(t.Context(), "api", liveSilence(time.Hour)); err == nil {
		t.Fatal("BeatMissing against a refused connection = nil, want error")
	}
	requireLogged(t, rec)
	// Both lines must still say WHICH notice failed: httpclient writes post's
	// WithLabel to each as its "operation" attribute, and requireLogged matches
	// httpclient's words only. Each record is checked on its own, so a missing
	// retry line, or two labels on one and none on the next, is caught.
	const label = "discord webhook missing api"
	for _, tc := range []struct {
		msg  string
		want int
	}{
		{"httpclient: request failed, retrying", maxAttempts - 1},
		{"httpclient: retries exhausted", 1},
	} {
		got := 0
		for _, r := range rec.Records() {
			if r.Message != tc.msg {
				continue
			}
			got++
			var ops []string
			r.Attrs(func(a slog.Attr) bool {
				if a.Key == "operation" {
					ops = append(ops, a.Value.String())
				}
				return true
			})
			if len(ops) != 1 || ops[0] != label {
				t.Errorf("%q record carries operation attributes %q, want exactly [%q]", tc.msg, ops, label)
			}
		}
		if got != tc.want {
			t.Errorf("%d %q records, want %d; records = %v", got, tc.msg, tc.want, rec.Records())
		}
	}
	// The level asserted as a level, not as TextHandler's `level=WARN`
	// rendering: CountLevel reads the record's own Level, so the assertion
	// survives a handler change and cannot be retired by a rendering one.
	for _, alarm := range []slog.Level{slog.LevelWarn, slog.LevelError} {
		if n := rec.CountLevel(alarm, ""); n > 0 {
			t.Errorf("delivery logs contain %d %s records: %v (watch owns the alarm-level verdict for a failed delivery)", n, alarm, rec.Records())
		}
	}
}

// TestHistoryTimestampRendersUTCWhateverZoneTheProducerUsed pins both surfaces
// a history notice reports the recovery point on: the human-readable
// "Recovered at" field, and the embed's own ISO8601 timestamp slot, which
// Discord renders in each reader's local zone.
func TestHistoryTimestampRendersUTCWhateverZoneTheProducerUsed(t *testing.T) {
	t.Parallel()

	rec := newWebhookRecorder(http.StatusNoContent)
	srv := httptest.NewServer(rec.handler(t))
	defer srv.Close()

	d := newTestNotifier(t, srv.URL, "node-1")
	defer d.Close()

	// The producer's instant carries a NON-UTC zone: main.go passes time.Now,
	// so every Outage.Recovered is a time.Local value, and a UTC-built fixture
	// cannot tell a rendered .UTC() apart from a UTC-zoned input.
	offset := time.FixedZone("+0430", 4*3600+30*60)
	recovered := time.Date(2026, 7, 23, 18, 37, 0, 0, offset)
	outages := []watch.Outage{{Started: recovered.Add(-12 * time.Minute), Recovered: recovered}}
	if err := d.BeatOutageHistory(t.Context(), "api", outages); err != nil {
		t.Fatalf("BeatOutageHistory: %v", err)
	}
	payload := <-rec.payloads
	// 18:37 +04:30 is 14:07 UTC; without the .UTC() conversion the field
	// renders "2026-07-23 18:37 +0430" and the slot "2026-07-23T18:37:00Z".
	if got, want := payload.field(t, "Recovered at"), "2026-07-23 14:07 UTC"; got != want {
		t.Errorf("the Recovered at field = %q, want %q: the recovery point is converted to UTC before formatting", got, want)
	}
	stamp := payload.onlyEmbed(t).Timestamp
	if want := "2026-07-23T14:07:00Z"; stamp != want {
		t.Errorf("the embed timestamp = %q, want %q", stamp, want)
	}
	parsed, err := time.Parse(time.RFC3339, stamp)
	if err != nil {
		t.Fatalf("the embed timestamp %q is not ISO8601, so Discord rejects the payload: %v", stamp, err)
	}
	if !parsed.Equal(recovered) {
		t.Errorf("the embed timestamp %q is %s, want the fixture's own instant %s", stamp, parsed, recovered)
	}
}

// TestNoticesReportWholeSecondDurations pins the .Truncate(time.Second) at
// every site a notice renders a span. Every other fixture in this package
// measures a whole-second silence, so all four truncations are no-ops under
// test and dropping them leaves the suite green - while production spans are
// never whole (Started, Observed and Recovered all come from time.Now), so
// every notice an operator reads would start carrying nanoseconds.
func TestNoticesReportWholeSecondDurations(t *testing.T) {
	t.Parallel()

	const ragged = 21*time.Minute + 30*time.Second + 123456789*time.Nanosecond
	started := time.Date(2026, 7, 23, 12, 0, 0, 0, time.UTC)
	short := watch.Outage{Started: started, Recovered: started.Add(ragged), Undelivered: true}
	// A ragged span that is also the batch's longest: the summary truncates
	// watch.LongestOutage's result, a fourth call site no singular notice
	// reaches.
	long := watch.Outage{
		Started:     started,
		Recovered:   started.Add(47*time.Minute + 987654321*time.Nanosecond),
		Undelivered: true,
	}
	cases := map[string]struct {
		send  func(*Discord) error
		field string
		want  string
	}{
		"missing": {
			send:  func(d *Discord) error { return d.BeatMissing(t.Context(), "api", liveSilence(ragged)) },
			field: "Silent for",
			want:  "21m30s",
		},
		"recovered": {
			send:  func(d *Discord) error { return d.BeatRecovered(t.Context(), "api", liveSilence(ragged)) },
			field: "Silent for",
			want:  "21m30s",
		},
		"history one": {
			send: func(d *Discord) error {
				return d.BeatOutageHistory(t.Context(), "api", []watch.Outage{short})
			},
			field: "Was missing for",
			want:  "21m30s",
		},
		"history several": {
			send: func(d *Discord) error {
				return d.BeatOutageHistory(t.Context(), "api", []watch.Outage{short, long})
			},
			field: "Longest outage",
			want:  "47m0s",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			rec := newWebhookRecorder(http.StatusNoContent)
			srv := httptest.NewServer(rec.handler(t))
			defer srv.Close()

			d := newTestNotifier(t, srv.URL, "node-1")
			defer d.Close()

			if err := tc.send(d); err != nil {
				t.Fatalf("sending the %s notice: %v", name, err)
			}
			if got := (<-rec.payloads).field(t, tc.field); got != tc.want {
				t.Errorf("the %s notice %q field = %q, want %q: an untruncated span renders nanoseconds, and every production span carries them", name, tc.field, got, tc.want)
			}
		})
	}
}

func TestTransportErrorNamesTheFailedStage(t *testing.T) {
	t.Parallel()

	// net.OpError's Op is one of net's own fixed verbs, so it is printable where
	// the cause's text is not, and it is the only diagnosis a transport failure
	// gets: a stalled dial points at egress or DNS, a stalled read means the host
	// accepted the connection and went quiet. The exact-equality assertion is also
	// the leak oracle: the input carries the credential in its URL field, so any
	// rendering of it fails the comparison.
	rawURL := "https://discord.example/api/webhooks/1234567890/verysecretstagetoken"
	for name, tc := range map[string]struct {
		op   string
		want string
	}{
		"a refused dial names the dial":     {op: "dial", want: "webhook transport failed during dial"},
		"a stalled read names the read":     {op: "read", want: "webhook transport failed during read"},
		"an OpError with no verb adds none": {op: "", want: "webhook transport failed"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			in := &url.Error{Op: "Post", URL: rawURL, Err: &net.OpError{
				Op: tc.op, Net: "tcp", Err: errors.New("connect: connection refused"),
			}}
			if got := safeTransportError(in); got.Error() != tc.want {
				t.Errorf("safeTransportError(*net.OpError{Op: %q}).Error() = %q, want %q", tc.op, got.Error(), tc.want)
			}
		})
	}
}

// TestNewSendsThroughTheGivenProxy pins that New hands its proxy to the
// webhook client's transport: the webhook host does not resolve, so only a
// request routed through the proxy can be delivered.
func TestNewSendsThroughTheGivenProxy(t *testing.T) {
	t.Parallel()
	var proxiedHost atomic.Value
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxiedHost.Store(r.URL.Host)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(proxy.Close)
	proxyURL, err := url.Parse(proxy.URL)
	if err != nil {
		t.Fatalf("parse proxy URL: %v", err)
	}

	d := New(masked.NewSecret("http://discord.invalid/api/webhooks/1234567890/plainsegment"), "node-1", http.ProxyURL(proxyURL))
	t.Cleanup(d.Close)

	if err := d.post(t.Context(), "probe", probeNotice()); err != nil {
		t.Fatalf("post through the proxy = %v, want delivered", err)
	}
	if got, _ := proxiedHost.Load().(string); got != "discord.invalid" {
		t.Errorf("proxy saw a request for %q, want the webhook host discord.invalid", got)
	}
}

func TestTransportErrorNamesTheProxyConnectReason(t *testing.T) {
	t.Parallel()

	// A failed tunnel reads httpclient's fixed reason, so the operator learns
	// which part of HTTPS_PROXY to check. The exact-equality assertion is also
	// the leak oracle: the URL field carries the webhook credential.
	rawURL := "https://discord.example/api/webhooks/1234567890/verysecretproxytoken"
	for name, tc := range map[string]struct {
		op   string
		err  error
		want string
	}{
		"an unreachable proxy names the dial": {
			op:   "proxyconnect",
			err:  errors.New("connect: connection refused"),
			want: "webhook transport failed at the outbound proxy (proxy_dial_failed): the connection to the proxy failed or closed before the tunnel was up: check the host and port in HTTPS_PROXY",
		},
		"an unresolved proxy names the lookup": {
			op:   "proxyconnect",
			err:  &net.DNSError{Err: "no such host", Name: "proxy.internal", IsNotFound: true},
			want: "webhook transport failed at the outbound proxy (proxy_lookup_failed): the proxy's host name did not resolve: check the host in HTTPS_PROXY",
		},
		"a SOCKS5 proxy refusing the login names the login": {
			op:   "socks connect",
			err:  errors.New("username/password authentication failed"),
			want: "webhook transport failed at the outbound proxy (proxy_auth_required): the proxy did not accept knell's login: check the login in HTTPS_PROXY and the proxy's accepted methods",
		},
		"a SOCKS5 proxy offering no method knell has names the login": {
			op:   "socks connect",
			err:  errors.New("no acceptable authentication methods"),
			want: "webhook transport failed at the outbound proxy (proxy_auth_required): the proxy did not accept knell's login: check the login in HTTPS_PROXY and the proxy's accepted methods",
		},
		"a SOCKS5 proxy not supporting the command names the tunnel": {
			op:   "socks connect",
			err:  errors.New("unknown error command not supported"),
			want: "webhook transport failed at the outbound proxy (proxy_refused): the proxy would not open the tunnel to the webhook host: check the proxy's rules, and that HTTPS_PROXY names a proxy of that kind",
		},
		"a SOCKS5 reply the client does not recognise names the tunnel": {
			op:   "socks connect",
			err:  errors.New("unexpected protocol version 4"),
			want: "webhook transport failed at the outbound proxy (proxy_refused): the proxy would not open the tunnel to the webhook host: check the proxy's rules, and that HTTPS_PROXY names a proxy of that kind",
		},
		"a SOCKS5 proxy the target refused names the route": {
			op:   "socks connect",
			err:  errors.New("unknown error connection refused"),
			want: "webhook transport failed at the outbound proxy (proxy_unavailable): the proxy could not reach the webhook host or failed on its side: check the proxy and its route to the webhook",
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			in := &url.Error{Op: "Post", URL: rawURL, Err: &net.OpError{Op: tc.op, Net: "tcp", Err: tc.err}}
			if got := safeTransportError(in); got.Error() != tc.want {
				t.Errorf("safeTransportError(%s OpError).Error() = %q, want %q", tc.op, got.Error(), tc.want)
			}
		})
	}
}

func TestProxyConnectPhraseNamesEveryReason(t *testing.T) {
	t.Parallel()

	// The literal phrases pin each hint, so a hint edited to send the operator
	// to the wrong check fails here.
	for reason, want := range map[httpclient.ProxyConnectReason]string{
		httpclient.ProxyAuthRequired:  "webhook transport failed at the outbound proxy (proxy_auth_required): the proxy did not accept knell's login: check the login in HTTPS_PROXY and the proxy's accepted methods",
		httpclient.ProxyRefused:       "webhook transport failed at the outbound proxy (proxy_refused): the proxy would not open the tunnel to the webhook host: check the proxy's rules, and that HTTPS_PROXY names a proxy of that kind",
		httpclient.ProxyUnavailable:   "webhook transport failed at the outbound proxy (proxy_unavailable): the proxy could not reach the webhook host or failed on its side: check the proxy and its route to the webhook",
		httpclient.ProxyDialFailed:    "webhook transport failed at the outbound proxy (proxy_dial_failed): the connection to the proxy failed or closed before the tunnel was up: check the host and port in HTTPS_PROXY",
		httpclient.ProxyLookupFailed:  "webhook transport failed at the outbound proxy (proxy_lookup_failed): the proxy's host name did not resolve: check the host in HTTPS_PROXY",
		httpclient.ProxyTLSFailed:     "webhook transport failed at the outbound proxy (proxy_tls_failed): the TLS handshake with the proxy failed: check its certificate, or use http:// if it speaks plain HTTP",
		httpclient.ProxyTLSFailed + 1: "webhook transport failed at the outbound proxy (ProxyConnectReason(7)): check HTTPS_PROXY",
	} {
		if got := proxyConnectPhrase(reason); got != want {
			t.Errorf("proxyConnectPhrase(%v) = %q, want %q", reason, got, want)
		}
	}
}

// TestPostNamesAProxyThatRefusesTheLogin pins the end-to-end path: a proxy
// answering CONNECT with 407 surfaces as proxy_auth_required, and the error
// carries neither the proxy's login nor the webhook credential.
func TestPostNamesAProxyThatRefusesTheLogin(t *testing.T) {
	t.Parallel()
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect {
			t.Errorf("proxy got %s, want CONNECT for an https webhook", r.Method)
		}
		w.Header().Set("Proxy-Authenticate", `Basic realm="egress"`)
		w.WriteHeader(http.StatusProxyAuthRequired)
	}))
	t.Cleanup(proxy.Close)
	proxyURL, err := url.Parse(proxy.URL)
	if err != nil {
		t.Fatalf("parse proxy URL: %v", err)
	}
	const password = "proxy-pass-91c2"
	proxyURL.User = url.UserPassword("knell", password)

	d := New(masked.NewSecret("https://discord.invalid/api/webhooks/1234567890/proxysecretsegment"), "node-1", http.ProxyURL(proxyURL))
	t.Cleanup(d.Close)

	err = d.post(t.Context(), "probe", probeNotice())
	if err == nil {
		t.Fatal("post through a proxy answering 407 = nil, want a refusal")
	}
	if want := "webhook transport failed at the outbound proxy (proxy_auth_required)"; !strings.Contains(err.Error(), want) {
		t.Errorf("post error = %q, want it to contain %q", err.Error(), want)
	}
	for _, secret := range []string{password, "proxysecretsegment", proxyURL.Host} {
		if strings.Contains(err.Error(), secret) {
			t.Errorf("post error = %q, want no %q in it", err.Error(), secret)
		}
	}
}

// TestPostNamesASOCKS5ProxyThatRefusesTheLogin pins the end-to-end path for a
// SOCKS5 proxy: one that refuses the username and password (RFC 1929 status
// 1) surfaces through New's client as proxy_auth_required, and the error
// carries neither the proxy's login nor the webhook credential.
func TestPostNamesASOCKS5ProxyThatRefusesTheLogin(t *testing.T) {
	t.Parallel()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Skipf("cannot listen for the SOCKS5 proxy: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go refuseSOCKS5Login(c)
		}
	}()

	const password = "socks-pass-5b81"
	proxyURL := &url.URL{Scheme: "socks5", User: url.UserPassword("knell", password), Host: ln.Addr().String()}
	d := New(masked.NewSecret("https://discord.invalid/api/webhooks/1234567890/sockssecretsegment"), "node-1", http.ProxyURL(proxyURL))
	t.Cleanup(d.Close)

	err = d.post(t.Context(), "probe", probeNotice())
	if err == nil {
		t.Fatal("post through a SOCKS5 proxy refusing the login = nil, want a refusal")
	}
	if want := "webhook transport failed at the outbound proxy (proxy_auth_required)"; !strings.Contains(err.Error(), want) {
		t.Errorf("post error = %q, want it to contain %q", err.Error(), want)
	}
	for _, secret := range []string{password, "sockssecretsegment", ln.Addr().String()} {
		if strings.Contains(err.Error(), secret) {
			t.Errorf("post error = %q, want no %q in it", err.Error(), secret)
		}
	}
}

// refuseSOCKS5Login answers a SOCKS5 greeting with the username/password
// method, then refuses whatever login the client sends (RFC 1928, RFC 1929).
func refuseSOCKS5Login(c net.Conn) {
	defer func() { _ = c.Close() }()
	_ = c.SetDeadline(time.Now().Add(5 * time.Second))
	hdr := make([]byte, 2)
	if _, err := io.ReadFull(c, hdr); err != nil || hdr[0] != 5 {
		return
	}
	if _, err := io.ReadFull(c, make([]byte, hdr[1])); err != nil {
		return
	}
	if _, err := c.Write([]byte{5, 2}); err != nil {
		return
	}
	ver := make([]byte, 2)
	if _, err := io.ReadFull(c, ver); err != nil {
		return
	}
	if _, err := io.ReadFull(c, make([]byte, ver[1])); err != nil {
		return
	}
	plen := make([]byte, 1)
	if _, err := io.ReadFull(c, plen); err != nil {
		return
	}
	if _, err := io.ReadFull(c, make([]byte, plen[0])); err != nil {
		return
	}
	_, _ = c.Write([]byte{1, 1})
}

// quietLoops is a health.Loops that never runs and logs nothing: the watch
// loops' ticks still arrive every tick, and nothing reads the verdict.
func quietLoops(t *testing.T) *health.Loops {
	t.Helper()
	quiet := slog.New(slog.DiscardHandler)
	loops, err := health.NewLoops(health.NewStatus(health.WithLogger(quiet)), health.LoopsOptions{Logger: quiet})
	if err != nil {
		t.Fatal(err)
	}
	return loops
}
