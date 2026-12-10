package notify

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/cplieger/go/httpclient/v2"
	"github.com/cplieger/go/masked"
)

// FuzzDeliveryErrorNeverCarriesWebhookURL checks that arbitrary response
// statuses and bodies cannot place the configured webhook URL or a
// credential-bearing path fragment in a delivery error, and that non-2xx
// responses retain the typed errors retry classification depends on.
// postAttempt is invoked directly because that is the exact error httpclient.Do
// logs, without retry backoff or rate-limit waits.
func FuzzDeliveryErrorNeverCarriesWebhookURL(f *testing.F) {
	// Seeds avoid secret-shaped keywords ("token", "secret", …): those trip
	// the repo's secret scan even as fuzz seed data.
	for _, seed := range []struct {
		tail   string
		status uint16
		body   string
	}{
		{"1234567890/plainsegment", 404, `{"message": "Unknown Webhook", "code": 10015}`},
		{"1234567890/plainsegment", 400, `{"message": "Invalid Form Body", "code": 50035, "errors": {"content": {}}}`},
		// The body echoes the request URI, which for a webhook IS the
		// credential.
		{"1234567890/plainsegment", 503, "502 Bad Gateway: upstream failed for /api/webhooks/1234567890/plainsegment"},
		// Same echo, JSON-escaped ("\/").
		{"1234567890/plainsegment", 500, `{"message": "failed for \/api\/webhooks\/1234567890\/plainsegment"}`},
		// The credential-bearing tail alone, with no surrounding URL.
		{"1234567890/plainsegment", 502, "upstream rejected 1234567890/plainsegment"},
		{"1234567890/plainsegment", 400, strings.Repeat("x", maxErrorBodyBytes+64)},
		{"1234567890/plainsegment", 204, ""},
		{"1234567890/plainsegment", 302, ""},
		{"1234567890/v\u00e9rylongsegment", 400, "for /api/webhooks/1234567890/v\u00e9rylongsegment"},
		// A relay-style webhook whose whole path is the credential, and one
		// carrying it in the query: knell accepts any https URL.
		{"1234567890/plainsegment?key=queryborneexample", 401, `{"code": 50027, "q": "key=queryborneexample"}`},
		{"", 400, "/api/webhooks/"},
		{"/", 429, `{"message": "You are being rate limited.", "retry_after": 0.5}`},
		{"..", 400, `{"code": null}`},
		{"1234567890/tok en", 400, `{"code": "10015"}`},
		{"1234567890/%2Ftok", 400, `{"code": 40333}`},
	} {
		f.Add(seed.tail, seed.status, seed.body)
	}

	f.Fuzz(func(t *testing.T, tail string, statusSeed uint16, body string) {
		// The whole HTTP status space including the informational and
		// redirect bands, so the 3xx branch and CheckStatus's 1xx
		// rejection are fuzzed alongside the body branches.
		status := 100 + int(statusSeed%600)
		for _, base := range []string{
			"https://discord.example/api/webhooks/",
			"https://relay.example/hooks/",
		} {
			assertDeliveryErrorHidesWebhookURL(t, base+tail, status, body)
		}
	})
}

// assertDeliveryErrorHidesWebhookURL runs one delivery attempt against a stub
// transport and checks the resulting error carries nothing derived from the
// configured webhook URL. A needle that also appears in the control error
// (a different webhook URL) is skipped: that text came from knell's own
// message template, not a leak.
func assertDeliveryErrorHidesWebhookURL(t *testing.T, rawURL string, status int, body string) {
	t.Helper()

	const controlURL = "https://control.example/hooks/controlsegment"
	needles := webhookNeedles(rawURL)
	requested, gotErr := attemptAgainstStub(t, rawURL, status, body)
	_, controlErr := attemptAgainstStub(t, controlURL, status, controlBody(body, needles))
	if gotErr == nil {
		// A nil error is only correct when nothing was delivered-checked (an
		// unusable fuzzed URL never reached the transport) or the status was
		// a 2xx. Returning unconditionally here would let the more serious
		// regression — a non-2xx reported as a successful delivery, which
		// silently disarms the switch — pass this target.
		if requested && (status < 200 || status >= 300) {
			t.Errorf("postAttempt status %d returned nil, want a typed status error", status)
		}
		return
	}
	assertNoNeedleLeaked(t, gotErr, controlErr, needles,
		fmt.Sprintf("%q (status %d)", rawURL, status))
	assertTypedStatusError(t, gotErr, requested, status)
}

// controlBody blanks every webhook-derived text in the fuzzed body so the
// control attempt renders the same template from an input that does NOT carry
// the credential; otherwise a body echoing the request URI would land the
// same text in both errors and the leak oracle above would skip a genuine
// leak. Blanking is length-preserving so the control keeps the real attempt's
// byte counts. A single fixed fill byte is not enough (a credential made
// entirely of that byte blanks to itself), so each candidate fill is verified
// to leave no needle behind before it is used.
func controlBody(body string, needles []string) string {
	active := make([]string, 0, len(needles))
	for _, needle := range needles {
		if len(needle) < 8 {
			continue
		}
		active = append(active, needle)
	}
	if len(active) == 0 {
		return body
	}
	// Longest first, so a needle nested in a longer one cannot leave the
	// longer one half-blanked and unmatched.
	slices.SortFunc(active, func(a, b string) int { return len(b) - len(a) })
	for _, fill := range controlFillBytes {
		candidate := body
		for _, needle := range active {
			candidate = strings.ReplaceAll(candidate, needle, strings.Repeat(string(fill), len(needle)))
		}
		if !containsAnyNeedle(candidate, active) {
			return candidate
		}
	}
	// Unreachable with the fills above unless a needle is present in every
	// single-byte blank of its own length; give up length preservation rather
	// than the guarantee, since a control body that still carries the needle
	// disables the leak oracle silently.
	return ""
}

// controlFillBytes are the length-preserving blanks controlBody tries, in
// order. Distinct bytes, so a credential made entirely of one of them is
// blanked by the next.
const controlFillBytes = "zq0w1"

// containsAnyNeedle reports whether s still carries any of the needles, the
// guarantee controlBody's blanked body has to meet.
func containsAnyNeedle(s string, needles []string) bool {
	return slices.ContainsFunc(needles, func(needle string) bool {
		return strings.Contains(s, needle)
	})
}

// TestControlBodyLeavesNoNeedleBehind pins the guarantee the leak oracle rests
// on: an all-'z' credential fragment used to blank to itself, so the control
// error carried the same needle as the real one and assertNoNeedleLeaked took
// its control skip on a genuine leak.
func TestControlBodyLeavesNoNeedleBehind(t *testing.T) {
	t.Parallel()

	const body = "upstream rejected zzzzzzzz"
	got := controlBody(body, []string{"zzzzzzzz"})
	if len(got) != len(body) {
		t.Errorf("controlBody(%q) = %q, want the same length: the control attempt has to keep the real attempt's byte counts", body, got)
	}
	if strings.Contains(got, "zzzzzzzz") {
		t.Errorf("controlBody(%q) = %q, still carries the needle: the control error then matches a real leak and the fuzz target skips it", body, got)
	}
}

// assertNoNeedleLeaked fails for every needle that reached gotErr without also
// reaching controlErr, which is what a real leak looks like: text present in
// BOTH errors came from knell's own message template, not from the URL or the
// header. subject names what the attempt was made against, for the failure
// message. Both fuzz targets share it so the min-needle length and the
// control-skip rule cannot drift apart between them.
func assertNoNeedleLeaked(t *testing.T, gotErr, controlErr error, needles []string, subject string) {
	t.Helper()

	for _, needle := range needles {
		// A handful of bytes can occur in the surrounding message text, where
		// its presence proves nothing.
		if len(needle) < 8 {
			continue
		}
		if controlErr != nil && strings.Contains(controlErr.Error(), needle) {
			continue
		}
		if strings.Contains(gotErr.Error(), needle) {
			t.Errorf("delivery error for %s kept %q: %v", subject, needle, gotErr)
		}
	}
}

// assertTypedStatusError checks the other half of the contract the status
// branch must keep: every non-2xx keeps CheckStatus's *StatusError, with the
// response's code, reachable in its chain by %w, which is what lets
// httpclient.Do classify a transient status and read a 429's Retry-After. A
// run where the request was never made (an unusable fuzzed URL) reaches no
// status at all, and a 2xx is a delivery.
func assertTypedStatusError(t *testing.T, gotErr error, requested bool, status int) {
	t.Helper()

	if !requested || (status >= 200 && status < 300) {
		return
	}
	var statusErr *httpclient.StatusError
	if !errors.As(gotErr, &statusErr) {
		t.Errorf("delivery error for status %d = %v, want CheckStatus's *StatusError still in the chain", status, gotErr)
		return
	}
	if statusErr.Code != status {
		t.Errorf("delivery error's StatusError.Code = %d, want %d", statusErr.Code, status)
	}
}

// attemptAgainstStub performs one postAttempt against a stub transport that
// answers with status and body, reporting the resulting error and whether the
// transport was reached at all (a fuzzed URL that no request can be built from
// fails earlier, and then no status branch ran).
func attemptAgainstStub(t *testing.T, rawURL string, status int, body string) (requested bool, err error) {
	t.Helper()

	d := New(masked.NewSecret(rawURL), "node-1", nil)
	defer d.Close()
	d.client.Transport = roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		requested = true
		if _, copyErr := io.Copy(io.Discard, r.Body); copyErr != nil {
			t.Errorf("reading request body: %v", copyErr)
		}
		return &http.Response{
			StatusCode: status,
			Status:     fmt.Sprintf("%d Fuzzed", status),
			Header:     make(http.Header),
			Body:       io.NopCloser(strings.NewReader(body)),
			Request:    r,
		}, nil
	})
	_, err = d.postAttempt(t.Context(), []byte(`{"content":"fuzz"}`))
	return requested, err
}

// webhookNeedles lists every text whose presence in a delivery error would be
// a credential leak: the complete renderings of the configured URL, the
// credential-bearing fragments of its path (the path itself, the suffix after
// Discord's fixed prefix, the final segment — each is the only evidence of a
// leak for a different remote-body shape), its query forms, and the
// slash-escaped rendering of each, since a JSON error body commonly escapes
// "/" as "\/".
func webhookNeedles(rawURL string) []string {
	needles := []string{rawURL}
	u, parseErr := url.Parse(rawURL)
	if parseErr != nil {
		return needles
	}
	needles = append(needles, u.String(), u.Path, u.EscapedPath())
	for _, p := range []string{u.Path, u.EscapedPath()} {
		needles = append(needles, strings.TrimPrefix(p, "/"))
		if suffix, ok := strings.CutPrefix(p, "/api/webhooks/"); ok {
			needles = append(needles, suffix)
		}
		if _, lastSegment, ok := strings.CutLast(p, "/"); ok {
			needles = append(needles, lastSegment)
		}
	}
	needles = append(needles, u.RawQuery)
	for _, values := range u.Query() {
		needles = append(needles, values...)
	}
	for _, form := range slices.Clip(needles) {
		if escaped := strings.ReplaceAll(form, "/", `\/`); escaped != form {
			needles = append(needles, escaped)
		}
	}
	return withQuotedForms(needles)
}

// withQuotedForms appends the strconv.Quote rendering of every needle (minus
// the surrounding quotes), which is the form a leak takes when the leaking
// text is rendered with %q -- the exact verb net/http uses for the Location
// header (`failed to parse Location header "<header>"`). A credential
// segment carrying a quote, a backslash or a control byte renders escaped
// there, so the raw needle alone would not match it.
func withQuotedForms(needles []string) []string {
	for _, form := range slices.Clip(needles) {
		q := strconv.Quote(form)
		if quoted := q[1 : len(q)-1]; quoted != form {
			needles = append(needles, quoted)
		}
	}
	return needles
}

// FuzzRedirectResponsesNeverCarryLocationText fuzzes the third channel remote
// text can enter a delivery error by: a response HEADER. net/http writes the
// Location into two causes (`failed to parse Location header "<header>"`, and
// a *url.Error whose URL is the raw header on any redirect-policy refusal), so
// a redirect echoing the request URI would put the credential into the error
// and httpclient.Do's attempt lines without ever sending a body. This target is
// the class's only pin over the header space and 3xx band; its committed
// seeds are the durable coverage.
func FuzzRedirectResponsesNeverCarryLocationText(f *testing.F) {
	// Seed Locations cover the header shapes: an unparseable one, hops to
	// another origin (other host, other port, scheme downgrade, an over-long
	// host, an out-of-range port; all refused by the origin policy), a followed
	// same-origin hop, a non-HTTP scheme, a query-borne credential, and an
	// empty header (a 3xx net/http cannot follow). They avoid secret-shaped
	// keywords: a literal that looks like a credential trips the repo's
	// secret scan even as fuzz seed data.
	for _, seed := range []struct {
		location string
		status   uint8
	}{
		{"/api/webhooks/1234567890/plainsegment%zz", 2},
		{"https://plainsegment.redirect.example/hooks/1", 7},
		{"https://discord.example:8443/api/webhooks/1234567890/plainsegment", 8},
		{"", 0},
		{"/finish", 7},
		{`\/api\/webhooks\/1234567890\/plainsegment`, 1},
		{"http://discord.example/api/webhooks/1234567890/plainsegment", 2},
		{"https://discord.example:99999/hooks", 8},
		{"//" + strings.Repeat("p", 600) + ".example/hooks", 7},
		{"h ttp://plainsegment.example/\x7f\x01", 3},
		{"/hooks/v\u00e9rylongsegment", 4},
		{"mailto:plainsegment@example.test", 2},
		{"?key=queryborneexample", 7},
	} {
		f.Add(seed.location, seed.status)
	}

	f.Fuzz(func(t *testing.T, location string, statusSeed uint8) {
		// The whole redirect band: a same-origin 301/302/303 is a
		// method-changing hop WithPreserveMethod refuses by surfacing the 3xx
		// itself (http.ErrUseLastResponse, not an error); 307/308 preserve the
		// method and are followed when same-origin, so they produce a cause
		// only through an origin refusal or the hop cap; 300/304/305/306
		// are not redirect statuses to net/http at all, so no Location is read.
		status := 300 + int(statusSeed%9)
		const rawURL = "https://discord.example/api/webhooks/1234567890/plainsegment"
		// The control attempt differs in BOTH the webhook URL and the
		// Location, which is what makes the skip below mean "this text came
		// from knell's own message template". A control sharing rawURL would
		// carry a leaked webhook URL too, and would then skip every
		// webhookNeedles entry — silently disarming that half of the oracle on
		// the one target whose whole status band is the 3xx branch (the sibling
		// target's controlURL exists for the same reason).
		const controlURL = "https://control.example/hooks/controlsegment"
		const controlLocation = "/control-hop"

		gotErr := attemptAgainstRedirectStub(t, rawURL, status, location)
		controlErr := attemptAgainstRedirectStub(t, controlURL, status, controlLocation)
		if gotErr == nil {
			// Every status here is a non-2xx, so a nil would report an
			// undelivered notification as delivered.
			t.Fatalf("postAttempt against a %d response returned nil, want a non-delivery error", status)
		}
		needles := append(webhookNeedles(rawURL), locationNeedles(location)...)
		subject := fmt.Sprintf("Location %q (status %d)", location, status)
		// Every error the chain reaches, since a caller can recover any of them.
		for _, reached := range unwrapAll(gotErr) {
			assertNoNeedleLeaked(t, reached, controlErr, needles, subject)
		}
		if refused, ok := errors.AsType[*httpclient.RedirectRefusedError](gotErr); ok && refused.Origin != "" {
			t.Errorf("the refusal recovered for %s keeps Origin %q, want none", subject, refused.Origin)
		}
	})
}

// TestRedirectToACredentialHostKeepsOnlyTheReason pins the fuzz seed whose
// hop target's host carries the webhook path's segment: the refusal stays
// recoverable with its reason and nothing the chain reaches names the host.
func TestRedirectToACredentialHostKeepsOnlyTheReason(t *testing.T) {
	t.Parallel()

	const rawURL = "https://discord.example/api/webhooks/1234567890/plainsegment"
	err := attemptAgainstRedirectStub(t, rawURL, http.StatusTemporaryRedirect, "https://plainsegment.redirect.example/hooks/1")
	refused, ok := errors.AsType[*httpclient.RedirectRefusedError](err)
	if !ok || refused.Reason != httpclient.RedirectOtherOrigin {
		t.Fatalf("postAttempt through a 307 to another host = %v, want httpclient's RedirectOtherOrigin refusal in its chain", err)
	}
	if refused.Origin != "" {
		t.Errorf("the recovered refusal keeps Origin %q, want none", refused.Origin)
	}
	for _, reached := range unwrapAll(err) {
		if strings.Contains(reached.Error(), "plainsegment") {
			t.Errorf("an error the chain reaches names the credential host: %v", reached)
		}
	}
}

// locationNeedles lists every text whose presence in a delivery error would
// mean the Location header reached it: the header whole, its slash-escaped
// rendering (a JSON error body commonly escapes "/" as "\/"), and each part a
// parse of it exposes, since net/http's causes are built from parsed pieces as
// well as from the raw header.
func locationNeedles(location string) []string {
	needles := []string{location, strings.ReplaceAll(location, "/", `\/`)}
	if u, err := url.Parse(location); err == nil {
		needles = append(needles, u.Host, u.Hostname(), u.Path, u.EscapedPath(), u.RawQuery)
	}
	if _, lastSegment, ok := strings.CutLast(location, "/"); ok {
		needles = append(needles, lastSegment)
	}
	return withQuotedForms(needles)
}

// attemptAgainstRedirectStub performs one postAttempt against a stub transport
// that answers every request with status and the given Location header,
// reporting the resulting error. A stub rather than a listener because the
// redirect machinery lives in http.Client, above the transport: this exercises
// the real policy and the real Location parsing with no socket, no dial and no
// clock in the oracle.
func attemptAgainstRedirectStub(t *testing.T, rawURL string, status int, location string) error {
	t.Helper()

	d := New(masked.NewSecret(rawURL), "node-1", nil)
	defer d.Close()
	d.client.Transport = roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		if _, copyErr := io.Copy(io.Discard, r.Body); copyErr != nil {
			t.Errorf("reading request body: %v", copyErr)
		}
		header := make(http.Header)
		header.Set("Location", location)
		return &http.Response{
			StatusCode: status,
			Status:     fmt.Sprintf("%d Fuzzed", status),
			Header:     header,
			Body:       http.NoBody,
			Request:    r,
		}, nil
	})
	_, err := d.postAttempt(t.Context(), []byte(`{"content":"fuzz"}`))
	return err
}
