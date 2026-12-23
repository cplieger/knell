package config

import (
	"strconv"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"
)

// FuzzParseWebhookURL pins the webhook validator's safety and secret-hygiene
// invariants: it never panics, every accepted URL is an absolute https URL
// with a host (plain http is rejected — the URL's path is a credential), and
// every rejection message is one of a fixed set of constants, so no error can
// embed any part of the operator-supplied value (startup errors are logged).
func FuzzParseWebhookURL(f *testing.F) {
	f.Add("https://discord.com/api/webhooks/1/abc")
	f.Add("http://127.0.0.1:9/hook")
	f.Add("ftp://discord.com/api/webhooks/1234567890/verysecrettoken")
	f.Add("discord.com/api/webhooks/1/abc")
	f.Add("https:///hook")
	f.Add("://")
	f.Add("https://host/secret\x00token")
	f.Add("credentialmaterial:rest")
	f.Add("https://:443/api/webhooks/1/abc")
	f.Add("https://discord.com")
	f.Add("https://discord.com/")
	f.Add("https://discord.com?token=abc")
	f.Add("https://discord.com/api/webhooks/1/ab c")
	f.Add("https://discord.com:99999/api/webhooks/1/abc")
	f.Add("https://discord.com/api/webhooks/1/ab\u00a0c")
	f.Add("https://discord.\u200bcom/api/webhooks/1/abc")
	f.Add("https://discord.com/api/webhooks/1/ab\u00adc")
	f.Add("https://discord.com/api/webhooks/1/ab\ufeffc")
	f.Add("https://discord.com/api/webhooks/1/ab\x80c")
	f.Add("https://discord.com/api/webhooks/1/abc\u3164")
	f.Add("https://discord.com/api/webhooks/1/ab\ufe0fc")
	f.Fuzz(func(t *testing.T, raw string) {
		u, err := parseWebhookURL(raw)
		if err == nil {
			if u.Scheme != "https" {
				t.Fatalf("accepted scheme %q, want https only", u.Scheme)
			}
			if u.Hostname() == "" {
				// Hostname(), not Host: an authority of nothing but a port
				// (":443") has a NON-EMPTY Host, so a Host-based assertion
				// cannot catch a revert of parseWebhookURL's own gate.
				t.Fatal("accepted URL without a hostname")
			}
			if port := u.Port(); port != "" {
				// url.Parse only checks that a port is digits; an out-of-range
				// one makes net/http refuse every POST, so an accepted URL must
				// carry a port the transport can actually dial.
				n, convErr := strconv.Atoi(port)
				if convErr != nil || n < 1 || n > 65535 {
					t.Fatalf("accepted port %q: net/http refuses it on every request, so this URL can never deliver a notice", port)
				}
			}
			// Deliverability, not only transportability: a path-less URL posts
			// every notice to the origin's root, and a space, a non-printable
			// rune or invalid UTF-8 does not reach Discord as configured.
			// Startup and /healthz succeed either way and no notice arrives, so
			// both guards are asserted on the accepted side.
			if u.Path == "" || u.Path == "/" {
				t.Fatalf("accepted a URL whose path is %q: the webhook path IS the Discord credential, so this URL delivers nothing", u.Path)
			}
			if !utf8.ValidString(raw) {
				t.Fatal("accepted a URL carrying an invalid UTF-8 byte: it does not reach the other end as configured")
			}
			// Keep this oracle independent of the production predicate, so a
			// narrowed predicate cannot relax the parser and its test together.
			if strings.ContainsFunc(raw, func(r rune) bool { return r == ' ' || !unicode.IsPrint(r) || defaultIgnorable(r) }) {
				t.Fatal("accepted a URL containing a space, a non-printable or a default-ignorable rune: it does not reach the other end as configured")
			}
			return
		}
		// Secret hygiene: every rejection message is a fixed constant, so no
		// error can embed ANY part of the operator-supplied value — not just
		// its slash-bearing path, but also a slash-free secret that url.Parse
		// reads as a scheme ("credentialmaterial:rest"). Pinning the exact
		// message set is what a path substring check cannot do: a future wrap
		// that leaks a slash-free secret fails here too.
		switch err.Error() {
		case "nothing is left once spaces and non-printing characters are trimmed from both ends",
			"not a valid URL",
			"scheme must be https, because the webhook URL's own path is the credential and plain http would send it in cleartext",
			"missing host",
			"port must be between 1 and 65535",
			"missing path. The webhook URL's own path carries the credential, so a host-only URL cannot deliver a notification",
			"contains a space, a non-printing or default-ignorable character, or a byte that is not valid UTF-8. Percent-encode it if it belongs to the credential, otherwise remove it":
		default:
			t.Fatalf("unexpected rejection message %q: a new message must be a fixed constant that cannot embed the operator-supplied URL", err)
		}
	})
}

// TestParseWebhookURLRefusesEveryDefaultIgnorable walks every
// Default_Ignorable_Code_Point rune and requires the shape refusal for it at a
// path's end and inside it, so the refusal covers the whole class.
func TestParseWebhookURLRefusesEveryDefaultIgnorable(t *testing.T) {
	t.Parallel()

	const want = "contains a space, a non-printing or default-ignorable character, or a byte that is not valid UTF-8. Percent-encode it if it belongs to the credential, otherwise remove it"
	if !defaultIgnorable(0x3164) || defaultIgnorable(0x0600) || defaultIgnorable(' ') {
		t.Fatal("the oracle misreads U+3164, U+0600 or the space")
	}
	for r := rune(0); r <= unicode.MaxRune; r++ {
		if !defaultIgnorable(r) {
			continue
		}
		for _, raw := range []string{"https://relay.example/notify/abc" + string(r), "https://relay.example/notify/a" + string(r) + "bc"} {
			if _, err := parseWebhookURL(raw); err == nil || err.Error() != want {
				t.Errorf("parseWebhookURL with U+%04X = %v, want the shape refusal: the rune reaches the relay percent-encoded", r, err)
			}
		}
	}
}

// defaultIgnorable reports Unicode's Default_Ignorable_Code_Point, derived as
// DerivedCoreProperties.txt does because Go has no table for it: the
// Other_Default_Ignorable_Code_Point, format and variation-selector runes, less
// White_Space, Prepended_Concatenation_Mark, U+FFF9 to U+FFFB and U+13430 to
// U+1343F. It is the tests' oracle, written apart from the production code.
func defaultIgnorable(r rune) bool {
	switch {
	case unicode.Is(unicode.White_Space, r):
		return false
	case unicode.In(r, unicode.Other_Default_Ignorable_Code_Point, unicode.Variation_Selector):
		return true
	case !unicode.Is(unicode.Cf, r), unicode.Is(unicode.Prepended_Concatenation_Mark, r):
		return false
	}
	return (r < 0xFFF9 || r > 0xFFFB) && (r < 0x13430 || r > 0x1343F)
}
