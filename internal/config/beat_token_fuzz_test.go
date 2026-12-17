package config

import (
	"bufio"
	"bytes"
	"net/http"
	"net/textproto"
	"strings"
	"testing"
	"time"

	"github.com/cplieger/go/textsafe"
)

// FuzzKeptBeatTokenReachesTheVerifier pins the invariant the BEAT_TOKENS gate
// rests on: every token parseBeatTokens KEEPS reaches webapi's verifier as the operator configured it,
// or every ping 401s and one deadline later every beat posts a false MISSING
// notice. The oracle is a header round trip read by textsafe.BearerCredential,
// the ping's reader, not this package's own rules, so it covers the mixed and
// multi-byte edges no table enumerates.
func FuzzKeptBeatTokenReachesTheVerifier(f *testing.F) {
	for _, seed := range []string{
		"unit-test-beat-token",
		"",
		" ",
		"\t",
		" secret",
		"secret ",
		"  secret  ",
		"secret\n",
		"alpha\nbeta",
		"alpha\rbeta",
		"alpha\vbeta",
		"alpha\fbeta",
		"alpha\x00beta",
		"alpha\x7fbeta",
		"alpha\tbeta",
		"\u00a0",
		" \u00a0 ",
		"\u00a0secret",
		"secret\u200b",
		"\ufeffsecret",
		"t\u00f6k\u00e9n-with-h\u00efgh-bytes",
		"token-with:a-colon-inside",
		"token-with,a-comma-inside",
		"padded-token-value==",
		"================",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, token string) {
		if strings.Contains(token, "\n") {
			return // a line break ends the entry
		}
		tokens, _ := parseBeatTokens("api:"+token, []Beat{{ID: "api", Deadline: time.Hour}})
		if tokens.Set.Len() == 0 {
			return
		}
		if token == "" {
			t.Fatal("accepted an empty token: BEAT_TOKENS is required and an empty value is no credential at all, so accepting it would leave webapi's gate with nothing to verify against")
		}
		if len(token) < minTokenLength {
			t.Fatalf("accepted a %d-byte token: the gate is /api/beats/{id}/ping's only defense, so a value under the %d-byte floor is guessable and must be dropped", len(token), minTokenLength)
		}
		if len(token) > maxTokenLength {
			t.Fatalf("accepted a %d-byte token: the %d-byte maximum is the token's share of the %d-byte header block knell reads, so a longer value eats the reserve held for the request line, Host and the \"Bearer \" prefix until the whole block crosses that cap and every ping is answered 431 by an endpoint reporting itself gated", len(token), maxTokenLength, MaxRequestHeaderBytes)
		}
		got, err := wireAuthorizationValue(t, token)
		if err != nil {
			t.Fatalf("accepted token %q that cannot be carried in an HTTP header value (%v): no sender could present it, so every ping 401s against an endpoint that reports itself gated", token, err)
		}
		if want := "Bearer " + token; got != want {
			t.Fatalf("accepted token %q: the wire delivers %q while webapi compares against %q; the configured value and the authenticating value differ, so every ping 401s and one deadline later every beat posts a false MISSING notice", token, got, want)
		}
		if read, ok := textsafe.BearerCredential(http.Header{"Authorization": {got}}); !ok || read != token {
			t.Fatalf("accepted token %q, which textsafe.BearerCredential, the ping's reader, reads from the wire as %q (ok %v): every ping 401s and one deadline later every beat posts a false MISSING notice", token, read, ok)
		}
	})
}

// wireAuthorizationValue reports the Authorization value a verifier reads after
// "Bearer "+token has made the round trip through net/http's header writer and
// net/textproto's header reader, the two normalizations that decide whether a
// configured credential reaches webapi unchanged. It restates none of
// NewTokenSet's rules: it asks the transport, so relaxing them cannot relax the
// assertion along with the code.
func wireAuthorizationValue(t *testing.T, token string) (string, error) {
	t.Helper()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://knell.invalid/api/beats/api/ping", nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	var wire bytes.Buffer
	if err := req.Write(&wire); err != nil {
		return "", err
	}
	reader := bufio.NewReader(&wire)
	if _, err := reader.ReadString('\n'); err != nil {
		return "", err
	}
	header, err := textproto.NewReader(reader).ReadMIMEHeader()
	if err != nil {
		return "", err
	}
	return header.Get("Authorization"), nil
}
