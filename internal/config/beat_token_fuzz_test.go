package config

import (
	"bufio"
	"bytes"
	"net/http"
	"net/textproto"
	"slices"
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
		header, err := wireHeader(t, token)
		if err != nil {
			t.Fatalf("accepted token %q that cannot be carried in an HTTP header value (%v): no sender could present it, so every ping 401s against an endpoint that reports itself gated", token, err)
		}
		read, ok := textsafe.BearerCredential(header)
		if _, match := tokens.Set.Match(read); !ok || read != token || !match {
			t.Fatalf("accepted token %q, which textsafe.BearerCredential, the ping's reader, reads from the wire as %q (ok %v, matches %v): every ping 401s and one deadline later every beat posts a false MISSING notice", token, read, ok, match)
		}
	})
}

// wireHeader reports the request header a verifier reads after
// "Bearer "+token has made the round trip through net/http's header writer and
// net/textproto's header reader, the two normalizations that decide whether a
// configured credential reaches webapi unchanged. It restates none of
// NewTokenSet's rules: it asks the transport, so relaxing them cannot relax the
// assertion along with the code.
func wireHeader(t *testing.T, token string) (map[string][]string, error) {
	t.Helper()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://knell.invalid/api/beats/api/ping", nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	var wire bytes.Buffer
	if err := req.Write(&wire); err != nil {
		return nil, err
	}
	reader := bufio.NewReader(&wire)
	if _, err := reader.ReadString('\n'); err != nil {
		return nil, err
	}
	header, err := textproto.NewReader(reader).ReadMIMEHeader()
	if err != nil {
		return nil, err
	}
	return header, nil
}

// FuzzParseBeatTokens pins, over arbitrary BEAT_TOKENS with an entry, that
// the parse never fails, the dropped lines are ascending and unique, and every
// non-blank line it kept matches its token for exactly its beats.
func FuzzParseBeatTokens(f *testing.F) {
	for _, seed := range []string{
		"backup+offsite+watchdog:" + tokenA,
		"backup:" + tokenA + "\noffsite+watchdog:" + tokenB,
		tokenA + ":backup",
		"*:" + tokenA,
		"backup:" + tokenA + "\r\noffsite+watchdog:" + tokenB,
		"backup:" + tokenA + ":more",
		"backup+offsite+watchdog:" + tokenA + "\nbackup:" + tokenA,
		"",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		tokens, drops := parseBeatTokens(raw, tokenBeats)
		if !slices.IsSorted(drops.lines) || len(slices.Compact(slices.Clone(drops.lines))) != len(drops.lines) {
			t.Fatalf("dropped lines %v are not ascending and unique", drops.lines)
		}
		for i, line := range strings.Split(raw, "\n") {
			if strings.Trim(line, asciiWhitespace) == "" || slices.Contains(drops.lines, i+1) {
				continue
			}
			left, token, found := strings.Cut(line, ":")
			if !found {
				t.Fatalf("line %d %q has no colon and was kept", i+1, line)
			}
			var want []string
			for id := range strings.SplitSeq(left, beatSetSeparator) {
				if id = strings.Trim(id, asciiWhitespace); !slices.Contains(want, id) {
					want = append(want, id)
				}
			}
			if got := covering(tokens, token); !slices.Equal(got, want) {
				t.Fatalf("kept line %d %q covers %v, want exactly %v", i+1, line, got, want)
			}
		}
	})
}
