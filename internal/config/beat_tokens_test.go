package config

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cplieger/go/core/slogx/capture"
)

// tokenBeats is the BEATS every grammar case parses against.
var tokenBeats = []Beat{
	{ID: "backup", Deadline: time.Hour},
	{ID: "offsite", Deadline: time.Hour},
	{ID: "watchdog", Deadline: time.Hour},
}

// Two distinct tokens parseBeatTokens keeps.
const (
	tokenA = "aaaaaaaaaaaaaaaa-token-a"
	tokenB = "bbbbbbbbbbbbbbbb-token-b"
)

// covering returns the beat ids token covers in tokens, or nil when no entry
// holds it.
func covering(tokens BeatTokens, token string) []string {
	i, ok := tokens.Set.Match(token)
	if !ok {
		return nil
	}
	return tokens.Covers[i]
}

// TestParseBeatTokensGivesEachTokenItsOwnBeats pins the grammar: one entry per
// line, split at the first colon, a "+" set of ids, blank lines skipped, the
// token kept byte for byte, its trailing = signs included.
func TestParseBeatTokensGivesEachTokenItsOwnBeats(t *testing.T) {
	t.Parallel()
	raw := "\n  backup + offsite :" + tokenA + "\n\n watchdog:" + tokenB + "==\n"
	tokens, drops := parseBeatTokens(raw, tokenBeats)
	if len(drops.lines) > 0 || len(drops.uncovered) > 0 {
		t.Errorf("drops = %+v, want none", drops)
	}
	if got := covering(tokens, tokenA); !slices.Equal(got, []string{"backup", "offsite"}) {
		t.Errorf("token A covers %v, want [backup offsite]", got)
	}
	if got := covering(tokens, tokenB+"=="); !slices.Equal(got, []string{"watchdog"}) {
		t.Errorf("token B with its = padding covers %v, want [watchdog]", got)
	}
	if got := covering(tokens, tokenB); got != nil {
		t.Errorf("a prefix of token B covers %v, want nothing: the token is compared byte for byte", got)
	}
	if tokens.Set.Len() != 2 {
		t.Errorf("Set.Len() = %d, want 2: blank lines are not entries", tokens.Set.Len())
	}
}

// TestParseBeatTokensDropsBadLines pins that every malformed line is left
// out by its line number while the rest load: an entry written token-first
// puts the secret where the ids belong, so a line is reported by number only.
// Blank lines sit between entries so a position-to-line mapping bug moves the
// reported number.
func TestParseBeatTokensDropsBadLines(t *testing.T) {
	t.Parallel()
	all := "backup+offsite+watchdog:"
	// The guide's limits as literals, so these rows fail when a limit constant
	// changes or a length count skips the = padding.
	const maxLines, minChars, maxChars = 128, 16, 512
	many := strings.Builder{}
	for i := range maxLines + 1 {
		many.WriteString(all + tokenA + strconv.Itoa(i) + "\n")
	}
	// afterFirst puts first before a full cap of distinct entries, so the
	// last entry is dropped exactly when first takes a slot.
	afterFirst := func(first string) string {
		var b strings.Builder
		b.WriteString(first + "\n")
		for i := range maxLines {
			b.WriteString(all + tokenA + strconv.Itoa(i) + "\n")
		}
		return b.String()
	}
	lastSlot := tokenA + strconv.Itoa(maxLines-2)
	cases := map[string]struct {
		raw       string
		lines     []int
		kept      []string
		uncovered []string
	}{
		"no colon":                            {raw: all + tokenA + "\n" + tokenB, lines: []int{2}, kept: []string{tokenA}},
		"token first":                         {raw: "swapped-token-placed-first:backup\n" + all + tokenB, lines: []int{1}, kept: []string{tokenB}},
		"an all-beats wildcard":               {raw: "*:" + tokenA + "\n\n" + all + tokenB, lines: []int{1}, kept: []string{tokenB}},
		"an empty beat set":                   {raw: " :" + tokenA + "\n" + all + tokenB, lines: []int{1}, kept: []string{tokenB}},
		"an empty id in a set":                {raw: "backup++offsite+watchdog:" + tokenA + "\n" + all + tokenB, lines: []int{1}, kept: []string{tokenB}},
		"a short token":                       {raw: all + "shorty\n" + all + tokenB, lines: []int{1}, kept: []string{tokenB}},
		"a padded token":                      {raw: all + tokenB + "\n\n" + all + " " + tokenA, lines: []int{3}, kept: []string{tokenB}},
		"a control byte":                      {raw: all + "aaaaaaaa\x01bbbbbbbb\n" + all + tokenB, lines: []int{1}, kept: []string{tokenB}},
		"a lone carriage":                     {raw: all + tokenB + "\n" + all + "aaaaaaaa\rbbbbbbbb", lines: []int{2}, kept: []string{tokenB}},
		"a zero-width space in a token":       {raw: all + "aaaaaaaa\u200bbbbbbbbb\n" + all + tokenB, lines: []int{1}, kept: []string{tokenB}},
		"a no-break space line":               {raw: all + tokenB + "\n \t\v\f\r\n\u00a0\n", lines: []int{3}, kept: []string{tokenB}},
		"invalid UTF-8":                       {raw: all + "aaaaaaaa\xffbbbbbbbb\n" + all + tokenB, lines: []int{1}, kept: []string{tokenB}},
		"15 characters with padding":          {raw: all + strings.Repeat("a", minChars-3) + "==\n" + all + tokenB, lines: []int{1}, kept: []string{tokenB}},
		"16 characters with padding":          {raw: all + strings.Repeat("a", minChars-2) + "==", kept: []string{strings.Repeat("a", minChars-2) + "=="}},
		"512 characters with padding":         {raw: all + strings.Repeat("a", maxChars-2) + "==", kept: []string{strings.Repeat("a", maxChars-2) + "=="}},
		"513 characters with padding":         {raw: all + strings.Repeat("a", maxChars-1) + "==\n" + all + tokenB, lines: []int{1}, kept: []string{tokenB}},
		"a colon in the token":                {raw: all + tokenA + ":more\n" + all + tokenB, lines: []int{1}, kept: []string{tokenB}},
		"a comma in the token":                {raw: all + "aaaaaaaa,bbbbbbbb\n" + all + tokenB, lines: []int{1}, kept: []string{tokenB}},
		"a non-ASCII letter":                  {raw: all + "aaaaaaaa\u00e9bbbbbbbb\n" + all + tokenB, lines: []int{1}, kept: []string{tokenB}},
		"an = inside":                         {raw: all + "aaaaaaaa=bbbbbbbb\n" + all + tokenB, lines: []int{1}, kept: []string{tokenB}},
		"only = signs":                        {raw: all + strings.Repeat("=", minChars) + "\n" + all + tokenB, lines: []int{1}, kept: []string{tokenB}},
		"every token68 symbol":                {raw: all + "AZaz09-._~+/aaaa==", kept: []string{"AZaz09-._~+/aaaa=="}},
		"raw CRLF entries":                    {raw: "backup:" + tokenA + "\r\noffsite+watchdog:" + tokenB + "\r\n", lines: []int{1, 2}, uncovered: []string{"backup", "offsite", "watchdog"}},
		"a repeated token":                    {raw: "backup:" + tokenA + "\n\n\noffsite+watchdog:" + tokenA + "\n\nwatchdog+offsite:" + tokenB, lines: []int{4}, kept: []string{tokenA, tokenB}},
		"a beat left uncovered":               {raw: "backup+offsite:" + tokenA, kept: []string{tokenA}, uncovered: []string{"watchdog"}},
		"too many entries":                    {raw: many.String(), lines: []int{maxLines + 1}, kept: []string{tokenA + "0", tokenA + strconv.Itoa(maxLines-1)}},
		"a colon-bearing token takes no slot": {raw: afterFirst(all + tokenA + ":more"), lines: []int{1}, kept: []string{tokenA + "0", tokenA + strconv.Itoa(maxLines-1)}},
		"a repeated token takes a slot":       {raw: afterFirst(all + tokenA + "0"), lines: []int{2, maxLines + 1}, kept: []string{tokenA + "0", lastSlot}},
		"an overlong token takes a slot":      {raw: afterFirst(all + strings.Repeat("a", maxChars+1)), lines: []int{1, maxLines + 1}, kept: []string{tokenA + "0", lastSlot}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tokens, drops := parseBeatTokens(tc.raw, tokenBeats)
			if !slices.Equal(drops.lines, tc.lines) {
				t.Errorf("dropped lines %v, want %v", drops.lines, tc.lines)
			}
			if !slices.Equal(drops.uncovered, tc.uncovered) {
				t.Errorf("uncovered %v, want %v", drops.uncovered, tc.uncovered)
			}
			for _, token := range tc.kept {
				if _, ok := tokens.Set.Match(token); !ok {
					t.Errorf("token %q was dropped, want it kept", token)
				}
			}
		})
	}
}

// TestLoadNamesTheRemovedBeatToken pins the v3 upgrade diagnostics: a v3
// environment with only BEAT_TOKEN, or with TOCSIN_BEAT_TOKENS left empty, is refused
// with the move named, and a left over BEAT_TOKEN beside TOCSIN_BEAT_TOKENS draws a
// warning to unset it.
func TestLoadNamesTheRemovedBeatToken(t *testing.T) {
	// The move the refusal must name, not only the removal.
	const move = "BEAT_TOKEN was removed in knell 4: move its token into TOCSIN_BEAT_TOKENS as <beat>+<beat>:<token>"
	t.Run("only the removed variable", func(t *testing.T) {
		setValidLoadEnv(t)
		unsetEnv(t, "TOCSIN_BEAT_TOKENS")
		t.Setenv("BEAT_TOKEN", validBeatToken)
		_, err := Load(t.Context(), "")
		if err == nil || !strings.Contains(err.Error(), move) {
			t.Fatalf("Load() = %v, want the refusal to name the removed BEAT_TOKEN and its move", err)
		}
		if strings.Contains(err.Error(), validBeatToken) {
			t.Errorf("refusal quotes the old token: %q", err)
		}
	})
	t.Run("the removed variable beside an empty TOCSIN_BEAT_TOKENS", func(t *testing.T) {
		setValidLoadEnv(t)
		t.Setenv("TOCSIN_BEAT_TOKENS", "")
		unsetEnv(t, "TOCSIN_BEAT_TOKENS_FILE")
		t.Setenv("BEAT_TOKEN", validBeatToken)
		_, err := Load(t.Context(), "")
		if err == nil || !errors.Is(err, errBeatTokensBlank) || !strings.Contains(err.Error(), move) {
			t.Fatalf("Load() = %v, want the blank refusal with the removed BEAT_TOKEN and its move named", err)
		}
	})
	t.Run("both, the removed one left over", func(t *testing.T) {
		setValidLoadEnv(t)
		t.Setenv("BEAT_TOKEN", "old-v3-shared-token")
		rec := capture.Default(t)
		if _, err := Load(t.Context(), ""); err != nil {
			t.Fatalf("Load() = %v, want nil: TOCSIN_BEAT_TOKENS is set", err)
		}
		if !rec.Contains("settings.beat_token.ignored") {
			t.Errorf("no warning to unset the removed BEAT_TOKEN; log %v", rec.Messages())
		}
		if strings.Contains(strings.Join(rec.Messages(), "\n"), "old-v3-shared-token") {
			t.Error("the warning quotes the old token")
		}
	})
	t.Run("neither", func(t *testing.T) {
		setValidLoadEnv(t)
		unsetEnv(t, "TOCSIN_BEAT_TOKENS")
		_, err := Load(t.Context(), "")
		if err == nil || strings.Contains(err.Error(), "removed in knell 4") {
			t.Fatalf("Load() = %v, want the plain required refusal with no v3 sentence", err)
		}
	})
}

// TestLoadReadsAOneEntryCRLFTokenFile pins that a one-line token file saved
// with CRLF loads: envx strips one trailing line ending, CRLF included.
func TestLoadReadsAOneEntryCRLFTokenFile(t *testing.T) {
	setValidLoadEnv(t)
	path := filepath.Join(t.TempDir(), "beat_tokens")
	if err := os.WriteFile(path, []byte("api:"+validBeatToken+"\r\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	unsetEnv(t, "TOCSIN_BEAT_TOKENS")
	t.Setenv("TOCSIN_BEAT_TOKENS_FILE", path)
	cfg, err := Load(t.Context(), "")
	if err != nil {
		t.Fatalf("Load() = %v, want nil", err)
	}
	if !hasToken(cfg, validBeatToken) {
		t.Error("the token from a one-line CRLF file does not match")
	}
}
