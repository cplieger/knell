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

	"github.com/cplieger/go/slogx/capture"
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
// token kept byte for byte, commas and colons included.
func TestParseBeatTokensGivesEachTokenItsOwnBeats(t *testing.T) {
	t.Parallel()
	raw := "\n  backup + offsite :" + tokenA + "\n\n watchdog:" + tokenB + ",with:comma\n"
	tokens, drops, err := parseBeatTokens(raw, tokenBeats)
	if err != nil {
		t.Fatalf("parseBeatTokens: %v", err)
	}
	if len(drops.lines) > 0 || len(drops.uncovered) > 0 {
		t.Errorf("drops = %+v, want none", drops)
	}
	if got := covering(tokens, tokenA); !slices.Equal(got, []string{"backup", "offsite"}) {
		t.Errorf("token A covers %v, want [backup offsite]", got)
	}
	if got := covering(tokens, tokenB+",with:comma"); !slices.Equal(got, []string{"watchdog"}) {
		t.Errorf("token B, with a comma and a colon inside, covers %v, want [watchdog]: only a line break separates entries and only the first colon splits one", got)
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
	many := strings.Builder{}
	for i := range MaxBeatTokenEntries + 1 {
		many.WriteString(all + tokenA + strconv.Itoa(i) + "\n")
	}
	cases := map[string]struct {
		raw       string
		lines     []int
		kept      []string
		uncovered []string
	}{
		"no colon":              {raw: all + tokenA + "\n" + tokenB, lines: []int{2}, kept: []string{tokenA}},
		"token first":           {raw: "swapped-token-placed-first:backup\n" + all + tokenB, lines: []int{1}, kept: []string{tokenB}},
		"an all-beats wildcard": {raw: "*:" + tokenA + "\n\n" + all + tokenB, lines: []int{1}, kept: []string{tokenB}},
		"an empty beat set":     {raw: " :" + tokenA + "\n" + all + tokenB, lines: []int{1}, kept: []string{tokenB}},
		"an empty id in a set":  {raw: "backup++offsite+watchdog:" + tokenA + "\n" + all + tokenB, lines: []int{1}, kept: []string{tokenB}},
		"a short token":         {raw: all + "shorty\n" + all + tokenB, lines: []int{1}, kept: []string{tokenB}},
		"a padded token":        {raw: all + tokenB + "\n\n" + all + " " + tokenA, lines: []int{3}, kept: []string{tokenB}},
		"a control byte":        {raw: all + "aaaaaaaa\x01bbbbbbbb\n" + all + tokenB, lines: []int{1}, kept: []string{tokenB}},
		"a lone carriage":       {raw: all + tokenB + "\n" + all + "aaaaaaaa\rbbbbbbbb", lines: []int{2}, kept: []string{tokenB}},
		"an invisible":          {raw: all + "aaaaaaaa\u200bbbbbbbbb\n" + all + tokenB, lines: []int{1}, kept: []string{tokenB}},
		"invalid UTF-8":         {raw: all + "aaaaaaaa\xffbbbbbbbb\n" + all + tokenB, lines: []int{1}, kept: []string{tokenB}},
		"too long":              {raw: all + strings.Repeat("a", maxTokenLength+1) + "\n" + all + tokenB, lines: []int{1}, kept: []string{tokenB}},
		"a CRLF file":           {raw: "backup:" + tokenA + "\r\noffsite+watchdog:" + tokenB + "\r\n", lines: []int{1, 2}, uncovered: []string{"backup", "offsite", "watchdog"}},
		"a repeated token":      {raw: "backup:" + tokenA + "\n\n\noffsite+watchdog:" + tokenA + "\n\nwatchdog+offsite:" + tokenB, lines: []int{4}, kept: []string{tokenA, tokenB}},
		"a beat left uncovered": {raw: "backup+offsite:" + tokenA, kept: []string{tokenA}, uncovered: []string{"watchdog"}},
		"too many entries":      {raw: many.String(), lines: []int{MaxBeatTokenEntries + 1}, kept: []string{tokenA + "0", tokenA + strconv.Itoa(MaxBeatTokenEntries-1)}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tokens, drops, err := parseBeatTokens(tc.raw, tokenBeats)
			if err != nil {
				t.Fatalf("parseBeatTokens: %v, want the bad lines dropped and the rest loaded", err)
			}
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

// TestParseBeatTokensRefusesOnlyAValueWithNoEntry pins the one parse error
// left: a value of blank lines holds no entry at all.
func TestParseBeatTokensRefusesOnlyAValueWithNoEntry(t *testing.T) {
	t.Parallel()
	_, _, err := parseBeatTokens("\n \n\t\n", tokenBeats)
	if !errors.Is(err, errBeatTokensSetButEmpty) {
		t.Errorf("parseBeatTokens(blanks) = %v, want errBeatTokensSetButEmpty", err)
	}
}

// TestLoadNamesTheRemovedBeatToken pins the v3 upgrade diagnostics: a v3
// environment with only BEAT_TOKEN is refused with the move named, and a left
// over BEAT_TOKEN beside BEAT_TOKENS draws a warning to unset it.
func TestLoadNamesTheRemovedBeatToken(t *testing.T) {
	t.Run("only the removed variable", func(t *testing.T) {
		setValidLoadEnv(t)
		unsetEnv(t, "BEAT_TOKENS")
		t.Setenv("BEAT_TOKEN", validBeatToken)
		_, err := Load(maxNodeNameBytes)
		if err == nil || !strings.Contains(err.Error(), "BEAT_TOKEN was removed in v4") {
			t.Fatalf("Load() = %v, want the refusal to name the removed BEAT_TOKEN and its move", err)
		}
		if strings.Contains(err.Error(), validBeatToken) {
			t.Errorf("refusal quotes the old token: %q", err)
		}
	})
	t.Run("both, the removed one left over", func(t *testing.T) {
		setValidLoadEnv(t)
		t.Setenv("BEAT_TOKEN", "old-v3-shared-token")
		rec := capture.Default(t)
		if _, err := Load(maxNodeNameBytes); err != nil {
			t.Fatalf("Load() = %v, want nil: BEAT_TOKENS is set", err)
		}
		if !rec.Contains("BEAT_TOKEN was removed in v4 and is ignored") {
			t.Errorf("no warning to unset the removed BEAT_TOKEN; log %v", rec.Messages())
		}
		if strings.Contains(strings.Join(rec.Messages(), "\n"), "old-v3-shared-token") {
			t.Error("the warning quotes the old token")
		}
	})
	t.Run("neither", func(t *testing.T) {
		setValidLoadEnv(t)
		unsetEnv(t, "BEAT_TOKENS")
		_, err := Load(maxNodeNameBytes)
		if err == nil || strings.Contains(err.Error(), "removed in v4") {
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
	unsetEnv(t, "BEAT_TOKENS")
	t.Setenv("BEAT_TOKENS_FILE", path)
	cfg, err := Load(maxNodeNameBytes)
	if err != nil {
		t.Fatalf("Load() = %v, want nil", err)
	}
	if !hasToken(cfg, validBeatToken) {
		t.Error("the token from a one-line CRLF file does not match")
	}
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
		"backup+offsite+watchdog:" + tokenA + "\nbackup:" + tokenA,
		"",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		tokens, drops, err := parseBeatTokens(raw, tokenBeats)
		if err != nil {
			if !errors.Is(err, errBeatTokensSetButEmpty) {
				t.Fatalf("parseBeatTokens = %v, want only errBeatTokensSetButEmpty", err)
			}
			return
		}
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
			got := covering(tokens, token)
			for id := range strings.SplitSeq(left, beatSetSeparator) {
				if id = strings.Trim(id, asciiWhitespace); !slices.Contains(got, id) {
					t.Fatalf("kept line %d %q covers %v, missing %q", i+1, line, got, id)
				}
			}
		}
	})
}
