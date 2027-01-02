package config

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"

	"github.com/cplieger/go/core/envx"
	"github.com/cplieger/go/core/masked"
	"github.com/cplieger/go/core/textsafe"
	"github.com/cplieger/go/httpserver/v3"
)

// MaxBeatTokenEntries bounds TOCSIN_BEAT_TOKENS: two entries per beat at the
// maxBeats cap, so every beat can overlap an old and a new token during a
// rotation. It also bounds the comparisons TokenSet.Match makes per ping.
const MaxBeatTokenEntries = 2 * maxBeats

// beatSetSeparator joins the beat ids one entry covers.
const beatSetSeparator = "+"

// BeatTokens is the parsed TOCSIN_BEAT_TOKENS: the token set every ping is matched
// against, and for each token NewTokenSet was given, in that order, the beat
// ids it may ping. Covers stays aligned with those tokens, dropped ones
// included, because Match answers an index into them and never a dropped one.
// It keeps no token after Load: TokenSet holds digests only.
type BeatTokens struct {
	Set    httpserver.TokenSet
	Covers [][]string
}

// tokenDrops is what parseBeatTokens left out: the TOCSIN_BEAT_TOKENS line numbers it
// dropped, ascending, and the beats from BEATS no kept line covers.
type tokenDrops struct {
	lines     []int
	uncovered []string
}

// errBeatTokensBlank and errBeatTokensRequired are the two diagnoses for a
// TOCSIN_BEAT_TOKENS that envx reports blank (envx.ErrBlankSecret) or finds unset,
// kept apart because the operator's next move differs: a blank value, empty
// included, came from somewhere; an unset one did not. A value that is not
// blank but parses to no token gets warnBeatTokenDrops' WARN instead.
var (
	errBeatTokensBlank    = errors.New("TOCSIN_BEAT_TOKENS is blank. Give each beat its own token, one <beats>:<token> entry per line, such as backup:<the output of `openssl rand -hex 16`>, or point TOCSIN_BEAT_TOKENS_FILE at a file holding them")
	errBeatTokensRequired = errors.New("TOCSIN_BEAT_TOKENS is required. Give each beat its own token, one <beats>:<token> entry per line, such as backup:<the output of `openssl rand -hex 16`>, or point TOCSIN_BEAT_TOKENS_FILE at a file holding them")
)

// removedBeatTokenVars are v3's shared-token settings, which v4 no longer
// reads.
var removedBeatTokenVars = []string{"BEAT_TOKEN", "BEAT_TOKEN_FILE"}

// removedBeatTokenSet reports whether a removed shared-token variable is
// still present in the environment.
func removedBeatTokenSet() bool {
	return slices.ContainsFunc(removedBeatTokenVars, func(key string) bool {
		_, ok := os.LookupEnv(key)
		return ok
	})
}

var beatTokensKey = envx.K("TOCSIN_BEAT_TOKENS")

// loadBeatTokens reads the required TOCSIN_BEAT_TOKENS, or its _FILE form, and
// parses it against the configured beats. Without beats, because BEATS is wrong
// itself, it only sees whether there is something to read: each line would name
// an unknown beat.
func loadBeatTokens(beats []Beat) (BeatTokens, envx.SecretSource, error) {
	raw, src, err := resolveSecret(beatTokensKey, errBeatTokensBlank, errBeatTokensRequired)
	if err != nil {
		// A diagnostic for the v3 upgrade, not an accepted spelling.
		if (errors.Is(err, errBeatTokensRequired) || errors.Is(err, errBeatTokensBlank)) && removedBeatTokenSet() {
			err = fmt.Errorf("%w. BEAT_TOKEN was removed in knell 4: move its token into TOCSIN_BEAT_TOKENS as <beat>+<beat>:<token>, listing every beat it pinged", err)
		}
		return BeatTokens{}, src, err
	}
	if len(beats) == 0 {
		return BeatTokens{}, src, nil
	}
	tokens, drops := parseBeatTokens(raw, beats)
	warnBeatTokenDrops(tokens, drops, src)
	if removedBeatTokenSet() {
		slog.Warn("settings.beat_token.ignored", "variables", strings.Join(removedBeatTokenVars, ","),
			"detail", "knell 4 removed BEAT_TOKEN. Unset it to keep the old credential out of the process environment")
	}
	return tokens, src, nil
}

// warnBeatTokenDrops logs, once at start, the numbers of the first four lines
// parseBeatTokens dropped and how many it dropped, never a byte of them, and
// what the senders lose.
func warnBeatTokenDrops(tokens BeatTokens, drops tokenDrops, src envx.SecretSource) {
	if len(drops.lines) > 0 {
		slog.Warn("settings.beat_tokens.dropped", "detail", "A dropped line grants none of the beats it names. Each line is <beats>:<token>, with beat ids from BEATS joined by +. A token is one or more ASCII letters, digits or - . _ ~ + / followed by any number of = signs. It is 16 to 512 characters long, its = signs included. The configuration guide lists every drop rule",
			"setting", beatTokensKey.String(), "lines", drops.lines[:min(len(drops.lines), 4)],
			"dropped_count", len(drops.lines), "source", string(src))
	}
	switch {
	case tokens.Set.Len() == 0:
		slog.Warn("settings.beat_tokens.empty", "setting", beatTokensKey.String(),
			"detail", "No token is left, so tocsin refuses every ping and reports every beat missing at its deadline. Fix the lines the warning above names")
	case len(drops.uncovered) > 0:
		slog.Warn("settings.beat_tokens.missing", "setting", beatTokensKey.String(), "beats", strings.Join(drops.uncovered, ","),
			"detail", "These beats have no usable token, so no job can ping them and each is reported missing at its deadline. Add a line for each")
	}
}

// parseBeatTokens parses TOCSIN_BEAT_TOKENS: one <beats>:<token> entry per line,
// split at the first colon, where <beats> is one beat id or several joined
// with "+". It reports each line it drops by number, never by a byte, since a
// line written token-first puts the secret where the beat ids belong.
func parseBeatTokens(raw string, beats []Beat) (BeatTokens, tokenDrops) {
	configured := make(map[string]bool, len(beats))
	for _, b := range beats {
		configured[b.ID] = true
	}
	var (
		tokens []masked.Secret
		lines  []int
		out    BeatTokens
		drops  tokenDrops
	)
	for i, line := range strings.Split(raw, "\n") {
		n := i + 1
		if strings.Trim(line, asciiWhitespace) == "" {
			continue
		}
		ids, token, ok := parseBeatTokenEntry(line, configured)
		if !ok || len(tokens) == MaxBeatTokenEntries {
			drops.lines = append(drops.lines, n)
			continue
		}
		tokens = append(tokens, masked.NewSecret(token))
		lines = append(lines, n)
		out.Covers = append(out.Covers, ids)
	}
	set, refused := httpserver.NewTokenSet(tokens)
	covered := make(map[string]bool, len(beats))
	for i, ids := range out.Covers {
		if slices.Contains(refused.Positions, i) {
			continue
		}
		for _, id := range ids {
			covered[id] = true
		}
	}
	for _, p := range refused.Positions {
		drops.lines = append(drops.lines, lines[p])
	}
	slices.Sort(drops.lines)
	drops.uncovered = uncoveredBeats(beats, covered)
	out.Set = set
	return out, drops
}

// parseBeatTokenEntry parses one <beats>:<token> line into its beat ids and its
// token, or reports false for a line with no colon, a beat not in BEATS, a
// token shorter than MinTokenLength, or a token textsafe.IsToken68 refuses,
// which the ping's reader, textsafe.BearerCredential, never presents.
func parseBeatTokenEntry(line string, configured map[string]bool) (ids []string, token string, ok bool) {
	left, token, found := strings.Cut(line, ":")
	if !found || len(token) < MinTokenLength || !textsafe.IsToken68(token) {
		return nil, "", false
	}
	ids, ok = parseBeatSet(left, configured)
	if !ok {
		return nil, "", false
	}
	return ids, token, true
}

// uncoveredBeats lists, in BEATS order, the beats no entry covers.
func uncoveredBeats(beats []Beat, covered map[string]bool) []string {
	var uncovered []string
	for _, b := range beats {
		if !covered[b.ID] {
			uncovered = append(uncovered, b.ID)
		}
	}
	return uncovered
}

// parseBeatSet parses an entry's <beats>: one or more beat ids joined with
// "+", each in BEATS, or reports false. An id given twice is inert and kept
// once.
func parseBeatSet(left string, configured map[string]bool) ([]string, bool) {
	var ids []string
	for id := range strings.SplitSeq(left, beatSetSeparator) {
		id = strings.Trim(id, asciiWhitespace)
		if !beatIDPattern.MatchString(id) || !configured[id] {
			return nil, false
		}
		if !slices.Contains(ids, id) {
			ids = append(ids, id)
		}
	}
	return ids, true
}
