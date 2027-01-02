package config

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cplieger/go/core/envx"
	"github.com/cplieger/go/core/masked"
	"github.com/cplieger/go/core/slogx"
	"github.com/cplieger/go/core/slogx/capture"
	"github.com/cplieger/go/core/textsafe"
	"github.com/cplieger/go/webhook"
)

// Both forms must satisfy slog.LogValuer: the redaction seam only covers a
// call site that logs the whole struct if the VALUE implements it too (Load
// returns Config by value, and a pointer-receiver method set would leave that
// value reflection-rendered, secrets included).
var (
	_ slog.LogValuer = Config{}
	_ slog.LogValuer = (*Config)(nil)
)

func TestMain(m *testing.M) {
	for _, key := range []string{
		"ALLOWED_HOSTS",
		"BEATS",
		"BEAT_TOKEN",
		"BEAT_TOKEN_FILE",
		"TOCSIN_BEAT_TOKENS",
		"TOCSIN_BEAT_TOKENS_FILE",
		"NOTIFY_DISCORD_ADDRESS",
		"NOTIFY_DISCORD_ADDRESS_FILE",
		"LISTEN_ADDR",
		"LOG_FORMAT",
		"LOG_LEVEL",
		"MISSING_REPEAT_INTERVAL",
		"NODE_NAME",
		"OPS_LISTEN_ADDR",
		"TRUSTED_PROXIES",
		"HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY", "http_proxy", "https_proxy", "no_proxy",
	} {
		if err := os.Unsetenv(key); err != nil {
			panic(err)
		}
	}
	os.Exit(m.Run())
}

// validBeatToken is a token parseBeatTokens keeps, at or above the
// minTokenLength floor. Tests that are not about the token itself use it so
// the required credential is present and valid.
const validBeatToken = "unit-test-beat-token"

// setValidLoadEnv sets the minimal environment Load accepts. Tests that
// exercise a variant override individual keys with t.Setenv afterwards.
func setValidLoadEnv(t *testing.T) {
	t.Helper()
	t.Setenv("BEATS", "api:20m")
	t.Setenv("NOTIFY_DISCORD_ADDRESS", "https://discord.example/hook")
	t.Setenv("NODE_NAME", "node-1")
	// TOCSIN_BEAT_TOKENS is required: the bearer token is /api/beats/{id}/ping's only credential, so Load
	// refuses to start without it and every variant test needs one.
	t.Setenv("TOCSIN_BEAT_TOKENS", "api:"+validBeatToken)
}

// unsetEnv removes key for the duration of the test. t.Setenv registers the
// restore of the original value, so the following os.Unsetenv leaves the
// variable absent inside the test and restored afterwards. A plain
// t.Setenv(key, "") would leave it present-but-empty, which is not equivalent
// for a secret: a present-but-empty `_FILE` key fails startup with its own
// blank-path message, where an unset one falls back to the plain variable, and
// a present-but-empty plain key is blank, or ignored with a warning beside its
// `_FILE`, where an unset one, with its `_FILE` also unset, is missing.
func unsetEnv(t *testing.T, key string) {
	t.Helper()
	t.Setenv(key, "")
	if err := os.Unsetenv(key); err != nil {
		t.Fatalf("unsetting %s: %v", key, err)
	}
}

// authEchoServer starts a throwaway server that reads the Authorization header
// with textsafe.BearerCredential, as webapi's guard does, and echoes the
// credential it read in X-Presented, absent when the reader refuses the header.
func authEchoServer(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if credential, ok := textsafe.BearerCredential(r.Header); ok {
			w.Header().Set("X-Presented", credential)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

// presentedOverTheWire sends "Bearer "+token to srv and reports the credential
// the guard's reader took from the request, "" when it refused the header, or
// the error the client refused to send it with. One definition of "what a
// sender presents" for every test that uses the wire as its oracle, so they
// cannot come to measure different things.
func presentedOverTheWire(t *testing.T, srv *httptest.Server, token string) (string, error) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL, nil)
	if err != nil {
		t.Fatalf("NewRequestWithContext: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, doErr := srv.Client().Do(req)
	if doErr != nil {
		return "", doErr
	}
	presented := resp.Header.Get("X-Presented")
	if closeErr := resp.Body.Close(); closeErr != nil {
		t.Errorf("closing body: %v", closeErr)
	}
	return presented, nil
}

func TestParseBeats(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		raw     string
		want    []Beat
		wantErr string
	}{
		{
			name: "single beat",
			raw:  "api:20m",
			want: []Beat{{ID: "api", Deadline: 20 * time.Minute}},
		},
		{
			name: "multiple beats with spaces",
			raw:  " watchdog-mimir:20m , watchdog-loki : 20m ,backup:26h",
			want: []Beat{
				{ID: "watchdog-mimir", Deadline: 20 * time.Minute},
				{ID: "watchdog-loki", Deadline: 20 * time.Minute},
				{ID: "backup", Deadline: 26 * time.Hour},
			},
		},
		{
			name: "trailing comma tolerated",
			raw:  "api:20m,",
			want: []Beat{{ID: "api", Deadline: 20 * time.Minute}},
		},
		{
			name: "exact minimum deadline accepted",
			raw:  "api:30s",
			want: []Beat{{ID: "api", Deadline: 30 * time.Second}},
		},
		{
			name: "max length id accepted",
			raw:  strings.Repeat("a", 64) + ":20m",
			want: []Beat{{ID: strings.Repeat("a", 64), Deadline: 20 * time.Minute}},
		},
		{name: "empty", raw: "", wantErr: "no beats"},
		{name: "only commas", raw: ",,,", wantErr: "no beats"},
		{name: "missing deadline", raw: "api", wantErr: "entry 1 is malformed because the expected form"},
		{name: "empty deadline", raw: "api:", wantErr: "entry 1 has an invalid deadline"},
		{name: "bare number deadline", raw: "api:30", wantErr: "entry 1 has an invalid deadline"},
		{name: "negative deadline", raw: "api:-20m", wantErr: "entry 1 has a deadline below minimum"},
		{name: "below minimum deadline", raw: "api:5s", wantErr: "entry 1 has a deadline below minimum"},
		{name: "duplicate id", raw: "api:20m, ,api:30m", wantErr: "entry 2 has a duplicate id, the id of entry 1"},
		{name: "invalid id chars", raw: "ok:20m,api beat:20m", wantErr: "entry 2 is invalid because its id must match"},
		{name: "leading dash id", raw: "-api:20m", wantErr: "id must match"},
		{name: "empty id", raw: ":20m", wantErr: "id must match"},
		{name: "id too long", raw: strings.Repeat("a", 65) + ":20m", wantErr: "id must match"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := parseBeats(tt.raw)
			if tt.wantErr != "" {
				if err == nil {
					t.Fatalf("parseBeats(%q) = %v, want error containing %q", tt.raw, got, tt.wantErr)
				}
				if !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("parseBeats(%q) error = %q, want containing %q", tt.raw, err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseBeats(%q) unexpected error: %v", tt.raw, err)
			}
			if len(got) != len(tt.want) {
				t.Fatalf("parseBeats(%q) = %v, want %v", tt.raw, got, tt.want)
			}
			for i := range got {
				if got[i] != tt.want[i] {
					t.Errorf("beat[%d] = %+v, want %+v", i, got[i], tt.want[i])
				}
			}
		})
	}
}

// TestParseBeatsNeverQuotesAnEntry covers BEATS and TOCSIN_BEAT_TOKENS swapped: the
// entries then hold bearer tokens, so an error names the entry's position and
// the failed field and quotes no byte of it.
func TestParseBeatsNeverQuotesAnEntry(t *testing.T) {
	t.Parallel()

	const token = "swappedbearertokencanaryvalue0001"
	for name, tc := range map[string]struct {
		raw     string
		wantErr string
	}{
		"token after the id":  {raw: "api:20m,backup:" + token, wantErr: "entry 2 has an invalid deadline"},
		"token as the id":     {raw: token + ":backup", wantErr: "entry 1 has an invalid deadline"},
		"token in a bad id":   {raw: token + "+offsite:backup", wantErr: "entry 1 is invalid because its id must match"},
		"duplicate token id":  {raw: token + ":20m," + token + ":30m", wantErr: "entry 2 has a duplicate id, the id of entry 1"},
		"token alone":         {raw: token, wantErr: "entry 1 is malformed"},
		"token below minimum": {raw: token + ":5s", wantErr: "entry 1 has a deadline below minimum"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			_, err := parseBeats(tc.raw)
			if err == nil {
				t.Fatalf("parseBeats(swapped setting) = nil error, want %q", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("parseBeats error = %q, want it to contain %q", err, tc.wantErr)
			}
			for _, leak := range []string{token, token[:8], token[len(token)-8:], "backup", "offsite"} {
				if strings.Contains(err.Error(), leak) {
					t.Errorf("parseBeats error = %q, quotes %q from the entry", err, leak)
				}
			}
		})
	}
}

func TestParseBeatsAcceptsExactlyMaxCap(t *testing.T) {
	t.Parallel()

	entries := make([]string, 0, maxBeats)
	for r := 'a'; r <= 'h'; r++ {
		for s := 'a'; s <= 'h'; s++ {
			entries = append(entries, string(r)+string(s)+":20m")
		}
	}
	if len(entries) != maxBeats {
		t.Fatalf("test built %d entries, want exactly %d", len(entries), maxBeats)
	}
	beats, err := parseBeats(strings.Join(entries, ","))
	if err != nil {
		t.Fatalf("parseBeats with exactly %d beats = %v, want accepted (the cap is inclusive)", maxBeats, err)
	}
	if len(beats) != maxBeats {
		t.Errorf("len(beats) = %d, want %d", len(beats), maxBeats)
	}
}

func TestLoad(t *testing.T) {
	setValidLoadEnv(t)
	t.Setenv("LISTEN_ADDR", ":9999")
	t.Setenv("LOG_LEVEL", "debug")

	cfg, err := Load(t.Context(), "")
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	if len(cfg.Beats) != 1 || cfg.Beats[0].ID != "api" {
		t.Errorf("Beats = %+v", cfg.Beats)
	}
	if cfg.Node != "node-1" {
		t.Errorf("Node = %q", cfg.Node)
	}
	if cfg.ListenAddr != ":9999" {
		t.Errorf("ListenAddr = %q", cfg.ListenAddr)
	}
	if cfg.LogLevel.String() != "DEBUG" {
		t.Errorf("LogLevel = %v", cfg.LogLevel)
	}
}

func TestLoadDefaultsAndFailures(t *testing.T) {
	setValidLoadEnv(t)
	t.Setenv("NODE_NAME", "")
	t.Setenv("LISTEN_ADDR", "")
	t.Setenv("LOG_LEVEL", "")

	cfg, err := Load(t.Context(), "")
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	if cfg.ListenAddr != ":29330" {
		t.Errorf("ListenAddr default = %q, want :29330", cfg.ListenAddr)
	}
	if cfg.OpsListenAddr != ":29331" {
		t.Errorf("OpsListenAddr default = %q, want :29331", cfg.OpsListenAddr)
	}

	t.Setenv("BEATS", "")
	if _, err := Load(t.Context(), ""); err == nil || !strings.Contains(err.Error(), "BEATS is required") {
		t.Errorf("Load() with empty BEATS error = %v, want it to name BEATS as required", err)
	}
}

func TestLoadReadsMissingRepeat(t *testing.T) {
	accepted := map[string]time.Duration{
		"":       0,
		"0":      0,
		"0s":     0,
		"6h":     6 * time.Hour,
		" 6h ":   6 * time.Hour,
		"10m":    10 * time.Minute,
		"90m30s": 90*time.Minute + 30*time.Second,
	}
	for raw, want := range accepted {
		t.Run("accepts "+raw, func(t *testing.T) {
			setValidLoadEnv(t)
			t.Setenv("MISSING_REPEAT_INTERVAL", raw)
			cfg, err := Load(t.Context(), "")
			if err != nil {
				t.Fatalf("Load() with MISSING_REPEAT_INTERVAL=%q error: %v", raw, err)
			}
			if cfg.MissingRepeat != want {
				t.Errorf("MissingRepeat = %s, want %s", cfg.MissingRepeat, want)
			}
		})
	}
	t.Run("unset sends one missing notice per outage", func(t *testing.T) {
		setValidLoadEnv(t)
		unsetEnv(t, "MISSING_REPEAT_INTERVAL")
		cfg, err := Load(t.Context(), "")
		if err != nil {
			t.Fatalf("Load() error: %v", err)
		}
		if cfg.MissingRepeat != 0 {
			t.Errorf("MissingRepeat = %s, want 0", cfg.MissingRepeat)
		}
	})

	// The last two stand for a credential in the wrong variable, which no line may show.
	for _, raw := range []string{"6", "6d", "soon", "-1h", "9m", "9m59s", "7m13s", "https://discord.com/api/webhooks/1/repeatmarker"} {
		t.Run("goes on with the default for "+raw, func(t *testing.T) {
			setValidLoadEnv(t)
			t.Setenv("MISSING_REPEAT_INTERVAL", raw)
			rec := capture.Default(t)
			cfg, err := Load(t.Context(), "")
			if err != nil {
				t.Fatalf("Load() with MISSING_REPEAT_INTERVAL=%q error: %v", raw, err)
			}
			if cfg.MissingRepeat != 0 {
				t.Errorf("MissingRepeat = %s, want 0", cfg.MissingRepeat)
			}
			if got := rec.CountLevel(slog.LevelWarn, "settings.value.refused"); got != 1 {
				t.Errorf("%d warnings, want 1: %v", got, rec.Records())
			}
			if !rec.HasAttr("settings.value.refused", "setting", "MISSING_REPEAT_INTERVAL") ||
				!rec.AttrContains("settings.value.refused", "detail", "one missing notice per outage") ||
				!rec.AttrContains("settings.value.refused", "detail", "at least 10m,") {
				t.Errorf("records = %v, want the setting, what counts now and what it takes", rec.Records())
			}
			if said := fmt.Sprint(rec.Records()); strings.Contains(said, "repeatmarker") || strings.Contains(said, "7m13s") {
				t.Errorf("records = %v, want the value hidden", rec.Records())
			}
		})
	}
}

func TestLoadRejectsMalformedBeats(t *testing.T) {
	setValidLoadEnv(t)
	t.Setenv("BEATS", "api:1s")

	_, err := Load(t.Context(), "")
	if err == nil {
		t.Fatal("Load() with below-minimum deadline = nil, want error")
	}
	if !strings.Contains(err.Error(), "parsing BEATS") {
		t.Errorf("error = %q, want it wrapped with \"parsing BEATS\"", err)
	}
}

// TestLoadNamesEveryWrongSettingAtOnce pins that one start is enough: a tocsin in
// a restart loop shows the whole list, and nothing that only follows from it.
func TestLoadNamesEveryWrongSettingAtOnce(t *testing.T) {
	setValidLoadEnv(t)
	rec := capture.Default(t)
	t.Setenv("BEATS", "api:10s,backup,api:1h,db:1s")
	unsetEnv(t, "NOTIFY_DISCORD_ADDRESS")
	t.Setenv("HTTPS_PROXY", "ftp://proxy.example:21")
	t.Setenv("LISTEN_ADDR", ":29330")
	t.Setenv("OPS_LISTEN_ADDR", ":29330")

	_, err := Load(t.Context(), "")
	if err == nil {
		t.Fatal("Load() = nil, want the list")
	}
	got := err.Error()
	if want := "4 settings need a change. (1) parsing BEATS: entry 1 has a deadline below minimum 30s; entry 2 "; !strings.HasPrefix(got, want) {
		t.Errorf("error = %q, want it to begin with %q", got, want)
	}
	for _, want := range []string{
		"entry 3 has a duplicate id", "entry 4 has a deadline below minimum",
		"(2) no service for the notices", "(3) ", "HTTPS_PROXY", "(4) ", "OPS_LISTEN_ADDR",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("error = %q, want it to hold %q", got, want)
		}
	}
	for _, m := range rec.Messages() {
		if strings.HasPrefix(m, "settings.beat_tokens.") {
			t.Errorf("log line %q: no token line can be judged while BEATS itself is wrong", m)
		}
	}

	unsetEnv(t, "TOCSIN_BEAT_TOKENS")
	if _, err := Load(t.Context(), ""); err == nil || !strings.Contains(err.Error(), "(5) TOCSIN_BEAT_TOKENS is required") {
		t.Errorf("error = %v, want the missing TOCSIN_BEAT_TOKENS on the list too", err)
	}
}

// TestLoadRejectsMissingOrBlankBeatTokensSetting pins the required credential:
// a TOCSIN_BEAT_TOKENS that is unset or that envx reports blank stops startup,
// each with the diagnosis that names the operator's next move, since a tocsin
// with no token would refuse every ping and report every beat missing.
func TestLoadRejectsMissingOrBlankBeatTokensSetting(t *testing.T) {
	tests := map[string]struct {
		setup     func(t *testing.T)
		want      error
		diagnosis string
	}{
		"absent": {
			setup: func(t *testing.T) {
				unsetEnv(t, "TOCSIN_BEAT_TOKENS")
				unsetEnv(t, "TOCSIN_BEAT_TOKENS_FILE")
			},
			want:      errBeatTokensRequired,
			diagnosis: "TOCSIN_BEAT_TOKENS is required.",
		},
		"present but empty": {
			setup: func(t *testing.T) {
				t.Setenv("TOCSIN_BEAT_TOKENS", "")
				unsetEnv(t, "TOCSIN_BEAT_TOKENS_FILE")
			},
			want:      errBeatTokensBlank,
			diagnosis: "TOCSIN_BEAT_TOKENS is blank.",
		},
		"only whitespace": {
			setup: func(t *testing.T) {
				t.Setenv("TOCSIN_BEAT_TOKENS", " \n\t")
				unsetEnv(t, "TOCSIN_BEAT_TOKENS_FILE")
			},
			want:      errBeatTokensBlank,
			diagnosis: "TOCSIN_BEAT_TOKENS is blank.",
		},
		"only a zero-width space": {
			setup: func(t *testing.T) {
				t.Setenv("TOCSIN_BEAT_TOKENS", "\u200b")
				unsetEnv(t, "TOCSIN_BEAT_TOKENS_FILE")
			},
			want:      errBeatTokensBlank,
			diagnosis: "TOCSIN_BEAT_TOKENS is blank.",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			setValidLoadEnv(t)
			tt.setup(t)

			_, err := Load(t.Context(), "")
			if err == nil {
				t.Fatalf("Load() with %s TOCSIN_BEAT_TOKENS succeeded, want a startup refusal: a tocsin with no token refuses every ping and reports every beat missing, with no error naming the setting at the one moment the operator is watching", name)
			}
			// The message has to name the variable and what to do next: this is
			// the refusal a first deployment meets, and the container
			// crash-loops on it.
			if !errors.Is(err, tt.want) {
				t.Errorf("Load() error = %q, want %q: an unset variable and a blank one get different next moves", err, tt.want)
			}
			if got := errors.Is(err, envx.ErrBlankSecret); got != errors.Is(tt.want, errBeatTokensBlank) {
				t.Errorf("errors.Is(err, envx.ErrBlankSecret) = %v for %q, want it exactly under the blank diagnosis", got, err)
			}
			for _, other := range []error{errBeatTokensBlank, errBeatTokensRequired} {
				if other != tt.want && errors.Is(err, other) {
					t.Errorf("Load() error = %q also carries %q: the two diagnoses exclude each other", err, other)
				}
			}
			if !strings.Contains(err.Error(), tt.diagnosis) {
				t.Errorf("Load() error = %q, want the diagnosis %q", err, tt.diagnosis)
			}
			for _, remedy := range []string{"<beats>:<token>", "openssl rand -hex 16", "TOCSIN_BEAT_TOKENS_FILE"} {
				if !strings.Contains(err.Error(), remedy) {
					t.Errorf("Load() error = %q, want the remedy to mention %q: the operator needs the entry shape and a way to generate a token", err, remedy)
				}
			}
		})
	}
}

// TestLoadDropsAShortBeatTokenWithoutLeakingIt pins the length floor: the
// token is the endpoint's only credential and the throttle only slows a guessing run,
// so a guessable token is never kept. The warning names the bounds and the line
// and nothing about the value, since the startup log reaches a wider audience
// than the token's file.
func TestLoadDropsAShortBeatTokenWithoutLeakingIt(t *testing.T) {
	setValidLoadEnv(t)
	t.Setenv("TOCSIN_BEAT_TOKENS", "api:"+"shorty")
	unsetEnv(t, "TOCSIN_BEAT_TOKENS_FILE")
	rec := capture.Default(t)

	cfg, err := Load(t.Context(), "")
	if err != nil {
		t.Fatalf("Load() with a 6-byte TOCSIN_BEAT_TOKENS = %v, want nil: a bad line is dropped, never a start refusal", err)
	}
	if hasToken(cfg, "shorty") {
		t.Fatal("Load() kept a 6-byte token: the token is the only credential, so a guessable one is a bypassable one")
	}
	assertBeatTokenLinesDropped(t, rec, "[1]", 1, "shorty")
	// Every number in a message must be a bound: the token's own length is an
	// attribute of a live credential, and this text ships to the log store.
	for _, r := range rec.Records() {
		msg := r.Message
		r.Attrs(func(a slog.Attr) bool {
			if a.Key == "detail" {
				msg += " " + a.Value.String()
			}
			return true
		})
		for _, run := range digitRuns(msg) {
			if run != strconv.Itoa(minTokenLength) && run != strconv.Itoa(maxTokenLength) {
				t.Errorf("a warning carries the number %q: %q; only the %d and %d-byte bounds may appear, or the line bounds the guess space of an already-weak credential for every reader of the log store",
					run, msg, minTokenLength, maxTokenLength)
			}
		}
	}
}

// digitRuns returns every maximal run of digits in s, so a test can assert which
// numbers a message is allowed to carry.
func digitRuns(s string) []string {
	var runs []string
	var cur strings.Builder
	for _, r := range s {
		if r >= '0' && r <= '9' {
			cur.WriteRune(r)
			continue
		}
		if cur.Len() > 0 {
			runs = append(runs, cur.String())
			cur.Reset()
		}
	}
	if cur.Len() > 0 {
		runs = append(runs, cur.String())
	}
	return runs
}

// TestBeatTokenLengthCeiling pins both edges of the token maximum, which guards
// the header budget rather than credential strength: maxTokenLength is the
// token's share of MaxRequestHeaderBytes and leaves headerOverheadAllowance for
// the request line, Host and "Bearer ". A maximum too low stops working
// deployments; one too high lets a TOCSIN_BEAT_TOKENS_FILE naming the wrong file eat
// the reserve until every ping is answered 431.
func TestBeatTokenLengthCeiling(t *testing.T) {
	// The guide's 512-character limit as literals with = padding, so a changed
	// maxTokenLength or a length count that skips the padding fails here.
	atMax := strings.Repeat("a", 510) + "=="
	overMax := strings.Repeat("a", 511) + "=="

	t.Run("a token at the maximum starts", func(t *testing.T) {
		setValidLoadEnv(t)
		t.Setenv("TOCSIN_BEAT_TOKENS", "api:"+atMax)
		unsetEnv(t, "TOCSIN_BEAT_TOKENS_FILE")

		cfg, err := Load(t.Context(), "")
		if err != nil {
			t.Fatalf("Load() with a %d-byte TOCSIN_BEAT_TOKENS error = %v, want nil: the maximum is a value tocsin accepts, and the header budget reserves headerOverheadAllowance bytes on top of it", len(atMax), err)
		}
		if !hasToken(cfg, atMax) {
			t.Error("BeatToken differs from the configured value: the credential is verified verbatim, so any rewrite 401s every ping")
		}
	})

	t.Run("the header cap carries a token at the maximum", func(t *testing.T) {
		// The reserve asserted from the wire rather than restated from the constants:
		// the Authorization line of a maximum-length token plus a generous ceiling for
		// the rest of a ping's header block (the request line, Host, Content-Length and
		// what a proxy appends). A cap short of that admits the token at startup and
		// then answers 431 to every ping presenting it.
		const restOfTheHeaderBlock = 1 << 10
		authorization := len("Authorization: Bearer " + atMax + "\r\n")

		if MaxRequestHeaderBytes < authorization+restOfTheHeaderBlock {
			t.Errorf("MaxRequestHeaderBytes = %d, want at least %d: a %d-byte Authorization line plus %d bytes for the request line, Host and anything a proxy adds, because a cap under that 431s every ping carrying a token Load just accepted",
				MaxRequestHeaderBytes, authorization+restOfTheHeaderBlock, authorization, restOfTheHeaderBlock)
		}
	})

	t.Run("one character past the maximum is dropped and its line logged", func(t *testing.T) {
		setValidLoadEnv(t)
		t.Setenv("TOCSIN_BEAT_TOKENS", "api:"+overMax)
		unsetEnv(t, "TOCSIN_BEAT_TOKENS_FILE")
		rec := capture.Default(t)

		cfg, err := Load(t.Context(), "")
		if err != nil {
			t.Fatalf("Load() with a %d-byte TOCSIN_BEAT_TOKENS = %v, want nil: a bad line is dropped, never a start refusal", len(overMax), err)
		}
		if hasToken(cfg, overMax) {
			t.Errorf("a %d-byte token was kept: the maximum is the token's share of the %d-byte header block tocsin reads", len(overMax), MaxRequestHeaderBytes)
		}
		assertBeatTokenLinesDropped(t, rec, "[1]", 1, overMax)
	})
}

func TestLoadBeatTokenFileWinsOverPlainVar(t *testing.T) {
	// Serial (t.Setenv forbids t.Parallel anyway): swaps the process-global
	// slog default to assert envx's both-channels-set warning.
	tokenFile := filepath.Join(t.TempDir(), "beat-token")
	if err := os.WriteFile(tokenFile, []byte("api:file-borne-beat-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	setValidLoadEnv(t)
	t.Setenv("TOCSIN_BEAT_TOKENS", "api:"+"stale-env-beat-token")
	t.Setenv("TOCSIN_BEAT_TOKENS_FILE", tokenFile)

	rec := capture.Default(t)

	cfg, err := Load(t.Context(), "")
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	if !hasToken(cfg, "file-borne-beat-token") || hasToken(cfg, "stale-env-beat-token") {
		t.Errorf("BeatToken = %q, want only the file-borne token: TOCSIN_BEAT_TOKENS_FILE wins over TOCSIN_BEAT_TOKENS, so a rotated secret file must not be shadowed by a stale plain variable that would 401 every sender", tokenSummary(cfg))
	}
	if !rec.HasAttr("envx.secret.key_ignored", "key", "TOCSIN_BEAT_TOKENS") || !rec.HasAttr("envx.secret.key_ignored", "file_key", "TOCSIN_BEAT_TOKENS_FILE") {
		t.Errorf("log output %v missing envx's warning that the plain variable is ignored for its _FILE, naming both variables", rec.Messages())
	}
	if rec.Contains("stale-env-beat-token") || rec.AttrContains("", "", "stale-env-beat-token") ||
		rec.Contains("file-borne-beat-token") || rec.AttrContains("", "", "file-borne-beat-token") {
		t.Errorf("log output leaks a token value: %v", rec.Messages())
	}
}

func TestLoadRejectsUnreadableBeatTokenFile(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing-beat-token")
	setValidLoadEnv(t)
	t.Setenv("TOCSIN_BEAT_TOKENS", "api:"+"env-fallback-token")
	t.Setenv("TOCSIN_BEAT_TOKENS_FILE", missing)

	_, err := Load(t.Context(), "")
	if err == nil {
		t.Fatal("Load() with unreadable TOCSIN_BEAT_TOKENS_FILE = nil, want error (the secret file must not silently fall back to the environment value, which would arm the gate with the wrong token)")
	}
	if !strings.Contains(err.Error(), "could not be read because no file exists at that path") {
		t.Errorf("error = %q, want the read-failure diagnosis naming the reason, so the operator can tell a missing mount from a permission problem", err)
	}
	if !strings.Contains(err.Error(), "TOCSIN_BEAT_TOKENS") {
		t.Errorf("error = %q, want TOCSIN_BEAT_TOKENS context", err)
	}
	if strings.Contains(err.Error(), missing) {
		t.Errorf("error = %q embeds the TOCSIN_BEAT_TOKENS_FILE value, which must stay out because that value is the bearer token itself whenever the operator pasted the credential into the file variable", err)
	}
	if strings.Contains(err.Error(), "env-fallback-token") {
		t.Errorf("error leaks the fallback token value: %v", err)
	}
}

func TestLoadRejectsEmptyBeatTokenFile(t *testing.T) {
	tokenFile := filepath.Join(t.TempDir(), "beat-token")
	if err := os.WriteFile(tokenFile, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	setValidLoadEnv(t)
	t.Setenv("TOCSIN_BEAT_TOKENS", "api:"+"env-fallback-token")
	t.Setenv("TOCSIN_BEAT_TOKENS_FILE", tokenFile)

	_, err := Load(t.Context(), "")
	if err == nil {
		t.Fatal("Load() with an empty TOCSIN_BEAT_TOKENS_FILE = nil, want error (an empty secret file is a broken mount, and the token it should have carried is required)")
	}
	if !strings.Contains(err.Error(), "blank secret file") {
		t.Errorf("error = %q, want the blank-secret-file diagnosis: secretFileError names each envx failure class so the operator is told WHICH failure happened, and the generic fallback sends someone whose mount produced an empty file to check the path instead of the content", err)
	}
	if !strings.Contains(err.Error(), "TOCSIN_BEAT_TOKENS") {
		t.Errorf("error = %q, want TOCSIN_BEAT_TOKENS context", err)
	}
	if strings.Contains(err.Error(), tokenFile) {
		t.Errorf("error = %q embeds the TOCSIN_BEAT_TOKENS_FILE value; tocsin's startup errors must stay path-free, because that value is the credential itself whenever the operator pasted the secret into the file variable", err)
	}
	if strings.Contains(err.Error(), "env-fallback-token") {
		t.Errorf("error leaks the fallback token value: %v", err)
	}
}

// TestLoadTrustedProxiesDegradesRestrictively pins the TRUSTED_PROXIES contract
// through Load, so a Load that stops assigning the field fails too. Unset, blank
// and all-entries-invalid each yield an EMPTY set, so httpserver.WithClientIP gets
// no proxies and client_ip stays on the socket peer. A malformed entry is warned
// about and DROPPED rather than failing startup, legal only because dropping one
// NARROWS whose X-Forwarded-For is believed; a fallback that trusted everything
// would make client_ip spoofable.
func TestLoadTrustedProxiesDegradesRestrictively(t *testing.T) {
	tests := map[string]struct {
		raw         string
		set         bool
		wantCount   int
		wantDropped string
	}{
		"unset honors no forwarded header":    {},
		"blank honors no forwarded header":    {set: true},
		"padded blank honors none":            {set: true, raw: "   "},
		"a /32 and a bare IP both parse":      {set: true, raw: "10.0.0.5/32,192.168.1.5", wantCount: 2},
		"spaces around entries are tolerated": {set: true, raw: " 10.0.0.5 , 192.168.1.5 ", wantCount: 2},
		"a network is one entry":              {set: true, raw: "10.0.0.0/24,192.168.1.5", wantCount: 2},
		"one malformed entry is dropped":      {set: true, raw: "10.0.0.5,not-an-ip", wantCount: 1, wantDropped: "[2]"},
		"all malformed leaves the set empty":  {set: true, raw: "not-an-ip", wantDropped: "[1]"},
		"a blank entry keeps its position":    {set: true, raw: "10.0.0.5,,not-an-ip,also-bad", wantCount: 1, wantDropped: "[3 4]"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			// Serial (no t.Parallel): capture.Default swaps the process-global
			// slog default, and t.Setenv forbids parallel tests anyway.
			setValidLoadEnv(t)
			if tt.set {
				t.Setenv("TRUSTED_PROXIES", tt.raw)
			} else {
				unsetEnv(t, "TRUSTED_PROXIES")
			}

			rec := capture.Default(t)

			cfg, err := Load(t.Context(), "")
			if err != nil {
				t.Fatalf("Load() with TRUSTED_PROXIES=%q error = %v, want nil: a malformed restriction list degrades, it does not refuse startup", tt.raw, err)
			}
			if cfg.trustedEntries != tt.wantCount {
				t.Errorf("%d entries trusted, want %d", cfg.trustedEntries, tt.wantCount)
			}
			if tt.wantCount > 0 && !slices.ContainsFunc(cfg.TrustedProxies(), func(p netip.Prefix) bool { return p.Contains(netip.MustParseAddr("10.0.0.5")) }) {
				t.Errorf("trusts %v, want 10.0.0.5 among them", cfg.TrustedProxies())
			}
			if tt.wantCount == 0 && cfg.TrustedProxies != nil && len(cfg.TrustedProxies()) > 0 {
				t.Errorf("trusts %v, want nobody: such a caller chooses the client_ip its 401s are logged under", cfg.TrustedProxies())
			}
			if tt.wantDropped == "" {
				if rec.Contains("settings.trusted_proxies.dropped") {
					t.Errorf("log output %v warns about TRUSTED_PROXIES for a usable configuration; a warning on the documented default trains operators to ignore the ones that matter", rec.Messages())
				}
				return
			}
			if got := rec.CountLevel(slog.LevelWarn, "settings.trusted_proxies.dropped"); got != 1 {
				t.Errorf("the dropped-entry line was logged at WARN %d times, want 1 (records %v); at DEBUG it is out of the log at tocsin's default LOG_LEVEL, so the operator never learns which proxy stopped being trusted", got, rec.Records())
			}
			if !rec.AttrContains("settings.trusted_proxies.dropped", "positions", tt.wantDropped) {
				t.Errorf("warning %v never names the dropped entry's %q; the startup line reports only a COUNT, so this warning is the only place an operator learns WHICH proxy is not trusted", rec.Records(), tt.wantDropped)
			}
			if rec.Contains("not-an-ip") || rec.Contains("also-bad") {
				t.Errorf("records %v quote a dropped entry: a miswired TRUSTED_PROXIES entry can hold a credential, so the warning names its position only", rec.Records())
			}
		})
	}
}

func TestLoadRejectsBlankBeatTokenFileVar(t *testing.T) {
	setValidLoadEnv(t)
	t.Setenv("TOCSIN_BEAT_TOKENS", "api:"+"env-fallback-token")
	t.Setenv("TOCSIN_BEAT_TOKENS_FILE", "")

	_, err := Load(t.Context(), "")
	if err == nil {
		t.Fatal("Load() with a present-but-empty TOCSIN_BEAT_TOKENS_FILE = nil, want error; falling back would arm /api/beats/{id}/ping with the plain TOCSIN_BEAT_TOKENS, a credential the operator did not choose")
	}
	if !strings.Contains(err.Error(), "TOCSIN_BEAT_TOKENS_FILE is set but names no path") ||
		!strings.Contains(err.Error(), "Unset TOCSIN_BEAT_TOKENS_FILE to configure TOCSIN_BEAT_TOKENS directly, or point it at a secret file") {
		t.Errorf("error = %q, want the blank-path diagnosis and its remedy: unset TOCSIN_BEAT_TOKENS_FILE or point it at a file, never unset the working TOCSIN_BEAT_TOKENS", err)
	}
	if !errors.Is(err, envx.ErrBlankSecretFilePath) || errors.Is(err, envx.ErrBlankSecret) {
		t.Errorf("error = %q, want envx.ErrBlankSecretFilePath and not envx.ErrBlankSecret: no file was read", err)
	}
	if strings.Contains(err.Error(), "env-fallback-token") {
		t.Errorf("error leaks the fallback token value: %v", err)
	}
}

// TestLoadSortsBeatTokensEdgeRunesByEnvxsBlankRule pins where each edge rune
// of envx's blank rule lands, on both channels. A value of only a zero-width
// space or a Hangul filler is blank, so the start stops with
// envx.ErrBlankSecret under the channel's diagnosis. A value of only U+0600 or
// U+FFF9 is not blank, so tocsin starts, drops line 1 and keeps no token.
func TestLoadSortsBeatTokensEdgeRunesByEnvxsBlankRule(t *testing.T) {
	tests := []struct {
		name     string
		value    string
		fromFile bool
		blank    bool
	}{
		{name: "plain zero-width space", value: "\u200b", blank: true},
		{name: "plain Hangul filler", value: "\u3164", blank: true},
		{name: "plain Arabic number sign", value: "\u0600"},
		{name: "plain annotation anchor", value: "\ufff9"},
		{name: "file zero-width space", value: "\u200b", fromFile: true, blank: true},
		{name: "file Hangul filler", value: "\u3164", fromFile: true, blank: true},
		{name: "file Arabic number sign", value: "\u0600", fromFile: true},
		{name: "file annotation anchor", value: "\ufff9", fromFile: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setValidLoadEnv(t)
			unsetEnv(t, "TOCSIN_BEAT_TOKENS")
			unsetEnv(t, "TOCSIN_BEAT_TOKENS_FILE")
			if tt.fromFile {
				path := filepath.Join(t.TempDir(), "beat_tokens")
				if err := os.WriteFile(path, []byte(tt.value+"\n"), 0o600); err != nil {
					t.Fatal(err)
				}
				t.Setenv("TOCSIN_BEAT_TOKENS_FILE", path)
			} else {
				t.Setenv("TOCSIN_BEAT_TOKENS", tt.value)
			}
			rec := capture.Default(t)

			cfg, err := Load(t.Context(), "")
			if !tt.blank {
				if err != nil {
					t.Fatalf("Load() = %v, want nil: envx passes this value, so tocsin drops its line instead of refusing the start", err)
				}
				if cfg.BeatTokens.Set.Len() != 0 {
					t.Errorf("Load() kept %s, want none", tokenSummary(cfg))
				}
				assertBeatTokenLinesDropped(t, rec, "[1]", 1)
				if got := rec.CountLevel(slog.LevelWarn, "settings.beat_tokens.empty"); got != 1 {
					t.Errorf("kept-no-token warnings at WARN = %d, want 1: it states that every ping is refused: %v", got, rec.Records())
				}
				return
			}
			if err == nil {
				t.Fatal("Load() = nil, want a startup refusal: envx reports this value blank")
			}
			if !errors.Is(err, envx.ErrBlankSecret) || errors.Is(err, errBeatTokensRequired) {
				t.Errorf("Load() error = %q, want envx.ErrBlankSecret and not the is-required diagnosis", err)
			}
			if got := errors.Is(err, errBeatTokensBlank); got == tt.fromFile {
				t.Errorf("errors.Is(err, errBeatTokensBlank) = %v for %q, want it exactly for the plain variable", got, err)
			}
			want := "TOCSIN_BEAT_TOKENS is blank."
			if tt.fromFile {
				want = "TOCSIN_BEAT_TOKENS_FILE points to a blank secret file"
			}
			if !strings.HasPrefix(err.Error(), want) {
				t.Errorf("Load() error = %q, want it to start with %q", err, want)
			}
		})
	}
}

// TestLoadDropsAPaddedPlainBeatToken pins that a TOCSIN_BEAT_TOKENS token with edge
// whitespace is dropped rather than trimmed: the space is outside token68, and
// trimming " unit-test-beat-token" to "unit-test-beat-token" would arm the gate
// for a value the operator never set.
func TestLoadDropsAPaddedPlainBeatToken(t *testing.T) {
	tests := map[string]string{
		"leading space":  " unit-test-beat-token",
		"trailing space": "unit-test-beat-token ",
		"both edges":     "  unit-test-beat-token  ",
		"leading tab":    "\tunit-test-beat-token",
	}
	for name, token := range tests {
		t.Run(name, func(t *testing.T) {
			setValidLoadEnv(t)
			t.Setenv("TOCSIN_BEAT_TOKENS", "api:"+token)
			unsetEnv(t, "TOCSIN_BEAT_TOKENS_FILE")
			rec := capture.Default(t)

			cfg, err := Load(t.Context(), "")
			if err != nil {
				t.Fatalf("Load() with TOCSIN_BEAT_TOKENS=%q = %v, want nil: a bad line is dropped, never a start refusal", token, err)
			}
			if cfg.BeatTokens.Set.Len() != 0 {
				t.Errorf("Load() kept %s, want none: neither the padded token nor a trimmed copy may match", tokenSummary(cfg))
			}
			assertBeatTokenLinesDropped(t, rec, "[1]", 1, "unit-test-beat-token")
			if !rec.HasAttr("settings.beat_tokens.dropped", "source", string(envx.SecretSourceEnv)) {
				t.Errorf("the drop warning does not name the plain channel: %v", rec.Records())
			}
		})
	}
}

// TestLoadDropsAPaddedFileBorneBeatToken pins the _FILE half of the padded
// token drop: envx returns a file's content as written apart from one trailing
// line ending, so padded bytes reach the token68 check and both channels drop the
// same value, never a trimmed copy. The trailing-newline cases prove that line
// ending does not rescue a padded value: `printf '%s\n'` passes, `printf '%s
// \n'` does not.
func TestLoadDropsAPaddedFileBorneBeatToken(t *testing.T) {
	tests := map[string]string{
		"leading space":               " unit-test-beat-token",
		"trailing space":              "unit-test-beat-token ",
		"trailing space then newline": "unit-test-beat-token \n",
		"leading tab then newline":    "\tunit-test-beat-token\n",
	}
	for name, content := range tests {
		t.Run(name, func(t *testing.T) {
			tokenFile := filepath.Join(t.TempDir(), "beat-token")
			if err := os.WriteFile(tokenFile, []byte("api:"+content), 0o600); err != nil {
				t.Fatal(err)
			}
			setValidLoadEnv(t)
			unsetEnv(t, "TOCSIN_BEAT_TOKENS")
			t.Setenv("TOCSIN_BEAT_TOKENS_FILE", tokenFile)
			rec := capture.Default(t)

			cfg, err := Load(t.Context(), "")
			if err != nil {
				t.Fatalf("Load() with a TOCSIN_BEAT_TOKENS_FILE holding %q = %v, want nil: a bad line is dropped, never a start refusal", content, err)
			}
			if cfg.BeatTokens.Set.Len() != 0 {
				t.Errorf("Load() kept %s, want none: the padding is part of the configured credential, so a trimmed copy would answer a value the operator never set", tokenSummary(cfg))
			}
			assertBeatTokenLinesDropped(t, rec, "[1]", 1, "unit-test-beat-token")
			if !rec.HasAttr("settings.beat_tokens.dropped", "source", string(envx.SecretSourceFile)) {
				t.Errorf("the drop warning does not name the file channel: %v", rec.Records())
			}
		})
	}
}

// TestLoadDropsABeatTokenNoSenderCanPresentAsRead pins that a token outside
// token68, which textsafe.BearerCredential, the ping's reader, never presents,
// is dropped at its line, never kept: armed with it, every ping on that line
// would 401, and a beat only that line covers goes missing. Every fixture
// clears the length floor, so the character rule is what drops it.
func TestLoadDropsABeatTokenNoSenderCanPresentAsRead(t *testing.T) {
	tests := map[string]string{
		"interior carriage":        "unit-test\rbeat-token",
		"delete byte":              "unit-test\x7fbeat-token",
		"vertical tab interior":    "unit-test\vbeat-token",
		"leading control byte":     "\x01unit-test-beat-token",
		"trailing delete byte":     "unit-test-beat-token\x7f",
		"trailing carriage return": "unit-test-beat-token\r",
		"a control byte in spaces": "\u00a0\x01\u00a0unit-test-beat",
		// HTTP carries these bytes, but they are outside token68.
		"interior space":      "unit-test beat-token",
		"interior tab":        "unit-test\tbeat-token",
		"only NBSPs":          "\u00a0\u00a0\u00a0\u00a0\u00a0\u00a0\u00a0\u00a0",
		"zero-width space":    "unit-test\u200bbeat-token",
		"bidi override":       "unit-test\u202ebeat-token",
		"leading byte order":  "\ufeffunit-test-beat-token",
		"invalid UTF-8 byte":  "unit-test\xffbeat-token",
		"C1 control in UTF-8": "unit-test\u0085beat-token",
	}
	for name, token := range tests {
		t.Run(name, func(t *testing.T) {
			setValidLoadEnv(t)
			t.Setenv("TOCSIN_BEAT_TOKENS", "api:"+token)
			unsetEnv(t, "TOCSIN_BEAT_TOKENS_FILE")
			rec := capture.Default(t)

			cfg, err := Load(t.Context(), "")
			if err != nil {
				t.Fatalf("Load() with TOCSIN_BEAT_TOKENS=%q = %v, want nil: a bad line is dropped, never a start refusal", token, err)
			}
			if hasToken(cfg, token) {
				t.Errorf("Load() kept %q, a token no sender can present as the operator reads it", token)
			}
			assertBeatTokenLinesDropped(t, rec, "[1]", 1, token)
		})
	}
}

// TestLoadStartsPastDroppedBeatTokenLines pins the credential-list rule: a bad
// line is dropped and its line number logged once, never a byte of it, tocsin
// starts on the rest, a beat left with no token is named, a value whose every
// line is dropped says that tocsin refuses every ping, and a value of many junk
// lines logs the first four numbers and the full count in one record.
func TestLoadStartsPastDroppedBeatTokenLines(t *testing.T) {
	t.Run("some lines dropped", func(t *testing.T) {
		setValidLoadEnv(t)
		t.Setenv("BEATS", "api:20m,backup:20m")
		t.Setenv("TOCSIN_BEAT_TOKENS", "api:"+validBeatToken+"\n\nbackup:shorty\nno-colon-line")
		unsetEnv(t, "TOCSIN_BEAT_TOKENS_FILE")
		rec := capture.Default(t)

		cfg, err := Load(t.Context(), "")
		if err != nil {
			t.Fatalf("Load() = %v, want nil: a bad line is dropped, never a start refusal", err)
		}
		if !hasToken(cfg, validBeatToken) {
			t.Error("the valid line was not kept")
		}
		assertBeatTokenLinesDropped(t, rec, "[3 4]", 2, "shorty", "no-colon-line", validBeatToken)
		if !rec.HasAttr("settings.beat_tokens.missing", "beats", "backup") {
			t.Errorf("no warning names the uncovered beat backup: %v", rec.Records())
		}
		if rec.Contains("settings.beat_tokens.empty") {
			t.Error("the kept-no-token warning fired while a token was kept")
		}
	})
	t.Run("every line dropped", func(t *testing.T) {
		setValidLoadEnv(t)
		t.Setenv("TOCSIN_BEAT_TOKENS", "api:shorty\nnope")
		unsetEnv(t, "TOCSIN_BEAT_TOKENS_FILE")
		rec := capture.Default(t)

		cfg, err := Load(t.Context(), "")
		if err != nil {
			t.Fatalf("Load() = %v, want nil", err)
		}
		if cfg.BeatTokens.Set.Len() != 0 {
			t.Errorf("kept %s, want none", tokenSummary(cfg))
		}
		assertBeatTokenLinesDropped(t, rec, "[1 2]", 2, "shorty", "nope")
		if rec.CountLevel(slog.LevelWarn, "settings.beat_tokens.empty") != 1 {
			t.Errorf("want one warning that tocsin refuses every ping: %v", rec.Records())
		}
	})
	t.Run("many lines dropped", func(t *testing.T) {
		setValidLoadEnv(t)
		var raw strings.Builder
		raw.WriteString("api:" + validBeatToken)
		for range 1000 {
			raw.WriteString("\njunk-line")
		}
		t.Setenv("TOCSIN_BEAT_TOKENS", raw.String())
		unsetEnv(t, "TOCSIN_BEAT_TOKENS_FILE")
		rec := capture.Default(t)

		if _, err := Load(t.Context(), ""); err != nil {
			t.Fatalf("Load() = %v, want nil", err)
		}
		assertBeatTokenLinesDropped(t, rec, "[2 3 4 5]", 1000, "junk-line", validBeatToken)
	})
}

// assertBeatTokenLinesDropped asserts exactly one TOCSIN_BEAT_TOKENS lines-dropped
// WARN and checks that record alone: its setting, lines as slog renders an
// []int, dropped_count and the parts of its detail. It also asserts that no
// record holds any of secrets.
func assertBeatTokenLinesDropped(t *testing.T, rec *capture.Recorder, lines string, count int, secrets ...string) {
	t.Helper()
	var drops []slog.Record
	for _, r := range rec.Records() {
		if r.Level == slog.LevelWarn && r.Message == "settings.beat_tokens.dropped" {
			drops = append(drops, r)
		}
	}
	if len(drops) != 1 {
		t.Fatalf("settings.beat_tokens.dropped warnings = %d, want 1: %v", len(drops), rec.Records())
	}
	attrs := make(map[string]string)
	drops[0].Attrs(func(a slog.Attr) bool {
		attrs[a.Key] = a.Value.String()
		return true
	})
	for key, want := range map[string]string{"setting": "TOCSIN_BEAT_TOKENS", "lines": lines, "dropped_count": strconv.Itoa(count)} {
		if attrs[key] != want {
			t.Errorf("the drop warning's %s = %q, want %q: %v", key, attrs[key], want, attrs)
		}
	}
	for _, part := range []string{
		"A dropped line grants none of the beats it names.",
		"A token is one or more ASCII letters, digits or - . _ ~ + / followed by any number of = signs.",
		"It is 16 to 512 characters long, its = signs included.",
		"The configuration guide lists every drop rule",
	} {
		if !strings.Contains(attrs["detail"], part) {
			t.Errorf("the drop warning omits %q: %q", part, attrs["detail"])
		}
	}
	for _, secret := range secrets {
		if rec.Contains(secret) || rec.AttrContains("", "", secret) {
			t.Errorf("a record holds %q from TOCSIN_BEAT_TOKENS: %v", secret, rec.Records())
		}
	}
}

// TestKeptBeatTokenAgreesWithTheReaderForEveryASCIIByte sweeps every ASCII
// byte in the interior of a token against the wire read by
// textsafe.BearerCredential, the ping's reader, the only oracle for it. Both
// directions of a divergence are silent: a byte wrongly KEPT arms a
// gate no sender can present (every ping 401s and every beat goes falsely
// missing one deadline later), and a byte wrongly DROPPED refuses a working
// sender. LF is skipped: it ends the line.
func TestKeptBeatTokenAgreesWithTheReaderForEveryASCIIByte(t *testing.T) {
	srv := authEchoServer(t)
	for b := range 0x80 {
		if b == '\n' {
			continue
		}
		token := "unit-test" + string([]byte{byte(b)}) + "beat-token"
		presented, doErr := presentedOverTheWire(t, srv, token)
		readable := doErr == nil && presented == token
		tokens := mustBeatTokens(t, "api:"+token)
		if _, match := tokens.Set.Match(presented); readable && tokens.Set.Len() == 1 && !match {
			t.Errorf("interior byte 0x%02x: the kept token does not match the credential the reader presents", b)
		}
		if kept := tokens.Set.Len() == 1; kept != readable {
			t.Errorf("interior byte 0x%02x: parseBeatTokens keeps = %v, but the reader presents it verbatim = %v (err=%v presented=%q); the two must agree or tocsin either arms an unpresentable token or drops a working one", b, kept, readable, doErr, presented)
		}
	}
}

// TestLoadAcceptsABeatTokenAtTheLengthFloor pins the inclusive floor with the
// guide's 16 characters as a literal, = padding included, so an off-by-one, a
// changed minTokenLength or a count that skips the padding fails here.
func TestLoadAcceptsABeatTokenAtTheLengthFloor(t *testing.T) {
	token := strings.Repeat("x", 14) + "=="
	setValidLoadEnv(t)
	t.Setenv("TOCSIN_BEAT_TOKENS", "api:"+token)
	unsetEnv(t, "TOCSIN_BEAT_TOKENS_FILE")

	cfg, err := Load(t.Context(), "")
	if err != nil {
		t.Fatalf("Load() with a %d-byte TOCSIN_BEAT_TOKENS = %v, want accepted: the floor is inclusive", len(token), err)
	}
	if !hasToken(cfg, token) {
		t.Errorf("BeatToken = %q, want the configured %d-byte token", tokenSummary(cfg), len(token))
	}
}

func TestLoadFallsBackToTheHostnameWhenNodeNameIsUnset(t *testing.T) {
	host, err := os.Hostname()
	if err != nil || host == "" {
		t.Skipf("cannot determine the hostname: %v", err)
	}
	setValidLoadEnv(t)
	// ABSENT, not present-but-empty: an unset NODE_NAME is what a deployment
	// that accepts the hostname default ships. For NODE_NAME the two states are
	// indistinguishable to the code (os.Getenv returns "" for both) and both
	// silently fall back to the hostname; unsetting here documents the shipped
	// shape rather than a behavioral difference.
	unsetEnv(t, "NODE_NAME")

	cfg, err := Load(t.Context(), "")
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	if cfg.Node != host {
		t.Errorf("Node = %q, want the hostname %q; the node name prefixes every Discord notice, so a fallback that reports a constant makes a three-observer set unattributable", cfg.Node, host)
	}
}

// TestHostnameNodeFallsBackWhenTheOSCannotAnswer drives the two branches the
// osHostname seam exists to reach: neither is reachable through the
// environment, and both decide the name that prefixes every Discord notice, so
// a regression that returned "" or dropped the warning would leave a
// three-observer set unattributable with nothing failing.
func TestHostnameNodeFallsBackWhenTheOSCannotAnswer(t *testing.T) {
	// Serial (no t.Parallel): the osHostname seam and capture.Default are both
	// process-global.
	tests := map[string]struct {
		host string
		err  error
		warn string
	}{
		"hostname error": {err: os.ErrPermission, warn: "The host name cannot be read"},
		"blank hostname": {host: "   ", warn: "The host name is blank"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			orig := osHostname
			t.Cleanup(func() { osHostname = orig })
			osHostname = func() (string, error) { return tt.host, tt.err }

			rec := capture.Default(t)

			if got := hostnameNode(); got != "unknown" {
				t.Errorf("hostnameNode() = %q, want \"unknown\": every notice is prefixed with this name, so an empty one names no observer at all", got)
			}
			if !rec.AttrContains("settings.node_name.unknown", "detail", tt.warn) {
				t.Errorf("hostnameNode() did not warn %q; the warning is the only signal that the notices name a fallback rather than this host: %v", tt.warn, rec.Messages())
			}
		})
	}
}

// TestLoadReadsTheOpsListenAddr pins OPS_LISTEN_ADDR's trim, its default for a
// value the trim empties, and that Load carries it into Config.
func TestLoadReadsTheOpsListenAddr(t *testing.T) {
	cases := map[string]struct{ raw, want string }{
		"set":               {"127.0.0.1:19191", "127.0.0.1:19191"},
		"padded":            {"  0.0.0.0:19191\u200b", "0.0.0.0:19191"},
		"blank":             {"", defaultOpsListenAddr},
		"format runes only": {"\u200b\ufeff", defaultOpsListenAddr},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			setValidLoadEnv(t)
			t.Setenv("OPS_LISTEN_ADDR", tc.raw)
			cfg, err := Load(t.Context(), "")
			if err != nil {
				t.Fatalf("Load() error: %v", err)
			}
			if cfg.OpsListenAddr != tc.want {
				t.Errorf("OpsListenAddr = %q, want %q", cfg.OpsListenAddr, tc.want)
			}
			if got := OpsListenAddr(); got != tc.want {
				t.Errorf("OpsListenAddr() = %q, want %q: the health probe and Load must read one value", got, tc.want)
			}
		})
	}
}

// TestLoadRefusesTheOpsListenerOnThePingPort pins that /healthz and /metrics
// never share LISTEN_ADDR's port: ports compare as the
// numbers net.Listen resolves, and the refusal names both settings.
func TestLoadRefusesTheOpsListenerOnThePingPort(t *testing.T) {
	refused := map[string]struct{ listen, ops string }{
		"the same address":                    {":9300", ":9300"},
		"the same port on another host":       {"127.0.0.1:9300", "0.0.0.0:9300"},
		"a leading zero":                      {":9300", ":09300"},
		"a v3 LISTEN_ADDR on the new default": {":29331", ""},
	}
	for name, tc := range refused {
		t.Run(name, func(t *testing.T) {
			setValidLoadEnv(t)
			t.Setenv("LISTEN_ADDR", tc.listen)
			t.Setenv("OPS_LISTEN_ADDR", tc.ops)
			_, err := Load(t.Context(), "")
			if err == nil {
				t.Fatal("Load() accepted an OPS_LISTEN_ADDR on LISTEN_ADDR's port, so /metrics would be served wherever pings are")
			}
			for _, want := range []string{"OPS_LISTEN_ADDR", "LISTEN_ADDR"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not name %s", err, want)
				}
			}
		})
	}
	accepted := map[string]struct{ listen, ops string }{
		"two ports":           {":9300", ":9301"},
		"two ephemeral ports": {"127.0.0.1:0", "127.0.0.1:0"},
		"a port that does not resolve, refused by the bind instead": {":9300", ":nosuchservice"},
	}
	for name, tc := range accepted {
		t.Run(name, func(t *testing.T) {
			setValidLoadEnv(t)
			t.Setenv("LISTEN_ADDR", tc.listen)
			t.Setenv("OPS_LISTEN_ADDR", tc.ops)
			if _, err := Load(t.Context(), ""); err != nil {
				t.Errorf("Load() = %v, want nil", err)
			}
		})
	}
}

func TestLoadTrimsPaddedListenAddr(t *testing.T) {
	setValidLoadEnv(t)
	t.Setenv("LISTEN_ADDR", "  0.0.0.0:9999  ")

	cfg, err := Load(t.Context(), "")
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	if cfg.ListenAddr != "0.0.0.0:9999" {
		t.Errorf("ListenAddr = %q, want the trimmed address: net.Listen resolves a padded address as a hostname lookup, so the container crash-loops with the padding invisible in the log line", cfg.ListenAddr)
	}
}

// TestLoadTrimsFormatRunePadding pins the part of LISTEN_ADDR's trim that
// strings.TrimSpace does not do: a zero-width space, a soft hyphen and a BOM are
// format runes, not White_Space. Unpinned, a padded LISTEN_ADDR crash-loops on a
// bind error whose cause the log line cannot show.
func TestLoadTrimsFormatRunePadding(t *testing.T) {
	// Serial (no t.Parallel): t.Setenv.
	const (
		zeroWidthSpace = "\u200b"
		softHyphen     = "\u00ad"
		byteOrderMark  = "\ufeff"
	)

	t.Run("a LISTEN_ADDR padded with format runes is trimmed", func(t *testing.T) {
		setValidLoadEnv(t)
		t.Setenv("LISTEN_ADDR", zeroWidthSpace+"0.0.0.0:9999"+softHyphen)

		cfg, err := Load(t.Context(), "")
		if err != nil {
			t.Fatalf("Load() error: %v", err)
		}
		if cfg.ListenAddr != "0.0.0.0:9999" {
			t.Errorf("ListenAddr = %q, want the trimmed address: net.Listen resolves a value carrying these runes as a hostname lookup and fails, and the padding is invisible in the resulting crash-loop log line", cfg.ListenAddr)
		}
	})

	t.Run("a LISTEN_ADDR of format runes only falls back to the default", func(t *testing.T) {
		setValidLoadEnv(t)
		t.Setenv("LISTEN_ADDR", zeroWidthSpace+byteOrderMark)

		cfg, err := Load(t.Context(), "")
		if err != nil {
			t.Fatalf("Load() error: %v", err)
		}
		if cfg.ListenAddr != defaultListenAddr {
			t.Errorf("ListenAddr = %q, want the default %q: a value the trim empties reaches the documented blank path, not a bind failure", cfg.ListenAddr, defaultListenAddr)
		}
	})
}

// TestConfigLogValueNeverRendersASecret pins the redaction seam that lets a
// call site log a whole Config: the services are reported by name and the tokens by
// source, never by value. The receiver is a value, not a pointer, because
// Load returns Config by value and that is what a slog call would receive.
func TestConfigLogValueNeverRendersASecret(t *testing.T) {
	t.Parallel()

	const (
		secretHook  = "https://discord.example/api/webhooks/1/leak-me-if-you-can"
		secretToken = "leak-me-if-you-can-token"
	)
	cfg := Config{
		Services:         []Service{{Values: webhook.Values{"address": masked.NewSecret(secretHook)}}},
		Node:             "node-a",
		ListenAddr:       ":29330",
		BeatTokens:       mustBeatTokens(t, "api:"+secretToken),
		BeatTokensSource: envx.SecretSourceFile,
		Beats:            []Beat{{ID: "api", Deadline: time.Hour}},
		LogLevel:         slog.LevelInfo,
	}

	got := map[string]string{}
	for _, attr := range cfg.LogValue().Group() {
		got[attr.Key] = attr.Value.String()
	}
	for key, value := range got {
		if strings.Contains(value, secretHook) || strings.Contains(value, secretToken) {
			t.Errorf("LogValue attr %s = %q carries a secret verbatim: logging a Config would publish the Discord credential and the /api/beats/{id}/ping gate into the log store", key, value)
		}
	}
	if got["beat_tokens"] != string(envx.SecretSourceFile) {
		t.Errorf("beat_tokens = %q, want %q: the attr reports the channel that supplied the tokens, never a token", got["beat_tokens"], envx.SecretSourceFile)
	}
	if _, reported := got["beat_auth"]; reported {
		t.Errorf("LogValue renders beat_auth = %q; the token is required, so a presence attr can only ever say \"required\" and reports no state — its CHANNEL is the state, and beat_tokens publishes that", got["beat_auth"])
	}
}

// TestConfigLogValueReportsEachCredentialSource pins the token's source attr
// against Load. It reports state: the _FILE channel keeps a credential out of the
// environment and `docker inspect`, the plain variable does not, and for a
// plain-only deployment this line is the whole signal. A rendering keyed off
// presence instead of source fails only here.
func TestConfigLogValueReportsEachCredentialSource(t *testing.T) {
	// Serial (no t.Parallel): t.Setenv.
	const (
		token = "source-probe-beat-token"
	)

	for name, tc := range map[string]struct {
		key   string
		value string
		file  bool
		attr  string
		field func(Config) string
		want  envx.SecretSource
	}{
		"the plain token variable leaves the token in the environment": {
			key: "TOCSIN_BEAT_TOKENS", value: "api:" + token, attr: "beat_tokens",
			field: func(cfg Config) string { return tokenLine(cfg, token) }, want: envx.SecretSourceEnv,
		},
		"the token _FILE companion keeps it out of the environment": {
			key: "TOCSIN_BEAT_TOKENS", value: "api:" + token, file: true, attr: "beat_tokens",
			field: func(cfg Config) string { return tokenLine(cfg, token) }, want: envx.SecretSourceFile,
		},
	} {
		t.Run(name, func(t *testing.T) {
			setValidLoadEnv(t)
			if tc.file {
				path := filepath.Join(t.TempDir(), "secret")
				if err := os.WriteFile(path, []byte(tc.value+"\n"), 0o600); err != nil {
					t.Fatalf("writing the secret file: %v", err)
				}
				unsetEnv(t, tc.key)
				t.Setenv(tc.key+"_FILE", path)
			} else {
				t.Setenv(tc.key, tc.value)
				unsetEnv(t, tc.key+"_FILE")
			}

			cfg, err := Load(t.Context(), "")
			if err != nil {
				t.Fatalf("Load() error: %v", err)
			}
			if got := tc.field(cfg); got != tc.value {
				t.Fatalf("%s = %q, want %q", tc.key, got, tc.value)
			}
			var rendered string
			for _, attr := range cfg.LogValue().Group() {
				if attr.Key == tc.attr {
					rendered = attr.Value.String()
				}
			}
			if rendered != string(tc.want) {
				t.Errorf("startup line reports %s = %q, want %q: Load must carry the channel through, or LogValue has nothing to report", tc.attr, rendered, tc.want)
			}
			if strings.Contains(rendered, tc.value) {
				t.Errorf("startup line reports %s = %q, which carries the credential itself", tc.attr, rendered)
			}
		})
	}
}

// TestConfigLogValueReportsEveryNonSecretField pins the accuracy half of
// LogValue's contract; TestConfigLogValueNeverRendersASecret
// pins the hygiene half. LogValue exists so a call site can hand a whole
// Config to slog, and those attrs are then the entire rendering of a
// configuration that is env-only, with no reload and no readback endpoint.
// Every value below differs from any plausible default and from every sibling
// field, so an attr rewired to a literal or to the wrong field fails here
// instead of publishing a line that contradicts the configuration running.
func TestConfigLogValueReportsEveryNonSecretField(t *testing.T) {
	t.Parallel()

	cfg := Config{
		// A dropped entry beside two good ones, so allowed_hosts counts what the
		// listeners keep.
		AllowedHosts: []string{"tocsin.internal", "10.0.0.5", "http://x/y"},
		// Two, since one cannot be told apart from a boolean.
		trustedEntries:   2,
		Services:         []Service{{Template: webhook.Template{ID: "discord"}}, {Template: webhook.Template{ID: "ntfy"}}},
		Node:             "observer-1",
		ListenAddr:       "127.0.0.1:19190",
		OpsListenAddr:    "127.0.0.1:19191",
		BeatTokens:       mustBeatTokens(t, "api:unit-test-beat-token"),
		BeatTokensSource: envx.SecretSourceEnv,
		Beats: []Beat{
			{ID: "watchdog-mimir", Deadline: 20 * time.Minute},
			{ID: "watchdog-loki", Deadline: 26 * time.Hour},
		},
		MissingRepeat: 6 * time.Hour,
		LogLevel:      slog.LevelDebug,
	}

	got := map[string]string{}
	for _, attr := range cfg.LogValue().Group() {
		got[attr.Key] = attr.Value.String()
	}

	want := map[string]string{
		"beats":    "2",
		"node":     "observer-1",
		"services": "discord,ntfy",
		// The rendered WORD: the attr's whole job is to name a channel legibly.
		"beat_tokens":        "env",
		"beat_token_entries": "1",
		"allowed_hosts":      "allowlist(2)",
		// A COUNT, for the reason allowed_hosts publishes one: a misspelled
		// TRUSTED_PROXIES is indistinguishable from an unset one, so the number
		// of ranges actually held is the state an operator checks this line for.
		"trusted_proxies": "2",
		"missing_repeat":  "6h0m0s",
		"log_level":       "DEBUG",
	}
	if len(got) != len(want) {
		t.Errorf("LogValue() rendered %d attrs %v, want exactly %d: an added attr has to be reviewed for secret content, and a dropped one silently removes a field from the only rendering of an env-only configuration", len(got), got, len(want))
	}
	for key, wantValue := range want {
		if got[key] != wantValue {
			t.Errorf("LogValue attr %s = %q, want %q", key, got[key], wantValue)
		}
	}
}

// TestLoadDoesNotLeakACredentialPastedIntoASecretFileVariable pins that a
// credential pasted into either _FILE variable, the convention's most common
// misconfiguration, never reaches the startup error or the log, which the log
// store keeps after rotation. Each sensitive component carries its own marker,
// so printing any part of the value fails.
func TestLoadDoesNotLeakACredentialPastedIntoASecretFileVariable(t *testing.T) {
	tests := map[string]struct {
		key     string
		value   string
		markers []string
	}{
		"webhook url pasted into the file variable": {
			key:     "NOTIFY_DISCORD_ADDRESS",
			value:   "https://tocsinhostmarker.example/api/webhooks/1/tocsintokenmarker",
			markers: []string{"tocsinhostmarker", "tocsintokenmarker"},
		},
		// A relative name is opened against the working directory, so the
		// test runs in an empty one where no file can decide the outcome.
		"bearer token pasted into the file variable": {
			key:     "TOCSIN_BEAT_TOKENS",
			value:   "tocsinbearermarker-value",
			markers: []string{"tocsinbearermarker"},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Chdir(t.TempDir())
			setValidLoadEnv(t)
			t.Setenv(tt.key+"_FILE", tt.value)
			rec := capture.Default(t)

			_, err := Load(t.Context(), "")
			if err == nil {
				t.Fatalf("Load() with %s_FILE holding the credential itself = nil, want error: the file channel must fail closed", tt.key)
			}
			if named := tt.key + "_FILE"; !strings.Contains(err.Error(), named) && !rec.AttrContains("notify.service.left_out", "reason", named) {
				t.Errorf("error = %q, log = %v, want %s named so the operator knows which variable is broken", err, rec.Messages(), named)
			}
			for _, marker := range tt.markers {
				if strings.Contains(err.Error(), marker) {
					t.Errorf("error = %q contains %q from the pasted credential; startup errors outlive the secret in the log store", err, marker)
				}
				if rec.Contains(marker) || rec.AttrContains("", "", marker) {
					t.Errorf("log output %v contains %q from the pasted credential", rec.Messages(), marker)
				}
			}
		})
	}
}

// TestLoadWarnsOnlyWhenLogLevelIsUnparseable pins the only signal that a
// mistyped LOG_LEVEL was ignored: slogx.ParseLevel reports !ok only for a
// non-empty unparseable value, and this WARN separates "asked for debug, got
// debug" from a typo running silently at info. The table pins the level and the
// warning together, so losing the warning on a typo or adding one on a valid
// level both fail.
func TestLoadWarnsOnlyWhenLogLevelIsUnparseable(t *testing.T) {
	// Serial (no t.Parallel): capture.Default swaps the process-global slog
	// default, and t.Setenv forbids parallel tests anyway.
	tests := map[string]struct {
		raw      string
		unset    bool
		want     string
		wantWarn bool
	}{
		"unparseable value warns":           {raw: "chatty", want: "INFO", wantWarn: true},
		"a pasted credential is not logged": {raw: "loglevelmarker-0123456789abcdef", want: "INFO", wantWarn: true},
		"present but blank does not warn":   {raw: "", want: "INFO", wantWarn: false},
		"unset does not warn":               {unset: true, want: "INFO", wantWarn: false},
		"valid value does not warn":         {raw: "debug", want: "DEBUG", wantWarn: false},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			setValidLoadEnv(t)
			if tt.unset {
				unsetEnv(t, "LOG_LEVEL")
			} else {
				t.Setenv("LOG_LEVEL", tt.raw)
			}

			rec := capture.Default(t)

			cfg, err := Load(t.Context(), "")
			if err != nil {
				t.Fatalf("Load() error: %v", err)
			}
			if cfg.LogLevel.String() != tt.want {
				t.Errorf("LogLevel = %v, want %v", cfg.LogLevel, tt.want)
			}
			wantCount := 0
			if tt.wantWarn {
				wantCount = 1
			}
			gotAny := rec.Count("settings.value.refused")
			gotWarn := rec.CountLevel(slog.LevelWarn, "settings.value.refused")
			if gotAny != wantCount || gotWarn != wantCount {
				t.Errorf("LOG_LEVEL=%q: matching records = %d, WARN records = %d, want %d; the warning is the only signal that a typo was ignored, it is invisible below WARN at the default level, and a warning on a valid level trains the operator to ignore it: %v", tt.raw, gotAny, gotWarn, wantCount, rec.Records())
			}
			if tt.raw != "" && (rec.Contains(tt.raw) || rec.AttrContains("", "", tt.raw)) {
				t.Errorf("LOG_LEVEL=%q: a record carries the configured value, which may be a credential set in the wrong variable: %v", tt.raw, rec.Records())
			}
		})
	}
}

// TestLogFormat pins that a value nobody knows leaves the log in JSON and is
// warned of without being shown.
func TestLogFormat(t *testing.T) {
	for name, tc := range map[string]struct {
		raw    string
		want   slogx.Format
		warned int
	}{
		"blank":                  {raw: "", want: slogx.JSON},
		"json":                   {raw: "json", want: slogx.JSON},
		"text in any case":       {raw: " Text ", want: slogx.Text},
		"a credential is hidden": {raw: "logformatmarker-0123456789abcdef", want: slogx.JSON, warned: 1},
	} {
		t.Run(name, func(t *testing.T) {
			setValidLoadEnv(t)
			t.Setenv("LOG_FORMAT", tc.raw)
			rec := capture.Default(t)
			if _, err := Load(t.Context(), ""); err != nil {
				t.Fatalf("Load() error: %v", err)
			}
			if got, _ := LogFormat(); got != tc.want {
				t.Errorf("LogFormat() = %v, want %v", got, tc.want)
			}
			if got := rec.CountLevel(slog.LevelWarn, "settings.value.refused"); got != tc.warned {
				t.Errorf("%d warnings, want %d: %v", got, tc.warned, rec.Records())
			}
			if tc.warned > 0 && (!rec.HasAttr("settings.value.refused", "setting", "LOG_FORMAT") || rec.AttrContains("", "", tc.raw)) {
				t.Errorf("records = %v, want the setting named and its value hidden", rec.Records())
			}
		})
	}
}

// hasToken reports whether token is one of cfg's beat tokens.
func hasToken(cfg Config, token string) bool {
	_, ok := cfg.BeatTokens.Set.Match(token)
	return ok
}

// tokenSummary renders cfg's token set for a failure message, without a token.
func tokenSummary(cfg Config) string {
	return fmt.Sprintf("%d token(s) covering %v", cfg.BeatTokens.Set.Len(), cfg.BeatTokens.Covers)
}

// tokenLine is the TOCSIN_BEAT_TOKENS line "api:"+token when cfg holds token for api,
// else "".
func tokenLine(cfg Config, token string) string {
	if i, ok := cfg.BeatTokens.Set.Match(token); ok && slices.Contains(cfg.BeatTokens.Covers[i], "api") {
		return "api:" + token
	}
	return ""
}

// mustBeatTokens parses raw against the one beat api, failing the test on an
// error.
func mustBeatTokens(t *testing.T, raw string) BeatTokens {
	t.Helper()
	tokens, _ := parseBeatTokens(raw, []Beat{{ID: "api", Deadline: time.Hour}})
	return tokens
}

// TestLoadReadsTheOutboundProxy pins that Load hands the webhook client the
// proxy the environment names for an https request, and none when it names
// none or excludes the webhook host, so an unset proxy keeps every request
// direct.
func TestLoadReadsTheOutboundProxy(t *testing.T) {
	webhook, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "https://discord.example/hook", nil)
	if err != nil {
		t.Fatalf("building the webhook request: %v", err)
	}
	const proxy = "http://proxy.internal:3128"
	cases := map[string]struct {
		env  map[string]string
		want string
	}{
		"unset":         {want: ""},
		"uppercase":     {env: map[string]string{"HTTPS_PROXY": proxy}, want: proxy},
		"lowercase":     {env: map[string]string{"https_proxy": proxy}, want: proxy},
		"http only":     {env: map[string]string{"HTTP_PROXY": proxy}, want: ""},
		"host excluded": {env: map[string]string{"HTTPS_PROXY": proxy, "NO_PROXY": "discord.example"}, want: ""},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			setValidLoadEnv(t)
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			cfg, err := Load(t.Context(), "")
			if err != nil {
				t.Fatalf("Load() error: %v", err)
			}
			u, err := cfg.Proxy(webhook)
			if err != nil {
				t.Fatalf("Proxy(webhook) error: %v", err)
			}
			got := ""
			if u != nil {
				got = u.String()
			}
			if got != tc.want {
				t.Errorf("Proxy(webhook) = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestLoadRefusesAnInvalidProxyWithoutEchoingIt pins that a proxy setting the
// webhook client cannot use stops startup naming the key, and never the
// value, whose userinfo can carry the proxy's password.
func TestLoadRefusesAnInvalidProxyWithoutEchoingIt(t *testing.T) {
	const password = "proxy-pass-7f3a"
	for _, key := range []string{"HTTPS_PROXY", "http_proxy"} {
		t.Run(key, func(t *testing.T) {
			setValidLoadEnv(t)
			t.Setenv(key, "ftp://tocsin:"+password+"@proxy.internal:3128")
			_, err := Load(t.Context(), "")
			if err == nil {
				t.Fatalf("Load() = nil, want %s refused: an unusable proxy would fail every notice at delivery time instead of at start", key)
			}
			if !strings.Contains(err.Error(), key) {
				t.Errorf("Load() = %q, want the refusal to name %s", err, key)
			}
			if strings.Contains(err.Error(), password) || strings.Contains(err.Error(), "proxy.internal") {
				t.Errorf("Load() = %q, want no part of the proxy value echoed", err)
			}
		})
	}
}
