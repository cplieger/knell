// Package config reads and validates tocsin's environment configuration.
// All environment reads live here; the rest of the app receives the parsed
// Config. Malformed required values fail startup with a clear error rather
// than falling back: a dead-man watcher silently running with the wrong
// beats or no service is worse than one that refuses to start.
package config

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/cplieger/go/core/envx"
	"github.com/cplieger/go/core/slogx"
	"github.com/cplieger/go/httpclient/v2"
	"github.com/cplieger/go/httpserver/v3"
)

// maxBeats caps how many beats one instance will watch, keeping the metric
// label space and the notification fan-out operator-bounded.
const maxBeats = 64

// minDeadline is the smallest accepted beat deadline. Anything shorter turns
// transient sender hiccups into alert spam.
const minDeadline = 30 * time.Second

// minRepeat is the shortest accepted MISSING_REPEAT_INTERVAL. A shorter interval reposts
// one outage faster than anyone acts on it, burying other beats' notices.
const minRepeat = 10 * time.Minute

// minTokenLength is the shortest beat token tocsin keeps: a token is the only
// thing standing between a stranger who can reach the port and a forged ping
// on its beats, so a shorter line is dropped rather than kept with a warning.
const minTokenLength = 16

// maxTokenLength is the largest token the beat token set holds, which
// NewTokenSet bounds: the token travels in a header, so MaxRequestHeaderBytes
// must leave it room or every ping on that token fails 431.
const maxTokenLength = httpserver.MaxTokenBytes

// headerOverheadAllowance is the room MaxRequestHeaderBytes reserves for
// everything that is not the beat token (request line, Host, "Bearer "
// prefix). 8 KiB matches the default per-line ceiling of common front
// proxies (nginx, Apache), as headroom on top of maxTokenLength.
const headerOverheadAllowance = 8 << 10

// MaxRequestHeaderBytes is the request-header cap the composition root
// applies to the HTTP server, derived from the token bound so the two cannot
// drift. net/http's own default is 1 MiB.
const MaxRequestHeaderBytes = maxTokenLength + headerOverheadAllowance

// asciiWhitespace is the cutset that makes a TOCSIN_BEAT_TOKENS line blank and that
// is trimmed from each beat id. A token is never trimmed.
const asciiWhitespace = " \t\r\n\v\f"

// defaultListenAddr is used when LISTEN_ADDR is unset or blank.
const defaultListenAddr = ":29330"

// defaultOpsListenAddr is used when OPS_LISTEN_ADDR is unset or blank.
const defaultOpsListenAddr = ":29331"

// MaxBeatIDLen is the longest beat id beatIDPattern admits; the pattern is
// built from it, so the bound lives in one place. Exported because a notifier
// has to render an id of this length inside a bounded message.
const MaxBeatIDLen = 64

// beatIDPattern is the accepted beat-id grammar: URL-path and metric-label
// safe, human-readable, bounded by MaxBeatIDLen.
var beatIDPattern = regexp.MustCompile(
	fmt.Sprintf(`^[A-Za-z0-9][A-Za-z0-9_-]{0,%d}$`, MaxBeatIDLen-1),
)

// Beat is one watched heartbeat: an id senders ping and the silence deadline
// after which the beat is declared missing.
type Beat struct {
	ID       string
	Deadline time.Duration
}

// Config is the fully parsed runtime configuration.
type Config struct {
	// AllowedHosts are the ALLOWED_HOSTS entries as written, blank ones
	// included, so each listener's log counts a dropped one as the operator does.
	AllowedHosts []string
	// TrustedProxies answers the reverse proxies trusted now, whose
	// X-Forwarded-For names the client. Nil trusts none.
	TrustedProxies func() []netip.Prefix
	// trustedEntries counts the entries TrustedProxies kept: it answers a network
	// in pieces.
	trustedEntries int
	// Services are where the notices go, sorted by name.
	Services []Service
	// LeftOut are the services that are set and cannot work.
	LeftOut []string
	// Ignored names the variables that look like a service's and belong to none.
	Ignored []string
	// Proxy picks the proxy for each notice from http_proxy,
	// https_proxy and no_proxy; it dials direct when none is set.
	Proxy      func(*http.Request) (*url.URL, error)
	Node       string
	ListenAddr string
	// OpsListenAddr serves /healthz, /readyz and /metrics, never on ListenAddr's port.
	OpsListenAddr string
	// BeatTokens holds each beat's token set and what each token covers.
	BeatTokens BeatTokens
	// BeatTokensSource is the channel TOCSIN_BEAT_TOKENS arrived through: worth a log
	// line, since the plain variable sits in `docker inspect` output.
	BeatTokensSource envx.SecretSource
	Beats            []Beat
	// MissingRepeat is how often a delivered missing notice is sent again while
	// its beat stays missing; zero sends one per outage.
	MissingRepeat time.Duration
	LogLevel      slog.Level
}

// LogValue implements slog.LogValuer so a Config can never publish its own
// secrets: the services are reported by name, TOCSIN_BEAT_TOKENS by its
// SOURCE only, and the token set holds digests. The listen addresses are left
// out: this line precedes the bind, which may refuse them, and the
// app.server.started line carries the bound ones. The value receiver is load-bearing: a *Config method set
// would leave the bare Config Load returns outside slog.LogValuer.
func (c Config) LogValue() slog.Value {
	// An empty list is the state that needs publishing: a misspelled variable
	// name is indistinguishable from unset.
	hosts, _ := httpserver.ParseHostSetting("ALLOWED_HOSTS", c.AllowedHosts)
	return slog.GroupValue(
		slog.Int("beats", len(c.Beats)),
		slog.String("node", c.Node),
		slog.String("services", strings.Join(serviceNames(c.Services), ",")),
		slog.String("beat_tokens", string(c.BeatTokensSource)),
		slog.Int("beat_token_entries", c.BeatTokens.Set.Len()),
		slog.String("allowed_hosts", fmt.Sprintf("allowlist(%d)", hosts.Size())),
		slog.Int("trusted_proxies", c.trustedEntries),
		slog.String("missing_repeat", c.MissingRepeat.String()),
		slog.String("log_level", c.LogLevel.String()),
	)
}

func serviceNames(services []Service) []string {
	names := make([]string, len(services))
	for i := range services {
		names[i] = services[i].Template.ID
	}
	return names
}

// Load reads the environment and returns the validated configuration. BEATS,
// TOCSIN_BEAT_TOKENS and the variables of one service at least are required. Its error
// names every setting that is wrong. templates is the folder of the operator's own
// go/webhook templates.
func Load(ctx context.Context, templates string) (Config, error) {
	var (
		cfg Config
		bad faults
		err error
	)
	cfg.Beats, err = loadBeats()
	bad.add(err)
	cfg.MissingRepeat, err = missingRepeat()
	bad.add(err)
	cfg.Services, cfg.LeftOut, cfg.Ignored, err = loadServices(ctx, templates)
	bad.add(err)
	cfg.Proxy, err = envx.Proxy(httpclient.ProxyFunc)
	bad.add(err)
	cfg.Node = nodeName()

	cfg.ListenAddr = ListenAddr()
	cfg.OpsListenAddr = OpsListenAddr()
	bad.add(httpserver.CheckListenAddrs(
		httpserver.ListenSetting{Name: "LISTEN_ADDR", Addr: cfg.ListenAddr},
		httpserver.ListenSetting{Name: "OPS_LISTEN_ADDR", Addr: cfg.OpsListenAddr},
	))

	cfg.AllowedHosts = httpserver.SplitHostSetting(os.Getenv("ALLOWED_HOSTS"))
	cfg.TrustedProxies, cfg.trustedEntries = trustedProxies(ctx)

	cfg.BeatTokens, cfg.BeatTokensSource, err = loadBeatTokens(cfg.Beats)
	bad.add(err)
	cfg.LogLevel = logLevel()
	if _, ok := LogFormat(); !ok {
		warnRefused("LOG_FORMAT", "tocsin logs in JSON. The forms are json and text")
	}
	if len(bad) > 0 {
		return cfg, bad
	}
	return cfg, nil
}

// faults are the settings that stop the start, all of them, so one start is
// enough to repair them.
type faults []error

func (f *faults) add(err error) {
	if err != nil {
		*f = append(*f, err)
	}
}

func (f faults) Error() string {
	if len(f) == 1 {
		return f[0].Error()
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%d settings need a change.", len(f))
	for i, err := range f {
		fmt.Fprintf(&b, " (%d) %s.", i+1, strings.TrimSuffix(err.Error(), "."))
	}
	return b.String()
}

func (f faults) Unwrap() []error { return f }

// loadBeats reads the required BEATS.
func loadBeats() ([]Beat, error) {
	raw, err := envx.Require(envx.K("BEATS"))
	if err != nil {
		return nil, fmt.Errorf("BEATS is required, for example \"api:20m,backup:26h\". %w", err)
	}
	beats, err := parseBeats(raw)
	if err != nil {
		return nil, fmt.Errorf("parsing BEATS: %w", err)
	}
	return beats, nil
}

// missingRepeat parses MISSING_REPEAT_INTERVAL. Unset, blank or a zero duration
// disables the reminder; anything else must be a Go duration of at least
// minRepeat, and a bad value fails startup like a bad deadline does.
func missingRepeat() (time.Duration, error) {
	// Keep tocsin's instructions for disabling repeat notices in the parse error.
	repeat, _, err := envx.DurationStrict(envx.K("MISSING_REPEAT_INTERVAL"))
	if err != nil {
		return 0, errors.New("MISSING_REPEAT_INTERVAL is not a Go duration. Use an explicit unit of m or h, " +
			"for example 6h, or 0 to send one missing notice per outage")
	}
	if repeat == 0 {
		return 0, nil
	}
	if repeat < minRepeat {
		return 0, fmt.Errorf("MISSING_REPEAT_INTERVAL is below the minimum of %s. Use 0 to send one missing notice per outage", minRepeat)
	}
	return repeat, nil
}

// nodeName resolves the observer name: NODE_NAME when set to a non-empty
// value, else the hostname, else "unknown".
func nodeName() string {
	if node := os.Getenv("NODE_NAME"); node != "" {
		return node
	}
	return hostnameNode()
}

// osHostname is the seam over the one OS call this package cannot reach
// through the environment. Reassigned by tests in this package only.
var osHostname = os.Hostname

// hostnameNode is the NODE_NAME fallback: the hostname, else "unknown". A
// missing or blank hostname is a warning rather than a startup failure.
func hostnameNode() string {
	host, err := osHostname()
	if err != nil {
		slog.Warn("settings.node_name.unknown", "node", "unknown", "detail", "The host name cannot be read. Set NODE_NAME to name this instance in each notice", "error", err)
		return "unknown"
	}
	if host = strings.TrimSpace(host); host == "" {
		slog.Warn("settings.node_name.unknown", "node", "unknown", "detail", "The host name is blank. Set NODE_NAME to name this instance in each notice")
		return "unknown"
	}
	return host
}

// ListenAddr resolves the ping listener's address: LISTEN_ADDR as
// httpserver.ListenAddr trims it, else the default :29330 when the trim leaves
// nothing, never "", which would bind an ephemeral port.
func ListenAddr() string {
	return httpserver.ListenAddr(os.Getenv("LISTEN_ADDR"), defaultListenAddr)
}

// OpsListenAddr resolves the operations listener's address, OPS_LISTEN_ADDR,
// read as ListenAddr reads LISTEN_ADDR, else the default :29331. Load and
// `tocsin health` both read it here.
func OpsListenAddr() string {
	return httpserver.ListenAddr(os.Getenv("OPS_LISTEN_ADDR"), defaultOpsListenAddr)
}

// trustedProxies reads TRUSTED_PROXIES, the address or the network of each
// reverse proxy, into a set kept current until ctx ends, and counts the entries
// it kept. A refused entry is logged by its one-based position, never its text,
// which can hold a credential: trusting fewer proxies is safe.
func trustedProxies(ctx context.Context) (trusted func() []netip.Prefix, kept int) {
	entries := strings.Split(os.Getenv("TRUSTED_PROXIES"), ",")
	for _, entry := range entries {
		if strings.TrimSpace(entry) != "" {
			kept++
		}
	}
	if kept == 0 {
		return nil, 0
	}
	set, refused := httpserver.NewTrustedProxies(ctx, entries, nil)
	if len(refused) > 0 {
		positions := make([]int, len(refused))
		for i, index := range refused {
			positions[i] = index + 1
		}
		slog.Warn("settings.trusted_proxies.dropped", "setting", "TRUSTED_PROXIES", "positions", positions,
			"detail", "X-Forwarded-For does not count from these proxies. List each proxy by its IP address or its network, such as 172.18.0.0/16")
	}
	return set.Live, kept - len(refused)
}

// logLevel resolves the log level: LOG_LEVEL when it parses, else info.
func logLevel() slog.Level {
	raw := os.Getenv("LOG_LEVEL")
	level, ok := slogx.ParseLevel(raw, slog.LevelInfo)
	if !ok {
		warnRefused("LOG_LEVEL", "tocsin logs at info. The levels are debug, info, warn and error")
	}
	return level
}

// LogFormat resolves the form of the log: LOG_FORMAT when it parses, else JSON.
// It is read before the logger stands, so Load is what warns when ok is false.
func LogFormat() (format slogx.Format, ok bool) {
	return slogx.ParseFormat(os.Getenv("LOG_FORMAT"), slogx.JSON)
}

// warnRefused never shows the value: it can be a secret in the wrong variable.
func warnRefused(setting, detail string) {
	slog.Warn("settings.value.refused", "setting", setting, "detail", detail)
}

// secretFileLimitMiB is envx's secret-file ceiling in the unit tocsin's
// diagnoses state it in.
const secretFileLimitMiB = envx.MaxSecretFileBytes >> 20

// secretFileError puts the operator's next move for each envx secret-file
// failure class it recognizes in front of envx's own error, wrapped with %w
// so the class sentinel and the filesystem reason stay matchable. Any other
// error gets a fixed diagnosis without it. envx's message names KEY and
// KEY_FILE and never the path (envx docs/behavior.md "Secrets").
func secretFileError(key string, err error) error {
	switch {
	case errors.Is(err, envx.ErrBlankSecretFilePath):
		return fmt.Errorf("%s_FILE is set but names no path (%w). Unset %s_FILE to configure %s directly, or point it at a secret file", key, err, key, key)
	case errors.Is(err, envx.ErrBlankSecret):
		return fmt.Errorf("%s_FILE points to a blank secret file (%w). Point it at a file containing the secret, or unset it to configure %s directly", key, err, key)
	case errors.Is(err, envx.ErrSecretFilePathRejected):
		return fmt.Errorf("%s_FILE does not name a usable path (%w). It must be an already-clean path with no \"..\" segment, no doubled separator and no trailing slash, for example /run/secrets/%s. If the variable holds the secret itself and not a path to it, unset %s_FILE and configure %s directly", key, err, strings.ToLower(key), key, key)
	case errors.Is(err, envx.ErrSecretFileTooLarge):
		return fmt.Errorf("%s_FILE points to a file larger than the %d MiB secret-file limit, so it was refused instead of read (%w). Point it at a file holding only the secret, which is a few dozen bytes, and not at a bundle, archive or log the mount picked up by mistake", key, secretFileLimitMiB, err)
	case errors.Is(err, envx.ErrSecretFileGrew):
		return fmt.Errorf("%s_FILE grew past the %d MiB secret-file limit while it was being read, so the secret would have been silently truncated and every request using it would be rejected (%w). Have the writer create the file atomically by writing a temporary file and renaming it into place, instead of appending to the mounted one. Then restart tocsin", key, secretFileLimitMiB, err)
	case errors.Is(err, envx.ErrSecretFileUnreadable):
		switch {
		case errors.Is(err, fs.ErrNotExist):
			return fmt.Errorf("%s_FILE could not be read because no file exists at that path (%w). Check that the path the variable names exists inside the container", key, err)
		case errors.Is(err, fs.ErrPermission):
			return fmt.Errorf("%s_FILE could not be read because tocsin's user may not read it (%w). Make the file readable by tocsin's non-root user", key, err)
		}
		return fmt.Errorf("%s_FILE could not be read (%w). Point it at a regular file inside the container that tocsin's non-root user can read", key, err)
	}
	// Not wrapped: no envx class matched, so nothing shows this error is one of
	// envx's path-free messages.
	return fmt.Errorf("%s_FILE could not be read or validated, so %s was not configured. Point %s_FILE at a clean path without a \"..\" segment that names a readable secret file of at most %d MiB. A secret file holds a few dozen bytes", key, key, key, secretFileLimitMiB)
}

// resolveSecret reads one required credential through envx's KEY/KEY_FILE
// pair and returns it with the channel that supplied it. A missing value or
// a blank KEY gets the caller's diagnosis in front of envx's error, and any
// other failure secretFileError's. An unusable KEY_FILE never falls back to
// KEY.
func resolveSecret(key envx.Key, blank, missing error) (string, envx.SecretSource, error) {
	value, src, err := envx.SecretWithSource(key)
	switch {
	case err == nil:
		// Revealed for this package's own trim and parse only; each caller
		// masks what it keeps (loadServices) or stores it hashed (TOCSIN_BEAT_TOKENS).
		return value.Reveal(), src, nil
	case errors.As(err, new(*envx.MissingError)):
		return "", src, fmt.Errorf("%w: %w", missing, err)
	case src == envx.SecretSourceEnv && errors.Is(err, envx.ErrBlankSecret):
		return "", src, fmt.Errorf("%w: %w", blank, err)
	default:
		return "", src, secretFileError(key.String(), err)
	}
}

// parseBeats parses the BEATS spec list: comma-separated "id:deadline"
// entries, e.g. "watchdog-mimir:20m,watchdog-loki:20m". IDs must match
// [A-Za-z0-9][A-Za-z0-9_-]{0,63} and be unique; deadlines are Go durations
// of at least minDeadline. The error names every entry that is wrong.
func parseBeats(raw string) ([]Beat, error) {
	// Count first, allocate second, without materializing the split: sizing
	// from the entry count keeps BEATS' length out of the footprint.
	configured := 0
	for entry := range strings.SplitSeq(raw, ",") {
		if strings.TrimSpace(entry) != "" {
			configured++
		}
	}
	if configured == 0 {
		return nil, errors.New("no beats configured")
	}
	if configured > maxBeats {
		return nil, fmt.Errorf("%d beats configured, maximum is %d", configured, maxBeats)
	}
	beats := make([]Beat, 0, configured)
	seen := make(map[string]int, configured)
	var wrong []string
	position := 0
	for entry := range strings.SplitSeq(raw, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		position++
		b, err := parseBeatEntry(entry, position, seen)
		if err != nil {
			wrong = append(wrong, err.Error())
			continue
		}
		beats = append(beats, b)
	}
	if len(wrong) > 0 {
		return nil, errors.New(strings.Join(wrong, "; "))
	}
	return beats, nil
}

// parseBeatEntry validates one trimmed "id:deadline" entry, the position-th
// non-blank one, and records its id in seen. Checks run in the documented
// order: grammar, duplicate, duration syntax, minimum deadline. No error
// quotes the entry: a BEATS swapped with TOCSIN_BEAT_TOKENS holds bearer tokens.
func parseBeatEntry(entry string, position int, seen map[string]int) (Beat, error) {
	id, rawDeadline, found := strings.Cut(entry, ":")
	if !found {
		return Beat{}, fmt.Errorf("entry %d is malformed because the expected form is \"id:deadline\"", position)
	}
	id = strings.TrimSpace(id)
	if !beatIDPattern.MatchString(id) {
		return Beat{}, fmt.Errorf("entry %d is invalid because its id must match %s", position, beatIDPattern)
	}
	if first, dup := seen[id]; dup {
		return Beat{}, fmt.Errorf("entry %d has a duplicate id, the id of entry %d", position, first)
	}
	seen[id] = position
	deadline, err := time.ParseDuration(strings.TrimSpace(rawDeadline))
	if err != nil {
		return Beat{}, fmt.Errorf("entry %d has an invalid deadline. Use a Go duration "+
			"with an explicit unit of s, m or h, for example 30s, 20m or 26h. There is no day "+
			"unit, so a daily job is 26h", position)
	}
	if deadline < minDeadline {
		return Beat{}, fmt.Errorf("entry %d has a deadline below minimum %s", position, minDeadline)
	}
	return Beat{ID: id, Deadline: deadline}, nil
}
