// Package config reads and validates knell's environment configuration.
// All environment reads live here; the rest of the app receives the parsed
// Config. Malformed required values fail startup with a clear error rather
// than falling back: a dead-man watcher silently running with the wrong
// beats or webhook is worse than one that refuses to start.
package config

import (
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/cplieger/go/envx/v3"
	"github.com/cplieger/go/httpclient/v2"
	"github.com/cplieger/go/httpserver/v3"
	"github.com/cplieger/go/masked"
	"github.com/cplieger/go/slogx"
)

// maxBeats caps how many beats one instance will watch, keeping the metric
// label space and the notification fan-out operator-bounded.
const maxBeats = 64

// minDeadline is the smallest accepted beat deadline. Anything shorter turns
// transient sender hiccups into alert spam.
const minDeadline = 30 * time.Second

// minRepeat is the shortest accepted MISSING_REPEAT. A shorter interval reposts
// one outage faster than anyone acts on it, burying other beats' notices.
const minRepeat = 10 * time.Minute

// minTokenLength is the shortest beat token knell will start with: a token is
// the only thing standing between a stranger who can reach the port and a
// forged ping on its beats, so a guessable value is refused rather than
// warned about.
const minTokenLength = 16

// maxTokenLength exists because the token has to travel in a header, and
// MaxRequestHeaderBytes caps the block knell will read: without a maximum, a
// token big enough to fill that block (a BEAT_TOKENS_FILE pointing at the
// wrong file, since envx reads up to 1 MiB) passes startup and then makes
// every ping fail 431. 512 bytes is 16x an `openssl rand -hex 16` token.
const maxTokenLength = 512

// headerOverheadAllowance is the room MaxRequestHeaderBytes reserves for
// everything that is not the beat token (request line, Host, "Bearer "
// prefix). 8 KiB matches the default per-line ceiling of common front
// proxies (nginx, Apache), as headroom on top of maxTokenLength.
const headerOverheadAllowance = 8 << 10

// MaxRequestHeaderBytes is the request-header cap the composition root
// applies to the HTTP server, derived from the token bound so the two cannot
// drift. net/http's own default is 1 MiB.
const MaxRequestHeaderBytes = maxTokenLength + headerOverheadAllowance

// asciiWhitespace is the cutset of edge characters checkBeatToken refuses in
// a beat token: SP/HTAB are legal field-value bytes the wire normalizes (a
// trailing run is stripped, desyncing the verifier from the sender), and
// CR/LF/VT/FF are illegal in a field value outright. Non-ASCII spaces are not
// in the set: textproto keeps them, so such a token still authenticates.
const asciiWhitespace = " \t\r\n\v\f"

// defaultListenAddr is used when LISTEN_ADDR is unset or blank.
const defaultListenAddr = ":9190"

// defaultOpsListenAddr is used when OPS_LISTEN_ADDR is unset or blank.
const defaultOpsListenAddr = ":9191"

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
	// AllowedHosts is the exact-match Host allowlist webapi applies. A nil or
	// inactive policy accepts every Host (the documented default).
	AllowedHosts *httpserver.HostPolicy
	// AllowedHostNames are ALLOWED_HOSTS' entries, for the operations
	// listener, which parses its own policy. Empty checks no Host.
	AllowedHostNames []string
	// TrustedProxies is the reverse-proxy CIDR set X-Forwarded-For is honored
	// for. Empty (the default) keeps httpserver's spoof-proof behaviour: the
	// access line's client_ip is the socket peer.
	TrustedProxies []netip.Prefix
	WebhookURL     masked.Secret
	// WebhookSource is the channel DISCORD_WEBHOOK_URL arrived through, as envx
	// names it: the one non-secret FACT about the credential worth publishing at
	// startup, since the plain variable sits in `docker inspect` output.
	WebhookSource envx.SecretSource
	// Proxy picks the proxy for each webhook request from http_proxy,
	// https_proxy and no_proxy; it dials direct when none is set.
	Proxy      func(*http.Request) (*url.URL, error)
	Node       string
	ListenAddr string
	// OpsListenAddr serves /healthz, /readyz and /metrics, never on ListenAddr's port.
	OpsListenAddr string
	// BeatTokens holds each beat's token set and what each token covers.
	BeatTokens BeatTokens
	// BeatTokensSource is the channel BEAT_TOKENS arrived through, carried for
	// the same reason. warnPlainVarIgnored fires only when BOTH variables are
	// present, so without this the plain-only case -- the one with the exposure --
	// is silent.
	BeatTokensSource envx.SecretSource
	Beats            []Beat
	// MissingRepeat is how often a delivered missing notice is sent again while
	// its beat stays missing; zero sends one per outage.
	MissingRepeat time.Duration
	LogLevel      slog.Level
}

// LogValue implements slog.LogValuer so a Config can never publish its own
// secrets: DISCORD_WEBHOOK_URL's path and BEAT_TOKENS are reported by their
// SOURCE only, and the token set holds digests. The listen addresses are left
// out: this line precedes the bind, which may refuse them, and the
// "listening" line carries the bound ones. The value receiver is load-bearing: a *Config method set
// would leave the bare Config Load returns outside slog.LogValuer.
//
//nolint:gocritic // hugeParam: slog.LogValuer must sit on the value receiver so a bare Config redacts too; the copy happens at most once per config log line.
func (c Config) LogValue() slog.Value {
	// Absence of the Host allowlist is the state that needs publishing: a
	// misspelled variable name is indistinguishable from unset. Active and
	// Size are nil-safe, so a zero Config renders "any".
	allowedHosts := "any"
	if c.AllowedHosts.Active() {
		allowedHosts = fmt.Sprintf("allowlist(%d)", c.AllowedHosts.Size())
	}
	return slog.GroupValue(
		slog.Int("beats", len(c.Beats)),
		slog.String("node", c.Node),
		slog.String("webhook", string(c.WebhookSource)),
		slog.String("beat_tokens", string(c.BeatTokensSource)),
		slog.Int("beat_token_entries", c.BeatTokens.Set.Len()),
		slog.String("allowed_hosts", allowedHosts),
		slog.Int("trusted_proxies", len(c.TrustedProxies)),
		slog.String("missing_repeat", c.MissingRepeat.String()),
		slog.String("log_level", c.LogLevel.String()),
	)
}

// Load reads the environment and returns the validated configuration. BEATS,
// DISCORD_WEBHOOK_URL and BEAT_TOKENS are required. maxNodeNameBytes and
// hostPolicyOpts are parameters so this package depends on neither notify
// nor webapi directly.
func Load(maxNodeNameBytes int, hostPolicyOpts ...httpserver.HostAllowlistOption) (Config, error) {
	var cfg Config

	rawBeats, err := envx.Require("BEATS")
	if err != nil {
		return cfg, fmt.Errorf("BEATS is required, for example \"api:20m,backup:26h\". %w", err)
	}
	beats, err := parseBeats(rawBeats)
	if err != nil {
		return cfg, fmt.Errorf("parsing BEATS: %w", err)
	}
	cfg.Beats = beats

	repeat, err := missingRepeat()
	if err != nil {
		return cfg, err
	}
	cfg.MissingRepeat = repeat

	webhook, webhookRead, err := loadWebhook()
	if err != nil {
		return cfg, err
	}
	cfg.WebhookURL = webhook
	cfg.WebhookSource = webhookRead.src

	proxy, err := envx.Proxy(httpclient.ProxyFunc)
	if err != nil {
		return cfg, err
	}
	cfg.Proxy = proxy

	node, err := nodeName(maxNodeNameBytes)
	if err != nil {
		return cfg, err
	}
	cfg.Node = node

	cfg.ListenAddr = ListenAddr()
	cfg.OpsListenAddr = OpsListenAddr()
	// Not httpserver's error, which quotes both values.
	if httpserver.CheckListenAddrs(
		httpserver.ListenSetting{Name: "LISTEN_ADDR", Addr: cfg.ListenAddr},
		httpserver.ListenSetting{Name: "OPS_LISTEN_ADDR", Addr: cfg.OpsListenAddr},
	) != nil {
		return cfg, errListenersShareASocket
	}

	hosts, names, err := allowedHosts(hostPolicyOpts)
	if err != nil {
		return cfg, err
	}
	cfg.AllowedHosts, cfg.AllowedHostNames = hosts, names

	cfg.TrustedProxies = trustedProxies()

	beatTokens, beatTokensRead, err := loadBeatTokens(cfg.Beats)
	if err != nil {
		return cfg, err
	}
	cfg.BeatTokens = beatTokens
	cfg.BeatTokensSource = beatTokensRead.src

	cfg.LogLevel = logLevel()

	// Each advisory names a variable to unset, so it must run after every
	// refusal above or the advice would describe a configuration that never
	// ran.
	warnPlainVarIgnored("DISCORD_WEBHOOK_URL", "webhook URL", webhookRead.src, webhookRead.keySet)
	warnPlainVarIgnored("BEAT_TOKENS", "beat tokens", beatTokensRead.src, beatTokensRead.keySet)

	return cfg, nil
}

// missingRepeat parses MISSING_REPEAT. Unset, blank or a zero duration
// disables the reminder; anything else must be a Go duration of at least
// minRepeat, and a bad value fails startup like a bad deadline does.
func missingRepeat() (time.Duration, error) {
	raw := strings.TrimSpace(os.Getenv("MISSING_REPEAT"))
	if raw == "" {
		return 0, nil
	}
	repeat, err := time.ParseDuration(raw)
	if err != nil {
		return 0, errors.New("MISSING_REPEAT is not a Go duration. Use an explicit unit of m or h, " +
			"for example 6h, or 0 to send one missing notice per outage")
	}
	if repeat == 0 {
		return 0, nil
	}
	if repeat < minRepeat {
		return 0, fmt.Errorf("MISSING_REPEAT is below the minimum of %s. Use 0 to send one missing notice per outage", minRepeat)
	}
	return repeat, nil
}

// nodeName resolves the observer name: NODE_NAME when set to a non-empty
// value, else the hostname, else "unknown". A NODE_NAME past
// maxNodeNameBytes fails startup: the cap guarantees no name can push a
// notification past Discord's content limit.
func nodeName(maxNodeNameBytes int) (string, error) {
	node := os.Getenv("NODE_NAME")
	if node == "" {
		return hostnameNode(), nil
	}
	if len(node) > maxNodeNameBytes {
		return "", fmt.Errorf("NODE_NAME is %d bytes and the maximum is %d. The node name prefixes every Discord notification, and the cap keeps every notice far inside Discord's 2000-character content limit. An unbounded name would make Discord reject them all", len(node), maxNodeNameBytes)
	}
	return node, nil
}

// osHostname is the seam over the one OS call this package cannot reach
// through the environment. Reassigned by tests in this package only.
var osHostname = os.Hostname

// hostnameNode is the NODE_NAME fallback: the hostname, else "unknown". A
// missing or blank hostname is a warning rather than a startup failure.
func hostnameNode() string {
	host, err := osHostname()
	if err != nil {
		slog.Warn("failed to determine hostname, using fallback node name", "node", "unknown", "error", err)
		return "unknown"
	}
	if host = strings.TrimSpace(host); host == "" {
		slog.Warn("hostname is blank, using fallback node name", "node", "unknown")
		return "unknown"
	}
	return host
}

// ListenAddr resolves the ping listener's address: LISTEN_ADDR when set to a
// non-blank value, else the default :9190. A blank value falls back to the
// default rather than to "", which would bind an ephemeral port.
func ListenAddr() string {
	return httpserver.ListenAddr(os.Getenv("LISTEN_ADDR"), defaultListenAddr)
}

// OpsListenAddr resolves the operations listener's address, OPS_LISTEN_ADDR,
// read as ListenAddr reads LISTEN_ADDR, else the default :9191. Load and
// `knell health` both read it here.
func OpsListenAddr() string {
	return httpserver.ListenAddr(os.Getenv("OPS_LISTEN_ADDR"), defaultOpsListenAddr)
}

// errListenersShareASocket is the refusal for a LISTEN_ADDR and an
// OPS_LISTEN_ADDR that would bind one socket, named without their values.
var errListenersShareASocket = errors.New("LISTEN_ADDR and OPS_LISTEN_ADDR would listen on one socket: they name the same port and their hosts can overlap. Give one of them another port; OPS_LISTEN_ADDR defaults to " + defaultOpsListenAddr + ". A host name may resolve to the other's address, so two hosts sharing a port must be IP literals")

// allowedHosts parses the ALLOWED_HOSTS exact-match Host allowlist. Unset
// yields an inactive policy that accepts every Host. An active allowlist is
// what breaks DNS rebinding on /metrics, which BEAT_TOKENS does not cover. Any
// malformed entry fails startup, since dropping it would leave a partial
// allowlist whose unlisted pings surface as false missing-beat alerts.
func allowedHosts(opts []httpserver.HostAllowlistOption) (*httpserver.HostPolicy, []string, error) {
	const key = "ALLOWED_HOSTS"
	names := strings.Split(os.Getenv(key), ",")
	policy, invalid := httpserver.ParseHostList(names, opts...)
	if len(invalid) > 0 {
		// By position, never by text: a miswired entry can hold a credential.
		return nil, nil, fmt.Errorf("%s has %d entries no Host can ever match, so the allowlist knell would serve is not the one configured: %s. Use bare hostnames or IPs only, with no scheme, path or CIDR, for example localhost,10.0.0.5,knell.example.com. A lone port like :9190 belongs in LISTEN_ADDR", key, len(invalid), entryPositions(invalid))
	}
	return policy, names, nil
}

// trustedProxies parses TRUSTED_PROXIES into the CIDR set the access line
// resolves client_ip against. A malformed entry is warned about and dropped
// (narrowing trust is safe; widening it is not — contrast ALLOWED_HOSTS).
// Unset or blank returns nil, meaning client_ip is the socket peer.
func trustedProxies() []netip.Prefix {
	raw := os.Getenv("TRUSTED_PROXIES")
	nets, invalid := httpserver.ParseCIDRs(strings.Split(raw, ","))
	if len(invalid) > 0 {
		slog.Warn("TRUSTED_PROXIES entries ignored, X-Forwarded-For is not honored for them",
			"ignored", entryPositions(invalid),
			"ignored_count", len(invalid), "trusted", len(nets))
	}
	return nets
}

// entryPositions renders the first four of a setting parser's refused
// zero-based indexes as the one-based positions an operator counts in the
// comma-separated value, such as "positions 2, 5", or "position 2" alone.
func entryPositions(indexes []int) string {
	shown := indexes[:min(len(indexes), 4)]
	positions := make([]string, len(shown))
	for i, index := range shown {
		positions[i] = strconv.Itoa(index + 1)
	}
	if len(positions) == 1 {
		return "position " + positions[0]
	}
	return "positions " + strings.Join(positions, ", ")
}

// logLevel resolves the log level: LOG_LEVEL when it parses, else info.
func logLevel() slog.Level {
	raw := os.Getenv("LOG_LEVEL")
	level, ok := slogx.ParseLevel(raw, slog.LevelInfo)
	if !ok {
		slog.Warn("invalid LOG_LEVEL, using info")
	}
	return level
}

// secretFileError puts the operator's next move for an envx secret-file
// failure's class in front of envx's own error, wrapped with %w so the class
// sentinel and the filesystem reason stay matchable. envx's message names KEY
// and KEY_FILE and never the path (envx docs/behavior.md "Secrets").
func secretFileError(key string, err error) error {
	switch {
	case errors.Is(err, envx.ErrBlankSecretFilePath):
		return fmt.Errorf("%s_FILE is set but empty (%w). Unset %s_FILE to configure %s directly, or point it at a secret file", key, err, key, key)
	case errors.Is(err, envx.ErrBlankSecretFile):
		return fmt.Errorf("%s_FILE points to a blank secret file (%w). Point it at a file containing the secret, or unset it to configure %s directly", key, err, key)
	case errors.Is(err, envx.ErrSecretFilePathRejected):
		return fmt.Errorf("%s_FILE does not name a usable path (%w). It must be an already-clean path with no \"..\" segment, no doubled separator and no trailing slash, for example /run/secrets/%s. If the variable holds the secret itself and not a path to it, unset %s_FILE and configure %s directly", key, err, strings.ToLower(key), key, key)
	case errors.Is(err, envx.ErrSecretFileTooLarge):
		// 1 MiB is envx's documented ceiling, restated because it is not exported.
		return fmt.Errorf("%s_FILE points to a file larger than the 1 MiB secret-file limit, so it was refused instead of read (%w). Point it at a file holding only the secret, which is a few dozen bytes, and not at a bundle, archive or log the mount picked up by mistake", key, err)
	case errors.Is(err, envx.ErrSecretFileGrew):
		return fmt.Errorf("%s_FILE grew past the 1 MiB secret-file limit while it was being read, so the secret would have been silently truncated and every request using it would be rejected (%w). Have the writer create the file atomically by writing a temporary file and renaming it into place, instead of appending to the mounted one. Then restart knell", key, err)
	case errors.Is(err, envx.ErrSecretFileUnreadable):
		switch {
		case errors.Is(err, fs.ErrNotExist):
			return fmt.Errorf("%s_FILE could not be read because no file exists at that path (%w). Check that the path the variable names exists inside the container", key, err)
		case errors.Is(err, fs.ErrPermission):
			return fmt.Errorf("%s_FILE could not be read because knell's user may not read it (%w). Make the file readable by knell's non-root user", key, err)
		}
		return fmt.Errorf("%s_FILE could not be read (%w). Point it at a regular file inside the container that knell's non-root user can read", key, err)
	}
	// Not wrapped: no envx class matched, so nothing shows this error is one of
	// envx's path-free messages.
	return fmt.Errorf("%s_FILE could not be read or validated, so %s was not configured. Point %s_FILE at a clean path without a \"..\" segment that names a readable secret file of at most 1 MiB. A secret file holds a few dozen bytes", key, key, key)
}

// warnPlainVarIgnored reports that KEY_FILE supplied the secret while the
// plain KEY was also present, even empty, so the plain variable was ignored.
// keySet is envx's report of KEY's presence for the same read. Call only once
// the secret read succeeded and passed validation.
func warnPlainVarIgnored(key, subject string, src envx.SecretSource, keySet bool) {
	if src != envx.SecretSourceFile || !keySet {
		return
	}
	slog.Warn("the _FILE companion supplied the credential while the plain variable is also set, even if empty; the file wins and the plain variable is ignored, so unset it to keep credentials out of the process environment",
		"variable", key, "file_variable", key+"_FILE", "credential", subject)
}

// fileSourcedValueError names the channel that supplied a credential whose
// value this package refused, so a `_FILE` pointing at the wrong file does
// not crash-loop with a message naming a variable the operator never set.
func fileSourcedValueError(key string, src envx.SecretSource, err error) error {
	if src != envx.SecretSourceFile {
		return err
	}
	return fmt.Errorf("%w. This value came from %s_FILE, not %s, so fix the file's content or the mount it points at", err, key, key)
}

// secretRead is where one credential came from: the channel envx answered
// through and whether the plain KEY was present, even empty.
type secretRead struct {
	src    envx.SecretSource
	keySet bool
}

// resolveSecret reads one required credential through envx's KEY/KEY_FILE
// pair and applies this package's fail-closed policy. A secret file that
// cannot be used fails startup and never falls back to the plain variable.
func resolveSecret(key envx.Key, setButEmpty, missing error) (string, secretRead, error) {
	value, src, keySet, err := envx.SecretWithSource(key)
	read := secretRead{src: src, keySet: keySet}
	switch {
	case err == nil:
		// Revealed for this package's own trim and parse only; each caller
		// masks what it keeps (loadWebhook) or stores it hashed (BEAT_TOKENS).
		return value.Reveal(), read, nil
	case errors.As(err, new(*envx.MissingError)):
		if keySet {
			return "", read, setButEmpty
		}
		return "", read, fmt.Errorf("%w: %w", missing, err)
	default:
		return "", read, secretFileError(string(key), err)
	}
}

// errWebhookSetButEmpty is the refusal for a plain DISCORD_WEBHOOK_URL that is
// present and carries no value: resolveSecret returns it for the
// present-but-empty variable, and loadWebhook for a plain value with nothing
// visible left after the trim, so the two cannot describe one
// misconfiguration differently.
var errWebhookSetButEmpty = errors.New("DISCORD_WEBHOOK_URL is set but empty. Point it at the https webhook URL, or use DISCORD_WEBHOOK_URL_FILE")

// errWebhookRequired is the refusal for a DISCORD_WEBHOOK_URL that was never
// set; its present-but-empty twin is errWebhookSetButEmpty.
var errWebhookRequired = errors.New("DISCORD_WEBHOOK_URL is required")

// errWebhookFileHasNothingVisible is the refusal for a webhook file whose
// content is only spaces and invisible runes that envx does not count as
// blank, so the plain variable is not the one to blame.
var errWebhookFileHasNothingVisible = errors.New("the file named by DISCORD_WEBHOOK_URL_FILE contains no visible characters. Put the HTTPS URL for DISCORD_WEBHOOK_URL in that file")

// loadWebhook reads and shape-checks DISCORD_WEBHOOK_URL, returning the URL
// and where it came from. Only https is accepted: the URL's own path carries
// the webhook credential, so plain http would send it in cleartext.
func loadWebhook() (masked.Secret, secretRead, error) {
	webhook, read, err := resolveSecret("DISCORD_WEBHOOK_URL", errWebhookSetButEmpty, errWebhookRequired)
	if err != nil {
		return masked.Secret{}, read, err
	}
	webhook = strings.TrimFunc(webhook, invisibleInURL)
	if webhook == "" {
		if read.src == envx.SecretSourceFile {
			return masked.Secret{}, read, errWebhookFileHasNothingVisible
		}
		return masked.Secret{}, read, errWebhookSetButEmpty
	}
	if _, err := parseWebhookURL(webhook); err != nil {
		return masked.Secret{}, read, fileSourcedValueError("DISCORD_WEBHOOK_URL",
			read.src, fmt.Errorf("DISCORD_WEBHOOK_URL: %w", err))
	}
	return masked.NewSecret(webhook), read, nil
}

// parseBeats parses the BEATS spec list: comma-separated "id:deadline"
// entries, e.g. "watchdog-mimir:20m,watchdog-loki:20m". IDs must match
// [A-Za-z0-9][A-Za-z0-9_-]{0,63} and be unique; deadlines are Go durations
// of at least minDeadline.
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
	position := 0
	for entry := range strings.SplitSeq(raw, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		position++
		b, err := parseBeatEntry(entry, position, seen)
		if err != nil {
			return nil, err
		}
		beats = append(beats, b)
	}
	return beats, nil
}

// parseBeatEntry validates one trimmed "id:deadline" entry, the position-th
// non-blank one, and records its id in seen. Checks run in the documented
// order: grammar, duplicate, duration syntax, minimum deadline. No error
// quotes the entry: a BEATS swapped with BEAT_TOKENS holds bearer tokens.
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
	deadline, err := time.ParseDuration(strings.TrimSpace(rawDeadline))
	if err != nil {
		return Beat{}, fmt.Errorf("entry %d has an invalid deadline. Use a Go duration "+
			"with an explicit unit of s, m or h, for example 30s, 20m or 26h. There is no day "+
			"unit, so a daily job is 26h", position)
	}
	if deadline < minDeadline {
		return Beat{}, fmt.Errorf("entry %d has a deadline below minimum %s", position, minDeadline)
	}
	seen[id] = position
	return Beat{ID: id, Deadline: deadline}, nil
}

// invisibleInURL reports whether r is a rune an operator cannot see inside a
// configured webhook URL. Such runes survive url.Parse but are
// percent-encoded on every request, so the host and path that reach the
// other end are not the configured ones — while startup succeeds and
// /healthz reports ready. Printable runes are excluded on purpose, so a
// working non-Discord relay URL is not rejected.
func invisibleInURL(r rune) bool {
	return r == ' ' || !unicode.IsPrint(r)
}

// parseWebhookURL validates that raw is an absolute HTTPS URL with a host.
// Errors intentionally exclude operator-supplied text because the URL path
// contains the webhook credential. This is a configuration shape check, not
// an SSRF guard.
func parseWebhookURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil {
		// Deliberately not wrapped: a url.Error embeds the raw URL.
		return nil, errors.New("not a valid URL")
	}
	if u.Scheme != "https" {
		return nil, errors.New("scheme must be https, because the webhook URL's own path is the credential and plain http would send it in cleartext")
	}
	if u.Hostname() == "" {
		// Hostname(), not Host: an authority carrying only a port has a
		// non-empty Host and would pass, going ready with no destination.
		return nil, errors.New("missing host")
	}
	// url.Parse validates a port's syntax, never its range, so an
	// out-of-range port starts the process healthy and fails every POST
	// forever.
	if port := u.Port(); port != "" {
		n, convErr := strconv.Atoi(port)
		if convErr != nil || n < 1 || n > 65535 {
			return nil, errors.New("port must be between 1 and 65535")
		}
	}
	if u.Path == "" || u.Path == "/" {
		return nil, errors.New("missing path. The webhook URL's own path carries the credential, so a host-only URL cannot deliver a notification")
	}
	if !utf8.ValidString(raw) || strings.ContainsFunc(raw, invisibleInURL) {
		return nil, errors.New("contains a space or an invisible character. It is percent-encoded on every request, so the webhook host and path that reach the other end are not the configured ones. If it really belongs to the credential, percent-encode it yourself, otherwise remove it")
	}
	return u, nil
}
