// Package notify delivers knell's transition notifications to a Discord
// webhook. It is the app's only outbound-network package and retries transient
// delivery failures via httpclient. internal/watch decides which transition
// happened; this package decides how an operator reads it.
package notify

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/cplieger/go/httpclient/v2"
	"github.com/cplieger/go/masked"
	"github.com/cplieger/knell/internal/state"
	"github.com/cplieger/knell/internal/watch"
)

// SendBudget is the time limit of one delivery, which is one attempt: the
// watcher owns the retries.
const SendBudget = 10 * time.Second

// MaxNodeNameBytes is the maximum UTF-8 byte length of NODE_NAME, enforced by
// internal/config. The name is interpolated into every notice, so an
// unbounded value would make Discord reject all of them.
const MaxNodeNameBytes = 256

// maxErrorBodyBytes caps how much of a rejected response's body is read. Two
// things are published from it and nothing else: the numeric "code" field when
// it is one of discordCodes, and which of knell's OWN payload field names
// Discord blamed, each with its formCodes entry; neither code is published
// when it equals a component of the configured URL. Every other value is
// remote-authored and can echo the webhook URL, which is the credential, so it
// never reaches a variable this package formats.
const maxErrorBodyBytes = 512

// maxErrorFieldDepth bounds the walk of Discord's nested "errors" object.
// Its deepest real shape, embeds.0.fields.0.name plus _errors, is six levels.
const maxErrorFieldDepth = 8

// maxErrorFields bounds how many blamed paths one detail names.
const maxErrorFields = 4

// maxErrorDetailRunes bounds the whole bracketed list, the truncation marker
// included.
const maxErrorDetailRunes = 240

// userAgent identifies this client to Discord's edge; an unset User-Agent
// (Go's default) is commonly refused by an edge or WAF in front of a webhook.
const userAgent = "knell (https://github.com/cplieger/knell)"

// Discord posts a one-line message plus one rich embed to one
// Discord-compatible webhook.
type Discord struct {
	client *http.Client
	url    masked.Secret
	// node is already escaped for Discord markdown, so it may occupy only a
	// slot that RENDERS markdown (the content line, an embed field value).
	// Escaping it again at a render site would publish the backslashes.
	node string
	// budget is a field only so a test can shorten it.
	budget time.Duration
}

var _ watch.Notifier = (*Discord)(nil)

// New builds a Discord notifier for the given webhook URL. node names this
// observer instance in every message so multi-node deployments read as
// distinct reports. proxy picks each request's proxy; nil dials direct.
func New(webhookURL masked.Secret, node string, proxy func(*http.Request) (*url.URL, error)) *Discord {
	client := httpclient.New(SendBudget+5*time.Second, httpclient.WithProxy(proxy))
	// Follow only a same-origin hop, never one net/http would rewrite to another
	// method: the webhook POST must not be replayed as a bodyless GET, nor sent
	// with its credential path to another port. The policy also keeps that path
	// out of each hop's Referer.
	follow := httpclient.RedirectPolicy(httpclient.WithSameOrigin(true), httpclient.WithPreserveMethod(true))
	client.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		req.URL.RawQuery = withWait(req.URL.RawQuery)
		return follow(req, via)
	}
	return &Discord{
		client: client,
		url:    webhookURL,
		node:   escapeMarkdown(node),
		budget: SendBudget,
	}
}

// urlComponents lists every component of rawURL that can carry a credential:
// the userinfo, each host label, the port, each path segment, query key and
// query value both raw and unescaped, and the fragment. An unparsable URL
// yields nil, since config refuses one before New is reached.
func urlComponents(rawURL string) []string {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil
	}
	var parts []string
	if u.User != nil {
		parts = append(parts, u.User.Username())
		if pw, ok := u.User.Password(); ok {
			parts = append(parts, pw)
		}
	}
	parts = append(parts, strings.Split(u.Hostname(), ".")...)
	parts = append(parts, u.Port(), u.Fragment)
	parts = append(parts, strings.Split(u.EscapedPath(), "/")...)
	parts = append(parts, strings.Split(u.Path, "/")...)
	// Not u.Query(), which drops a pair with a semicolon or a malformed escape.
	for _, piece := range strings.FieldsFunc(u.RawQuery, func(r rune) bool { return strings.ContainsRune("&;=", r) }) {
		plain, _ := url.QueryUnescape(piece)
		parts = append(parts, piece, plain)
	}
	return slices.DeleteFunc(parts, func(p string) bool { return p == "" })
}

// echoed reports whether text read from a response equals one of the
// configured URL's components, ignoring case, so a relay cannot publish a
// credential by returning it in a code's or a field path's position.
func echoed(text string, echoes []string) bool {
	return slices.ContainsFunc(echoes, func(e string) bool { return strings.EqualFold(e, text) })
}

// Close releases idle connections. Call once on shutdown.
func (d *Discord) Close() {
	d.client.CloseIdleConnections()
}

// --- The Discord payload ---

// webhookMessage is one Execute Webhook payload: a terse content line, so a
// notification preview has a plain string to show, plus one embed carrying the
// detail.
type webhookMessage struct {
	Content         string          `json:"content"`
	Embeds          []embed         `json:"embeds"`
	AllowedMentions allowedMentions `json:"allowed_mentions"`
}

// allowedMentions is the only mention control in this app: escapeMarkdown
// deliberately leaves "@" alone, since a backslash before it is not a Discord
// escape, so an empty parse list is the only structural way to keep a notice
// from pinging anyone.
type allowedMentions struct {
	// Parse must be a non-nil empty slice: a nil one marshals to null rather
	// than to [], which is a different request.
	Parse []string `json:"parse"`
}

// embed is the card one notice renders as. The footer, author, image,
// thumbnail and url slots are absent on purpose: the title and footer text do
// not render Discord markdown, so no configured value may occupy them, and
// Discord shows only the first of several embeds sharing a url. "type" is
// absent because it is always "rich" for a webhook embed and is ignored.
// https://discord.com/developers/docs/resources/message#embed-object
type embed struct {
	Timestamp   time.Time    `json:"timestamp"`
	Title       string       `json:"title"`
	Description string       `json:"description"`
	Fields      []embedField `json:"fields,omitempty"`
	Color       int          `json:"color"`
}

// embedField is one labelled value in the card.
type embedField struct {
	Name   string `json:"name"`
	Value  string `json:"value"`
	Inline bool   `json:"inline"`
}

// --- Notice kinds and how each presents ---

// noticeKind is which of watch.Notifier's three methods produced a notice.
// obs.Kind names the same three concepts for the metrics labels and is
// deliberately not reused: its values are Prometheus label strings an
// operator's queries and alert rules read, and internal/obs fills a
// package-level registry in init().
type noticeKind int

const (
	kindMissing noticeKind = iota
	kindRecovered
	kindHistory
)

// noticeStyle is how one kind presents: the emoji vocabulary an operator
// already reads in the channel, the word that names the transition, and
// Discord's own brand colour for the severity.
type noticeStyle struct {
	emoji string
	word  string
	color int
}

var noticeStyles = [...]noticeStyle{
	kindMissing:   {emoji: "🚨", word: "MISSING", color: 0xED4245},
	kindRecovered: {emoji: "✅", word: "recovered", color: 0x57F287},
	kindHistory:   {emoji: "🕓", word: "outage history", color: 0xFEE75C},
}

// notice is one notification before it becomes a Discord message. id is the
// RAW beat id: the embed title does not render markdown, so an escaped id
// there would publish the backslashes instead of the name.
type notice struct {
	at       time.Time
	id       string
	guidance string
	fields   []embedField
	kind     noticeKind
}

// noticeTimeFormat includes the date because a queued notice may arrive days
// after recovery; times are always converted to UTC first so they correlate
// with knell_beat_last_seen_timestamp_seconds.
const noticeTimeFormat = "2006-01-02 15:04 MST"

// noticeTime renders an instant for a human-readable field value.
func noticeTime(t time.Time) string { return t.UTC().Format(noticeTimeFormat) }

// message renders one notice as the payload post sends. It is the single place
// a configured value is placed in a slot, which is what keeps the escaped
// forms out of the title.
func (d *Discord) message(n *notice) webhookMessage {
	style := noticeStyles[n.kind]
	fields := make([]embedField, 0, len(n.fields)+1)
	fields = append(fields, n.fields...)
	fields = append(fields, embedField{Name: "Observer", Value: d.node, Inline: true})
	return webhookMessage{
		Content: fmt.Sprintf("%s [knell %s] beat **%s** %s", style.emoji, d.node, escapeMarkdown(n.id), style.word),
		Embeds: []embed{{
			Timestamp:   n.at.UTC(),
			Title:       fmt.Sprintf("%s beat %s %s", style.emoji, n.id, style.word),
			Description: n.guidance,
			Fields:      fields,
			Color:       style.color,
		}},
		AllowedMentions: allowedMentions{Parse: []string{}},
	}
}

// BeatMissing announces that a beat's deadline of silence has passed. The
// wording names what to check without presuming the beat ever pinged, since
// an outage cannot distinguish "never wired up" from "pinged for weeks and
// stopped".
func (d *Discord) BeatMissing(ctx context.Context, id string, o state.Outage) error {
	return d.post(ctx, "missing "+id, &notice{
		kind:     kindMissing,
		id:       id,
		guidance: restartClause(o.Restarted) + "Nothing has pinged it in time, so check the sender, its path to this observer, and that anything is pinging this beat id at all.",
		at:       o.Observed,
		fields:   liveFields(o),
	})
}

// BeatRecovered announces the first ping after a missing alert.
func (d *Discord) BeatRecovered(ctx context.Context, id string, o state.Outage) error {
	return d.post(ctx, "recovered "+id, &notice{
		kind:     kindRecovered,
		id:       id,
		guidance: restartClause(o.Restarted) + "Pings are arriving again. The outage is over.",
		at:       o.Observed,
		fields:   liveFields(o),
	})
}

// liveFields are the two facts both live notices carry.
func liveFields(o state.Outage) []embedField {
	return []embedField{
		{Name: "Silent for", Value: o.Silence.Truncate(time.Second).String(), Inline: true},
		{Name: "Silence began", Value: noticeTime(o.Started), Inline: true},
	}
}

// restartClause explains why a silence can be shorter than its dates say.
func restartClause(restarted bool) string {
	if restarted {
		return "knell was restarted during this silence and counts only the time it was listening. "
	}
	return ""
}

// BeatOutageHistory announces outages already over by the time this observer
// could send anything, in one past-tense message per call. outages must be
// non-empty and ascend by recovery point (guaranteed by watch).
func (d *Discord) BeatOutageHistory(ctx context.Context, id string, outages []state.Outage) error {
	return d.post(ctx, "history "+id, historyNotice(id, outages))
}

// historyNotice renders the history notice for id.
func historyNotice(id string, outages []state.Outage) *notice {
	last := outages[len(outages)-1]
	n := &notice{kind: kindHistory, id: id, at: last.Observed}
	if len(outages) == 1 {
		n.guidance = restartClause(last.Restarted) + lateClause(last.Told)
		n.fields = []embedField{
			{Name: "Was missing for", Value: last.Silence.Truncate(time.Second).String(), Inline: true},
			{Name: "Silence began", Value: noticeTime(last.Started), Inline: true},
			{Name: "Recovered at", Value: noticeTime(last.Observed), Inline: true},
			{Name: "Told before", Value: toldWords[last.Told], Inline: true},
		}
		return n
	}
	n.guidance = batchLateClause(outages)
	n.fields = []embedField{
		{Name: "Outages", Value: strconv.Itoa(len(outages)), Inline: true},
		{Name: "Longest outage", Value: state.Longest(outages).Truncate(time.Second).String(), Inline: true},
		{Name: "Last recovered at", Value: noticeTime(last.Observed), Inline: true},
		{Name: "Told before", Value: toldSplit(outages), Inline: true},
	}
	return n
}

// markdownEscaper neutralizes Discord's markup. Every escaped entry is a
// Discord formatting character; Discord strips a backslash only in front of
// one of its own, so escaping anything else would publish the backslash.
var markdownEscaper = strings.NewReplacer(
	// Line breaks are collapsed rather than escaped: Discord's heading,
	// blockquote and list markup is line-anchored, so only removing the break
	// suppresses it. A space is never wider than the break it replaces, so
	// MaxNodeNameBytes still holds.
	"\r\n", " ",
	"\r", " ",
	"\n", " ",
	`\`, `\\`,
	"*", `\*`,
	"_", `\_`,
	"~", `\~`,
	"`", "\\`",
	"|", `\|`,
	"[", `\[`,
	"]", `\]`,
)

// escapeMarkdown renders s literally in a Discord message. Discord's markdown
// eats characters rather than merely styling them: a pair of underscores
// italicizes and removes both, so "db_backup_nightly" would otherwise arrive
// as "dbbackupnightly", matching nothing in BEATS.
func escapeMarkdown(s string) string {
	return markdownEscaper.Replace(s)
}

// lateClause says what the channel knew of an ended outage before this notice.
func lateClause(told state.Told) string {
	switch told {
	case state.ToldYes:
		return "You were told when it began."
	case state.ToldPerhaps:
		return "An earlier notice of it failed or may not have arrived, so check the webhook."
	default:
		return "No notice of it was attempted before this one, so the webhook is not the place to look."
	}
}

// batchLateClause is lateClause for a run of ended outages.
func batchLateClause(outages []state.Outage) string {
	if countTold(outages, state.ToldPerhaps) > 0 {
		return "Earlier notices failed or may not have arrived, so check the webhook."
	}
	return "Their missing notices did not fail, so the webhook is not the place to look."
}

var toldWords = [...]string{state.ToldNo: "not attempted", state.ToldPerhaps: "perhaps", state.ToldYes: "yes"}

// toldSplit counts the outages by what was told of them, such as "1 yes, 3 not
// attempted".
func toldSplit(outages []state.Outage) string {
	var parts []string
	for _, told := range []state.Told{state.ToldYes, state.ToldPerhaps, state.ToldNo} {
		if n := countTold(outages, told); n > 0 {
			parts = append(parts, fmt.Sprintf("%d %s", n, toldWords[told]))
		}
	}
	return strings.Join(parts, ", ")
}

func countTold(outages []state.Outage, told state.Told) int {
	n := 0
	for _, o := range outages {
		if o.Told == told {
			n++
		}
	}
	return n
}

// post makes one attempt to deliver the notice. The webhook URL never appears in
// a returned error: the two places remote text could enter are reduced
// structurally rather than filtered (safeTransportError renders none of its
// cause, statusDetail projects the blamed paths onto this package's own field
// names). A rate limit's wait stays readable in the chain, as httpclient's
// StatusError.RetryAfter.
func (d *Discord) post(ctx context.Context, label string, n *notice) error {
	body, _ := json.Marshal(d.message(n))
	ctx, cancel := context.WithTimeout(ctx, d.budget)
	defer cancel()
	if err := d.attempt(ctx, body); err != nil {
		return fmt.Errorf("delivering %s notification: %w", label, err)
	}
	return nil
}

// safeTransportError reports a failed transport call in knell's own words.
// The result keeps the cause's classifications and never the cause itself.
func safeTransportError(err error) error {
	cause := httpclient.LogSafeError(err)
	// net.OpError's Op is one of net's own fixed verbs, so it is safe to print;
	// it distinguishes a stalled dial (egress/DNS) from a stalled read (host
	// went quiet after accepting).
	phrase := "webhook transport failed"
	te := transportError{
		canceled: errors.Is(cause, context.Canceled),
		deadline: errors.Is(cause, context.DeadlineExceeded),
	}
	if refused, ok := errors.AsType[*httpclient.RedirectRefusedError](cause); ok {
		// Reason only: Origin is the hop target's, which a relay holding the
		// URL can build from the credential.
		te.redirect = &httpclient.RedirectRefusedError{Reason: refused.Reason}
	}
	if r := te.redirect; r != nil && (r.Reason == httpclient.RedirectOtherOrigin || r.Reason == httpclient.RedirectDowngrade) {
		phrase = "webhook redirected to another origin, not followed, nothing was delivered (put the URL of the endpoint that accepts the POST in DISCORD_WEBHOOK_URL, or in the secret file named by DISCORD_WEBHOOK_URL_FILE)"
	} else if pce, ok := httpclient.ProxyConnectErrorOf(cause); ok {
		phrase = proxyConnectPhrase(pce.ProxyConnectReason())
	} else if opErr, ok := errors.AsType[*net.OpError](cause); ok && opErr.Op != "" {
		phrase += " during " + opErr.Op
	}
	te.phrase = phrase
	return te
}

// proxyConnectHints says, by httpclient's reason, what failed at the outbound
// proxy and where to look. Each reason groups several failures, an http
// CONNECT answer and SOCKS5 replies alike (httpclient's README, "Outbound
// proxy"), so a hint states what holds for all of them and names no single
// cause.
var proxyConnectHints = map[httpclient.ProxyConnectReason]string{
	httpclient.ProxyAuthRequired: "the proxy did not accept knell's login: check the login in HTTPS_PROXY and the proxy's accepted methods",
	httpclient.ProxyRefused:      "the proxy would not open the tunnel to the webhook host: check the proxy's rules, and that HTTPS_PROXY names a proxy of that kind",
	httpclient.ProxyUnavailable:  "the proxy could not reach the webhook host or failed on its side: check the proxy and its route to the webhook",
	httpclient.ProxyDialFailed:   "the connection to the proxy failed or closed before the tunnel was up: check the host and port in HTTPS_PROXY",
	httpclient.ProxyLookupFailed: "the proxy's host name did not resolve: check the host in HTTPS_PROXY",
	httpclient.ProxyTLSFailed:    "the TLS handshake with the proxy failed: check its certificate, or use http:// if it speaks plain HTTP",
}

// proxyConnectPhrase is the transport phrase for a failed proxy tunnel,
// naming the reason by its fixed label. A reason httpclient adds later keeps
// the generic hint until it is named here.
func proxyConnectPhrase(reason httpclient.ProxyConnectReason) string {
	hint, ok := proxyConnectHints[reason]
	if !ok {
		hint = "check HTTPS_PROXY"
	}
	return "webhook transport failed at the outbound proxy (" + reason.String() + "): " + hint
}

// transportError is a transport failure whose message is knell's alone and
// whose chain holds no byte of the cause: errors.Is answers for cancellation and
// deadline, and errors.AsType finds httpclient's redirect refusal with its Reason
// and no Origin.
type transportError struct {
	redirect *httpclient.RedirectRefusedError
	phrase   string
	canceled bool
	deadline bool
}

func (e transportError) Error() string { return e.phrase }

func (e transportError) Is(target error) bool {
	return (e.canceled && target == context.Canceled) ||
		(e.deadline && target == context.DeadlineExceeded)
}

func (e transportError) Unwrap() error {
	if e.redirect == nil {
		return nil
	}
	return e.redirect
}

// attempt posts body once. Every error it returns is URL-free by construction.
func (d *Discord) attempt(ctx context.Context, body []byte) error {
	req, reqErr := http.NewRequestWithContext(ctx, http.MethodPost, d.url.Reveal(), bytes.NewReader(body))
	if reqErr != nil {
		// The raw error would embed the URL; report the cause only.
		return fmt.Errorf("building webhook request: %w", httpclient.LogSafeError(reqErr))
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", userAgent)
	req.URL.RawQuery = withWait(req.URL.RawQuery)
	resp, doErr := d.client.Do(req) //nolint:bodyclose // closed via the deferred httpclient.DrainClose below
	if doErr != nil {
		return safeTransportError(doErr)
	}
	// Drain up to 64 KiB and close so the connection can be reused.
	defer httpclient.DrainClose(resp.Body)
	return deliveryError(resp, d.url)
}

// withWait sets wait=true in a webhook URL's query. Without it Discord answers
// 204 even for a message it does not save
// (https://docs.discord.com/developers/resources/webhook#execute-webhook).
// Every other pair keeps its bytes, since re-encoding the query would drop or
// rewrite some of the keys a relay can carry there.
func withWait(query string) string {
	if query == "" {
		return "wait=true"
	}
	pairs := slices.DeleteFunc(strings.Split(query, "&"), func(pair string) bool {
		key, _, _ := strings.Cut(pair, "=")
		name, _ := url.QueryUnescape(key)
		return name == "wait"
	})
	return strings.Join(append(pairs, "wait=true"), "&")
}

// deliveryError is nil for exactly 2xx, otherwise CheckStatus's typed error and
// knell's safe detail. The webhook
// URL's components are split out only here, on a rejection, so no plain copy
// of them outlives the call.
func deliveryError(resp *http.Response, webhookURL masked.Secret) error {
	statusErr := httpclient.CheckStatus(resp)
	if statusErr == nil {
		return nil
	}
	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		// A 3xx reaches here only because the hop was not followed; neither the
		// Location nor the request URL is included, since for a webhook the
		// path is the credential.
		return fmt.Errorf(
			"%w: redirect or other 3xx response was not followed, nothing was delivered (put the URL of an endpoint that answers the POST with a 2xx response in DISCORD_WEBHOOK_URL, or in the secret file named by DISCORD_WEBHOOK_URL_FILE)",
			statusErr,
		)
	}
	detail := statusDetail(resp.Body, urlComponents(webhookURL.Reveal()))
	if detail != "" {
		return fmt.Errorf("%w%s", statusErr, detail)
	}
	return statusErr
}

// statusDetail renders what a rejected response adds to its status code:
// Discord's numeric "code" field, and which of knell's own payload fields it
// blamed. The empty string means the status is the whole verdict. A code or
// field path equal to one of echoes, the configured URL's components, is not
// published.
func statusDetail(body io.Reader, echoes []string) string {
	// One byte past the cap, so an over-cap body is detectable and dropped
	// instead of being decoded as a whole one.
	detail, readErr := io.ReadAll(io.LimitReader(body, maxErrorBodyBytes+1))
	if readErr != nil || len(detail) > maxErrorBodyBytes {
		return ""
	}
	code, blamed, ok := discordError(detail)
	if !ok {
		return ""
	}
	rendered := ": unrecognized Discord error code"
	if slices.Contains(discordCodes, code) && !echoed(strconv.Itoa(code), echoes) {
		rendered = fmt.Sprintf(": Discord error code %d", code)
	}
	if fields := blamedFields(blamed, echoes); fields != "" {
		rendered += " [" + fields + "]"
	}
	return rendered
}

// discordCodes are the JSON error codes Discord documents that a webhook
// execution can answer with
// (https://discord.com/developers/docs/topics/opcodes-and-status-codes#json).
// The endpoint answering the POST holds the whole webhook URL, so a number
// outside this list could be a credential it echoed and is never published.
var discordCodes = []int{
	0, 10003, 10015, 10016, 20028, 40004, 40005, 40006, 40333, 50001, 50006, 50008,
	50013, 50027, 50035, 50083, 50109, 160005, 220001, 220002, 220003, 220004,
}

// discordError reports the numeric error code of a rejected response body and
// its "errors" object, still undecoded. Only the code is bound to a value this
// package formats; every other text field stays in the raw bytes. The code is
// decoded on its own, so a JSON number that is not an int (out of range, a
// fraction, an exponent) reports unrecognizedCode and keeps the blamed fields.
// A missing, null or non-number code means the body is not Discord's.
func discordError(body []byte) (code int, blamed json.RawMessage, ok bool) {
	var parsed struct {
		Code   json.RawMessage `json:"code"`
		Errors json.RawMessage `json:"errors"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return 0, nil, false
	}
	var number json.Number
	if len(parsed.Code) == 0 || string(parsed.Code) == "null" || parsed.Code[0] == '"' ||
		json.Unmarshal(parsed.Code, &number) != nil {
		return 0, nil, false
	}
	code, err := strconv.Atoi(number.String())
	if err != nil {
		code = unrecognizedCode
	}
	return code, parsed.Errors, true
}

// unrecognizedCode stands for a numeric code that is not an int. It is outside
// discordCodes, so it renders as unrecognized.
const unrecognizedCode = -1

// blamedFields names which of knell's own payload fields Discord rejected, as
// dotted paths carrying the form code reported at each. A value is published
// only after it is proved equal to one of this package's own literals, a
// formCodes entry or a short index; anything else is DROPPED rather than
// rewritten, because a sanitizer that substitutes runes in remote text can
// assemble a credential out of bytes a needle would have missed. Control
// characters and newlines are therefore impossible by construction.
func blamedFields(blamed json.RawMessage, echoes []string) string {
	var root map[string]any
	if len(blamed) == 0 || json.Unmarshal(blamed, &root) != nil {
		return ""
	}
	w := blameList{echoes: echoes}
	w.walk(root, "", 0)
	if w.dropped {
		w.entries = append(w.entries, truncatedEntry)
	}
	return strings.Join(w.entries, "; ")
}

// truncatedEntry is the last entry of a list either cap cut short.
const truncatedEntry = "truncated"

// blameList accumulates the published paths under the entry-count and
// total-length caps.
type blameList struct {
	echoes  []string
	entries []string
	runes   int
	dropped bool
}

// add records one entry, or marks the list truncated and accepts nothing more.
// The truncation marker's own cost is always reserved, so a list that ends up
// cut still fits maxErrorDetailRunes.
func (w *blameList) add(entry string) {
	const separator = 2 // "; "
	const reserved = len(truncatedEntry) + separator
	if w.dropped {
		return
	}
	cost := len([]rune(entry))
	if w.runes > 0 {
		cost += separator
	}
	if len(w.entries) >= maxErrorFields || w.runes+cost+reserved > maxErrorDetailRunes {
		w.dropped = true
		return
	}
	w.entries = append(w.entries, entry)
	w.runes += cost
}

// walk descends one level of Discord's recursive errors object. Keys are
// sorted so one body always renders one line: map order would otherwise make
// the detail nondeterministic and untestable.
func (w *blameList) walk(fields map[string]any, path string, depth int) {
	if depth >= maxErrorFieldDepth {
		return
	}
	for _, key := range slices.Sorted(maps.Keys(fields)) {
		if w.dropped {
			return
		}
		if key == "_errors" {
			w.addBlame(path, fields[key])
			continue
		}
		if child, ok := fields[key].(map[string]any); ok {
			w.walk(child, joinPath(path, w.pathToken(key)), depth+1)
		}
	}
}

// addBlame records the path an _errors array blames, plus the first entry's
// code when formCodes lists it. A path, code or path-and-code entry equal to a
// component of the configured URL is withheld: the path renders as "?" and a
// dropped code costs the code only.
func (w *blameList) addBlame(path string, reported any) {
	list, ok := reported.([]any)
	if !ok || len(list) == 0 {
		return
	}
	entry := path
	if entry == "" {
		// Discord's whole-message form: the errors object blames no field.
		entry = "_errors"
	}
	if echoed(entry, w.echoes) {
		entry = "?"
	}
	first, _ := list[0].(map[string]any)
	if code, ok := first["code"].(string); ok && slices.Contains(formCodes, code) &&
		!echoed(code, w.echoes) && !echoed(entry+": "+code, w.echoes) {
		entry += ": " + code
	}
	w.add(entry)
}

func joinPath(path, token string) string {
	if path == "" {
		return token
	}
	return path + "." + token
}

// blamedFieldNames are the field names knell's own payload can be blamed for,
// sorted for slices.Contains readability. Publishing a key only after proving
// it equals one of these leaks membership, not content.
var blamedFieldNames = []string{
	"allowed_mentions", "color", "content", "description", "embeds",
	"fields", "inline", "name", "parse", "timestamp", "title", "value",
}

// pathToken renders one JSON key of the errors object, or "?" for a key this
// package's payload cannot have produced or one equal to a component of the
// configured URL, which may be the credential.
func (w *blameList) pathToken(key string) string {
	if (slices.Contains(blamedFieldNames, key) || isShortIndex(key)) && !echoed(key, w.echoes) {
		return key
	}
	return "?"
}

// isShortIndex reports whether key is an index into a payload with one embed
// and at most 25 fields.
func isShortIndex(key string) bool {
	if key == "" || len(key) > 2 {
		return false
	}
	for _, r := range key {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// formCodes are the _errors[].code values knell's payload can be refused
// with: its strings' length bounds, a missing field, the allowed_mentions
// choices, the colour's range and the timestamp's format. Discord keeps no
// complete list (https://discord.com/developers/docs/reference#error-messages),
// so an unlisted code is dropped like any other remote text.
var formCodes = []string{
	"BASE_TYPE_BAD_LENGTH", "BASE_TYPE_CHOICES", "BASE_TYPE_MAX_LENGTH",
	"BASE_TYPE_MIN_LENGTH", "BASE_TYPE_REQUIRED", "DATE_TIME_TYPE_PARSE",
	"MAX_EMBED_SIZE_EXCEEDED", "NUMBER_TYPE_COERCE", "NUMBER_TYPE_MAX",
	"NUMBER_TYPE_MIN",
}
