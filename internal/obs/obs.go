// Package obs defines knell's Prometheus metrics and the registry that
// serves them: package-level singletons registered once at init, exposition
// prefix "knell_". The registry and the collectors are unexported, so a caller
// cannot register, rename or delete a series, nor write a raw label position.
//
// Keeping the beat label bounded is the CALLER's contract: internal/config
// validates every id against [A-Za-z0-9][A-Za-z0-9_-]{0,63} and caps the beat
// count at 64, and internal/watch is the only production caller.
package obs

import (
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cplieger/go/measure/v3"
)

// beatLabel names the watched beat on per-beat metrics; kindLabel names the
// notification kind on the delivery counters; reasonLabel names the cause on
// the pre-route refusal and auth failure counters.
const (
	beatLabel    = "beat"
	kindLabel    = "kind"
	serviceLabel = "service"
	reasonLabel  = "reason"
	methodLabel  = "method"
	pathLabel    = "path"
	statusLabel  = "status"
)

// Kind distinguishes notification label values from runtime strings; use the
// constants below and keep notificationKinds in sync.
type Kind string

// The notification kinds are the legal values of kindLabel on the sent, failed
// and dropped counters. They count MESSAGES: KindHistory moves by one for a
// notice covering any number of ended outages.
const (
	KindMissing   Kind = "missing"
	KindRecovered Kind = "recovered"
	KindHistory   Kind = "history"
)

// notificationKinds is the declared list of kindLabel and the HELP kind list:
// measure seeds every counter series at 0 for each kind and panics on a kind
// outside it, so add every new Kind constant here.
var notificationKinds = []Kind{KindMissing, KindRecovered, KindHistory}

var notificationKindsText = joinLabelValues(notificationKinds)

// Refusal distinguishes pre-route refusal reason values from runtime strings;
// use the constants and keep refusalReasons in sync.
type Refusal string

// The refusal reasons are the legal values of reasonLabel, naming the CAUSE
// rather than the status code (already visible on http_requests_total).
const (
	// RefusalNonCanonicalBeatPath is a spelling under /api/beats that
	// httpserver.CanonicalPaths refuses 400 non_canonical_path.
	RefusalNonCanonicalBeatPath Refusal = "non_canonical_beat_path"
	// RefusalHostNotAllowed is a request whose Host is not in ALLOWED_HOSTS.
	RefusalHostNotAllowed Refusal = "host_not_allowed"
)

// refusalReasons is the declared list of reasonLabel on
// pre_route_refusals_total and its HELP reason list: measure seeds each reason
// at 0 and panics on a reason outside it, so add every new Refusal constant
// here.
var refusalReasons = []Refusal{RefusalNonCanonicalBeatPath, RefusalHostNotAllowed}

var refusalReasonsText = joinLabelValues(refusalReasons)

// AuthReason distinguishes auth failure reason values from runtime strings;
// use the constants and keep authReasons in sync.
type AuthReason string

// The auth failure reasons are the legal values of reasonLabel on
// auth_failures_total.
const (
	// AuthInvalidToken is a ping whose token matches no configured token.
	AuthInvalidToken AuthReason = "invalid_token"
	// AuthBeatNotAllowed is a ping whose token is valid for other beats only.
	AuthBeatNotAllowed AuthReason = "beat_not_allowed"
	// AuthThrottled is a ping answered 429 whose token did not cover its beat.
	AuthThrottled AuthReason = "throttled"
)

// authReasons is the declared list of reasonLabel on auth_failures_total and
// its HELP reason list: measure seeds each reason at 0 and panics on a reason
// outside it, so add every new AuthReason constant here.
var authReasons = []AuthReason{AuthInvalidToken, AuthBeatNotAllowed, AuthThrottled}

var authReasonsText = joinLabelValues(authReasons)

// labelValues returns a closed label vocabulary as the strings measure
// declares. Generic over the string-kinded label types so every vocabulary is
// declared and advertised alike.
func labelValues[T ~string](values []T) []string {
	parts := make([]string, len(values))
	for i, v := range values {
		parts[i] = string(v)
	}
	return parts
}

// joinLabelValues renders a closed label vocabulary for a HELP string.
func joinLabelValues[T ~string](values []T) string {
	return strings.Join(labelValues(values), ", ")
}

// registry serves every registered metric plus the Go and process metrics on
// /metrics; Handler is its only exported view.
var registry = measure.NewRegistry("knell")

// beatFresh reports per beat whether its observed silence is within its
// deadline. Silence runs from process start until the first ping, so a beat
// nothing has pinged reads 1 for its first deadline.
var beatFresh = measure.NewLabeledGauge(
	"beat_fresh",
	"Whether the beat's observed silence is within its deadline (1 = fresh, 0 = overdue; silence runs from process start until the first ping).",
	measure.UnitNone,
	[]string{beatLabel},
)

// beatLastSeen is the Unix timestamp of each beat's last accepted ping. Until
// a first ping arrives it carries the process start time.
var beatLastSeen = measure.NewLabeledGauge(
	"beat_last_seen_timestamp_seconds",
	"Unix timestamp of the beat's last accepted ping (process start until the first ping).",
	measure.UnitSeconds,
	[]string{beatLabel},
)

// beatDeadline is each configured beat's silence deadline in seconds. It is
// configuration, not state: it lets an operator see how long until an overdue
// beat fires and whether multiple observers agree on the deadline.
var beatDeadline = measure.NewLabeledGauge(
	"beat_deadline_seconds",
	"Configured silence deadline per beat, in seconds.",
	measure.UnitSeconds,
	[]string{beatLabel},
)

// beatsReceived counts accepted pings per beat. Unknown ids are rejected and
// deliberately not counted.
var beatsReceived = measure.NewLabeledCounter(
	"beats_received_total",
	"Accepted pings per beat (unknown ids are rejected and not counted).",
	measure.UnitCount,
	[]string{beatLabel},
)

// beatOutages counts detected outages per beat: one increment per deadline
// crossing at detection time, independent of delivery.
var beatOutages = measure.NewLabeledCounter(
	"beat_outages_total",
	"Detected outages per beat: one increment per deadline crossing detected, independent of notification delivery.",
	measure.UnitCount,
	[]string{beatLabel},
)

// outageRecordsDropped counts outage records discarded for good per beat and
// service: one increment per outage that ended while the beat's list of ended
// outages for that service was full, so no notice for it will ever arrive there.
var outageRecordsDropped = measure.NewLabeledCounter(
	"outage_records_dropped_total",
	"Ended-outage records discarded per beat and service because the queue was full; no notice for them will ever arrive there.",
	measure.UnitCount,
	[]string{beatLabel, serviceLabel},
)

// notificationsSent counts delivered notices, by service and kind: one increment
// per delivered message.
var notificationsSent = measure.NewLabeledCounter(
	"notifications_sent_total",
	"Notices delivered, by service and kind ("+notificationKindsText+"); one per delivered message.",
	measure.UnitCount,
	[]string{serviceLabel, kindLabel},
	measure.WithValues(kindLabel, labelValues(notificationKinds)...),
)

// notificationsFailed counts delivery attempts that failed. The notice is tried
// again as long as knell runs.
var notificationsFailed = measure.NewLabeledCounter(
	"notifications_failed_total",
	"Delivery attempts that failed, by service and kind ("+notificationKindsText+"); knell tries the notice again.",
	measure.UnitCount,
	[]string{serviceLabel, kindLabel},
	measure.WithValues(kindLabel, labelValues(notificationKinds)...),
)

// oldestWait is a length and no date, so the alert rule needs no clock that
// agrees with knell's.
var oldestWait = measure.NewLabeledGauge(
	"notifications_oldest_wait_seconds",
	"How long the oldest notice has waited to arrive, by service; 0 when none waits.",
	measure.UnitSeconds,
	[]string{serviceLabel},
)

// stateSaved is registered by InitState alone, so without a state folder there is
// no series to alert on.
var stateSaved = measure.NewGauge(
	"state_saved_timestamp_seconds",
	"Unix timestamp of the last successful write of the state file, 0 before the first; absent when no state folder is mounted.",
	measure.UnitSeconds,
)

// preRouteRefusals counts requests knell refuses before the mux routes, by
// reason: none of these is nameable on httpRequests, which buckets them all
// as "unmatched" beside scanner traffic. A diagnostic, not an alert source.
var preRouteRefusals = measure.NewLabeledCounter(
	"pre_route_refusals_total",
	"Requests refused before the mux routes, by reason ("+refusalReasonsText+"); a diagnostic for a missing beat, not an alert source.",
	measure.UnitCount,
	[]string{reasonLabel},
	measure.WithValues(reasonLabel, labelValues(refusalReasons)...),
)

// authFailures counts pings refused for their credential, and pings without
// a covering credential answered 429 by the failure limiter.
var authFailures = measure.NewLabeledCounter(
	"auth_failures_total",
	"Pings refused for their credential, and pings without a covering credential answered 429 by the failure limit, by reason ("+authReasonsText+"); a refused credential never counts toward a beat.",
	measure.UnitCount,
	[]string{reasonLabel},
	measure.WithValues(reasonLabel, labelValues(authReasons)...),
)

// beatsRecordedWhileThrottled counts valid pings recorded behind a 429.
var beatsRecordedWhileThrottled = measure.NewLabeledCounter(
	"beats_recorded_while_throttled_total",
	"Valid pings recorded although knell answered them 429, because their client address, or every address not trusted, was throttled.",
	measure.UnitCount,
	[]string{beatLabel},
)

// httpRequests counts every served HTTP request by matched route template,
// method and status. It is the only view of a 400, 404, 405 or 503 ping; refused
// tokens also move authFailures.
var httpRequests = measure.NewLabeledCounter(
	"http_requests_total",
	"Served HTTP requests by matched route template, method and status. Series are not pre-minted, so a status series is born with its first request and increase() cannot see that first event; alert on the absolute value (status=401 > 0), which latches until restart.",
	measure.UnitCount,
	[]string{methodLabel, pathLabel, statusLabel},
)

// listenerAcceptErrors counts failed accepts on the ping listener, which
// net/http retries with backoff. The operations listener is not counted: a
// wedged one shows as up == 0.
var listenerAcceptErrors = measure.NewCounter(
	"listener_accept_errors_total",
	"Failed accepts on the ping listener, which retries them; a shutdown's close is not counted.",
	measure.UnitCount,
)

// httpDuration observes served-request latency across the whole surface. It
// is deliberately unlabelled: a labelled histogram would multiply bucket
// series per route for no operator question on a three-route surface.
var httpDuration = measure.NewHistogram(
	"http_request_duration_seconds",
	"Served HTTP request duration in seconds.",
	measure.UnitSeconds,
)

// buildInfo is the build_info series a rule joins on to scope a family every
// target serves (process_*, go_*) to knell without naming its job.
var buildInfo = measure.NewInfo(
	"build_info",
	"Always 1; the version label is the version of the running knell build.",
	[]string{"version"},
)

func init() {
	registry.MustRegister(
		beatFresh,
		beatLastSeen,
		beatDeadline,
		beatsReceived,
		beatOutages,
		outageRecordsDropped,
		notificationsSent,
		notificationsFailed,
		oldestWait,
		preRouteRefusals,
		authFailures,
		beatsRecordedWhileThrottled,
		httpRequests,
		httpDuration,
		listenerAcceptErrors,
		buildInfo,
	)
}

// Handler serves the Prometheus exposition: every registered metric plus the
// Go and process metrics. It is the only exported view of the registry, so a
// consumer can scrape the metrics but cannot mint, delete or re-register a
// series.
func Handler() http.Handler {
	return registry.Handler()
}

// InitBeat declares a configured beat at process start with start as its
// last-seen baseline, and pre-mints its per-beat counters at zero. This is
// the only place beat_deadline_seconds is written; SetBeatFresh is the
// gauge's own single door.
func InitBeat(id string, deadline time.Duration, start time.Time) {
	beatDeadline.Set(deadline.Seconds(), id)
	beatLastSeen.Set(float64(start.Unix()), id)
	beatsReceived.Add(0, id)
	beatOutages.Add(0, id)
	beatsRecordedWhileThrottled.Add(0, id)
}

// InitService mints a configured service's counters at zero.
func InitService(service string) {
	for _, kind := range notificationKinds {
		notificationsSent.Add(0, service, string(kind))
		notificationsFailed.Add(0, service, string(kind))
	}
	oldestWait.Set(0, service)
}

// InitOutageRecordsDropped mints the counter of the beat id and service at zero.
func InitOutageRecordsDropped(id, service string) {
	outageRecordsDropped.Add(0, id, service)
}

// RecordBeat records an accepted ping for id observed at now. The caller
// publishes under its own lock so concurrent pings cannot write the gauges
// out of state order.
func RecordBeat(id string, now time.Time) {
	beatsReceived.Inc(id)
	beatLastSeen.Set(float64(now.Unix()), id)
}

// SetBeatFresh publishes the quorum gauge for id. The freshness boundary
// belongs to the watch state machine; this is only its exposition.
func SetBeatFresh(id string, fresh bool) {
	if fresh {
		beatFresh.Set(1, id)
		return
	}
	beatFresh.Set(0, id)
}

// RecordOutage counts one detected outage for id, at detection time and
// independent of whether its notice is ever delivered.
func RecordOutage(id string) {
	beatOutages.Inc(id)
}

// RecordOutageRecordDropped counts one ended-outage record for id discarded
// for good because its queue for service was full. The still-ongoing overflow
// case, which loses nothing, must not come here.
func RecordOutageRecordDropped(id, service string) {
	outageRecordsDropped.Inc(id, service)
}

// RecordHTTP records one served HTTP request: its latency, and one increment
// on the method/path/status combination. method and path must be bounded by
// the route table and a closed method vocabulary. This series is not
// pre-minted, so alert on the absolute value rather than increase().
func RecordHTTP(method, path string, status int, d time.Duration) {
	measure.RecordHTTP(httpRequests, httpDuration, d, method, path, strconv.Itoa(status))
}

// SetBuildInfo publishes knell_build_info{version} at 1. Call it once at start.
func SetBuildInfo(version string) {
	buildInfo.Set(version)
}

// RecordAcceptError counts one failed accept on the HTTP listener.
func RecordAcceptError() {
	listenerAcceptErrors.Inc()
}

// RecordPreRouteRefusal counts one request refused before the mux routed it,
// under the reason knell refused it.
func RecordPreRouteRefusal(reason Refusal) {
	preRouteRefusals.Inc(string(reason))
}

// RecordAuthFailure counts one ping refused for reason.
func RecordAuthFailure(reason AuthReason) {
	authFailures.Inc(string(reason))
}

// RecordBeatRecordedWhileThrottled counts one valid ping for id recorded
// behind a 429.
func RecordBeatRecordedWhileThrottled(id string) {
	beatsRecordedWhileThrottled.Inc(id)
}

// RecordNotificationSent counts one notice of kind that service took.
func RecordNotificationSent(service string, kind Kind) {
	notificationsSent.Inc(service, string(kind))
}

// RecordNotificationFailed counts one attempt to bring service a notice of kind
// that failed.
func RecordNotificationFailed(service string, kind Kind) {
	notificationsFailed.Inc(service, string(kind))
}

// RecordOldestWait publishes how long the oldest notice for service has waited.
func RecordOldestWait(service string, long time.Duration) { oldestWait.Set(long.Seconds(), service) }

var initState = sync.OnceFunc(func() { registry.MustRegister(stateSaved) })

// InitState publishes the state file's gauge at zero, for a knell that has a
// state folder.
func InitState() { initState() }

// RecordStateSaved publishes the date of a successful write of the state file.
func RecordStateSaved(at time.Time) { stateSaved.Set(float64(at.Unix())) }
