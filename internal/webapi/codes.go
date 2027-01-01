package webapi

import (
	"net/http"
	"time"

	"github.com/cplieger/go/core/errcode"
	"github.com/cplieger/go/httpserver/v3"
	"github.com/cplieger/go/httpwire"
	"go.escarcelle.dev/tocsin/internal/obs"
)

const (
	codeUnauthorized    errcode.Code = "unauthorized"
	codeBeatNotAllowed  errcode.Code = "beat_not_allowed"
	codeUnknownBeat     errcode.Code = "unknown_beat"
	codeShuttingDown    errcode.Code = "shutting_down"
	codeFailureThrottle errcode.Code = "too_many_token_failures"
)

// codeSpecs are the codes tocsin answers that no library lists;
// httpservertest.CheckCodeSpecs holds them to the source. The guard's codes
// are PreLookup, as httpwire requires of every code a guard declares. Every
// refusal but the throttle's recorded nothing, so it is NoEffect and safe to
// resend once fixed. The throttle's code is not NoEffect: behind it a ping
// whose token covers its beat is still recorded within the token's rate.
var codeSpecs = map[errcode.Code]httpwire.Spec{
	codeUnauthorized:    {Status: http.StatusUnauthorized, Remediation: "Send a token from TOCSIN_BEAT_TOKENS as Authorization: Bearer <token>.", NoEffect: true, PreLookup: true},
	codeBeatNotAllowed:  {Status: http.StatusForbidden, Remediation: "Send the token whose TOCSIN_BEAT_TOKENS line names this beat, or add the beat to that line.", NoEffect: true, PreLookup: true},
	codeUnknownBeat:     {Status: http.StatusNotFound, Remediation: "Check the beat id in the URL against BEATS.", NoEffect: true, PreLookup: true},
	codeShuttingDown:    {Status: http.StatusServiceUnavailable, Remediation: "Send the ping again once tocsin has restarted.", NoEffect: true},
	codeFailureThrottle: {Status: http.StatusTooManyRequests, Remediation: "Wait for Retry-After, then send a token from TOCSIN_BEAT_TOKENS that covers the beat.", RetryAfter: time.Second, PreLookup: true},
}

// GuardCodes are the codes the beat guard may answer for a row with Access a.
func GuardCodes(a httpwire.Access) []errcode.Code {
	if a.Class == httpwire.Public {
		return nil
	}
	return []errcode.Code{codeUnauthorized, codeBeatNotAllowed, codeUnknownBeat, codeFailureThrottle}
}

const (
	hostNotAllowed   errcode.Code = "host_not_allowed"
	nonCanonicalPath errcode.Code = "non_canonical_path"
)

// catalog is every code both listeners answer, with its status and
// remediation. Its codes are program data, so a refusal is a bug in this file
// and stops the process at start.
var catalog = func() *httpwire.Catalog {
	c, err := httpwire.NewCatalog(codeSpecs, httpwire.PlainSpecs(httpserver.HostRefusalSpecs("ALLOWED_HOSTS")))
	if err != nil {
		panic(err)
	}
	return c
}()

// errorsThrough writes through respond the refusals the httpserver writers in
// front of an API answer (a refused Host, a non-canonical path, a recovered
// panic), counting a refused Host, and a non-canonical path in the beats
// namespace before or after cleaning, by reason. New passes the ping API's
// responder, so a refusal of a path the API claims carries its Wire-Version;
// OpsErrors passes the catalog's.
func errorsThrough(respond httpserver.ErrorResponder) httpserver.ErrorResponder {
	return func(w http.ResponseWriter, r *http.Request, status int, code errcode.Code, msg string) {
		switch code {
		case hostNotAllowed:
			obs.RecordPreRouteRefusal(obs.RefusalHostNotAllowed)
		case nonCanonicalPath:
			// A request can enter the namespace only after cleaning
			// (//api/beats/a/ping), so both the raw and the cleaned path are checked.
			if clean, _ := httpserver.CanonicalRequestPath(r.URL.Path); inBeatsNamespace(r.URL.Path) || inBeatsNamespace(clean) {
				obs.RecordPreRouteRefusal(obs.RefusalNonCanonicalBeatPath)
			}
		}
		respond(w, r, status, code, msg)
	}
}

// OpsErrors writes, through the catalog, the refusals the ops listener's
// writers answer; that listener serves no API, so none carries a
// Wire-Version. Its health handlers write their own verdicts.
func OpsErrors() httpserver.ErrorResponder {
	return errorsThrough(httpwire.ListenerResponder(catalog))
}
