package webapi

import (
	"net/http"

	"github.com/cplieger/go/errcode"
	"github.com/cplieger/go/httpserver/v3"
	"github.com/cplieger/go/httpwire"
	"github.com/cplieger/knell/internal/obs"
)

const (
	codeUnauthorized   errcode.Code = "unauthorized"
	codeBeatNotAllowed errcode.Code = "beat_not_allowed"
	codeUnknownBeat    errcode.Code = "unknown_beat"
	codeShuttingDown   errcode.Code = "shutting_down"
)

// codeSpecs are the codes knell answers that no library lists;
// httpservertest.CheckCodeSpecs holds them to the source. None of the refused requests recorded anything, so each
// is safe to resend once fixed. The guard's codes are PreLookup, as httpwire
// requires of every code a guard declares.
var codeSpecs = map[errcode.Code]httpwire.Spec{
	codeUnauthorized:   {Status: http.StatusUnauthorized, Remediation: "Send a token from BEAT_TOKENS as Authorization: Bearer <token>.", NoEffect: true, PreLookup: true},
	codeBeatNotAllowed: {Status: http.StatusForbidden, Remediation: "Send the token whose BEAT_TOKENS line names this beat, or add the beat to that line.", NoEffect: true, PreLookup: true},
	codeUnknownBeat:    {Status: http.StatusNotFound, Remediation: "Check the beat id in the URL against BEATS.", NoEffect: true, PreLookup: true},
	codeShuttingDown:   {Status: http.StatusServiceUnavailable, Remediation: "Send the ping again once knell has restarted.", NoEffect: true},
}

// GuardCodes are the codes the beat guard may answer for a row with Access a.
func GuardCodes(a httpwire.Access) []errcode.Code {
	if a.Class == httpwire.Public {
		return nil
	}
	return []errcode.Code{codeUnauthorized, codeBeatNotAllowed, codeUnknownBeat, httpwire.CodeTooManyAuthFailures}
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

var respond = catalog.Responder()

// Errors writes, through the catalog, the refusals the ping listener's
// middleware answers before the API (a refused Host, a non-canonical path, a
// recovered panic) and every refusal of the ops listener; the API writes its
// own. A refused Host, and a non-canonical path in the beats namespace before
// or after cleaning, are also counted by reason.
func Errors(w http.ResponseWriter, r *http.Request, status int, code errcode.Code, msg string) {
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
