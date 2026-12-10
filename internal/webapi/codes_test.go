package webapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/cplieger/go/errcode"
	"github.com/cplieger/go/httpserver/v3"
	"github.com/cplieger/go/httpserver/v3/httpservertest"
)

// The package writes exactly codeSpecs plus the httpserver codes it answers
// itself, and every code it writes reaches the client with a remediation.
func TestCodeSpecs_matchSource(t *testing.T) {
	lib := httpserver.CodeSpecs()
	written := make(map[errcode.Code]errcode.Spec, len(codeSpecs))
	for code, s := range codeSpecs {
		written[code] = errcode.Spec{Status: s.Status, Remediation: s.Remediation, NoEffect: s.NoEffect}
	}
	// httpserver's host policy writes host_not_allowed; codeSpecs only words it.
	delete(written, hostNotAllowed)
	for _, code := range []errcode.Code{"method_not_allowed", "too_many_auth_failures"} {
		written[code] = lib[code]
	}
	httpservertest.CheckCodeSpecs(t, ".", written)
	for code := range written {
		if spec, ok := catalog.Lookup(code); !ok || spec.Remediation == "" {
			t.Errorf("catalog has no remediation for %q", code)
		}
	}
}

// A refusal answers the catalog's status and remediation whatever status the
// writer passed, and the host refusal names ALLOWED_HOSTS in its remediation.
func TestErrorsAnswerTheCatalog(t *testing.T) {
	for code, want := range map[errcode.Code]int{"unknown_beat": http.StatusNotFound, hostNotAllowed: http.StatusForbidden} {
		rec := httptest.NewRecorder()
		Errors(rec, httptest.NewRequest(http.MethodPost, "/beat/x", nil), http.StatusTeapot, code, "refused")
		var body httpserver.ErrorResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || rec.Code != want || body.Code != code || body.Remediation == "" || body.RequestID == "" {
			t.Errorf("Errors(%s) = %d %s, want %d with a remediation and a request id", code, rec.Code, rec.Body.String(), want)
		}
		if code == hostNotAllowed && !strings.Contains(body.Remediation, "ALLOWED_HOSTS") {
			t.Errorf("host refusal remediation = %q, want it to name ALLOWED_HOSTS", body.Remediation)
		}
	}
}
