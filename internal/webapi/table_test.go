package webapi

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"

	"github.com/cplieger/go/httpwire/httpwiretest"
	"github.com/cplieger/knell/docs"
)

func TestContract(t *testing.T) {
	api, err := newAPI(&fakeBeater{known: map[string]bool{"api": true}}, depsFor(testBeatToken, "api"))
	if err != nil {
		t.Fatal(err)
	}
	get := func(path string) *http.Request { return httptest.NewRequest(http.MethodGet, path, nil) }
	httpwiretest.Contract(t, api, []httpwiretest.Case{
		{Row: "beats.ping", Request: newBeatRequest(http.MethodPost, beatPath("api"), nil)},
		{Row: "document.get", Request: get("/api/openapi.json")},
		{Row: "document.reference", Request: get("/api/reference")},
		{Row: "document.api_catalog", Request: get("/.well-known/api-catalog")},
	})
}

// TestLinkHeaderOnEveryAnswer pins RFC 8631's links to the API's
// description on every answer the API writes, refusals and misses included,
// so a sender holding any answer can find the document.
func TestLinkHeaderOnEveryAnswer(t *testing.T) {
	const (
		desc = `</api/openapi.json>; rel="service-desc"; type="application/json"`
		doc  = `</api/reference>; rel="service-doc"; type="text/html"`
	)
	h := newTestHandler(&fakeBeater{known: map[string]bool{"api": true}}, testBeatToken)
	for name, tc := range map[string]struct {
		method, path, auth string
		want               int
	}{
		"recorded ping":    {http.MethodPost, beatPath("api"), "Bearer " + testBeatToken, http.StatusNoContent},
		"refused token":    {http.MethodPost, beatPath("api"), "Bearer wrong", http.StatusUnauthorized},
		"unknown beat":     {http.MethodPost, beatPath("ghost"), "Bearer " + testBeatToken, http.StatusNotFound},
		"miss":             {http.MethodPost, "/beat/api", "Bearer " + testBeatToken, http.StatusNotFound},
		"wrong method":     {http.MethodGet, beatPath("api"), "Bearer " + testBeatToken, http.StatusMethodNotAllowed},
		"document":         {http.MethodGet, "/api/openapi.json", "", http.StatusOK},
		"reference":        {http.MethodGet, "/api/reference", "", http.StatusOK},
		"api catalog read": {http.MethodGet, "/.well-known/api-catalog", "", http.StatusOK},
	} {
		t.Run(name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.path, nil)
			if tc.auth != "" {
				req.Header.Set("Authorization", tc.auth)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Fatalf("status = %d, want %d (body %s)", rec.Code, tc.want, rec.Body.String())
			}
			link := strings.Join(rec.Header().Values("Link"), ", ")
			if !strings.Contains(link, desc) || !strings.Contains(link, doc) {
				t.Errorf("Link = %q, want %s and %s", link, desc, doc)
			}
		})
	}
}

// TestReferenceCSP pins the reference page's policy through the whole
// chain: SecurityHeaders runs first, so the page's own policy must be the
// one that reaches the browser, admitting no script and only the page's one
// stylesheet by its CSP3 hash-source.
func TestReferenceCSP(t *testing.T) {
	h := newTestHandler(&fakeBeater{}, testBeatToken)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/reference", nil))
	if rec.Code != http.StatusOK || !bytes.Equal(rec.Body.Bytes(), docs.Reference) {
		t.Fatalf("GET /api/reference = %d, want 200 with the committed page", rec.Code)
	}
	styles := regexp.MustCompile(`(?s)<style>(.*?)</style>`).FindAllSubmatch(docs.Reference, -1)
	if len(styles) != 1 {
		t.Fatalf("the committed page holds %d <style> elements, want 1", len(styles))
	}
	sum := sha256.Sum256(styles[0][1])
	csp := rec.Header().Get("Content-Security-Policy")
	for _, want := range []string{"default-src 'none'", "style-src 'sha256-" + base64.StdEncoding.EncodeToString(sum[:]) + "'"} {
		if !strings.Contains(csp, want) {
			t.Errorf("Content-Security-Policy = %q, want it to hold %q", csp, want)
		}
	}
	for _, refused := range []string{"script-src", "'unsafe-inline'"} {
		if strings.Contains(csp, refused) {
			t.Errorf("Content-Security-Policy = %q, want no %s", csp, refused)
		}
	}
}
