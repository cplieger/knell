package notify

import (
	"strings"
	"testing"
)

// blamedList is the bracketed part of a rendered detail, or the empty string
// when the detail names no blamed field. The caps are declared on that list, so
// measuring the whole detail would charge them for knell's own prefix.
func blamedList(detail string) string {
	open := strings.Index(detail, "[")
	if open < 0 || !strings.HasSuffix(detail, "]") {
		return ""
	}
	return detail[open+1 : len(detail)-1]
}

// TestStatusDetailBoundsAHostileErrorObject drives statusDetail directly so
// each bound fails on its own. The response body is untrusted upstream input
// and its "errors" object is recursive, so a malformed or hostile one must
// produce a bounded, control-character-free line or none at all, never an
// echo of remote bytes and never an unbounded walk.
func TestStatusDetailBoundsAHostileErrorObject(t *testing.T) {
	t.Parallel()

	blames := func(code string) string { return `{"_errors":[{"code":"` + code + `"}]}` }
	// A long allowlisted path under top, so three entries pass the length cap
	// while staying under the entry cap.
	deep := func(top string) string {
		return `"` + top + `":{"allowed_mentions":{"allowed_mentions":{"allowed_mentions":` +
			blames("MAX_EMBED_SIZE_EXCEEDED") + `}}}`
	}

	for name, tc := range map[string]struct {
		body    string
		want    []string
		notWant []string
	}{
		// The walk stops before the deepest _errors, so nothing is published
		// from below the cap and the code is still reported.
		"nesting past the depth cap publishes no path": {
			body: `{"code":50035,"errors":{"embeds":{"0":{"fields":{"0":{"name":{"value":` +
				`{"title":{"description":` + blames("BASE_TYPE_REQUIRED") + `}}}}}}}}}`,
			want:    []string{"Discord error code 50035"},
			notWant: []string{"[", "BASE_TYPE_REQUIRED"},
		},
		"more blamed fields than the entry cap ends truncated": {
			body: `{"code":50035,"errors":{` +
				`"color":` + blames("BASE_TYPE_REQUIRED") + `,` +
				`"content":` + blames("BASE_TYPE_REQUIRED") + `,` +
				`"description":` + blames("BASE_TYPE_REQUIRED") + `,` +
				`"name":` + blames("BASE_TYPE_REQUIRED") + `,` +
				`"timestamp":` + blames("BASE_TYPE_REQUIRED") + `,` +
				`"title":` + blames("BASE_TYPE_REQUIRED") + `}}`,
			want:    []string{"Discord error code 50035", "color: BASE_TYPE_REQUIRED", "truncated]"},
			notWant: []string{"timestamp", "title"},
		},
		// Three entries clear the entry cap but not the length cap, so this
		// case fails only when the length cap is gone.
		"a list past the length cap ends truncated": {
			body: `{"code":50035,"errors":{` + deep("color") + `,` + deep("content") + `,` + deep("description") + `}}`,
			want: []string{
				"color.allowed_mentions.allowed_mentions.allowed_mentions: MAX_EMBED_SIZE_EXCEEDED",
				"truncated]",
			},
			notWant: []string{"description"},
		},
		"a key outside knell's own payload is published as a question mark": {
			body:    `{"code":50035,"errors":{"1234567890abcdef":` + blames("BASE_TYPE_REQUIRED") + `}}`,
			want:    []string{"[?: BASE_TYPE_REQUIRED]"},
			notWant: []string{"1234567890abcdef"},
		},
		"an index too wide for the payload is published as a question mark": {
			body:    `{"code":50035,"errors":{"embeds":{"123":` + blames("BASE_TYPE_REQUIRED") + `}}}`,
			want:    []string{"[embeds.?: BASE_TYPE_REQUIRED]"},
			notWant: []string{"123:"},
		},
		// A code is refused rather than rewritten, so a control character can
		// never reach the line: the path is still published.
		"a code carrying control characters is dropped": {
			body:    `{"code":50035,"errors":{"content":` + blames("BASE\\nTYPE\\r\\u0001") + `}}`,
			want:    []string{"[content]"},
			notWant: []string{"BASE"},
		},
		"a credential-shaped code is dropped": {
			body:    `{"code":50035,"errors":{"content":` + blames("n0tAcode_plainsegment") + `}}`,
			want:    []string{"[content]"},
			notWant: []string{"plainsegment", "n0tAcode"},
		},
		// A relay holding the whole URL can echo a path segment shaped like a
		// Discord code; only a listed code is ever published.
		"an unlisted code of Discord's shape is dropped": {
			body:    `{"code":50035,"errors":{"content":` + blames("BACKUP_RELAY_CANARY") + `}}`,
			want:    []string{"[content]"},
			notWant: []string{"BACKUP_RELAY_CANARY"},
		},
		"a listed code with a suffix is dropped": {
			body:    `{"code":50035,"errors":{"content":` + blames("BASE_TYPE_REQUIRED_X") + `}}`,
			want:    []string{"[content]"},
			notWant: []string{"BASE_TYPE_REQUIRED"},
		},
		"a listed code is published": {
			body: `{"code":50035,"errors":{"content":` + blames("BASE_TYPE_MAX_LENGTH") + `}}`,
			want: []string{"[content: BASE_TYPE_MAX_LENGTH]"},
		},
		"an unlisted top-level code is not published": {
			body:    `{"code":1401234567,"errors":{"content":` + blames("BASE_TYPE_REQUIRED") + `}}`,
			want:    []string{"unrecognized Discord error code [content: BASE_TYPE_REQUIRED]"},
			notWant: []string{"1401234567"},
		},
		"the unknown webhook service code is published": {
			body: `{"code":10016}`,
			want: []string{": Discord error code 10016"},
		},
		// Past int64, so only a decode of the code on its own keeps the fields.
		"an out-of-range code keeps the blamed fields": {
			body:    `{"code":9223372036854775808,"errors":{"content":` + blames("BASE_TYPE_MAX_LENGTH") + `}}`,
			want:    []string{"unrecognized Discord error code [content: BASE_TYPE_MAX_LENGTH]"},
			notWant: []string{"9223372036854775808"},
		},
		"a fractional code keeps the blamed fields": {
			body:    `{"code":50035.5,"errors":{"content":` + blames("BASE_TYPE_MAX_LENGTH") + `}}`,
			want:    []string{"unrecognized Discord error code [content: BASE_TYPE_MAX_LENGTH]"},
			notWant: []string{"50035"},
		},
		"an errors value that is not an object leaves the code alone": {
			body:    `{"code":50035,"errors":"remote prose about the request"}`,
			want:    []string{"Discord error code 50035"},
			notWant: []string{"[", "remote prose"},
		},
		"_errors at the root blames the whole message": {
			body: `{"code":50035,"errors":` + blames("BASE_TYPE_REQUIRED") + `}`,
			want: []string{"[_errors: BASE_TYPE_REQUIRED]"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			if len(tc.body) > maxErrorBodyBytes {
				t.Fatalf("setup: the body is %d bytes, past the %d-byte read cap, so it is dropped before the walk and this case asserts nothing", len(tc.body), maxErrorBodyBytes)
			}
			detail := statusDetail(strings.NewReader(tc.body), nil)
			for _, want := range tc.want {
				if !strings.Contains(detail, want) {
					t.Errorf("statusDetail = %q, want it to report %q", detail, want)
				}
			}
			for _, notWant := range tc.notWant {
				if strings.Contains(detail, notWant) {
					t.Errorf("statusDetail = %q, must not report %q", detail, notWant)
				}
			}
			for _, r := range detail {
				if r < 0x20 {
					t.Errorf("statusDetail = %q carries the control character %#U: an upstream string must not be able to forge log structure", detail, r)
				}
			}
			list := blamedList(detail)
			if runes := len([]rune(list)); runes > maxErrorDetailRunes {
				t.Errorf("statusDetail's blamed list is %d characters, want at most %d", runes, maxErrorDetailRunes)
			}
			if list == "" {
				return
			}
			// One entry over the cap is the truncation marker itself.
			if entries := strings.Split(list, "; "); len(entries) > maxErrorFields+1 {
				t.Errorf("statusDetail's blamed list has %d entries (%q), want at most %d plus the truncation marker", len(entries), list, maxErrorFields)
			}
		})
	}
}

// TestStatusDetailSuppressesACodeEchoingTheWebhookURL covers a relay that
// answers with a listed code equal to a component of the configured URL: the
// code may be the credential, so it is not published, while the same body
// against an unrelated URL still renders it.
func TestStatusDetailSuppressesACodeEchoingTheWebhookURL(t *testing.T) {
	t.Parallel()

	const unrelated = "https://discord.example/api/webhooks/1234567890/unrelatedsegment"
	for name, tc := range map[string]struct {
		webhookURL string
		body       string
		want       string
		notWant    string
	}{
		"form code equal to a path segment": {
			webhookURL: "https://discord.example/api/webhooks/1234567890/BASE_TYPE_REQUIRED",
			body:       `{"code":50035,"errors":{"content":{"_errors":[{"code":"BASE_TYPE_REQUIRED"}]}}}`,
			want:       ": Discord error code 50035 [content]",
			notWant:    "BASE_TYPE_REQUIRED",
		},
		"form code equal to a host label in another case": {
			webhookURL: "https://base_type_required.example/hooks/1",
			body:       `{"code":50035,"errors":{"content":{"_errors":[{"code":"BASE_TYPE_REQUIRED"}]}}}`,
			want:       ": Discord error code 50035 [content]",
			notWant:    "BASE_TYPE_REQUIRED",
		},
		"numeric code equal to a path segment": {
			webhookURL: "https://discord.example/api/webhooks/50035/plainsegment",
			body:       `{"code":50035,"errors":{"content":{"_errors":[{"code":"BASE_TYPE_REQUIRED"}]}}}`,
			want:       ": unrecognized Discord error code [content: BASE_TYPE_REQUIRED]",
			notWant:    "50035",
		},
		"numeric code equal to the port": {
			webhookURL: "https://discord.example:50035/hooks/1",
			body:       `{"code":50035}`,
			want:       ": unrecognized Discord error code",
			notWant:    "50035",
		},
		"numeric code equal to a query value": {
			webhookURL: "https://discord.example/hooks/1?wait=50035",
			body:       `{"code":50035}`,
			want:       ": unrecognized Discord error code",
			notWant:    "50035",
		},
		"numeric code equal to an encoded value behind a semicolon": {
			webhookURL: "https://relay.example/hooks/1?route=alerts;key=500%335",
			body:       `{"code":50035}`,
			want:       ": unrecognized Discord error code",
			notWant:    "50035",
		},
		"field name key equal to a path segment": {
			webhookURL: "https://discord.example/api/webhooks/1234567890/description",
			body:       `{"code":50035,"errors":{"embeds":{"0":{"description":{"_errors":[{"code":"BASE_TYPE_REQUIRED"}]}}}}}`,
			want:       ": Discord error code 50035 [embeds.0.?: BASE_TYPE_REQUIRED]",
			notWant:    "description",
		},
		"index key equal to a path segment": {
			webhookURL: "https://discord.example/api/webhooks/7/plainsegment",
			body:       `{"code":50035,"errors":{"embeds":{"7":{"title":{"_errors":[{"code":"BASE_TYPE_REQUIRED"}]}}}}}`,
			want:       ": Discord error code 50035 [embeds.?.title: BASE_TYPE_REQUIRED]",
			notWant:    "7",
		},
		"dotted path equal to a path segment": {
			webhookURL: "https://discord.example/api/webhooks/1234567890/embeds.0.title",
			body:       `{"code":50035,"errors":{"embeds":{"0":{"title":{"_errors":[{"code":"BASE_TYPE_REQUIRED"}]}}}}}`,
			want:       ": Discord error code 50035 [?: BASE_TYPE_REQUIRED]",
			notWant:    "embeds.0.title",
		},
		"whole-message path equal to a path segment": {
			webhookURL: "https://discord.example/api/webhooks/1234567890/_errors",
			body:       `{"code":50035,"errors":{"_errors":[{"code":"BASE_TYPE_REQUIRED"}]}}`,
			want:       ": Discord error code 50035 [?: BASE_TYPE_REQUIRED]",
			notWant:    "_errors",
		},
		"path and form code together equal to a path segment": {
			webhookURL: "https://discord.example/api/webhooks/1234567890/content:%20BASE_TYPE_REQUIRED",
			body:       `{"code":50035,"errors":{"content":{"_errors":[{"code":"BASE_TYPE_REQUIRED"}]}}}`,
			want:       ": Discord error code 50035 [content]",
			notWant:    "content: BASE_TYPE_REQUIRED",
		},
		"both codes against an unrelated URL": {
			webhookURL: unrelated,
			body:       `{"code":50035,"errors":{"content":{"_errors":[{"code":"BASE_TYPE_REQUIRED"}]}}}`,
			want:       ": Discord error code 50035 [content: BASE_TYPE_REQUIRED]",
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			detail := statusDetail(strings.NewReader(tc.body), urlComponents(tc.webhookURL))
			if detail != tc.want {
				t.Errorf("statusDetail = %q, want %q", detail, tc.want)
			}
			if tc.notWant != "" && strings.Contains(detail, tc.notWant) {
				t.Errorf("statusDetail = %q, publishes %q, a component of the configured URL", detail, tc.notWant)
			}
		})
	}
}
