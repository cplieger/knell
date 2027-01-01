package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

// TestTocsinTestSendsOneNoticeToEachService runs the command as `docker exec` does,
// beside services that take the notice, refuse it or are set wrong.
func TestTocsinTestSendsOneNoticeToEachService(t *testing.T) {
	var taken atomic.Int32
	takes := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if !strings.Contains(string(body), "test notice") {
			t.Errorf("body = %s, want it to say that it is a test", body)
		}
		taken.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer takes.Close()
	refuses := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	}))
	defer refuses.Close()

	generic := "NOTIFY_GENERIC_ADDRESS=" + takes.URL + "/sentinel"
	tests := map[string]struct {
		env   []string
		code  int
		taken int32
		want  []string
		never []string
	}{
		"every service takes it": {
			env: []string{generic}, code: 0, taken: 1,
			want: []string{"generic: sent.", "restart tocsin"}, never: []string{"level=ERROR", "level=WARN"},
		},
		"one refuses it": {
			env:  []string{generic, "NOTIFY_NTFY_ADDRESS=" + refuses.URL, "NOTIFY_NTFY_TOPIC=sentinel"},
			code: 1, taken: 1,
			want: []string{"generic: sent.", "ntfy: not sent: webhook: forbidden (status 403)"},
		},
		"one is set wrong": {
			env: []string{generic, "NOTIFY_NTFY_ADDRESS=" + takes.URL}, code: 1, taken: 1,
			want: []string{"generic: sent.", "ntfy: left out", "NOTIFY_NTFY_TOPIC is needed"},
		},
		"a variable belongs to none": {
			env: []string{generic, "NOTIFY_NTFI_TOPIC=sentinel"}, code: 1, taken: 1,
			want: []string{"generic: sent.", "NOTIFY_NTFI_TOPIC: belongs to no service"},
		},
		"two keys of one service cannot be read": {
			env:  []string{generic, "NOTIFY_GOTIFY_ADDRESS_FILE=/none/address", "NOTIFY_GOTIFY_KEY_FILE=/none/key"},
			code: 1, taken: 1,
			want:  []string{"gotify: left out", "NOTIFY_GOTIFY_ADDRESS_FILE could not be read", "NOTIFY_GOTIFY_KEY_FILE could not be read"},
			never: []string{"is needed"},
		},
		"a key that cannot be read beside a missing field and a wrong address": {
			env: []string{
				generic, "NOTIFY_TELEGRAM_KEY_FILE=/none/key",
				"NOTIFY_GOTIFY_ADDRESS=push.example.com", "NOTIFY_GOTIFY_KEY_FILE=/none/key",
			},
			code: 1, taken: 1,
			want: []string{"NOTIFY_TELEGRAM_KEY_FILE could not be read", "NOTIFY_TELEGRAM_CHAT is needed", "NOTIFY_GOTIFY_ADDRESS is malformed"},
		},
		"the settings are wrong": {
			env: []string{generic, "MISSING_REPEAT_INTERVAL=1m"}, code: 1,
			want: []string{"No test notice was sent", "MISSING_REPEAT_INTERVAL is below the minimum"},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			taken.Store(0)
			env := append(bootEnv("api:20m", "127.0.0.1:0"), "NOTIFY_DISCORD_ADDRESS=")
			code, out := runMain(t, append(env, tc.env...), "test")
			if code != tc.code {
				t.Errorf("exit code = %d, want %d: %s", code, tc.code, out)
			}
			if got := taken.Load(); got != tc.taken {
				t.Errorf("notices taken = %d, want %d", got, tc.taken)
			}
			for _, want := range tc.want {
				if !strings.Contains(out, want) {
					t.Errorf("output = %q, want it to hold %q", out, want)
				}
			}
			// The exit line rings an alert, and the watching tocsin is not in trouble.
			for _, never := range append(tc.never, "app.start.failed", "app.server.started", "sentinel") {
				if strings.Contains(out, never) {
					t.Errorf("output = %q, want no %q", out, never)
				}
			}
		})
	}
}
