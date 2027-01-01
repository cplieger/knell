package config

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	"github.com/cplieger/go/core/slogx/capture"
)

// TestRefusalsNameTheSettingNotItsValue pins rule 10.2 for the refusals Load
// builds from a value it parsed: an operator who pastes a credential into the
// wrong variable must not find it in the container log. Each refusal still
// names the setting, so the operator knows which one to fix. Not parallel:
// t.Setenv and the swapped slog default.
func TestRefusalsNameTheSettingNotItsValue(t *testing.T) {
	cases := map[string]struct {
		env    map[string]string
		canary string
		names  []string
	}{
		"a MISSING_REPEAT_INTERVAL below the minimum": {
			env:    map[string]string{"MISSING_REPEAT_INTERVAL": "7m13s"},
			canary: "7m13s",
			names:  []string{"MISSING_REPEAT_INTERVAL"},
		},
		"LISTEN_ADDR and OPS_LISTEN_ADDR on one port": {
			env: map[string]string{
				"LISTEN_ADDR":     "pasted-credential-canary:9300",
				"OPS_LISTEN_ADDR": "pasted-credential-canary:9300",
			},
			canary: "pasted-credential-canary",
			names:  []string{"LISTEN_ADDR", "OPS_LISTEN_ADDR"},
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			setValidLoadEnv(t)
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			var logs bytes.Buffer
			capture.SwapDefault(t, slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))

			_, err := Load(t.Context(), "")
			if err == nil {
				t.Fatal("Load() = nil, want a startup refusal")
			}
			if strings.Contains(err.Error(), tc.canary) {
				t.Errorf("error = %q, want it free of the rejected value %q", err, tc.canary)
			}
			if strings.Contains(logs.String(), tc.canary) {
				t.Errorf("logs = %q, want them free of the rejected value %q", logs.String(), tc.canary)
			}
			for _, want := range tc.names {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error = %q, want it to name %s", err, want)
				}
			}
		})
	}
}
