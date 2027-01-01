package main

import (
	"bytes"
	"net"
	"strings"
	"testing"
	"time"
)

// rejectedValueCanary stands in for a credential an operator pasted into an
// address setting by mistake.
const rejectedValueCanary = "pasted-credential-canary"

// withoutOpsName drops every OPS_LISTEN_ADDR, so a check for LISTEN_ADDR
// cannot pass on the other setting's name.
func withoutOpsName(s string) string { return strings.ReplaceAll(s, "OPS_LISTEN_ADDR", "") }

// TestBindRefusalNamesTheSettingNotItsValue pins rule 10.2 on the boot's
// listener binds: the exit line names the address setting that failed and
// never its value, which may be a credential an operator pasted into the wrong
// variable. The child's combined output is the whole container log.
func TestBindRefusalNamesTheSettingNotItsValue(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Skipf("cannot bind a probe listener: %v", err)
	}
	t.Cleanup(func() { _ = occupied.Close() })
	held := occupied.Addr().String()

	cases := map[string]struct {
		addr, opsAddr, value, setting string
	}{
		"LISTEN_ADDR without a port":     {rejectedValueCanary, "127.0.0.1:0", rejectedValueCanary, "LISTEN_ADDR"},
		"OPS_LISTEN_ADDR without a port": {"127.0.0.1:0", rejectedValueCanary, rejectedValueCanary, "OPS_LISTEN_ADDR"},
		"LISTEN_ADDR already in use":     {held, "127.0.0.1:0", held, "LISTEN_ADDR"},
		"OPS_LISTEN_ADDR already in use": {"127.0.0.1:0", held, held, "OPS_LISTEN_ADDR"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			code, out := runMain(t, bootEnvOps("api:20m", tc.addr, tc.opsAddr))
			if code != 1 {
				t.Fatalf("exit %d, want 1: %s", code, out)
			}
			if strings.Contains(out, tc.value) {
				t.Errorf("output = %q, want it free of the rejected value %q", out, tc.value)
			}
			named := out
			if tc.setting == "LISTEN_ADDR" {
				named = withoutOpsName(out)
			}
			if !strings.Contains(named, tc.setting) {
				t.Errorf("output = %q, want the refusal to name %s", out, tc.setting)
			}
		})
	}
}

// TestHealthProbeNamesTheSettingNotItsValue pins rule 10.2 on `tocsin health`:
// Docker keeps the probe's stderr as the healthcheck log, so a refused
// OPS_LISTEN_ADDR is named there and its value is not.
func TestHealthProbeNamesTheSettingNotItsValue(t *testing.T) {
	t.Parallel()
	for name, addr := range map[string]string{
		"no port":             rejectedValueCanary,
		"no valid URL host":   "pasted-credential canary:29331",
		"a port out of range": rejectedValueCanary + ":99999",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var stderr bytes.Buffer
			if code := probeHealth(&stderr, addr, 500*time.Millisecond); code != 1 {
				t.Fatalf("probeHealth = %d, want 1; stderr: %s", code, stderr.String())
			}
			out := stderr.String()
			for _, leak := range []string{"pasted-credential", "99999"} {
				if strings.Contains(out, leak) {
					t.Errorf("stderr = %q, want it free of the rejected value (%q)", out, leak)
				}
			}
			if !strings.Contains(out, "OPS_LISTEN_ADDR") {
				t.Errorf("stderr = %q, want it to name OPS_LISTEN_ADDR", out)
			}
		})
	}
}
