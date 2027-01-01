package main

import (
	"io"
	"time"

	"github.com/cplieger/go/health/v2/probe"
)

// probeHealth is `tocsin health`: it exits 0 only when /healthz on the
// operations listener answers 2xx within timeout, so a listener that is bound
// but no longer accepting fails.
func probeHealth(stderr io.Writer, opsAddr string, timeout time.Duration) int {
	return probe.CheckSetting(stderr, timeout, "OPS_LISTEN_ADDR", opsAddr, "/healthz")
}
