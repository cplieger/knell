package main

import (
	"fmt"
	"io"
	"time"

	"github.com/cplieger/go/health/v2/probe"
)

// probeHealth is `knell health`: it exits 0 only when /healthz on the
// operations listener answers 2xx within timeout, so a listener that is bound
// but no longer accepting fails.
func probeHealth(stderr io.Writer, opsAddr string, timeout time.Duration) int {
	url, err := probe.LocalURL(opsAddr, "/healthz")
	if err != nil {
		// Neither the value nor LocalURL's error, which quotes it: a miswired
		// setting can hold a credential, and Docker keeps this line.
		_, _ = fmt.Fprintln(stderr, "unhealthy: OPS_LISTEN_ADDR gives no URL to probe. Give host:port with a port from 1 to 65535, such as :9191")
		return 1
	}
	return probe.Check(stderr, timeout, url)
}
