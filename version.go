package main

import (
	"cmp"
	"fmt"
	"io"
	"os"
)

// version is the release this program is, once versionCommand has read it.
var version = "dev"

// versionCommand reads the version from BUILD_VERSION, where the published image carries
// it: it is built and tested before it has one. It answers `tocsin version` and
// reports whether that was asked.
func versionCommand(args []string, out io.Writer) (asked bool) {
	version = cmp.Or(os.Getenv("BUILD_VERSION"), version)
	if len(args) != 1 || args[0] != "version" {
		return false
	}
	_, _ = fmt.Fprintln(out, version)
	return true
}
