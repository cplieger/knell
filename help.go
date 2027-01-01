package main

import (
	"fmt"
	"io"
)

// printCommands is `tocsin help`, which an unknown command prints as well.
func printCommands(out io.Writer) {
	for _, c := range []struct{ line, does string }{
		{"tocsin", "watch the beats and send the notices. The container runs this"},
		{"tocsin health", "ask the running tocsin whether it is healthy. Exit 0 means yes"},
		{"tocsin help", "print this list"},
		{"tocsin test", "send each service one test notice and say which of them took it"},
		{"tocsin version", "print the version"},
	} {
		_, _ = fmt.Fprintf(out, "%-16s%s\n", c.line, c.does)
	}
}
