package main

import (
	"context"
	"fmt"
	"io"
	"path/filepath"
	"time"

	"github.com/cplieger/go/core/slogx"
	"github.com/cplieger/go/httpclient/v2"
	"go.escarcelle.dev/tocsin/internal/notify"
)

// sendTestNotices is `tocsin test`: it sends each service one notice that calls
// itself a test and writes to out which of them took it. It returns the exit code,
// 0 when every service did and every variable of a service has one. It opens no port and no memory, so it runs
// beside the tocsin that watches.
func sendTestNotices(ctx context.Context, out, stderr io.Writer) int {
	slogx.Setup(slogx.Options{Output: stderr, Cause: httpclient.CauseWord})
	cfg, err := loadConfig(ctx, filepath.Join(stateDir, templateFolder))
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "No test notice was sent, because tocsin cannot start with these settings: %v\n", err)
		return 1
	}
	code := 0
	for _, s := range cfg.Services {
		if err := notify.New(s, cfg.Node, cfg.Proxy).Test(ctx, time.Now()); err != nil {
			_, _ = fmt.Fprintf(out, "%s: not sent: %v\n", s.Template.ID, err)
			code = 1
			continue
		}
		_, _ = fmt.Fprintf(out, "%s: sent. Check that it arrived\n", s.Template.ID)
	}
	for _, name := range cfg.LeftOut {
		_, _ = fmt.Fprintf(out, "%s: left out, the warning above says why\n", name)
		code = 1
	}
	for _, name := range cfg.Ignored {
		_, _ = fmt.Fprintf(out, "%s: belongs to no service, so nothing goes where it was meant to\n", name)
		code = 1
	}
	_, _ = fmt.Fprintln(out, "The test read your files and templates as they are now. If you changed one since tocsin started, restart tocsin.")
	return code
}
