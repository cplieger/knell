package config

import (
	"bytes"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/cplieger/go/core/envx"
	"github.com/cplieger/go/core/slogx/capture"
)

// plainWebhookKey matches NOTIFY_DISCORD_ADDRESS as a word of its own, never as
// the prefix of NOTIFY_DISCORD_ADDRESS_FILE.
var plainWebhookKey = regexp.MustCompile(`\bNOTIFY_DISCORD_ADDRESS\b`)

// fakeSecretFile is an fs.File whose Stat reports size while Read serves r,
// so the size and grew-mid-read classes can be staged without a writer race.
type fakeSecretFile struct {
	size int64
	r    io.Reader
}

func (f *fakeSecretFile) Stat() (fs.FileInfo, error) { return fakeSecretInfo{size: f.size}, nil }
func (f *fakeSecretFile) Read(p []byte) (int, error) { return f.r.Read(p) }
func (*fakeSecretFile) Close() error                 { return nil }

type fakeSecretInfo struct{ size int64 }

func (fakeSecretInfo) Name() string       { return "secret" }
func (i fakeSecretInfo) Size() int64      { return i.size }
func (fakeSecretInfo) Mode() fs.FileMode  { return 0o600 }
func (fakeSecretInfo) ModTime() time.Time { return time.Time{} }
func (fakeSecretInfo) IsDir() bool        { return false }
func (fakeSecretInfo) Sys() any           { return nil }

// envxSecretFileError returns the real error envx gives NOTIFY_DISCORD_ADDRESS
// when NOTIFY_DISCORD_ADDRESS_FILE holds filePath and open answers the open.
func envxSecretFileError(t *testing.T, filePath string, open func(string) (fs.File, error)) error {
	t.Helper()
	src := envx.Source{
		Lookup: func(k string) (string, bool) {
			if k == "NOTIFY_DISCORD_ADDRESS_FILE" {
				return filePath, true
			}
			return "", false
		},
		Open: open,
	}
	_, _, err := src.SecretWithSource(envx.K("NOTIFY_DISCORD_ADDRESS"))
	if err == nil {
		t.Fatal("envx accepted the staged secret file; the fixture no longer reaches the class it names")
	}
	return err
}

// TestSecretFileErrorNamesEveryFailureClass pins the remedy secretFileError
// gives per class over the error envx really returns, and that the class
// sentinel and filesystem reason stay matchable through it. The synthetic
// KEY_FILE value is a credential-bearing path whose host, token segment and
// file name are separate markers, so a partial leak of any of them fails.
func TestSecretFileErrorNamesEveryFailureClass(t *testing.T) {
	t.Parallel()

	const (
		hostMarker  = "tocsinhostmarker"
		tokenMarker = "tocsintokenmarker"
		fileMarker  = "tocsinfilemarker"
	)
	// Relative, so the same fixture passes envx's path rule on every platform.
	cleanPath := filepath.Join("secrets", hostMarker, tokenMarker, fileMarker)
	pastedURL := "https://" + hostMarker + ".example/api/webhooks/1/" + tokenMarker
	openErr := func(errno syscall.Errno) func(string) (fs.File, error) {
		return func(name string) (fs.File, error) {
			return nil, &fs.PathError{Op: "open", Path: name, Err: errno}
		}
	}
	serve := func(size int64, content []byte) func(string) (fs.File, error) {
		return func(string) (fs.File, error) {
			return &fakeSecretFile{size: size, r: bytes.NewReader(content)}, nil
		}
	}
	oversized := bytes.Repeat([]byte("x"), 1<<20+1)
	// Every class and filesystem reason the cases name: a case matching one
	// it does not list fails, so a branch that chains a second class does too.
	classes := []error{
		envx.ErrSecretFilePathRejected, envx.ErrSecretFileTooLarge, envx.ErrSecretFileGrew,
		envx.ErrBlankSecretFilePath, envx.ErrBlankSecret, envx.ErrSecretFileUnreadable,
		fs.ErrNotExist, fs.ErrPermission,
	}

	tests := map[string]struct {
		err       error
		wantText  string
		wantIs    []error
		wantErrno syscall.Errno
		unwrapped bool
	}{
		// The class an operator actually meets: the credential pasted into the
		// file variable instead of a path to it ("https://" doubles a
		// separator, so it never passes the clean check).
		"a path envx refuses": {
			err:      envxSecretFileError(t, pastedURL, nil),
			wantText: "does not name a usable path",
			wantIs:   []error{envx.ErrSecretFilePathRejected},
		},
		"already over the size limit": {
			err:      envxSecretFileError(t, cleanPath, serve(int64(len(oversized)), oversized)),
			wantText: "larger than the 1 MiB secret-file limit",
			wantIs:   []error{envx.ErrSecretFileTooLarge},
		},
		"grew past the limit mid-read": {
			err:      envxSecretFileError(t, cleanPath, serve(16, oversized)),
			wantText: "grew past the 1 MiB secret-file limit",
			wantIs:   []error{envx.ErrSecretFileGrew},
		},
		"a blank file path": {
			err:      envxSecretFileError(t, " ", nil),
			wantText: "is set but names no path",
			wantIs:   []error{envx.ErrBlankSecretFilePath},
		},
		"a blank file": {
			err:      envxSecretFileError(t, cleanPath, serve(3, []byte(" \t\n"))),
			wantText: "points to a blank secret file",
			wantIs:   []error{envx.ErrBlankSecret},
		},
		"unreadable, no such file": {
			err:       envxSecretFileError(t, cleanPath, openErr(syscall.ENOENT)),
			wantText:  "because no file exists at that path",
			wantIs:    []error{envx.ErrSecretFileUnreadable, fs.ErrNotExist},
			wantErrno: syscall.ENOENT,
		},
		"unreadable, permission denied": {
			err:       envxSecretFileError(t, cleanPath, openErr(syscall.EACCES)),
			wantText:  "because tocsin's user may not read it",
			wantIs:    []error{envx.ErrSecretFileUnreadable, fs.ErrPermission},
			wantErrno: syscall.EACCES,
		},
		"unreadable for another reason": {
			err:       envxSecretFileError(t, cleanPath, openErr(syscall.ENOTDIR)),
			wantText:  "could not be read (secret NOTIFY_DISCORD_ADDRESS from NOTIFY_DISCORD_ADDRESS_FILE: secret file could not be read: open: " + syscall.ENOTDIR.Error(),
			wantIs:    []error{envx.ErrSecretFileUnreadable},
			wantErrno: syscall.ENOTDIR,
		},
		// No envx class matches, so the catch-all shows nothing of the error.
		"a class this envx version does not classify": {
			err:       errors.New("envx: secret file refused for a new reason: " + pastedURL),
			wantText:  "could not be read or validated",
			unwrapped: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			got := secretFileError("NOTIFY_DISCORD_ADDRESS", tt.err)
			if got == nil {
				t.Fatal("secretFileError returned nil: every envx secret-file failure must fail startup with a message of its own, or the operator is left with no diagnosis at all")
			}
			if !strings.Contains(got.Error(), tt.wantText) {
				t.Errorf("secretFileError = %q, want it to name this class by saying %q: a branch wired to the wrong sentinel sends the operator to the wrong remedy, and nothing else in the process contradicts it", got, tt.wantText)
			}
			if !strings.Contains(got.Error(), "NOTIFY_DISCORD_ADDRESS_FILE") || !plainWebhookKey.MatchString(got.Error()) {
				t.Errorf("secretFileError = %q, want it to name NOTIFY_DISCORD_ADDRESS_FILE and, as a separate word, NOTIFY_DISCORD_ADDRESS, so the operator knows which variable is broken and which setting it feeds", got)
			}
			if !tt.unwrapped && !strings.Contains(got.Error(), "secret NOTIFY_DISCORD_ADDRESS from NOTIFY_DISCORD_ADDRESS_FILE") {
				t.Errorf("secretFileError = %q, want envx's own text naming both NOTIFY_DISCORD_ADDRESS and NOTIFY_DISCORD_ADDRESS_FILE", got)
			}
			for _, want := range tt.wantIs {
				if !errors.Is(got, want) {
					t.Errorf("errors.Is(secretFileError, %v) = false, want true: a caller classifying the startup failure loses envx's class or reason", want)
				}
			}
			for _, class := range classes {
				if !slices.Contains(tt.wantIs, class) && errors.Is(got, class) {
					t.Errorf("errors.Is(secretFileError, %v) = true, want false: a second class or reason sends a caller classifying the startup failure to the wrong remedy", class)
				}
			}
			if tt.wantErrno != 0 {
				if errno, ok := errors.AsType[syscall.Errno](got); !ok || errno != tt.wantErrno {
					t.Errorf("errors.AsType[syscall.Errno](secretFileError) = %v, %v, want %v: a wrapper that keeps the generic fs reason but drops the errno hides the platform's own diagnosis", errno, ok, tt.wantErrno)
				}
			}
			if tt.unwrapped && errors.Is(got, tt.err) {
				t.Errorf("errors.Is(secretFileError, the unclassified error) = true: the catch-all must not chain to an error nothing shows is path-free, since Unwrap would hand the pasted credential to any caller")
			}
			if _, ok := errors.AsType[*fs.PathError](got); ok {
				t.Errorf("secretFileError = %q exposes a *fs.PathError, whose Path is the KEY_FILE value", got)
			}
			for _, marker := range []string{hostMarker, tokenMarker, fileMarker} {
				if strings.Contains(got.Error(), marker) {
					t.Errorf("secretFileError = %q contains %q from the KEY_FILE value; tocsin's output must stay path-free, because the value is the credential itself whenever the operator pasted the secret into the file variable", got, marker)
				}
			}
		})
	}
}

// TestLoadRejectsAnOversizedSecretFile pins the size class through Load and a
// real file: the class table stages the size with a fake opener and calls
// secretFileError directly, so neither envx's os.Stat path nor Load's handling
// of the error is exercised there.
func TestLoadRejectsAnOversizedSecretFile(t *testing.T) {
	const dirMarker, fileMarker = "tocsindirmarker", "tocsinfilemarker"
	dir := filepath.Join(t.TempDir(), dirMarker)
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	tokenFile := filepath.Join(dir, fileMarker)
	// One byte past envx's documented 1 MiB secret-file ceiling.
	if err := os.WriteFile(tokenFile, bytes.Repeat([]byte("x"), 1<<20+1), 0o600); err != nil {
		t.Fatal(err)
	}
	setValidLoadEnv(t)
	unsetEnv(t, "TOCSIN_BEAT_TOKENS")
	t.Setenv("TOCSIN_BEAT_TOKENS_FILE", tokenFile)
	rec := capture.Default(t)

	_, err := Load(t.Context(), "")
	if err == nil {
		t.Fatal("Load() with an oversized TOCSIN_BEAT_TOKENS_FILE = nil, want error: an unread secret file must fail startup before tocsin runs with a token set that refuses every ping")
	}
	if !strings.Contains(err.Error(), "larger than the 1 MiB secret-file limit") {
		t.Errorf("error = %q, want the too-large diagnosis: it is the only one whose remedy is the mount rather than the file's content", err)
	}
	if !errors.Is(err, envx.ErrSecretFileTooLarge) {
		t.Errorf("errors.Is(err, envx.ErrSecretFileTooLarge) = false for %q", err)
	}
	if !strings.Contains(err.Error(), "TOCSIN_BEAT_TOKENS_FILE") {
		t.Errorf("error = %q, want TOCSIN_BEAT_TOKENS_FILE named so the operator knows which mount to fix", err)
	}
	for _, marker := range []string{dirMarker, fileMarker} {
		if strings.Contains(err.Error(), marker) {
			t.Errorf("error = %q contains %q from the TOCSIN_BEAT_TOKENS_FILE path; that value is the bearer token itself whenever the operator pasted the credential into the file variable, and startup errors are shipped to the log store", err, marker)
		}
		if rec.Contains(marker) || rec.AttrContains("", "", marker) {
			t.Errorf("log %v carries %q from the TOCSIN_BEAT_TOKENS_FILE path", rec.Messages(), marker)
		}
	}
}

// TestLoadShowsWhyAnUnreadableSecretFileFailed pins the residual unreadable
// class through a real file: a directory, which Docker creates when a bind
// mount's host file is missing, must reach the operator as envx's reason and
// never as any part of the path.
func TestLoadShowsWhyAnUnreadableSecretFileFailed(t *testing.T) {
	const parentMarker, dirMarker = "tocsinparentmarker", "tocsindirmarker"
	dir := filepath.Join(t.TempDir(), parentMarker, dirMarker)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	setValidLoadEnv(t)
	unsetEnv(t, "TOCSIN_BEAT_TOKENS")
	t.Setenv("TOCSIN_BEAT_TOKENS_FILE", dir)
	rec := capture.Default(t)

	_, err := Load(t.Context(), "")
	if err == nil {
		t.Fatal("Load() with TOCSIN_BEAT_TOKENS_FILE naming a directory = nil, want error: an unread secret file must fail startup")
	}
	if !strings.Contains(err.Error(), "TOCSIN_BEAT_TOKENS_FILE could not be read (") || !strings.Contains(err.Error(), "not a regular file") {
		t.Errorf("error = %q, want TOCSIN_BEAT_TOKENS_FILE named with envx's not-a-regular-file reason", err)
	}
	if !errors.Is(err, envx.ErrSecretFileUnreadable) {
		t.Errorf("errors.Is(err, envx.ErrSecretFileUnreadable) = false for %q", err)
	}
	for _, marker := range []string{parentMarker, dirMarker} {
		if strings.Contains(err.Error(), marker) {
			t.Errorf("error = %q contains %q from the TOCSIN_BEAT_TOKENS_FILE path", err, marker)
		}
		if rec.Contains(marker) || rec.AttrContains("", "", marker) {
			t.Errorf("log %v carries %q from the TOCSIN_BEAT_TOKENS_FILE path", rec.Messages(), marker)
		}
	}
}
