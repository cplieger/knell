package state

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"time"

	"github.com/cplieger/go/core/filesafe"
)

const (
	fileName   = "state.json"
	brokenName = fileName + ".broken"
	lockName   = "state.lock"
	// maxFileBytes is far above the largest file 64 beats and a hundred services
	// can make.
	maxFileBytes = 16 << 20
	// staleTempAge is past every write that can still be running.
	staleTempAge = time.Hour
)

// File is the state file, held against a second knell until Close.
type File struct {
	root  *os.Root
	lease *filesafe.Lease
}

// ErrNoFolder means that no folder is mounted, so nothing is remembered.
var ErrNoFolder = errors.New("state: no folder")

// Open reads the state file in dir and holds it. A missing file is an empty
// memory, and a broken one is set aside and begins anew. Every other fault leaves
// the folder as it is and returns an error, ErrNoFolder when dir does not exist.
// A File beside an error holds the folder against a second knell and saves nothing.
func Open(ctx context.Context, dir string) (*File, map[string]Beat, error) {
	root, err := os.OpenRoot(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil, ErrNoFolder
	}
	if err != nil {
		return nil, nil, fmt.Errorf("opening the folder: %w", filesafe.ReduceOSError(err))
	}
	f := &File{root: root}
	beats, err := f.open(ctx)
	if err != nil {
		if f.lease != nil {
			return f, nil, err
		}
		f.Close()
		return nil, nil, err
	}
	return f, beats, nil
}

func (f *File) open(ctx context.Context) (map[string]Beat, error) {
	reach, err := filesafe.CheckDataDirInRoot(f.root, ".")
	if err != nil {
		return nil, fmt.Errorf("checking the folder: %w", err)
	}
	if reach != nil {
		slog.Warn("state.folder.reach_wide", "reach", reach.String())
	}
	if f.lease, err = filesafe.TryLeaseInRoot(f.root, lockName); err != nil {
		return nil, fmt.Errorf("locking the folder against a second knell: %w", err)
	}
	beats, err := f.read(ctx)
	if err != nil {
		return nil, fmt.Errorf("reading the file: %w", err)
	}
	if _, sweepErr := filesafe.CleanupStaleTempsInRoot(ctx, f.root, staleTempAge); sweepErr != nil {
		slog.Warn("state.temps.kept", "error", sweepErr)
	}
	return beats, nil
}

func (f *File) read(ctx context.Context) (map[string]Beat, error) {
	file, _, err := filesafe.OpenRegularInRootNoFollow(f.root, fileName)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer func() { _ = file.Close() }()
	if _, err = filesafe.CheckDataFile(file); err != nil {
		return nil, err
	}
	data, err := filesafe.ReadBoundedFile(ctx, file, maxFileBytes)
	if err != nil {
		return nil, err
	}
	beats, err := decode(data, time.Now())
	if err == nil || errors.Is(err, errNewer) {
		return beats, err
	}
	if renameErr := f.root.Rename(fileName, brokenName); renameErr != nil {
		return nil, fmt.Errorf("setting a broken file aside: %w", filesafe.ReduceOSError(renameErr))
	}
	slog.Error("state.file.broken", "reason", err.Error(), "set_aside_as", brokenName)
	return nil, nil
}

// Save replaces the file with beats as they were at at.
func (f *File) Save(beats map[string]Beat, at time.Time) error {
	data, err := encode(beats, at)
	if err != nil {
		return err
	}
	// Not the caller's ctx: the last save runs after it has ended.
	_, err = filesafe.WriteFileInRoot(context.Background(), f.root, fileName, data, filesafe.WithDataMode(0o600))
	return err
}

// Close gives the folder back. It is safe on a nil File.
func (f *File) Close() {
	if f == nil {
		return
	}
	if f.lease != nil {
		_ = f.lease.Close()
	}
	_ = f.root.Close()
}
