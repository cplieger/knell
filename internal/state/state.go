// Package state is what tocsin remembers over a restart: how long each beat has
// been silent, and which outages still have to be told. File keeps it as one
// JSON file in a folder the operator mounts.
package state

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// MaxEnded is how many ended outages one beat can hold until they are told.
const MaxEnded = 8

// maxSilence bounds a stored length, so that no file can overflow a clock.
const maxSilence = 100 * 365 * 24 * time.Hour

// Told is how much a service knows of an outage.
type Told uint8

const (
	// ToldNo means no notice of the outage was ever attempted.
	ToldNo Told = iota
	// ToldPerhaps means one was attempted and no success is known: it failed,
	// tocsin ended before the answer, or what is known is out of date.
	ToldPerhaps
	// ToldYes means the notice that the beat is missing was delivered.
	ToldYes
)

var toldTexts = [...]string{ToldNo: "no", ToldPerhaps: "perhaps", ToldYes: "yes"}

func (t Told) String() string { return toldTexts[t] }

// MarshalText writes the word the file holds.
func (t Told) MarshalText() ([]byte, error) { return []byte(t.String()), nil }

// UnmarshalText reads one of the three words and refuses every other text.
func (t *Told) UnmarshalText(text []byte) error {
	for i, word := range toldTexts {
		if word == string(text) {
			*t = Told(i)
			return nil
		}
	}
	return errors.New("state: unknown value for told")
}

// Outage is one silence of a beat past its deadline.
type Outage struct {
	// Started is the date of the beat's last ping before it, or of tocsin's start
	// for a beat that never pinged. It is for the reader: Silence is measured.
	Started time.Time `json:"started_at"`
	// Observed is the date of the ping that ended it, zero while it runs. In a
	// notice of a running outage it is the date the notice speaks for.
	Observed time.Time `json:"ended_at,omitzero"`
	// Silence is how long tocsin listened and heard nothing.
	Silence time.Duration `json:"silence_ns"`
	Told    Told          `json:"told"`
	// Restarted reports that tocsin was started again during the silence, so
	// Silence is shorter than the time between the two dates.
	Restarted bool `json:"restarted,omitempty"`
}

// Longest returns the longest silence among outages, zero for none.
func Longest(outages []Outage) time.Duration {
	var longest time.Duration
	for _, o := range outages {
		longest = max(longest, o.Silence)
	}
	return longest
}

// Beat is one beat's memory.
type Beat struct {
	// LastSeen is the date of the last ping, or of tocsin's first start.
	LastSeen time.Time `json:"last_seen_at"`
	// Services is what each service knows of the outages, by its name. One that
	// knows of none is left out.
	Services map[string]Owed `json:"services,omitempty"`
	// Silence is how long tocsin has listened since LastSeen and heard nothing.
	Silence time.Duration `json:"silence_ns"`
}

// Owed is what one service knows of a beat's outages, and still has to be told.
type Owed struct {
	// Running is what was told of the outage that has not ended, nil for none. It
	// began with the beat's LastSeen, and its silence is the beat's.
	Running *Told `json:"running,omitempty"`
	// Ended are the outages that are over and still have to be told, oldest first.
	Ended []Outage `json:"ended,omitempty"`
	// RemindIn is the time left until the running outage is told again.
	RemindIn time.Duration `json:"remind_in_ns,omitempty"`
}

// fileVersion is the form this build reads and writes.
const fileVersion = 1

// staleAfter is far above the minute between two saves. After an older file, or
// one from the future, a beat told missing can have come back and gone missing
// again, unseen by it.
const staleAfter = 15 * time.Minute

type document struct {
	SavedAt time.Time       `json:"saved_at"`
	Beats   map[string]Beat `json:"beats"`
	Version int             `json:"version"`
}

// errNewer refuses a file that a later tocsin wrote.
var errNewer = errors.New("state: the file is from a newer version of tocsin")

func encode(beats map[string]Beat, at time.Time) ([]byte, error) {
	data, err := json.MarshalIndent(document{SavedAt: at.UTC(), Beats: beats, Version: fileVersion}, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("state: encoding: %w", err)
	}
	return append(data, '\n'), nil
}

// decode reads a file's content as of now. errNewer means leave it alone, any
// other error that it is broken.
func decode(data []byte, now time.Time) (map[string]Beat, error) {
	var form struct {
		Version int `json:"version"`
	}
	if err := json.Unmarshal(data, &form); err != nil {
		return nil, errors.New("state: not JSON")
	}
	if form.Version > fileVersion {
		return nil, errNewer
	}
	var doc document
	if err := json.Unmarshal(data, &doc); err != nil || form.Version != fileVersion || doc.SavedAt.IsZero() || doc.Beats == nil {
		return nil, errors.New("state: not in the form tocsin writes")
	}
	age := now.Sub(doc.SavedAt)
	for _, b := range doc.Beats {
		if !b.valid() {
			return nil, errors.New("state: a value outside its range")
		}
		for _, owed := range b.Services {
			if owed.Running != nil && (age < 0 || age > staleAfter) {
				*owed.Running = min(*owed.Running, ToldPerhaps)
			}
		}
	}
	return doc.Beats, nil
}

func (b *Beat) valid() bool {
	if b.LastSeen.IsZero() || !length(b.Silence) {
		return false
	}
	for _, owed := range b.Services {
		if !owed.valid() {
			return false
		}
	}
	return true
}

func (w *Owed) valid() bool {
	if !length(w.RemindIn) || len(w.Ended) > MaxEnded {
		return false
	}
	for _, o := range w.Ended {
		if o.Started.IsZero() || o.Observed.IsZero() || !length(o.Silence) {
			return false
		}
	}
	return true
}

func length(d time.Duration) bool { return d >= 0 && d <= maxSilence }
