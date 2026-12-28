// Package state is what knell remembers over a restart: how long each beat has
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
	// knell ended before the answer, or what is known is out of date.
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
	// Started is the date of the beat's last ping before it, or of knell's start
	// for a beat that never pinged. It is for the reader: Silence is measured.
	Started time.Time `json:"started_at"`
	// Observed is the date of the ping that ended it, zero while it runs. In a
	// notice of a running outage it is the date the notice speaks for.
	Observed time.Time `json:"ended_at,omitzero"`
	// Silence is how long knell listened and heard nothing.
	Silence time.Duration `json:"silence_ns"`
	Told    Told          `json:"told"`
	// Restarted reports that knell was started again during the silence, so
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

// Services is what each service was told, by its name and the id of the beat.
type Services map[string]map[string]Beat

// Beat is what service knows of the beat id. A service without a record of its own
// gets the silence from another's, since that is the beat's: it knows of no outage
// and has none to be told of but the one that runs.
func (s Services) Beat(service, id string) (Beat, bool) {
	if b, ok := s[service][id]; ok {
		return b, true
	}
	for _, beats := range s {
		if b, ok := beats[id]; ok {
			return Beat{LastSeen: b.LastSeen, Silence: b.Silence}, true
		}
	}
	return Beat{}, false
}

// Beat is one service's memory of one beat.
type Beat struct {
	// LastSeen is the date of the last ping, or of knell's first start.
	LastSeen time.Time `json:"last_seen_at"`
	// Running is what was told of the outage that has not ended, nil for none. It
	// began with LastSeen, and its silence is the beat's.
	Running *Told `json:"running,omitempty"`
	// Ended are the outages that are over and still have to be told, oldest first.
	Ended []Outage `json:"ended,omitempty"`
	// Silence is how long knell has listened since LastSeen and heard nothing.
	Silence time.Duration `json:"silence_ns"`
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
	SavedAt  time.Time `json:"saved_at"`
	Services Services  `json:"services"`
	Version  int       `json:"version"`
}

// errNewer refuses a file that a later knell wrote.
var errNewer = errors.New("state: the file is from a newer version of knell")

func encode(known Services, at time.Time) ([]byte, error) {
	data, err := json.MarshalIndent(document{SavedAt: at.UTC(), Services: known, Version: fileVersion}, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("state: encoding: %w", err)
	}
	return append(data, '\n'), nil
}

// decode reads a file's content as of now. errNewer means leave it alone, any
// other error that it is broken.
func decode(data []byte, now time.Time) (Services, error) {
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
	if err := json.Unmarshal(data, &doc); err != nil || form.Version != fileVersion || doc.SavedAt.IsZero() || doc.Services == nil {
		return nil, errors.New("state: not in the form knell writes")
	}
	age := now.Sub(doc.SavedAt)
	for _, beats := range doc.Services {
		for _, b := range beats {
			if !b.valid() {
				return nil, errors.New("state: a value outside its range")
			}
			if b.Running != nil && (age < 0 || age > staleAfter) {
				*b.Running = min(*b.Running, ToldPerhaps)
			}
		}
	}
	return doc.Services, nil
}

func (b *Beat) valid() bool {
	if b.LastSeen.IsZero() || !length(b.Silence) || !length(b.RemindIn) || len(b.Ended) > MaxEnded {
		return false
	}
	for _, o := range b.Ended {
		if o.Started.IsZero() || o.Observed.IsZero() || !length(o.Silence) {
			return false
		}
	}
	return true
}

func length(d time.Duration) bool { return d >= 0 && d <= maxSilence }
