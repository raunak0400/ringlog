// Package simapi is the interactive face of the simulator: a Session wraps one
// simulated cluster and answers calls named by a string with JSON arguments and a
// JSON result. The browser build (cmd/simwasm) exposes exactly this dispatch to
// JavaScript, and the native runner (cmd/simreplay) drives the same dispatch, so
// a session's input log replayed in either gives the same run (web/API.md).
//
// Calls that change the run are recorded in the session's input log; calls that
// only read are not, and must not change anything (TestReadsChangeNothing).
package simapi

import (
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/raunak0400/ringlog/internal/core"
	"github.com/raunak0400/ringlog/internal/sim"
)

// Manual profiles have clients but no scheduled faults: every fault comes from
// the user.
var (
	Manual3 = sim.Profile{Name: "manual-3", Nodes: 3, RunMs: 10_000, Partitions: 2, Producers: 4, Committers: 2, MaxDelayMs: 5}
	Manual5 = sim.Profile{Name: "manual-5", Nodes: 5, RunMs: 10_000, Partitions: 2, Producers: 4, Committers: 2, MaxDelayMs: 5}
)

// Profiles are the cluster profiles a session can start from: the two manual
// ones, the calm baseline and the campaign's four.
func Profiles() []sim.Profile {
	return append([]sim.Profile{Manual3, Manual5, sim.Calm}, sim.Profiles...)
}

func profileByName(name string) (sim.Profile, bool) {
	for _, p := range Profiles() {
		if p.Name == name {
			return p, true
		}
	}
	return sim.Profile{}, false
}

// Input is one recorded call that changed the run.
type Input struct {
	Op   string          `json:"op"`
	Args json.RawMessage `json:"args,omitempty"`
}

// Session is one simulated cluster being driven by hand.
type Session struct {
	w       *sim.World
	seed    uint64
	profile sim.Profile
	plant   string
	inputs  []Input
}

// New starts a session: a cluster of the profile, every node booted, its clients
// about to begin, no event delivered yet. plant names a planted bug or is "".
func New(seed string, profile, plant string) (*Session, error) {
	s, err := strconv.ParseUint(seed, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("the seed must be an unsigned 64-bit decimal number: %q", seed)
	}
	prof, ok := profileByName(profile)
	if !ok {
		return nil, fmt.Errorf("no profile %q", profile)
	}
	var set func(*core.Config)
	if plant != "" {
		p, ok := sim.PlantByName(plant)
		if !ok {
			return nil, fmt.Errorf("no planted bug %q", plant)
		}
		set = p.Set
	}
	w := sim.NewWorld(prof, s, set)
	w.Trace()
	return &Session{w: w, seed: s, profile: prof, plant: plant}, nil
}

// Replay starts a session and applies an input log to it.
func Replay(seed, profile, plant string, inputs []Input) (*Session, error) {
	s, err := New(seed, profile, plant)
	if err != nil {
		return nil, err
	}
	for i, in := range inputs {
		if _, err := s.Call(in.Op, in.Args); err != nil {
			return nil, fmt.Errorf("input %d (%s): %v", i, in.Op, err)
		}
	}
	return s, nil
}

// World is the simulated cluster (for tests and the native runner).
func (s *Session) World() *sim.World { return s.w }

// Inputs is the input log so far.
func (s *Session) Inputs() []Input { return s.inputs }

type args struct {
	N         int    `json:"n"`
	Ms        int64  `json:"ms"`
	MaxEvents int    `json:"max_events"`
	Node      int    `json:"node"`
	Nodes     []int  `json:"nodes"`
	Mode      string `json:"mode"`
	OneWay    bool   `json:"one_way"`
	DropPct   int    `json:"drop_pct"`
	DupPct    int    `json:"dup_pct"`
	MaxDelay  int64  `json:"max_delay_ms"`
	Since     int    `json:"since"`
	Limit     int    `json:"limit"`
	Messages  int    `json:"messages"`
	Group     string `json:"group"`
	From      int64  `json:"from"`
	Context   int    `json:"context"`
}

// Progress is what every call that changes the run returns: where the run is now.
type Progress struct {
	NowMs     int64  `json:"now_ms"`
	Events    int    `json:"events"`    // delivered since the start
	Delivered int    `json:"delivered"` // by this call
	Hash      string `json:"hash"`      // the running hash; after finish, the final one
	Finished  bool   `json:"finished"`
}

func (s *Session) progress(delivered int) Progress {
	p := Progress{NowMs: s.w.Now(), Events: s.w.EventCount(), Delivered: delivered, Finished: s.w.Finished(),
		Hash: fmt.Sprintf("%016x", s.w.RunningHash())}
	if s.w.Finished() {
		p.Hash = fmt.Sprintf("%016x", s.w.Result().Hash)
	}
	return p
}

// Call runs one named call with JSON arguments (nil or empty for none) and returns
// its JSON result.
func (s *Session) Call(op string, raw json.RawMessage) (json.RawMessage, error) {
	var a args
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &a); err != nil {
			return nil, fmt.Errorf("%s: arguments: %v", op, err)
		}
	}
	result, changes, err := s.dispatch(op, a)
	if err != nil {
		return nil, err
	}
	if changes {
		in := Input{Op: op}
		if len(raw) > 0 && string(raw) != "{}" && string(raw) != "null" {
			in.Args = append(json.RawMessage(nil), raw...)
		}
		s.inputs = append(s.inputs, in)
	}
	return json.Marshal(result)
}

