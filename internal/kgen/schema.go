// Package kgen generates the kmsg wire codec from Apache Kafka's JSON message
// definitions. It understands the whole definition language as used at tag 4.4.0
// (203 files) and fails loudly on anything it does not know, so a future definition
// that needs new generator support cannot be silently mis-generated.
package kgen

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// rawMessage mirrors one definition file. Unknown keys are rejected at load.
type rawMessage struct {
	APIKey                *int16      `json:"apiKey"`
	Type                  string      `json:"type"`
	Name                  string      `json:"name"`
	ValidVersions         string      `json:"validVersions"`
	FlexibleVersions      string      `json:"flexibleVersions"`
	LatestVersionUnstable bool        `json:"latestVersionUnstable"`
	Listeners             []string    `json:"listeners"`
	Fields                []rawField  `json:"fields"`
	CommonStructs         []rawStruct `json:"commonStructs"`
}

type rawStruct struct {
	Name     string     `json:"name"`
	Versions string     `json:"versions"`
	Fields   []rawField `json:"fields"`
}

type rawField struct {
	Name             string          `json:"name"`
	Type             string          `json:"type"`
	Versions         string          `json:"versions"`
	NullableVersions string          `json:"nullableVersions"`
	TaggedVersions   string          `json:"taggedVersions"`
	FlexibleVersions *string         `json:"flexibleVersions"`
	Tag              *uint32         `json:"tag"`
	Default          json.RawMessage `json:"default"`
	Ignorable        bool            `json:"ignorable"`
	MapKey           bool            `json:"mapKey"`
	ZeroCopy         bool            `json:"zeroCopy"`
	EntityType       string          `json:"entityType"`
	About            string          `json:"about"`
	Fields           []rawField      `json:"fields"`
}

// stripComments removes // comments, which the definition files use although JSON
// has none. A // inside a string literal is left alone.
func stripComments(src []byte) []byte {
	var out bytes.Buffer
	inString := false
	for i := 0; i < len(src); i++ {
		c := src[i]
		switch {
		case inString:
			out.WriteByte(c)
			if c == '\\' && i+1 < len(src) {
				i++
				out.WriteByte(src[i])
			} else if c == '"' {
				inString = false
			}
		case c == '"':
			inString = true
			out.WriteByte(c)
		case c == '/' && i+1 < len(src) && src[i+1] == '/':
			for i < len(src) && src[i] != '\n' {
				i++
			}
			out.WriteByte('\n')
		default:
			out.WriteByte(c)
		}
	}
	return out.Bytes()
}

func loadFile(path string) (*rawMessage, error) {
	src, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(stripComments(src)))
	dec.DisallowUnknownFields()
	var m rawMessage
	if err := dec.Decode(&m); err != nil {
		return nil, fmt.Errorf("%s: %w", filepath.Base(path), err)
	}
	return &m, nil
}

// LoadDir parses every .json definition in dir, sorted by file name. own marks the
// definitions as Ringlog's own (not Apache Kafka's), which changes only the
// provenance header of the generated file.
func LoadDir(dir string, own bool) ([]*Message, error) {
	names, err := filepath.Glob(filepath.Join(dir, "*.json"))
	if err != nil {
		return nil, err
	}
	sort.Strings(names)
	var out []*Message
	for _, n := range names {
		raw, err := loadFile(n)
		if err != nil {
			return nil, err
		}
		m, err := resolve(raw, filepath.Base(n))
		if err != nil {
			return nil, fmt.Errorf("%s: %w", filepath.Base(n), err)
		}
		m.Own = own
		out = append(out, m)
	}
	return out, nil
}

// ---------------------------------------------------------------- versions

const openEnded = math.MaxInt16

// vrange is an inclusive version range; none means "no version".
type vrange struct {
	lo, hi int16
	none   bool
}

var noVersions = vrange{none: true}

func parseVersions(s string) (vrange, error) {
	s = strings.TrimSpace(s)
	switch {
	case s == "" || s == "none":
		return noVersions, nil
	case strings.HasSuffix(s, "+"):
		lo, err := strconv.ParseInt(strings.TrimSuffix(s, "+"), 10, 16)
		return vrange{lo: int16(lo), hi: openEnded}, err
	case strings.Contains(s, "-"):
		parts := strings.SplitN(s, "-", 2)
		lo, err1 := strconv.ParseInt(parts[0], 10, 16)
		hi, err2 := strconv.ParseInt(parts[1], 10, 16)
		if err1 != nil || err2 != nil || hi < lo {
			return noVersions, fmt.Errorf("bad version range %q", s)
		}
		return vrange{lo: int16(lo), hi: int16(hi)}, nil
	default:
		v, err := strconv.ParseInt(s, 10, 16)
		return vrange{lo: int16(v), hi: int16(v)}, err
	}
}

func (v vrange) contains(x int16) bool { return !v.none && x >= v.lo && x <= v.hi }

// intersect returns the versions in both ranges.
func (v vrange) intersect(o vrange) vrange {
	if v.none || o.none {
		return noVersions
	}
	r := vrange{lo: max(v.lo, o.lo), hi: min(v.hi, o.hi)}
	if r.lo > r.hi {
		return noVersions
	}
	return r
}

// cond renders the Go condition "version is in v", given that version is already
// known to be within the range `within`. It returns "true" or "false" when the
// answer does not depend on the version.
func (v vrange) cond(within vrange) string {
	x := v.intersect(within)
	if x.none {
		return "false"
	}
	needLo := x.lo > within.lo
	needHi := x.hi < within.hi
	switch {
	case needLo && needHi && x.lo == x.hi:
		return fmt.Sprintf("version == %d", x.lo)
	case needLo && needHi:
		return fmt.Sprintf("version >= %d && version <= %d", x.lo, x.hi)
	case needLo:
		return fmt.Sprintf("version >= %d", x.lo)
	case needHi:
		return fmt.Sprintf("version <= %d", x.hi)
	}
	return "true"
}

