package core

import (
	"bytes"
	"encoding/binary"
	"os"
	"strings"
	"testing"

	"github.com/raunak0400/ringlog/internal/record"
	"github.com/raunak0400/ringlog/internal/testreport"
	"github.com/raunak0400/ringlog/kmsg"
)

func TestApiVersionsIsTheHandlerTable(t *testing.T) {
	h := newHarness(t)
	for _, version := range []int16{0, 2, 3, 5} {
		req := &kmsg.ApiVersionsRequest{}
		req.SetDefaults()
		req.ClientSoftwareName, req.ClientSoftwareVersion = "test", "1"
		resp := call[*kmsg.ApiVersionsResponse](h, version, req)
		served := ServedAPIs()
		if resp.ErrorCode != 0 || len(resp.ApiKeys) != len(served) {
			t.Fatalf("v%d: error %d, %d keys, want %d", version, resp.ErrorCode, len(resp.ApiKeys), len(served))
		}
		for i, a := range served {
			got := resp.ApiKeys[i]
			if got.ApiKey != a.Key || got.MinVersion != a.Min || got.MaxVersion != a.Max {
				t.Errorf("v%d: advertised %+v, table says %+v", version, got, a)
			}
		}
	}
}

// TestServedRangesAreRealAndDocumented ties the three statements of "what the
// broker serves" together: the handler table, Kafka's definitions, and the
// committed protocol/SUPPORTED.md.
func TestServedRangesAreRealAndDocumented(t *testing.T) {
	prev := int16(-1)
	for _, a := range ServedAPIs() {
		def, ok := kmsg.LookupAPI(a.Key)
		if !ok || a.Min < def.MinVersion || a.Max > def.MaxVersion || a.Min > a.Max {
			t.Errorf("%s: serves %d-%d but Kafka 4.4.0 defines %d-%d", a.Name, a.Min, a.Max, def.MinVersion, def.MaxVersion)
		}
		if def.Unstable && a.Max == def.MaxVersion {
			t.Errorf("%s: serves a version Kafka marks unstable", a.Name)
		}
		if a.Key <= prev {
			t.Errorf("table not in key order at %s", a.Name)
		}
		prev = a.Key
		for v := def.MinVersion; v <= def.MaxVersion; v++ {
			if Serves(a.Key, v) != (v >= a.Min && v <= a.Max) {
				t.Errorf("Serves(%s, %d) disagrees with the table", a.Name, v)
			}
		}
	}
	doc, err := os.ReadFile("../../protocol/SUPPORTED.md")
	if err != nil {
		t.Fatal(err)
	}
	testreport.Section(t, "protocol", "served_apis", ServedAPIs())
	if strings.ReplaceAll(string(doc), "\r\n", "\n") != SupportedMarkdown() {
		t.Error("protocol/SUPPORTED.md is stale: regenerate it with `ringlog api-versions --markdown`")
	}
}

func TestUnsupportedVersions(t *testing.T) {
	// A future ApiVersions version gets an answer the client can read: version 0,
	// error UNSUPPORTED_VERSION, and the supported ranges.
	fake := make([]byte, 12)
	binary.BigEndian.PutUint16(fake[0:], uint16(kmsg.KeyApiVersions))
	binary.BigEndian.PutUint16(fake[2:], 99)
	binary.BigEndian.PutUint32(fake[4:], 77)
	req, err := ParseRequest(1, fake)
	if err != nil || !req.Unsupported || req.Version != 0 || req.CorrelationID != 77 {
		t.Fatalf("ApiVersions v99: %+v %v", req, err)
	}
	h := newHarness(t)
	h.sent[77] = sentReq{kmsg.KeyApiVersions, 0}
	h.n.Handle(h.now, req)
	out := h.end()
	if len(out) != 1 || out[0].body.(*kmsg.ApiVersionsResponse).ErrorCode != errUnsupportedVersion ||
		len(out[0].body.(*kmsg.ApiVersionsResponse).ApiKeys) == 0 {
		t.Fatalf("answer to ApiVersions v99: %+v", out)
	}
	// Any other unserved key or version is refused outright.
	for _, c := range []struct{ key, version int16 }{{kmsg.KeyProduce, 2}, {kmsg.KeyFetch, 19}, {kmsg.KeyJoinGroup, 4}, {kmsg.KeyEndTxn, 3}, {999, 0}} {
		binary.BigEndian.PutUint16(fake[0:], uint16(c.key))
		binary.BigEndian.PutUint16(fake[2:], uint16(c.version))
		if _, err := ParseRequest(1, fake); err == nil {
			t.Errorf("key %d v%d was accepted", c.key, c.version)
		}
	}
	// Garbage after a valid request is an error, not ignored.
	good := frame(kmsg.KeyMetadata, 9, 1, &kmsg.MetadataRequest{})
	if _, err := ParseRequest(1, append(good, 0)); err == nil {
		t.Error("trailing byte accepted")
	}
	if _, err := ParseRequest(1, good[:len(good)-1]); err == nil {
		t.Error("truncated request accepted")
	}
}

