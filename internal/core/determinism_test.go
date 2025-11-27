package core

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"testing"

	"github.com/raunak0400/ringlog/internal/record"
	"github.com/raunak0400/ringlog/internal/testreport"
	"github.com/raunak0400/ringlog/kmsg"
)

// runScript drives a node through a workload derived entirely from seed: topic
// creation and deletion, produces with every acks setting, immediate and
// long-poll fetches, offset lookups, time passing, batch boundaries at arbitrary
// points, closed connections, clean restarts and crashes with torn writes. It
// returns a hash over every output the node emitted, in order, and over every
// byte on its disk at the end.
func runScript(t testing.TB, seed uint64, steps int, plantBug bool) (digest string, outputs, restarts int) {
	h := newHarness(t, func(c *Config) {
		c.Seed = seed
		c.TestPlantMapOrder = plantBug
		c.Log.SegmentBytes = 3000
		c.RetentionCheckMs = 700
		c.Log.RetentionBytes = 20_000
		c.OffsetsPartitions = 2
	})
	rnd := NewRand(seed ^ 0xabcdef)
	sum := sha256.New()
	record1 := func(replies []reply) {
		for _, r := range replies {
			outputs++
			var meta [24]byte
			binary.BigEndian.PutUint64(meta[0:], uint64(r.conn))
			binary.BigEndian.PutUint32(meta[8:], uint32(r.corr))
			meta[12] = byte(r.kind)
			sum.Write(meta[:])
			if r.kind == Respond {
				s := h.sent[r.corr]
				var w kmsg.Writer
				r.body.Encode(&w, s.version)
				sum.Write(w.B)
			}
		}
	}
	topics := []string{"alpha", "beta", "gamma"}
	conn := func() ConnID { return ConnID(1 + rnd.IntN(24)) }
	busy := map[ConnID]bool{} // connections with a request outstanding (hosts never send a second)
	consume := func(replies []reply) {
		for _, r := range replies {
			delete(busy, r.conn)
		}
		record1(replies)
	}
	flush := func() { consume(h.end()) }
	for step := 0; step < steps; step++ {
		c := conn()
		if busy[c] {
			// A connection's next request waits for its previous answer.
			h.advance(int64(rnd.IntN(200)))
			h.n.Handle(h.now, Tick{})
			flush()
			continue
		}
		topic := topics[rnd.IntN(len(topics))]
		switch r := rnd.IntN(100); {
		case r < 8:
			req := &kmsg.CreateTopicsRequest{TimeoutMs: 500, Topics: []kmsg.CreateTopicsRequestCreatableTopic{{Name: topic, NumPartitions: int32(1 + rnd.IntN(3)), ReplicationFactor: 1}}}
			h.send(c, int16(3+rnd.IntN(5)), req)
			busy[c] = true
		case r < 10:
			h.send(c, 5, &kmsg.DeleteTopicsRequest{TopicNames: []string{topic}, TimeoutMs: 500})
			busy[c] = true
		case r < 50:
			acks := []int16{-1, -1, 1, 0}[rnd.IntN(4)]
			batch := testBatch(fmt.Sprintf("s%d", step), 1+rnd.IntN(5), h.now.Wall)
			h.send(c, int16(7+rnd.IntN(6)), produceReq(topic, int32(rnd.IntN(3)), acks, batch))
			busy[c] = acks != 0
		case r < 75:
			wait := int32(0)
			if rnd.IntN(2) == 0 {
				wait = int32(rnd.IntN(400))
			}
			h.send(c, 12, fetchReq(topic, int32(rnd.IntN(3)), int64(rnd.IntN(40)), wait, int32(rnd.IntN(3000))))
			busy[c] = true
		case r < 82:
			ts := []int64{-1, -2, -3, h.now.Wall - int64(rnd.IntN(5000))}[rnd.IntN(4)]
			req := &kmsg.ListOffsetsRequest{ReplicaId: -1, Topics: []kmsg.ListOffsetsRequestListOffsetsTopic{{Name: topic,
				Partitions: []kmsg.ListOffsetsRequestListOffsetsPartition{{PartitionIndex: int32(rnd.IntN(3)), CurrentLeaderEpoch: -1, Timestamp: ts}}}}}
			h.send(c, 8, req)
			busy[c] = true
		case r < 88:
			h.send(c, int16(6+rnd.IntN(8)), &kmsg.MetadataRequest{})
			busy[c] = true
		case r < 91:
			h.n.Handle(h.now, ConnClosed{Conn: c})
			delete(busy, c)
		case r < 92:
			flush()
			h.restart()
			clear(busy)
			restarts++
		case r < 93:
			flush()
			h.crash(rnd.Uint64(), rnd.IntN(2) == 0)
			clear(busy)
			restarts++
		case r < 95:
			group := []string{"g1", "g2"}[rnd.IntN(2)]
			if rnd.IntN(3) == 0 {
				h.send(c, int16(4+rnd.IntN(4)), &kmsg.OffsetFetchRequest{GroupId: group})
			} else {
				h.send(c, int16(5+rnd.IntN(5)), commitReq(group, "", -1, topic, int32(rnd.IntN(3)), int64(rnd.IntN(1000))))
			}
			busy[c] = true
		case r < 96:
			// A join with no member id is answered with a freshly generated one,
			// which exercises the node's random source.
			h.send(c, 9, joinReq("g3", "", "range"))
			busy[c] = true
		case r < 97:
			h.send(c, 4, &kmsg.InitProducerIdRequest{ProducerId: -1, ProducerEpoch: -1})
			busy[c] = true
		default:
			h.advance(int64(rnd.IntN(900)))
			h.n.Handle(h.now, Tick{})
		}
		consume(h.take()) // outputs produced before the batch ends
		if rnd.IntN(3) == 0 {
			flush()
		}
		h.advance(int64(rnd.IntN(30)))
	}
	flush()
	h.n.Abandon()
	for _, p := range h.fs.Paths() {
		data, _ := h.fs.Contents(p)
		sum.Write([]byte(p))
		sum.Write(data)
	}
	return hex.EncodeToString(sum.Sum(nil)), outputs, restarts
}

// TestSameSeedSameExecution is the determinism test for the single-node core
// (gate G3 asks for it on the cluster simulator, which arrives in M3 and extends
// this one). The same seed must give the same outputs, byte for byte, and the
// same bytes on disk. Go randomises map iteration on every run, so a dependence
// on map order anywhere in the core shows up here as a mismatch.
func TestSameSeedSameExecution(t *testing.T) {
	seeds, steps := 40, 500
	if testing.Short() {
		seeds = 8
	}
	distinct := map[string]bool{}
	total, restarts := 0, 0
	for seed := uint64(1); seed <= uint64(seeds); seed++ {
		a, n, r := runScript(t, seed, steps, false)
		b, _, _ := runScript(t, seed, steps, false)
		if a != b {
			t.Fatalf("seed %d: two runs differ (%s vs %s)", seed, a[:16], b[:16])
		}
		distinct[a] = true
		total += n
		restarts += r
	}
	if len(distinct) != seeds {
		t.Fatalf("%d seeds produced only %d distinct executions: the script is not exercising the seed", seeds, len(distinct))
	}
	if total < seeds*steps/3 {
		t.Fatalf("only %d outputs over %d seeds x %d steps: the script is mostly idle", total, seeds, steps)
	}
	testreport.Section(t, "core", "determinism", map[string]any{
		"seeds": seeds, "steps_per_seed": steps, "runs_per_seed": 2, "seeds_with_differing_runs": 0,
		"outputs_hashed_per_pass": total, "restarts_and_crashes_per_pass": restarts,
		"what": "single-node core: same seed, same output bytes and same disk bytes"})
	t.Logf("%d seeds x %d steps, each run twice: identical. Per pass: %d outputs hashed, %d restarts and crashes", seeds, steps, total, restarts)
}

// TestDeterminismCheckCatchesMapOrder is the negative control for the test above.
// With one handler made to range over a map (a test-only flag), the same check
// must report that two runs of a seed differ.
func TestDeterminismCheckCatchesMapOrder(t *testing.T) {
	differing, seeds := 0, 20
	for seed := uint64(1); seed <= uint64(seeds); seed++ {
		a, _, _ := runScript(t, seed, 500, true)
		b, _, _ := runScript(t, seed, 500, true)
		if a != b {
			differing++
		}
	}
	if differing == 0 {
		t.Fatal("a handler that iterates a map went unnoticed by the determinism check")
	}
	t.Logf("planted map-order dependence detected in %d of %d seeds", differing, seeds)
	testreport.Section(t, "core", "determinism_negative_control", map[string]any{
		"planted_bug": "a handler ranges over a map (Config.TestPlantMapOrder)", "seeds": seeds, "seeds_detected": differing})
}

