package core

import (
	"fmt"
	"testing"

	"github.com/raunak0400/ringlog/internal/record"
	"github.com/raunak0400/ringlog/internal/testreport"
	"github.com/raunak0400/ringlog/kmsg"
)

func (h *harness) initProducer() *kmsg.InitProducerIdResponse {
	h.t.Helper()
	// No transactional id (null on the wire), which is what an idempotent producer sends.
	req := &kmsg.InitProducerIdRequest{TransactionTimeoutMs: 60000, ProducerId: -1, ProducerEpoch: -1}
	r := call[*kmsg.InitProducerIdResponse](h, 4, req)
	if r.ErrorCode != 0 {
		h.t.Fatalf("InitProducerId: error %d", r.ErrorCode)
	}
	return r
}

// idemBatch builds a batch of n records for (producer, epoch) starting at sequence seq.
func idemBatch(tag string, n int, pid int64, epoch int16, seq int32) []byte {
	b := testBatch(tag, n, 1)
	record.SetProducer(b, pid, epoch, seq)
	return b
}

func TestProducerIDsAreUniqueAcrossRestarts(t *testing.T) {
	h := newHarness(t)
	seen := map[int64]bool{}
	take := func(n int) {
		for i := 0; i < n; i++ {
			r := h.initProducer()
			if r.ErrorCode != 0 || r.ProducerEpoch != 0 || r.ProducerId < 0 || seen[r.ProducerId] {
				t.Fatalf("InitProducerId: %+v (seen before: %v)", r, seen[r.ProducerId])
			}
			seen[r.ProducerId] = true
		}
	}
	take(3)
	h.restart()
	take(3)
	h.crash(1, true)
	take(producerIDBlock + 5) // runs through a whole block and into the next
	// Several requests in one batch of events, before the block they need is committed.
	a, b := h.send(1, 4, &kmsg.InitProducerIdRequest{ProducerId: -1, ProducerEpoch: -1}), h.send(2, 5, &kmsg.InitProducerIdRequest{ProducerId: -1, ProducerEpoch: -1})
	got := map[int32]int64{}
	for _, r := range h.end() {
		got[r.corr] = r.body.(*kmsg.InitProducerIdResponse).ProducerId
	}
	if len(got) != 2 || got[a] == got[b] || seen[got[a]] || seen[got[b]] {
		t.Fatalf("concurrent InitProducerId: %v", got)
	}
	// A transactional id asks for transactions, which do not exist here.
	txn := &kmsg.InitProducerIdRequest{TransactionalId: kmsg.Str("tx"), ProducerId: -1, ProducerEpoch: -1}
	if r := call[*kmsg.InitProducerIdResponse](h, 4, txn); r.ErrorCode != errUnsupportedVersion || r.ProducerId != -1 {
		t.Fatalf("transactional InitProducerId: %+v", r)
	}
}

func TestSequenceRules(t *testing.T) {
	h := newHarness(t)
	h.mustCreate("t", 1)
	pid := h.initProducer().ProducerId
	expect := func(what string, b []byte, wantCode int16, wantBase int64) {
		t.Helper()
		pr := h.produce("t", 0, b)
		if pr.ErrorCode != wantCode || pr.BaseOffset != wantBase {
			t.Fatalf("%s: error %d base %d, want error %d base %d", what, pr.ErrorCode, pr.BaseOffset, wantCode, wantBase)
		}
	}
	first := idemBatch("a", 3, pid, 0, 0)
	expect("first batch", first, 0, 0)
	expect("retry of the first batch", idemBatch("a", 3, pid, 0, 0), 0, 0)
	expect("next batch", idemBatch("b", 2, pid, 0, 3), 0, 3)
	expect("retry of an earlier batch", idemBatch("a", 3, pid, 0, 0), 0, 0)
	expect("a gap in the sequence", idemBatch("c", 1, pid, 0, 9), errOutOfOrderSequence, -1)
	expect("an overlapping, different range", idemBatch("c", 2, pid, 0, 4), errOutOfOrderSequence, -1)
	if end := h.fetch("t", 0, 0).HighWatermark; end != 5 {
		t.Fatalf("log end %d after two batches and their retries, want 5", end)
	}
	// Five more batches push the first out of the remembered window: its retry can
	// no longer be told from a reordering, and is refused, never appended.
	for i := int32(0); i < 5; i++ {
		expect("filling the window", idemBatch("w", 1, pid, 0, 5+i), 0, int64(5+i))
	}
	expect("retry of a batch older than the window", idemBatch("a", 3, pid, 0, 0), errOutOfOrderSequence, -1)
	expect("retry of the newest batch", idemBatch("w", 1, pid, 0, 9), 0, 9)
	// Epochs.
	expect("a new epoch must start at sequence 0", idemBatch("e", 1, pid, 1, 4), errOutOfOrderSequence, -1)
	expect("a new epoch from sequence 0", idemBatch("e", 1, pid, 1, 0), 0, 10)
	expect("the old epoch is fenced", idemBatch("o", 1, pid, 0, 10), errInvalidProducerEpoch, -1)
	// A producer the partition has never seen may start anywhere: its history may
	// have been removed by retention.
	expect("unknown producer at a high sequence", idemBatch("u", 2, pid+500, 0, 77), 0, 11)
	expect("and continues from there", idemBatch("u", 1, pid+500, 0, 79), 0, 13)
	// Sequence numbers wrap from the largest int32 to zero.
	expect("up to the largest sequence", idemBatch("m", 2, pid+501, 0, 0x7ffffffe), 0, 14)
	expect("wrapping to zero", idemBatch("m", 1, pid+501, 0, 0), 0, 16)
	if end := h.fetch("t", 0, 0).HighWatermark; end != 17 {
		t.Fatalf("final log end %d, want 17", end)
	}
}

func TestSequenceStateSurvivesRestartAndCrash(t *testing.T) {
	h := newHarness(t)
	h.mustCreate("t", 1)
	pid := h.initProducer().ProducerId
	for i := int32(0); i < 4; i++ {
		if pr := h.produce("t", 0, idemBatch("r", 2, pid, 0, 2*i)); pr.ErrorCode != 0 {
			t.Fatalf("produce %d: %d", i, pr.ErrorCode)
		}
	}
	for round, bounce := range []func(){h.restart, func() { h.crash(9, true) }} {
		bounce()
		// The table was rebuilt from the log: the last batch is still recognised,
		// the next sequence is still expected, a gap is still refused.
		if pr := h.produce("t", 0, idemBatch("r", 2, pid, 0, 6)); pr.ErrorCode != 0 || pr.BaseOffset != 6 {
			t.Fatalf("round %d: retry after restart: %+v", round, pr)
		}
		if pr := h.produce("t", 0, idemBatch("x", 1, pid, 0, 20)); pr.ErrorCode != errOutOfOrderSequence {
			t.Fatalf("round %d: gap after restart: %d", round, pr.ErrorCode)
		}
	}
	if pr := h.produce("t", 0, idemBatch("n", 1, pid, 0, 8)); pr.ErrorCode != 0 || pr.BaseOffset != 8 {
		t.Fatalf("next sequence after restarts: %+v", pr)
	}
}

func TestRetryInTheSameBatchOfEventsWaitsForTheCommit(t *testing.T) {
	h := newHarness(t)
	h.mustCreate("t", 1)
	pid := h.initProducer().ProducerId
	// The original and its retry arrive before either is durable: neither may be
	// answered early, and both are answered with the same offset.
	a := h.send(1, 9, produceReq("t", 0, -1, idemBatch("d", 2, pid, 0, 0)))
	b := h.send(2, 9, produceReq("t", 0, -1, idemBatch("d", 2, pid, 0, 0)))
	if out := h.take(); len(out) != 0 {
		t.Fatalf("answered before the commit: %+v", out)
	}
	bases := map[int32]int64{}
	for _, r := range h.end() {
		pr := r.body.(*kmsg.ProduceResponse).Responses[0].PartitionResponses[0]
		if pr.ErrorCode != 0 {
			t.Fatalf("error %d", pr.ErrorCode)
		}
		bases[r.corr] = pr.BaseOffset
	}
	if len(bases) != 2 || bases[a] != 0 || bases[b] != 0 {
		t.Fatalf("offsets: %v", bases)
	}
	if hw := h.fetch("t", 0, 0).HighWatermark; hw != 2 {
		t.Fatalf("the retry was appended: log end %d", hw)
	}
}

