// Matrix driver for franz-go. Usage: franz-driver <op> '<json args>'.
// It performs one client operation and prints "RESULT <json>". All assertions are
// made by the runner, so every client is held to the same checks.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

type args struct {
	Bootstrap    string  `json:"bootstrap"`
	PaceMs       int     `json:"pace_ms"`
	Topic        string  `json:"topic"`
	Partitions   int32   `json:"partitions"`
	Acks         int     `json:"acks"`
	Codec        string  `json:"codec"`
	Count        int     `json:"count"`
	First        int     `json:"first"`
	Pad          int     `json:"pad"`
	Start        string  `json:"start"`
	ProduceAfter int     `json:"produce_after"`
	Timestamps   []int64 `json:"timestamps"`
	Group        string  `json:"group"`
	Idempotent   bool    `json:"idempotent"`
	Upto         int64   `json:"upto"`
}

type rec struct {
	O int64  `json:"o"`
	K string `json:"k"`
	V string `json:"v"`
}

func main() {
	if len(os.Args) != 3 {
		fail(errors.New("usage: franz-driver <op> <json>"))
	}
	var a args
	fail(json.Unmarshal([]byte(os.Args[2]), &a))
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	base := []kgo.Opt{kgo.SeedBrokers(strings.Split(a.Bootstrap, ",")...), kgo.ClientID("rl-franz-go")}
	switch os.Args[1] {
	case "create-topic":
		cl := must(kgo.NewClient(base...))
		defer cl.Close()
		adm := kadm.NewClient(cl)
		r, err := adm.CreateTopic(ctx, a.Partitions, 1, nil, a.Topic)
		fail(err)
		fail(r.Err)
		second := ""
		if r2, err := adm.CreateTopic(ctx, a.Partitions, 1, nil, a.Topic); err != nil {
			second = errName(err)
		} else if r2.Err != nil {
			second = errName(r2.Err)
		}
		result(map[string]any{"second_error": second})
	case "describe-topic":
		cl := must(kgo.NewClient(base...))
		defer cl.Close()
		td, err := kadm.NewClient(cl).ListTopics(ctx, a.Topic)
		fail(err)
		t, ok := td[a.Topic]
		if !ok || t.Err != nil {
			fail(fmt.Errorf("topic %s: %v", a.Topic, t.Err))
		}
		var parts []map[string]any
		for _, p := range t.Partitions.Sorted() {
			parts = append(parts, map[string]any{"partition": p.Partition, "leader": p.Leader})
		}
		result(map[string]any{"partitions": parts})
	case "delete-topic":
		cl := must(kgo.NewClient(base...))
		defer cl.Close()
		r, err := kadm.NewClient(cl).DeleteTopic(ctx, a.Topic)
		fail(err)
		fail(r.Err)
		result(map[string]any{})
	case "produce":
		result(map[string]any{"acked": produce(ctx, base, a, a.First, a.Count)})
	case "failover-produce":
		// One record at a time, acks=all, idempotent (franz-go's default), while the
		// harness kills the partition's leader. A record the client gives up on is
		// sent again by the application, and reported as such.
		cl := must(kgo.NewClient(append(base, kgo.RequiredAcks(kgo.AllISRAcks()), kgo.RecordDeliveryTimeout(15*time.Second))...))
		defer cl.Close()
		acked, resent := []int{}, []int{}
		for i := 0; i < a.Count; i++ {
			for {
				rec := &kgo.Record{Topic: a.Topic, Key: []byte(fmt.Sprintf("k-%d", i)), Value: []byte(fmt.Sprintf("%s-%d-", a.Topic, i))}
				if err := cl.ProduceSync(ctx, rec).FirstErr(); err == nil {
					break
				}
				fail(ctx.Err())
				resent = append(resent, i)
				time.Sleep(200 * time.Millisecond)
			}
			acked = append(acked, i)
			time.Sleep(time.Duration(a.PaceMs) * time.Millisecond)
		}
		result(map[string]any{"acked_ids": acked, "resent": resent})
	case "fetch":
		var off kgo.Offset
		switch a.Start {
		case "earliest":
			off = kgo.NewOffset().AtStart()
		case "latest":
			off = kgo.NewOffset().AtEnd()
		default:
			var n int64
			fmt.Sscan(a.Start, &n)
			off = kgo.NewOffset().At(n)
		}
		cl := must(kgo.NewClient(append(base, kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{a.Topic: {0: off}}))...))
		defer cl.Close()
		var got []rec
		poll := func(d time.Duration) {
			pctx, pcancel := context.WithTimeout(ctx, d)
			defer pcancel()
			fs := cl.PollFetches(pctx)
			for _, e := range fs.Errors() {
				if !errors.Is(e.Err, context.DeadlineExceeded) {
					fail(e.Err)
				}
			}
			fs.EachRecord(func(r *kgo.Record) { got = append(got, rec{r.Offset, string(r.Key), string(r.Value)}) })
		}
		if a.ProduceAfter > 0 {
			// Give the client time to resolve "latest" before anything new is written.
			deadline := time.Now().Add(3 * time.Second)
			for time.Now().Before(deadline) {
				poll(500 * time.Millisecond)
			}
			if len(got) != 0 {
				fail(fmt.Errorf("read %d records before any were produced", len(got)))
			}
			produce(ctx, base, a, a.First, a.ProduceAfter)
		}
		deadline := time.Now().Add(30 * time.Second)
		for len(got) < a.Count && time.Now().Before(deadline) {
			poll(time.Second)
		}
		result(map[string]any{"records": got})
	case "offset-for-timestamp":
		cl := must(kgo.NewClient(base...))
		defer cl.Close()
		adm := kadm.NewClient(cl)
		var offs []int64
		for _, ts := range a.Timestamps {
			lo, err := adm.ListOffsetsAfterMilli(ctx, ts, a.Topic)
			fail(err)
			o, ok := lo.Lookup(a.Topic, 0)
			if !ok || o.Err != nil {
				fail(fmt.Errorf("list offsets: %v", o.Err))
			}
			offs = append(offs, o.Offset)
		}
		result(map[string]any{"offsets": offs})
	case "group-rebalance":
		groupRebalance(ctx, base, a)
	case "commit-part":
		// Read at least Upto records of partition 0, then commit exactly Upto.
		cl := must(kgo.NewClient(append(base, kgo.ConsumerGroup(a.Group), kgo.ConsumeTopics(a.Topic),
			kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.DisableAutoCommit())...))
		seen := int64(0)
		for seen < a.Upto {
			fs := cl.PollFetches(ctx)
			fail(ctx.Err())
			fail(fs.Err())
			fs.EachRecord(func(r *kgo.Record) { seen++ })
		}
		offsets := map[string]map[int32]kgo.EpochOffset{a.Topic: {0: {Epoch: -1, Offset: a.Upto}}}
		var commitErr error
		cl.CommitOffsetsSync(ctx, offsets, func(_ *kgo.Client, _ *kmsg.OffsetCommitRequest, resp *kmsg.OffsetCommitResponse, err error) {
			commitErr = err
			if err == nil {
				for _, t := range resp.Topics {
					for _, p := range t.Partitions {
						if e := kerr.ErrorForCode(p.ErrorCode); e != nil {
							commitErr = e
						}
					}
				}
			}
		})
		fail(commitErr)
		cl.Close()
		result(map[string]any{"committed": a.Upto})
	case "resume":
		cl := must(kgo.NewClient(append(base, kgo.ConsumerGroup(a.Group), kgo.ConsumeTopics(a.Topic),
			kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.DisableAutoCommit())...))
		defer cl.Close()
		var got []rec
		deadline := time.Now().Add(45 * time.Second)
		for len(got) < a.Count && time.Now().Before(deadline) {
			pctx, pcancel := context.WithTimeout(ctx, time.Second)
			fs := cl.PollFetches(pctx)
			pcancel()
			for _, e := range fs.Errors() {
				if !errors.Is(e.Err, context.DeadlineExceeded) {
					fail(e.Err)
				}
			}
			fs.EachRecord(func(r *kgo.Record) { got = append(got, rec{r.Offset, string(r.Key), string(r.Value)}) })
		}
		result(map[string]any{"records": got})
	default:
		fail(fmt.Errorf("unknown op %q", os.Args[1]))
	}
}

