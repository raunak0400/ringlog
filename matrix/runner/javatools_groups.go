package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Milestone 2 operations of the java-tools client, done with Kafka's own
// VerifiableConsumer, VerifiableProducer and kafka-consumer-groups. The verifiable
// tools print one JSON event per line, which is what makes them usable as
// black-box checkers.

// vEvent is one line of a verifiable tool's output.
type vEvent struct {
	Name       string `json:"name"`
	Partitions []struct {
		Topic     string `json:"topic"`
		Partition int    `json:"partition"`
		Count     int    `json:"count"`
		MinOffset int64  `json:"minOffset"`
		MaxOffset int64  `json:"maxOffset"`
	} `json:"partitions"`
	Offsets []struct {
		Topic     string `json:"topic"`
		Partition int    `json:"partition"`
		Offset    int64  `json:"offset"`
	} `json:"offsets"`
	Success   bool   `json:"success"`
	Key       string `json:"key"`
	Value     string `json:"value"`
	Partition int    `json:"partition"`
	Offset    int64  `json:"offset"`
}

// vConsumer is a running VerifiableConsumer whose events are being followed.
type vConsumer struct {
	proc      *proc
	mu        sync.Mutex
	owned     map[int]bool
	consumed  map[[2]int64]bool
	records   []fetched
	committed int64
	done      chan struct{}
}

func (j javaTools) startConsumer(ctx context.Context, a cellArgs, extra ...string) (*vConsumer, error) {
	args := append([]string{"--bootstrap-server", a.Bootstrap, "--topic", a.Topic, "--group-id", a.Group,
		"--session-timeout", "6000", "--reset-policy", "earliest"}, extra...)
	cmd := javaCmd(ctx, j.data, "256m", "org.apache.kafka.tools.VerifiableConsumer", args...)
	// An explicit pipe, not cmd.StdoutPipe: startProc waits on the process in the
	// background, and Wait would close a StdoutPipe before its last lines are read.
	out, w, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	cmd.Stdout = w
	p, err := startProc(cmd)
	w.Close()
	if err != nil {
		out.Close()
		return nil, err
	}
	v := &vConsumer{proc: p, owned: map[int]bool{}, consumed: map[[2]int64]bool{}, committed: -1, done: make(chan struct{})}
	go func() {
		defer close(v.done)
		defer out.Close()
		sc := bufio.NewScanner(out)
		sc.Buffer(make([]byte, 1<<20), 1<<24)
		for sc.Scan() {
			var e vEvent
			if json.Unmarshal(sc.Bytes(), &e) != nil {
				continue // log4j noise
			}
			v.mu.Lock()
			switch e.Name {
			case "partitions_assigned":
				for _, p := range e.Partitions {
					v.owned[p.Partition] = true
				}
			case "partitions_revoked":
				for _, p := range e.Partitions {
					delete(v.owned, p.Partition)
				}
			case "records_consumed":
				for _, p := range e.Partitions {
					for o := p.MinOffset; o <= p.MaxOffset; o++ {
						v.consumed[[2]int64{int64(p.Partition), o}] = true
					}
				}
			case "record_data":
				v.records = append(v.records, fetched{e.Offset, e.Key, e.Value})
			case "offsets_committed":
				if e.Success {
					for _, o := range e.Offsets {
						if o.Partition == 0 {
							v.committed = o.Offset
						}
					}
				}
			}
			v.mu.Unlock()
		}
	}()
	return v, nil
}

