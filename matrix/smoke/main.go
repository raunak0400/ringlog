// Command rl-smoke is the real client behind the container jobs of gate G5: the
// three-node compose smoke test and the Kubernetes rolling-restart test. It uses
// franz-go, unmodified, and prints its verdict as one JSON line beginning with
// "REPORT " (and, with -report, writes it to a file), exiting 1 if any check
// failed. The same tool is run against three processes on the development
// machine (scripts/rolling-local.sh), so its logic has run before CI runs it.
//
//	rl-smoke smoke   -bootstrap a:9092,b:9092,c:9092 [-records 300]
//	    create a replicated topic, produce with acks=all (idempotent), consume
//	    everything in a consumer group, and check every record arrived exactly once.
//	rl-smoke rolling -bootstrap ... -admin http://a:9644,http://b:9644,...
//	    produce with acks=all (idempotent) and consume in a group while watching
//	    every broker's start time on its metrics endpoint; stop once every broker
//	    has restarted and the cluster is ready again, then check that no
//	    acknowledged record was lost or duplicated, with an independent read.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

type report struct {
	Mode    string         `json:"mode"`
	Status  string         `json:"status"` // pass or fail
	Detail  string         `json:"detail,omitempty"`
	Started time.Time      `json:"started"`
	Seconds float64        `json:"seconds"`
	Facts   map[string]any `json:"facts"`
}

var (
	bootstrap  = flag.String("bootstrap", "127.0.0.1:9092", "comma-separated broker addresses")
	admins     = flag.String("admin", "", "comma-separated admin URLs of every broker (rolling)")
	topic      = flag.String("topic", "", "topic to use (default: a fresh name)")
	partitions = flag.Int("partitions", 3, "partitions of the topic")
	records    = flag.Int("records", 300, "records to produce (smoke)")
	maxRun     = flag.Duration("max-duration", 10*time.Minute, "give up on waiting for restarts after this long (rolling)")
	minRun     = flag.Duration("min-duration", 20*time.Second, "produce for at least this long (rolling)")
	settle     = flag.Duration("settle", 15*time.Second, "keep producing this long after the last restart (rolling)")
	ratePerSec = flag.Int("rate", 200, "records per second (rolling)")
	reportPath = flag.String("report", "", "also write the report to this file")
	maxGap     = flag.Duration("max-gap", 0, "fail if no record is acknowledged for longer than this (rolling; 0 means no bound)")
	timeline   = flag.Bool("timeline", true, "print a TIMELINE line every second while watching the brokers (rolling)")
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: rl-smoke smoke|rolling [flags]")
		os.Exit(2)
	}
	mode := os.Args[1]
	flag.CommandLine.Parse(os.Args[2:])
	rep := &report{Mode: mode, Started: time.Now().UTC(), Facts: map[string]any{}}
	if *topic == "" {
		*topic = fmt.Sprintf("rl-%s-%d", mode, time.Now().Unix())
	}
	rep.Facts["topic"], rep.Facts["bootstrap"] = *topic, *bootstrap
	var err error
	switch mode {
	case "smoke":
		err = smoke(rep)
	case "rolling":
		err = rolling(rep)
	default:
		err = fmt.Errorf("unknown mode %q", mode)
	}
	rep.Seconds = time.Since(rep.Started).Seconds()
	rep.Status = "pass"
	if err != nil {
		rep.Status, rep.Detail = "fail", err.Error()
	}
	out, _ := json.Marshal(rep)
	fmt.Println("REPORT " + string(out))
	if *reportPath != "" {
		pretty, _ := json.MarshalIndent(rep, "", "  ")
		if werr := os.WriteFile(*reportPath, append(pretty, '\n'), 0o644); werr != nil {
			fmt.Fprintln(os.Stderr, "writing the report:", werr)
		}
	}
	if err != nil {
		os.Exit(1)
	}
}

func logf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "%s rl-smoke: %s\n", time.Now().UTC().Format("15:04:05.000"), fmt.Sprintf(format, args...))
}

func newClient(opts ...kgo.Opt) (*kgo.Client, error) {
	base := []kgo.Opt{kgo.SeedBrokers(strings.Split(*bootstrap, ",")...), kgo.ClientID("rl-smoke")}
	return kgo.NewClient(append(base, opts...)...)
}

// createTopic creates the topic, retrying while the cluster is still electing.
func createTopic(ctx context.Context) error {
	cl, err := newClient()
	if err != nil {
		return err
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)
	var last error
	for attempt := 0; attempt < 60; attempt++ {
		r, err := adm.CreateTopic(ctx, int32(*partitions), -1, nil, *topic)
		if err == nil && (r.Err == nil || strings.Contains(r.Err.Error(), "TOPIC_ALREADY_EXISTS")) {
			// Wait until every partition has a leader that answers an offset lookup.
			for wait := 0; wait < 60; wait++ {
				ends, err := adm.ListEndOffsets(ctx, *topic)
				ok := err == nil
				if ok {
					n := 0
					ends.Each(func(o kadm.ListedOffset) {
						if o.Err == nil {
							n++
						}
					})
					ok = n == *partitions
				}
				if ok {
					return nil
				}
				time.Sleep(500 * time.Millisecond)
			}
			return fmt.Errorf("topic %s was created but its partitions never all answered", *topic)
		}
		last = err
		if last == nil {
			last = r.Err
		}
		logf("creating the topic: %v (retrying)", last)
		time.Sleep(time.Second)
	}
	return fmt.Errorf("creating topic %s: %v", *topic, last)
}

func key(i int) string { return "k-" + strconv.Itoa(i) }

func parseKey(k []byte) (int, bool) {
	s, ok := strings.CutPrefix(string(k), "k-")
	if !ok {
		return 0, false
	}
	n, err := strconv.Atoi(s)
	return n, err == nil
}

// readAll reads every partition of the topic from the start up to its end offset
// at the time of asking, with a client of its own (no group), and counts each key.
func readAll(ctx context.Context) (map[int]int, int, error) {
	cl, err := newClient()
	if err != nil {
		return nil, 0, err
	}
	defer cl.Close()
	ends, err := kadm.NewClient(cl).ListEndOffsets(ctx, *topic)
	if err != nil {
		return nil, 0, err
	}
	want := map[int32]int64{}
	var lerr error
	ends.Each(func(o kadm.ListedOffset) {
		if o.Err != nil {
			lerr = o.Err
		}
		want[o.Partition] = o.Offset
	})
	if lerr != nil {
		return nil, 0, lerr
	}
	assign := map[string]map[int32]kgo.Offset{*topic: {}}
	for p := range want {
		assign[*topic][p] = kgo.NewOffset().AtStart()
	}
	rd, err := newClient(kgo.ConsumePartitions(assign))
	if err != nil {
		return nil, 0, err
	}
	defer rd.Close()
	counts := map[int]int{}
	total, strangers := 0, 0
	reached := map[int32]bool{}
	for p, end := range want {
		if end == 0 {
			reached[p] = true
		}
	}
	rctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	for len(reached) < len(want) {
		fs := rd.PollFetches(rctx)
		if rctx.Err() != nil {
			return nil, 0, fmt.Errorf("the independent read did not reach the end of every partition: %v", rctx.Err())
		}
		fs.EachError(func(_ string, p int32, err error) { logf("independent read, partition %d: %v", p, err) })
		fs.EachRecord(func(r *kgo.Record) {
			if r.Offset >= want[r.Partition] {
				return
			}
			total++
			if n, ok := parseKey(r.Key); ok {
				counts[n]++
			} else {
				strangers++
			}
			if r.Offset+1 >= want[r.Partition] {
				reached[r.Partition] = true
			}
		})
	}
	if strangers > 0 {
		return counts, total, fmt.Errorf("%d records in the topic were not written by this test", strangers)
	}
	return counts, total, nil
}

// ---------------------------------------------------------------- smoke

func smoke(rep *report) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	if err := createTopic(ctx); err != nil {
		return err
	}
	producer, err := newClient(kgo.RequiredAcks(kgo.AllISRAcks()), kgo.RecordDeliveryTimeout(60*time.Second))
	if err != nil {
		return err
	}
	defer producer.Close()
	for i := 0; i < *records; i++ {
		r := &kgo.Record{Topic: *topic, Partition: int32(i % *partitions), Key: []byte(key(i)), Value: []byte(fmt.Sprintf("smoke record %d", i))}
		if err := producer.ProduceSync(ctx, r).FirstErr(); err != nil {
			return fmt.Errorf("record %d was not acknowledged: %v", i, err)
		}
	}
	rep.Facts["records_acknowledged"] = *records
	logf("%d records acknowledged with acks=all", *records)

	group := "g-" + *topic
	consumer, err := newClient(kgo.ConsumerGroup(group), kgo.ConsumeTopics(*topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		return err
	}
	defer consumer.Close()
	seen := map[int]int{}
	got := 0
	for got < *records && ctx.Err() == nil {
		pctx, c2 := context.WithTimeout(ctx, 5*time.Second)
		fs := consumer.PollFetches(pctx)
		c2()
		fs.EachRecord(func(r *kgo.Record) {
			if n, ok := parseKey(r.Key); ok {
				seen[n]++
				got++
			}
		})
	}
	if err := consumer.CommitUncommittedOffsets(ctx); err != nil {
		return fmt.Errorf("committing the group's offsets: %v", err)
	}
	missing, dup := 0, 0
	for i := 0; i < *records; i++ {
		if seen[i] == 0 {
			missing++
		}
		if seen[i] > 1 {
			dup++
		}
	}
	rep.Facts["records_consumed_by_group"], rep.Facts["missing"], rep.Facts["duplicates"] = got, missing, dup
	if missing > 0 || dup > 0 {
		return fmt.Errorf("the group consumed %d records: %d missing, %d duplicated", got, missing, dup)
	}
	// The group's committed offsets as an admin client sees them.
	adm := kadm.NewClient(consumer)
	offs, err := adm.FetchOffsets(ctx, group)
	if err != nil {
		return fmt.Errorf("fetching the group's offsets: %v", err)
	}
	committed := int64(0)
	offs.Each(func(o kadm.OffsetResponse) { committed += o.At })
	rep.Facts["committed_offsets_sum"] = committed
	if committed != int64(*records) {
		return fmt.Errorf("the group's committed offsets add up to %d, want %d", committed, *records)
	}
	logf("the group consumed all %d records once and committed them", *records)
	return nil
}

// ---------------------------------------------------------------- rolling

type brokerState struct {
	URL        string    `json:"url"`
	StartTimes []float64 `json:"start_times_seen"`
	Restarted  bool      `json:"restarted"`
	Ready      bool      `json:"ready_at_end"`
	DownPolls  int       `json:"polls_unreachable"`
}

// startTime reads ringlog_start_time_seconds from a broker's metrics.
func startTime(ctx context.Context, url string) (float64, error) {
	req, _ := http.NewRequestWithContext(ctx, "GET", url+"/metrics", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		if v, ok := strings.CutPrefix(sc.Text(), "ringlog_start_time_seconds "); ok {
			return strconv.ParseFloat(v, 64)
		}
	}
	return 0, fmt.Errorf("%s/metrics has no ringlog_start_time_seconds", url)
}

func ready(ctx context.Context, url string) bool {
	ok, _ := readyWhy(ctx, url)
	return ok
}

// readyWhy asks a broker's /readyz and returns its verdict with the reason it gave.
func readyWhy(ctx context.Context, url string) (bool, string) {
	req, _ := http.NewRequestWithContext(ctx, "GET", url+"/readyz", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return false, "unreachable: " + err.Error()
	}
	defer resp.Body.Close()
	var body struct {
		Reason string `json:"reason"`
	}
	json.NewDecoder(resp.Body).Decode(&body)
	return resp.StatusCode == 200, body.Reason
}

// lookup resolves the host of an admin URL the way the brokers resolve each other:
// through the cluster's DNS, with Go's resolver, which keeps no cache of its own.
func lookup(ctx context.Context, admin string) []string {
	u, err := url.Parse(admin)
	if err != nil {
		return []string{"bad url"}
	}
	lctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	ips, err := net.DefaultResolver.LookupHost(lctx, u.Hostname())
	if err != nil {
		return []string{"error: " + err.Error()}
	}
	sort.Strings(ips)
	return ips
}

// timelineBroker is one broker in one TIMELINE line.
type timelineBroker struct {
	Host   string   `json:"host"`
	Up     bool     `json:"metrics_ok"`
	Ready  bool     `json:"ready"`
	Reason string   `json:"reason"`
	DNS    []string `json:"dns"`
}

