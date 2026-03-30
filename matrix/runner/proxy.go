package main

import (
	"bytes"
	"crypto/sha1"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
)

// proxy is a TCP proxy that sits between the clients under test and real Kafka.
// It understands only Kafka's framing (4-byte length, then the request header's
// api key, version and correlation id), which is enough to record every request
// and response with its API key and version. The recordings are the input to the
// codec's decode tests and the evidence for which versions each client uses.
type proxy struct {
	ln       net.Listener
	upstream string
	rec      *recorder
	wg       sync.WaitGroup
	mu       sync.Mutex
	conns    map[net.Conn]bool
	// Fault injection: while dropProduce is positive, a Produce response from the
	// broker is not delivered; the client's connection is closed instead, as if
	// the network had failed after the broker did the work. The client cannot
	// know whether its batch was written and must retry.
	dropProduce int
	dropped     int
}

// armProduceDrops makes the proxy swallow the next n Produce responses.
func (p *proxy) armProduceDrops(n int) {
	p.mu.Lock()
	p.dropProduce, p.dropped = n, 0
	p.mu.Unlock()
}

// disarm stops the fault and reports how many Produce responses were swallowed.
func (p *proxy) disarm() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.dropProduce = 0
	return p.dropped
}

func (p *proxy) shouldDrop(key int16) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if key != 0 || p.dropProduce <= 0 {
		return false
	}
	p.dropProduce--
	p.dropped++
	return true
}

func startProxy(listen, upstream string, rec *recorder) (*proxy, error) {
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		return nil, err
	}
	p := &proxy{ln: ln, upstream: upstream, rec: rec, conns: map[net.Conn]bool{}}
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			p.wg.Add(1)
			go func() { defer p.wg.Done(); p.serve(c) }()
		}
	}()
	return p, nil
}

func (p *proxy) track(c net.Conn, on bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if on {
		p.conns[c] = true
	} else {
		delete(p.conns, c)
	}
}

func (p *proxy) close() {
	p.ln.Close()
	p.mu.Lock()
	for c := range p.conns {
		c.Close()
	}
	p.mu.Unlock()
	p.wg.Wait()
}

type pending struct{ key, version int16 }

