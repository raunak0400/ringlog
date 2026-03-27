package main

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

// Ports. Deliberately not Kafka's defaults: other work on the machine may be using them.
// Every fixed port of the runner (here, cluster.go, bench.go) is below 32768, the
// start of Linux's ephemeral range (32768-60999), and below Windows' (49152 up).
// Inside that range an outgoing connection can be handed the port as its local
// end, and then the broker cannot bind it. That is the likely (unconfirmed: its
// logs were not kept) reason node 2 of the CI clusters kept failing to start when
// its ports were 39302/39312 and 39402/39412: Linux gives connect() even ports
// first, and node 2's were the only even ones. ports_test.go keeps the rule.
const (
	kafkaClientPort   = 29092 // EXTERNAL listener; advertised as the proxy, so clients always go through it
	kafkaCtrlPort     = 29093
	kafkaInternalPort = 29094
	kafkaRefPort      = 29095 // REF listener: the runner's own reader/writer, kept out of the captures
	proxyPort         = 29192
	ringlogPort       = 29292
	ringlogProxy      = 29193 // Ringlog advertises this; clients reach it through the proxy too
)

// broker is a running broker under test.
type broker struct {
	name      string // "kafka" or "ringlog"
	bootstrap string // what clients under test are given
	refAddr   string // what the runner's reference client uses
	nodeID    int32
	proc      *proc
	logFile   *os.File
	proxy     *proxy
	restart   func() error
}

// alive reports whether the broker process is still running.
func (b *broker) alive() bool {
	select {
	case <-b.proc.done:
		return false
	default:
		return true
	}
}

func (b *broker) stop() {
	if b.proxy != nil {
		b.proxy.close()
	}
	b.proc.kill()
	if b.logFile != nil {
		b.logFile.Close()
	}
}

// proc is a child process we started. kill hard-kills exactly that process (never
// anything by name: other work shares this machine) and waits for it to be gone.
type proc struct {
	cmd  *exec.Cmd
	done chan struct{}
	err  error
	// What startupDiag shows if the process dies before it is up: the logs it
	// writes and the addresses it listens on.
	logs  []string
	ports []string
}

func startProc(cmd *exec.Cmd) (*proc, error) {
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	p := &proc{cmd: cmd, done: make(chan struct{})}
	go func() { p.err = cmd.Wait(); close(p.done) }()
	return p, nil
}

func (p *proc) kill() {
	if p == nil {
		return
	}
	p.cmd.Process.Kill()
	<-p.done
}

// loopbackAddrs turns ports into 127.0.0.1 addresses.
func loopbackAddrs(ports ...int) []string {
	var out []string
	for _, p := range ports {
		out = append(out, fmt.Sprintf("127.0.0.1:%d", p))
	}
	return out
}

func exeName(n string) string {
	if runtime.GOOS == "windows" {
		return n + ".exe"
	}
	return n
}

func kafkaHome(data string) string { return filepath.Join(data, "kafka_2.13-4.4.0") }

// javaCmd runs a class from the Kafka distribution directly with java. This is what
// Kafka's own bin scripts do after computing a classpath; going direct gives one
// process whose PID we own (the .bat wrappers leave a second java.exe behind) and
// is the same on Windows and Linux.
func javaCmd(ctx context.Context, data string, heap string, class string, args ...string) *exec.Cmd {
	home := kafkaHome(data)
	full := []string{"-Xmx" + heap, "-Djava.awt.headless=true",
		"-Dlog4j2.configurationFile=" + fileURL(filepath.Join(home, "config", "tools-log4j2.yaml")),
		"-cp", filepath.Join(home, "libs", "*"), class}
	return exec.CommandContext(ctx, javaExe(), append(full, args...)...)
}

var javaPath string

// javaExe returns the real java binary. On Windows the "java" found on PATH is
// often Oracle's launcher stub, which starts the real JVM as a child; killing the
// stub then leaves the JVM running. Asking the JVM for java.home and starting
// <java.home>/bin/java ourselves gives a process we can actually stop.
func javaExe() string {
	if javaPath != "" {
		return javaPath
	}
	javaPath = "java"
	if home := os.Getenv("JAVA_HOME"); home != "" {
		javaPath = filepath.Join(home, "bin", exeName("java"))
		return javaPath
	}
	out, err := exec.Command("java", "-XshowSettings:properties", "-version").CombinedOutput()
	if err != nil {
		return javaPath
	}
	for _, line := range strings.Split(string(out), "\n") {
		if k, v, ok := strings.Cut(strings.TrimSpace(line), " = "); ok && k == "java.home" {
			javaPath = filepath.Join(strings.TrimSpace(v), "bin", exeName("java"))
		}
	}
	return javaPath
}

func fileURL(p string) string {
	p = filepath.ToSlash(p)
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	return "file://" + p
}

