package main

import (
	"errors"
	"io"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"
)

// freePort returns a loopback port nothing listens on.
func freePort(t *testing.T) int {
	t.Helper()
	_, port, err := net.SplitHostPort(closedPort(t))
	if err != nil {
		t.Fatal(err)
	}
	n, _ := strconv.Atoi(port)
	return n
}

func loopback(port int) string {
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
}

var reach = systemProbe(time.Second)

func TestProbeFlags(t *testing.T) {
	cfg, err := parseProbeFlags([]string{"--deny-port", "8091", "--allow-port", "8090"})
	if err != nil {
		t.Fatal(err)
	}
	if cfg != (probeConfig{denyPort: 8091, allowPort: 8090}) {
		t.Fatalf("cfg = %+v", cfg)
	}
	for _, bad := range [][]string{
		{},
		{"--allow-port", "8090"},
		{"--deny-port", "8091"},
		{"--deny-port", "8090", "--allow-port", "8090"},
		{"--deny-port", "0", "--allow-port", "8090"},
		{"--deny-port", "8091", "--allow-port", "65536"},
		{"--deny-port", "8091", "--allow-port", "8090", "extra"},
		{"--deny-port", "eight", "--allow-port", "8090"},
	} {
		if _, err := parseProbeFlags(bad); err == nil {
			t.Fatalf("%v must be refused", bad)
		}
	}
	if code := dispatch([]string{"probe-serve", "--deny-port", "8090", "--allow-port", "8090"}); code != exitUsage {
		t.Fatalf("equal ports: exit %d", code)
	}
}

func TestTheProbeAcceptsClosesAndSendsNothing(t *testing.T) {
	cfg := probeConfig{denyPort: freePort(t), allowPort: freePort(t)}
	p, err := listenProbe("127.0.0.1", cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer p.stop()
	for _, port := range []int{cfg.allowPort, cfg.denyPort} {
		conn, err := net.DialTimeout("tcp", loopback(port), time.Second)
		if err != nil {
			t.Fatal(err)
		}
		conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		n, err := conn.Read(make([]byte, 16))
		conn.Close()
		if n != 0 || !errors.Is(err, io.EOF) {
			t.Fatalf("port %d: read %d bytes, err %v; want EOF and nothing", port, n, err)
		}
	}
}

func TestAProbeListensOnBothPortsOrOnNeither(t *testing.T) {
	busy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer busy.Close()
	_, busyText, _ := net.SplitHostPort(busy.Addr().String())
	busyPort, _ := strconv.Atoi(busyText)

	// The allow port is taken: the deny port, bound first, is closed again.
	free := freePort(t)
	if _, err := listenProbe("127.0.0.1", probeConfig{denyPort: free, allowPort: busyPort}); err == nil {
		t.Fatal("a taken allow port must fail")
	}
	if reach(loopback(free)) {
		t.Fatal("the deny port stayed open after the allow port failed")
	}
	// The deny port is taken: the allow port is never bound.
	free = freePort(t)
	if _, err := listenProbe("127.0.0.1", probeConfig{denyPort: busyPort, allowPort: free}); err == nil {
		t.Fatal("a taken deny port must fail")
	}
	if reach(loopback(free)) {
		t.Fatal("the allow port opened although the deny port failed")
	}
}

func TestAStoppedProbeRefusesBothPorts(t *testing.T) {
	cfg := probeConfig{denyPort: freePort(t), allowPort: freePort(t)}
	p, err := listenProbe("127.0.0.1", cfg)
	if err != nil {
		t.Fatal(err)
	}
	if !reach(loopback(cfg.allowPort)) || !reach(loopback(cfg.denyPort)) {
		t.Fatal("a running probe answers on both ports")
	}
	p.stop()
	p.stop() // a second stop is harmless
	if reach(loopback(cfg.allowPort)) || reach(loopback(cfg.denyPort)) {
		t.Fatal("a stopped probe must refuse both ports")
	}
}

// observed wraps a listener and, once its Close has returned, dials the
// other port of the probe to see whether it still listens.
type observed struct {
	net.Listener
	name, other string
	mu          *sync.Mutex
	log         *[]string
}

func (o observed) Close() error {
	err := o.Listener.Close()
	state := "closed"
	if reach(o.other) {
		state = "open"
	}
	o.mu.Lock()
	*o.log = append(*o.log, o.name+" closed, other "+state)
	o.mu.Unlock()
	return err
}

// Stopping never leaves the allow port answering with the deny port closed:
// the one state in which a pod without a policy would pass.
func TestTheProbeClosesTheAllowPortFirst(t *testing.T) {
	deny, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	allow, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var log []string
	p := newProbeServer(
		observed{deny, "deny", allow.Addr().String(), &mu, &log},
		observed{allow, "allow", deny.Addr().String(), &mu, &log},
	)
	p.stop()
	want := []string{"allow closed, other open", "deny closed, other closed"}
	if len(log) != 2 || log[0] != want[0] || log[1] != want[1] {
		t.Fatalf("closes %v, want %v", log, want)
	}
}

// failing is a listener whose Accept fails as if the process ran out of
// file descriptors.
type failing struct{ net.Listener }

func (failing) Accept() (net.Conn, error) { return nil, errors.New("too many open files") }

// A listener that stops accepting ends the probe: the server reports it and
// stop closes both ports, so the kubelet restarts a probe that is whole.
func TestAFailedListenerIsReported(t *testing.T) {
	deny, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	allow, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := newProbeServer(failing{deny}, allow)
	select {
	case err := <-p.failed:
		if err == nil {
			t.Fatal("no error")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the failed deny listener was not reported")
	}
	p.stop()
	if reach(allow.Addr().String()) {
		t.Fatal("the allow port answers after the failure")
	}
}
