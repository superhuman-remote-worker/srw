package main

import (
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
)

// probe-serve is the target pair of a workspace pod's start-up wait. One
// probe runs on every node, behind a Service with internalTrafficPolicy
// Local, so a workspace pod's canary-wait reaches exactly one probe process:
// the one on its own node. Every workspace policy allows the allow port to
// the probe pods and none allows the deny port, so "allow answers, deny
// refused" in one round can only mean the pod's own policy is in force.
//
// That holds only while the two ports listen and stop listening as one. The
// deny port is bound first and closed last, so whenever the allow port
// answers the deny port listens too, and a starting or stopping probe can
// only look like "allow refused", on which no round counts. A listener that
// stops accepting ends the process, allow port first, for the same reason.
//
// Each connection is closed as soon as it is accepted; nothing is read or
// written, so the allow port gives a workspace nothing it could use.

type probeConfig struct {
	denyPort, allowPort int
}

func parseProbeFlags(args []string) (probeConfig, error) {
	flags := flag.NewFlagSet("probe-serve", flag.ContinueOnError)
	deny := flags.Int("deny-port", 0, "the port no workspace policy allows")
	allow := flags.Int("allow-port", 0, "the port every workspace policy allows")
	if err := flags.Parse(args); err != nil {
		return probeConfig{}, err
	}
	if flags.NArg() != 0 {
		return probeConfig{}, fmt.Errorf("unexpected arguments %q", flags.Args())
	}
	for _, port := range []int{*deny, *allow} {
		if port < 1 || port > 65535 {
			return probeConfig{}, errors.New("--deny-port and --allow-port are required, each from 1 to 65535")
		}
	}
	if *deny == *allow {
		return probeConfig{}, errors.New("--deny-port and --allow-port must differ")
	}
	return probeConfig{denyPort: *deny, allowPort: *allow}, nil
}

type probeServer struct {
	deny, allow net.Listener
	// failed receives a listener's accept error that was not its own close.
	failed   chan error
	stopOnce sync.Once
	loops    sync.WaitGroup
}

// listenProbe binds the deny port and then the allow port on host (empty for
// every address). When the allow port cannot be bound the deny port is
// closed again: a probe listens on both ports or on neither.
func listenProbe(host string, cfg probeConfig) (*probeServer, error) {
	deny, err := net.Listen("tcp", net.JoinHostPort(host, strconv.Itoa(cfg.denyPort)))
	if err != nil {
		return nil, fmt.Errorf("the deny port: %w", err)
	}
	allow, err := net.Listen("tcp", net.JoinHostPort(host, strconv.Itoa(cfg.allowPort)))
	if err != nil {
		deny.Close()
		return nil, fmt.Errorf("the allow port: %w", err)
	}
	return newProbeServer(deny, allow), nil
}

func newProbeServer(deny, allow net.Listener) *probeServer {
	p := &probeServer{deny: deny, allow: allow, failed: make(chan error, 2)}
	p.loops.Add(2)
	go p.accept(deny, "deny")
	go p.accept(allow, "allow")
	return p
}

func (p *probeServer) accept(listener net.Listener, name string) {
	defer p.loops.Done()
	for {
		conn, err := listener.Accept()
		if err != nil {
			if !errors.Is(err, net.ErrClosed) {
				p.failed <- fmt.Errorf("the %s port stopped accepting: %w", name, err)
			}
			return
		}
		conn.Close()
	}
}

// stop closes the allow port before the deny port. A listener's Close
// returns once its socket is closed, so no connect can find the allow port
// open after the deny port has closed.
func (p *probeServer) stop() {
	p.stopOnce.Do(func() {
		p.allow.Close()
		p.deny.Close()
	})
	p.loops.Wait()
}

// probeServe runs the probe until SIGTERM or SIGINT (exit 0), or until a
// listener fails (exit 1, so the kubelet starts it again).
func probeServe(cfg probeConfig, logf func(string, ...any)) int {
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGTERM, os.Interrupt)
	defer signal.Stop(signals)
	p, err := listenProbe("", cfg)
	if err != nil {
		logf("probe-serve: %v", err)
		return exitUsage
	}
	logf("probe-serve: deny port %d and allow port %d listening", cfg.denyPort, cfg.allowPort)
	select {
	case sig := <-signals:
		p.stop()
		logf("probe-serve: %s: both ports closed", sig)
		return 0
	case err := <-p.failed:
		p.stop()
		logf("probe-serve: %v; both ports closed", err)
		return 1
	}
}
