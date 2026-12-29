package main

import (
	"sync/atomic"
	"testing"
	"time"
)

// The greeting of a page's talk is in its create, and GPT-Live does not always
// speak it (one of seven talks, browser_live_talk §4.15). The driver then sends
// the handoff's greeting once.

const pageGreeting = `Begin immediately and say exactly: "Pension 7741." Then pause and listen.`

func newPageGreeting(t *testing.T, change func(*fixture, *handoff)) (*fixture, *session) {
	t.Helper()
	f := newFixture(t)
	f.d.cfg.greetingRetry = defaultGreetingRetry
	h := pageHandoff(f, "s")
	h.Greeting = pageGreeting
	if change != nil {
		change(f, &h)
	}
	if status, out := f.request("POST", "/v1/sessions", f.d.cfg.controlToken, h); status != 200 {
		t.Fatal(status, out)
	}
	f.d.mu.Lock()
	s := f.d.sessions["s"]
	f.d.mu.Unlock()
	f.waitAttached(s, 1)
	waitTimer(t, f.clock, 500*time.Millisecond, "monitor")
	return f, s
}
func engineStarted(t *testing.T, f *fixture, s *session) {
	t.Helper()
	f.emit(startedEvent)
	eventually(t, func() bool { s.mu.Lock(); defer s.mu.Unlock(); return s.seen.seen["started"] })
}

func TestASilentVoiceOnAPageIsAskedToGreetOnce(t *testing.T) {
	var logged atomic.Int32
	f, s := newPageGreeting(t, func(f *fixture, _ *handoff) {
		f.d.log = func(name string, _ map[string]any) {
			if name == "greeting_retry_sent" {
				logged.Add(1)
			}
		}
	})
	ticks(t, f, 4) // the engine's start comes late
	engineStarted(t, f, s)
	ticks(t, f, 11)
	flushSession(t, s)
	if len(f.greetingCommands("srw_greeting_retry_s")) != 0 {
		t.Fatal("asked again while the first greeting may still come")
	}
	ticks(t, f, 1)
	eventually(t, func() bool { return len(f.greetingCommands("srw_greeting_retry_s")) == 1 })
	c := f.greetingCommands("srw_greeting_retry_s")[0]
	if c["type"] != "session.instructions.append" || c["content"] != pageGreeting || c["delegation_id"] != nil {
		t.Fatal(c)
	}
	ticks(t, f, 40)
	flushSession(t, s)
	if n := len(f.greetingCommands("srw_greeting_retry_s")); n != 1 || len(f.greetingCommands("srw_greeting_s")) != 0 || logged.Load() != 1 {
		t.Fatal("greeted more than once", n, logged.Load())
	}
	eventually(t, func() bool { return f.journalRows("srw_greeting_retry_s") == 1 })
}

func TestNobodyIsGreetedTwiceOnAPage(t *testing.T) {
	quiet := func(*testing.T, *fixture, *session) {}
	for name, c := range map[string]struct {
		change func(*fixture, *handoff)
		then   func(*testing.T, *fixture, *session)
	}{
		"the voice has spoken":  {nil, func(t *testing.T, f *fixture, s *session) { say(t, f, s, "assistant", "v1", "Pension") }},
		"the person has spoken": {nil, func(t *testing.T, f *fixture, s *session) { say(t, f, s, "caller", "p1", "Hallo?") }},
		"words were missed": {nil, func(t *testing.T, f *fixture, s *session) {
			s.mu.Lock()
			w := s.ws
			s.mu.Unlock()
			w.close()
			eventually(t, func() bool { s.mu.Lock(); defer s.mu.Unlock(); return s.ws == nil })
			ticks(t, f, 1)
			f.waitAttached(s, 2)
		}},
		"the second try is off": {func(f *fixture, _ *handoff) { f.d.cfg.greetingRetry = 0 }, quiet},
		"an older orchestrator": {func(_ *fixture, h *handoff) { h.Greeting = "" }, quiet},
	} {
		t.Run(name, func(t *testing.T) {
			f, s := newPageGreeting(t, c.change)
			engineStarted(t, f, s)
			c.then(t, f, s)
			ticks(t, f, 30)
			flushSession(t, s)
			if len(f.greetingCommands("srw_greeting_retry_s"))+len(f.greetingCommands("srw_greeting_s")) != 0 {
				t.Fatal("greeted again")
			}
		})
	}
	t.Run("the engine has not started", func(t *testing.T) {
		f, s := newPageGreeting(t, nil)
		ticks(t, f, 30)
		flushSession(t, s)
		if len(f.greetingCommands("srw_greeting_retry_s")) != 0 {
			t.Fatal("greeted a talk that has not begun")
		}
	})
}

func TestALinesOwnWaitForTheSecondGreetingCountsWhenLonger(t *testing.T) {
	f, s := newPageGreeting(t, func(f *fixture, _ *handoff) { f.d.cfg.greetingRetry = 9 * time.Second })
	engineStarted(t, f, s)
	ticks(t, f, 17)
	flushSession(t, s)
	if len(f.greetingCommands("srw_greeting_retry_s")) != 0 {
		t.Fatal("asked before greeting_retry_ms")
	}
	ticks(t, f, 1)
	eventually(t, func() bool { return len(f.greetingCommands("srw_greeting_retry_s")) == 1 })
}
