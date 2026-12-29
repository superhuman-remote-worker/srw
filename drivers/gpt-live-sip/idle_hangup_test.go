package main

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

// The end after silence (browser_live_talk §4.5): a page nobody talks to, or a
// caller who walked away, must not keep the line until its maximum duration.

const hangupPath = "/v1/live/sessions/rtc_s/hangup"

func (f *fixture) journalRow(id string) map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, r := range f.records {
		if strings.HasSuffix(r.path, "/events") {
			for _, v := range r.body["events"].([]any) {
				if object(v)["event_id"] == id {
					return object(v)
				}
			}
		}
	}
	return nil
}
func (f *fixture) delegate(t *testing.T, s *session, id string) {
	t.Helper()
	f.emit(map[string]any{"type": "session.delegation.created", "event_id": "e_" + id, "delegation": map[string]any{"id": id}})
	eventually(t, func() bool { s.mu.Lock(); defer s.mu.Unlock(); _, ok := s.delegations[id]; return ok })
}
func (f *fixture) answer(t *testing.T, delegation string) {
	t.Helper()
	status, out := f.request("POST", "/v1/sessions/s/append", testToken, map[string]any{"kind": "commentary", "text": "Open until 22:00.", "delegation_id": delegation, "event_id": "answer_" + delegation})
	if status != 200 || out["ok"] != true {
		t.Fatal(status, out)
	}
}

// newQuietFixture: a greeted call with the nudges off and the end after
// silence at 20 s, 40 of the monitor's ticks.
func newQuietFixture(t *testing.T) (*fixture, *session) {
	t.Helper()
	f, s := newIdleFixture(t)
	f.d.cfg.idleNudgeMax = 0
	f.d.cfg.idleHangup = 20 * time.Second
	return f, s
}

// expectHangup wants the hang-up at the n-th tick from now, and not before.
func expectHangup(t *testing.T, f *fixture, n int) {
	t.Helper()
	ticks(t, f, n-1)
	if got := f.pathCount(hangupPath); got != 0 {
		t.Fatal("hung up before idle_hangup_s")
	}
	ticks(t, f, 1)
	eventually(t, func() bool { return f.pathCount(hangupPath) == 1 })
}

func TestIdleHangupDefaultsAndBounds(t *testing.T) {
	identity := "sdi_" + strings.Repeat("A", 49)
	if cfg, err := parseConfig(validRequest(), identity); err != nil || cfg.idleHangup != 0 {
		t.Fatal("a line without the setting must never end after silence", cfg, err)
	}
	for _, v := range []int{0, 1, 600} {
		r := validRequest()
		r.Connector.Config.IdleHangup = &v
		if cfg, err := parseConfig(r, identity); err != nil || cfg.idleHangup != time.Duration(v)*time.Second {
			t.Fatal(v, cfg, err)
		}
	}
	for _, v := range []int{-1, 601} {
		r := validRequest()
		r.Connector.Config.IdleHangup = &v
		if _, err := parseConfig(r, identity); err == nil || !strings.Contains(err.Error(), "idle_hangup_s") {
			t.Fatal("accepted", v, err)
		}
	}
	var c connectorConfig
	if err := json.Unmarshal([]byte(`{"idle_hangup_s": 37, "a_setting_of_tomorrow": true}`), &c); err != nil || c.IdleHangup == nil || *c.IdleHangup != 37 {
		t.Fatal("the key is not read, or an unknown one refuses the file", c, err)
	}
}

func TestIdleHangupEndsAQuietLine(t *testing.T) {
	f, s := newQuietFixture(t)
	f.mu.Lock()
	f.closeOnHangup = true
	f.mu.Unlock()
	say(t, f, s, "assistant", "v1", "Guten Tag.")
	ticks(t, f, 30)
	// Speech of either side starts the silence again.
	say(t, f, s, "caller", "c1", "Danke, das war alles.")
	ticks(t, f, 39)
	if f.pathCount(hangupPath) != 0 {
		t.Fatal("hung up before idle_hangup_s")
	}
	advanceFrom(t, f.clock, 500*time.Millisecond, "monitor")
	eventually(t, func() bool {
		select {
		case <-s.done:
			return true
		default:
			return false
		}
	})
	if f.pathCount(hangupPath) != 1 {
		t.Fatal("not hung up exactly once")
	}
	row := f.journalRow("srw_idle_hangup_s")
	if row["kind"] != "hangup" || row["speaker"] != "recorder" || object(row["payload"])["reason"] != "idle" {
		t.Fatal(row)
	}
	// The end itself says so too: the job, the call card and the session's
	// row read the close reason. The engine's own word stays beside it.
	closed := object(f.journalRow("close_hangup")["payload"])
	if closed["reason"] != "idle" || closed["raw_reason"] != "close_requested" {
		t.Fatal(closed)
	}
	if v := s.snapshot(); v.Status != "ended" || *v.CloseReason != "idle" || s.closed["reason"] != "idle" {
		t.Fatal(v, s.closed)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, r := range f.records {
		if strings.HasSuffix(r.path, "/state") && r.body["status"] == "ended" && r.body["close_reason"] == "idle" {
			return
		}
	}
	t.Fatal("the ended state does not say idle")
}

func TestIdleHangupIsOffByDefault(t *testing.T) {
	f, s := newIdleFixture(t)
	say(t, f, s, "assistant", "v1", "Guten Tag.")
	ticks(t, f, 200)
	if f.pathCount(hangupPath) != 0 || f.countCommands("srw_idle_s_2") != 1 {
		t.Fatal("a line without idle_hangup_s must only nudge")
	}
}

func TestIdleHangupBesideTheNudges(t *testing.T) {
	t.Run("the nudges come first", func(t *testing.T) {
		// 8 s: asked. 16 s: asked again. 20 s after that nobody has answered.
		f, s := newQuietFixture(t)
		f.d.cfg.idleNudgeMax = 2
		say(t, f, s, "assistant", "v1", "Guten Tag.")
		ticks(t, f, 32)
		eventually(t, func() bool { return f.countCommands("srw_idle_s_2") == 1 })
		expectHangup(t, f, 40)
		if f.countCommands("srw_idle_s_3") != 0 {
			t.Fatal("nudged past idle_nudge_max")
		}
	})
	t.Run("the voice's question counts as speech", func(t *testing.T) {
		f, s := newQuietFixture(t)
		f.d.cfg.idleNudgeMax = 1
		say(t, f, s, "assistant", "v1", "Guten Tag.")
		ticks(t, f, 16)
		eventually(t, func() bool { return f.countCommands("srw_idle_s_1") == 1 })
		ticks(t, f, 4)
		say(t, f, s, "assistant", "v2", "Sind Sie noch da?")
		expectHangup(t, f, 40)
	})
	t.Run("the hang-up wins a tie", func(t *testing.T) {
		f, s := newQuietFixture(t)
		f.d.cfg.idleNudgeMax = 2
		f.d.cfg.idleHangup = f.d.cfg.idleNudge
		say(t, f, s, "assistant", "v1", "Guten Tag.")
		expectHangup(t, f, 16)
		if f.countCommands("srw_idle_s_1") != 0 {
			t.Fatal("asked a line it had just hung up")
		}
	})
}

func TestNoIdleHangupWhileAQuestionIsOpen(t *testing.T) {
	f, s := newQuietFixture(t)
	if status, view := f.request("POST", "/v1/sessions/s/attach", testToken, map[string]any{}); status != 200 || view["attached_at"] == nil {
		t.Fatal(status, view)
	}
	say(t, f, s, "assistant", "v1", "Einen Moment, ich schaue nach.")
	f.delegate(t, s, "del1")
	ticks(t, f, 100)
	// The caller paused, and the rest came as the next question.
	f.delegate(t, s, "del2")
	ticks(t, f, 100)
	f.answer(t, "del1")
	ticks(t, f, 60)
	if f.pathCount(hangupPath) != 0 {
		t.Fatal("hung up while the back office was working")
	}
	f.answer(t, "del2")
	expectHangup(t, f, 40)
}

func TestIdleHangupAfterAnAnswerThatCoversAnEarlierQuestion(t *testing.T) {
	// The job answers the latest of two questions and means both.
	f, s := newQuietFixture(t)
	if status, view := f.request("POST", "/v1/sessions/s/attach", testToken, map[string]any{}); status != 200 || view["attached_at"] == nil {
		t.Fatal(status, view)
	}
	f.delegate(t, s, "del1")
	f.delegate(t, s, "del2")
	f.answer(t, "del2")
	expectHangup(t, f, 40)
}

func TestIdleHangupWhenNobodyEverSpoke(t *testing.T) {
	// The page vanished: no voice, no caller. The quiet starts at the greeting.
	f, _ := newQuietFixture(t)
	expectHangup(t, f, 40)
}

func TestIdleHangupOnALineWithoutAGreeting(t *testing.T) {
	// Nothing is sent and nothing is said: the quiet starts at the accept.
	f := newFixture(t)
	f.d.cfg.idleHangup = 20 * time.Second
	h := testHandoff("s")
	h.Greeting = ""
	if status, out := f.request("POST", "/v1/sessions", f.d.cfg.controlToken, h); status != 200 {
		t.Fatal(status, out)
	}
	f.d.mu.Lock()
	s := f.d.sessions["s"]
	f.d.mu.Unlock()
	f.waitAttached(s, 1)
	expectHangup(t, f, 40)
}

func TestIdleHangupWaitsForTheGreeting(t *testing.T) {
	f := newFixture(t)
	f.d.cfg.greetingDelay = 10 * time.Second
	f.d.cfg.idleHangup = 5 * time.Second
	f.begin("s")
	ticks(t, f, 19)
	if f.pathCount(hangupPath) != 0 {
		t.Fatal("hung up before the voice said its first word")
	}
	ticks(t, f, 1)
	eventually(t, func() bool { return f.countCommands("srw_greeting_s") == 1 })
	expectHangup(t, f, 10)
}

func TestIdleHangupCountsAnewAfterAReconnect(t *testing.T) {
	// What was said while the sideband was down is unknown.
	f, s := newQuietFixture(t)
	say(t, f, s, "assistant", "v1", "Guten Tag.")
	ticks(t, f, 30)
	f.mu.Lock()
	first := f.sockets[0]
	f.mu.Unlock()
	first.conn.Close()
	eventually(t, func() bool { s.mu.Lock(); defer s.mu.Unlock(); return s.ws == nil })
	ticks(t, f, 1)
	f.waitAttached(s, 2)
	expectHangup(t, f, 40)
}

func TestIdleHangupAfterAdoptionNeedsALifeSign(t *testing.T) {
	// A new pod does not know whether a question is open.
	f := newFixture(t)
	f.d.cfg.idleHangup = 20 * time.Second
	b, _ := json.Marshal(testHandoff("s"))
	var body map[string]any
	_ = json.Unmarshal(b, &body)
	now := f.clock.Now()
	f.mu.Lock()
	f.adoptSessions = []map[string]any{{"session_id": "s", "provider_session_id": "rtc_s", "job_id": "job", "accepted_at": now, "attached_at": now, "handoff": body, "sent_event_ids": []string{"srw_greeting_s"}}}
	f.mu.Unlock()
	f.d.adopt()
	f.d.mu.Lock()
	s := f.d.sessions["s"]
	f.d.mu.Unlock()
	f.waitAttached(s, 1)
	ticks(t, f, 60)
	if f.pathCount(hangupPath) != 0 {
		t.Fatal("hung up a call it knows nothing about")
	}
	say(t, f, s, "assistant", "v1", "Das Zimmer ist frei.")
	expectHangup(t, f, 40)
}

func TestARefusedIdleHangupIsTriedAgain(t *testing.T) {
	f, s := newQuietFixture(t)
	f.mu.Lock()
	f.hangupFailures = 1
	f.mu.Unlock()
	expectHangup(t, f, 40)
	flushSession(t, s)
	if f.journalRow("srw_idle_hangup_s") != nil {
		t.Fatal("a refused hang-up is journaled")
	}
	ticks(t, f, 1)
	eventually(t, func() bool { return f.pathCount(hangupPath) == 2 })
	ticks(t, f, 10)
	flushSession(t, s)
	if f.pathCount(hangupPath) != 2 || f.journalRows("srw_idle_hangup_s") != 1 {
		t.Fatal("hung up again after it worked")
	}
}

func TestTheMaximumDurationIsNoIdleEnd(t *testing.T) {
	f, s := newQuietFixture(t)
	f.d.cfg.idleHangup = 60 * time.Second
	max := 60
	s.mu.Lock()
	s.h.Limits.MaxDuration = &max
	s.mu.Unlock()
	ticks(t, f, 130)
	flushSession(t, s)
	if f.pathCount(hangupPath) != 1 || f.journalRows("srw_max_duration_s") != 1 || f.journalRow("srw_idle_hangup_s") != nil {
		t.Fatal("two hang-ups for one end")
	}
	f.emit(map[string]any{"type": "session.closed", "event_id": "c", "reason": "close_requested"})
	eventually(t, func() bool { return s.snapshot().Status == "ended" })
	if v := s.snapshot(); *v.CloseReason != "close_requested" {
		t.Fatal(*v.CloseReason)
	}
}
