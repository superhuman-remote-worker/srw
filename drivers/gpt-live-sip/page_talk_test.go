package main

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"
)

// A talk a page has with the engine directly (browser_live_talk §4.15): it is
// running when the handoff comes, and it has no telephone.

const pagePrompt = "Persona 7741: the front desk of a hotel."

func pageHandoff(f *fixture, id string) handoff {
	h := testHandoff(id)
	at := f.clock.Now()
	h.Transport, h.AcceptedAt = "webrtc", &at
	h.Accept.Instructions, h.Accept.Voice = "", nil
	return h
}
func (f *fixture) pageTalk(t *testing.T) *session {
	t.Helper()
	status, out := f.request("POST", "/v1/sessions", f.d.cfg.controlToken, pageHandoff(f, "s"))
	if status != 200 || out["status"] != "active" {
		t.Fatal(status, out)
	}
	f.d.mu.Lock()
	s := f.d.sessions["s"]
	f.d.mu.Unlock()
	f.waitAttached(s, 1)
	return s
}
func (f *fixture) closes() (n int, ids []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, c := range f.commands {
		if c["type"] == "session.close" {
			n++
			ids = append(ids, str(c["event_id"]))
		}
	}
	return
}

// engineRequests are the REST requests the engine got (attach is none).
func (f *fixture) engineRequests() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := []string{}
	for _, r := range f.records {
		if strings.HasPrefix(r.path, "/v1/live/sessions/rtc_") {
			out = append(out, r.path)
		}
	}
	return out
}
func ended(s *session) bool {
	select {
	case <-s.done:
		return true
	default:
		return false
	}
}

func TestAPageTalkIsRecordedAndNeverAccepted(t *testing.T) {
	f := newFixture(t)
	f.d.cfg.greetingRetry = 2500 * time.Millisecond
	h := pageHandoff(f, "s")
	began := f.clock.Now().Add(-3 * time.Second)
	h.AcceptedAt = &began
	if status, out := f.request("POST", "/v1/sessions", f.d.cfg.controlToken, h); status != 200 || out["status"] != "active" {
		t.Fatal(status, out)
	}
	f.d.mu.Lock()
	s := f.d.sessions["s"]
	f.d.mu.Unlock()
	f.waitAttached(s, 1)
	if v := s.snapshot(); v.AcceptedAt == nil || !v.AcceptedAt.Equal(began) {
		t.Fatal("the talk's time does not start when the talk did", v.AcceptedAt)
	}
	// The engine's start carries the whole talk's settings. The journal is
	// what the job and the Cockpit read.
	f.emit(map[string]any{"type": "session.started", "event_id": "started", "session": map[string]any{
		"id": "rtc_s", "model": "gpt-live-1.1", "expires_at": 1798102391.0, "instructions": pagePrompt,
		"input": []any{map[string]any{"role": "developer", "content": pagePrompt}}, "audio": map[string]any{"output": map[string]any{"voice": "marin"}}}})
	f.emit(map[string]any{"type": "session.updated", "event_id": "updated", "session": map[string]any{"id": "rtc_s", "notes": pagePrompt}})
	say(t, f, s, "assistant", "v1", "Willkommen im Hotel.")
	replay, _ := s.subscribe()
	ticks(t, f, 20)
	flushSession(t, s)
	if n := f.countCommands("srw_greeting_s") + f.countCommands("srw_greeting_retry_s"); n != 0 {
		t.Fatal("greeted a talk whose greeting is in its create")
	}
	if got := f.engineRequests(); len(got) != 0 {
		t.Fatal("the engine was asked for more than the sideband", got)
	}
	row := f.journalRow("started")
	settings := object(object(row["payload"])["session"])
	if row["kind"] != "system" || len(settings) != 3 || settings["id"] != "rtc_s" || settings["model"] != "gpt-live-1.1" || settings["expires_at"] != 1798102391.0 {
		t.Fatal(row)
	}
	if f.journalRow("updated") == nil || f.journalRow("v1") == nil {
		t.Fatal("events are missing from the journal")
	}
	f.mu.Lock()
	records, _ := json.Marshal(f.records)
	f.mu.Unlock()
	stream, _ := json.Marshal(replay)
	if len(replay) != 3 || strings.Contains(string(records), "7741") || strings.Contains(string(stream), "7741") {
		t.Fatal("the talk's instructions reached the journal or the job's stream")
	}
}

// The file is what the orchestrator sends (tests/test_live_direct_unit.py holds
// its half against it).
func TestTheOrchestratorsHandoffOfAPageTalk(t *testing.T) {
	raw, err := os.ReadFile("testdata/page_handoff.json")
	if err != nil {
		t.Fatal(err)
	}
	f := newFixture(t)
	status, out := f.request("POST", "/v1/sessions", f.d.cfg.controlToken, json.RawMessage(raw))
	if status != 200 || out["status"] != "active" {
		t.Fatal(status, out)
	}
	f.d.mu.Lock()
	s := f.d.sessions["5b1f6a0e-2d53-4c55-9a55-0d6b6f0f7a11"]
	f.d.mu.Unlock()
	began := time.Date(2026, 12, 24, 9, 15, 42, 305117000, time.UTC)
	if s == nil || !s.h.page() || !s.view.AcceptedAt.Equal(began) || s.h.ProviderID != "rtc_page_7741" || s.h.Waiting != "WAITING" || *s.h.Limits.MaxDuration != 240 || *s.h.Limits.Fallback != 6 {
		t.Fatalf("%+v", s)
	}
	for _, path := range f.engineRequests() {
		t.Fatal("asked the engine for", path)
	}
}

func TestAPhoneCallKeepsItsJournalAndItsAccept(t *testing.T) {
	f := newFixture(t)
	h := testHandoff("s")
	h.Transport = "sip"
	if status, _ := f.request("POST", "/v1/sessions", f.d.cfg.controlToken, h); status != 200 {
		t.Fatal(status)
	}
	f.d.mu.Lock()
	s := f.d.sessions["s"]
	f.d.mu.Unlock()
	f.waitAttached(s, 1)
	f.emit(map[string]any{"type": "session.started", "event_id": "started", "session": map[string]any{"instructions": pagePrompt}})
	eventually(t, func() bool { flushSession(t, s); return f.journalRow("started") != nil })
	if object(object(f.journalRow("started")["payload"])["session"])["instructions"] != pagePrompt {
		t.Fatal(f.journalRow("started"))
	}
	if got := f.engineRequests(); len(got) != 1 || got[0] != "/v1/live/sessions/rtc_s/accept" {
		t.Fatal(got)
	}
}

func TestWhatAHandoffMustSayAboutItsTransport(t *testing.T) {
	f := newFixture(t)
	at := f.clock.Now()
	for name, change := range map[string]func(*handoff){
		"a page talk that has not begun":    func(h *handoff) { h.Transport = "webrtc" },
		"a phone call that has begun":       func(h *handoff) { h.AcceptedAt = &at },
		"a gateway talk that has begun":     func(h *handoff) { h.Transport, h.AcceptedAt = "websocket", &at },
		"a transport of tomorrow":           func(h *handoff) { h.Transport = "quic" },
		"a phone call without instructions": func(h *handoff) { h.Accept.Instructions = "" },
	} {
		h := testHandoff("s")
		change(&h)
		status, out := f.request("POST", "/v1/sessions", f.d.cfg.controlToken, h)
		if status != 400 || object(out["error"])["code"] != "invalid_handoff" {
			t.Error(name, status, out)
		}
	}
	if got := f.engineRequests(); len(got) != 0 {
		t.Fatal("a refused handoff reached the engine", got)
	}
	// A driver of before 12-2026 knows neither field and takes this handoff for a
	// phone call. It refuses one without instructions, and a page talk has none:
	// the engine got them with the create.
	b, _ := json.Marshal(pageHandoff(f, "s"))
	if strings.Contains(string(b), "Instructions") {
		t.Fatal("the page talk of these tests carries instructions", string(b))
	}
}

func TestReadyzSaysWhichTransportsTheDriverTakes(t *testing.T) {
	f := newFixture(t)
	if _, err := f.d.x.getCredential(f.d.ctx); err != nil {
		t.Fatal(err)
	}
	status, out := f.request("GET", "/readyz", "", nil)
	b, _ := json.Marshal(out["transports"])
	if status != 200 || out["ok"] != true || string(b) != `["sip","websocket","webrtc"]` {
		t.Fatal(status, out)
	}
}

func TestAPageTalkHasNoTransfer(t *testing.T) {
	f := newFixture(t)
	s := f.pageTalk(t)
	if s.h.TransferTarget != "" {
		t.Fatal("inherited the line's transfer target")
	}
	for _, body := range []map[string]any{{}, {"target": "tel:+4930123456"}} {
		status, out := f.request("POST", "/v1/sessions/s/transfer", testToken, body)
		if status != 400 || object(out["error"])["code"] != "missing_target" {
			t.Fatal(status, out)
		}
	}
	if got := f.engineRequests(); len(got) != 0 {
		t.Fatal(got)
	}
}

func TestThePageTalksJobHangsUpOverTheSideband(t *testing.T) {
	f := newFixture(t)
	s := f.pageTalk(t)
	if status, out := f.request("POST", "/v1/sessions/s/hangup", testToken, nil); status != 200 || out["ok"] != true {
		t.Fatal(status, out)
	}
	eventually(t, func() bool { return ended(s) })
	v := s.snapshot()
	if n, _ := f.closes(); n != 1 || *v.CloseReason != "close_requested" || *v.UsageSeconds != 51 {
		t.Fatal(n, v)
	}
	if got := f.engineRequests(); len(got) != 0 {
		t.Fatal(got)
	}
	if status, _ := f.request("POST", "/v1/sessions/s/hangup", testToken, nil); status != 409 {
		t.Fatal("hung up a talk that is over", status)
	}
}

func TestThePageTalksMaximumDuration(t *testing.T) {
	f := newFixture(t)
	f.d.cfg.limits.MaxDuration = 60
	f.mu.Lock()
	f.ignoreClose = true
	f.mu.Unlock()
	s := f.pageTalk(t)
	ticks(t, f, 119)
	if n, _ := f.closes(); n != 0 {
		t.Fatal("closed early")
	}
	ticks(t, f, 1)
	eventually(t, func() bool { n, _ := f.closes(); return n == 1 })
	// A close the engine does not act on is asked for again, but not at every
	// tick: every one of them would be another request for as long as the talk lasts.
	ticks(t, f, 19)
	if n, _ := f.closes(); n != 1 {
		t.Fatal("asked again too soon", n)
	}
	ticks(t, f, 1)
	eventually(t, func() bool { n, _ := f.closes(); return n == 2 })
	// A new sideband cannot know what the old one still delivered.
	f.mu.Lock()
	first := f.sockets[0]
	f.ignoreClose = false
	f.mu.Unlock()
	first.conn.Close()
	advanceFrom(t, f.clock, 250*time.Millisecond, "readLoop")
	f.waitAttached(s, 2)
	f.clock.advance(250 * time.Millisecond) // the monitor's next tick
	eventually(t, func() bool { return ended(s) })
	n, ids := f.closes()
	if n != 3 || ids[0] != "srw_max_duration_s" || ids[2] != ids[0] || f.journalRows("srw_max_duration_s") != 1 {
		t.Fatal(n, ids)
	}
	if row := f.journalRow("srw_max_duration_s"); object(row["payload"])["reason"] != "max_duration" {
		t.Fatal(row)
	}
	if got := f.engineRequests(); len(got) != 0 {
		t.Fatal(got)
	}
}

func TestAPageTalkAlwaysEndsAfterSilence(t *testing.T) {
	// A page that vanished says nothing, and nobody is billed for its silence.
	for name, c := range map[string]struct {
		set   time.Duration
		ticks int
	}{"by default": {0, 120}, "as the line says": {20 * time.Second, 40}} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			f.d.cfg.idleHangup = c.set
			s := f.pageTalk(t)
			ticks(t, f, c.ticks-1)
			if n, _ := f.closes(); n != 0 {
				t.Fatal("closed early")
			}
			ticks(t, f, 1)
			eventually(t, func() bool { return ended(s) })
			if n, _ := f.closes(); n != 1 || *s.snapshot().CloseReason != "idle" {
				t.Fatal(n, *s.snapshot().CloseReason)
			}
			if got := f.engineRequests(); len(got) != 0 {
				t.Fatal(got)
			}
		})
	}
}

func TestAnAdoptedPageTalk(t *testing.T) {
	f := newFixture(t)
	f.d.cfg.limits.MaxDuration = 60
	h := pageHandoff(f, "s")
	b, _ := json.Marshal(h)
	var body map[string]any
	_ = json.Unmarshal(b, &body)
	// The pod before this one asked for the end and died before it came.
	f.mu.Lock()
	f.adoptSessions = []map[string]any{{"session_id": "s", "provider_session_id": "rtc_s", "job_id": "job", "accepted_at": f.clock.Now().Add(-61 * time.Second), "attached_at": nil, "handoff": body, "sent_event_ids": []string{"srw_max_duration_s"}}}
	f.mu.Unlock()
	f.d.adopt()
	f.d.mu.Lock()
	s := f.d.sessions["s"]
	f.d.mu.Unlock()
	if s == nil {
		t.Fatal("not adopted")
	}
	f.waitAttached(s, 1)
	ticks(t, f, 1)
	eventually(t, func() bool { return ended(s) })
	if n, _ := f.closes(); n != 1 || len(f.engineRequests()) != 0 {
		t.Fatal(n, f.engineRequests())
	}
}

func TestAVoiceOfOnesOwnReachesTheAccept(t *testing.T) {
	for name, c := range map[string]struct{ voice, want string }{
		"a name":     {`"cedar"`, `"cedar"`},
		"nothing":    {`""`, `"marin"`},
		"null":       {`null`, `"marin"`},
		"a clone":    {`{"id": "voice_41f"}`, `{"id":"voice_41f"}`},
		"no id":      {`{"id": " "}`, ``},
		"a number":   {`7`, ``},
		"more words": {`{"id": "voice_41f", "instructions": "x"}`, `{"id":"voice_41f"}`},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			b, _ := json.Marshal(testHandoff("s"))
			var body map[string]any
			_ = json.Unmarshal(b, &body)
			var voice any
			_ = json.Unmarshal([]byte(c.voice), &voice)
			object(body["accept"])["voice"] = voice
			status, _ := f.request("POST", "/v1/sessions", f.d.cfg.controlToken, body)
			if c.want == "" {
				if status != 400 {
					t.Fatal("accepted", status)
				}
				return
			}
			f.mu.Lock()
			defer f.mu.Unlock()
			for _, r := range f.records {
				if strings.HasSuffix(r.path, "/accept") {
					got, _ := json.Marshal(object(object(object(r.body["session"])["audio"])["output"])["voice"])
					if status != 200 || string(got) != c.want {
						t.Fatal(status, string(got))
					}
					return
				}
			}
			t.Fatal("no accept", status)
		})
	}
}
