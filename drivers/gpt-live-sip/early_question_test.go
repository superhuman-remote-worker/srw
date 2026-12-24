package main

import (
	"encoding/json"
	"testing"
)

// A question asked before the job has joined: the job answers it when it joins
// (tests/test_live_voice_subagent.py), and until then the voice says that it takes a moment.
// Only a job that failed, or that takes too long, gets the fallback text.

const waitingLine = "Say that this takes longer 7741"

func newWaitingFixture(t *testing.T, page bool, change func(*handoff)) (*fixture, *session) {
	t.Helper()
	f := newFixture(t)
	f.d.cfg.idleNudge, f.d.cfg.idleNudgeMax = defaultIdleNudge, defaultIdleNudgeMax
	h := testHandoff("s")
	if page {
		h = pageHandoff(f, "s")
	}
	h.Waiting, h.Idle = waitingLine, "Nudge"
	if change != nil {
		change(&h)
	}
	if status, out := f.request("POST", "/v1/sessions", f.d.cfg.controlToken, h); status != 200 {
		t.Fatal(status, out)
	}
	f.d.mu.Lock()
	s := f.d.sessions["s"]
	f.d.mu.Unlock()
	f.waitAttached(s, 1)
	if !page {
		eventually(t, func() bool { return f.countCommands("srw_greeting_s") == 1 })
	}
	return f, s
}

func (f *fixture) command(id string) map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, c := range f.commands {
		if c["event_id"] == id {
			return c
		}
	}
	return nil
}

// rows are the journal's rows of one kind about one question.
func (f *fixture) rows(kind, delegation string) (found []map[string]any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, r := range f.records {
		events, _ := r.body["events"].([]any)
		for _, e := range events {
			if row := object(e); row["kind"] == kind && row["delegation_id"] == delegation {
				found = append(found, row)
			}
		}
	}
	return
}

func (f *fixture) attach(t *testing.T) {
	t.Helper()
	if status, view := f.request("POST", "/v1/sessions/s/attach", testToken, map[string]any{}); status != 200 || view["attached_at"] == nil {
		t.Fatal(status, view)
	}
}

func TestAnEarlyQuestionStaysOpenUntilTheJobJoins(t *testing.T) {
	for name, page := range map[string]bool{"phone": false, "page": true} {
		t.Run(name, func(t *testing.T) {
			f, s := newWaitingFixture(t, page, nil)
			ticks(t, f, 4)
			f.delegate(t, s, "del1")
			say(t, f, s, "assistant", "v1", "One moment, I'll check.")
			ticks(t, f, 15)
			if f.countCommands("srw_waiting_s_del1") != 0 {
				t.Fatal("said that it takes longer before no_job_fallback_s")
			}
			ticks(t, f, 1)
			eventually(t, func() bool { return f.countCommands("srw_waiting_s_del1") == 1 })
			line := f.command("srw_waiting_s_del1")
			if line["type"] != "session.instructions.append" || line["content"] != waitingLine || line["delegation_id"] != "del1" {
				t.Fatal(line)
			}
			// To the 45th second of a workspace that starts: said once, not
			// given up, and nobody asks a waiting person whether they are there.
			ticks(t, f, 70)
			f.attach(t)
			ticks(t, f, 120)
			flushSession(t, s)
			if n := f.countCommands("srw_waiting_s_del1"); n != 1 {
				t.Fatal("said", n, "times that it takes longer")
			}
			if f.countCommands("srw_fallback_s_del1") != 0 || f.countCommands("srw_idle_s_1") != 0 {
				t.Fatal("gave up on a job that was on its way")
			}
			// The job must not read the line as the end of the question.
			if rows := f.rows("instruction", "del1"); len(rows) != 1 || rows[0]["text"] != waitingLine || rows[0]["speaker"] != "recorder" {
				t.Fatal(rows)
			}
			if rows := f.rows("fallback", "del1"); len(rows) != 0 {
				t.Fatal(rows)
			}
			if n, _ := f.closes(); n != 0 || s.snapshot().Status != "active" {
				t.Fatal("ended a talk whose question was open")
			}
		})
	}
}

func TestAnEarlyQuestionIsGivenUpOnlyWithoutAJob(t *testing.T) {
	t.Run("the job is over before the line is due", func(t *testing.T) {
		f, s := newWaitingFixture(t, false, nil)
		f.setJobOver()
		ticks(t, f, 12)
		f.delegate(t, s, "del1")
		ticks(t, f, 8) // the 10th second: the lease's answer names the job
		eventually(t, func() bool { s.mu.Lock(); defer s.mu.Unlock(); return s.jobOver })
		ticks(t, f, 7)
		if f.countCommands("srw_fallback_s_del1") != 0 {
			t.Fatal("gave up before no_job_fallback_s")
		}
		ticks(t, f, 1)
		eventually(t, func() bool { return f.countCommands("srw_fallback_s_del1") == 1 })
		if c := f.command("srw_fallback_s_del1"); c["type"] != "session.commentary.append" || c["content"] != "Please wait" || c["delegation_id"] != "del1" {
			t.Fatal(c)
		}
		ticks(t, f, 4)
		flushSession(t, s)
		if f.countCommands("srw_waiting_s_del1") != 0 || len(f.rows("fallback", "del1")) != 1 {
			t.Fatal("promised an answer of a job that is over")
		}
	})
	t.Run("the job fails while the person waits", func(t *testing.T) {
		f, s := newWaitingFixture(t, true, nil)
		f.delegate(t, s, "del0")
		ticks(t, f, 2)
		f.delegate(t, s, "del1")
		ticks(t, f, 14)
		eventually(t, func() bool { return f.countCommands("srw_waiting_s_del1") == 1 })
		f.setJobOver()
		ticks(t, f, 4)
		eventually(t, func() bool { s.mu.Lock(); defer s.mu.Unlock(); return s.jobOver })
		// Not two sentences in a row: no_job_fallback_s after the first one.
		ticks(t, f, 11)
		if f.countCommands("srw_fallback_s_del1") != 0 {
			t.Fatal("gave up right after it had said that it takes longer")
		}
		ticks(t, f, 1)
		eventually(t, func() bool { return f.countCommands("srw_fallback_s_del1") == 1 })
	})
	t.Run("the job takes too long", func(t *testing.T) {
		f, s := newWaitingFixture(t, true, nil)
		f.delegate(t, s, "del1")
		ticks(t, f, 179)
		if f.countCommands("srw_fallback_s_del1") != 0 || f.countCommands("srw_waiting_s_del1") != 1 {
			t.Fatal("gave up before the job had its time")
		}
		ticks(t, f, 1)
		eventually(t, func() bool { return f.countCommands("srw_fallback_s_del1") == 1 })
		// From now on it is a talk without a job: nobody is told to wait.
		f.delegate(t, s, "del2")
		ticks(t, f, 15)
		if f.countCommands("srw_fallback_s_del2") != 0 {
			t.Fatal("gave the next question up before no_job_fallback_s")
		}
		ticks(t, f, 1)
		eventually(t, func() bool { return f.countCommands("srw_fallback_s_del2") == 1 })
		if f.countCommands("srw_waiting_s_del2") != 0 {
			t.Fatal("promised an answer of a job that does not come")
		}
	})
	t.Run("a longer no_job_fallback_s of the operator", func(t *testing.T) {
		f, s := newWaitingFixture(t, false, func(h *handoff) { n := 100; h.Limits.Fallback = &n })
		f.delegate(t, s, "del1")
		ticks(t, f, 199)
		if f.countCommands("srw_fallback_s_del1") != 0 {
			t.Fatal("said something before the operator's no_job_fallback_s")
		}
		ticks(t, f, 1)
		eventually(t, func() bool { return f.countCommands("srw_fallback_s_del1") == 1 })
		if f.countCommands("srw_waiting_s_del1") != 0 {
			t.Fatal("both sentences at once")
		}
	})
}

func TestSeveralEarlyQuestionsGetOneSentence(t *testing.T) {
	f, s := newWaitingFixture(t, false, nil)
	f.delegate(t, s, "del1")
	ticks(t, f, 6)
	f.delegate(t, s, "del2")
	ticks(t, f, 10)
	eventually(t, func() bool { return f.countCommands("srw_waiting_s_del2") == 1 })
	ticks(t, f, 10)
	// A question of its own, later: that person waits anew.
	f.delegate(t, s, "del3")
	ticks(t, f, 16)
	eventually(t, func() bool { return f.countCommands("srw_waiting_s_del3") == 1 })
	f.setJobOver()
	ticks(t, f, 40)
	eventually(t, func() bool { return f.countCommands("srw_fallback_s_del3") == 1 })
	flushSession(t, s)
	for id, n := range map[string]int{"srw_waiting_s_del1": 0, "srw_waiting_s_del2": 1, "srw_waiting_s_del3": 1, "srw_fallback_s_del1": 0, "srw_fallback_s_del2": 0, "srw_fallback_s_del3": 1} {
		if got := f.countCommands(id); got != n {
			t.Fatal(id, "sent", got, "times instead of", n)
		}
	}
	// The job reads in the journal that each of them was given up.
	for _, id := range []string{"del1", "del2", "del3"} {
		if rows := f.rows("fallback", id); len(rows) != 1 || rows[0]["event_id"] != "srw_fallback_s_"+id || rows[0]["text"] != "Please wait" {
			t.Fatal(id, rows)
		}
	}
	// Nothing is open any more, so the quiet line is asked about.
	say(t, f, s, "assistant", "v1", "A colleague will call.")
	ticks(t, f, 16)
	eventually(t, func() bool { return f.countCommands("srw_idle_s_1") == 1 })
}

func TestTheLineAboutAnEarlyQuestionWaitsForAPause(t *testing.T) {
	f, s := newWaitingFixture(t, true, nil)
	f.delegate(t, s, "del1")
	ticks(t, f, 14)
	for i, words := range []string{"And when", " does the", " pool open?"} {
		say(t, f, s, "caller", "c"+words, words)
		ticks(t, f, 1)
		if f.countCommands("srw_waiting_s_del1") != 0 {
			t.Fatal("spoke over the person at delta", i)
		}
	}
	ticks(t, f, 1)
	eventually(t, func() bool { return f.countCommands("srw_waiting_s_del1") == 1 })
}

// The claim with which a driver takes a talk says it too: the first renewal comes
// after no_job_fallback_s.
func TestAnEarlyQuestionOfAJobThatIsOverFromTheStart(t *testing.T) {
	for name, adopted := range map[string]bool{"a new talk": false, "a talk of another driver": true} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			f.setJobOver()
			h := pageHandoff(f, "s")
			h.Waiting = waitingLine
			if adopted {
				raw, _ := json.Marshal(h)
				f.mu.Lock()
				f.adoptSessions = []map[string]any{{"session_id": "s", "provider_session_id": "rtc_s", "job_id": "job", "accepted_at": f.clock.Now(), "attached_at": nil, "handoff": json.RawMessage(raw)}}
				f.mu.Unlock()
				f.d.adopt()
			} else if status, out := f.request("POST", "/v1/sessions", f.d.cfg.controlToken, h); status != 200 {
				t.Fatal(status, out)
			}
			f.d.mu.Lock()
			s := f.d.sessions["s"]
			f.d.mu.Unlock()
			f.waitAttached(s, 1)
			f.delegate(t, s, "del1")
			ticks(t, f, 16)
			eventually(t, func() bool { return f.countCommands("srw_fallback_s_del1") == 1 })
			if f.countCommands("srw_waiting_s_del1") != 0 {
				t.Fatal("promised an answer of a job that is over")
			}
		})
	}
}

// The job can join between the monitor's look and its append.
func TestNothingIsSaidAboutAnEarlyQuestionOnceTheJobIsThere(t *testing.T) {
	f, s := newWaitingFixture(t, false, nil)
	f.delegate(t, s, "del1")
	f.attach(t)
	s.mu.Lock()
	w := s.ws
	s.mu.Unlock()
	for _, coming := range []bool{true, false} {
		if err := s.speakOfEarlyQuestions(w, []string{"del1"}, coming); err != nil {
			t.Fatal(err)
		}
	}
	f.answer(t, "del1") // the sideband is read in order: nothing came before it
	flushSession(t, s)
	if f.countCommands("srw_waiting_s_del1") != 0 || f.countCommands("srw_fallback_s_del1") != 0 || len(f.rows("fallback", "del1")) != 0 {
		t.Fatal("spoke for a job that was there")
	}
}

func TestAnAnsweredEarlyQuestionIsNotMentionedAgain(t *testing.T) {
	f, s := newWaitingFixture(t, true, nil)
	f.delegate(t, s, "del1")
	ticks(t, f, 10)
	f.attach(t)
	f.answer(t, "del1")
	ticks(t, f, 100)
	flushSession(t, s)
	if f.countCommands("srw_waiting_s_del1") != 0 || f.countCommands("srw_fallback_s_del1") != 0 {
		t.Fatal("spoke about a question the job had answered")
	}
}

// An orchestrator from before the line sends no text for it.
func TestAHandoffWithoutTheWaitingLineKeepsTheFallback(t *testing.T) {
	f, s := newWaitingFixture(t, false, func(h *handoff) { h.Waiting = "" })
	f.delegate(t, s, "del1")
	ticks(t, f, 16)
	eventually(t, func() bool { return f.countCommands("srw_fallback_s_del1") == 1 })
	if f.countCommands("srw_waiting_s_del1") != 0 {
		t.Fatal("sent an empty line")
	}
}

func (f *fixture) setJobOver() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.jobOver = true
}
