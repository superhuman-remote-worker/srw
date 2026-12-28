package cmd

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/superhuman-remote-worker/srw/cli/internal/exit"
)

const memoryContent = "## How they want things done\n- Uses pnpm (2026-11-23)\n"

// memoryServer answers the memory routes and records what was sent.
func memoryServer(h *harness) *[]map[string]any {
	sent := &[]map[string]any{}
	note := func(extra map[string]any) map[string]any {
		answer := map[string]any{
			"available": true, "reason": nil, "reason_text": nil, "paused": false,
			"content": memoryContent, "blob": "b1",
			"used":   map[string]any{"lines": 1, "characters": len(memoryContent)},
			"limits": map[string]any{"lines": 200, "characters": 20000, "line_characters": 500},
		}
		for key, value := range extra {
			answer[key] = value
		}
		return answer
	}
	record := func(r *http.Request) map[string]any {
		body := map[string]any{}
		data, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(data, &body)
		*sent = append(*sent, body)
		return body
	}
	reply := func(w http.ResponseWriter, status int, body any) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		json.NewEncoder(w).Encode(body)
	}
	h.routes = map[string]http.HandlerFunc{
		"GET /api/me/memory": func(w http.ResponseWriter, r *http.Request) {
			reply(w, 200, note(nil))
		},
		"POST /api/me/memory/edits": func(w http.ResponseWriter, r *http.Request) {
			body := record(r)
			operation := body["operations"].([]any)[0].(map[string]any)
			if operation["line"] == "coffee" {
				reply(w, 422, map[string]any{"detail": map[string]any{
					"code": "no_match", "message": "Not saved: no line contains \"coffee\". Your notes are empty.",
				}})
				return
			}
			reply(w, 200, note(map[string]any{"result": "Saved. Your notes have 1 of 200 lines."}))
		},
		"POST /api/me/memory/pause": func(w http.ResponseWriter, r *http.Request) {
			body := record(r)
			reply(w, 200, map[string]any{"paused": body["paused"]})
		},
		"GET /api/me/memory/history": func(w http.ResponseWriter, r *http.Request) {
			reply(w, 200, map[string]any{"page": 1, "entries": []any{
				map[string]any{"commit": "c1", "writer": "agent", "action": "add", "outside": false},
			}})
		},
		"GET /api/me/memory/history/c1": func(w http.ResponseWriter, r *http.Request) {
			reply(w, 200, map[string]any{"commit": "c1", "content": memoryContent})
		},
		"POST /api/me/memory/restore": func(w http.ResponseWriter, r *http.Request) {
			record(r)
			reply(w, 200, note(nil))
		},
		"DELETE /api/me/memory": func(w http.ResponseWriter, r *http.Request) {
			reply(w, 200, note(map[string]any{"content": "", "blob": nil}))
		},
		"GET /api/projects": func(w http.ResponseWriter, r *http.Request) {
			reply(w, 200, []any{map[string]any{"id": "22222222-2222-2222-2222-222222222222", "name": "thesis"}})
		},
		"PUT /api/projects/22222222-2222-2222-2222-222222222222/personal-memory": func(w http.ResponseWriter, r *http.Request) {
			body := record(r)
			reply(w, 200, map[string]any{"enabled": body["enabled"]})
		},
	}
	return sent
}

func TestMemoryListPrintsTheNoteAndItsSize(t *testing.T) {
	h := newHarness(t)
	h.login()
	memoryServer(h)
	out, errOut, code := h.run("", "memory", "list")
	if code != exit.OK {
		t.Fatalf("%d %s", code, errOut)
	}
	if !strings.Contains(out, "- Uses pnpm (2026-11-23)") || !strings.Contains(out, "1 of 200 lines") {
		t.Errorf("out:\n%s", out)
	}
}

func TestMemoryAddEditRemoveSendOneOperationEach(t *testing.T) {
	h := newHarness(t)
	h.login()
	sent := memoryServer(h)
	for _, args := range [][]string{
		{"memory", "add", "Answers in German", "--section", "about"},
		{"memory", "edit", "pnpm", "Uses npm"},
		{"memory", "rm", "npm"},
	} {
		out, errOut, code := h.run("", args...)
		if code != exit.OK || !strings.HasPrefix(out, "Saved.") {
			t.Fatalf("%v: %d %q %s", args, code, out, errOut)
		}
	}
	want := []map[string]any{
		{"op": "add", "text": "Answers in German", "section": "About the user"},
		{"op": "replace", "line": "pnpm", "text": "Uses npm"},
		{"op": "remove", "line": "npm"},
	}
	for index, body := range *sent {
		operations := body["operations"].([]any)
		got, _ := json.Marshal(operations[0])
		expected, _ := json.Marshal(want[index])
		if string(got) != string(expected) || len(operations) != 1 {
			t.Errorf("request %d: %s, want %s", index, got, expected)
		}
		if _, hasBase := body["base_blob"]; hasBase {
			t.Errorf("line operations need no base: %v", body)
		}
	}
}

func TestMemoryRefusalsShowTheServersReason(t *testing.T) {
	h := newHarness(t)
	h.login()
	memoryServer(h)
	_, errOut, code := h.run("", "memory", "rm", "coffee")
	if code == exit.OK || !strings.Contains(errOut, "no line contains") {
		t.Fatalf("%d %s", code, errOut)
	}
	_, errOut, code = h.run("", "memory", "add", "x", "--section", "hobbies")
	if code != exit.Usage || !strings.Contains(errOut, "about, how, stakes or where") {
		t.Fatalf("%d %s", code, errOut)
	}
}

func TestMemoryPauseHistoryRestoreAndClear(t *testing.T) {
	h := newHarness(t)
	h.login()
	sent := memoryServer(h)

	out, _, code := h.run("", "memory", "pause")
	if code != exit.OK || !strings.Contains(out, "Memory is paused.") {
		t.Fatalf("pause: %d %q", code, out)
	}
	out, _, _ = h.run("", "memory", "unpause")
	if !strings.Contains(out, "on again") {
		t.Errorf("unpause: %q", out)
	}
	out, _, code = h.run("", "memory", "history")
	if code != exit.OK || !strings.Contains(out, `"commit": "c1"`) {
		t.Errorf("history: %d %q", code, out)
	}
	out, _, _ = h.run("", "memory", "history", "c1")
	if !strings.Contains(out, "Uses pnpm") {
		t.Errorf("version: %q", out)
	}
	if _, _, code = h.run("", "memory", "restore", "c1"); code != exit.OK {
		t.Errorf("restore: %d", code)
	}
	if _, _, code = h.run("", "memory", "restore"); code != exit.OK {
		t.Errorf("write back: %d", code)
	}
	_, errOut, code := h.run("", "memory", "clear")
	if code != exit.Usage || !strings.Contains(errOut, "--yes") {
		t.Errorf("clear without --yes: %d %s", code, errOut)
	}
	out, _, code = h.run("", "memory", "clear", "--yes")
	if code != exit.OK || !strings.Contains(out, "Your note is empty.") {
		t.Errorf("clear: %d %q", code, out)
	}
	bodies, _ := json.Marshal(*sent)
	for _, want := range []string{`{"paused":true}`, `{"paused":false}`, `{"commit":"c1"}`, `{"commit":null}`} {
		if !strings.Contains(string(bodies), want) {
			t.Errorf("no request body %s in %s", want, bodies)
		}
	}
}

func TestMemoryProjectSwitchFindsTheProjectByName(t *testing.T) {
	h := newHarness(t)
	h.login()
	sent := memoryServer(h)
	out, errOut, code := h.run("", "memory", "project", "thesis", "off")
	if code != exit.OK || out != "Personal memory is off for the sessions of thesis.\n" {
		t.Fatalf("%d %q %s", code, out, errOut)
	}
	if (*sent)[0]["enabled"] != false {
		t.Errorf("sent %v", *sent)
	}
	// An id is used as it is: a token without jobs:read can still name it.
	before := len(h.requests)
	if _, errOut, code := h.run("", "memory", "project", "22222222-2222-2222-2222-222222222222", "on"); code != exit.OK {
		t.Fatalf("by id: %d %s", code, errOut)
	}
	for _, request := range h.requests[before:] {
		if strings.HasPrefix(request, "GET /api/projects") {
			t.Errorf("an id was looked up: %v", h.requests[before:])
		}
	}
	_, errOut, code = h.run("", "memory", "project", "thesis", "maybe")
	if code != exit.Usage || !strings.Contains(errOut, "on or off") {
		t.Errorf("%d %s", code, errOut)
	}
}

const reviewSession = "33333333-3333-3333-3333-333333333333"

func reviewServer(h *harness, states ...map[string]any) *int {
	polls := new(int)
	reply := func(w http.ResponseWriter, status int, body any) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		json.NewEncoder(w).Encode(body)
	}
	base := "/api/persistent/threads/" + reviewSession + "/memory-review"
	h.routes = map[string]http.HandlerFunc{
		"POST " + base: func(w http.ResponseWriter, r *http.Request) {
			reply(w, 200, map[string]any{"request_id": "r1", "state": "pending", "created": true})
		},
		"GET " + base + "/r1": func(w http.ResponseWriter, r *http.Request) {
			state := states[*polls]
			if *polls < len(states)-1 {
				*polls++
			}
			reply(w, 200, state)
		},
	}
	return polls
}

func TestMemoryReviewWaitsAndSaysWhatChanged(t *testing.T) {
	h := newHarness(t)
	h.login()
	reviewServer(h,
		map[string]any{"request_id": "r1", "state": "pending"},
		map[string]any{"request_id": "r1", "state": "done", "result": "reviewed", "added": 2, "removed": 1},
	)
	out, errOut, code := h.run("", "memory", "review", reviewSession)
	if code != exit.OK || out != "Saved to memory: 2 line(s) added, 1 removed.\n" {
		t.Fatalf("%d %q %s", code, out, errOut)
	}
	if len(h.sleeps) != 2 {
		t.Errorf("polled %d times", len(h.sleeps))
	}
}

func TestMemoryReviewNoWaitNothingNewAndFailure(t *testing.T) {
	h := newHarness(t)
	h.login()
	reviewServer(h, map[string]any{"request_id": "r1", "state": "done", "result": "nothing_new"})
	out, _, code := h.run("", "memory", "review", reviewSession, "--no-wait")
	if code != exit.OK || !strings.HasPrefix(out, "Queued the review of session "+reviewSession) || len(h.sleeps) != 0 {
		t.Fatalf("no-wait: %d %q %d", code, out, len(h.sleeps))
	}
	out, _, _ = h.run("", "memory", "review", reviewSession)
	if out != "Nothing new since this session's last review.\n" {
		t.Errorf("nothing new: %q", out)
	}
	reviewServer(h, map[string]any{"request_id": "r1", "state": "dead"})
	_, errOut, code := h.run("", "memory", "review", reviewSession)
	if code != exit.Failed || !strings.Contains(errOut, "the review failed") {
		t.Errorf("dead: %d %s", code, errOut)
	}
	_, errOut, code = h.run("", "memory", "review", "not-a-session")
	if code != exit.Usage || !strings.Contains(errOut, "not a session id") {
		t.Errorf("usage: %d %s", code, errOut)
	}
}

func TestMemoryReviewRefusalShowsTheReason(t *testing.T) {
	h := newHarness(t)
	h.login()
	h.routes = map[string]http.HandlerFunc{
		"POST /api/persistent/threads/" + reviewSession + "/memory-review": func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(409)
			json.NewEncoder(w).Encode(map[string]any{"detail": map[string]any{
				"code": "paused", "message": "Your memory is paused.",
			}})
		},
	}
	_, errOut, code := h.run("", "memory", "review", reviewSession)
	if code == exit.OK || !strings.Contains(errOut, "Your memory is paused.") {
		t.Fatalf("%d %s", code, errOut)
	}
}

func TestOfficerMemoryTargetsOnlyTheRequestedFile(t *testing.T) {
	h := newHarness(t)
	h.login()
	sent := memoryServer(h)
	const project = "22222222-2222-2222-2222-222222222222"
	const path = "/api/projects/" + project + "/officers/night-shift/memory"
	h.routes["GET "+path] = h.routes["GET /api/me/memory"]
	h.routes["POST "+path+"/edits"] = h.routes["POST /api/me/memory/edits"]
	delete(h.routes, "GET /api/me/memory")
	delete(h.routes, "POST /api/me/memory/edits")
	for _, args := range [][]string{{"list"}, {"add", "Check invoices"}, {"edit", "invoices", "Check orders"}, {"rm", "orders"}} {
		args = append(append([]string{"memory"}, args...), "--officer", project+"/night-shift")
		if _, errOut, code := h.run("", args...); code != exit.OK {
			t.Fatalf("%v: %s", args, errOut)
		}
	}
	if len(*sent) != 3 {
		t.Fatalf("sent %v", *sent)
	}
	for _, bad := range []string{"", "missing-name", project + "/../assistant", project + "/two/slashes"} {
		if _, _, code := h.run("", "memory", "add", "not sent", "--officer", bad); code != exit.Usage {
			t.Errorf("accepted %q", bad)
		}
	}
}

func TestAProjectsMemoryIsSelectedByName(t *testing.T) {
	h := newHarness(t)
	h.login()
	sent := memoryServer(h)
	const project = "22222222-2222-2222-2222-222222222222"
	const path = "/api/projects/" + project + "/memories/Anna the second"
	for own, named := range map[string]string{
		"GET /api/me/memory": "GET " + path, "POST /api/me/memory/edits": "POST " + path + "/edits",
		"GET /api/me/memory/history": "GET " + path + "/history", "GET /api/me/memory/history/c1": "GET " + path + "/history/c1",
		"POST /api/me/memory/restore": "POST " + path + "/restore",
	} {
		h.routes[named] = h.routes[own]
		delete(h.routes, own)
	}
	for _, args := range [][]string{
		{"list"}, {"add", "Check invoices", "--section", "open"}, {"edit", "invoices", "Check orders"},
		{"rm", "orders"}, {"history"}, {"history", "c1"}, {"restore", "c1"},
	} {
		args = append(append([]string{"memory"}, args...), "--of", "thesis/Anna the second")
		if _, errOut, code := h.run("", args...); code != exit.OK {
			t.Fatalf("%v: %s", args, errOut)
		}
	}
	operation := (*sent)[0]["operations"].([]any)[0].(map[string]any)
	if operation["section"] != "Open work" {
		t.Errorf("section %v", operation["section"])
	}
	for _, bad := range []string{"", "Anna", "thesis/", "/Anna"} {
		if _, _, code := h.run("", "memory", "list", "--of", bad); code != exit.Usage {
			t.Errorf("accepted %q", bad)
		}
	}
	if _, _, code := h.run("", "memory", "list", "--of", "thesis/Anna", "--officer", "thesis/north"); code != exit.Usage {
		t.Error("accepted both --of and --officer")
	}
}

func TestAMemoryCannotSteerTheTerminal(t *testing.T) {
	h := newHarness(t)
	h.login()
	memoryServer(h)
	h.routes["GET /api/projects/22222222-2222-2222-2222-222222222222/memories/Anna"] = func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]any{
			"available": true, "content": "## Handled work\n- A \x1b]52;c;ZXZpbA==\x07 line\n- Next\n",
			"used": map[string]any{"lines": 2}, "limits": map[string]any{"lines": 200},
		})
	}
	out, errOut, code := h.run("", "memory", "list", "--of", "thesis/Anna")
	if code != exit.OK || strings.ContainsAny(out, "\x1b\x07") || !strings.Contains(out, "\n- Next\n") {
		t.Fatalf("%q %q", out, errOut)
	}
}

func TestProjectMemoriesAreMadeRenamedAndDeleted(t *testing.T) {
	h := newHarness(t)
	h.login()
	memoryServer(h)
	const base = "/api/projects/22222222-2222-2222-2222-222222222222/memories"
	var got []string
	answer := func(status int, body any) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			data, _ := io.ReadAll(r.Body)
			got = append(got, r.Method+" "+string(data))
			w.WriteHeader(status)
			if body != nil {
				json.NewEncoder(w).Encode(body)
			}
		}
	}
	h.routes["GET "+base] = answer(200, map[string]any{"memories": []any{map[string]any{
		"id": "m1", "name": "Anna", "used": map[string]any{"lines": 7}, "updated_at": "2026-12-28T01:00:00+00:00",
		"officers": []any{"north"}, "automations": []any{},
	}}})
	h.routes["POST "+base] = answer(201, map[string]any{"id": "m2", "name": "Ben"})
	h.routes["PATCH "+base+"/Ben"] = answer(200, map[string]any{"id": "m2", "name": "Bea"})
	h.routes["DELETE "+base+"/Bea"] = answer(204, nil)

	out, errOut, code := h.run("", "memory", "names", "thesis")
	if code != exit.OK || !strings.Contains(out, "Anna") || !strings.Contains(out, "officer north") || !strings.Contains(out, "2026-12-28") {
		t.Fatalf("%q %q", out, errOut)
	}
	for _, step := range []struct {
		args []string
		says string
	}{
		{[]string{"new", "thesis/Ben", "--copy-of", "Anna"}, "Made Ben."},
		{[]string{"rename", "thesis/Ben", "Bea"}, "Renamed Ben."},
		{[]string{"delete", "thesis/Bea", "--yes"}, "Deleted Bea."},
	} {
		out, errOut, code := h.run("", append([]string{"memory"}, step.args...)...)
		if code != exit.OK || !strings.Contains(out, step.says) {
			t.Fatalf("%v: %q %q", step.args, out, errOut)
		}
	}
	if _, _, code := h.run("", "memory", "delete", "thesis/Anna"); code != exit.Usage {
		t.Error("deleted without --yes")
	}
	want := []string{"GET ", `POST {"copy_of":"Anna","name":"Ben"}`, `PATCH {"name":"Bea"}`, "DELETE "}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Errorf("sent %q", got)
	}
}
