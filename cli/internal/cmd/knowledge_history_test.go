package cmd

import (
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/superhuman-remote-worker/srw/cli/internal/exit"
)

const (
	shoppingRoute = "/api/knowledge/bases/" + homeBase + "/notes/shopping"
	firstCommit   = "8fc251949677d7e3a58f6ef427cb6035bf92fb88"
	moveCommit    = "23cd1bb02e351253ea1f901544372abf27220103"
	restoreCommit = "f282a2b6409119d19de30ba4a5828115d5efdef0"
)

func TestKnowledgeHistory(t *testing.T) {
	h := newHarness(t)
	h.login()
	knowledgeServer(h)
	h.stdoutTerminal = true
	h.routes["GET "+shoppingRoute+"/versions"] = func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("cursor") {
		case "":
			fmt.Fprintf(w, `{"id":"shopping","versions":[
				{"at":"2026-12-28T10:00:00Z","change":"restored","by":{"id":"%s","name":"Party team"},"via":"api","commit":"%s","restored_from":"%s"},
				{"at":"2026-12-27T10:00:00Z","change":"moved","by":{"id":null,"name":"List\neditor"},"via":"git","commit":"%s","moved_from":"knowledge/list.md"}
			],"cursor":"more+/="}`, homeBase, restoreCommit, firstCommit, moveCommit)
		case "more+/=":
			fmt.Fprintf(w, `{"id":"shopping","versions":[
				{"at":"2026-12-26T10:00:00Z","change":"created","by":null,"via":null,"commit":"%s"}
			],"cursor":null}`, firstCommit)
		default:
			t.Errorf("changed cursor in %s", r.URL)
			w.WriteHeader(422)
		}
	}
	out, errOut, code := h.run("", "kb", "history", "Home", "note/shopping")
	if code != 0 {
		t.Fatalf("code %d, err %q", code, errOut)
	}
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) != 4 {
		t.Fatalf("expected one line per change: %q", out)
	}
	want(t, lines[0], "WHEN", "CHANGE", "BY", "VIA", "COMMIT", "FROM")
	want(t, lines[1], "2026-12-28T10:00:00Z", "restored", "Party team", "api", restoreCommit, firstCommit)
	want(t, lines[2], "moved", "List editor", "git", moveCommit, "knowledge/list.md")
	want(t, lines[3], "created", firstCommit)
	want(t, h.requests[len(h.requests)-1], "limit=50", "cursor=more%2B%2F%3D")

	out, _, code = h.run("", "kb", "history", homeBase, "shopping", "--limit", "3", "--output", "json")
	var history struct{ Items []map[string]any }
	if err := json.Unmarshal([]byte(out), &history); code != 0 || err != nil || len(history.Items) != 3 {
		t.Fatalf("code %d, out %q", code, out)
	}
	if history.Items[0]["restored_from"] != firstCommit || history.Items[1]["moved_from"] != "knowledge/list.md" || history.Items[2]["by"] != nil {
		t.Fatalf("the script needs the original rows: %q", out)
	}
	want(t, h.requests[len(h.requests)-1], "limit=1")
	out, _, code = h.run("", "kb", "history", homeBase, "shopping", "--limit", "2", "-o", "name")
	if code != 0 || out != "commit/"+restoreCommit+"\ncommit/"+moveCommit+"\n" {
		t.Fatalf("code %d, out %q", code, out)
	}
	want(t, h.requests[len(h.requests)-1], "/versions?limit=2")
}

func TestKnowledgeHistoryAtCommit(t *testing.T) {
	h := newHarness(t)
	h.login()
	knowledgeServer(h)
	h.routes["GET "+shoppingRoute] = func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery != "commit="+firstCommit {
			t.Errorf("expected only the commit, got %q", r.URL.RawQuery)
		}
		fmt.Fprintf(w, `{"id":"shopping","body":"- Bread\n","commit":"%s","links":null,"index":null}`, firstCommit)
	}
	out, errOut, code := h.run("", "kb", "history", "Home", "shopping", firstCommit)
	if code != 0 || out != "- Bread\n" {
		t.Fatalf("code %d, out %q, err %q", code, out, errOut)
	}
	out, _, code = h.run("", "kb", "history", "kb/"+homeBase, "note/shopping", "commit/"+firstCommit, "-o", "json")
	if code != 0 || !json.Valid([]byte(out)) {
		t.Fatalf("code %d, out %q", code, out)
	}
	want(t, out, `"commit": "`+firstCommit+`"`, `"index": null`, `"links": null`)
}

func TestKnowledgeHistoryChecksTheCommit(t *testing.T) {
	h := newHarness(t)
	h.login()
	knowledgeServer(h)
	for _, args := range [][]string{nil, {"-o", "json"}} {
		command := append([]string{"kb", "history", homeBase, "shopping", firstCommit}, args...)
		out, errOut, code := h.run("", command...)
		if code != exit.Failed || out != "" || !strings.Contains(errOut, "did not return the note at commit") {
			t.Fatalf("the current note must not pass for an old one: code %d, out %q, err %q", code, out, errOut)
		}
	}
}

func TestKnowledgeHistoryOfANoteNamedByItsFile(t *testing.T) {
	h := newHarness(t)
	h.login()
	knowledgeServer(h)
	path := "/api/knowledge/bases/" + homeBase + "/notes/Crème brûlée"
	h.routes["GET "+path+"/versions"] = func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprintf(w, `{"versions":[
			{"commit":"%s","change":"changed","error":"Invalid header"},
			{"commit":"%s","change":"created"}
		],"cursor":null}`, moveCommit, firstCommit)
	}
	h.routes["POST "+path+"/restore"] = func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, `{"id":"dessert","path":"knowledge/dessert.md"}`)
	}
	out, errOut, code := h.run("", "kb", "history", homeBase, "Crème brûlée")
	if code != 0 || !strings.Contains(out, "changed (unreadable)") {
		t.Fatalf("code %d, out %q, err %q", code, out, errOut)
	}
	out, errOut, code = h.run("", "kb", "restore", homeBase, "Crème brûlée", firstCommit, "--id", "dessert", "-o", "name")
	if code != 0 || out != "note/dessert\n" {
		t.Fatalf("code %d, out %q, err %q", code, out, errOut)
	}
}

func TestKnowledgeHistoryErrors(t *testing.T) {
	h := newHarness(t)
	h.login()
	knowledgeServer(h)
	h.routes["GET "+shoppingRoute] = func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(404)
		fmt.Fprint(w, `{"detail":{"code":"version_not_found","message":"No such note then."}}`)
	}
	h.routes["GET "+shoppingRoute+"/versions"] = func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("cursor") == "" {
			fmt.Fprintf(w, `{"versions":[{"commit":"%s"}],"cursor":"more"}`, moveCommit)
			return
		}
		w.WriteHeader(503)
		fmt.Fprint(w, `{"detail":{"code":"storage_unavailable","message":"Git did not answer."}}`)
	}
	out, errOut, code := h.run("", "kb", "history", homeBase, "shopping", firstCommit, "-o", "json")
	if code != exit.NotFound || out != "" || !json.Valid([]byte(errOut)) || !strings.Contains(errOut, "version_not_found") {
		t.Fatalf("code %d, out %q, err %q", code, out, errOut)
	}
	out, errOut, code = h.run("", "kb", "history", homeBase, "shopping")
	if code != exit.Failed || out != "" || !strings.Contains(errOut, "Git did not answer") {
		t.Fatalf("a failed second page must not print a partial history: code %d, out %q, err %q", code, out, errOut)
	}
}

func TestKnowledgeDeleted(t *testing.T) {
	h := newHarness(t)
	h.login()
	knowledgeServer(h)
	h.routes["GET /api/knowledge/bases/"+homeBase+"/deleted"] = func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("cursor") == "" {
			fmt.Fprint(w, `{"notes":[{"id":"shopping","title":"Shopping","deleted_at":"2026-12-28T10:00:00Z","path":"knowledge/shopping.md"}],"cursor":"next"}`)
			return
		}
		fmt.Fprint(w, `{"notes":[{"id":"soup","title":"Soup","path":"knowledge/soup.md","version":"v1"}],"cursor":null}`)
	}
	out, errOut, code := h.run("", "kb", "deleted", "Home", "--no-headers")
	if code != 0 || strings.Count(out, "\n") != 2 {
		t.Fatalf("code %d, out %q, err %q", code, out, errOut)
	}
	want(t, out, "shopping", "Shopping", "2026-12-28T10:00:00Z", "knowledge/shopping.md", "soup")
	want(t, h.requests[len(h.requests)-1], "cursor=next", "limit=200")
	out, _, code = h.run("", "kb", "deleted", homeBase, "-o", "json")
	if code != 0 || !json.Valid([]byte(out)) {
		t.Fatalf("code %d, out %q", code, out)
	}
	want(t, out, `"items"`, `"id": "shopping"`, `"version": "v1"`)
	out, _, code = h.run("", "kb", "deleted", homeBase, "-o", "name", "--limit", "1")
	if code != 0 || out != "note/shopping\n" {
		t.Fatalf("code %d, out %q", code, out)
	}
}

func TestKnowledgeRestore(t *testing.T) {
	for _, test := range []struct {
		name   string
		args   []string
		body   map[string]any
		answer string
		out    string
	}{
		{"deleted", nil, map[string]any{},
			`{"id":"shopping","path":"knowledge/shopping.md"}`, "note/shopping restored (knowledge/shopping.md)\n"},
		{"deleted at a commit", []string{firstCommit, "--path", "knowledge/lists/shopping.md"},
			map[string]any{"commit": firstCommit, "path": "knowledge/lists/shopping.md"},
			`{"id":"shopping","path":"knowledge/lists/shopping.md"}`, "note/shopping restored (knowledge/lists/shopping.md)\n"},
		{"existing", []string{firstCommit, "--version", "v2", "--message", "Bring back bread", "-o", "json"},
			map[string]any{"commit": firstCommit, "version": "v2", "message": "Bring back bread"},
			`{"id":"shopping","previous_version":"v2"}`, "{\n  \"id\": \"shopping\",\n  \"previous_version\": \"v2\"\n}\n"},
		{"overwrite", []string{"commit/" + firstCommit, "--overwrite"}, map[string]any{"commit": firstCommit, "version": "*"},
			`{"id":"shopping","path":"knowledge/shopping.md","already_applied":true}`, "note/shopping said so already (knowledge/shopping.md)\n"},
		{"copy", []string{firstCommit, "--id", "old-list", "--path", "knowledge/old-list.md"},
			map[string]any{"commit": firstCommit, "id": "old-list", "path": "knowledge/old-list.md"},
			`{"id":"old-list","path":"knowledge/old-list.md"}`, "note/old-list restored (knowledge/old-list.md)\n"},
	} {
		t.Run(test.name, func(t *testing.T) {
			h := newHarness(t)
			h.login()
			knowledgeServer(h)
			h.routes["POST "+shoppingRoute+"/restore"] = func(w http.ResponseWriter, r *http.Request) {
				var body map[string]any
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Error(err)
				}
				if key, _ := body["idempotency_key"].(string); !strings.HasPrefix(key, "srw-") {
					t.Errorf("missing key: %v", body)
				}
				delete(body, "idempotency_key")
				if !reflect.DeepEqual(body, test.body) {
					t.Errorf("sent %v, want %v", body, test.body)
				}
				fmt.Fprint(w, test.answer)
			}
			args := append([]string{"kb", "restore", "Home", "note/shopping"}, test.args...)
			out, errOut, code := h.run("", args...)
			if code != 0 || out != test.out {
				t.Fatalf("code %d, out %q, err %q", code, out, errOut)
			}
		})
	}
}

func TestKnowledgeRestoreNeedsTheVersionOfAnExistingNote(t *testing.T) {
	h := newHarness(t)
	h.login()
	knowledgeServer(h)
	h.routes["POST "+shoppingRoute+"/restore"] = func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		json.NewDecoder(r.Body).Decode(&body)
		if body["version"] == nil {
			w.WriteHeader(428)
			fmt.Fprint(w, `{"detail":{"code":"version_required","message":"Name the version you read."}}`)
			return
		}
		w.WriteHeader(412)
		fmt.Fprint(w, `{"detail":{"code":"version_changed","message":"Somebody changed this."}}`)
	}
	out, errOut, code := h.run("", "kb", "restore", homeBase, "shopping", firstCommit)
	if code != exit.Usage || out != "" {
		t.Fatalf("code %d, out %q, err %q", code, out, errOut)
	}
	want(t, errOut, "--version", "--overwrite")
	_, errOut, code = h.run("", "kb", "restore", homeBase, "shopping", firstCommit, "--version", "old", "-o", "json")
	if code != exit.Conflict || !strings.Contains(errOut, "version_changed") {
		t.Fatalf("code %d, err %q", code, errOut)
	}
}

func TestKnowledgeHistoryUsage(t *testing.T) {
	h := newHarness(t)
	for _, args := range [][]string{
		{"kb", "deleted"},
		{"kb", "history", "Home"},
		{"kb", "history", "Home", "shopping", ""},
		{"kb", "restore", "Home", "knowledge/shopping.md"},
		{"kb", "history", "Home", "shopping", firstCommit, "--limit", "1"},
		{"kb", "restore", "Home", "shopping", firstCommit, moveCommit},
		{"kb", "restore", "Home", "shopping", firstCommit, "--version", "v1", "--overwrite"},
		{"kb", "restore", "Home", "shopping", firstCommit, "--id", "new", "--overwrite"},
		{"kb", "restore", "Home", "shopping", firstCommit, "--id", "new", "--version", "v1"},
	} {
		if _, _, code := h.run("", args...); code != exit.Usage {
			t.Errorf("%v: code %d", args, code)
		}
	}
}
