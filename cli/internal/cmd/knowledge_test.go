package cmd

import (
	"encoding/json"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/superhuman-remote-worker/srw/cli/internal/exit"
)

const homeBase = "33333333-3333-4333-8333-333333333333"

// knowledgeServer answers the knowledge routes. It returns what the searches
// sent.
func knowledgeServer(h *harness) *[]map[string]any {
	sent := &[]map[string]any{}
	reply := func(w http.ResponseWriter, body any) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(body)
	}
	note := func(id, title string) map[string]any {
		return map[string]any{"id": id, "kb_id": homeBase, "title": title, "type": "plan", "status": "active", "modified_at": "2026-12-25T10:00:00+00:00"}
	}
	h.routes = map[string]http.HandlerFunc{
		"GET /api/knowledge/bases": func(w http.ResponseWriter, _ *http.Request) {
			reply(w, map[string]any{"bases": []any{
				map[string]any{"id": homeBase, "name": "Home", "kind": "project", "role": "owner", "notes": 3, "state": "ready"},
				map[string]any{"id": "44444444-4444-4444-8444-444444444444", "name": "Twin", "kind": "project", "role": "viewer", "notes": 0, "state": "pending"},
				map[string]any{"id": "55555555-5555-4555-8555-555555555555", "name": "Twin", "kind": "connected", "role": "viewer", "notes": 9, "state": "ready"},
			}})
		},
		"GET /api/knowledge/bases/" + homeBase + "/notes": func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Get("cursor") == "" {
				reply(w, map[string]any{"notes": []any{note("shopping", "Shopping"), note("party", "Summer party")}, "total": 3, "cursor": "next", "unknown_properties": []string{"doo"}})
				return
			}
			reply(w, map[string]any{"notes": []any{note("roof", "Roof")}, "total": 3, "cursor": nil, "unknown_properties": []string{"doo"}})
		},
		"GET /api/knowledge/bases/" + homeBase + "/notes/shopping": func(w http.ResponseWriter, _ *http.Request) {
			answer := note("shopping", "Shopping")
			answer["body"], answer["version"] = "# Shopping\n\n- [ ] Milk\n", "v1"
			reply(w, answer)
		},
		"POST /api/knowledge/search": func(w http.ResponseWriter, r *http.Request) {
			body := map[string]any{}
			data, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(data, &body)
			*sent = append(*sent, body)
			switch body["mode"] {
			case "exact":
				reply(w, map[string]any{"mode": "exact", "notice": nil, "total": 5, "hits": []any{
					map[string]any{"note": note("shopping", "Shopping"), "line": 7, "text": "- [ ] Milk"},
				}})
			default:
				reply(w, map[string]any{"mode": "words", "notice": "Only words were compared", "hits": []any{
					map[string]any{"note": note("shopping", "Shopping"), "score": 0.5, "section": "Shopping", "snippet": "# Shopping\n\n- [ ] Milk"},
				}})
			}
		},
	}
	return sent
}

func TestKnowledgeList(t *testing.T) {
	h := newHarness(t)
	h.login()
	knowledgeServer(h)

	out, _, code := h.run("", "kb", "list")
	if code != 0 || !strings.Contains(out, "Home  project    owner   3      ready") {
		t.Fatalf("code %d, out %q", code, out)
	}
	out, errOut, code := h.run("", "kb", "list", "Home",
		"--tag", "family", "--tag", "home", "--all-tags", "--property", "due<=2027-01-31",
		"--property", "person=anna", "--property", "doo", "--sort", "property.due:desc")
	if code != 0 || !strings.Contains(out, "shopping") || !strings.Contains(out, "roof") {
		t.Fatalf("both pages should be printed: code %d, out %q", code, out)
	}
	if !strings.Contains(errOut, "no note has the field doo") || strings.Count(errOut, "doo") != 1 {
		t.Fatalf("a misspelled field should be named once: %q", errOut)
	}
	asked := h.requests[len(h.requests)-1]
	for _, part := range []string{
		"cursor=next", "limit=500", "order=desc", "property.doo.exists=true", "property.due.lte=2027-01-31",
		"property.person=anna", "sort=property.due", "tag=family&tag=home", "tag_mode=all",
	} {
		if !strings.Contains(asked, part) {
			t.Errorf("%q is missing in %q", part, asked)
		}
	}
	out, _, _ = h.run("", "kb", "list", homeBase, "-o", "name", "--limit", "2")
	if out != "note/shopping\nnote/party\n" {
		t.Fatalf("out %q", out)
	}
}

func TestKnowledgeBaseByName(t *testing.T) {
	h := newHarness(t)
	h.login()
	knowledgeServer(h)
	for name, want := range map[string]struct {
		text string
		code int
	}{
		"Twin":    {"names 2 knowledge bases", exit.Usage},
		"Nowhere": {"no knowledge base", exit.NotFound},
	} {
		_, errOut, code := h.run("", "kb", "list", name)
		if code != want.code || !strings.Contains(errOut, want.text) {
			t.Errorf("%s: code %d, err %q", name, code, errOut)
		}
	}
	_, errOut, code := h.run("", "kb", "list", "--tag", "x")
	if code != exit.Usage || !strings.Contains(errOut, "name the knowledge base") {
		t.Errorf("code %d, err %q", code, errOut)
	}
}

func TestKnowledgeGet(t *testing.T) {
	h := newHarness(t)
	h.login()
	knowledgeServer(h)
	out, _, code := h.run("", "kb", "get", "kb/"+homeBase, "note/shopping")
	if code != 0 || out != "# Shopping\n\n- [ ] Milk\n" {
		t.Fatalf("code %d, out %q", code, out)
	}
	out, _, _ = h.run("", "kb", "get", "Home", "shopping", "-o", "json")
	if !strings.Contains(out, `"version": "v1"`) {
		t.Fatalf("out %q", out)
	}
}

func TestKnowledgeSearch(t *testing.T) {
	h := newHarness(t)
	h.login()
	sent := knowledgeServer(h)

	out, errOut, code := h.run("", "kb", "search", "milk", "--kb", "Home", "--type", "plan",
		"--property", "due>=2027-01-01", "--property", "due<=2027-02-01")
	if code != 0 || out != "shopping  Shopping (plan)\n    # Shopping - [ ] Milk\n" {
		t.Fatalf("code %d, out %q", code, out)
	}
	if !strings.Contains(errOut, "Only words were compared") {
		t.Fatalf("a search that could do less should say so: %q", errOut)
	}
	want := map[string]any{
		"query": "milk", "mode": "hybrid", "limit": 20.0, "bases": []any{homeBase}, "type": []any{"plan"},
		"properties": map[string]any{"due": map[string]any{"gte": "2027-01-01", "lte": "2027-02-01"}},
	}
	if !reflect.DeepEqual((*sent)[0], want) {
		t.Fatalf("sent %v", (*sent)[0])
	}

	help, _, _ := h.run("", "kb", "search", "--help")
	if !strings.Contains(help, "srw kb search --kb Home --mode exact -- '- [ ]'") {
		t.Fatal("the example needs -- before a query starting with a dash")
	}
	out, errOut, code = h.run("", "kb", "search", "--kb", "Home", "--mode", "exact", "--", "- [ ]")
	if code != 0 || out != "shopping:7: - [ ] Milk\n" || !strings.Contains(errOut, "4 more matching lines") {
		t.Fatalf("code %d, out %q, err %q", code, out, errOut)
	}
	if (*sent)[1]["query"] != "- [ ]" {
		t.Fatalf("sent %v", (*sent)[1])
	}
	for _, args := range [][]string{
		{"kb", "search", "x", "--mode", "fuzzy"},
		{"kb", "search", "x", "--property", "a=1", "--property", "a=2"},
		{"kb", "search", "x", "--property", "=1"},
	} {
		if _, _, code := h.run("", args...); code != exit.Usage {
			t.Errorf("%v: code %d", args, code)
		}
	}
}

// writingServer answers the writing routes and records method, path and body.
func writingServer(h *harness) *[]map[string]any {
	knowledgeServer(h)
	sent := &[]map[string]any{}
	answer := func(status int, extra map[string]any) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			body := map[string]any{}
			data, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(data, &body)
			if match := r.Header.Get("If-Match"); match != "" {
				body["If-Match"] = match
			}
			*sent = append(*sent, body)
			note := map[string]any{"id": "shopping", "path": "knowledge/shopping.md", "commit": "c", "already_applied": false}
			for name, value := range extra {
				note[name] = value
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			json.NewEncoder(w).Encode(note)
		}
	}
	base := "/api/knowledge/bases/" + homeBase + "/notes"
	h.routes["POST "+base] = answer(201, nil)
	h.routes["PATCH "+base+"/shopping"] = answer(200, nil)
	h.routes["PATCH "+base+"/done"] = answer(200, map[string]any{"already_applied": true})
	h.routes["PATCH "+base+"/moved"] = answer(412, map[string]any{
		"detail": map[string]any{"code": "version_changed", "message": "Somebody changed this since you read it."},
	})
	h.routes["DELETE "+base+"/shopping"] = answer(200, map[string]any{"deleted": true})
	return sent
}

func TestKnowledgeCreate(t *testing.T) {
	h := newHarness(t)
	h.login()
	sent := writingServer(h)
	out, errOut, code := h.run("- [ ] Milk\n", "kb", "create", "Home", "Shopping", "-f", "-", "--type", "plan",
		"--tag", "family", "--set", "due=2027-06-12", "--folder", "knowledge/lists")
	if code != 0 || out != "note/shopping created (knowledge/shopping.md)\n" {
		t.Fatalf("code %d, out %q, err %q", code, out, errOut)
	}
	body := (*sent)[0]
	if key, _ := body["idempotency_key"].(string); !strings.HasPrefix(key, "srw-") {
		t.Fatalf("a creation carries a key: %v", body)
	}
	delete(body, "idempotency_key")
	want := map[string]any{
		"title": "Shopping", "body": "- [ ] Milk\n", "type": "plan", "tags": []any{"family"},
		"folder": "knowledge/lists", "properties": map[string]any{"due": "2027-06-12"},
	}
	if !reflect.DeepEqual(body, want) {
		t.Fatalf("sent %v", body)
	}
}

func TestKnowledgeEdit(t *testing.T) {
	h := newHarness(t)
	h.login()
	sent := writingServer(h)
	_, errOut, code := h.run("", "kb", "edit", "Home", "shopping", "--old", "- [ ] Milk", "--new", "- [x] Milk", "--line",
		"--append", "- [ ] Soap", "--section", "Drugstore", "--untag", "old", "--set", "due=", "--status", "resolved")
	if code != 0 {
		t.Fatalf("code %d, err %q", code, errOut)
	}
	body := (*sent)[0]
	delete(body, "idempotency_key")
	want := map[string]any{
		"edits":  []any{map[string]any{"old": "- [ ] Milk", "new": "- [x] Milk", "whole_line": true, "all": false}},
		"append": "- [ ] Soap", "section": "Drugstore", "tags_remove": []any{"old"},
		"properties": map[string]any{"due": nil}, "status": "resolved",
	}
	if !reflect.DeepEqual(body, want) {
		t.Fatalf("sent %v", body)
	}
	if out, _, _ := h.run("", "kb", "edit", "Home", "done", "--title", "x"); !strings.Contains(out, "said so already") {
		t.Fatalf("out %q", out)
	}
	if _, errOut, code := h.run("New", "kb", "edit", "Home", "moved", "-f", "-", "--version", "v1"); code != exit.Conflict || !strings.Contains(errOut, "Somebody changed") {
		t.Fatalf("code %d, err %q", code, errOut)
	}
	if (*sent)[2]["version"] != "v1" || (*sent)[2]["body"] != "New" {
		t.Fatalf("sent %v", (*sent)[2])
	}
	for _, args := range [][]string{
		{"kb", "edit", "Home", "shopping"},
		{"kb", "edit", "Home", "shopping", "--message", "only"},
		{"kb", "edit", "Home", "shopping", "-f", "-"},
		{"kb", "edit", "Home", "shopping", "--old", "x"},
		{"kb", "edit", "Home", "shopping", "--line", "--title", "x"},
		{"kb", "edit", "Home", "shopping", "--set", "due"},
		{"kb", "edit", "Home", "shopping", "--overwrite", "--title", "x"},
	} {
		if _, _, code := h.run("", args...); code != exit.Usage {
			t.Errorf("%v: code %d", args, code)
		}
	}
}

func TestKnowledgeRemove(t *testing.T) {
	h := newHarness(t)
	h.login()
	sent := writingServer(h)
	if _, errOut, code := h.run("", "kb", "rm", "Home", "shopping"); code != exit.Usage || !strings.Contains(errOut, "--yes") {
		t.Fatalf("a delete asks first: code %d, err %q", code, errOut)
	}
	out, _, code := h.run("", "kb", "rm", "Home", "shopping", "--yes", "--version", "v1")
	if code != 0 || out != "note/shopping deleted (knowledge/shopping.md)\n" || (*sent)[0]["If-Match"] != `"v1"` {
		t.Fatalf("code %d, out %q, sent %v", code, out, *sent)
	}
}

func TestKnowledgeSearchFiles(t *testing.T) {
	h := newHarness(t)
	h.info["knowledge_api"] = []string{"pictures"}
	h.login()
	const route = "POST /api/knowledge/search"
	files := `[{"path":"knowledge/a.png","size":20,"links":{"incoming":[
		{"id":"menu","label":null},{"id":"party","label":"Summer"},{"id":"soup","label":"Winter"}]}},
		{"path":"knowledge/b.png","size":null,"links":{"incoming":[]}}]`
	sent := h.record(route, 200, json.RawMessage(`{"hits":[],"files":`+files+`}`))
	out, errOut, code := h.run("", "kb", "search", "summer", "--kind", "file")
	if code != 0 || errOut != "" || out != "Files:\n  knowledge/a.png — \"Summer\" (20 bytes), shown in menu, party, soup\n  knowledge/b.png\n" {
		t.Fatalf("code %d, out %q, err %q", code, out, errOut)
	}
	if !reflect.DeepEqual((*sent)[0]["kind"], []any{"file"}) {
		t.Fatalf("sent %v", *sent)
	}
	sent = h.record(route, 200, json.RawMessage(`{"hits":[{"note":{"id":"party"},"text":"Summer"}],"files":`+files+`}`))
	out, _, code = h.run("", "kb", "search", "summer", "--kind", "file", "--kind", "note", "-o", "name")
	if code != 0 || out != "note/party\nfile/knowledge/a.png\nfile/knowledge/b.png\n" || !reflect.DeepEqual((*sent)[0]["kind"], []any{"file", "note"}) {
		t.Fatalf("code %d, out %q, sent %v", code, out, *sent)
	}
	if _, _, code = h.run("", "kb", "search", "summer", "--kind", "picture"); code != exit.Usage {
		t.Fatalf("invalid kind: code %d", code)
	}
}

func TestKnowledgeSearchPictureNotice(t *testing.T) {
	h := newHarness(t)
	h.login()
	h.record("POST /api/knowledge/search", 200, json.RawMessage(`{"hits":[],"files":[],"files_notice":"Pictures were searched by name only, because the picture model did not answer","pending_files":3}`))
	out, errOut, code := h.run("", "kb", "search", "summer", "-o", "name")
	if code != 0 || out != "" || !strings.Contains(errOut, "the picture model did not answer") || !strings.Contains(errOut, "3 pictures are not ready yet") {
		t.Fatalf("code %d, out %q, err %q", code, out, errOut)
	}
}

func TestKnowledgeSearchOldServer(t *testing.T) {
	h := newHarness(t)
	h.login()
	const route = "POST /api/knowledge/search"
	sent := h.record(route, 422, json.RawMessage(`{"detail":[{"loc":["body","kind"],"type":"extra_forbidden"}]}`))
	for i := 0; i < 2; i++ {
		// During an upgrade, version and search can reach different servers.
		if i == 1 {
			h.info["knowledge_api"] = []string{"pictures"}
		}
		out, errOut, code := h.run("", "kb", "search", "receipt", "--kind", "file")
		if code != exit.Failed || out != "" || !strings.Contains(errOut, "too old for --kind") || len(*sent) != i {
			t.Fatalf("code %d, out %q, err %q, sent %v", code, out, errOut, *sent)
		}
	}
	h.record(route, 422, json.RawMessage(`{"detail":{"code":"invalid_pattern","message":"Bad pattern"}}`))
	_, errOut, code := h.run("", "kb", "search", "(", "--mode", "regex", "--kind", "file")
	if code == 0 || !strings.Contains(errOut, "Bad pattern") {
		t.Fatalf("code %d, err %q", code, errOut)
	}
}
