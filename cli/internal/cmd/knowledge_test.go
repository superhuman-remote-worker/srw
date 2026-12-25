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

	out, errOut, code = h.run("", "kb", "search", "[ ]", "--mode", "exact")
	if code != 0 || out != "shopping:7: - [ ] Milk\n" || !strings.Contains(errOut, "4 more matching lines") {
		t.Fatalf("code %d, out %q, err %q", code, out, errOut)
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
