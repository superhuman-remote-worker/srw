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

func TestKnowledgeMove(t *testing.T) {
	for _, test := range []struct {
		to    string
		flags []string
		body  map[string]any
		path  string
		links string
		out   string
	}{
		{"lists/groceries", nil, map[string]any{"path": "knowledge/lists/groceries.md"},
			"knowledge/lists/groceries.md", `[{"id":"party"},{"id":null}]`,
			"note/shopping now at knowledge/lists/groceries.md, links updated in 2 files\n"},
		{"test.v2", nil, map[string]any{"path": "knowledge/test.v2.md"},
			"knowledge/test.v2.md", `[]`, "note/shopping now at knowledge/test.v2.md, links updated in 0 files\n"},
		{"lists/", nil, map[string]any{"folder": "knowledge/lists"},
			"knowledge/lists/shopping.md", `[{"id":"party"}]`,
			"note/shopping now at knowledge/lists/shopping.md, links updated in 1 file\n"},
		{"knowledge/Shopping.md", []string{"--no-links", "--version", "v1", "--message", "Use a capital"},
			map[string]any{"path": "knowledge/Shopping.md", "version": "v1", "update_links": false, "message": "Use a capital"},
			"knowledge/Shopping.md", `[]`, "note/shopping now at knowledge/Shopping.md, links updated in 0 files\n"},
		{"knowledge/", []string{"-o", "name"}, map[string]any{"folder": "knowledge"},
			"knowledge/shopping.md", `[]`, "note/shopping\n"},
		{"Party list", []string{"-o", "json"}, map[string]any{"path": "knowledge/Party list.md"},
			"knowledge/Party list.md", `[{"id":null,"path":"knowledge/index.md","version":"v2"}]`, ""},
	} {
		t.Run(test.to, func(t *testing.T) {
			h := newHarness(t)
			h.login()
			knowledgeServer(h)
			answer := map[string]any{"id": "shopping", "path": test.path, "moved_from": "knowledge/shopping.md", "links_updated": json.RawMessage(test.links)}
			sent := h.record("PATCH "+shoppingRoute, 200, answer)
			args := append([]string{"kb", "mv", "Home", "note/shopping", test.to}, test.flags...)
			out, errOut, code := h.run("", args...)
			if code != 0 || errOut != "" || len(*sent) != 1 {
				t.Fatalf("code %d, out %q, err %q", code, out, errOut)
			}
			body := (*sent)[0]
			if key, _ := body["idempotency_key"].(string); !strings.HasPrefix(key, "srw-") {
				t.Fatalf("no key: %v", body)
			}
			delete(body, "idempotency_key")
			delete(body, "_query")
			if !reflect.DeepEqual(body, test.body) {
				t.Errorf("sent %v, want %v", body, test.body)
			}
			if test.out == "" {
				if !json.Valid([]byte(out)) {
					t.Fatal(out)
				}
				want(t, out, `"moved_from": "knowledge/shopping.md"`, `"links_updated": [`, `"id": null`, `"version": "v2"`)
			} else if out != test.out {
				t.Errorf("out %q, want %q", out, test.out)
			}
		})
	}
}

func TestKnowledgeMoveRefused(t *testing.T) {
	h := newHarness(t)
	h.login()
	writingServer(h)
	out, errOut, code := h.run("", "kb", "mv", homeBase, "moved", "recipes/", "--version", "old")
	if code != exit.Conflict || out != "" || !strings.Contains(errOut, "Somebody changed") {
		t.Fatalf("code %d, out %q, err %q", code, out, errOut)
	}
	h.record("PATCH "+shoppingRoute, 422, json.RawMessage(`{"detail":{"code":"too_many_files","message":"501 files would change."}}`))
	out, errOut, code = h.run("", "kb", "mv", homeBase, "shopping", "lists/", "-o", "json")
	if code != exit.Failed || out != "" || !json.Valid([]byte(errOut)) {
		t.Fatalf("code %d, out %q, err %q", code, out, errOut)
	}
	want(t, errOut, "too_many_files", "501 files")

	h.record("PATCH "+shoppingRoute, 200, json.RawMessage(`{"id":"shopping","path":"knowledge/lists/shopping.md"}`))
	out, errOut, code = h.run("", "kb", "mv", homeBase, "shopping", "lists/")
	if code != exit.Unknown || out != "" {
		t.Fatalf("missing link count: code %d, out %q, err %q", code, out, errOut)
	}
}

const batchRoute = "POST /api/knowledge/bases/" + homeBase + "/changes"

func TestKnowledgeBatchDryRun(t *testing.T) {
	h := newHarness(t)
	h.login()
	knowledgeServer(h)
	file := manifestFileIn(t, "recipes.yaml", `message: First draft
idempotency_key: draft
operations:
  - op: create
    title: Soup
    properties: {due: 2027-01-02}
    body: |
      Add salt.
  - op: update
    id: shopping
    folder: knowledge/lists
`)
	sent := h.record(batchRoute, 200, json.RawMessage(`{"commit":null,"dry_run":true,"results":[
		{"op":"create","id":"soup","path":"knowledge/soup.md"},
		{"op":"update","id":"shopping","path":"knowledge/lists/shopping.md","moved_from":"knowledge/shopping.md"}
	],"links_updated":[]}`))
	out, errOut, code := h.run("", "kb", "batch", "Home", "-f", file, "--message", "Plan the menu", "--idempotency-key", "menu-1", "--dry-run")
	if code != 0 || out != "1. create note/soup (knowledge/soup.md) (dry run)\n2. update note/shopping (knowledge/lists/shopping.md) (dry run)\n" {
		t.Fatalf("code %d, out %q, err %q", code, out, errOut)
	}
	body := (*sent)[0]
	wantBody := map[string]any{
		"message": "Plan the menu", "dry_run": true, "idempotency_key": "menu-1", "_query": "",
		"operations": []any{
			map[string]any{"op": "create", "title": "Soup", "body": "Add salt.\n", "properties": map[string]any{"due": "2027-01-02"}},
			map[string]any{"op": "update", "id": "shopping", "folder": "knowledge/lists"},
		},
	}
	if !reflect.DeepEqual(body, wantBody) {
		t.Fatalf("sent %v, want %v", body, wantBody)
	}
}

func TestKnowledgeBatchJSONFromStdin(t *testing.T) {
	h := newHarness(t)
	h.login()
	input := `{"dry_run":true,"operations":[{"op":"create","title":"Pie \ud83e\udd67"}]}`
	sent := h.record(batchRoute, 200, json.RawMessage(`{"dry_run":true,"results":[{"op":"create","id":"pie","path":"knowledge/pie.md"}]}`))
	out, errOut, code := h.run(input, "kb", "batch", homeBase, "-f", "-")
	if code != 0 || !strings.Contains(out, "(dry run)") {
		t.Fatalf("code %d, out %q, err %q", code, out, errOut)
	}
	body := (*sent)[0]
	if body["dry_run"] != true || body["operations"].([]any)[0].(map[string]any)["title"] != "Pie 🥧" {
		t.Fatalf("sent %v", body)
	}
}

func TestKnowledgeBatchIncompleteAnswer(t *testing.T) {
	h := newHarness(t)
	h.login()
	input := "operations: [{op: create, title: Pie}, {op: create, title: Soup}]"
	for _, response := range []string{
		`{"results":[{"op":"create","id":"pie","path":"knowledge/pie.md"}]}`,
		`{"results":[{"op":"create","id":"pie"},null]}`,
	} {
		h.record(batchRoute, 200, json.RawMessage(response))
		out, errOut, code := h.run(input, "kb", "batch", homeBase, "-f", "-")
		if code != exit.Unknown || out != "" {
			t.Fatalf("code %d, out %q, err %q", code, out, errOut)
		}
	}
	h.record(batchRoute, 502, nil)
	out, errOut, code := h.run(input, "kb", "batch", homeBase, "-f", "-", "--dry-run")
	if code != exit.Unreachable || out != "" {
		t.Fatalf("code %d, out %q, err %q", code, out, errOut)
	}
}

func TestKnowledgeBatchOutput(t *testing.T) {
	h := newHarness(t)
	h.login()
	input := `{"idempotency_key":"menu-2","operations":[{"op":"delete","id":"soup"},{"op":"delete_file","path":"knowledge/old.md"}]}`
	sent := h.record(batchRoute, 200, json.RawMessage(`{"commit":"c","dry_run":false,"pending":true,"repeated":true,"results":[
		{"op":"delete","id":"soup","path":"knowledge/soup.md","version":null},
		{"op":"delete_file","id":null,"path":"knowledge/old.md","version":null}
	],"links_updated":[]}`))
	out, errOut, code := h.run(input, "kb", "batch", "kb/"+homeBase, "-f", "-")
	if code != 0 || out != "1. delete note/soup (knowledge/soup.md) (repeated)\n2. delete_file file/knowledge/old.md (repeated)\n" {
		t.Fatalf("code %d, out %q, err %q", code, out, errOut)
	}
	want(t, errOut, "index")
	if (*sent)[0]["idempotency_key"] != "menu-2" {
		t.Fatal(*sent)
	}
	out, _, code = h.run(input, "kb", "batch", homeBase, "-f", "-", "-o", "name")
	if code != 0 || out != "note/soup\nfile/knowledge/old.md\n" {
		t.Fatalf("code %d, out %q", code, out)
	}
	out, _, code = h.run(input, "kb", "batch", homeBase, "-f", "-", "-o", "json")
	if code != 0 || !json.Valid([]byte(out)) {
		t.Fatalf("code %d, out %q", code, out)
	}
	want(t, out, `"commit": "c"`, `"version": null`, `"links_updated": []`, `"pending": true`)
	out, _, code = h.run(input, "kb", "batch", homeBase, "-f", "-", "-o", "yaml")
	if code != 0 {
		t.Fatal(code)
	}
	want(t, out, "commit: c", "results:", "version: null", "repeated: true")
}

func TestKnowledgeBatchLostAnswer(t *testing.T) {
	h := newHarness(t)
	h.login()
	var sent []map[string]any
	h.handle(batchRoute, func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		h.mu.Lock()
		defer h.mu.Unlock()
		sent = append(sent, body)
		if len(sent) == 1 {
			w.WriteHeader(502)
			return
		}
		fmt.Fprint(w, `{"repeated":true,"results":[{"op":"create","id":"pie","path":"knowledge/pie.md"}]}`)
	})
	out, errOut, code := h.run("operations: [{op: create, title: Pie}]", "kb", "batch", homeBase, "-f", "-")
	if code != 0 || !strings.Contains(out, "note/pie") || !strings.Contains(errOut, "Asking again") {
		t.Fatalf("code %d, out %q, err %q", code, out, errOut)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(sent) != 2 || !reflect.DeepEqual(sent[0], sent[1]) || !strings.HasPrefix(fmt.Sprint(sent[0]["idempotency_key"]), "srw-") {
		t.Fatalf("the retry needs the same key and changes: %v", sent)
	}
}

const uncertainWrite = `{"detail":{"code":"storage_unavailable","message":"The repository of this knowledge base took too long. The change may have been written: send the same request again to find out"}}`

func TestKnowledgeUnknownWriteCanBeRecovered(t *testing.T) {
	const note = `{"id":"shopping","path":"knowledge/shopping.md","repeated":true,"links_updated":[]}`
	const batch = `{"results":[{"op":"update","id":"shopping","path":"knowledge/shopping.md"}],"repeated":true}`
	for _, test := range []struct {
		args          []string
		route, answer string
	}{
		{[]string{"create", homeBase, "Shopping"}, "POST /api/knowledge/bases/" + homeBase + "/notes", note},
		{[]string{"edit", homeBase, "shopping", "--append", "Flour"}, "PATCH " + shoppingRoute, note},
		{[]string{"mv", homeBase, "shopping", "lists/"}, "PATCH " + shoppingRoute, note},
		{[]string{"restore", homeBase, "shopping"}, "POST " + shoppingRoute + "/restore", note},
		{[]string{"batch", homeBase, "-f", "-"}, batchRoute, batch},
	} {
		t.Run(test.args[0], func(t *testing.T) {
			h := newHarness(t)
			h.login()
			input := "operations: [{op: update, id: shopping, append: Flour}]"
			args := append([]string{"kb"}, test.args...)
			sent := h.record(test.route, 503, json.RawMessage(uncertainWrite))
			out, errOut, code := h.run(input, args...)
			if code != exit.Unknown || out != "" || len(*sent) != 1+len(createPauses) {
				t.Fatalf("code %d, out %q, err %q, attempts %d", code, out, errOut, len(*sent))
			}
			first := (*sent)[0]
			key, _ := first["idempotency_key"].(string)
			if !strings.HasPrefix(key, "srw-") {
				t.Fatalf("no generated key: %v", first)
			}
			want(t, errOut, "Asking again", "--idempotency-key "+key)
			for _, body := range (*sent)[1:] {
				if !reflect.DeepEqual(body, first) {
					t.Fatalf("retry changed the request: %v, first %v", body, first)
				}
			}
			replay := h.record(test.route, 200, json.RawMessage(test.answer))
			out, errOut, code = h.run(input, append(args, "--idempotency-key", key)...)
			if code != 0 || !strings.Contains(out, "note/shopping") || len(*replay) != 1 || !reflect.DeepEqual((*replay)[0], first) {
				t.Fatalf("code %d, out %q, err %q, replay %v", code, out, errOut, *replay)
			}
		})
	}
}

func TestKnowledgeUnknownWriteJSON(t *testing.T) {
	h := newHarness(t)
	h.login()
	for _, status := range []int{502, 503} {
		var answer any
		if status == 503 {
			answer = json.RawMessage(uncertainWrite)
		}
		h.record("PATCH "+shoppingRoute, status, answer)
		out, errOut, code := h.run("", "kb", "edit", homeBase, "shopping", "--append", "Flour", "--idempotency-key", "pie-list", "-o", "json")
		if code != exit.Unknown || out != "" || !json.Valid([]byte(errOut)) {
			t.Fatalf("code %d, out %q, err %q", code, out, errOut)
		}
		want(t, errOut, `"idempotency_key":"pie-list"`, "--idempotency-key pie-list")
	}
}

func TestKnowledgeStorageFailureWithoutAWrite(t *testing.T) {
	h := newHarness(t)
	h.login()
	sent := h.record("PATCH "+shoppingRoute, 503, json.RawMessage(`{"detail":{"code":"storage_unavailable","message":"Nothing was written; try again"}}`))
	out, errOut, code := h.run("", "kb", "edit", homeBase, "shopping", "--append", "Flour")
	if code != exit.Failed || out != "" || len(*sent) != 1 || strings.Contains(errOut, "--idempotency-key") {
		t.Fatalf("code %d, out %q, err %q, sent %v", code, out, errOut, *sent)
	}
	dry := h.record(batchRoute, 503, json.RawMessage(uncertainWrite))
	_, _, code = h.run("operations: [{op: delete, id: shopping}]", "kb", "batch", homeBase, "-f", "-", "--dry-run")
	if code != exit.Failed || len(*dry) != 1 {
		t.Fatalf("dry run: code %d, sent %v", code, *dry)
	}
}

func TestKnowledgeBatchRefused(t *testing.T) {
	h := newHarness(t)
	h.login()
	input := `{"operations":[{"op":"delete","id":"pie"},{"op":"update","id":"pie","append":"Salt"},{"op":"delete","id":"soup"}]}`
	h.record(batchRoute, 422, map[string]any{"detail": map[string]any{
		"code": "operations_refused", "message": "Nothing was written.", "errors": []any{
			map[string]any{"index": 0, "code": "not_found", "status": 404, "message": "No pie.\nCheck the id.", "input": "private"},
			map[string]any{"index": 2, "code": "version_changed", "status": 412, "message": "Soup changed. " + goodToken},
		},
	}})
	out, errOut, code := h.run(input, "kb", "batch", homeBase, "-f", "-")
	if code != exit.Failed || out != "" || errOut != "error: operation 1: not_found: No pie. Check the id.\nerror: operation 3: version_changed: Soup changed. <token>\n" {
		t.Fatalf("code %d, out %q, err %q", code, out, errOut)
	}
	out, errOut, code = h.run(input, "kb", "batch", homeBase, "-f", "-", "-o", "json")
	if code != exit.Failed || out != "" || !json.Valid([]byte(errOut)) || strings.Contains(errOut, "private") {
		t.Fatalf("code %d, out %q, err %q", code, out, errOut)
	}
	want(t, errOut, `"error":{`, `"code":"operations_refused"`, `"status":422`, `"errors":[`, `"index":0`, `"index":2`, `"status":412`)
}

func TestKnowledgeChangesUsage(t *testing.T) {
	h := newHarness(t)
	for _, args := range [][]string{
		{"kb", "mv", "Home", "shopping"},
		{"kb", "mv", "Home", "shopping", ""},
		{"kb", "mv", "Home", "shopping", "test.v2", "--version", ""},
		{"kb", "edit", "Home", "shopping", "--append", "Flour", "--version", ""},
		{"kb", "restore", "Home", "shopping", "--version", ""},
		{"kb", "rm", "Home", "shopping", "--yes", "--version", ""},
		{"kb", "edit", "Home", "shopping", "--idempotency-key", "key"},
		{"kb", "mv", "Home", "shopping", "test.v2", "--idempotency-key", ""},
		{"kb", "mv", "Home", "lists/shopping", "party/"},
		{"kb", "batch", "Home"},
		{"kb", "batch", "Home", "-f", "-", "--token-stdin"},
	} {
		if _, _, code := h.run("", args...); code != exit.Usage {
			t.Errorf("%v: code %d", args, code)
		}
	}
	for _, input := range []string{
		"", "[", "operations: {}", "operations: []", "operations: [{op: create}]\n---\noperations: []",
		"operations: [{op: delete, op: create}]", "operations: [{op: create}]\ndry_run: maybe",
		`{"operations":[{"op":"create"}],"dry_run":true,"dry_run":false}`,
	} {
		if _, _, code := h.run(input, "kb", "batch", "Home", "-f", "-"); code != exit.Usage {
			t.Errorf("input %q: code %d", input, code)
		}
	}
}
