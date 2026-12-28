package cmd

import (
	"crypto/sha1"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/superhuman-remote-worker/srw/cli/internal/exit"
)

const filesRoute = "/api/knowledge/bases/" + homeBase + "/files"
const bowlPath = "knowledge/bowl.png"
const pngData = "\x89PNG\r\n\x1a\n\x00\xff"

func filesServer(t *testing.T) *harness {
	t.Helper()
	h := newHarness(t)
	h.info["knowledge_api"] = []string{"move", "batch", "files"}
	h.login()
	knowledgeServer(h)
	return h
}

func TestKnowledgeFilesNeedServerSupport(t *testing.T) {
	h := newHarness(t)
	h.info["knowledge_api"] = []string{"move", "batch"}
	h.login()
	local := manifestFileIn(t, "soup.md", "Soup")
	for _, args := range [][]string{
		{"files", homeBase},
		{"download", homeBase, bowlPath, "-o", "-"},
		{"upload", homeBase, local},
		{"mv", homeBase, bowlPath, "pictures/"},
		{"rm", homeBase, bowlPath, "--yes"},
	} {
		out, errOut, code := h.run("", append([]string{"kb"}, args...)...)
		if code != exit.Failed || out != "" {
			t.Fatalf("%v: code %d, out %q, err %q", args, code, out, errOut)
		}
		want(t, errOut, "does not support", "files")
	}
	if strings.Contains(strings.Join(h.requests, " "), "/knowledge/") {
		t.Fatal(h.requests)
	}
}

func TestKnowledgeFiles(t *testing.T) {
	h := filesServer(t)
	query := h.record("GET "+filesRoute, 200, json.RawMessage(`{"files":[
		{"kind":"file","size":26214400,"path":"knowledge/bowl.png","version":"v1"},
		{"kind":"note","size":90,"path":"knowledge/bread.md","version":"v2","note_id":"bread"}
	],"total":2}`))
	out, errOut, code := h.run("", "kb", "files", "Home", "knowledge/b")
	if code != 0 || errOut != "" || (*query)[0]["_query"] != "path_prefix=knowledge%2Fb" {
		t.Fatalf("code %d, out %q, err %q, query %v", code, out, errOut, *query)
	}
	want(t, out, "KIND", "SIZE", "PATH", "VERSION", "26214400", bowlPath, "v2")
	out, _, code = h.run("", "kb", "files", homeBase, "--json")
	if code != 0 || !json.Valid([]byte(out)) {
		t.Fatal(out)
	}
	want(t, out, `"items": [`, `"note_id": "bread"`, `"size": 26214400`)
	out, _, _ = h.run("", "kb", "files", homeBase, "-o", "name")
	if out != bowlPath+"\nknowledge/bread.md\n" {
		t.Fatal(out)
	}
}

func TestKnowledgeUpload(t *testing.T) {
	for _, test := range []struct {
		name, data, remote, match string
		args                      []string
	}{
		{"bowl.png", pngData, bowlPath, "", nil},
		{"big #1%.png", pngData, "knowledge/pics/big #1%.png", "*", []string{"knowledge/pics/", "--replace"}},
		{"empty", "", "knowledge/empty.bin", `"v1"`, []string{"knowledge/empty.bin", "--version", "v1"}},
		{"soup.md", "---\nid: soup\n---\r\nSoup", "knowledge/soup.md", "", nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			h := filesServer(t)
			local := manifestFileIn(t, test.name, test.data)
			h.handle("PUT "+filesRoute+"/"+test.remote, func(w http.ResponseWriter, r *http.Request) {
				raw, err := io.ReadAll(r.Body)
				create := ""
				if test.match == "" {
					create = "*"
				}
				if err != nil || string(raw) != test.data || r.ContentLength != int64(len(raw)) ||
					r.Header.Get("Content-Type") != "application/octet-stream" ||
					r.Header.Get("If-Match") != test.match || r.Header.Get("If-None-Match") != create {
					t.Errorf("wrong upload headers or content, bytes %q, err %v", raw, err)
				}
				if test.name == "soup.md" {
					fmt.Fprint(w, `{"id":"soup","path":"knowledge/soup.md","version":"v2"}`)
					return
				}
				json.NewEncoder(w).Encode(map[string]any{"kind": "file", "version": "v2", "path": test.remote, "size": len(raw)})
			})
			out, errOut, code := h.run("", append([]string{"kb", "upload", "Home", local}, test.args...)...)
			if code != 0 || errOut != "" {
				t.Fatalf("code %d, out %q, err %q", code, out, errOut)
			}
			want(t, out, test.remote, "uploaded")
			if test.name == "soup.md" {
				want(t, out, "note/soup")
			}
		})
	}
}

func TestKnowledgeUploadRepeated(t *testing.T) {
	for _, test := range []struct {
		name, version string
		code          int
	}{
		{"the same bytes", "", 0},
		{"another file", "0000000000000000000000000000000000000000", exit.Conflict},
	} {
		t.Run(test.name, func(t *testing.T) {
			h := filesServer(t)
			local := manifestFileIn(t, "bowl.png", pngData)
			version := test.version
			if test.code == 0 {
				version = fmt.Sprintf("%x", sha1.Sum(fmt.Appendf(nil, "blob %d\x00%s", len(pngData), pngData)))
			}
			h.record("PUT "+filesRoute+"/"+bowlPath, 412, json.RawMessage(`{"detail":{"code":"version_changed","message":"The file changed or is gone. Check its version"}}`))
			h.record("GET "+filesRoute, 200, json.RawMessage(`{"files":[{"path":"knowledge/bowl.png","version":"`+version+`","size":4}],"total":1}`))
			out, errOut, code := h.run("", "kb", "upload", homeBase, local)
			if code != test.code {
				t.Fatalf("code %d, out %q, err %q", code, out, errOut)
			}
			if code == 0 {
				want(t, out, bowlPath, "already applied")
			} else {
				want(t, errOut, "Check its version")
			}
		})
	}
}

func TestKnowledgeUploadRefusedOrLost(t *testing.T) {
	h := filesServer(t)
	local := manifestFileIn(t, "bowl.png", pngData)
	args := []string{"kb", "upload", homeBase, local}
	route := "PUT " + filesRoute + "/" + bowlPath
	h.record(route, 413, json.RawMessage(`{"detail":{"code":"file_too_large","message":"Use a file of at most 12 MB."}}`))
	out, errOut, code := h.run("", args...)
	if code != exit.Failed || out != "" {
		t.Fatalf("code %d, out %q", code, out)
	}
	want(t, errOut, "Use a file of at most 12 MB.")
	lost := h.record(route, 503, json.RawMessage(uncertainWrite))
	out, errOut, code = h.run("", append(args, "--json")...)
	if code != exit.Unknown || len(*lost) != 1 || out != "" || !json.Valid([]byte(errOut)) {
		t.Fatalf("code %d, out %q, err %q", code, out, errOut)
	}
	want(t, errOut, "may have been", "same bytes")
	h.handle(route, func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Length", "99")
		fmt.Fprint(w, "{")
	})
	_, errOut, code = h.run("", args...)
	if code != exit.Unknown {
		t.Fatalf("code %d, err %q", code, errOut)
	}
	want(t, errOut, "same bytes")
	h.record(route, 200, json.RawMessage(`{"kind":"file","path":"knowledge/bowl.png","version":"v1","commit":null,"already_applied":true}`))
	out, errOut, code = h.run("", append(args, "-o", "json")...)
	if code != 0 || !json.Valid([]byte(out)) {
		t.Fatalf("code %d, out %q, err %q", code, out, errOut)
	}
	want(t, out, `"already_applied": true`)
}

func TestKnowledgeDownload(t *testing.T) {
	h := filesServer(t)
	dir := t.TempDir()
	t.Chdir(dir)
	h.handle("GET "+filesRoute+"/"+bowlPath, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"v1"`)
		w.Header().Set("Content-Type", "image/png")
		io.WriteString(w, pngData)
	})
	args := []string{"kb", "download", "Home", bowlPath}
	out, errOut, code := h.run("", args...)
	if code != 0 || out != "" || errOut != "bowl.png (10 bytes)\n" {
		t.Fatalf("code %d, out %q, err %q", code, out, errOut)
	}
	data, err := os.ReadFile("bowl.png")
	if err != nil || string(data) != pngData {
		t.Fatal(data, err)
	}
	_, errOut, code = h.run("", append(args, "-o", dir)...)
	if code == 0 || !strings.Contains(errOut, "--force") {
		t.Fatalf("code %d, err %q", code, errOut)
	}
	out, errOut, code = h.run("", append(args, "--force", "--json", "-o", "bowl.png")...)
	if code != 0 || errOut != "" || !json.Valid([]byte(out)) {
		t.Fatalf("code %d, out %q, err %q", code, out, errOut)
	}
	want(t, out, `"version": "v1"`, `"size": 10`)
	out, errOut, code = h.run("", append(args, "-o", "-", "--commit", "commit/abc")...)
	if code != 0 || out != pngData || errOut != "" || !strings.HasSuffix(h.requests[len(h.requests)-1], "?commit=abc") {
		t.Fatalf("code %d, out %q, err %q, requests %v", code, out, errOut, h.requests)
	}
	h.stdoutTerminal = true
	out, errOut, code = h.run("", append(args, "-o", "-", "--force")...)
	if code != exit.Usage || out != "" || !strings.Contains(errOut, "terminal") {
		t.Fatalf("code %d, out %q, err %q", code, out, errOut)
	}
}

func TestKnowledgeDownloadKeepsOtherFiles(t *testing.T) {
	h := filesServer(t)
	route := "GET " + filesRoute + "/" + bowlPath
	dir := t.TempDir()
	dest := filepath.Join(dir, "copy.png")
	args := []string{"kb", "download", homeBase, bowlPath, "-o", dest}
	h.handle(route, func(w http.ResponseWriter, r *http.Request) {
		if err := os.WriteFile(dest, []byte("other"), 0o600); err != nil {
			t.Error(err)
		}
		w.Header().Set("ETag", `"v1"`)
		io.WriteString(w, pngData)
	})
	if _, errOut, code := h.run("", args...); code == 0 || !strings.Contains(errOut, "--force") {
		t.Fatalf("code %d, err %q", code, errOut)
	}
	h.handle(route, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"v1"`)
		w.Header().Set("Content-Length", "99")
		io.WriteString(w, pngData)
	})
	if _, errOut, code := h.run("", append(args, "--force")...); code != exit.Unreachable {
		t.Fatalf("code %d, err %q", code, errOut)
	}
	data, err := os.ReadFile(dest)
	files, listErr := os.ReadDir(dir)
	if err != nil || string(data) != "other" || listErr != nil || len(files) != 1 {
		t.Fatal(data, err, files, listErr)
	}
}

func TestKnowledgeMoveFileAndDelete(t *testing.T) {
	h := filesServer(t)
	remote := "knowledge/pics/bowl.png"
	sent := h.record("PATCH "+filesRoute+"/"+bowlPath, 200, json.RawMessage(`{"kind":"file","path":"knowledge/pics/bowl.png","links_updated":[{"id":"soup"}]}`))
	out, errOut, code := h.run("", "kb", "mv", homeBase, bowlPath, "pics/", "--version", "v1")
	if code != 0 || len(*sent) != 1 || (*sent)[0]["to"] != remote || (*sent)[0]["version"] != "v1" || (*sent)[0]["idempotency_key"] == nil {
		t.Fatalf("code %d, out %q, err %q, sent %v", code, out, errOut, *sent)
	}
	want(t, out, "file/"+remote, "links updated in 1 file")
	_, _, code = h.run("", "kb", "mv", homeBase, bowlPath, "knowledge/pan.png", "--no-links", "--message", "Pan")
	if code != 0 || (*sent)[1]["to"] != "knowledge/pan.png" || (*sent)[1]["update_links"] != false || (*sent)[1]["message"] != "Pan" {
		t.Fatal(*sent)
	}
	h.handle("DELETE "+filesRoute+"/"+remote, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("If-Match") != `"v1"` {
			t.Error(r.Header.Get("If-Match"))
		}
		fmt.Fprint(w, `{"kind":"file","path":"knowledge/pics/bowl.png","deleted":true,"previous_commit":"abc"}`)
	})
	args := []string{"kb", "rm", homeBase, remote, "--version", "v1"}
	if _, _, code = h.run("", args...); code != exit.Usage {
		t.Fatal(code)
	}
	out, errOut, code = h.run("", append(args, "--yes", "--json")...)
	if code != 0 || !json.Valid([]byte(out)) {
		t.Fatal(code, errOut, out)
	}
	want(t, out, `"previous_commit": "abc"`)
}

func TestKnowledgeFileUsage(t *testing.T) {
	h := filesServer(t)
	local := manifestFileIn(t, "bowl.png", pngData)
	for _, args := range [][]string{
		{"files"}, {"upload", homeBase, local, "--replace", "--version", "v1"},
		{"upload", homeBase, local, "--version", ""}, {"download", homeBase, bowlPath, "--commit", ""},
		{"download", homeBase, "knowledge/../memory/soup.md"}, {"rm", homeBase, "knowledge/./test", "--yes"},
		{"mv", homeBase, "knowledge//bowl.png", "pictures/"},
	} {
		if _, errOut, code := h.run("", append([]string{"kb"}, args...)...); code != exit.Usage {
			t.Errorf("%v code %d, err %q", args, code, errOut)
		}
	}
}

func TestKnowledgeFileBatch(t *testing.T) {
	h := newHarness(t)
	h.login()
	input := `{"operations":[{"op":"move_file","path":"knowledge/bowl.png","to":"knowledge/pics/bowl.png"},{"op":"update","id":"soup","folder":"knowledge/pics"}]}`
	args := []string{"kb", "batch", homeBase, "-f", "-", "--json"}
	sent := h.record(batchRoute, 200, json.RawMessage(`{"results":[
		{"op":"move_file","id":null,"path":"knowledge/pics/bowl.png","size":10},
		{"op":"update","id":"soup","path":"knowledge/pics/soup.md"}
	]}`))
	for _, body := range []string{input, `{"operations":[{"op":"put_file","path":"knowledge/index.md","text":"Soup"}]}`, `{"operations":[{"op":"delete_file","path":"knowledge/bowl.png"}]}`} {
		out, errOut, code := h.run(body, args...)
		if code != exit.Failed || out != "" || len(*sent) != 0 {
			t.Fatalf("code %d, out %q, err %q, sent %v", code, out, errOut, *sent)
		}
		want(t, errOut, "does not support", "files")
	}
	h.mu.Lock()
	h.info["knowledge_api"] = []string{"batch", "files"}
	h.mu.Unlock()
	out, errOut, code := h.run(input, args...)
	if code != 0 || len(*sent) != 1 || !json.Valid([]byte(out)) {
		t.Fatalf("code %d, out %q, err %q, sent %v", code, out, errOut, *sent)
	}
	want(t, out, `"size": 10`, `"id": null`)
}

func TestKnowledgeLargeTransfer(t *testing.T) {
	h := filesServer(t)
	const size = 25 << 20
	file := manifestFileIn(t, "soup.bin", "")
	if err := os.Truncate(file, size); err != nil {
		t.Fatal(err)
	}
	route := filesRoute + "/knowledge/soup.bin"
	h.handle("PUT "+route, func(w http.ResponseWriter, r *http.Request) {
		n, err := io.Copy(io.Discard, r.Body)
		if err != nil || n != size || r.ContentLength != size {
			t.Errorf("received %d of %d bytes: %v", n, r.ContentLength, err)
		}
		fmt.Fprint(w, `{"kind":"file","path":"knowledge/soup.bin","version":"v1","size":26214400}`)
	})
	if _, errOut, code := h.run("", "kb", "upload", homeBase, file); code != 0 {
		t.Fatal(code, errOut)
	}
	h.handle("GET "+route, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"v1"`)
		src, err := os.Open(file)
		if err != nil {
			t.Error(err)
			return
		}
		defer src.Close()
		if _, err := io.Copy(w, src); err != nil {
			t.Error(err)
		}
	})
	copy := filepath.Join(t.TempDir(), "copy.bin")
	if _, errOut, code := h.run("", "kb", "download", homeBase, "knowledge/soup.bin", "-o", copy); code != 0 {
		t.Fatal(code, errOut)
	}
	if info, err := os.Stat(copy); err != nil || info.Size() != size {
		t.Fatal(info, err)
	}
}
