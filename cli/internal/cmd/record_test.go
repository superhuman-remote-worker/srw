package cmd

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/superhuman-remote-worker/srw/cli/internal/exit"
)

const (
	sessionID = "7d1e9a40-3333-4000-8000-000000000003"
	projectID = "5a5a5a5a-4444-4000-8000-000000000004"
	thirdJob  = "0b5c2f6e-5555-4000-8000-000000000005"
	auditDown = "The audit store is configured but could not be read, so no run record was served. Try again later."
)

// A text of 1 KiB or more goes into texts; this one has a line break, a
// quote and characters outside ASCII, which JSON escapes or keeps.
var longText = strings.Repeat("Lies die Notizen „genau“ und fasse sie zusammen.\n\"Quote\" ", 40)

func textKey(text string) string { return sha256Of([]byte(text)) }

// recordOf is the canonical bytes of a record that names a text. Its
// configuration holds a key "texts" of its own, so `,"texts":` appears
// inside the record too: only the last one ends it.
func recordOf(kind, id string, texts ...string) []byte {
	var refs []string
	for _, text := range texts {
		refs = append(refs, `{"$text":"`+textKey(text)+`","bytes":`+strconv.Itoa(len(text))+`}`)
	}
	return []byte(`{"config":{"a":1,"texts":2},"format":"srw/run-record-v1","prompts":[` + strings.Join(refs, ",") +
		`],"work":{"final":true,"id":"` + id + `","kind":"` + kind + `"}}`)
}

func jsonString(text string) string {
	encoded, _ := json.Marshal(text)
	return string(encoded)
}

// documentOf is a record as the single route serves it.
func documentOf(record []byte, texts ...string) []byte {
	var entries []string
	for _, text := range texts {
		entries = append(entries, `"`+textKey(text)+`":`+jsonString(text))
	}
	return []byte(`{"digest":"` + sha256Of(record) + `","record":` + string(record) + `,"texts":{` + strings.Join(entries, ",") + `}}`)
}

func textLineOf(text string) string {
	return `{"body":` + jsonString(text) + `,"sha256":"` + textKey(text) + `","type":"text"}` + "\n"
}

func recordLineOf(record []byte) string {
	return `{"digest":"` + sha256Of(record) + `","record":` + string(record) + `,"type":"record"}` + "\n"
}

// serveBytes answers a route with these bytes as they are.
func serveBytes(h *harness, route string, body []byte) {
	h.handle(route, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "private, no-store")
		w.Write(body)
	})
}

func TestRecordWritesTheServersBytesUnchanged(t *testing.T) {
	h := newHarness(t)
	h.login()
	job := documentOf(recordOf("job", jobID, longText), longText)
	session := documentOf(recordOf("session", sessionID))
	serveBytes(h, "GET "+jobRoute("/run-record"), job)
	serveBytes(h, "GET /api/persistent/threads/"+sessionID+"/run-record", session)

	// To standard output: the bytes, no newline added, whatever -o says.
	for _, args := range [][]string{{"record", "job/" + jobID}, {"record", jobID, "-o", "json"}, {"record", "JOBS/" + strings.ToUpper(jobID)}} {
		out, errOut, code := h.run("", args...)
		if code != 0 || out != string(job) {
			t.Errorf("%v: %d %s\n%q", args, code, errOut, out)
		}
	}
	if out, _, code := h.run("", "record", "session/"+sessionID); code != 0 || out != string(session) {
		t.Errorf("a session: %d %q", code, out)
	}

	directory := t.TempDir()
	file := filepath.Join(directory, "record.json")
	out, errOut, code := h.run("", "record", "job/"+jobID, "--file", file)
	if code != 0 || out != "" || !strings.Contains(errOut, file+" ("+strconv.Itoa(len(job))+" bytes)") {
		t.Fatalf("--file: %d %q %s", code, out, errOut)
	}
	if data, _ := os.ReadFile(file); string(data) != string(job) {
		t.Errorf("--file wrote other bytes")
	}
	if _, _, code := h.run("", "record", "session/"+sessionID, "--dir", directory); code != 0 {
		t.Fatalf("--dir: %d", code)
	}
	if data, _ := os.ReadFile(filepath.Join(directory, "session-"+sessionID+".json")); string(data) != string(session) {
		t.Errorf("--dir wrote other bytes")
	}
	// Nothing but the files themselves is left in the directory.
	if entries, _ := os.ReadDir(directory); len(entries) != 2 {
		t.Errorf("left behind: %v", entries)
	}
}

func TestRecordNamesASessionByTheStartOfItsId(t *testing.T) {
	h := newHarness(t)
	h.login()
	session := documentOf(recordOf("session", sessionID))
	serveBytes(h, "GET /api/persistent/threads/"+sessionID+"/run-record", session)
	h.record("GET /api/persistent/threads", 200, map[string]any{"threads": []any{
		map[string]any{"id": sessionID}, map[string]any{"id": "ffffffff-0000-4000-8000-000000000009"},
	}})
	if out, errOut, code := h.run("", "record", "session/7d1e9a40"); code != 0 || out != string(session) {
		t.Errorf("%d %s", code, errOut)
	}
	if _, _, code := h.run("", "record", "session/aaaaaaaa"); code != exit.NotFound {
		t.Errorf("no such session: %d", code)
	}
	for _, typed := range []string{"expert/" + jobID, "session/7d1e", "job/not-an-id!"} {
		if _, errOut, code := h.run("", "record", typed); code != exit.Usage {
			t.Errorf("%s: %d %s", typed, code, errOut)
		}
	}
}

// A session that is not on the first page of the list is found all the same.
func TestRecordFindsAnOldSessionByTheStartOfItsId(t *testing.T) {
	h := newHarness(t)
	h.login()
	session := documentOf(recordOf("session", sessionID))
	serveBytes(h, "GET /api/persistent/threads/"+sessionID+"/run-record", session)
	twin := ""
	h.handle("GET /api/persistent/threads", func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("cursor") {
		case "":
			fmt.Fprint(w, `{"threads":[{"id":"ffffffff-0000-4000-8000-000000000009"}],"next_cursor":"two"}`)
		case "two":
			fmt.Fprintf(w, `{"threads":[{"id":"%s"}],"next_cursor":"three"}`, sessionID)
		default:
			fmt.Fprintf(w, `{"threads":[%s],"next_cursor":null}`, twin)
		}
	})
	if out, errOut, code := h.run("", "record", "session/7d1e9a40"); code != 0 || out != string(session) {
		t.Errorf("on page two: %d %s", code, errOut)
	}
	if _, _, code := h.run("", "record", "session/aaaaaaaa"); code != exit.NotFound {
		t.Errorf("on no page: %d", code)
	}
	// Two sessions with the same start, on different pages.
	twin = `{"id":"7d1e9a40-ffff-4000-8000-000000000001"}`
	_, errOut, code := h.run("", "record", "session/7d1e9a40")
	if code != exit.Usage {
		t.Errorf("an ambiguous start: %d", code)
	}
	want(t, errOut, "is the start of 2 session ids")
}

// A list without an end is an error, not a session that does not exist.
func TestRecordStopsAtASessionListWithoutAnEnd(t *testing.T) {
	h := newHarness(t)
	h.login()
	h.handle("GET /api/persistent/threads", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"threads":[{"id":"ffffffff-0000-4000-8000-000000000009"}],"next_cursor":"again"}`)
	})
	_, errOut, code := h.run("", "record", "session/7d1e9a40")
	if code != exit.Failed {
		t.Errorf("exit code %d", code)
	}
	want(t, errOut, "the session list did not end")
}

func TestRecordRefusesARecordThatDoesNotMatchItsDigest(t *testing.T) {
	h := newHarness(t)
	h.login()
	good := documentOf(recordOf("job", jobID, longText), longText)
	// One byte of the record changed after its digest was computed.
	tampered := []byte(strings.Replace(string(good), `"final":true`, `"final":false`, 1))
	serveBytes(h, "GET "+jobRoute("/run-record"), tampered)
	file := filepath.Join(t.TempDir(), "record.json")
	for _, args := range [][]string{{"record", jobID}, {"record", jobID, "--file", file}} {
		out, errOut, code := h.run("", args...)
		if code != exit.Failed || out != "" {
			t.Fatalf("%v: %d %q", args, code, out)
		}
		want(t, errOut, "does not match its digest", "it names "+sha256Of(recordOf("job", jobID, longText)), "nothing was written")
	}
	if _, err := os.Stat(file); err == nil {
		t.Error("a record that does not match was written")
	}

	// A text that does not match its key.
	record := recordOf("job", jobID, longText)
	wrongText := []byte(`{"digest":"` + sha256Of(record) + `","record":` + string(record) + `,"texts":{"` + textKey(longText) + `":"another text"}}`)
	serveBytes(h, "GET "+jobRoute("/run-record"), wrongText)
	if _, errOut, code := h.run("", "record", jobID); code != exit.Failed || !strings.Contains(errOut, "a text that does not match its hash") {
		t.Errorf("a wrong text: %d %s", code, errOut)
	}
	// Not a record at all: a web page in front of the API.
	serveBytes(h, "GET "+jobRoute("/run-record"), []byte("<!doctype html><title>Cockpit</title>"))
	if _, errOut, code := h.run("", "record", jobID); code != exit.Failed || !strings.Contains(errOut, "is not a run record") {
		t.Errorf("a page: %d %s", code, errOut)
	}
}

func TestRecordAsksAgainWhileTheAuditStoreCannotBeRead(t *testing.T) {
	h := newHarness(t)
	h.login()
	body := documentOf(recordOf("job", jobID))
	answers := []int{503, 503, 200}
	asked := 0
	h.handle("GET "+jobRoute("/run-record"), func(w http.ResponseWriter, _ *http.Request) {
		status := answers[min(asked, len(answers)-1)]
		asked++
		if status == 503 {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(503)
			json.NewEncoder(w).Encode(map[string]string{"detail": auditDown})
			return
		}
		w.Write(body)
	})
	out, errOut, code := h.run("", "record", jobID)
	if code != 0 || out != string(body) || asked != 3 {
		t.Fatalf("%d %d %s", code, asked, errOut)
	}
	if len(h.sleeps) != 2 || h.sleeps[0] != 2*time.Second || h.sleeps[1] != 5*time.Second {
		t.Errorf("pauses: %v", h.sleeps)
	}
	want(t, errOut, auditDown+"; asking again in 2s")

	// It stays down: the server's message, after six tries.
	answers, asked, h.sleeps = []int{503}, 0, nil
	out, errOut, code = h.run("", "record", jobID)
	if code != exit.Failed || out != "" || asked != 6 {
		t.Fatalf("%d %d %s", code, asked, errOut)
	}
	want(t, errOut, "error: "+auditDown, "srw asked 6 times")

	// A 404 is not asked again.
	asked = 0
	h.record("GET "+jobRoute("/run-record"), 404, map[string]string{"detail": "Job '" + jobID + "' not found"})
	if _, _, code := h.run("", "record", jobID); code != exit.NotFound {
		t.Errorf("404: %d", code)
	}
}

func TestRecordReadsIdsFromStandardInput(t *testing.T) {
	h := newHarness(t)
	h.login()
	documents := map[string][]byte{
		"job-" + jobID:         documentOf(recordOf("job", jobID, longText), longText),
		"session-" + sessionID: documentOf(recordOf("session", sessionID)),
		"job-" + otherJob:      documentOf(recordOf("job", otherJob)),
	}
	serveBytes(h, "GET "+jobRoute("/run-record"), documents["job-"+jobID])
	serveBytes(h, "GET /api/jobs/"+otherJob+"/run-record", documents["job-"+otherJob])
	serveBytes(h, "GET /api/persistent/threads/"+sessionID+"/run-record", documents["session-"+sessionID])
	directory := filepath.Join(t.TempDir(), "records")
	// As `srw get jobs -o name` prints them, with an empty line and a bare id.
	stdin := "job/" + jobID + "\n\nsession/" + sessionID + "\n# a comment\n" + otherJob + "\n"
	_, errOut, code := h.run(stdin, "record", "-", "--dir", directory)
	if code != 0 {
		t.Fatalf("%d %s", code, errOut)
	}
	for name, document := range documents {
		if data, _ := os.ReadFile(filepath.Join(directory, name+".json")); string(data) != string(document) {
			t.Errorf("%s: other bytes", name)
		}
	}
	// One id on standard input may go to standard output.
	if out, _, code := h.run(otherJob+"\n", "record", "-"); code != 0 || out != string(documents["job-"+otherJob]) {
		t.Errorf("one id: %d", code)
	}
	if _, errOut, code := h.run(stdin, "record", "-"); code != exit.Usage || !strings.Contains(errOut, "give --dir") {
		t.Errorf("several without --dir: %d %s", code, errOut)
	}
	if _, errOut, code := h.run("\n", "record", "-"); code != 0 || !strings.Contains(errOut, "No id on standard input") {
		t.Errorf("none: %d %s", code, errOut)
	}
	// One that fails does not stop the others; the exit code is its own.
	missing := "0b5c2f6e-9999-4000-8000-000000000099"
	h.record("GET /api/jobs/"+missing+"/run-record", 404, map[string]string{"detail": "Job '" + missing + "' not found"})
	other := t.TempDir()
	_, errOut, code = h.run("job/"+missing+"\njob/"+jobID+"\n", "record", "-", "--dir", other)
	if code != exit.NotFound {
		t.Fatalf("%d %s", code, errOut)
	}
	want(t, errOut, "job/"+missing+": Job '"+missing+"' not found", "1 of 2 run records were not written")
	if _, err := os.Stat(filepath.Join(other, "job-"+jobID+".json")); err != nil {
		t.Error("the record after the failed one was not written")
	}
}

func TestRecordFlags(t *testing.T) {
	h := newHarness(t)
	h.login()
	before := len(h.requests)
	for _, args := range [][]string{
		{"record"},
		{"record", jobID, otherJob},
		{"record", jobID, "--file", "a", "--dir", "b"},
		{"record", jobID, "--since", "2026-11-01"},
		{"record", jobID, "--kind", "session"},
		{"record", "--project", projectID},
		{"record", "--project", projectID, "--dir", "d", "--file", "f"},
		{"record", "--project", projectID, "--dir", "d", jobID},
		{"record", "--project", projectID, "--dir", "d", "--kind", "expert"},
		{"record", "--project", projectID, "--dir", "d", "--since", "yesterday"},
		{"record", "--project", projectID, "--dir", "d", "--since", "2026-11-01T08:00:00"},
		{"record", "--project", projectID, "--dir", "d", "--since", "2026-11-02", "--until", "2026-11-01"},
		{"record", "-", "--token-stdin"},
	} {
		if _, errOut, code := h.run("", args...); code != exit.Usage {
			t.Errorf("%v: %d %s", args, code, errOut)
		}
	}
	if len(h.requests) != before {
		t.Errorf("a refused command asked the server: %v", h.requests[before:])
	}
}

// exportServer serves a project's export from pages of lines. A page may
// end in "!abort", which breaks the connection after the lines before it.
type exportServer struct {
	h       *harness
	pages   map[string][]string
	next    map[string]string
	queries []string
	// answers, when set, are statuses given before the pages, one per
	// request.
	answers []int
}

func newExportServer(h *harness) *exportServer {
	server := &exportServer{h: h, pages: map[string][]string{}, next: map[string]string{}}
	h.handle("GET /api/projects/"+projectID+"/run-records", func(w http.ResponseWriter, r *http.Request) {
		h.mu.Lock()
		server.queries = append(server.queries, r.URL.RawQuery)
		status := 200
		if len(server.answers) > 0 {
			status, server.answers = server.answers[0], server.answers[1:]
		}
		h.mu.Unlock()
		if status != 200 {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			json.NewEncoder(w).Encode(map[string]string{"detail": auditDown})
			return
		}
		cursor := r.URL.Query().Get("cursor")
		if next := server.next[cursor]; next != "" {
			w.Header().Set("X-Next-Cursor", next)
		}
		w.Header().Set("Content-Type", "application/x-ndjson")
		for _, line := range server.pages[cursor] {
			if line == "!abort" {
				w.(http.Flusher).Flush()
				panic(http.ErrAbortHandler)
			}
			w.Write([]byte(line))
		}
	})
	return server
}

func readExport(t *testing.T, directory string) (records, sums string, state exportState, texts []string) {
	t.Helper()
	data, _ := os.ReadFile(filepath.Join(directory, recordsFile))
	records = string(data)
	data, _ = os.ReadFile(filepath.Join(directory, sumsFile))
	sums = string(data)
	data, err := os.ReadFile(filepath.Join(directory, cursorFile))
	if err != nil {
		t.Fatalf("no cursor file: %v", err)
	}
	if err := json.Unmarshal(data, &state); err != nil {
		t.Fatal(err)
	}
	entries, _ := os.ReadDir(filepath.Join(directory, textsDir))
	for _, entry := range entries {
		texts = append(texts, entry.Name())
	}
	return
}

func TestRecordExportsAProjectPageByPage(t *testing.T) {
	h := newHarness(t)
	h.login()
	shared := longText
	own := strings.Repeat("A text only the second page uses. ", 40)
	first := recordOf("job", jobID, shared)
	second := recordOf("job", otherJob)
	third := recordOf("job", thirdJob, shared, own)
	server := newExportServer(h)
	// Each page sends a text once, before the first record that uses it;
	// the second page sends the shared text again.
	server.pages[""] = []string{textLineOf(shared), recordLineOf(first), recordLineOf(second)}
	server.next[""] = "page-2"
	server.pages["page-2"] = []string{textLineOf(own), textLineOf(shared), recordLineOf(third)}
	directory := filepath.Join(t.TempDir(), "export")

	_, errOut, code := h.run("", "record", "--project", projectID, "--since", "2026-11-01", "--until", "2026-12-01T10:00:00+01:00", "--dir", directory)
	if code != 0 {
		t.Fatalf("%d %s", code, errOut)
	}
	want(t, errOut, "Page 1: 2 run records, 1 new texts.", "Page 2: 1 run records, 1 new texts.", "Exported 3 run records to "+directory)
	// The first page names the bounds; the next one only its cursor.
	if len(server.queries) != 2 ||
		server.queries[0] != "kind=job&since=2026-11-01T00%3A00%3A00Z&until=2026-12-01T09%3A00%3A00Z" ||
		server.queries[1] != "cursor=page-2&kind=job" {
		t.Errorf("queries: %v", server.queries)
	}
	records, sums, state, texts := readExport(t, directory)
	wantRecords := ""
	for _, record := range [][]byte{first, second, third} {
		wantRecords += `{"digest":"` + sha256Of(record) + `","record":` + string(record) + "}\n"
	}
	if records != wantRecords {
		t.Errorf("records.ndjson:\n%s", records)
	}
	wantSums := jobID + "  " + sha256Of(first) + "\n" + otherJob + "  " + sha256Of(second) + "\n" + thirdJob + "  " + sha256Of(third) + "\n"
	if sums != wantSums {
		t.Errorf("SHA256SUMS:\n%s", sums)
	}
	if len(texts) != 2 {
		t.Fatalf("texts: %v", texts)
	}
	for _, text := range []string{shared, own} {
		name := strings.TrimPrefix(textKey(text), "sha256:")
		if data, _ := os.ReadFile(filepath.Join(directory, textsDir, name)); string(data) != text {
			t.Errorf("texts/%s holds other bytes", name)
		}
	}
	if !state.Complete || state.Cursor != nil || state.Records != 3 || state.Pages != 2 || state.Project != projectID || state.Kind != "job" {
		t.Errorf("cursor: %+v", state)
	}

	// A complete export is not asked for again.
	_, errOut, code = h.run("", "record", "--project", projectID, "--dir", directory)
	if code != 0 || len(server.queries) != 2 || !strings.Contains(errOut, "is complete: 3 run records") {
		t.Errorf("again: %d %v %s", code, server.queries, errOut)
	}
}

func TestRecordExportContinuesFromItsCursor(t *testing.T) {
	h := newHarness(t)
	h.login()
	first, second, third := recordOf("job", jobID, longText), recordOf("job", otherJob), recordOf("job", thirdJob)
	server := newExportServer(h)
	server.pages[""] = []string{textLineOf(longText), recordLineOf(first)}
	server.next[""] = "page-2"
	// The second page breaks off after its first record, every time. That
	// record is larger than srw's write buffer, so part of it reaches the
	// file before the page breaks off.
	padded := []byte(strings.Replace(string(second), `"format"`, `"padding":"`+strings.Repeat("x", 2<<20)+`","format"`, 1))
	server.pages["page-2"] = []string{recordLineOf(padded), "!abort"}
	directory := t.TempDir()
	args := []string{"record", "-p", projectID, "--kind", "job", "--dir", directory}
	_, errOut, code := h.run("", args...)
	if code != exit.Unreachable {
		t.Fatalf("%d %s", code, errOut)
	}
	want(t, errOut, "broke off", "asking again in 2s", "the 1 run records of the complete pages are kept")
	records, sums, state, _ := readExport(t, directory)
	if state.Cursor == nil || *state.Cursor != "page-2" || state.Complete || state.Records != 1 {
		t.Errorf("cursor: %+v", state)
	}
	// What the broken page wrote is not part of the export.
	if strings.Count(records, "\n") != 1 || len(records) > 1<<20 || strings.Count(sums, "\n") != 1 {
		t.Errorf("records.ndjson has %d bytes in %d lines, SHA256SUMS %d lines", len(records), strings.Count(records, "\n"), strings.Count(sums, "\n"))
	}

	// The server is back: the same command continues from the cursor and
	// asks for the first page no more. The first try still breaks off.
	server.queries = nil
	server.pages["page-2"] = []string{recordLineOf(second), recordLineOf(third)}
	server.answers = []int{503}
	h.sleeps = nil
	_, errOut, code = h.run("", args...)
	if code != 0 {
		t.Fatalf("%d %s", code, errOut)
	}
	want(t, errOut, "Continuing the export in "+directory+" after 1 run records.", auditDown+"; asking again in 2s")
	if len(server.queries) != 2 || server.queries[0] != "cursor=page-2&kind=job" || server.queries[1] != server.queries[0] {
		t.Errorf("queries: %v", server.queries)
	}
	records, sums, state, _ = readExport(t, directory)
	if strings.Count(records, "\n") != 3 || sums != jobID+"  "+sha256Of(first)+"\n"+otherJob+"  "+sha256Of(second)+"\n"+thirdJob+"  "+sha256Of(third)+"\n" {
		t.Errorf("records:\n%s\nsums:\n%s", records, sums)
	}
	if !state.Complete || state.Records != 3 {
		t.Errorf("cursor: %+v", state)
	}

	// A cut page within one run is read again from its start.
	again := t.TempDir()
	attempt := 0
	h.handle("GET /api/projects/"+projectID+"/run-records", func(w http.ResponseWriter, _ *http.Request) {
		attempt++
		w.Write([]byte(recordLineOf(first)))
		if attempt == 1 {
			w.(http.Flusher).Flush()
			panic(http.ErrAbortHandler)
		}
		w.Write([]byte(recordLineOf(second)))
	})
	if _, errOut, code := h.run("", "record", "-p", projectID, "--dir", again); code != 0 || attempt != 2 {
		t.Fatalf("%d %d %s", code, attempt, errOut)
	}
	if records, _, _, _ := readExport(t, again); strings.Count(records, "\n") != 2 {
		t.Errorf("a page read twice wrote twice:\n%s", records)
	}
}

func TestRecordExportRefusesWhatItCannotContinue(t *testing.T) {
	h := newHarness(t)
	h.login()
	server := newExportServer(h)
	server.pages[""] = []string{recordLineOf(recordOf("job", jobID))}
	server.next[""] = "page-2"
	server.pages["page-2"] = []string{"!abort"}
	directory := t.TempDir()
	h.run("", "record", "-p", projectID, "--since", "2026-11-01", "--dir", directory)
	if _, _, state, _ := readExport(t, directory); state.Records != 1 {
		t.Fatalf("cursor: %+v", state)
	}
	asked := len(server.queries)
	for _, args := range [][]string{
		{"record", "-p", projectID, "--kind", "session", "--dir", directory},
		{"record", "-p", "6b6b6b6b-4444-4000-8000-000000000006", "--dir", directory},
		{"record", "-p", projectID, "--since", "2026-10-01", "--dir", directory},
	} {
		_, errOut, code := h.run("", args...)
		if code != exit.Usage || !strings.Contains(errOut, "holds an export with") {
			t.Errorf("%v: %d %s", args, code, errOut)
		}
	}
	if len(server.queries) != asked {
		t.Error("a refused export asked the server")
	}
	// A records file shorter than the cursor says was changed by someone.
	os.WriteFile(filepath.Join(directory, recordsFile), nil, 0o644)
	if _, errOut, code := h.run("", "record", "-p", projectID, "--dir", directory); code != exit.Failed || !strings.Contains(errOut, "is shorter than") {
		t.Errorf("a shortened file: %d %s", code, errOut)
	}
	// A directory with other files is not an export.
	foreign := t.TempDir()
	os.WriteFile(filepath.Join(foreign, "notes.txt"), []byte("mine"), 0o644)
	if _, errOut, code := h.run("", "record", "-p", projectID, "--dir", foreign); code != exit.Usage || !strings.Contains(errOut, "holds files but no export") {
		t.Errorf("a foreign directory: %d %s", code, errOut)
	}
	if entries, _ := os.ReadDir(foreign); len(entries) != 1 {
		t.Errorf("srw wrote into a foreign directory: %v", entries)
	}

	// A record whose bytes do not match its digest ends the export without
	// keeping the page.
	tampered := t.TempDir()
	line := strings.Replace(recordLineOf(recordOf("job", jobID)), `"final":true`, `"final":false`, 1)
	server.pages[""] = []string{line}
	server.next[""] = ""
	if _, errOut, code := h.run("", "record", "-p", projectID, "--dir", tampered); code != exit.Failed || !strings.Contains(errOut, "does not match its digest") {
		t.Errorf("a tampered record: %d %s", code, errOut)
	}
	if records, _, state, _ := readExport(t, tampered); records != "" || state.Pages != 0 {
		t.Errorf("a tampered page was kept: %q %+v", records, state)
	}
	// So does a cursor the server no longer takes.
	server.answers = []int{400}
	fresh := t.TempDir()
	if _, errOut, code := h.run("", "record", "-p", projectID, "--kind", "session", "--dir", fresh); code != exit.Failed || !strings.Contains(errOut, "new directory") {
		t.Errorf("400: %d %s", code, errOut)
	}
	// An export that kept no page starts again with other arguments.
	server.pages[""] = []string{recordLineOf(recordOf("job", jobID))}
	if _, errOut, code := h.run("", "record", "-p", projectID, "--dir", fresh); code != 0 {
		t.Errorf("a new start: %d %s", code, errOut)
	}
	if _, _, state, _ := readExport(t, fresh); state.Kind != "job" || !state.Complete {
		t.Errorf("cursor: %+v", state)
	}
	// A server that names the page it just sent as the next one.
	server.next[""], server.next["page-2"] = "page-2", "page-2"
	server.pages["page-2"] = []string{recordLineOf(recordOf("job", otherJob))}
	if _, errOut, code := h.run("", "record", "-p", projectID, "--dir", t.TempDir()); code != exit.Failed || !strings.Contains(errOut, "a cursor to the same page") {
		t.Errorf("a loop: %d %s", code, errOut)
	}
}
