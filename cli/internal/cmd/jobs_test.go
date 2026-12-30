package cmd

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/superhuman-remote-worker/srw/cli/internal/exit"
)

const (
	jobID    = "0b5c2f6e-1111-4000-8000-000000000001"
	otherJob = "0b5c2f6e-2222-4000-8000-000000000002"
)

func jobRoute(suffix string) string { return "/api/jobs/" + jobID + suffix }

// progressOf answers the progress route with these statuses in turn; the
// last one repeats. A status may carry ":held" for a job held by a person.
// progressOf scripts the answers to the progress route, one per poll; the
// last one repeats. "status:held" is held by a person, "status:below" waits
// for a stopped job above it. "away:<how>" is a server that does not answer as
// itself (see awayAnswer).
func progressOf(h *harness, statuses ...string) *int {
	polls := 0
	h.handle("GET "+jobRoute("/progress"), func(w http.ResponseWriter, _ *http.Request) {
		status := statuses[min(polls, len(statuses)-1)]
		polls++
		if how, away := strings.CutPrefix(status, "away:"); away {
			awayAnswer(w, how)
			return
		}
		answer := map[string]any{"status": status, "state": "running", "reasons": []string{}, "held_by": nil}
		if name, found := strings.CutSuffix(status, ":held"); found {
			answer["status"], answer["held_by"] = name, "operator"
		}
		if name, found := strings.CutSuffix(status, ":below"); found {
			answer["status"], answer["held_by_job_id"] = name, "bbbbbbbb-0000-4000-8000-000000000002"
		}
		if status == "cancelled:blocked" {
			answer["status"], answer["completion_outcome_kind"] = "cancelled", "blocked_undelivered"
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(answer)
	})
	return &polls
}

// awayAnswer answers as the things in front of a restarting server do.
func awayAnswer(w http.ResponseWriter, how string) {
	switch how {
	case "404": // an ingress without a backend
		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(404)
		w.Write([]byte("404 page not found\n"))
	case "502":
		w.WriteHeader(502)
		w.Write([]byte("<html>Bad Gateway</html>"))
	case "page": // a web server that answers its app for any path
		w.Header().Set("Content-Type", "text/html")
		w.Write([]byte("<!doctype html><title>Cockpit</title>"))
	case "cloudflare": // Cloudflare's own error, in JSON because srw asks for JSON
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(522)
		w.Write([]byte(`{"title":"Error 522: Connection timed out","status":522,"detail":"Cloudflare timed out contacting the origin web server.","cloudflare_error":true,"retryable":true}`))
	case "503": // the API itself, not ready yet
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(503)
		w.Write([]byte(`{"detail":"Database unavailable"}`))
	case "drop": // the connection dies
		if connection, _, err := w.(http.Hijacker).Hijack(); err == nil {
			connection.Close()
		}
	}
}

// An upgrade of the server must not end a wait that a pipeline sits in.
func TestWaitAsksAgainWhileTheServerIsAway(t *testing.T) {
	for _, how := range []string{"404", "502", "cloudflare", "page", "503", "drop"} {
		t.Run(how, func(t *testing.T) {
			h := newHarness(t)
			h.login()
			// Four in a row: a GET is tried three times on a dropped
			// connection, so fewer would not fail a whole poll.
			away := "away:" + how
			progressOf(h, "processing", away, away, away, away, "processing", "completed")
			out, errOut, code := h.run("", "wait", jobID)
			if code != exit.OK || out != "job/"+jobID+" completed\n" {
				t.Fatalf("%d %q %s", code, out, errOut)
			}
			// Said once per outage, and once when it is over.
			if strings.Count(errOut, "The server stopped answering") != 1 || strings.Count(errOut, "The server answers again.") != 1 {
				t.Errorf("stderr:\n%s", errOut)
			}
			// The status did not change across the outage: not printed twice.
			if strings.Count(errOut, "job/"+jobID+" processing\n") != 1 {
				t.Errorf("stderr:\n%s", errOut)
			}
		})
	}
}

func TestWaitGivesUpOnAServerThatStaysAway(t *testing.T) {
	h := newHarness(t)
	h.login()
	progressOf(h, "processing", "away:404")
	out, errOut, code := h.run("", "wait", jobID)
	if code != exit.Unreachable || out != "" {
		t.Fatalf("%d %q %s", code, out, errOut)
	}
	want(t, errOut, "the server has not answered for 10m0s", "srw wait job/"+jobID)
	// It asked for the whole grace and not much longer.
	if waited := h.clock.Sub(now); waited < awayGrace || waited > awayGrace+time.Minute {
		t.Errorf("waited %s", waited)
	}
	// --timeout still ends the wait first, and says what it knows.
	h.clock = now
	progressOf(h, "processing", "away:502")
	_, errOut, code = h.run("", "wait", jobID, "--timeout", "1m")
	if code != exit.WaitTimeout {
		t.Fatalf("%d %s", code, errOut)
	}
	want(t, errOut, "the server stopped answering; the job was processing")
}

// Before the server has answered once, nothing says the address is right:
// the error comes at once. And an answer of the API itself is never an
// outage.
func TestWaitDoesNotAskAgainWithoutReason(t *testing.T) {
	h := newHarness(t)
	h.login()
	polls := progressOf(h, "away:404")
	_, errOut, code := h.run("", "wait", jobID)
	// "Not reached", not "not found": a proxy's 404 says nothing about the job.
	if code != exit.Unreachable || *polls != 1 {
		t.Fatalf("%d after %d polls: %s", code, *polls, errOut)
	}
	want(t, errOut, "is not answering", "from something in front of it")

	asked := h.record("GET "+jobRoute("/progress"), 404, map[string]string{"detail": "Job '" + jobID + "' not found"})
	if _, errOut, code := h.run("", "wait", jobID); code != exit.NotFound || len(*asked) != 1 {
		t.Errorf("the API's own 404: %d after %d polls: %s", code, len(*asked), errOut)
	}
}

func TestAJobIsNamedByItsIdOrTheStartOfIt(t *testing.T) {
	h := newHarness(t)
	h.login()
	progressOf(h, "completed")
	searches := h.record("GET /api/jobs", 200, map[string]any{"has_more": false, "jobs": []any{
		// The search also matches titles; only ids that start with the
		// prefix count.
		map[string]any{"id": "ffffffff-0000-4000-8000-000000000009", "title": "about 0b5c2f6e"},
		map[string]any{"id": jobID},
	}})
	for _, typed := range []string{jobID, "job/" + jobID, "JOBS/" + strings.ToUpper(jobID), "0b5c2f6e-1111", "job/0b5c2f6e-1111"} {
		if out, errOut, code := h.run("", "wait", typed); code != 0 || out != "job/"+jobID+" completed\n" {
			t.Errorf("%s: %d %q %q", typed, code, out, errOut)
		}
	}
	if query := (*searches)[0]["_query"].(string); !strings.Contains(query, "search=0b5c2f6e-1111") || !strings.Contains(query, "include_archived_projects=true") {
		t.Errorf("search: %s", query)
	}
	h.record("GET /api/jobs", 200, map[string]any{"has_more": false, "jobs": []any{map[string]any{"id": jobID}, map[string]any{"id": otherJob}}})
	if _, errOut, code := h.run("", "wait", "0b5c2f6e"); code != exit.Usage || !strings.Contains(errOut, otherJob) {
		t.Errorf("an ambiguous prefix: %d %s", code, errOut)
	}
	if _, _, code := h.run("", "wait", "aaaaaaaa"); code != exit.NotFound {
		t.Errorf("no such job: %d", code)
	}
	for _, typed := range []string{"0b5c", "not-an-id!", "expert/" + jobID} {
		if _, _, code := h.run("", "wait", typed); code != exit.Usage {
			t.Errorf("%q: %d", typed, code)
		}
	}
}

func TestWaitExitsByTheOutcome(t *testing.T) {
	cases := []struct {
		name     string
		statuses []string
		args     []string
		code     int
		last     string
	}{
		{"completed", []string{"created", "processing", "completed"}, nil, exit.OK, "completed"},
		{"failed", []string{"processing", "failed"}, nil, exit.WaitFailed, "failed"},
		{"cancelled, with its outcome", []string{"cancelled:blocked"}, nil, exit.WaitFailed, "cancelled (blocked_undelivered)"},
		{"stopped for review", []string{"processing", "pending_review"}, nil, exit.WaitNeedsPerson, "pending_review"},
		{"waiting for a reply", []string{"waiting_for_reply"}, nil, exit.WaitNeedsPerson, "waiting_for_reply"},
		{"paused by a person", []string{"processing", "paused:held"}, nil, exit.WaitNeedsPerson, "paused"},
		// A pause without a hold is the system's: the job is picked up again.
		{"paused by the system", []string{"paused", "paused", "processing", "completed"}, nil, exit.OK, "completed"},
		{"paused below a stopped job", []string{"paused:below", "processing", "completed"}, nil, exit.OK, "completed"},
		{"a status srw does not know", []string{"reticulating", "completed"}, nil, exit.OK, "completed"},
		{"--for reached", []string{"processing", "pending_review"}, []string{"--for", "status=pending_review"}, exit.OK, "pending_review"},
		{"--for one of two", []string{"paused"}, []string{"--for", "status=completed,paused"}, exit.OK, "paused"},
		{"--for out of reach", []string{"processing", "failed"}, []string{"--for", "status=pending_review"}, exit.WaitFailed, "failed"},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			h := newHarness(t)
			h.login()
			polls := progressOf(h, test.statuses...)
			out, errOut, code := h.run("", append([]string{"wait", jobID}, test.args...)...)
			if code != test.code {
				t.Fatalf("code %d, want %d: %s", code, test.code, errOut)
			}
			// The last state line goes to stdout, progress to stderr.
			if out != "job/"+jobID+" "+test.last+"\n" {
				t.Errorf("stdout: %q", out)
			}
			if *polls != len(test.statuses) {
				t.Errorf("polls: %d, want %d", *polls, len(test.statuses))
			}
			// The status that ends the wait is printed in one place.
			if strings.Contains(errOut, strings.TrimSpace(out)+"\n") {
				t.Errorf("the last status is on stderr too: %q", errOut)
			}
		})
	}
}

// Some holds are not lifted by a resume: the server refuses it.
func TestAHoldThatAResumeDoesNotLift(t *testing.T) {
	for held, why := range map[string]string{
		"completion_report_parked":         "an administrator has to release it",
		"worker_execution_outcome_unknown": "nobody knows whether its last command finished",
	} {
		t.Run(held, func(t *testing.T) {
			h := newHarness(t)
			h.login()
			h.record("GET "+jobRoute("/progress"), 200, map[string]any{"status": "paused", "held_by": held})
			_, errOut, code := h.run("", "wait", jobID)
			if code != exit.WaitNeedsPerson {
				t.Fatalf("code %d: %s", code, errOut)
			}
			h.record("GET /api/jobs/"+jobID, 200, map[string]any{"id": jobID, "title": "Summary"})
			for _, facet := range []string{"/todos", "/frozen", "/completion-report"} {
				h.record("GET "+jobRoute(facet), 200, map[string]any{})
			}
			described, _, _ := h.run("", "describe", "job", jobID)
			want(t, described, held)
			for _, text := range []string{errOut, described} {
				want(t, text, why)
				if strings.Contains(text, "srw resume") {
					t.Errorf("names a command that is refused:\n%s", text)
				}
			}
		})
	}
}

func TestWaitBacksOffAndTimesOut(t *testing.T) {
	h := newHarness(t)
	h.login()
	progressOf(h, "processing")
	_, errOut, code := h.run("", "wait", jobID, "--timeout", "1m")
	if code != exit.WaitTimeout || !strings.Contains(errOut, "keeps running") {
		t.Fatalf("%d %s", code, errOut)
	}
	// From 2 s, growing, never above 15 s.
	if h.sleeps[0] != 2*time.Second || h.sleeps[1] != 3*time.Second || h.sleeps[len(h.sleeps)-1] != 15*time.Second {
		t.Errorf("pauses: %v", h.sleeps)
	}
	h.sleeps, h.clock = nil, now
	h.run("", "wait", jobID, "--timeout", "20s", "--interval", "5s")
	if len(h.sleeps) != 4 || h.sleeps[3] != 5*time.Second {
		t.Errorf("a fixed interval: %v", h.sleeps)
	}
	if _, _, code := h.run("", "wait", jobID, "--for", "pending_review"); code != exit.Usage {
		t.Errorf("--for without status=: %d", code)
	}
}

func TestRunSendsWhatWasAskedAndNothingElse(t *testing.T) {
	h := newHarness(t)
	h.login()
	listsOf(h)
	created := h.record("POST /api/jobs", 200, map[string]any{"id": jobID, "status": "created", "execution_lane": "pinned", "project_id": nil})

	out, errOut, code := h.run("", "run", "Summarise the open issues")
	if code != 0 || out != "job/"+jobID+" created\n" {
		t.Fatalf("%d %q %s", code, out, errOut)
	}
	// Only the task, the connector default the Cockpit's form uses, and the
	// key that makes the request safe to repeat.
	sent := (*created)[0]
	delete(sent, "_query")
	if len(sent) != 3 || sent["idempotency_key"] == nil || sent["description"] != "Summarise the open issues" || sent["use_datasource_defaults"] != true {
		t.Errorf("a bare run: %v", sent)
	}

	h.run("", "run", "Task", "--expert", "scholar", "-p", "website", "--model", "gpt-x", "--autonomy", "full",
		"--phases", "--network", "no-internet", "--lane", "stateless", "--priority", "8", "--connector", "c1", "--connector", "c2")
	sent = (*created)[1]
	override := sent["config_override"].(map[string]any)
	if sent["expert"] != "scholar" || sent["project_id"] != "bbbbbbbb-0000-4000-8000-000000000001" || sent["phases"] != true ||
		sent["network_tier"] != "no-internet" ||
		sent["execution_lane"] != "stateless" || sent["priority"] != float64(8) || override["autonomy"] != "full" ||
		override["llm"].(map[string]any)["model"] != "gpt-x" || len(sent["datasource_ids"].([]any)) != 2 || sent["use_datasource_defaults"] != nil {
		t.Errorf("every flag: %v", sent)
	}
	// phases and the network go into their own fields, never into
	// config_override.
	for _, key := range []string{"phases", "network_tier", "network"} {
		if _, inOverride := override[key]; inOverride {
			t.Errorf("%s in config_override: %v", key, override)
		}
	}
	h.run("", "run", "Task", "--phases=false", "--no-connectors")
	sent = (*created)[2]
	if sent["phases"] != false || len(sent["datasource_ids"].([]any)) != 0 {
		t.Errorf("--phases=false and --no-connectors: %v", sent)
	}
	// Without --network the default applies: nothing is sent.
	if _, sentNetwork := sent["network_tier"]; sentNetwork {
		t.Errorf("a network without --network: %v", sent)
	}

	// The task from a file and from standard input.
	file := manifestFileIn(t, "task.md", "\n  From a file\nsecond line\n")
	h.run("", "run", "-f", file)
	h.run("From standard input\n", "run")
	if (*created)[3]["description"] != "From a file\nsecond line" || (*created)[4]["description"] != "From standard input" {
		t.Errorf("task sources: %v %v", (*created)[3]["description"], (*created)[4]["description"])
	}
	if out, _, _ := h.run("", "run", "Task", "-o", "name"); out != "job/"+jobID+"\n" {
		t.Errorf("-o name: %q", out)
	}
	// The server may assign another lane than the one asked for.
	if _, errOut, _ := h.run("", "run", "Task", "--lane", "stateless"); !strings.Contains(errOut, "runs on the pinned lane") {
		t.Errorf("the lane note: %q", errOut)
	}
	before := len(*created)
	for name, args := range map[string][]string{
		"an unknown autonomy":         {"run", "Task", "--autonomy", "careful"},
		"an unknown lane":             {"run", "Task", "--lane", "fast"},
		"a priority out of range":     {"run", "Task", "--priority", "11"},
		"both connector flags":        {"run", "Task", "--connector", "c1", "--no-connectors"},
		"a timeout without --wait":    {"run", "Task", "--timeout", "1m"},
		"a task twice":                {"run", "Task", "-f", file},
		"two arguments":               {"run", "Two", "words"},
		"an empty task":               {"run", "   "},
		"the task and token on stdin": {"run", "-f", "-", "--token-stdin"},
	} {
		if _, _, code := h.run("", args...); code != exit.Usage {
			t.Errorf("%s: %d", name, code)
		}
	}
	h.terminal = true
	if _, _, code := h.run("", "run"); code != exit.Usage || len(*created) != before {
		t.Errorf("no task on a terminal: %d", code)
	}
}

func TestRunShowsTheServersNetworkRefusalAsItIs(t *testing.T) {
	h := newHarness(t)
	h.login()
	refusal := "This job may run on `no-internet` or `internet-only`: the project's default is `internet-only`, " +
		"and only an administrator can choose a wider network."
	created := h.record("POST /api/jobs", 422, map[string]any{"detail": refusal})
	out, errOut, code := h.run("", "run", "Task", "--network", "home-allowed")
	if code != exit.Failed || out != "" || !strings.Contains(errOut, refusal) {
		t.Errorf("%d %q %q", code, out, errOut)
	}
	// srw keeps no list of networks: a name it does not know goes to the
	// server, whose validation names the field and the allowed values.
	h.record("POST /api/jobs", 422, map[string]any{"detail": []any{map[string]any{
		"type": "literal_error", "loc": []any{"body", "network_tier"},
		"msg": "Input should be 'no-internet', 'internet-only' or 'home-allowed'", "input": "offline"}}})
	_, errOut, code = h.run("", "run", "Task", "--network", "offline")
	if code != exit.Failed || !strings.Contains(errOut, "network_tier") ||
		!strings.Contains(errOut, "Input should be 'no-internet', 'internet-only' or 'home-allowed'") {
		t.Errorf("an unknown network: %d %q", code, errOut)
	}
	if len(*created) != 1 || (*created)[0]["network_tier"] != "home-allowed" {
		t.Errorf("sent: %v", *created)
	}
}

func TestRunNamesAStoredExpertByTheNameItWasAppliedUnder(t *testing.T) {
	h := newHarness(t)
	h.login()
	// The server lists an expert stored from a manifest as "<name>-<uid>".
	experts := h.record("GET /api/experts", 200, []any{
		map[string]any{"id": "scholar", "name": "scholar", "display_name": "Scholar", "manifest_uid": "17f941d4-6fd9-437f-a44d-c1211c060af1"},
		map[string]any{"id": "c282e3f4-0000-4000-8000-000000000001", "name": "reviewer-fc05181c152241e0b3e6749fd1a92d40", "display_name": "Code reviewer", "manifest_uid": "fc05181c-1522-41e0-b3e6-749fd1a92d40"},
	})
	created := h.record("POST /api/jobs", 200, map[string]any{"id": jobID})
	for typed, sent := range map[string]string{
		"reviewer":      "c282e3f4-0000-4000-8000-000000000001",
		"Code reviewer": "c282e3f4-0000-4000-8000-000000000001",
		"scholar":       "scholar",
		// Unknown here: sent as typed, the server decides.
		"brand-new": "brand-new",
	} {
		h.run("", "run", "Task", "--expert", typed)
		if got := (*created)[len(*created)-1]["expert"]; got != sent {
			t.Errorf("--expert %s sent %v, want %s", typed, got, sent)
		}
	}
	// An id needs no lookup, for the expert or for the project.
	before := len(*experts)
	h.run("", "run", "Task", "--expert", "c282e3f4-0000-4000-8000-000000000001", "-p", "BBBBBBBB-0000-4000-8000-000000000001")
	sent := (*created)[len(*created)-1]
	if len(*experts) != before || sent["project_id"] != "bbbbbbbb-0000-4000-8000-000000000001" {
		t.Errorf("ids were looked up: %v", sent)
	}
	// The table shows the name a person can type, and the lookup takes it.
	out, _, _ := h.run("", "get", "experts", "--no-headers")
	if !strings.Contains(out, "reviewer ") || strings.Contains(out, "fc05181c152241e0") {
		t.Errorf("table:\n%s", out)
	}
	if out, _, _ := h.run("", "get", "expert", "reviewer", "-o", "name"); out != "expert/c282e3f4-0000-4000-8000-000000000001\n" {
		t.Errorf("by its applied name: %q", out)
	}
	h.record("GET /api/resources/fc05181c-1522-41e0-b3e6-749fd1a92d40", 200, storedView("fc05181c-1522-41e0-b3e6-749fd1a92d40", "Expert", "reviewer", false, nil))
	h.record("POST /api/manifests/export", 200, map[string]any{"source": "kind: Expert\n"})
	if out, _, code := h.run("", "export", "expert", "reviewer"); code != 0 || out != "kind: Expert\n" {
		t.Errorf("export by its applied name: %d %q", code, out)
	}
}

func TestRunWaitExitsByTheOutcomeAndPrintsTheIdFirst(t *testing.T) {
	h := newHarness(t)
	h.login()
	h.record("POST /api/jobs", 200, map[string]any{"id": jobID, "status": "created"})
	progressOf(h, "created", "processing", "pending_review")
	out, errOut, code := h.run("", "run", "Task", "--wait")
	if code != exit.WaitNeedsPerson {
		t.Fatalf("%d %s", code, errOut)
	}
	if out != "job/"+jobID+" created\njob/"+jobID+" pending_review\n" {
		t.Errorf("stdout: %q", out)
	}
	want(t, errOut, "srw approve job/"+jobID)

	// The start was answered, so the server is known: an outage that begins
	// before the first poll is ridden out too.
	progressOf(h, "away:404", "away:404", "completed")
	if out, errOut, code := h.run("", "run", "Task", "--wait"); code != exit.OK || !strings.HasSuffix(out, "job/"+jobID+" completed\n") {
		t.Errorf("%d %q %s", code, out, errOut)
	}
}

// lostCreations answers POST /api/jobs, but only from the request after the
// first `lost` ones on; those are received and their answers are lost. The
// returned function gives the bodies received so far; it takes a lock because
// a lost answer is nothing the test waits for.
func lostCreations(h *harness, lost int) func() []map[string]any {
	return lostAnswers(h, "POST /api/jobs", jobID, lost)
}

func lostAnswers(h *harness, route, id string, lost int) func() []map[string]any {
	var mu sync.Mutex
	var sent []map[string]any
	h.handle(route, func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		sent = append(sent, body)
		count := len(sent)
		mu.Unlock()
		if count <= lost {
			if connection, _, err := w.(http.Hijacker).Hijack(); err == nil {
				connection.Close()
			}
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"id": id})
	})
	return func() []map[string]any {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(sent)
	}
}

func TestRunSendsANewKeyEachTime(t *testing.T) {
	h := newHarness(t)
	h.login()
	created := h.record("POST /api/jobs", 200, map[string]any{"id": jobID})
	h.run("", "run", "Task")
	h.run("", "run", "Task")
	h.run("", "run", "Task", "--idempotency-key", "pipeline-7")
	first, second := (*created)[0]["idempotency_key"], (*created)[1]["idempotency_key"]
	if first == "" || first == nil || first == second || (*created)[2]["idempotency_key"] != "pipeline-7" {
		t.Errorf("keys: %v %v %v", first, second, (*created)[2]["idempotency_key"])
	}
	for name, key := range map[string]string{"empty": "", "long": strings.Repeat("k", 129)} {
		if _, errOut, code := h.run("", "run", "Task", "--idempotency-key", key); code != exit.Usage || !strings.Contains(errOut, "1 to 128") {
			t.Errorf("%s key: %d %s", name, code, errOut)
		}
	}
	if len(*created) != 3 {
		t.Errorf("a refused key was sent: %v", *created)
	}
}

func TestRunAsksAgainWithTheSameKeyWhenTheAnswerIsLost(t *testing.T) {
	h := newHarness(t)
	h.login()
	h.record("GET /api/version", 200, map[string]any{"release_version": "9.9.9", "job_idempotency_key": true})
	sent := lostCreations(h, 2)
	out, errOut, code := h.run("", "run", "Task")
	if code != exit.OK || out != "job/"+jobID+" created\n" {
		t.Fatalf("%d %q %s", code, out, errOut)
	}
	want(t, errOut, "The answer did not arrive", "Asking again for the job")
	if len(sent()) != 3 {
		t.Fatalf("sent %d times", len(sent()))
	}
	for _, body := range sent() {
		if body["idempotency_key"] != sent()[0]["idempotency_key"] || body["description"] != "Task" {
			t.Errorf("another request was sent: %v", body)
		}
	}
}

func TestRunGivesUpWithTheKeyThatGetsTheJob(t *testing.T) {
	h := newHarness(t)
	h.login()
	h.record("GET /api/version", 200, map[string]any{"release_version": "9.9.9", "job_idempotency_key": true})
	sent := lostCreations(h, 99)
	_, errOut, code := h.run("", "run", "Task")
	if code != exit.Unknown || len(sent()) != 5 {
		t.Fatalf("%d after %d tries: %s", code, len(sent()), errOut)
	}
	want(t, errOut, "--idempotency-key "+sent()[0]["idempotency_key"].(string), "srw get jobs")
}

// An older server ignores the key: sending the request again would start a
// second job.
func TestALostAnswerOfAnOlderServerIsOutcomeUnknown(t *testing.T) {
	for name, version := range map[string]any{
		"no version route": nil,
		"no such feature":  map[string]any{"release_version": "0.6.1"},
	} {
		h := newHarness(t)
		h.login()
		if version != nil {
			h.record("GET /api/version", 200, version)
		} else {
			h.record("GET /api/version", 404, map[string]any{"detail": "Not Found"})
		}
		sent := lostCreations(h, 1)
		_, errOut, code := h.run("", "run", "Task")
		if code != exit.Unknown || !strings.Contains(errOut, "srw get jobs") || len(sent()) != 1 {
			t.Errorf("%s: %d after %d requests: %s", name, code, len(sent()), errOut)
		}
	}
}

// While the server restarts, something in front of it answers a 404 or a
// page. That does not say the server is an older one.
func TestRunWaitsForARestartingServerBeforeItAsksAgain(t *testing.T) {
	h := newHarness(t)
	h.login()
	asked := 0
	h.handle("GET /api/version", func(w http.ResponseWriter, _ *http.Request) {
		if asked++; asked == 1 {
			http.Error(w, "404 page not found", 404)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"release_version": "9.9.9", "job_idempotency_key": true}`))
	})
	sent := lostCreations(h, 1)
	out, errOut, code := h.run("", "run", "Task")
	if code != exit.OK || out != "job/"+jobID+" created\n" || asked != 2 || len(sent()) != 2 {
		t.Errorf("%d %q after %d requests: %s", code, out, len(sent()), errOut)
	}
}

func TestLifecycleVerbsPrintTheServersWord(t *testing.T) {
	h := newHarness(t)
	h.login()
	cancel := h.record("PUT "+jobRoute("/cancel"), 200, map[string]any{"status": "cancelled"})
	pause := h.record("PUT "+jobRoute("/pause"), 200, map[string]any{"status": "paused", "job_id": jobID})
	resume := h.record("POST "+jobRoute("/resume"), 200, map[string]any{"status": "queued", "message": "Job queued for an agent"})
	approve := h.record("POST "+jobRoute("/approve"), 200, map[string]any{"status": "approved_continue"})

	if out, _, code := h.run("", "cancel", "job/"+jobID); code != 0 || out != "job/"+jobID+" cancelled\n" || len(*cancel) != 1 {
		t.Errorf("cancel: %d %q", code, out)
	}
	if out, _, _ := h.run("", "pause", jobID); out != "job/"+jobID+" paused\n" || len(*pause) != 1 {
		t.Errorf("pause: %q", out)
	}
	if out, _, _ := h.run("", "resume", jobID, "--feedback", "Use the second source"); out != "job/"+jobID+" queued: Job queued for an agent\n" || (*resume)[0]["feedback"] != "Use the second source" {
		t.Errorf("resume: %q %v", out, *resume)
	}
	if out, _, _ := h.run("", "approve", jobID, "--notes", "Looks right", "-o", "json"); !strings.Contains(out, "approved_continue") || (*approve)[0]["notes"] != "Looks right" {
		t.Errorf("approve: %q %v", out, *approve)
	}
	h.record("PUT "+jobRoute("/pause"), 409, map[string]any{"detail": "Only a processing job can be paused"})
	if _, errOut, code := h.run("", "pause", jobID); code != exit.Conflict || !strings.Contains(errOut, "Only a processing job can be paused") {
		t.Errorf("a refused pause: %d %s", code, errOut)
	}
}

// The server marks a job cancelled and then releases its workspace. When the
// release is not done in time it answers 503 for a cancel that did happen.
func TestCancelReportsWhatHappenedToTheJob(t *testing.T) {
	h := newHarness(t)
	h.login()
	h.record("PUT "+jobRoute("/cancel"), 503, map[string]any{"detail": "Workspace authority retirement is incomplete"})
	polls := progressOf(h, "cancelled")
	out, errOut, code := h.run("", "cancel", jobID)
	if code != exit.OK || out != "job/"+jobID+" cancelled\n" {
		t.Fatalf("%d %q %s", code, out, errOut)
	}
	want(t, errOut, "Workspace authority retirement is incomplete", "but the job is cancelled")
	if out, _, code := h.run("", "cancel", jobID, "-o", "json"); code != exit.OK || !strings.Contains(out, `"status": "cancelled"`) {
		t.Errorf("json: %d %q", code, out)
	}

	// Not cancelled: the server's error stands, with what to do next.
	progressOf(h, "processing")
	_, errOut, code = h.run("", "cancel", jobID)
	if code != exit.Failed {
		t.Fatalf("%d %s", code, errOut)
	}
	want(t, errOut, "Workspace authority retirement is incomplete", "srw get job/"+jobID, "srw cancel")

	// A refusal of the API is not looked into: the job was not touched.
	*polls = 0
	polls = progressOf(h, "completed")
	h.record("PUT "+jobRoute("/cancel"), 409, map[string]any{"detail": "Job is already completed"})
	if _, errOut, code := h.run("", "cancel", jobID); code != exit.Conflict || *polls != 0 {
		t.Errorf("a refused cancel: %d after %d polls: %s", code, *polls, errOut)
	}

	// The other verbs never report success for an error.
	h.record("PUT "+jobRoute("/pause"), 503, map[string]any{"detail": "Workspace authority retirement is incomplete"})
	progressOf(h, "paused")
	if _, _, code := h.run("", "pause", jobID); code != exit.Failed {
		t.Errorf("pause after a 503: %d", code)
	}
}

func TestDeleteJobNeedsAnEndedJobAndAYes(t *testing.T) {
	h := newHarness(t)
	h.login()
	deleted := h.record("DELETE /api/jobs/"+jobID, 200, map[string]any{"status": "deleted"})
	progressOf(h, "processing")
	if _, errOut, code := h.run("", "delete", "job", jobID, "--yes"); code != exit.Conflict || !strings.Contains(errOut, "srw cancel job/"+jobID) || len(*deleted) != 0 {
		t.Errorf("a running job: %d %s", code, errOut)
	}
	progressOf(h, "failed")
	if _, _, code := h.run("", "delete", "job/"+jobID); code != exit.Usage || len(*deleted) != 0 {
		t.Errorf("without --yes: %d", code)
	}
	if out, _, code := h.run("", "delete", "job", jobID, "--yes"); code != 0 || !strings.Contains(out, "deleted") || len(*deleted) != 1 {
		t.Errorf("--yes: %d %s", code, out)
	}
	if _, _, code := h.run("", "delete", "job", jobID, "--expected-version", "2"); code != exit.Usage {
		t.Errorf("a version for a job: %d", code)
	}
}

// A job that has just ended is often still being released. The server then
// answers 503 and has deleted nothing, so asking again is safe.
func TestDeleteJobAsksAgainWhileTheWorkspaceIsReleased(t *testing.T) {
	h := newHarness(t)
	h.login()
	progressOf(h, "completed")
	releasing := func(w http.ResponseWriter) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(503)
		w.Write([]byte(`{"detail":"Workspace authority retirement is incomplete"}`))
	}
	asked := 0
	h.handle("DELETE /api/jobs/"+jobID, func(w http.ResponseWriter, _ *http.Request) {
		asked++
		if asked < 3 {
			releasing(w)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"status":"deleted"}`))
	})
	out, errOut, code := h.run("", "delete", "job", jobID, "--yes")
	if code != exit.OK || !strings.Contains(out, "deleted") || asked != 3 {
		t.Fatalf("%d after %d requests: %q %s", code, asked, out, errOut)
	}
	if strings.Count(errOut, "still releasing the job's workspace") != 1 {
		t.Errorf("said once:\n%s", errOut)
	}

	// It gives up after the time a delete may take, with what to do.
	h.clock, asked = now, 0
	h.handle("DELETE /api/jobs/"+jobID, func(w http.ResponseWriter, _ *http.Request) { asked++; releasing(w) })
	_, errOut, code = h.run("", "delete", "job", jobID, "--yes")
	if code != exit.Failed || asked < 10 || h.clock.Sub(now) > 4*time.Minute {
		t.Fatalf("%d after %d requests and %s: %s", code, asked, h.clock.Sub(now), errOut)
	}
	want(t, errOut, "Workspace authority retirement is incomplete", "srw get job/"+jobID, "srw delete job/"+jobID)

	// The stateless lane answers a 500 of its own in the same window.
	h.clock, asked = now, 0
	h.handle("DELETE /api/jobs/"+jobID, func(w http.ResponseWriter, _ *http.Request) {
		asked++
		w.Header().Set("Content-Type", "application/json")
		if asked < 3 {
			w.WriteHeader(500)
			w.Write([]byte(`{"detail":"strict checkpoint prune blocked by workspace recovery authority"}`))
			return
		}
		w.Write([]byte(`{"status":"deleted"}`))
	})
	if _, errOut, code := h.run("", "delete", "job", jobID, "--yes"); code != exit.OK || asked != 3 {
		t.Errorf("the stateless lane's 500 while the workspace is released: %d after %d requests: %s", code, asked, errOut)
	}
	// Any other 500 is a failure, sent once.
	asked = 0
	h.handle("DELETE /api/jobs/"+jobID, func(w http.ResponseWriter, _ *http.Request) {
		asked++
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(500)
		w.Write([]byte(`{"detail":"Internal server error"}`))
	})
	if _, _, code := h.run("", "delete", "job", jobID, "--yes"); code != exit.Failed || asked != 1 {
		t.Errorf("another 500: %d after %d requests", code, asked)
	}

	// A gateway's 502 is not the API releasing the workspace, and the delete
	// may have reached the API before the gateway gave up: the outcome is
	// unknown, so srw looks at the job and, while it is there, asks again
	// (TestDeleteJobSendsAgainWhenTheAnswerIsLost).
	h.clock, asked = now, 0
	h.handle("DELETE /api/jobs/"+jobID, func(w http.ResponseWriter, _ *http.Request) { asked++; awayAnswer(w, "502") })
	if _, _, code := h.run("", "delete", "job", jobID, "--yes"); code != exit.Unknown || asked < 2 {
		t.Errorf("a gateway status: %d after %d requests", code, asked)
	}
}

// A delete holds its request while the job's workspace is released, on dev
// for up to 83 seconds; Cloudflare ends a request at 100. The server goes on
// without its caller and may still end in a 503 that deleted nothing. So
// after a lost answer srw looks at the job and sends the delete again while
// the job is there.
func TestDeleteJobSendsAgainWhenTheAnswerIsLost(t *testing.T) {
	h := newHarness(t)
	h.login()
	// The job is there for the first `there` reads, then gone.
	jobThere := func(there int) *int {
		polls := 0
		h.handle("GET "+jobRoute("/progress"), func(w http.ResponseWriter, _ *http.Request) {
			polls++
			w.Header().Set("Content-Type", "application/json")
			if polls > there {
				w.WriteHeader(404)
				w.Write([]byte(`{"detail":"Job not found"}`))
				return
			}
			w.Write([]byte(`{"status":"completed","state":"ended","reasons":[],"held_by":null}`))
		})
		return &polls
	}
	cutOff := func(w http.ResponseWriter) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(524)
		w.Write([]byte(`{"title":"Error 524: A timeout occurred","status":524,"detail":"The origin web server did not respond in time.","cloudflare_error":true,"retryable":true}`))
	}
	answer := func(w http.ResponseWriter, status int, body string) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		w.Write([]byte(body))
	}
	// A dropped connection lets the next request in before its handler
	// returns, so the count is kept under a lock.
	var mu sync.Mutex
	count := 0
	deletes := func(answers ...func(http.ResponseWriter)) {
		mu.Lock()
		count = 0
		mu.Unlock()
		h.handle("DELETE /api/jobs/"+jobID, func(w http.ResponseWriter, _ *http.Request) {
			mu.Lock()
			next := answers[min(count, len(answers)-1)]
			count++
			mu.Unlock()
			next(w)
		})
	}
	sent := func() int { mu.Lock(); defer mu.Unlock(); return count }
	deleted := func(w http.ResponseWriter) { answer(w, 200, `{"status":"deleted"}`) }
	releasing := func(w http.ResponseWriter) {
		answer(w, 503, `{"detail":"Workspace authority retirement is incomplete"}`)
	}
	notFound := func(w http.ResponseWriter) { answer(w, 404, `{"detail":"Job 'x' not found"}`) }

	// Cut off, and the job is gone when srw looks: the delete went through.
	jobThere(1) // the read before the delete
	deletes(cutOff)
	out, errOut, code := h.run("", "delete", "job", jobID, "--yes")
	if code != exit.OK || !strings.Contains(out, "deleted") || sent() != 1 {
		t.Fatalf("gone after the cut: %d after %d deletes: %q %s", code, sent(), out, errOut)
	}
	want(t, errOut, "did not arrive", "524", "the delete went through")

	// Cut off, the job is still there, and the server's delete had ended in
	// a 503 (dev, 2026-11-21): sent again, through the 503, until it is deleted.
	jobThere(1 << 30)
	deletes(cutOff, releasing, deleted)
	out, errOut, code = h.run("", "delete", "job", jobID, "--yes")
	if code != exit.OK || !strings.Contains(out, "deleted") || sent() != 3 {
		t.Fatalf("still there after the cut: %d after %d deletes: %q %s", code, sent(), out, errOut)
	}
	if strings.Count(errOut, "did not arrive") != 1 {
		t.Errorf("said once:\n%s", errOut)
	}

	// The connection ends; the job is still there when srw looks, and the
	// repeat finds it gone: the first delete went through after all.
	jobThere(1 << 30)
	deletes(func(w http.ResponseWriter) { awayAnswer(w, "drop") }, notFound)
	out, errOut, code = h.run("", "delete", "job", jobID, "--yes")
	if code != exit.OK || !strings.Contains(out, "deleted") || sent() != 2 {
		t.Fatalf("a 404 after a lost answer: %d after %d deletes: %q %s", code, sent(), out, errOut)
	}
	want(t, errOut, "the delete went through")

	// A 404 without a lost answer before it is the API's own answer.
	jobThere(1 << 30)
	deletes(notFound)
	if _, _, code := h.run("", "delete", "job", jobID, "--yes"); code != exit.NotFound || sent() != 1 {
		t.Errorf("a plain 404: %d after %d deletes", code, sent())
	}

	// Never an answer, and the job stays: the outcome stays unknown after
	// the time a delete may take.
	h.clock = now
	jobThere(1 << 30)
	deletes(cutOff)
	_, errOut, code = h.run("", "delete", "job", jobID, "--yes")
	if code != exit.Unknown || sent() < 10 || h.clock.Sub(now) > 4*time.Minute {
		t.Fatalf("%d after %d deletes and %s: %s", code, sent(), h.clock.Sub(now), errOut)
	}
	want(t, errOut, "did not see the job go", "srw get job/"+jobID, "srw delete job/"+jobID)
}

func TestApproveAsksAgainWhileTheServerFinishesTheStop(t *testing.T) {
	h := newHarness(t)
	h.login()
	progressOf(h, "pending_review")
	refuse := func(w http.ResponseWriter, detail string) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(409)
		json.NewEncoder(w).Encode(map[string]string{"detail": detail})
	}
	asked := 0
	h.handle("POST "+jobRoute("/approve"), func(w http.ResponseWriter, _ *http.Request) {
		asked++
		switch asked {
		case 1:
			refuse(w, "completion finalizing")
		case 2:
			refuse(w, "job changed while control was being committed")
		default:
			w.Header().Set("Content-Type", "application/json")
			w.Write([]byte(`{"status":"approved"}`))
		}
	})
	out, errOut, code := h.run("", "approve", jobID)
	if code != exit.OK || !strings.Contains(out, "approved") || asked != 3 {
		t.Fatalf("%d after %d requests: %q %s", code, asked, out, errOut)
	}
	if strings.Count(errOut, "has not finished stopping the job for review") != 1 {
		t.Errorf("said once:\n%s", errOut)
	}
	want(t, errOut, "completion finalizing")

	// It gives up after its grace, with the server's own answer.
	h.clock, asked = now, 0
	h.handle("POST "+jobRoute("/approve"), func(w http.ResponseWriter, _ *http.Request) {
		asked++
		refuse(w, "pinned approval agent changed")
	})
	_, errOut, code = h.run("", "approve", jobID)
	if code != exit.Conflict || asked < 5 || h.clock.Sub(now) > time.Minute {
		t.Fatalf("%d after %d requests and %s: %s", code, asked, h.clock.Sub(now), errOut)
	}
	want(t, errOut, "pinned approval agent changed")

	// A job that no longer waits for review: the conflict is a real one. Once.
	asked = 0
	progressOf(h, "completed")
	if _, _, code := h.run("", "approve", jobID); code != exit.Conflict || asked != 1 {
		t.Errorf("a job that is not in review: %d after %d requests", code, asked)
	}

	// Another refusal is never repeated.
	asked = 0
	progressOf(h, "pending_review")
	h.handle("POST "+jobRoute("/approve"), func(w http.ResponseWriter, _ *http.Request) {
		asked++
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(403)
		w.Write([]byte(`{"detail":"Insufficient token scope: requires jobs:write"}`))
	})
	if _, _, code := h.run("", "approve", jobID); code != exit.Auth || asked != 1 {
		t.Errorf("a refusal for another reason: %d after %d requests", code, asked)
	}

	// A parked completion report waits for an administrator: once, with the
	// server's message.
	asked = 0
	h.handle("POST "+jobRoute("/approve"), func(w http.ResponseWriter, _ *http.Request) {
		asked++
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(409)
		json.NewEncoder(w).Encode(map[string]any{"detail": map[string]string{
			"code":       "completion_parked",
			"message":    "This job's last completion report could not be processed and is parked (command 03dc2497).",
			"command_id": "03dc2497-cad4-4481-8af0-d94fccf04ec2",
		}})
	})
	_, errOut, code = h.run("", "approve", jobID)
	if code != exit.Conflict || asked != 1 {
		t.Errorf("a parked completion: %d after %d requests", code, asked)
	}
	want(t, errOut, "is parked (command 03dc2497)")
	if strings.Contains(errOut, "has not finished stopping the job") {
		t.Errorf("a parked completion is not a stop in progress:\n%s", errOut)
	}
}

func TestResumeWithFeedbackAsksAgainWhileTheServerFinishesTheStop(t *testing.T) {
	h := newHarness(t)
	h.login()
	progressOf(h, "pending_review")
	asked := 0
	var bodies []string
	h.handle("POST "+jobRoute("/resume"), func(w http.ResponseWriter, r *http.Request) {
		asked++
		body, _ := io.ReadAll(r.Body)
		bodies = append(bodies, string(body))
		w.Header().Set("Content-Type", "application/json")
		if asked == 1 {
			w.WriteHeader(409)
			w.Write([]byte(`{"detail":"completion finalizing"}`))
			return
		}
		w.Write([]byte(`{"status":"processing"}`))
	})
	out, errOut, code := h.run("", "resume", jobID, "--feedback", "Also add a full stop.")
	if code != exit.OK || asked != 2 || !strings.Contains(out, "processing") {
		t.Fatalf("%d after %d requests: %q %s", code, asked, out, errOut)
	}
	if bodies[0] != bodies[1] || !strings.Contains(bodies[1], "Also add a full stop.") {
		t.Errorf("the same request is sent again: %q", bodies)
	}
	want(t, errOut, "has not finished stopping the job for review", "completion finalizing")

	// A paused job that refuses a resume: the conflict is a real one. Once.
	asked = 0
	progressOf(h, "paused")
	h.handle("POST "+jobRoute("/resume"), func(w http.ResponseWriter, _ *http.Request) {
		asked++
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(409)
		w.Write([]byte(`{"detail":"Job is already resuming"}`))
	})
	if _, _, code := h.run("", "resume", jobID); code != exit.Conflict || asked != 1 {
		t.Errorf("a paused job: %d after %d requests", code, asked)
	}
}

// A job in review is not resumed by accident: the refusal is shown at once.
func TestResumeWithoutFeedbackAtAReviewSaysWhatIsMissing(t *testing.T) {
	h := newHarness(t)
	h.login()
	progressOf(h, "pending_review")
	asked := 0
	h.handle("POST "+jobRoute("/resume"), func(w http.ResponseWriter, _ *http.Request) {
		asked++
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(422)
		w.Write([]byte(`{"detail":{"code":"feedback_required","message":"This job stopped for a review. Send feedback with the resume."}}`))
	})
	_, errOut, code := h.run("", "resume", jobID)
	if code == exit.OK || asked != 1 {
		t.Fatalf("%d after %d requests", code, asked)
	}
	want(t, errOut, "This job stopped for a review. Send feedback with the resume.")
}

func jobRow(id, status, title string, root bool) map[string]any {
	return map[string]any{
		"id": id, "status": status, "title": title, "description": "The task\nwith more", "expert_display_name": "Scholar",
		"project_name": "website", "created_at": "2026-11-17T09:00:00Z", "is_display_root": root,
	}
}

func TestGetJobs(t *testing.T) {
	h := newHarness(t)
	h.login()
	listsOf(h)
	var queries []string
	h.handle("GET /api/jobs", func(w http.ResponseWriter, r *http.Request) {
		queries = append(queries, r.URL.RawQuery)
		w.Header().Set("Content-Type", "application/json")
		if offset := r.URL.Query().Get("offset"); offset == "0" || offset == "" {
			json.NewEncoder(w).Encode(map[string]any{"has_more": true, "jobs": []any{
				jobRow(jobID, "completed", "", true), jobRow(otherJob, "failed", "A child", false)}})
			return
		}
		json.NewEncoder(w).Encode(map[string]any{"has_more": false, "jobs": []any{jobRow("0b5c2f6e-3333-4000-8000-000000000003", "processing", "Third", true)}})
	})
	out, errOut, code := h.run("", "get", "jobs", "--status", "failed", "--status", "completed", "-p", "website", "--search", "task", "--limit", "2")
	if code != 0 {
		t.Fatal(errOut)
	}
	lines := strings.Split(strings.TrimSpace(out), "\n")
	// Root jobs only; a job without a title shows the first line of its task.
	if len(lines) != 2 || strings.Join(strings.Fields(lines[0]), " ") != "ID STATUS EXPERT PROJECT CREATED TASK" ||
		strings.Join(strings.Fields(lines[1]), " ") != jobID+" completed Scholar website 2026-11-17T09:00:00Z The task" {
		t.Errorf("table:\n%s", out)
	}
	want(t, errOut, "There are more jobs")
	if query := queries[0]; !strings.Contains(query, "status=failed&status=completed") || !strings.Contains(query, "project_id=bbbbbbbb-0000-4000-8000-000000000001") ||
		!strings.Contains(query, "search=task") || !strings.Contains(query, "limit=2") {
		t.Errorf("query: %s", query)
	}
	out, _, _ = h.run("", "get", "jobs", "--all", "--subjobs", "--limit", "2", "-o", "name")
	if out != "job/"+jobID+"\njob/"+otherJob+"\njob/0b5c2f6e-3333-4000-8000-000000000003\n" {
		t.Errorf("--all --subjobs: %q", out)
	}
	h.stdoutTerminal = true
	if out, _, _ := h.run("", "get", "jobs", "--limit", "2"); !strings.Contains(out, "0b5c2f6e  completed  Scholar  website  3h ago") {
		t.Errorf("on a terminal:\n%s", out)
	}
	h.stdoutTerminal = false
	// One job: the server's object as JSON; in the table the names come
	// from the list row where the detail has none.
	detail := jobRow(jobID, "completed", "One job", true)
	delete(detail, "expert_display_name")
	delete(detail, "project_name")
	detail["config_name"] = "worker_base"
	h.record("GET /api/jobs/"+jobID, 200, detail)
	if out, _, _ := h.run("", "get", "job", jobID, "-o", "json"); !strings.Contains(out, `"title": "One job"`) || strings.Contains(out, "Scholar") {
		t.Errorf("one job: %s", out)
	}
	if out, _, _ := h.run("", "get", "job", jobID, "--no-headers"); strings.Join(strings.Fields(out), " ") != jobID+" completed Scholar website 2026-11-17T09:00:00Z The task" {
		t.Errorf("one job as a row: %q", out)
	}
	for _, refused := range [][]string{{"get", "jobs", "--limit", "0"}, {"get", "jobs", "--catalog"}, {"get", "jobs", "--stored"}, {"get", "sessions", "x"}} {
		if _, _, code := h.run("", refused...); code != exit.Usage {
			t.Errorf("%v: %d", refused, code)
		}
	}
	h.record("GET /api/persistent/threads", 200, map[string]any{"threads": []any{map[string]any{"id": "t1", "status": "active", "title": "Planning"}}})
	out, errOut, _ = h.run("", "get", "sessions")
	if !strings.Contains(out, "t1  active  Planning") || errOut != "" {
		t.Errorf("sessions:\n%s%s", out, errOut)
	}
}

// The session list is paged: the first page says that there are more, and
// --all follows the cursor.
func TestGetSessionsIsPaged(t *testing.T) {
	h := newHarness(t)
	h.login()
	var asked []string
	h.handle("GET /api/persistent/threads", func(w http.ResponseWriter, r *http.Request) {
		asked = append(asked, r.URL.RawQuery)
		if r.URL.Query().Get("cursor") == "" {
			fmt.Fprint(w, `{"threads":[{"id":"t1","status":"active","title":"Planning"}],"next_cursor":"next+/="}`)
			return
		}
		fmt.Fprint(w, `{"threads":[{"id":"t2","status":"ended","title":"Taxes"}],"next_cursor":null}`)
	})
	out, errOut, code := h.run("", "get", "sessions", "--no-headers")
	if code != 0 || strings.Join(strings.Fields(out), " ") != "t1 active Planning" {
		t.Errorf("the first page: %d %q", code, out)
	}
	want(t, errOut, "There are more sessions; --all lists them.")
	if len(asked) != 1 || asked[0] != "" {
		t.Errorf("the first page asked %q", asked)
	}
	// Output for a program stays free of the remark, as for jobs.
	if _, errOut, _ := h.run("", "get", "sessions", "-o", "name"); errOut != "" {
		t.Errorf("-o name: %q", errOut)
	}

	asked = nil
	out, errOut, code = h.run("", "get", "sessions", "--all", "-o", "name")
	if code != 0 || out != "session/t1\nsession/t2\n" || errOut != "" {
		t.Errorf("--all: %d %q %q", code, out, errOut)
	}
	if strings.Join(asked, " ") != "limit=200 cursor=next%2B%2F%3D&limit=200" {
		t.Errorf("--all asked %q", asked)
	}
}

// A job whose Expert is not a bundled one stores the framework root its
// configuration extends. That names no Expert, so srw never prints it.
func TestAJobsExpertIsNeverAFrameworkRoot(t *testing.T) {
	h := newHarness(t)
	h.login()
	listsOf(h)
	unnamed := func(config string) map[string]any {
		job := jobRow(jobID, "completed", "Graph", true)
		delete(job, "expert_display_name")
		job["config_name"] = config
		return job
	}
	expert := func(args ...string) string {
		out, errOut, code := h.run("", append(args, "--no-headers")...)
		if code != 0 {
			t.Fatal(errOut)
		}
		return strings.Fields(out)[2]
	}
	for config, shown := range map[string]string{"worker_base": "-", "session_base": "-", "subagent_base": "-", "expert_base": "-", "default": "-", "defaults": "-", "scholar": "scholar"} {
		h.record("GET /api/jobs", 200, map[string]any{"has_more": false, "jobs": []any{unnamed(config)}})
		h.record("GET /api/jobs/"+jobID, 200, unnamed(config))
		if got := expert("get", "jobs"); got != shown {
			t.Errorf("the list shows %q for %s", got, config)
		}
		if got := expert("get", "job", jobID); got != shown {
			t.Errorf("one job shows %q for %s", got, config)
		}
	}
	// An inline Expert that only names itself: the list cannot name it, the
	// job's own read does.
	h.record("GET /api/jobs", 200, map[string]any{"has_more": false, "jobs": []any{unnamed("worker_base")}})
	named := unnamed("worker_base")
	named["expert_display_name"] = "Graph-builder"
	h.record("GET /api/jobs/"+jobID, 200, named)
	if out, _, _ := h.run("", "get", "job", jobID, "--no-headers"); strings.Join(strings.Fields(out), " ") != jobID+" completed Graph-builder website 2026-11-17T09:00:00Z Graph" {
		t.Errorf("an inline Expert: %q", out)
	}
	for _, facet := range []string{"/progress", "/todos", "/frozen", "/completion-report"} {
		h.record("GET "+jobRoute(facet), 200, map[string]any{})
	}
	out, _, _ := h.run("", "describe", "job", jobID)
	want(t, out, "Expert:   Graph-builder", "Project:  website")
	h.record("GET /api/jobs/"+jobID, 200, unnamed("worker_base"))
	if out, _, _ := h.run("", "describe", "job", jobID); strings.Contains(out, "Expert:") {
		t.Errorf("a job nothing names:\n%s", out)
	}
}

func TestDescribeJob(t *testing.T) {
	h := newHarness(t)
	h.login()
	h.record("GET /api/jobs/"+jobID, 200, map[string]any{"id": jobID, "title": "Summary", "description": "Summarise\nthe issues", "config_name": "scholar",
		"execution_lane": "pinned", "phases": false, "network_tier": "no-internet", "network_tier_source": "project",
		"created_at": "2026-11-17T09:00:00Z"})
	h.record("GET "+jobRoute("/progress"), 200, map[string]any{"status": "paused", "state": "waiting", "reasons": []string{"paused by control plane"}, "held_by": "operator",
		"tasks": []any{map[string]any{"id": "task_1", "description": "Group the issues", "status": "completed"}, map[string]any{"id": "task_2", "description": "Check the numbers", "status": "pending"}}})
	h.record("GET "+jobRoute("/todos"), 200, map[string]any{"current": []any{map[string]any{"content": "Read the issues", "status": "completed"}, map[string]any{"content": "Write the summary", "status": "pending"}}, "archives": []any{1}})
	h.record("GET "+jobRoute("/frozen"), 200, map[string]any{"summary": "Half done", "deliverables": []string{"output/summary.md"}})
	// No completion report yet: a 404 that means "none".
	h.record("GET "+jobRoute("/completion-report"), 404, map[string]any{"detail": "No completion report"})
	out, errOut, code := h.run("", "describe", "job", jobID)
	if code != 0 {
		t.Fatal(errOut)
	}
	want(t, out, "Job:              "+jobID, "Title:            Summary", "Status:           paused", "State:            waiting: paused by control plane",
		"Held by:          operator", "Plans in phases:  no", "Network:          No internet (project default)",
		"Expert:           scholar", "Task:\n  Summarise\n  the issues",
		"The agent's task list:\n  [completed] Group the issues\n  [pending] Check the numbers",
		"[completed] Read the issues", "[pending] Write the summary", "Archived to-do lists: 1", "summary: Half done", `deliverables: ["output/summary.md"]`)
	if strings.Contains(out, "Completion report") {
		t.Errorf("a missing report was printed:\n%s", out)
	}
	// An older server's detail names neither the expert nor the project; the
	// list row does. And a finished job's report repeats what it handed over, so that
	// is printed once.
	h.record("GET /api/jobs", 200, map[string]any{"has_more": false, "jobs": []any{map[string]any{"id": jobID, "expert_display_name": "Scholar", "project_name": "website"}}})
	h.record("GET /api/jobs/"+jobID, 200, map[string]any{"id": jobID, "config_name": "scholar", "project_id": "bbbbbbbb-0000-4000-8000-000000000001"})
	h.record("GET "+jobRoute("/completion-report"), 200, map[string]any{"report": map[string]any{"summary": "All done"}})
	out, _, _ = h.run("", "describe", "job", jobID)
	want(t, out, "Expert:   Scholar", "Project:  website (bbbbbbbb-0000-4000-8000-000000000001)", "Completion report:\n  summary: All done")
	// A job from before jobs had a network of their own gets no line.
	if strings.Contains(out, "Network:") {
		t.Errorf("a network for a job without one:\n%s", out)
	}
	if strings.Contains(out, "Handed over") {
		t.Errorf("the hand-over was printed beside the report:\n%s", out)
	}
	if out, _, _ := h.run("", "describe", "job/"+jobID, "-o", "name"); out != "job/"+jobID+"\n" {
		t.Errorf("-o name: %q", out)
	}
	if _, _, code := h.run("", "describe", "expert", "x"); code != exit.Usage {
		t.Errorf("describe of another kind: %d", code)
	}
}

// A job whose workspace does not start keeps the status created, so describe
// says why, and whether somebody has to act.
func TestDescribeJobSaysWhyItsWorkspaceDoesNotStart(t *testing.T) {
	for _, test := range []struct {
		creation any
		line     string
	}{
		{nil, ""},
		{map[string]any{"state": "starting", "reason_code": "scheduled", "automatic_retries_left": 2}, "starting (scheduled)"},
		{map[string]any{"state": "attention", "reason_code": "ssh_deadline", "automatic_retries": 1, "automatic_retries_left": 1},
			"did not start: its SSH check was not finished in time (ssh_deadline); SRW starts it again by itself"},
		{map[string]any{"state": "attention", "reason_code": "ssh_deadline", "automatic_retries": 2, "automatic_retries_left": 0},
			"start it again with `srw resume job/" + jobID + "`"},
		// An older server does not count its retries: it makes none.
		{map[string]any{"state": "attention", "reason_code": "readiness_deadline"}, "start it again with `srw resume job/" + jobID + "`"},
		{map[string]any{"state": "attention", "reason_code": "invalid_image", "automatic_retries_left": 0},
			"did not start (invalid_image); a new start would fail the same way"},
	} {
		h := newHarness(t)
		h.login()
		h.record("GET /api/jobs/"+jobID, 200, map[string]any{"id": jobID, "workspace_creation": test.creation})
		h.record("GET "+jobRoute("/progress"), 200, map[string]any{"status": "created", "state": "waiting"})
		h.record("GET "+jobRoute("/todos"), 404, map[string]any{"detail": "none"})
		h.record("GET "+jobRoute("/frozen"), 404, map[string]any{"detail": "none"})
		h.record("GET "+jobRoute("/completion-report"), 404, map[string]any{"detail": "none"})
		out, errOut, code := h.run("", "describe", "job", jobID)
		if code != 0 {
			t.Fatal(errOut)
		}
		if test.line == "" {
			if strings.Contains(out, "Workspace:") {
				t.Errorf("a workspace line without a start:\n%s", out)
			}
			continue
		}
		want(t, out, "Workspace:", test.line)
	}
}

// A finished job whose files could not be saved resumes without them only when
// the person says so.
func TestResumeWithoutUnsavedFiles(t *testing.T) {
	h := newHarness(t)
	h.login()
	refused := h.record("POST "+jobRoute("/resume"), 409, map[string]any{"detail": map[string]any{
		"code": "workspace_files_not_saved", "message": "The files of this job's workspace could not be saved yet."}})
	_, errOut, code := h.run("", "resume", jobID)
	if _, sent := (*refused)[0]["discard_unsaved_files"]; code != exit.Conflict || sent {
		t.Fatalf("code %d, body %v", code, (*refused)[0])
	}
	want(t, errOut, "could not be saved yet", "srw resume job/"+jobID+" --discard-unsaved-files")

	resumed := h.record("POST "+jobRoute("/resume"), 200, map[string]any{"status": "queued"})
	if _, errOut, code := h.run("", "resume", jobID, "--discard-unsaved-files", "--feedback", "Go on"); code != 0 {
		t.Fatal(errOut)
	}
	if body := (*resumed)[0]; body["discard_unsaved_files"] != true || body["feedback"] != "Go on" {
		t.Errorf("sent %v", body)
	}
}

// A job that has just ended is refused until its workspace is cleaned up. The
// server's sentence says what to do, and srw does not send the resume again.
func TestResumeWhileTheLastWorkspaceIsCleanedUp(t *testing.T) {
	h := newHarness(t)
	h.login()
	h.record("GET "+jobRoute("/progress"), 200, map[string]any{"status": "failed", "state": "failed"})
	refused := h.record("POST "+jobRoute("/resume"), 409, map[string]any{"detail": map[string]any{
		"code":    "workspace_cleanup_in_progress",
		"message": "The workspace of this job's last run is still being cleaned up. Try again in a minute."}})
	_, errOut, code := h.run("", "resume", jobID)
	if code != exit.Conflict || len(*refused) != 1 {
		t.Fatalf("code %d after %d requests: %s", code, len(*refused), errOut)
	}
	want(t, errOut, "still being cleaned up. Try again in a minute.")
	if strings.Contains(errOut, "discard-unsaved-files") {
		t.Errorf("offers to give files up that are being saved:\n%s", errOut)
	}
}

func TestDescribeJobSaysUntilWhenItsFilesAreKept(t *testing.T) {
	for _, until := range []any{nil, "2027-03-23T10:00:00+00:00"} {
		h := newHarness(t)
		h.login()
		h.record("GET /api/jobs/"+jobID, 200, map[string]any{"id": jobID, "snapshot_kept_until": until})
		h.record("GET "+jobRoute("/progress"), 200, map[string]any{"status": "completed", "state": "completed"})
		h.record("GET "+jobRoute("/todos"), 404, map[string]any{"detail": "none"})
		h.record("GET "+jobRoute("/frozen"), 404, map[string]any{"detail": "none"})
		h.record("GET "+jobRoute("/completion-report"), 404, map[string]any{"detail": "none"})
		out, errOut, code := h.run("", "describe", "job", jobID)
		if code != 0 {
			t.Fatal(errOut)
		}
		if until == nil && strings.Contains(out, "Files kept until") {
			t.Errorf("a date for files that are not going away:\n%s", out)
		}
		if until != nil {
			want(t, out, "Files kept until:", until.(string))
		}
	}
}

// A finished job keeps its workspace when its files could not be saved.
func TestDescribeJobSaysThatItsFilesAreNotSaved(t *testing.T) {
	for _, test := range []struct {
		workspace any
		line      string
	}{
		{nil, ""},
		{map[string]any{"state": "suspended"}, ""},
		{map[string]any{"state": "unsaved", "reason_code": "snapshot_failed", "kept_until": "2026-12-30T10:00:00+00:00", "next_retry_at": "2026-12-23T10:05:00+00:00"},
			"kept, its files could not be saved (snapshot_failed); deleted at 2026-12-30T10:00:00+00:00; next try to save them at 2026-12-23T10:05:00+00:00"},
		{map[string]any{"state": "unsaved", "reason_code": "workspace_unreachable", "kept_until": nil, "next_retry_at": nil},
			"kept, its files could not be saved (workspace_unreachable); deleted with the job"},
		{map[string]any{"state": "unsaved", "reason_code": "volume_being_deleted", "kept_until": nil, "next_retry_at": nil},
			"being deleted before its files were saved"},
	} {
		h := newHarness(t)
		h.login()
		h.record("GET /api/jobs/"+jobID, 200, map[string]any{"id": jobID, "workspace_lifecycle": test.workspace})
		h.record("GET "+jobRoute("/progress"), 200, map[string]any{"status": "failed", "state": "failed"})
		h.record("GET "+jobRoute("/todos"), 404, map[string]any{"detail": "none"})
		h.record("GET "+jobRoute("/frozen"), 404, map[string]any{"detail": "none"})
		h.record("GET "+jobRoute("/completion-report"), 404, map[string]any{"detail": "none"})
		out, errOut, code := h.run("", "describe", "job", jobID)
		if code != 0 {
			t.Fatal(errOut)
		}
		if test.line == "" {
			if strings.Contains(out, "Workspace:") {
				t.Errorf("a workspace line without unsaved files:\n%s", out)
			}
			continue
		}
		want(t, out, "Workspace:", test.line)
	}
}

func step(number int, kind string, done bool, extra map[string]any) map[string]any {
	entry := map[string]any{"step_number": number, "step_type": kind, "timestamp": "2026-11-17T09:00:0" + string(rune('0'+number)) + "Z", "started_at": "x"}
	if done {
		entry["completed_at"] = "y"
	}
	for key, value := range extra {
		entry[key] = value
	}
	return entry
}

func TestLogs(t *testing.T) {
	h := newHarness(t)
	h.login()
	entries := []any{
		step(1, "llm", true, map[string]any{"llm": map[string]any{"model": "m", "response_content_preview": "I will read the issues\nthen write", "tool_calls": []any{map[string]any{"name": "read_file"}}}}),
		step(2, "memory_store", true, nil),
		step(3, "tool", true, map[string]any{"tool": map[string]any{"name": "read_file", "success": false, "error": "No such file", "result_preview": "x"}}),
		step(4, "error", true, map[string]any{"error": map[string]any{"type": "Timeout", "message": "took too long"}}),
	}
	audit := h.record("GET "+jobRoute("/audit"), 200, map[string]any{"entries": entries, "total": 4, "hasMore": false})
	out, errOut, code := h.run("", "logs", jobID)
	if code != 0 {
		t.Fatal(errOut)
	}
	if out != "   1  09:00:01  model  I will read the issues → read_file\n"+
		"   3  09:00:03  tool   read_file FAILED: No such file\n"+
		"   4  09:00:04  error  Timeout: took too long\n" {
		t.Errorf("log:\n%s", out)
	}
	if query := (*audit)[0]["_query"].(string); !strings.Contains(query, "filter=all") || !strings.Contains(query, "lean=true") || !strings.Contains(query, "order=asc") || !strings.Contains(query, "limit=200") {
		t.Errorf("query: %s", query)
	}
	if out, _, _ := h.run("", "logs", jobID, "--all-steps"); !strings.Contains(out, "memory_store") {
		t.Errorf("--all-steps:\n%s", out)
	}
	// --tail asks for the newest entries and prints them oldest first.
	h.record("GET "+jobRoute("/audit"), 200, map[string]any{"entries": []any{entries[3], entries[2]}, "hasMore": true})
	out, _, _ = h.run("", "logs", jobID, "--tail", "2", "--filter", "errors")
	if !strings.HasPrefix(out, "   3  ") || !strings.Contains(out, "\n   4  ") {
		t.Errorf("--tail:\n%s", out)
	}
	// A failure inside a 200 is not an empty log.
	h.record("GET "+jobRoute("/audit"), 200, map[string]any{"entries": []any{}, "total": 0, "error": "audit store unavailable"})
	if _, errOut, code := h.run("", "logs", jobID); code != exit.Failed || !strings.Contains(errOut, "audit store is not available") {
		t.Errorf("an error envelope: %d %s", code, errOut)
	}
	for _, refused := range [][]string{{"logs", jobID, "--filter", "debug"}, {"logs", jobID, "--tail", "500"}, {"logs", jobID, "--tail", "5", "-f"}, {"logs", jobID, "-o", "name"}} {
		if _, _, code := h.run("", refused...); code != exit.Usage {
			t.Errorf("%v: %d", refused, code)
		}
	}
}

func TestLogsFollowWaitsForAStepToFinish(t *testing.T) {
	h := newHarness(t)
	h.login()
	// Round 1: one finished step and one that is still running. Round 2:
	// the running step has finished and the job has ended.
	round := 0
	h.handle("GET "+jobRoute("/audit"), func(w http.ResponseWriter, r *http.Request) {
		running := step(2, "tool", round >= 2, map[string]any{"tool": map[string]any{"name": "run_command", "success": true, "result_preview": "done"}})
		all := []any{step(1, "llm", true, map[string]any{"llm": map[string]any{"response_content_preview": "Start"}}), running}
		offset, _ := strconv.Atoi(r.URL.Query().Get("offset"))
		offset = min(offset, len(all))
		round++
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"entries": all[offset:], "hasMore": false})
	})
	progressOf(h, "processing", "completed", "completed")
	out, errOut, code := h.run("", "logs", jobID, "-f")
	// The exit code is 0 whatever the job's result.
	if code != 0 {
		t.Fatalf("%d %s", code, errOut)
	}
	if strings.Count(out, "\n") != 2 || !strings.Contains(out, "model  Start") || !strings.Contains(out, "tool   run_command ok: done") {
		t.Errorf("each step once, the tool only when finished:\n%s", out)
	}
	want(t, errOut, "job/"+jobID+" is completed")
}

func TestLogsFollowAsksAgainWhileTheServerIsAway(t *testing.T) {
	h := newHarness(t)
	h.login()
	all := []any{
		step(1, "llm", true, map[string]any{"llm": map[string]any{"response_content_preview": "Start"}}),
		step(2, "tool", true, map[string]any{"tool": map[string]any{"name": "run_command", "success": true, "result_preview": "done"}}),
	}
	reads := 0
	h.handle("GET "+jobRoute("/audit"), func(w http.ResponseWriter, r *http.Request) {
		reads++
		if reads == 2 {
			// The log read fails too, after a progress answer that came.
			awayAnswer(w, "502")
			return
		}
		// The second step exists only after the outage.
		have := all[:1]
		if reads > 2 {
			have = all
		}
		offset, _ := strconv.Atoi(r.URL.Query().Get("offset"))
		offset = min(offset, len(have))
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"entries": have[offset:], "hasMore": false})
	})
	progressOf(h, "processing", "away:404", "processing", "completed")
	out, errOut, code := h.run("", "logs", jobID, "-f")
	if code != 0 {
		t.Fatalf("%d %s", code, errOut)
	}
	// Each step once: the cursor kept its place across the outage.
	if strings.Count(out, "\n") != 2 || strings.Count(out, "model  Start") != 1 || strings.Count(out, "tool   run_command ok: done") != 1 {
		t.Errorf("stdout:\n%s", out)
	}
	want(t, errOut, "The server stopped answering", "The server answers again.", "job/"+jobID+" is completed")
}

func TestFilesAndCp(t *testing.T) {
	h := newHarness(t)
	h.login()
	var paths []string
	h.handle("GET "+jobRoute("/repo/contents"), func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Query().Get("path"))
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Query().Get("path") {
		case "":
			json.NewEncoder(w).Encode([]any{map[string]any{"name": "output", "path": "output", "type": "dir", "size": 0}, map[string]any{"name": "plan.md", "path": "plan.md", "type": "file", "size": 12}})
		case "output":
			json.NewEncoder(w).Encode([]any{map[string]any{"name": "big.bin", "path": "output/big.bin", "type": "file", "size": 20000000}, map[string]any{"name": "empty.txt", "path": "output/empty.txt", "type": "file", "size": 0}})
		}
	})
	out, _, code := h.run("", "files", jobID, "--recursive")
	if code != 0 || len(paths) != 2 {
		t.Fatalf("%d %v", code, paths)
	}
	want(t, out, "TYPE  SIZE      PATH", "dir   -         output", "file  12        plan.md", "file  20000000  output/big.bin")
	if out, _, _ := h.run("", "files", "job/"+jobID, "/output/", "-o", "name"); out != "output/big.bin\noutput/empty.txt\n" {
		t.Errorf("a subdirectory: %q", out)
	}

	h.handle("GET "+jobRoute("/repo/file"), func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Query().Get("path") {
		case "plan.md":
			json.NewEncoder(w).Encode(map[string]any{"path": "plan.md", "content": "# The plan\n", "encoding": "utf-8", "size": 11})
		case "output/image.png":
			json.NewEncoder(w).Encode(map[string]any{"content": "iVBORw0K", "encoding": "base64"})
		default:
			json.NewEncoder(w).Encode(map[string]any{"content": "", "encoding": "utf-8", "size": 0})
		}
	})
	if out, _, code := h.run("", "cp", jobID+":plan.md", "-"); code != 0 || out != "# The plan\n" {
		t.Errorf("to stdout: %d %q", code, out)
	}
	directory := t.TempDir()
	if _, errOut, code := h.run("", "cp", "job/"+jobID+":/output/image.png", directory); code != 0 {
		t.Fatalf("into a directory: %d %s", code, errOut)
	}
	if data, _ := os.ReadFile(filepath.Join(directory, "image.png")); string(data) != "\x89PNG\r\n" {
		t.Errorf("base64 was not decoded: %q", data)
	}
	// An empty answer for a file the listing says is not empty is a failure,
	// not an empty file.
	target := filepath.Join(directory, "big.bin")
	if _, errOut, code := h.run("", "cp", jobID+":output/big.bin", target); code != exit.Failed || !strings.Contains(errOut, "20000000 bytes") {
		t.Errorf("a file above the limit: %d %s", code, errOut)
	}
	if _, err := os.Stat(target); err == nil {
		t.Error("an empty file was written for a failed copy")
	}
	if _, _, code := h.run("", "cp", jobID+":output/empty.txt", filepath.Join(directory, "empty.txt")); code != 0 {
		t.Errorf("a file that really is empty: %d", code)
	}
	for _, refused := range [][]string{{"cp", jobID, "x"}, {"cp", jobID + ":", "x"}, {"cp", ":plan.md", "x"}, {"cp", jobID + ":plan.md"}} {
		if _, _, code := h.run("", refused...); code != exit.Usage {
			t.Errorf("%v: %d", refused, code)
		}
	}
}
