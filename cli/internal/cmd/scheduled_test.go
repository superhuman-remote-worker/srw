package cmd

import (
	"strings"
	"testing"

	"github.com/superhuman-remote-worker/srw/cli/internal/exit"
)

const plannedID = "0b5c2f6e-4444-4000-8000-000000000004"

func plannedRow(id, state string, more map[string]any) map[string]any {
	job := map[string]any{
		"id": id, "state": state, "start_at": "2027-01-15T14:00:00+00:00", "start_local": "2027-01-15T15:00:00",
		"timezone": "Europe/Berlin", "description": "Write the report\nwith figures", "expert": "scholar",
		"project_name": "website", "starting": false, "delayed": false, "status_text": nil,
	}
	for key, value := range more {
		job[key] = value
	}
	return job
}

func TestRunAtStoresTheJobWithItsTime(t *testing.T) {
	h := newHarness(t)
	h.login()
	listsOf(h)
	started := h.record("POST /api/jobs", 200, map[string]any{"id": jobID})
	planned := h.record("POST /api/scheduled-jobs", 200, plannedRow(plannedID, "planned", map[string]any{
		"message": "Runs once on Friday, 15 January 2027 at 15:00 (Europe/Berlin, UTC+1), in 20 days."}))

	out, errOut, code := h.run("", "run", "Write the report", "-p", "website", "--expert", "scholar", "--phases",
		"--at", "2027-01-15T15:00", "--timezone", "Europe/Berlin", "--idempotency-key", "k1")
	if code != 0 || out != "scheduledjob/"+plannedID+" planned: Runs once on Friday, 15 January 2027 at 15:00 (Europe/Berlin, UTC+1), in 20 days.\n" {
		t.Fatalf("%d %q %s", code, out, errOut)
	}
	sent := (*planned)[0]
	request := sent["request"].(map[string]any)
	if sent["start_at"] != "2027-01-15T15:00" || sent["timezone"] != "Europe/Berlin" || sent["start_in"] != nil || sent["idempotency_key"] != "k1" ||
		request["description"] != "Write the report" || request["expert"] != "scholar" || request["phases"] != true ||
		request["project_id"] != "bbbbbbbb-0000-4000-8000-000000000001" || request["idempotency_key"] != nil {
		t.Errorf("sent: %v", sent)
	}

	// The time goes out as it was typed: the server reads it. Without
	// --timezone the server takes the account's.
	if out, _, _ := h.run("", "run", "Task", "--in", "3h", "-o", "name"); out != "scheduledjob/"+plannedID+"\n" {
		t.Errorf("-o name: %q", out)
	}
	sent = (*planned)[1]
	if _, zone := sent["timezone"]; zone || sent["start_in"] != "3h" || sent["start_at"] != nil || sent["idempotency_key"] == nil {
		t.Errorf("--in: %v", sent)
	}

	for name, args := range map[string][]string{
		"both times":           {"--at", "2027-01-15T15:00", "--in", "3h"},
		"a zone without time":  {"--timezone", "Europe/Berlin"},
		"waiting for it":       {"--in", "3h", "--wait"},
		"an empty time":        {"--at", ""},
		"an empty delay":       {"--in", ""},
		"a timeout for a plan": {"--in", "3h", "--timeout", "1m"},
	} {
		if _, _, code := h.run("", append([]string{"run", "Task"}, args...)...); code != exit.Usage {
			t.Errorf("%s: %d", name, code)
		}
	}
	// Nothing was started, by any of these.
	if len(*started) != 0 || len(*planned) != 2 {
		t.Errorf("started %d, planned %d", len(*started), len(*planned))
	}
}

// A server without the route must never start the job at once.
func TestRunAtOnAnOlderServerStartsNothing(t *testing.T) {
	h := newHarness(t)
	h.login()
	started := h.record("POST /api/jobs", 200, map[string]any{"id": jobID})
	h.record("POST /api/scheduled-jobs", 404, map[string]any{"detail": "Not Found"})
	_, errOut, code := h.run("", "run", "Task", "--in", "3h")
	if code == exit.OK || !strings.Contains(errOut, "may be older than this srw") || len(*started) != 0 {
		t.Errorf("%d %s", code, errOut)
	}
}

func TestALostAnswerToAPlanIsAskedForAgainWithTheSameKey(t *testing.T) {
	h := newHarness(t)
	h.login()
	// No version route: every server that can plan takes a key.
	sent := lostAnswers(h, "POST /api/scheduled-jobs", plannedID, 1)
	out, errOut, code := h.run("", "run", "Task", "--in", "3h")
	if code != exit.OK || out != "scheduledjob/"+plannedID+" planned\n" || len(sent()) != 2 ||
		sent()[0]["idempotency_key"] != sent()[1]["idempotency_key"] {
		t.Fatalf("%d %q %v %s", code, out, sent(), errOut)
	}
	sent = lostAnswers(h, "POST /api/scheduled-jobs", plannedID, 99)
	_, errOut, code = h.run("", "run", "Task", "--in", "3h")
	if code != exit.Unknown || len(sent()) != 5 {
		t.Fatalf("%d after %d tries: %s", code, len(sent()), errOut)
	}
	want(t, errOut, "the job may be planned", "--idempotency-key "+sent()[0]["idempotency_key"].(string), "srw get scheduledjobs")
}

func TestTheKeyOfAnEarlierPlanSaysWhatBecameOfIt(t *testing.T) {
	h := newHarness(t)
	h.login()
	answer := map[string]any{"id": plannedID, "state": "started", "message": "It already started, as job " + jobID + "."}
	h.record("POST /api/scheduled-jobs", 200, answer)
	run := []string{"run", "Task", "--in", "3h", "--idempotency-key", "nightly-7"}
	out, _, code := h.run("", run...)
	if code != exit.OK || out != "scheduledjob/"+plannedID+" started: It already started, as job "+jobID+".\n" {
		t.Errorf("%d %q", code, out)
	}
	answer["state"], answer["message"] = "cancelled", "It was cancelled and will not run."
	for _, more := range [][]string{nil, {"-o", "name"}, {"-o", "json"}} {
		out, errOut, code := h.run("", append(run, more...)...)
		if code != exit.Failed || out != "" {
			t.Errorf("%v: %d %q", more, code, out)
		}
		want(t, errOut, "nothing was planned", "scheduledjob/"+plannedID, "It was cancelled", "another --idempotency-key")
	}
}

func TestGetScheduledJobs(t *testing.T) {
	h := newHarness(t)
	h.login()
	listsOf(h)
	failed := "0b5c2f6e-5555-4000-8000-000000000005"
	theOfficers := "0b5c2f6e-6666-4000-8000-000000000006"
	asked := h.record("GET /api/scheduled-jobs", 200, map[string]any{"has_more": true, "scheduled_jobs": []any{
		plannedRow(plannedID, "planned", nil),
		plannedRow(failed, "failed", map[string]any{"status_text": "The project is archived.", "expert": nil, "project_name": nil}),
		plannedRow(otherJob, "planned", map[string]any{"starting": true}),
		plannedRow(jobID, "planned", map[string]any{"delayed": true}),
		plannedRow(theOfficers, "planned", map[string]any{"delayed": true, "description": nil,
			"officer": "jarvis", "waits_for": "on_hold", "status_text": "It waits: the officer is on hold."}),
	}})
	out, errOut, code := h.run("", "get", "scheduledjobs", "-p", "website", "--status", "planned", "--status", "failed")
	if code != 0 {
		t.Fatalf("%d %s", code, errOut)
	}
	want(t, out, "ID", "STATE", "STARTS", plannedID+"  planned", "2027-01-15T14:00:00Z  scholar  website  Write the report\n",
		failed+"  failed", otherJob+"  starting", jobID+"  delayed")
	want(t, out, "(what is due for jarvis)")
	want(t, errOut, "scheduledjob/"+failed+" failed: The project is archived.", "There are more planned jobs",
		"scheduledjob/"+theOfficers+" delayed: It waits: the officer is on hold.")
	query := (*asked)[0]["_query"].(string)
	want(t, query, "state=planned", "state=failed", "project_id=bbbbbbbb", "limit=50")

	h.stdoutTerminal = true
	out, _, _ = h.run("", "get", "scheduled")
	want(t, out, "0b5c2f6e  planned", "Fri 2027-01-15 15:00 Europe/Berlin")
	h.stdoutTerminal = false

	h.record("GET /api/scheduled-jobs/"+plannedID, 200, plannedRow(plannedID, "planned", map[string]any{"request": map[string]any{"description": "Write the report"}}))
	if out, _, code := h.run("", "get", "scheduledjob/"+plannedID, "-o", "json"); code != 0 || !strings.Contains(out, `"request"`) {
		t.Errorf("one: %d %s", code, out)
	}
	for _, refused := range [][]string{{"--search", "x"}, {"--origin", "user"}, {"--all"}, {"--limit", "0"}, {"--stored"}} {
		if _, _, code := h.run("", append([]string{"get", "scheduledjobs"}, refused...)...); code != exit.Usage {
			t.Errorf("%v: %d", refused, code)
		}
	}
}

func TestCancelAPlannedJob(t *testing.T) {
	h := newHarness(t)
	h.login()
	h.record("GET /api/scheduled-jobs", 200, map[string]any{"has_more": false, "scheduled_jobs": []any{plannedRow(plannedID, "planned", nil)}})
	cancelled := h.record("DELETE /api/scheduled-jobs/"+plannedID, 200, plannedRow(plannedID, "cancelled", nil))
	jobs := h.record("PUT "+jobRoute("/cancel"), 200, map[string]any{"status": "cancelled"})
	for _, typed := range []string{"scheduledjob/" + plannedID, "scheduled/0b5c2f6e-4444"} {
		if out, errOut, code := h.run("", "cancel", typed); code != 0 || out != "scheduledjob/"+plannedID+" cancelled\n" {
			t.Errorf("%s: %d %q %s", typed, code, out, errOut)
		}
	}
	if len(*cancelled) != 2 || len(*jobs) != 0 {
		t.Errorf("cancelled %d planned jobs and %d jobs", len(*cancelled), len(*jobs))
	}
	if _, _, code := h.run("", "cancel", "scheduledjob/99999999"); code != exit.NotFound {
		t.Errorf("an unknown id: %d", code)
	}
	// It has started: the server names the job, and srw shows that.
	h.record("DELETE /api/scheduled-jobs/"+plannedID, 409, map[string]any{"detail": map[string]any{
		"error": "already_started", "message": "It already started, as job " + jobID + ".", "job_id": jobID}})
	if _, errOut, code := h.run("", "cancel", "scheduledjob/"+plannedID); code != exit.Conflict || !strings.Contains(errOut, jobID) {
		t.Errorf("started: %d %s", code, errOut)
	}
	// The other verbs are for jobs.
	if _, _, code := h.run("", "pause", "scheduledjob/"+plannedID); code != exit.Usage {
		t.Errorf("pause: %d", code)
	}
	if _, errOut, code := h.run("", "delete", "scheduledjob/"+plannedID, "--yes"); code != exit.Usage || !strings.Contains(errOut, "srw cancel scheduledjob/") {
		t.Errorf("delete: %d %s", code, errOut)
	}
}
