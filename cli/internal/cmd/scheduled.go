package cmd

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/superhuman-remote-worker/srw/cli/internal/api"
	"github.com/superhuman-remote-worker/srw/cli/internal/exit"
	"github.com/superhuman-remote-worker/srw/cli/internal/output"
	"github.com/superhuman-remote-worker/srw/cli/internal/routes"
)

// scheduledJob is the kind of a job that is planned to start once at a set
// time. It is no job yet: the job is made when the time comes, with an id of
// its own.
const scheduledJob = "scheduledjob"

// startFlags say when a job starts. The server reads the time, so srw refuses
// only what cannot be sent.
type startFlags struct {
	at       string
	in       string
	timezone string
}

func (s startFlags) given() bool { return s.at != "" || s.in != "" }

func (s startFlags) check(changed func(string) bool, wait bool) error {
	switch {
	case changed("at") && s.at == "" || changed("in") && s.in == "":
		return exit.Usagef("--at and --in need a time: --at 2027-01-15T15:00 or --in 3h")
	case s.at != "" && s.in != "":
		return exit.Usagef("give --at or --in, not both")
	case !s.given() && changed("timezone"):
		return exit.Usagef("--timezone belongs to --at or --in")
	case s.given() && wait:
		return exit.Usagef("--wait waits for a job that has started; this one starts later")
	}
	return nil
}

// planJob stores the job request with its time. The same request with the
// same key gets the same planned job, so a lost answer is asked for again.
func (a *App) planJob(ctx context.Context, client *api.Client, format output.Format, job map[string]any, key string, start startFlags) error {
	body := map[string]any{"request": job, "idempotency_key": key}
	for field, value := range map[string]string{"start_at": start.at, "start_in": start.in, "timezone": start.timezone} {
		if value != "" {
			body[field] = value
		}
	}
	response, err := a.createWithKey(ctx, client, creation{
		route: routes.ScheduledJobCreate, body: body, key: key,
		what: "the job may be planned", list: "srw get scheduledjobs", alwaysKeyed: true,
	})
	if err != nil {
		var refused *exit.Error
		if errors.As(err, &refused) && refused.Hint == "" && start.timezone == "" && strings.Contains(refused.Message, "which time zone") {
			refused.Hint = "give --timezone, for example --timezone Europe/Berlin, or save yours in the Cockpit under Settings"
		}
		return err
	}
	var planned struct {
		ID      string `json:"id"`
		State   string `json:"state"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal(response.Body, &planned); err != nil || planned.ID == "" {
		return exit.New(exit.Unknown, "the server answered, but not with a planned job; look at `srw get scheduledjobs`")
	}
	// The same request with the same key gets the job planned back then, also
	// when that one will never start.
	if planned.State == "cancelled" || planned.State == "failed" {
		return exit.New(exit.Failed, "nothing was planned: this --idempotency-key belongs to %s/%s. %s", scheduledJob, planned.ID, clean(planned.Message)).
			WithHint("use another --idempotency-key to plan the job again")
	}
	switch format {
	case output.JSON, output.YAML:
		return output.Document(a.Out, format, response.Body)
	case output.Name:
		fmt.Fprintln(a.Out, scheduledJob+"/"+planned.ID)
		return nil
	}
	line := scheduledJob + "/" + planned.ID + " " + cmp.Or(planned.State, "planned")
	if planned.Message != "" {
		line += ": " + clean(planned.Message)
	}
	fmt.Fprintln(a.Out, line)
	return nil
}

// getScheduledJobs lists the planned jobs, or shows one. Without --status the
// server lists what is still to come and what could not start.
func (a *App) getScheduledJobs(ctx context.Context, client *api.Client, to string, format output.Format, name string, list jobListFlags, flags getFlags) error {
	columns := []column{{"ID", "id"}, {"STATE", "shown_state"}, {"STARTS", "starts"}, {"EXPERT", "expert"}, {"PROJECT", "project_name"}, {"TASK", "task"}}
	if name != "" {
		id, err := a.scheduledJobID(ctx, client, name)
		if err != nil {
			return err
		}
		response, err := client.Send(ctx, api.Request{Method: routes.ScheduledJobGet.Method, Path: scheduledPath(routes.ScheduledJobGet, id), Known: true})
		if err != nil {
			return err
		}
		rows := decodeRows([]json.RawMessage{response.Body})
		a.presentScheduledJobs(rows)
		if err := a.printRows(format, scheduledJob, rows, columns, "id", true, flags); err != nil {
			return err
		}
		a.sayWhyNotStarted(format, rows)
		return nil
	}
	if list.limit < 1 || list.limit > 500 {
		return exit.Usagef("--limit is 1 to 500")
	}
	if list.search != "" || len(list.origins) > 0 || list.all || list.subjobs {
		return exit.Usagef("planned jobs are narrowed with --project, --status and --limit")
	}
	query := url.Values{"limit": {strconv.Itoa(list.limit)}}
	for _, status := range list.statuses {
		query.Add("state", status)
	}
	project := list.project
	if project == "" {
		project = to
	}
	if project != "" {
		id, err := a.projectID(ctx, client, project)
		if err != nil {
			return err
		}
		query.Set("project_id", id)
	}
	rows, more, err := a.listScheduledJobs(ctx, client, query)
	if err != nil {
		return err
	}
	a.presentScheduledJobs(rows)
	if err := a.printRows(format, scheduledJob, rows, columns, "id", false, flags); err != nil {
		return err
	}
	a.sayWhyNotStarted(format, rows)
	if more && format == output.Default {
		fmt.Fprintln(a.Err, "There are more planned jobs; a higher --limit lists them, or narrow the list with --project or --status.")
	}
	return nil
}

func (a *App) listScheduledJobs(ctx context.Context, client *api.Client, query url.Values) ([]row, bool, error) {
	var page struct {
		Jobs    []json.RawMessage `json:"scheduled_jobs"`
		HasMore bool              `json:"has_more"`
	}
	request := api.Request{Method: routes.ScheduledJobList.Method, Path: routes.ScheduledJobList.Path, Query: query, Known: true}
	if err := client.JSON(ctx, request, &page); err != nil {
		return nil, false, err
	}
	return decodeRows(page.Jobs), page.HasMore, nil
}

// presentScheduledJobs adds the table's own fields. The rows' JSON is not
// touched.
func (a *App) presentScheduledJobs(rows []row) {
	for _, job := range rows {
		task, _, _ := strings.Cut(strings.TrimSpace(job.text("description")), "\n")
		if officer := job.text("officer"); task == "" && officer != "" {
			task = "(what is due for " + officer + ")"
		}
		if a.StdoutIsTerminal && len([]rune(task)) > 60 {
			task = string([]rune(task)[:59]) + "…"
		}
		job.fields["task"] = task
		state := job.text("state")
		if starting, _ := job.fields["starting"].(bool); starting {
			state = "starting"
		} else if delayed, _ := job.fields["delayed"].(bool); delayed {
			state = "delayed"
		}
		job.fields["shown_state"] = state
		if start, err := time.Parse(time.RFC3339Nano, job.text("start_at")); err == nil {
			job.fields["starts"] = a.startShown(start, job.text("timezone"))
		}
	}
}

// startShown is the clock time a person planned, with its zone. Elsewhere than
// on a terminal it is the instant in UTC, as every other time srw prints.
func (a *App) startShown(start time.Time, zone string) string {
	if !a.StdoutIsTerminal {
		return start.UTC().Format(time.RFC3339)
	}
	place, err := time.LoadLocation(zone)
	if err != nil || zone == "" {
		// Windows has no time zone data of its own.
		place, zone = time.UTC, "UTC"
	}
	return start.In(place).Format("Mon 2006-01-02 15:04") + " " + zone
}

// sayWhyNotStarted prints the server's reason below the table: it is a
// sentence and does not fit a column.
func (a *App) sayWhyNotStarted(format output.Format, rows []row) {
	if format != output.Default {
		return
	}
	for _, job := range rows {
		if reason := job.text("status_text"); reason != "" {
			fmt.Fprintf(a.Err, "%s/%s %s: %s\n", scheduledJob, job.text("id"), job.text("shown_state"), clean(reason))
		}
	}
}

func scheduledPath(route routes.Route, id string) string {
	return strings.Replace(route.Path, "{scheduled_id}", id, 1)
}

// scheduledJobID is the id of a planned job, looked up when only its start
// was typed, as jobID does it for a job.
func (a *App) scheduledJobID(ctx context.Context, client *api.Client, typed string) (string, error) {
	wanted := strings.ToLower(strings.TrimSpace(typed))
	if isUUID(wanted) {
		return wanted, nil
	}
	if len(wanted) < 8 || strings.Trim(wanted, "0123456789abcdef-") != "" {
		return "", exit.Usagef("%q is not the id of a planned job; give the id or at least its first 8 characters", typed)
	}
	rows, more, err := a.listScheduledJobs(ctx, client, url.Values{"limit": {"500"}})
	if err != nil {
		return "", err
	}
	var found []string
	for _, job := range rows {
		if id := strings.ToLower(job.text("id")); strings.HasPrefix(id, wanted) {
			found = append(found, id)
		}
	}
	switch {
	case len(found) == 1:
		return found[0], nil
	case len(found) > 1:
		return "", exit.Usagef("%q is the start of %d planned jobs' ids: %s", wanted, len(found), strings.Join(found, ", ")).
			WithHint("give more characters of the id")
	case more:
		return "", exit.New(exit.NotFound, "none of the next 500 planned jobs has an id that starts with %q", wanted).
			WithHint("give the whole id")
	}
	return "", exit.New(exit.NotFound, "there is no planned job whose id starts with %q", wanted).
		WithHint("it may have started or been cancelled; `srw get scheduledjobs --status started` lists those that did start")
}

// cancelScheduledJob cancels a planned job, or clears away one that could not
// start. A planned job that has started is refused; the server names its job.
func (a *App) cancelScheduledJob(ctx context.Context, client *api.Client, format output.Format, typed string) error {
	id, err := a.scheduledJobID(ctx, client, typed)
	if err != nil {
		return err
	}
	response, err := client.Send(ctx, api.Request{Method: routes.ScheduledJobCancel.Method, Path: scheduledPath(routes.ScheduledJobCancel, id), Known: true})
	if err != nil {
		return err
	}
	switch format {
	case output.JSON, output.YAML:
		return output.Document(a.Out, format, response.Body)
	case output.Name:
		fmt.Fprintln(a.Out, scheduledJob+"/"+id)
		return nil
	}
	var answer struct {
		State string `json:"state"`
	}
	_ = json.Unmarshal(response.Body, &answer)
	fmt.Fprintf(a.Out, "%s/%s %s\n", scheduledJob, id, dash(answer.State))
	return nil
}
