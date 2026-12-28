package cmd

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"github.com/superhuman-remote-worker/srw/cli/internal/api"
	"github.com/superhuman-remote-worker/srw/cli/internal/exit"
	"github.com/superhuman-remote-worker/srw/cli/internal/output"
	"github.com/superhuman-remote-worker/srw/cli/internal/routes"
)

// memorySections are the headings a line can go under, as the server names
// them. "How they want things done" is the server's default.
var memorySections = []string{
	"About the user",
	"How they want things done",
	"What is at stake now",
	"Where things are",
}

// agentSections are the headings of a project's memories. "Handled work" is the
// server's default there.
var agentSections = []string{"How to work", "Handled work", "Open work", "References"}

// memoryNote is the part of GET /api/me/memory the commands print.
type memoryNote struct {
	Available  bool    `json:"available"`
	ReasonText *string `json:"reason_text"`
	Paused     bool    `json:"paused"`
	Content    string  `json:"content"`
	Used       struct {
		Lines int `json:"lines"`
	} `json:"used"`
	Limits struct {
		Lines int `json:"lines"`
	} `json:"limits"`
	Result string `json:"result"`
}

func (a *App) memoryCommand() *cobra.Command {
	command := &cobra.Command{
		Use:   "memory",
		Short: "Read and change your note and the memories of projects",
		Long: "Your sessions keep a short note about you: who you are, how you want things\n" +
			"done, what is at stake now, and where things are. It lives in your personal\n" +
			"vault as memory/MEMORY.md, and these commands change it line by line, the same\n" +
			"way your sessions do. A line is named by a few words that occur in it.\n\n" +
			"A project has memories of its own: a session or job that starts with one goes on\n" +
			"as whoever it belongs to. --of PROJECT/NAME selects one of them, --officer\n" +
			"PROJECT/NAME the one an officer has. Every member of the project can read them.\n" +
			"The token needs memory:read to read and memory:write to change.",
	}
	var section string
	list := &cobra.Command{
		Use:   "list",
		Short: "Show your note",
		Args:  noArgs,
		RunE: func(command *cobra.Command, _ []string) error {
			return a.memoryShow(command, routes.MemoryGet, nil)
		},
	}
	add := &cobra.Command{
		Use:   "add TEXT",
		Short: "Add a line; the date is added for you",
		Args:  exactArgs(1, "the text of the line"),
		RunE: func(command *cobra.Command, args []string) error {
			operation := map[string]any{"op": "add", "text": args[0]}
			if section != "" {
				resolved, err := memorySection(section)
				if err != nil {
					return err
				}
				operation["section"] = resolved
			}
			return a.memoryEdit(command, operation)
		},
	}
	add.Flags().StringVar(&section, "section", "", "The heading: about, how, stakes or where (default how); for a project's memory rules, handled, open or references (default handled)")
	edit := &cobra.Command{
		Use:   "edit WORDS TEXT",
		Short: "Replace the line that contains WORDS with TEXT",
		Args:  exactArgs(2, "a few words of the line and its new text"),
		RunE: func(command *cobra.Command, args []string) error {
			return a.memoryEdit(command, map[string]any{"op": "replace", "line": args[0], "text": args[1]})
		},
	}
	remove := &cobra.Command{
		Use:     "rm WORDS",
		Aliases: []string{"remove"},
		Short:   "Remove the line that contains WORDS",
		Long: "Remove the line that contains WORDS. It is gone from future sessions; earlier\n" +
			"versions stay in the history of your vault.",
		Args: exactArgs(1, "a few words of the line"),
		RunE: func(command *cobra.Command, args []string) error {
			return a.memoryEdit(command, map[string]any{"op": "remove", "line": args[0]})
		},
	}
	pause := &cobra.Command{
		Use:   "pause",
		Short: "Stop your sessions from seeing or changing the note",
		Args:  noArgs,
		RunE: func(command *cobra.Command, _ []string) error {
			return a.memoryPause(command, true)
		},
	}
	unpause := &cobra.Command{
		Use:   "unpause",
		Short: "Let your sessions use the note again",
		Args:  noArgs,
		RunE: func(command *cobra.Command, _ []string) error {
			return a.memoryPause(command, false)
		},
	}
	var page int
	history := &cobra.Command{
		Use:         "history [COMMIT]",
		Short:       "List the changes of your note, or show it at one commit",
		Args:        upToArgs(1, "at most one commit"),
		Annotations: jsonOutput,
		RunE: func(command *cobra.Command, args []string) error {
			_, client, err := a.connect(true)
			if err != nil {
				return err
			}
			versionRoute, _, err := a.memoryRoute(command, client, routes.MemoryVersion)
			if err != nil {
				return err
			}
			listRoute, _, err := a.memoryRoute(command, client, routes.MemoryHistory)
			if err != nil {
				return err
			}
			if len(args) == 1 {
				path := strings.Replace(versionRoute.Path, "{commit}", url.PathEscape(args[0]), 1)
				response, err := client.Send(command.Context(), api.Request{Method: versionRoute.Method, Path: path, Known: true})
				if err != nil {
					return err
				}
				return a.printJSONDocument(response.Body, nil)
			}
			if page < 1 {
				return exit.Usagef("--page starts at 1")
			}
			response, err := client.Send(command.Context(), api.Request{
				Method: listRoute.Method, Path: listRoute.Path,
				Query: url.Values{"page": {strconv.Itoa(page)}}, Known: true,
			})
			if err != nil {
				return err
			}
			return a.printJSONDocument(response.Body, nil)
		},
	}
	history.Flags().IntVar(&page, "page", 1, "Page of 20 changes, newest first")
	restore := &cobra.Command{
		Use:   "restore [COMMIT]",
		Short: "Make a version your note, or write the saved copy back",
		Long: "With COMMIT, that version of the note becomes your note. Without it, the copy\n" +
			"SRW keeps is written back to your vault, for a memory file that went missing.",
		Args: upToArgs(1, "at most one commit"),
		RunE: func(command *cobra.Command, args []string) error {
			body := map[string]any{"commit": nil}
			if len(args) == 1 {
				body["commit"] = args[0]
			}
			return a.memoryShow(command, routes.MemoryRestore, body)
		},
	}
	var yes bool
	clear := &cobra.Command{
		Use:   "clear",
		Short: "Delete your whole note",
		Long: "Delete your whole note. Your sessions start without it; earlier versions stay\n" +
			"in the history of your vault.",
		Args: noArgs,
		RunE: func(command *cobra.Command, _ []string) error {
			if !yes {
				return exit.Usagef("this deletes your whole note; repeat with --yes")
			}
			return a.memoryShow(command, routes.MemoryClear, nil)
		},
	}
	clear.Flags().BoolVar(&yes, "yes", false, "Confirm the deletion")
	project := &cobra.Command{
		Use:   "project PROJECT on|off",
		Short: "Turn personal memory on or off for the sessions of a project",
		Long: "Turn personal memory on or off for the sessions of a project you own. Off: new\n" +
			"sessions there neither see nor change anyone's personal notes, and running ones\n" +
			"have their saves refused. The notes themselves are kept.\n\n" +
			"Naming the project by its id needs only memory:write; naming it by name also\n" +
			"needs jobs:read, to look the name up.",
		Args: exactArgs(2, "a project and on or off"),
		RunE: func(command *cobra.Command, args []string) error {
			var enabled bool
			switch strings.ToLower(args[1]) {
			case "on":
				enabled = true
			case "off":
				enabled = false
			default:
				return exit.Usagef("say on or off, not %q", args[1])
			}
			_, client, err := a.connect(true)
			if err != nil {
				return err
			}
			projectID, err := a.projectID(command.Context(), client, args[0])
			if err != nil {
				return err
			}
			path := strings.Replace(routes.ProjectPersonalMemory.Path, "{project_id}", projectID, 1)
			response, err := client.Send(command.Context(), api.Request{
				Method: routes.ProjectPersonalMemory.Method, Path: path,
				Body: map[string]any{"enabled": enabled}, Known: true,
			})
			if err != nil {
				return err
			}
			format, err := a.format()
			if err != nil {
				return err
			}
			if format != output.Default {
				return a.printJSONDocument(response.Body, nil)
			}
			state := "off"
			if enabled {
				state = "on"
			}
			fmt.Fprintf(a.Out, "Personal memory is %s for the sessions of %s.\n", state, args[0])
			return nil
		},
	}
	var noWait bool
	review := &cobra.Command{
		Use:   "review SESSION",
		Short: "Save what was said in a session to your note",
		Long: "A model reads what was said in one of your sessions since its last review and\n" +
			"keeps your note up to date, as \"Save to memory\" in the Cockpit does. The\n" +
			"command waits for the review unless --no-wait is given. SESSION is the\n" +
			"session's id.",
		Args: exactArgs(1, "the id of a session"),
		RunE: func(command *cobra.Command, args []string) error {
			if !isUUID(args[0]) {
				return exit.Usagef("%q is not a session id", args[0])
			}
			return a.memoryReview(command.Context(), strings.ToLower(args[0]), !noWait)
		},
	}
	review.Flags().BoolVar(&noWait, "no-wait", false, "Queue the review and return")
	for _, action := range []*cobra.Command{list, add, edit, remove} {
		action.Flags().String("officer", "", "Select the shared memory of PROJECT/NAME. A project name requires jobs:read")
	}
	for _, action := range []*cobra.Command{list, add, edit, remove, history, restore} {
		action.Flags().String("of", "", "Select a project's memory, as PROJECT/NAME. A project name requires jobs:read")
	}
	command.AddCommand(list, add, edit, remove, pause, unpause, history, restore, clear, project, review)
	command.AddCommand(a.projectMemoryCommands()...)
	return command
}

// projectMemory is one of a project's memories, as the server lists it.
type projectMemory struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	Used struct {
		Lines int `json:"lines"`
	} `json:"used"`
	UpdatedAt   string   `json:"updated_at"`
	Officers    []string `json:"officers"`
	Automations []string `json:"automations"`
}

// projectMemoryCommands are the commands about which memories a project has.
func (a *App) projectMemoryCommands() []*cobra.Command {
	names := &cobra.Command{
		Use:   "names PROJECT",
		Short: "List a project's memories and who has them",
		Args:  exactArgs(1, "a project"),
		RunE: func(command *cobra.Command, args []string) error {
			_, client, err := a.connect(true)
			if err != nil {
				return err
			}
			id, err := a.projectID(command.Context(), client, args[0])
			if err != nil {
				return err
			}
			response, err := client.Send(command.Context(), api.Request{
				Method: routes.ProjectMemories.Method,
				Path:   strings.Replace(routes.ProjectMemories.Path, "{project_id}", id, 1), Known: true,
			})
			if err != nil {
				return err
			}
			format, err := a.format()
			if err != nil {
				return err
			}
			if format != output.Default {
				return a.printJSONDocument(response.Body, nil)
			}
			var answer struct {
				Memories []projectMemory `json:"memories"`
			}
			if err := json.Unmarshal(response.Body, &answer); err != nil {
				return exit.New(exit.Failed, "the server's answer is not a list of memories: %v", err)
			}
			if len(answer.Memories) == 0 {
				fmt.Fprintln(a.Out, "This project has no memories yet. Make one with: srw memory new PROJECT/NAME")
				return nil
			}
			table := tabwriter.NewWriter(a.Out, 0, 4, 2, ' ', 0)
			fmt.Fprintln(table, "NAME\tLINES\tCHANGED\tHAD BY")
			for _, memory := range answer.Memories {
				var users []string
				for _, officer := range memory.Officers {
					users = append(users, "officer "+officer)
				}
				for _, automation := range memory.Automations {
					users = append(users, "automation "+automation)
				}
				changed, _, _ := strings.Cut(memory.UpdatedAt, "T")
				fmt.Fprintf(table, "%s\t%d\t%s\t%s\n", clean(memory.Name), memory.Used.Lines, changed, clean(strings.Join(users, ", ")))
			}
			return table.Flush()
		},
	}
	var copyOf string
	create := &cobra.Command{
		Use:   "new PROJECT/NAME",
		Short: "Make a memory",
		Long: "Make a memory: somebody new in a project. Start work as that one with\n" +
			"srw run --memory NAME. With --copy-of it starts with what another memory of the\n" +
			"project knows, and goes its own way from there.",
		Args: exactArgs(1, "PROJECT/NAME"),
		RunE: func(command *cobra.Command, args []string) error {
			body := map[string]any{}
			if copyOf != "" {
				body["copy_of"] = copyOf
			}
			return a.changeProjectMemory(command, routes.ProjectMemoryNew, args[0], func(name string) any {
				body["name"] = name
				return body
			}, "Made %s.\n")
		},
	}
	create.Flags().StringVar(&copyOf, "copy-of", "", "Start with the text of this memory of the project")
	rename := &cobra.Command{
		Use:   "rename PROJECT/NAME NEW-NAME",
		Short: "Give a memory another name",
		Long:  "Give a memory another name. Work that has it keeps it. Only a project owner may.",
		Args:  exactArgs(2, "PROJECT/NAME and the new name"),
		RunE: func(command *cobra.Command, args []string) error {
			return a.changeProjectMemory(command, routes.ProjectMemoryRename, args[0], func(string) any {
				return map[string]any{"name": args[1]}
			}, "Renamed %s.\n")
		},
	}
	var yes bool
	remove := &cobra.Command{
		Use:   "delete PROJECT/NAME",
		Short: "Delete a memory",
		Long: "Delete a memory. Its text is gone from SRW; earlier versions stay in the history\n" +
			"of the project's repository. Refused while an officer or an automation has it.\n" +
			"Only a project owner may.",
		Args: exactArgs(1, "PROJECT/NAME"),
		RunE: func(command *cobra.Command, args []string) error {
			if !yes {
				return exit.Usagef("this deletes the memory; repeat with --yes")
			}
			return a.changeProjectMemory(command, routes.ProjectMemoryDelete, args[0], nil, "Deleted %s.\n")
		},
	}
	remove.Flags().BoolVar(&yes, "yes", false, "Confirm the deletion")
	return []*cobra.Command{names, create, rename, remove}
}

// changeProjectMemory calls a route for one memory and says what was done.
func (a *App) changeProjectMemory(command *cobra.Command, route routes.Route, target string, body func(name string) any, done string) error {
	_, client, err := a.connect(true)
	if err != nil {
		return err
	}
	project, name, err := splitMemory(target)
	if err != nil {
		return err
	}
	id, err := a.projectID(command.Context(), client, project)
	if err != nil {
		return err
	}
	request := api.Request{Method: route.Method, Path: memoryPath(route.Path, id, name), Known: true}
	if body != nil {
		request.Body = body(name)
	}
	response, err := client.Send(command.Context(), request)
	if err != nil {
		return err
	}
	format, err := a.format()
	if err != nil {
		return err
	}
	if format != output.Default && len(response.Body) > 0 {
		return a.printJSONDocument(response.Body, nil)
	}
	fmt.Fprintf(a.Out, done, name)
	return nil
}

// splitMemory reads PROJECT/NAME. A memory's name has no slash.
func splitMemory(typed string) (project, name string, err error) {
	at := strings.LastIndex(typed, "/")
	if at < 0 || strings.TrimSpace(typed[:at]) == "" || strings.TrimSpace(typed[at+1:]) == "" {
		return "", "", exit.Usagef("name a memory as PROJECT/NAME, not %q", typed)
	}
	return strings.TrimSpace(typed[:at]), strings.TrimSpace(typed[at+1:]), nil
}

// memoryPath takes the name as it is: the client escapes the whole path.
func memoryPath(path, project, name string) string {
	return strings.NewReplacer("{project_id}", project, "{memory}", name).Replace(path)
}

// projectMemoryRoutes are the twins of the routes for the user's own note.
var projectMemoryRoutes = map[routes.Route]routes.Route{
	routes.MemoryGet:     routes.ProjectMemoryGet,
	routes.MemoryEdits:   routes.ProjectMemoryEdits,
	routes.MemoryHistory: routes.ProjectMemoryHistory,
	routes.MemoryVersion: routes.ProjectMemoryVersion,
	routes.MemoryRestore: routes.ProjectMemoryRestore,
}

// memoryRoute is the route for the memory the flags select, and what to call
// it when it is empty.
func (a *App) memoryRoute(command *cobra.Command, client *api.Client, route routes.Route) (routes.Route, string, error) {
	const own = "Your note is empty."
	of, officer := command.Flags().Lookup("of"), command.Flags().Lookup("officer")
	named := of != nil && of.Changed
	byOfficer := officer != nil && officer.Changed
	switch {
	case named && byOfficer:
		return route, own, exit.Usagef("give --of or --officer, not both")
	case named:
		project, name, err := splitMemory(of.Value.String())
		if err != nil {
			return route, own, err
		}
		id, err := a.projectID(command.Context(), client, project)
		if err != nil {
			return route, own, err
		}
		twin := projectMemoryRoutes[route]
		twin.Path = memoryPath(twin.Path, id, name)
		return twin, "This memory is empty.", nil
	case byOfficer:
		project, name, ok := strings.Cut(officer.Value.String(), "/")
		if !ok || strings.TrimSpace(project) == "" || !officerName.MatchString(name) {
			return route, own, exit.Usagef("use --officer PROJECT/NAME with a valid officer name")
		}
		id, err := a.projectID(command.Context(), client, project)
		if err != nil {
			return route, own, err
		}
		if route == routes.MemoryGet {
			route = routes.OfficerMemoryGet
		} else {
			route = routes.OfficerMemoryEdits
		}
		route.Path = strings.NewReplacer("{project_id}", id, "{name}", name).Replace(route.Path)
		return route, "The officer's memory is empty.", nil
	}
	return route, own, nil
}

// reviewPolls and reviewPause bound how long `srw memory review` waits.
const (
	reviewPolls = 100
	reviewPause = 3 * time.Second
)

// memoryReviewAnswer is a review request as the server answers it.
type memoryReviewAnswer struct {
	RequestID string `json:"request_id"`
	State     string `json:"state"`
	Result    string `json:"result"`
	Added     int    `json:"added"`
	Removed   int    `json:"removed"`
}

// memoryReview queues a review of a session and, when asked, waits for it.
func (a *App) memoryReview(ctx context.Context, session string, wait bool) error {
	_, client, err := a.connect(true)
	if err != nil {
		return err
	}
	queuePath := strings.Replace(routes.MemoryReview.Path, "{thread_id}", session, 1)
	response, err := client.Send(ctx, api.Request{Method: routes.MemoryReview.Method, Path: queuePath, Body: map[string]any{}, Known: true})
	if err != nil {
		return err
	}
	var answer memoryReviewAnswer
	if err := json.Unmarshal(response.Body, &answer); err != nil {
		return exit.New(exit.Failed, "the server's answer is not a review request: %v", err)
	}
	statusPath := strings.NewReplacer("{thread_id}", session, "{request_id}", url.PathEscape(answer.RequestID)).
		Replace(routes.MemoryReviewStatus.Path)
	last := response.Body
	for poll := 0; wait && answer.State == "pending" && poll < reviewPolls; poll++ {
		if err := a.sleep(ctx, reviewPause); err != nil {
			return err
		}
		response, err = client.Send(ctx, api.Request{Method: routes.MemoryReviewStatus.Method, Path: statusPath, Known: true})
		if err != nil {
			return err
		}
		last = response.Body
		if err := json.Unmarshal(last, &answer); err != nil {
			return exit.New(exit.Failed, "the server's answer is not a review request: %v", err)
		}
	}
	format, err := a.format()
	if err != nil {
		return err
	}
	if format != output.Default {
		if err := a.printJSONDocument(last, nil); err != nil {
			return err
		}
		if answer.State == "dead" {
			return exit.New(exit.Failed, "the review failed")
		}
		return nil
	}
	switch {
	case answer.State == "pending" && !wait:
		fmt.Fprintf(a.Out, "Queued the review of session %s (request %s).\n", session, answer.RequestID)
	case answer.State == "pending":
		fmt.Fprintln(a.Out, "The review is still running. Your note updates when it is done.")
	case answer.State == "dead":
		return exit.New(exit.Failed, "the review failed; try again later")
	case answer.Result == "nothing_new":
		fmt.Fprintln(a.Out, "Nothing new since this session's last review.")
	case answer.Result != "reviewed":
		fmt.Fprintln(a.Out, "Personal memory is not available for this session.")
	case answer.Added == 0 && answer.Removed == 0:
		fmt.Fprintln(a.Out, "Reviewed: nothing in this session needed to change your note.")
	default:
		fmt.Fprintf(a.Out, "Saved to memory: %d line(s) added, %d removed.\n", answer.Added, answer.Removed)
	}
	return nil
}

// memorySection turns a short or full section name into the server's.
func memorySection(typed string) (string, error) {
	short := map[string]string{
		"about": memorySections[0], "how": memorySections[1],
		"stakes": memorySections[2], "where": memorySections[3],
		"rules": agentSections[0], "handled": agentSections[1],
		"open": agentSections[2], "references": agentSections[3],
	}
	if full, ok := short[strings.ToLower(typed)]; ok {
		return full, nil
	}
	for _, full := range append(append([]string{}, memorySections...), agentSections...) {
		if strings.EqualFold(typed, full) {
			return full, nil
		}
	}
	return "", exit.Usagef("%q is not a section; use about, how, stakes or where, "+
		"for a project's memory rules, handled, open or references", typed)
}

// memoryEdit sends one line operation and prints the server's result text.
func (a *App) memoryEdit(command *cobra.Command, operation map[string]any) error {
	return a.memoryShow(command, routes.MemoryEdits, map[string]any{"operations": []any{operation}})
}

// memoryPause turns the user's pause on or off.
func (a *App) memoryPause(command *cobra.Command, paused bool) error {
	_, client, err := a.connect(true)
	if err != nil {
		return err
	}
	response, err := client.Send(command.Context(), api.Request{
		Method: routes.MemoryPause.Method, Path: routes.MemoryPause.Path,
		Body: map[string]any{"paused": paused}, Known: true,
	})
	if err != nil {
		return err
	}
	format, err := a.format()
	if err != nil {
		return err
	}
	if format != output.Default {
		return a.printJSONDocument(response.Body, nil)
	}
	if paused {
		fmt.Fprintln(a.Out, "Memory is paused. Your sessions neither see nor change your note.")
	} else {
		fmt.Fprintln(a.Out, "Memory is on again.")
	}
	return nil
}

var officerName = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

// memoryShow calls a route that answers with the note and prints it: the
// result text of a change first, then the note, its size and its state.
func (a *App) memoryShow(command *cobra.Command, route routes.Route, body any) error {
	_, client, err := a.connect(true)
	if err != nil {
		return err
	}
	route, empty, err := a.memoryRoute(command, client, route)
	if err != nil {
		return err
	}
	response, err := client.Send(command.Context(), api.Request{
		Method: route.Method, Path: route.Path, Body: body, Known: true,
	})
	if err != nil {
		return err
	}
	format, err := a.format()
	if err != nil {
		return err
	}
	if format != output.Default {
		return a.printJSONDocument(response.Body, nil)
	}
	var note memoryNote
	if err := json.Unmarshal(response.Body, &note); err != nil {
		return exit.New(exit.Failed, "the server's answer is not a note: %v", err)
	}
	if note.Result != "" {
		fmt.Fprintln(a.Out, cleanLines(note.Result))
		fmt.Fprintln(a.Out)
	}
	if !note.Available {
		reason := "it is not available"
		if note.ReasonText != nil {
			reason = *note.ReasonText
		}
		fmt.Fprintf(a.Out, "Memory is not available: %s.\n", reason)
	}
	if note.Paused {
		fmt.Fprintln(a.Out, "Memory is paused: your sessions neither see nor change this note.")
	}
	if strings.TrimSpace(note.Content) == "" {
		fmt.Fprintln(a.Out, empty)
		return nil
	}
	// Other people write a project's memory, and agents put mail into it: no
	// character of theirs may steer the terminal.
	fmt.Fprint(a.Out, cleanLines(note.Content))
	if !strings.HasSuffix(note.Content, "\n") {
		fmt.Fprintln(a.Out)
	}
	fmt.Fprintf(a.Out, "\n%d of %d lines\n", note.Used.Lines, note.Limits.Lines)
	return nil
}

// cleanLines is clean for a text of several lines.
func cleanLines(text string) string {
	lines := strings.Split(text, "\n")
	for i, line := range lines {
		lines[i] = strings.TrimRight(clean(line), " ")
	}
	return strings.Join(lines, "\n")
}

// upToArgs allows at most count arguments.
func upToArgs(count int, what string) cobra.PositionalArgs {
	return func(command *cobra.Command, args []string) error {
		if len(args) > count {
			return exit.Usagef("%s takes %s", command.CommandPath(), what)
		}
		return nil
	}
}
