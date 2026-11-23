package cmd

import (
	"encoding/json"
	"fmt"
	"net/url"
	"strconv"
	"strings"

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
		Short: "Read and change your personal memory note",
		Long: "Your sessions keep a short note about you: who you are, how you want things\n" +
			"done, what is at stake now, and where things are. It lives in your personal\n" +
			"vault as memory/MEMORY.md, and these commands change it line by line, the same\n" +
			"way your sessions do. A line is named by a few words that occur in it.\n\n" +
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
	add.Flags().StringVar(&section, "section", "", "The heading: about, how, stakes or where (default how)")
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
			if len(args) == 1 {
				path := strings.Replace(routes.MemoryVersion.Path, "{commit}", url.PathEscape(args[0]), 1)
				response, err := client.Send(command.Context(), api.Request{Method: routes.MemoryVersion.Method, Path: path, Known: true})
				if err != nil {
					return err
				}
				return a.printJSONDocument(response.Body, nil)
			}
			if page < 1 {
				return exit.Usagef("--page starts at 1")
			}
			response, err := client.Send(command.Context(), api.Request{
				Method: routes.MemoryHistory.Method, Path: routes.MemoryHistory.Path,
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
	command.AddCommand(list, add, edit, remove, pause, unpause, history, restore, clear, project)
	return command
}

// memorySection turns a short or full section name into the server's.
func memorySection(typed string) (string, error) {
	short := map[string]string{
		"about": memorySections[0], "how": memorySections[1],
		"stakes": memorySections[2], "where": memorySections[3],
	}
	if full, ok := short[strings.ToLower(typed)]; ok {
		return full, nil
	}
	for _, full := range memorySections {
		if strings.EqualFold(typed, full) {
			return full, nil
		}
	}
	return "", exit.Usagef("%q is not a section; use about, how, stakes or where", typed)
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

// memoryShow calls a route that answers with the note and prints it: the
// result text of a change first, then the note, its size and its state.
func (a *App) memoryShow(command *cobra.Command, route routes.Route, body any) error {
	_, client, err := a.connect(true)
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
		fmt.Fprintln(a.Out, note.Result)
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
		fmt.Fprintln(a.Out, "Your note is empty.")
		return nil
	}
	fmt.Fprint(a.Out, note.Content)
	if !strings.HasSuffix(note.Content, "\n") {
		fmt.Fprintln(a.Out)
	}
	fmt.Fprintf(a.Out, "\n%d of %d lines\n", note.Used.Lines, note.Limits.Lines)
	return nil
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
