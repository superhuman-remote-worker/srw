package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"unicode/utf8"

	"github.com/spf13/cobra"

	"github.com/superhuman-remote-worker/srw/cli/internal/api"
	"github.com/superhuman-remote-worker/srw/cli/internal/exit"
	"github.com/superhuman-remote-worker/srw/cli/internal/output"
	"github.com/superhuman-remote-worker/srw/cli/internal/routes"
)

// noteFields are the header fields `kb create` and `kb edit` can set.
type noteFields struct {
	noteType    string
	status      string
	description string
	properties  []string
	message     string
}

func (f *noteFields) register(command *cobra.Command) {
	flags := command.Flags()
	flags.StringVar(&f.noteType, "type", "", "What kind of note it is, e.g. plan, decision or issue")
	flags.StringVar(&f.status, "status", "", "active, resolved, superseded or archived")
	flags.StringVar(&f.description, "description", "", "One sentence that says what is in the note")
	flags.StringArrayVar(&f.properties, "set", nil, "A header field of your own, NAME=VALUE; NAME= removes it; can be repeated")
	flags.StringVar(&f.message, "message", "", "Commit message")
}

func (f *noteFields) into(command *cobra.Command, body map[string]any) error {
	for flag, value := range map[string]string{
		"type": f.noteType, "status": f.status, "description": f.description, "message": f.message,
	} {
		if command.Flags().Changed(flag) {
			body[flag] = value
		}
	}
	properties := map[string]any{}
	for _, typed := range f.properties {
		name, value, found := strings.Cut(typed, "=")
		if !found || strings.TrimSpace(name) == "" {
			return exit.Usagef("--set takes NAME=VALUE, not %q", typed)
		}
		properties[strings.TrimSpace(name)] = value
		if value == "" {
			properties[strings.TrimSpace(name)] = nil
		}
	}
	if len(properties) > 0 {
		body["properties"] = properties
	}
	return nil
}

// noteText reads the text of a note from a file or standard input.
func (a *App) noteText(file string) (string, error) {
	var data []byte
	var err error
	if file == "-" {
		if a.flags.tokenStdin {
			return "", exit.Usagef("-f - and --token-stdin both read standard input; give the text as a file")
		}
		data, err = io.ReadAll(io.LimitReader(a.In, maxManifestBytes+1))
	} else {
		data, err = readLimited(file)
	}
	if err != nil {
		return "", exit.Usagef("cannot read %s: %v", file, unwrapPath(err))
	}
	if len(data) > maxManifestBytes || !utf8.Valid(data) {
		return "", exit.Usagef("%s is not UTF-8 text of at most 1 MB", file)
	}
	return string(data), nil
}

func (a *App) knowledgeCreate() *cobra.Command {
	var fields noteFields
	var file, folder, id string
	var tags []string
	command := &cobra.Command{
		Use:   "create KB TITLE",
		Short: "Create a note",
		Long: "Create a note. Its id is made from the title. If a note has that id already, srw\n" +
			"says so and creates nothing.",
		Example: "  srw kb create Home 'Summer party' --type plan --set due=2027-06-12 -f party.md\n" +
			"  echo '- [ ] Milk' | srw kb create Home Shopping --folder knowledge/lists -f -",
		Args: exactArgs(2, "a knowledge base and a title"),
		RunE: func(command *cobra.Command, args []string) error {
			body := map[string]any{"title": args[1]}
			if err := fields.into(command, body); err != nil {
				return err
			}
			if file != "" {
				text, err := a.noteText(file)
				if err != nil {
					return err
				}
				body["body"] = text
			}
			if len(tags) > 0 {
				body["tags"] = tags
			}
			if folder != "" {
				body["folder"] = folder
			}
			if id != "" {
				body["id"] = id
			}
			return a.writeNote(command, args[0], "", routes.KnowledgeCreate, body, "created")
		},
	}
	fields.register(command)
	command.Flags().StringArrayVar(&tags, "tag", nil, "A tag; can be repeated")
	command.Flags().StringVarP(&file, "file", "f", "", "Read the text from this file, or from standard input with -")
	command.Flags().StringVar(&folder, "folder", "", "Folder for the note, e.g. knowledge/recipes")
	command.Flags().StringVar(&id, "id", "", "The note's id, instead of one made from the title")
	return command
}

func (a *App) knowledgeEdit() *cobra.Command {
	var fields noteFields
	var file, title, appended, section, oldText, newText, version string
	var tags, untag []string
	var line, all, overwrite bool
	command := &cobra.Command{
		Use:   "edit KB NOTE",
		Short: "Change the text or the fields of a note",
		Long: "Change a note. Everything you do not name stays as it is, and what somebody else\n" +
			"changed in the meantime stays too.\n\n" +
			"-f replaces the whole text. Say which version you read with --version (from\n" +
			"`srw kb get KB NOTE -o json`), or --overwrite to replace whatever is there.",
		Example: "  srw kb edit Home shopping --old '- [ ] Milk' --new '- [x] Milk' --line\n" +
			"  srw kb edit Home shopping --append '- [ ] Soap' --section Drugstore\n" +
			"  srw kb edit Home shopping --status resolved --set due=",
		Args: exactArgs(2, "a knowledge base and a note's id"),
		RunE: func(command *cobra.Command, args []string) error {
			changed := command.Flags().Changed
			body := map[string]any{}
			if err := fields.into(command, body); err != nil {
				return err
			}
			if file != "" {
				if (version == "") == !overwrite {
					return exit.Usagef("-f replaces the whole text; say which one with --version, or --overwrite")
				}
				text, err := a.noteText(file)
				if err != nil {
					return err
				}
				body["body"] = text
			}
			if version != "" {
				body["version"] = version
			}
			if overwrite {
				if file == "" || version != "" {
					return exit.Usagef("--overwrite goes with -f, and without --version")
				}
				body["version"] = "*"
			}
			if changed("old") != changed("new") {
				return exit.Usagef("--old and --new go together")
			}
			if changed("old") {
				body["edits"] = []any{map[string]any{"old": oldText, "new": newText, "whole_line": line, "all": all}}
			} else if line || all {
				return exit.Usagef("--line and --all go with --old and --new")
			}
			for flag, value := range map[string]string{"title": title, "append": appended, "section": section} {
				if changed(flag) {
					body[flag] = value
				}
			}
			if len(tags) > 0 {
				body["tags_add"] = tags
			}
			if len(untag) > 0 {
				body["tags_remove"] = untag
			}
			delete(body, "message")
			if len(body) == 0 || (len(body) == 1 && body["version"] != nil) {
				return exit.Usagef("say what to change; the flags are in `srw kb edit --help`")
			}
			if fields.message != "" {
				body["message"] = fields.message
			}
			return a.writeNote(command, args[0], args[1], routes.KnowledgeChange, body, "changed")
		},
	}
	fields.register(command)
	flags := command.Flags()
	flags.StringVar(&title, "title", "", "New title")
	flags.StringVar(&oldText, "old", "", "Text to replace; it must stand in the note once")
	flags.StringVar(&newText, "new", "", "What to put in its place")
	flags.BoolVar(&line, "line", false, "--old and --new are complete lines; an empty --new removes the line")
	flags.BoolVar(&all, "all", false, "Replace --old everywhere")
	flags.StringVar(&appended, "append", "", "Text for the end of the note, on a line of its own")
	flags.StringVar(&section, "section", "", "A heading: --append goes to the end of its section")
	flags.StringArrayVar(&tags, "tag", nil, "Add this tag; can be repeated")
	flags.StringArrayVar(&untag, "untag", nil, "Remove this tag; can be repeated")
	flags.StringVarP(&file, "file", "f", "", "Replace the whole text with this file, or standard input with -")
	flags.StringVar(&version, "version", "", "Change it only if it still is this version")
	flags.BoolVar(&overwrite, "overwrite", false, "With -f: replace whatever text is there")
	return command
}

func (a *App) knowledgeRemove() *cobra.Command {
	var yes bool
	var version string
	command := &cobra.Command{
		Use:     "rm KB NOTE",
		Aliases: []string{"delete"},
		Short:   "Delete a note",
		Long: "Delete a note. On a terminal srw asks first; elsewhere it needs --yes. The text\n" +
			"stays in the history of the knowledge base's repository.",
		Args: exactArgs(2, "a knowledge base and a note's id"),
		RunE: func(command *cobra.Command, args []string) error {
			if !yes {
				if err := a.confirm(fmt.Sprintf("Delete the note %q in %s?", args[1], args[0])); err != nil {
					return err
				}
			}
			_, client, err := a.connect(true)
			if err != nil {
				return err
			}
			base, err := a.resolveBase(command.Context(), client, args[0])
			if err != nil {
				return err
			}
			request := api.Request{
				Method: routes.KnowledgeDelete.Method, Path: notePath(routes.KnowledgeDelete, base, args[1]), Known: true,
			}
			if version != "" {
				request.Header = http.Header{"If-Match": {`"` + version + `"`}}
			}
			response, err := client.Send(command.Context(), request)
			if err != nil {
				return err
			}
			return a.printWritten(response.Body, "deleted")
		},
	}
	command.Flags().BoolVarP(&yes, "yes", "y", false, "Do not ask")
	command.Flags().StringVar(&version, "version", "", "Delete it only if it still is this version")
	return command
}

func notePath(route routes.Route, base, note string) string {
	note = strings.TrimPrefix(note, "note/")
	return strings.NewReplacer("{kb_id}", base, "{note_id}", url.PathEscape(note)).Replace(route.Path)
}

// writeNote sends a change and prints what became of it. A change whose
// answer is lost is sent again with the same key, which cannot do it twice.
func (a *App) writeNote(command *cobra.Command, kb, note string, route routes.Route, body map[string]any, done string) error {
	ctx := command.Context()
	_, client, err := a.connect(true)
	if err != nil {
		return err
	}
	base, err := a.resolveBase(ctx, client, kb)
	if err != nil {
		return err
	}
	key, err := newIdempotencyKey()
	if err != nil {
		return err
	}
	body["idempotency_key"] = key
	request := api.Request{Method: route.Method, Path: notePath(route, base, note), Body: body, Known: true}
	response, err := a.sendUntilAnswered(ctx, client, request)
	if err != nil {
		return err
	}
	return a.printWritten(response.Body, done)
}

// sendUntilAnswered repeats a request that carries an idempotency key while
// its answer is lost.
func (a *App) sendUntilAnswered(ctx context.Context, client *api.Client, request api.Request) (*api.Response, error) {
	response, err := client.Send(ctx, request)
	var lost *exit.Error
	if err == nil || !errors.As(err, &lost) || lost.Code != exit.Unknown {
		return response, err
	}
	fmt.Fprintf(a.Err, "The answer did not arrive (%s). Asking again.\n", lost.Message)
	for _, pause := range createPauses {
		if err := a.sleep(ctx, pause); err != nil {
			return nil, err
		}
		response, err := client.Send(ctx, request)
		var again *exit.Error
		if err == nil || !errors.As(err, &again) || (again.Code != exit.Unknown && !again.Away) {
			return response, err
		}
	}
	lost.Hint = "the change may have been made; look at the note before you try again"
	return nil, lost
}

func (a *App) printWritten(raw []byte, done string) error {
	format, err := a.format()
	if err != nil {
		return err
	}
	if format == output.JSON || format == output.YAML {
		return output.Document(a.Out, format, raw)
	}
	var note struct {
		ID      string `json:"id"`
		Path    string `json:"path"`
		Already bool   `json:"already_applied"`
	}
	if err := json.Unmarshal(raw, &note); err != nil || note.ID == "" {
		return exit.New(exit.Unknown, "the server answered, but not with a note; look at `srw kb list`")
	}
	if format == output.Name {
		fmt.Fprintln(a.Out, "note/"+note.ID)
		return nil
	}
	if note.Already {
		done = "said so already"
	}
	fmt.Fprintf(a.Out, "note/%s %s (%s)\n", note.ID, done, note.Path)
	return nil
}
