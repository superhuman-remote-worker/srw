package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path"
	"regexp"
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
	knowledgeKeyFlag(command)
	flags := command.Flags()
	flags.StringVar(&f.noteType, "type", "", "What kind of note it is, e.g. plan, decision or issue")
	flags.StringVar(&f.status, "status", "", "active, resolved, superseded or archived")
	flags.StringVar(&f.description, "description", "", "One sentence that says what is in the note")
	flags.StringArrayVar(&f.properties, "set", nil, "A header field of your own, NAME=VALUE; NAME= removes it; can be repeated")
	flags.StringVar(&f.message, "message", "", "Commit message")
}

func knowledgeKeyFlag(command *cobra.Command) {
	command.Flags().String("idempotency-key", "", "Repeat the same change with this key to recover a lost answer (default: a new key per run)")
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
			if changed("version") {
				body["version"] = version
			}
			if overwrite {
				if file == "" || changed("version") {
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

func (a *App) knowledgeMove() *cobra.Command {
	var noLinks bool
	var message, version string
	command := &cobra.Command{
		Use:   "mv KB NOTE_OR_PATH PATH",
		Short: "Move or rename a note or file and update its links",
		Long: "Give a note id or a path starting with knowledge/. End the destination with /\n" +
			"to keep the file name. You can leave out knowledge/ on the destination.\n" +
			"With a note id you can also leave out .md. The note keeps its id.\n" +
			"Links are updated in the same commit unless you give --no-links.",
		Example: "  srw kb mv Home shopping lists/\n" +
			"  srw kb mv Home shopping lists/groceries --message 'Rename the shopping list'\n" +
			"  srw kb mv Garden knowledge/bowl.png pictures/",
		Args: exactArgs(3, "a knowledge base, a note id or file path and the new path"),
		RunE: func(command *cobra.Command, args []string) error {
			to := args[2]
			if strings.TrimSpace(to) == "" || strings.HasPrefix(to, "/") {
				return exit.Usagef("give a path within knowledge/, e.g. lists/shopping.md")
			}
			if !strings.HasPrefix(to, "knowledge/") {
				to = "knowledge/" + to
			}
			body := map[string]any{}
			route := routes.KnowledgeChange
			if strings.HasPrefix(args[1], "knowledge/") {
				if command.Flags().Changed("version") && !knowledgeVersion(version) {
					return exit.Usagef("--version needs the version you read")
				}
				route = routes.KnowledgeMoveFile
				if strings.HasSuffix(to, "/") {
					to += path.Base(args[1])
				}
				body["to"] = to
			} else if strings.HasSuffix(to, "/") {
				body["folder"] = strings.TrimSuffix(to, "/")
			} else {
				if !strings.HasSuffix(to, ".md") {
					to += ".md"
				}
				body["path"] = to
			}
			if noLinks {
				body["update_links"] = false
			}
			if command.Flags().Changed("message") {
				body["message"] = message
			}
			if command.Flags().Changed("version") {
				body["version"] = version
			}
			return a.writeNote(command, args[0], args[1], route, body, "moved")
		},
	}
	knowledgeKeyFlag(command)
	flags := command.Flags()
	flags.BoolVar(&noLinks, "no-links", false, "Leave all links as they are")
	flags.StringVar(&message, "message", "", "Commit message")
	flags.StringVar(&version, "version", "", "Move it only if it still is this version")
	return command
}

func (a *App) knowledgeRemove() *cobra.Command {
	var yes bool
	var version string
	command := &cobra.Command{
		Use:     "rm KB NOTE_OR_PATH",
		Aliases: []string{"delete"},
		Short:   "Delete a note or file",
		Long: "Give a note id or a path starting with knowledge/. On a terminal srw asks\n" +
			"first. Elsewhere it needs --yes. The contents stay in Git history.",
		Example: "  srw kb rm Garden knowledge/pictures/bowl.png --yes --json",
		Args:    exactArgs(2, "a knowledge base and a note id or file path"),
		RunE: func(command *cobra.Command, args []string) error {
			if command.Flags().Changed("version") && !knowledgeVersion(version) {
				return exit.Usagef("--version needs the version you read")
			}
			route, kind := routes.KnowledgeDelete, "note"
			if strings.HasPrefix(args[1], "knowledge/") {
				route, kind = routes.KnowledgeDeleteFile, "file"
			}
			if !yes {
				if err := a.confirm(fmt.Sprintf("Delete the %s %q in %s?", kind, args[1], args[0])); err != nil {
					return err
				}
			}
			client, request, err := a.knowledgeRequest(command.Context(), route, args[0], args[1])
			if err != nil {
				return err
			}
			if version != "" {
				request.Header = http.Header{"If-Match": {`"` + version + `"`}}
			}
			response, err := a.sendKnowledgeWrite(command.Context(), client, request)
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

func (a *App) writeNote(command *cobra.Command, kb, note string, route routes.Route, body map[string]any, done string) error {
	if body["version"] == "" {
		return exit.Usagef("--version needs the version you read")
	}
	return a.writeKnowledge(command, route, kb, note, body, func(raw []byte) error {
		return a.printWritten(raw, done)
	})
}

var plainKey = regexp.MustCompile(`^[a-zA-Z0-9._-]+$`)

// Keep the key until we have a usable answer, even when srw chose it.
func (a *App) writeKnowledge(command *cobra.Command, route routes.Route, kb, note string, body map[string]any, print func([]byte) error) error {
	ctx := command.Context()
	if command.Flags().Changed("idempotency-key") {
		body["idempotency_key"] = command.Flag("idempotency-key").Value.String()
	}
	key, _ := body["idempotency_key"].(string)
	if body["idempotency_key"] != nil && (key == "" || utf8.RuneCountInString(key) > 200) {
		return exit.Usagef("an idempotency key has 1 to 200 characters")
	}
	client, request, err := a.knowledgeRequest(ctx, route, kb, note)
	if err != nil {
		return err
	}
	if route == routes.KnowledgeBatch && batchNeedsFiles(body) {
		if err := a.requireKnowledgeFiles(ctx, client); err != nil {
			return err
		}
	}
	request.Reads = body["dry_run"] == true
	if !request.Reads && key == "" {
		key, err = newIdempotencyKey()
		if err != nil {
			return err
		}
		body["idempotency_key"] = key
	}
	request.Body = body
	response, err := a.sendKnowledgeWrite(ctx, client, request)
	if err == nil {
		err = print(response.Body)
	}
	var lost *exit.Error
	if errors.As(err, &lost) && lost.Code == exit.Unknown {
		key = client.Redact(key)
		lost.IdempotencyKey = key
		if !plainKey.MatchString(key) {
			key = fmt.Sprintf("set to %q", key)
		}
		lost.WithHint("repeat the same command with the same input and --idempotency-key %s", key)
	}
	return err
}

// The server distinguishes a lost commit reply from an ordinary outage in the message.
func (a *App) sendKnowledgeWrite(ctx context.Context, client *api.Client, request api.Request) (*api.Response, error) {
	response, err := client.Send(ctx, request)
	var lost *exit.Error
	if request.Reads || !errors.As(err, &lost) {
		return response, err
	}
	if lost.Status == http.StatusServiceUnavailable && lost.ErrCode == "storage_unavailable" &&
		(strings.Contains(lost.Message, "may have been written") || strings.Contains(lost.Message, "idempotency key is still at work")) {
		lost.Code = exit.Unknown
	}
	if lost.Code != exit.Unknown || request.Method == http.MethodPut || request.Method == http.MethodDelete {
		return response, err
	}
	if !a.errorsAsJSON() {
		fmt.Fprintln(a.Err, "The change may have been written. Asking again with the same key.")
	}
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
	return nil, lost
}

func (a *App) printWritten(raw []byte, done string) error {
	format, err := a.format()
	if err != nil {
		return err
	}
	var answer struct {
		ID      string            `json:"id"`
		Kind    string            `json:"kind"`
		Path    string            `json:"path"`
		Already bool              `json:"already_applied"`
		Links   []json.RawMessage `json:"links_updated"`
	}
	if err := json.Unmarshal(raw, &answer); err != nil ||
		(answer.ID == "" && (answer.Path == "" || answer.Kind != "file" && done != "deleted")) {
		return exit.New(exit.Unknown, "the change may have been written. Check the knowledge base")
	}
	if done == "moved" && (answer.Path == "" || answer.Links == nil) {
		return exit.New(exit.Unknown, "the move's answer is incomplete. Check the file and its links")
	}
	if format == output.JSON || format == output.YAML {
		return output.Document(a.Out, format, raw)
	}
	name := "note/" + clean(answer.ID)
	location := " (" + clean(answer.Path) + ")"
	if answer.Kind == "file" || answer.ID == "" {
		name, location = "file/"+clean(answer.Path), ""
	}
	if format == output.Name {
		fmt.Fprintln(a.Out, name)
		return nil
	}
	if done == "moved" {
		if answer.ID != "" {
			name += " now at " + clean(answer.Path)
		}
		fmt.Fprintf(a.Out, "%s, links updated in %s\n", name, count(len(answer.Links), "file", "files"))
		return nil
	}
	if answer.Already {
		done = "said so already"
		if answer.Kind == "file" {
			done = "already applied"
		}
	}
	fmt.Fprintf(a.Out, "%s %s%s\n", name, done, location)
	return nil
}
