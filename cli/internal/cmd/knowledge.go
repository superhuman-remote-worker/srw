package cmd

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/spf13/cobra"

	"github.com/superhuman-remote-worker/srw/cli/internal/api"
	"github.com/superhuman-remote-worker/srw/cli/internal/exit"
	"github.com/superhuman-remote-worker/srw/cli/internal/output"
	"github.com/superhuman-remote-worker/srw/cli/internal/routes"
)

// noteFilters are the filters `kb list` and `kb search` share.
type noteFilters struct {
	types      []string
	statuses   []string
	tags       []string
	allTags    bool
	folder     string
	properties []string
}

func (f *noteFilters) register(command *cobra.Command) {
	flags := command.Flags()
	flags.StringArrayVar(&f.types, "type", nil, "Only notes of this type; can be repeated")
	flags.StringArrayVar(&f.statuses, "status", nil, "Only notes with this status: active, resolved, superseded or archived; can be repeated")
	flags.StringArrayVar(&f.tags, "tag", nil, "Only notes with this tag; repeated, any of them")
	flags.BoolVar(&f.allTags, "all-tags", false, "With several --tag: only notes that have all of them")
	flags.StringVar(&f.folder, "folder", "", "Only paths that start with this, e.g. knowledge/recipes/")
	flags.StringArrayVar(&f.properties, "property", nil, "Only notes with this header field: NAME=VALUE, NAME>=VALUE, NAME<=VALUE, or NAME; can be repeated")
}

// property is one --property: a name, a comparison and a value.
type property struct{ name, operator, value string }

func (f *noteFilters) parsed() ([]property, error) {
	found := make([]property, 0, len(f.properties))
	for _, typed := range f.properties {
		item := property{name: typed, operator: "exists", value: "true"}
		for _, sign := range []struct{ text, operator string }{{">=", "gte"}, {"<=", "lte"}, {"=", ""}} {
			if name, value, ok := strings.Cut(typed, sign.text); ok {
				item = property{name: name, operator: sign.operator, value: value}
				break
			}
		}
		item.name = strings.TrimSpace(item.name)
		if item.name == "" {
			return nil, exit.Usagef("--property %q names no field", typed)
		}
		found = append(found, item)
	}
	return found, nil
}

func (f *noteFilters) query() (url.Values, error) {
	query := url.Values{"type": f.types, "status": f.statuses, "tag": f.tags}
	if f.allTags {
		query.Set("tag_mode", "all")
	}
	if f.folder != "" {
		query.Set("path_prefix", f.folder)
	}
	properties, err := f.parsed()
	if err != nil {
		return nil, err
	}
	for _, item := range properties {
		name := "property." + item.name
		if item.operator != "" {
			name += "." + item.operator
		}
		query.Add(name, item.value)
	}
	return query, nil
}

func (f *noteFilters) body() (map[string]any, error) {
	body := map[string]any{}
	for name, values := range map[string][]string{"type": f.types, "status": f.statuses, "tag": f.tags} {
		if len(values) > 0 {
			body[name] = values
		}
	}
	if f.allTags {
		body["tag_mode"] = "all"
	}
	if f.folder != "" {
		body["path_prefix"] = f.folder
	}
	parsed, err := f.parsed()
	if err != nil {
		return nil, err
	}
	properties := map[string]any{}
	for _, item := range parsed {
		conditions, ranged := properties[item.name].(map[string]any)
		if _, asked := properties[item.name]; asked && (item.operator == "" || !ranged) {
			return nil, exit.Usagef("--property %s is given twice", item.name)
		}
		if item.operator == "" {
			properties[item.name] = item.value
			continue
		}
		if !ranged {
			conditions = map[string]any{}
			properties[item.name] = conditions
		}
		conditions[item.operator] = item.value
	}
	if len(properties) > 0 {
		body["properties"] = properties
	}
	return body, nil
}

func (a *App) knowledgeCommand() *cobra.Command {
	command := &cobra.Command{
		Use:     "kb",
		Aliases: []string{"knowledge"},
		Short:   "Work with notes and files in knowledge bases",
		Long: "Name a knowledge base by its name or id. A project stores notes and other\n" +
			"files in Git. You can also read notes from a connected knowledge base.\n\n" +
			"The token needs knowledge:read to read and knowledge:write to make changes.\n" +
			"For one knowledge base use knowledge:read:ID or knowledge:write:ID.",
	}
	command.PersistentFlags().BoolVar(&a.flags.json, "json", false, "Print the result as JSON")
	command.AddCommand(
		a.knowledgeFiles(), a.knowledgeDownload(), a.knowledgeUpload(),
		a.knowledgeList(), a.knowledgeGet(), a.knowledgeSearch(),
		a.knowledgeCreate(), a.knowledgeEdit(), a.knowledgeMove(), a.knowledgeRemove(), a.knowledgeBatch(),
		a.knowledgeHistory(), a.knowledgeRestore(), a.knowledgeDeleted(),
	)
	return command
}

func (a *App) knowledgeList() *cobra.Command {
	var filters noteFilters
	var table getFlags
	var sort string
	var limit int
	command := &cobra.Command{
		Use:   "list [KB]",
		Short: "List your knowledge bases, or the notes of one",
		Example: "  srw kb list\n" +
			"  srw kb list Home --tag family --sort title\n" +
			"  srw kb list Home --type plan --property 'due<=2027-01-31' --sort property.due",
		Args: upToArgs(1, "at most one knowledge base"),
		RunE: func(command *cobra.Command, args []string) error {
			format, err := a.format()
			if err != nil {
				return err
			}
			if len(args) == 0 {
				for _, name := range []string{"type", "status", "tag", "all-tags", "folder", "property", "sort", "limit"} {
					if command.Flags().Changed(name) {
						return exit.Usagef("--%s chooses notes; name the knowledge base as well", name)
					}
				}
				_, client, err := a.connect(true)
				if err != nil {
					return err
				}
				bases, err := a.listBases(command.Context(), client)
				if err != nil {
					return err
				}
				columns := []column{{"NAME", "name"}, {"KIND", "kind"}, {"ROLE", "role"}, {"NOTES", "notes"}, {"STATE", "state"}, {"ID", "id"}}
				kindName := "knowledge base"
				if format == output.Name {
					kindName = "kb"
				}
				return a.printRows(format, kindName, bases, columns, "id", false, table)
			}
			query, err := filters.query()
			if err != nil {
				return err
			}
			if sort != "" {
				field, order, _ := strings.Cut(sort, ":")
				query.Set("sort", field)
				if order != "" {
					query.Set("order", order)
				}
			}
			notes, err := a.knowledgePages(command.Context(), routes.KnowledgeNotes, args[0], "", query, limit)
			if err != nil {
				return err
			}
			columns := []column{{"NOTE", "id"}, {"TITLE", "title"}, {"TYPE", "type"}, {"STATUS", "status"}, {"MODIFIED", "modified_at"}}
			return a.printRows(format, "note", notes, columns, "id", false, table)
		},
	}
	filters.register(command)
	command.Flags().StringVar(&sort, "sort", "", "modified_at, created_at, title, path or property.NAME; add :asc or :desc")
	command.Flags().IntVar(&limit, "limit", 0, "At most this many notes (default all)")
	command.Flags().BoolVar(&table.noHeaders, "no-headers", false, "Leave the table's header line out")
	command.Flags().BoolVar(&table.noTrunc, "no-trunc", false, "Print ids in full on a terminal as well")
	return command
}

func (a *App) knowledgeGet() *cobra.Command {
	return &cobra.Command{
		Use:   "get KB NOTE",
		Short: "Print the text of a note",
		Long: "Print the text of a note, without its header. -o json or -o yaml prints the note\n" +
			"with its header fields, version, links and index state.",
		Example: "  srw kb get Home shopping\n  srw kb get Home shopping -o json",
		Args:    exactArgs(2, "a knowledge base and a note's id"),
		RunE: func(command *cobra.Command, args []string) error {
			return a.showNote(command.Context(), args[0], args[1], url.Values{"include": {"links"}})
		},
	}
}

func (a *App) showNote(ctx context.Context, kb, note string, query url.Values) error {
	format, err := a.format()
	if err != nil {
		return err
	}
	client, request, err := a.knowledgeRequest(ctx, routes.KnowledgeNote, kb, note)
	if err != nil {
		return err
	}
	request.Query = query
	response, err := client.Send(ctx, request)
	if err != nil {
		return err
	}
	var answer struct {
		Body   string `json:"body"`
		Commit string `json:"commit"`
	}
	if err := json.Unmarshal(response.Body, &answer); err != nil {
		return exit.New(exit.Failed, "%s did not answer a note", request.Path)
	}
	// Older servers ignore the commit and return today's note.
	if commit := query.Get("commit"); commit != "" && !strings.EqualFold(answer.Commit, commit) {
		return exit.New(exit.Failed, "the server did not return the note at commit %s", commit).
			WithHint("check that the server supports note history")
	}
	switch format {
	case output.Name:
		fmt.Fprintln(a.Out, "note/"+strings.TrimPrefix(note, "note/"))
		return nil
	case output.JSON, output.YAML:
		return output.Document(a.Out, format, response.Body)
	}
	_, err = fmt.Fprintln(a.Out, strings.TrimSuffix(answer.Body, "\n"))
	return err
}

// knowledgeHit is the part of a search hit the text output shows.
type knowledgeHit struct {
	Note struct {
		ID    string `json:"id"`
		KB    string `json:"kb_id"`
		Title string `json:"title"`
		Type  string `json:"type"`
	} `json:"note"`
	Section *string `json:"section"`
	Snippet string  `json:"snippet"`
	Line    *int    `json:"line"`
	Text    string  `json:"text"`
}

func (a *App) knowledgeSearch() *cobra.Command {
	var filters noteFilters
	var bases, kinds []string
	var mode string
	var limit int
	command := &cobra.Command{
		Use:   "search TEXT",
		Short: "Search notes and files",
		Long: "Search by meaning and words, as the agents do. With --mode words only words\n" +
			"count; --mode exact finds a text and --mode regex a regular expression, both line\n" +
			"by line and in any upper or lower case. Without --status only active notes are\n" +
			"searched, and without --kb every knowledge base you can reach.\n" +
			"Files match paths and link labels. With a picture model, hybrid search also\n" +
			"finds pictures by what they show. Up to five files appear beside the notes.\n" +
			"Use --kind file to apply --limit to files and include weaker picture matches.",
		Example: "  srw kb search 'how do we renew certificates'\n" +
			"  srw kb search --kb Home --mode exact -- '- [ ]'\n" +
			"  srw kb search --tag recipe --mode words soup\n" +
			"  srw kb search --kind file receipts",
		Args: exactArgs(1, "the text to search for, in quotes when it has spaces"),
		RunE: func(command *cobra.Command, args []string) error {
			format, err := a.format()
			if err != nil {
				return err
			}
			switch mode {
			case "hybrid", "words", "exact", "regex":
			default:
				return exit.Usagef("--mode is hybrid, words, exact or regex, not %q", mode)
			}
			_, client, err := a.connect(true)
			if err != nil {
				return err
			}
			body, err := filters.body()
			if err != nil {
				return err
			}
			body["query"], body["mode"], body["limit"] = args[0], mode, limit
			if len(kinds) > 0 {
				for _, kind := range kinds {
					if kind != "note" && kind != "file" {
						return exit.Usagef("--kind is note or file, not %q", kind)
					}
				}
				info, err := a.serverVersion(command.Context(), client)
				if err != nil {
					return err
				}
				if info == nil || !slices.Contains(info.KnowledgeAPI, "pictures") {
					return exit.New(exit.Failed, "this server is too old for --kind")
				}
				body["kind"] = kinds
			}
			if len(bases) > 0 {
				ids := make([]string, 0, len(bases))
				for _, wanted := range bases {
					id, err := a.resolveBase(command.Context(), client, wanted)
					if err != nil {
						return err
					}
					ids = append(ids, id)
				}
				body["bases"] = ids
			}
			request := api.Request{
				Method: routes.KnowledgeSearch.Method, Path: routes.KnowledgeSearch.Path,
				Body: body, Known: true, Reads: routes.KnowledgeSearch.Reads(),
			}
			response, err := client.Do(command.Context(), request)
			if err != nil {
				return err
			}
			if len(kinds) > 0 && fieldRefused(response.Status, response.Body, "kind") {
				return exit.New(exit.Failed, "this server is too old for --kind")
			}
			if err := client.StatusError(request, response); err != nil {
				return err
			}
			return a.printHits(format, response.Body)
		},
	}
	filters.register(command)
	command.Flags().StringArrayVar(&kinds, "kind", nil, "Search note or file, or repeat for both (the default)")
	command.Flags().StringArrayVar(&bases, "kb", nil, "Search this knowledge base, by name or id; can be repeated")
	command.Flags().StringVar(&mode, "mode", "hybrid", "hybrid, words, exact or regex")
	command.Flags().IntVar(&limit, "limit", 20, "At most this many hits, up to 50")
	return command
}

func (a *App) printHits(format output.Format, raw []byte) error {
	var answer struct {
		Hits  []knowledgeHit `json:"hits"`
		Files []struct {
			Path  string `json:"path"`
			Size  *int64 `json:"size"`
			Links struct {
				Incoming []struct {
					ID    string `json:"id"`
					Label string `json:"label"`
				} `json:"incoming"`
			} `json:"links"`
		} `json:"files"`
		Notice       *string  `json:"notice"`
		FilesNotice  *string  `json:"files_notice"`
		PendingFiles int      `json:"pending_files"`
		Unknown      []string `json:"unknown_properties"`
		Total        int      `json:"total"`
	}
	if err := json.Unmarshal(raw, &answer); err != nil {
		return exit.New(exit.Failed, "%s did not answer search hits", routes.KnowledgeSearch.Path)
	}
	// A person and a script both need to know when less was searched.
	if answer.Notice != nil {
		fmt.Fprintf(a.Err, "note: %s.\n", *answer.Notice)
	}
	if answer.FilesNotice != nil {
		fmt.Fprintf(a.Err, "note: %s.\n", clean(*answer.FilesNotice))
	}
	if answer.PendingFiles == 1 {
		fmt.Fprintln(a.Err, "1 picture is not ready yet.")
	} else if answer.PendingFiles > 1 {
		fmt.Fprintf(a.Err, "%d pictures are not ready yet.\n", answer.PendingFiles)
	}
	a.warnUnknownFields(answer.Unknown)
	switch format {
	case output.JSON, output.YAML:
		return output.Document(a.Out, format, raw)
	case output.Name:
		for _, hit := range answer.Hits {
			fmt.Fprintln(a.Out, "note/"+hit.Note.ID)
		}
		for _, file := range answer.Files {
			fmt.Fprintln(a.Out, "file/"+file.Path)
		}
		return nil
	}
	if len(answer.Hits) == 0 && len(answer.Files) == 0 {
		fmt.Fprintln(a.Err, "No matches.")
		return nil
	}
	for _, hit := range answer.Hits {
		if hit.Snippet == "" && hit.Text != "" {
			line := ""
			if hit.Line != nil {
				line = strconv.Itoa(*hit.Line)
			}
			fmt.Fprintf(a.Out, "%s:%s: %s\n", hit.Note.ID, line, hit.Text)
			continue
		}
		fmt.Fprintf(a.Out, "%s  %s (%s)\n", hit.Note.ID, hit.Note.Title, hit.Note.Type)
		fmt.Fprintf(a.Out, "    %s\n", strings.Join(strings.Fields(hit.Snippet), " "))
	}
	if len(answer.Files) > 0 {
		fmt.Fprintln(a.Out, "Files:")
		for _, file := range answer.Files {
			var notes []string
			var label string
			for _, note := range file.Links.Incoming {
				if label == "" {
					label = note.Label
				}
				notes = append(notes, clean(note.ID))
			}
			line := "  " + clean(file.Path)
			if label != "" {
				line += " — \"" + clean(label) + "\""
			}
			if file.Size != nil {
				line += fmt.Sprintf(" (%d bytes)", *file.Size)
			}
			if len(notes) > 0 {
				line += ", shown in " + strings.Join(notes, ", ")
			}
			fmt.Fprintln(a.Out, line)
		}
	}
	if rest := answer.Total - len(answer.Hits); rest > 0 {
		fmt.Fprintf(a.Err, "%d more matching lines; raise --limit or narrow the search.\n", rest)
	}
	return nil
}

func (a *App) warnUnknownFields(names []string) {
	if len(names) > 0 {
		fmt.Fprintf(a.Err, "warning: no note has the field %s\n", strings.Join(names, ", "))
	}
}

func (a *App) listBases(ctx context.Context, client *api.Client) ([]row, error) {
	var answer struct {
		Bases []json.RawMessage `json:"bases"`
	}
	request := api.Request{Method: routes.KnowledgeBases.Method, Path: routes.KnowledgeBases.Path, Known: true}
	if err := client.JSON(ctx, request, &answer); err != nil {
		return nil, err
	}
	return decodeRows(answer.Bases), nil
}

// resolveBase is the id of a knowledge base named by id or by name.
func (a *App) resolveBase(ctx context.Context, client *api.Client, wanted string) (string, error) {
	wanted = strings.TrimPrefix(wanted, "kb/")
	if isUUID(wanted) {
		return strings.ToLower(wanted), nil
	}
	bases, err := a.listBases(ctx, client)
	if err != nil {
		return "", err
	}
	found := match(bases, wanted, "id", "name")
	switch len(found) {
	case 1:
		return found[0].text("id"), nil
	case 0:
		return "", exit.New(exit.NotFound, "there is no knowledge base %q", wanted).
			WithHint("`srw kb list` lists the ones you can reach")
	}
	ids := make([]string, 0, len(found))
	for _, base := range found {
		ids = append(ids, base.text("id"))
	}
	return "", exit.Usagef("%q names %d knowledge bases: %s", wanted, len(found), strings.Join(ids, ", ")).
		WithHint("use the id instead of the name")
}

func (a *App) requireKnowledgeFiles(ctx context.Context, client *api.Client) error {
	info, err := a.serverVersion(ctx, client)
	if err != nil {
		return err
	}
	if info == nil || !slices.Contains(info.KnowledgeAPI, "files") {
		return exit.New(exit.Failed, "this server does not support knowledge base files").
			WithHint("use a server that lists files in knowledge_api at /api/version")
	}
	return nil
}

// The client escapes the whole path. A note id must stay one path segment.
func (a *App) knowledgeRequest(ctx context.Context, route routes.Route, kb, note string) (*api.Client, api.Request, error) {
	byPath := strings.Contains(route.Path, "{path:path}")
	if byPath {
		if err := checkKnowledgePath(note); err != nil {
			return nil, api.Request{}, err
		}
	} else {
		note = strings.TrimPrefix(note, "note/")
	}
	if strings.Contains(route.Path, "{note_id}") && (note == "" || note == "." || note == ".." || strings.Contains(note, "/")) {
		return nil, api.Request{}, exit.Usagef("give the note's id, not a path")
	}
	_, client, err := a.connect(true)
	if err != nil {
		return nil, api.Request{}, err
	}
	if byPath || route == routes.KnowledgeFiles {
		if err := a.requireKnowledgeFiles(ctx, client); err != nil {
			return nil, api.Request{}, err
		}
	}
	base, err := a.resolveBase(ctx, client, kb)
	if err != nil {
		return nil, api.Request{}, err
	}
	path := strings.NewReplacer("{kb_id}", base, "{note_id}", note, "{path:path}", note).Replace(route.Path)
	return client, api.Request{Method: route.Method, Path: path, Known: true}, nil
}

// knowledgePages follows the cursor until the requested number of rows or the last page.
func (a *App) knowledgePages(ctx context.Context, route routes.Route, kb, note string, query url.Values, limit int) ([]row, error) {
	if limit < 0 {
		return nil, exit.Usagef("--limit cannot be negative")
	}
	client, request, err := a.knowledgeRequest(ctx, route, kb, note)
	if err != nil {
		return nil, err
	}
	page := 500
	switch route {
	case routes.KnowledgeVersions:
		page = 50
	case routes.KnowledgeDeleted:
		page = 200
	}
	request.Query = query
	var rows []row
	for {
		size := page
		if limit > 0 {
			size = min(page, limit-len(rows))
		}
		query.Set("limit", strconv.Itoa(size))
		var answer struct {
			Notes    []json.RawMessage `json:"notes"`
			Versions []json.RawMessage `json:"versions"`
			Cursor   string            `json:"cursor"`
			Unknown  []string          `json:"unknown_properties"`
		}
		if err := client.JSON(ctx, request, &answer); err != nil {
			return nil, err
		}
		items := answer.Notes
		if route == routes.KnowledgeVersions {
			items = answer.Versions
		}
		if items == nil {
			return nil, exit.New(exit.Failed, "%s did not answer a list", request.Path)
		}
		if rows == nil {
			a.warnUnknownFields(answer.Unknown)
		}
		rows = append(rows, decodeRows(items)...)
		if limit > 0 && len(rows) >= limit {
			return rows[:limit], nil
		}
		if answer.Cursor == "" {
			return rows, nil
		}
		if answer.Cursor == query.Get("cursor") {
			return nil, exit.New(exit.Failed, "%s returned the same cursor twice", request.Path)
		}
		query.Set("cursor", answer.Cursor)
	}
}
