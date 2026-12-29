package cmd

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"unicode/utf8"

	"github.com/spf13/cobra"
	"go.yaml.in/yaml/v3"

	"github.com/superhuman-remote-worker/srw/cli/internal/exit"
	"github.com/superhuman-remote-worker/srw/cli/internal/output"
	"github.com/superhuman-remote-worker/srw/cli/internal/routes"
)

func (a *App) knowledgeBatch() *cobra.Command {
	var file, message string
	var dryRun bool
	command := &cobra.Command{
		Use:   "batch KB -f FILE",
		Short: "Make several changes in one commit",
		Long: "Give a JSON or YAML file with 1 to 200 entries in a list called operations.\n" +
			"The server applies them in order. If it refuses the batch, srw names the\n" +
			"operations that failed and writes nothing. Use --dry-run to check first.",
		Example: "  srw kb batch Home -f recipes.yaml --dry-run\n" +
			"  srw kb batch Home -f recipes.yaml --message 'Sort the recipes'\n" +
			"  echo '{\"operations\":[{\"op\":\"create\",\"title\":\"Soup\"}]}' | srw kb batch Home -f -",
		Args: exactArgs(1, "a knowledge base"),
		RunE: func(command *cobra.Command, args []string) error {
			body, err := a.readBatch(file)
			if err != nil {
				return err
			}
			operations, ok := body["operations"].([]any)
			if !ok || len(operations) == 0 || len(operations) > 200 {
				return exit.Usagef("%s must hold a list called operations with 1 to 200 entries", file)
			}
			changed := command.Flags().Changed
			if changed("dry-run") {
				body["dry_run"] = dryRun
			} else if value, given := body["dry_run"]; given {
				if _, ok := value.(bool); !ok {
					return exit.Usagef("dry_run must be true or false")
				}
			}
			if changed("message") {
				body["message"] = message
			}
			return a.writeKnowledge(command, routes.KnowledgeBatch, args[0], "", body, func(raw []byte) error {
				return a.printBatch(raw, len(operations), body["dry_run"] == true)
			})
		},
	}
	flags := command.Flags()
	flags.StringVarP(&file, "file", "f", "", "Read the changes from this JSON or YAML file, or from standard input with -")
	flags.BoolVar(&dryRun, "dry-run", false, "Check the changes without writing them or using up the key")
	flags.StringVar(&message, "message", "", "Commit message for all changes")
	knowledgeKeyFlag(command)
	return command
}

// A batch of notes alone can run on a server without file support.
func batchNeedsFiles(body map[string]any) bool {
	operations, _ := body["operations"].([]any)
	for _, raw := range operations {
		op, _ := raw.(map[string]any)
		switch op["op"] {
		case "move_file":
			return true
		case "put_file", "delete_file":
			name, _ := op["path"].(string)
			base := path.Base(name)
			if !strings.HasSuffix(base, ".md") || base == "index.md" || base == "log.md" {
				return true
			}
		}
	}
	return false
}

func (a *App) readBatch(file string) (map[string]any, error) {
	if file == "" {
		return nil, exit.Usagef("give the changes with -f FILE or -f - for standard input")
	}
	var data []byte
	var err error
	if file == "-" {
		if a.flags.tokenStdin {
			return nil, exit.Usagef("-f - and --token-stdin both read standard input; give the changes as a file")
		}
		data, err = io.ReadAll(a.In)
	} else {
		data, err = os.ReadFile(file)
	}
	if err != nil {
		return nil, exit.Usagef("cannot read %s: %v", file, unwrapPath(err))
	}
	if !utf8.Valid(data) {
		return nil, exit.Usagef("%s is not valid UTF-8", file)
	}
	if json.Valid(data) {
		return decodeJSONObject(file, data)
	}
	if strings.EqualFold(filepath.Ext(file), ".json") {
		return nil, exit.Usagef("%s is not valid JSON", file)
	}
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	var document yaml.Node
	if err := decoder.Decode(&document); err != nil {
		return nil, exit.Usagef("cannot read %s as JSON or YAML: %v", file, err)
	}
	if decoder.Decode(new(yaml.Node)) != io.EOF {
		return nil, exit.Usagef("%s must hold a single document", file)
	}
	keepDatesAsText(&document)
	var body map[string]any
	if err := document.Decode(&body); err != nil {
		return nil, exit.Usagef("cannot read the changes in %s: %v", file, err)
	}
	return body, nil
}

// Otherwise a YAML date in a header field gains a time and a zone on its way to JSON.
func keepDatesAsText(node *yaml.Node) {
	if node.Tag == "!!timestamp" {
		node.Tag = "!!str"
	}
	for _, child := range node.Content {
		keepDatesAsText(child)
	}
}

func (a *App) printBatch(raw []byte, expected int, dryRun bool) error {
	format, err := a.format()
	if err != nil {
		return err
	}
	var answer struct {
		DryRun   bool `json:"dry_run"`
		Repeated bool `json:"repeated"`
		Pending  bool `json:"pending"`
		Results  []struct {
			Op      string `json:"op"`
			ID      string `json:"id"`
			Path    string `json:"path"`
			Already bool   `json:"already_applied"`
		} `json:"results"`
	}
	complete := json.Unmarshal(raw, &answer) == nil && len(answer.Results) == expected && answer.DryRun == dryRun
	for _, result := range answer.Results {
		if result.Op == "" || (result.ID == "" && result.Path == "") {
			complete = false
			break
		}
	}
	if !complete {
		if dryRun {
			return exit.New(exit.Failed, "the server did not return the results of the dry run")
		}
		return exit.New(exit.Unknown, "the server did not return the results of the batch; check the knowledge base before you try again")
	}
	if format == output.JSON || format == output.YAML {
		return output.Document(a.Out, format, raw)
	}
	if answer.Pending {
		fmt.Fprintln(a.Err, "note: the index does not have all the changes yet.")
	}
	for i, result := range answer.Results {
		name := "note/" + clean(result.ID)
		path := ""
		if result.ID == "" {
			name = "file/" + clean(result.Path)
		} else if result.Path != "" {
			path = " (" + clean(result.Path) + ")"
		}
		if format == output.Name {
			fmt.Fprintln(a.Out, name)
			continue
		}
		status := ""
		switch {
		case dryRun:
			status = " (dry run)"
		case answer.Repeated:
			status = " (repeated)"
		case result.Already:
			status = " (already applied)"
		}
		fmt.Fprintf(a.Out, "%d. %s %s%s%s\n", i+1, clean(result.Op), name, path, status)
	}
	return nil
}
