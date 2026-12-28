package cmd

import (
	"errors"
	"net/url"
	"strings"

	"github.com/spf13/cobra"

	"github.com/superhuman-remote-worker/srw/cli/internal/exit"
	"github.com/superhuman-remote-worker/srw/cli/internal/output"
	"github.com/superhuman-remote-worker/srw/cli/internal/routes"
)

func noteHistoryArgs(command *cobra.Command, args []string) error {
	if len(args) < 2 || len(args) > 3 {
		return exit.Usagef("%s takes a knowledge base, a note's id and optionally a commit", command.CommandPath())
	}
	if len(args) == 3 && strings.TrimPrefix(args[2], "commit/") == "" {
		return exit.Usagef("give the full commit id")
	}
	return nil
}

func (a *App) knowledgeHistory() *cobra.Command {
	var table getFlags
	var limit int
	command := &cobra.Command{
		Use:   "history KB NOTE [COMMIT]",
		Short: "List a note's changes or show its text at one commit",
		Long: "List the changes, newest first, even for a deleted note. FROM gives the old\n" +
			"path for a move and the source commit for a restore. Pass a full commit id\n" +
			"to read the note as it was then.",
		Example: "  srw kb history Home shopping --limit 5\n" +
			"  srw kb history Home shopping 8fc251949677d7e3a58f6ef427cb6035bf92fb88",
		Args: noteHistoryArgs,
		RunE: func(command *cobra.Command, args []string) error {
			if len(args) == 3 {
				if command.Flags().Changed("limit") || table.noHeaders {
					return exit.Usagef("--limit and --no-headers apply only to the list of changes")
				}
				commit := strings.TrimPrefix(args[2], "commit/")
				return a.showNote(command.Context(), args[0], args[1], url.Values{"commit": {commit}})
			}
			format, err := a.format()
			if err != nil {
				return err
			}
			versions, err := a.knowledgePages(command.Context(), routes.KnowledgeVersions, args[0], args[1], url.Values{}, limit)
			if err != nil {
				return err
			}
			if format == output.Default {
				for _, version := range versions {
					if version.text("commit") == "" {
						return exit.New(exit.Failed, "the server returned a version without a commit")
					}
					by, _ := version.fields["by"].(map[string]any)
					name, _ := by["name"].(string)
					if name == "" {
						name, _ = by["id"].(string)
					}
					version.fields["who"] = clean(name)
					from := version.text("moved_from")
					if source := version.text("restored_from"); source != "" {
						from = source
					}
					version.fields["from"] = clean(from)
					if version.text("error") != "" {
						version.fields["change"] = version.text("change") + " (unreadable)"
					}
				}
			}
			columns := []column{{"WHEN", "at"}, {"CHANGE", "change"}, {"BY", "who"}, {"VIA", "via"}, {"COMMIT", "commit"}, {"FROM", "from"}}
			return a.printRows(format, "commit", versions, columns, "commit", false, table)
		},
	}
	command.Flags().IntVar(&limit, "limit", 0, "At most this many changes (default all)")
	command.Flags().BoolVar(&table.noHeaders, "no-headers", false, "Leave the table's header line out")
	return command
}

func (a *App) knowledgeDeleted() *cobra.Command {
	var table getFlags
	var limit int
	command := &cobra.Command{
		Use:     "deleted KB",
		Short:   "List deleted notes you can bring back, newest first",
		Example: "  srw kb deleted Home",
		Args:    exactArgs(1, "a knowledge base"),
		RunE: func(command *cobra.Command, args []string) error {
			format, err := a.format()
			if err != nil {
				return err
			}
			notes, err := a.knowledgePages(command.Context(), routes.KnowledgeDeleted, args[0], "", url.Values{}, limit)
			if err != nil {
				return err
			}
			columns := []column{{"NOTE", "id"}, {"TITLE", "title"}, {"DELETED", "deleted_at"}, {"PATH", "path"}}
			return a.printRows(format, "note", notes, columns, "id", false, table)
		},
	}
	command.Flags().IntVar(&limit, "limit", 0, "At most this many notes (default all)")
	command.Flags().BoolVar(&table.noHeaders, "no-headers", false, "Leave the table's header line out")
	command.Flags().BoolVar(&table.noTrunc, "no-trunc", false, "Print ids in full on a terminal as well")
	return command
}

func (a *App) knowledgeRestore() *cobra.Command {
	var id, path, message, version string
	var overwrite bool
	command := &cobra.Command{
		Use:   "restore KB NOTE [COMMIT]",
		Short: "Bring back a deleted note or an earlier version",
		Long: "Without COMMIT, bring back a deleted note as it was before deletion. With\n" +
			"COMMIT, use the note as it was at that commit. Find it with `srw kb history`.\n\n" +
			"To replace a note, give --version with the version you read from\n" +
			"`srw kb get KB NOTE -o json`, or use --overwrite. With --id you get a new\n" +
			"note and the original stays as it is.",
		Example: "  srw kb restore Home shopping\n" +
			"  srw kb restore Home shopping COMMIT --version VERSION\n" +
			"  srw kb restore Home shopping COMMIT --id old-list",
		Args: noteHistoryArgs,
		RunE: func(command *cobra.Command, args []string) error {
			changed := command.Flags().Changed
			if overwrite && changed("version") {
				return exit.Usagef("give either --version or --overwrite")
			}
			if changed("id") && (overwrite || changed("version")) {
				return exit.Usagef("--id creates a new note and takes neither --version nor --overwrite")
			}
			body := map[string]any{}
			if len(args) == 3 {
				body["commit"] = strings.TrimPrefix(args[2], "commit/")
			}
			for flag, value := range map[string]string{"id": id, "path": path, "message": message, "version": version} {
				if changed(flag) {
					body[flag] = value
				}
			}
			if overwrite {
				body["version"] = "*"
			}
			// Only the server knows whether this replaces a note or brings one back.
			err := a.writeNote(command, args[0], args[1], routes.KnowledgeRestore, body, "restored")
			var failure *exit.Error
			if errors.As(err, &failure) && failure.ErrCode == "version_required" {
				failure.Code = exit.Usage
				failure.WithHint("give the current --version from `srw kb get KB NOTE -o json`, or use --overwrite")
			}
			return err
		},
	}
	knowledgeKeyFlag(command)
	flags := command.Flags()
	flags.StringVar(&id, "id", "", "Create a new note with this id beside the original")
	flags.StringVar(&path, "path", "", "Where to put a deleted or new note, e.g. knowledge/lists/shopping.md")
	flags.StringVar(&message, "message", "", "Commit message")
	flags.StringVar(&version, "version", "", "Change it only if it still is this version")
	flags.BoolVar(&overwrite, "overwrite", false, "Replace whatever text is there")
	return command
}
