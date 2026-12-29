package cmd

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/spf13/cobra"

	"github.com/superhuman-remote-worker/srw/cli/internal/api"
	"github.com/superhuman-remote-worker/srw/cli/internal/exit"
	"github.com/superhuman-remote-worker/srw/cli/internal/output"
	"github.com/superhuman-remote-worker/srw/cli/internal/routes"
)

func knowledgeVersion(version string) bool {
	return strings.TrimSpace(version) != "" && !strings.ContainsAny(version, `"*`) && strings.IndexFunc(version, unicode.IsControl) < 0
}

// Do not let a proxy clean a path into a request for a different file.
func checkKnowledgePath(name string) error {
	if !strings.HasPrefix(name, "knowledge/") || !utf8.ValidString(name) || strings.Contains(name, "\\") || strings.IndexFunc(name, unicode.IsControl) >= 0 {
		return exit.Usagef("give a file path under knowledge/, e.g. knowledge/pictures/bowl.png")
	}
	for part := range strings.SplitSeq(name, "/") {
		if part == "" || part == "." || part == ".." {
			return exit.Usagef("each part of a file path needs a name")
		}
	}
	return nil
}

func (a *App) knowledgeFiles() *cobra.Command {
	var table getFlags
	command := &cobra.Command{
		Use:     "files KB [PREFIX]",
		Short:   "List notes and other files in Git",
		Example: "  srw kb files Garden\n  srw kb files Garden knowledge/pictures/ --json",
		Args: func(command *cobra.Command, args []string) error {
			if len(args) < 1 || len(args) > 2 {
				return exit.Usagef("%s takes a knowledge base and at most one path prefix", command.CommandPath())
			}
			return nil
		},
		RunE: func(command *cobra.Command, args []string) error {
			ctx := command.Context()
			client, request, err := a.knowledgeRequest(ctx, routes.KnowledgeFiles, args[0], "")
			if err != nil {
				return err
			}
			if len(args) == 2 {
				request.Query = url.Values{"path_prefix": {args[1]}}
			}
			var answer struct {
				Files []json.RawMessage `json:"files"`
			}
			if err := client.JSON(ctx, request, &answer); err != nil {
				return err
			}
			if answer.Files == nil {
				return exit.New(exit.Failed, "%s did not answer a list of files", request.Path)
			}
			format, err := a.format()
			if err != nil {
				return err
			}
			rows := decodeRows(answer.Files)
			columns := []column{{"KIND", "kind"}, {"SIZE", "size"}, {"PATH", "path"}, {"VERSION", "version"}}
			for _, item := range rows {
				size, ok := item.fields["size"].(float64)
				if !ok || size < 0 || item.text("path") == "" || item.text("version") == "" {
					return exit.New(exit.Failed, "the server returned an incomplete file list")
				}
				if format == output.Default {
					item.fields["size"] = int64(size)
					for _, field := range []string{"path", "version", "kind"} {
						item.fields[field] = clean(item.text(field))
					}
				}
			}
			if format == output.Name {
				for _, item := range rows {
					fmt.Fprintln(a.Out, clean(item.text("path")))
				}
				return nil
			}
			return a.printRows(format, "files", rows, columns, "path", false, table)
		},
	}
	command.Flags().BoolVar(&table.noHeaders, "no-headers", false, "Leave the table's header line out")
	return command
}

func (a *App) knowledgeUpload() *cobra.Command {
	var replace bool
	var version string
	command := &cobra.Command{
		Use:   "upload KB FILE [PATH]",
		Short: "Store a file or a complete Markdown note",
		Long: "Create knowledge/<file name> or give a full path under knowledge/. End a\n" +
			"folder with / to keep the file name. To replace a file, give its version\n" +
			"from srw kb files or use --replace.",
		Example: "  srw kb upload Garden bowl.png knowledge/pictures/\n  srw kb upload Garden soup.md --version VERSION",
		Args: func(command *cobra.Command, args []string) error {
			if len(args) < 2 || len(args) > 3 {
				return exit.Usagef("%s takes a knowledge base, a local file and optionally a path", command.CommandPath())
			}
			return nil
		},
		RunE: func(command *cobra.Command, args []string) error {
			header := http.Header{"If-None-Match": {"*"}}
			if command.Flags().Changed("version") {
				if replace || !knowledgeVersion(version) {
					return exit.Usagef("give --version with the version you read, or --replace")
				}
				header = http.Header{"If-Match": {`"` + version + `"`}}
			} else if replace {
				header = http.Header{"If-Match": {"*"}}
			}
			target := "knowledge/"
			if len(args) == 3 {
				target = args[2]
			}
			if strings.HasSuffix(target, "/") {
				target += filepath.Base(args[1])
			}
			file, err := os.Open(args[1])
			if err != nil {
				return exit.Usagef("cannot read %s: %v", args[1], unwrapPath(err))
			}
			defer file.Close()
			info, err := file.Stat()
			if err != nil || !info.Mode().IsRegular() {
				return exit.Usagef("give a regular file to upload")
			}
			ctx := command.Context()
			client, request, err := a.knowledgeRequest(ctx, routes.KnowledgeUpload, args[0], target)
			if err != nil {
				return err
			}
			request.Header = header
			request.ContentType = "application/octet-stream"
			request.Upload = io.NewSectionReader(file, 0, info.Size())
			response, err := a.sendKnowledgeWrite(ctx, client, request)
			if err == nil {
				err = a.printWritten(response.Body, "uploaded")
			}
			var lost *exit.Error
			if errors.As(err, &lost) && lost.Status == http.StatusPreconditionFailed && !replace && version == "" {
				if there := a.alreadyUploaded(ctx, client, request, args[0], target); there != nil {
					return a.printWritten(there, "uploaded")
				}
			}
			if errors.As(err, &lost) && lost.Code == exit.Unknown {
				lost.WithHint("the file may have been stored. You can repeat the upload with the same bytes. Check for later edits before using --replace again")
			}
			return err
		},
	}
	command.Flags().BoolVar(&replace, "replace", false, "Replace whatever is there")
	command.Flags().StringVar(&version, "version", "", "Replace only this version")
	return command
}

// alreadyUploaded tells a repeated upload from a name that is taken: Git names
// a file's version after its bytes. Nil means that something else is there.
func (a *App) alreadyUploaded(ctx context.Context, client *api.Client, upload api.Request, kb, target string) []byte {
	sum := sha1.New()
	fmt.Fprintf(sum, "blob %d\x00", upload.Upload.Size())
	if _, err := io.Copy(sum, io.NewSectionReader(upload.Upload, 0, upload.Upload.Size())); err != nil {
		return nil
	}
	_, request, err := a.knowledgeRequest(ctx, routes.KnowledgeFiles, kb, "")
	if err != nil {
		return nil
	}
	request.Query = url.Values{"path_prefix": {target}}
	var answer struct {
		Files []struct {
			Path    string `json:"path"`
			Version string `json:"version"`
			Size    int64  `json:"size"`
			NoteID  string `json:"note_id"`
		} `json:"files"`
	}
	if client.JSON(ctx, request, &answer) != nil {
		return nil
	}
	for _, file := range answer.Files {
		if file.Path == target && file.Version == hex.EncodeToString(sum.Sum(nil)) {
			raw, _ := json.Marshal(map[string]any{
				"kind": "file", "id": file.NoteID, "path": file.Path, "version": file.Version,
				"size": file.Size, "commit": nil, "already_applied": true,
			})
			return raw
		}
	}
	return nil
}

func (a *App) knowledgeDownload() *cobra.Command {
	var destination, commit string
	var force bool
	command := &cobra.Command{
		Use:   "download KB PATH",
		Short: "Copy a file from a knowledge base to this machine",
		Long: "Give a path from srw kb files. The file keeps its name in the current folder\n" +
			"unless you give -o. Use -o - to pipe the bytes to another command.\n" +
			"With --json, a download to disk prints the destination, version and size.",
		Example: "  srw kb download Garden knowledge/pictures/bowl.png\n" +
			"  srw kb download Garden knowledge/soup.md --commit COMMIT -o - | less",
		Args: exactArgs(2, "a knowledge base and a file path"),
		RunE: func(command *cobra.Command, args []string) error {
			remote := args[1]
			if err := checkKnowledgePath(remote); err != nil {
				return err
			}
			commit = strings.TrimPrefix(commit, "commit/")
			if command.Flags().Changed("commit") && commit == "" {
				return exit.Usagef("give the full commit id")
			}
			stdout := destination == "-"
			if stdout {
				if a.StdoutIsTerminal {
					return exit.Usagef("cannot write file bytes to a terminal. Give -o FILE or use a pipe")
				}
				if a.flags.json {
					return exit.Usagef("use --json only when saving to a file")
				}
			} else {
				if destination == "" {
					if command.Flags().Changed("output") {
						return exit.Usagef("give -o FILE or -o -")
					}
					destination = "."
				}
				if info, err := os.Stat(destination); err == nil && info.IsDir() {
					name := path.Base(remote)
					if !filepath.IsLocal(name) {
						return exit.Usagef("give a local file name with -o FILE")
					}
					destination = filepath.Join(destination, name)
				}
				if _, err := os.Lstat(destination); err == nil && !force {
					return fileExists(destination)
				}
			}
			ctx := command.Context()
			client, request, err := a.knowledgeRequest(ctx, routes.KnowledgeFile, args[0], remote)
			if err != nil {
				return err
			}
			if commit != "" {
				request.Query = url.Values{"commit": {commit}}
			}
			request.Header = http.Header{"Accept": {"*/*"}}
			stream, err := client.Stream(ctx, request, api.IdleTimeout)
			if err != nil {
				return err
			}
			defer stream.Close()
			version := strings.Trim(stream.Header.Get("ETag"), `"`)
			if stream.Status != http.StatusOK || version == "" {
				return exit.New(exit.Failed, "the server did not return a complete file with a version")
			}
			if stdout {
				_, err := io.Copy(a.Out, stream)
				return err
			}
			size, err := copyFileAtomically(destination, stream, force, 0o600)
			if err != nil {
				return err
			}
			format, err := a.format()
			if err != nil {
				return err
			}
			switch format {
			case output.Name:
				fmt.Fprintln(a.Out, clean(destination))
				return nil
			case output.JSON, output.YAML:
				raw, err := json.Marshal(map[string]any{
					"path": remote, "destination": destination, "version": version, "size": size,
				})
				if err != nil {
					return err
				}
				return output.Document(a.Out, format, raw)
			}
			fmt.Fprintf(a.Err, "%s (%d bytes)\n", clean(destination), size)
			return nil
		},
	}
	command.Flags().StringVarP(&destination, "output", "o", "", "Local file, folder or - for standard output")
	command.Flags().StringVar(&commit, "commit", "", "Read the file at this commit")
	command.Flags().BoolVar(&force, "force", false, "Replace an existing local file")
	return command
}
