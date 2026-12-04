package cmd

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/superhuman-remote-worker/srw/cli/internal/api"
	"github.com/superhuman-remote-worker/srw/cli/internal/exit"
	"github.com/superhuman-remote-worker/srw/cli/internal/routes"
)

// A run record is served as RFC 8785 bytes of {"digest", "record", "texts"}.
// The keys sort in that order, so the record's canonical bytes stand
// verbatim between a prefix of fixed length and the last `,"texts":`, and
// the digest is checked by slicing bytes. A line of a project's export is
// {"digest", "record", "type": "record"}, with the same record bytes.
const (
	digestStart = `{"digest":"`
	recordKey   = `","record":`
	textsKey    = `,"texts":`
	recordType  = `,"type":"record"}`
	textType    = `,"type":"text"}`
	// recordStart is where the record's bytes begin.
	recordStart = len(digestStart) + len("sha256:") + 64 + len(recordKey)
	// maxRecordBytes caps one record, or one line of an export, in memory.
	maxRecordBytes = 256 << 20
)

// The files of a project's export.
const (
	recordsFile = "records.ndjson"
	textsDir    = "texts"
	sumsFile    = "SHA256SUMS"
	cursorFile  = "cursor"
)

// recordPauses are the waits before asking again for a record or a page
// that did not come: the audit store could not be read (503), the server
// was away, or the answer broke off.
var recordPauses = []time.Duration{2 * time.Second, 5 * time.Second, 10 * time.Second, 20 * time.Second, 30 * time.Second}

type recordFlags struct {
	file    string
	dir     string
	project string
	since   string
	until   string
	kind    string
}

func (a *App) recordCommand() *cobra.Command {
	var flags recordFlags
	command := &cobra.Command{
		Use:   "record (job/ID | session/ID | - | --project PROJECT --dir DIR)",
		Short: "Download the run record of a job or a session",
		Long: "Download a run record: one JSON document that says how a job or a session\n" +
			"ran. It holds the configuration as asked for and as resolved, each start\n" +
			"with its images, workspace, network and connectors, what the model received,\n" +
			"and a list of what SRW could not record. Every reader gets the same bytes,\n" +
			"and the document names its own digest. srw checks the digest and the hash of\n" +
			"every long text, then writes the bytes unchanged; a record that does not\n" +
			"match is not written. -o does not change the record.\n\n" +
			"One record goes to standard output, to --file, or with --dir to\n" +
			"<kind>-<id>.json. With - the ids come from standard input, one per line\n" +
			"(job/<id>, session/<id> or a job's id), as `srw get jobs -o name` prints\n" +
			"them; several need --dir.\n\n" +
			"--project exports the records of a project's jobs, or with --kind session\n" +
			"your sessions in it, created from --since until --until, into --dir:\n\n" +
			"  records.ndjson   one {\"digest\",\"record\"} line per record\n" +
			"  texts/<hex>      each long text once; a record names it as\n" +
			"                   {\"$text\": \"sha256:<hex>\", \"bytes\": N}\n" +
			"  SHA256SUMS       \"<id>  <digest>\" per record\n" +
			"  cursor           where the export stands\n\n" +
			"The export goes page by page. When it is interrupted, the same command with\n" +
			"the same --dir continues after the last complete page. The first page fixes\n" +
			"--until (default: when the export starts), so work created later is not in\n" +
			"it. A running job's record still changes until the job ends.\n\n" +
			"TIME is RFC 3339 (2026-11-01T08:00:00Z) or a date (2026-11-01, midnight UTC).\n" +
			"When the audit store cannot be read, the server answers 503; srw asks again\n" +
			"for about a minute, then stops.",
		Example: "  srw record job/0b5c2f6e > run-record.json\n" +
			"  srw record session/7d1e9a40-… --file session.json\n" +
			"  srw get jobs --status failed -o name | srw record - --dir failed\n" +
			"  srw record --project thesis --since 2026-11-01 --dir thesis-records",
		Args: func(command *cobra.Command, args []string) error {
			if flags.project != "" {
				if len(args) > 0 {
					return exit.Usagef("--project exports every record of a project; it takes no job or session")
				}
				return nil
			}
			if len(args) != 1 {
				return exit.Usagef("%s takes one job/<id>, session/<id> or -, or --project", command.CommandPath())
			}
			return nil
		},
		RunE: func(command *cobra.Command, args []string) error {
			if err := a.checkRecordFlags(command, args, flags); err != nil {
				return err
			}
			if flags.project != "" {
				return a.exportRecords(command.Context(), flags)
			}
			return a.records(command.Context(), args[0], flags)
		},
	}
	f := command.Flags()
	f.StringVar(&flags.file, "file", "", "Write the record to this file instead of standard output")
	f.StringVar(&flags.dir, "dir", "", "Directory to write into: <kind>-<id>.json per record, or a project's export")
	f.StringVarP(&flags.project, "project", "p", "", "Export the records of this project, by name or id")
	f.StringVar(&flags.since, "since", "", "With --project: only work created at or after this TIME")
	f.StringVar(&flags.until, "until", "", "With --project: only work created before this TIME")
	f.StringVar(&flags.kind, "kind", "job", "With --project: job or session")
	return command
}

func (a *App) checkRecordFlags(command *cobra.Command, args []string, flags recordFlags) error {
	if flags.file != "" && flags.dir != "" {
		return exit.Usagef("give --file or --dir, not both")
	}
	if flags.project == "" {
		for _, name := range []string{"since", "until", "kind"} {
			if command.Flags().Changed(name) {
				return exit.Usagef("--%s is for a project's export (--project)", name)
			}
		}
		if args[0] == "-" && a.flags.tokenStdin {
			return exit.Usagef("- and --token-stdin both read standard input; give the token in SRW_TOKEN or a saved login")
		}
		return nil
	}
	if flags.dir == "" {
		return exit.Usagef("a project's export is written to a directory; give --dir")
	}
	if flags.file != "" {
		return exit.Usagef("a project's export is written to --dir, not to --file")
	}
	if kind := kindOf(flags.kind); kind != "job" && kind != "session" {
		return exit.Usagef("--kind is job or session, not %q", flags.kind)
	}
	since, err := recordTime("since", flags.since)
	if err != nil {
		return err
	}
	until, err := recordTime("until", flags.until)
	if err != nil {
		return err
	}
	if since != nil && until != nil && !since.Before(*until) {
		return exit.Usagef("--since must be before --until")
	}
	return nil
}

// recordTime reads --since or --until: RFC 3339, or a date at midnight UTC.
// A time without a zone is refused; it would mean another moment on the
// server.
func recordTime(name, value string) (*time.Time, error) {
	if value == "" {
		return nil, nil
	}
	if moment, err := time.Parse(time.RFC3339Nano, value); err == nil {
		moment = moment.UTC()
		return &moment, nil
	}
	if day, err := time.Parse(time.DateOnly, value); err == nil {
		return &day, nil
	}
	return nil, exit.Usagef("--%s is a time such as 2026-11-01T08:00:00Z, or a date such as 2026-11-01; not %q", name, value)
}

func formatTime(moment *time.Time) *string {
	if moment == nil {
		return nil
	}
	text := moment.UTC().Format(time.RFC3339Nano)
	return &text
}

// records downloads one record, or one per id on standard input.
func (a *App) records(ctx context.Context, typed string, flags recordFlags) error {
	references := []string{typed}
	if typed == "-" {
		var err error
		references, err = a.readReferences()
		if err != nil {
			return err
		}
		switch {
		case len(references) == 0:
			fmt.Fprintln(a.Err, "No id on standard input; nothing was written.")
			return nil
		case len(references) > 1 && flags.dir == "":
			return exit.Usagef("standard input names %d jobs or sessions; give --dir to write one file each", len(references))
		}
	}
	_, client, err := a.connect(true)
	if err != nil {
		return err
	}
	if len(references) == 1 {
		return a.recordOne(ctx, client, references[0], flags)
	}
	var first error
	failed := 0
	for _, reference := range references {
		err := a.recordOne(ctx, client, reference, flags)
		if err == nil {
			continue
		}
		if ctx.Err() != nil {
			return err
		}
		failed++
		if first == nil {
			first = err
		}
		fmt.Fprintf(a.Err, "%s: %s\n", reference, client.Redact(err.Error()))
	}
	if first == nil {
		return nil
	}
	return &exit.Error{
		Code:    exit.CodeOf(first),
		Message: fmt.Sprintf("%d of %d run records were not written", failed, len(references)),
	}
}

// readReferences reads one job or session per line: job/<id>, session/<id>
// or a job's id. Empty lines and lines that start with # are skipped.
func (a *App) readReferences() ([]string, error) {
	var references []string
	scanner := bufio.NewScanner(a.In)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		references = append(references, line)
	}
	if err := scanner.Err(); err != nil {
		return nil, exit.New(exit.Failed, "cannot read standard input: %v", err)
	}
	return references, nil
}

// recordOne downloads one record and writes it where the flags say.
func (a *App) recordOne(ctx context.Context, client *api.Client, typed string, flags recordFlags) error {
	kindName, id, err := a.recordTarget(ctx, client, typed)
	if err != nil {
		return err
	}
	body, err := a.fetchRecord(ctx, client, kindName, id)
	if err != nil {
		return err
	}
	destination := flags.file
	if flags.dir != "" {
		if err := os.MkdirAll(flags.dir, 0o755); err != nil {
			return exit.New(exit.Failed, "cannot create %s: %v", flags.dir, unwrapPath(err))
		}
		destination = filepath.Join(flags.dir, kindName+"-"+id+".json")
	}
	if destination == "" {
		_, err := a.Out.Write(body)
		return err
	}
	if err := writeFileAtomically(destination, body); err != nil {
		return err
	}
	fmt.Fprintf(a.Err, "%s (%d bytes)\n", destination, len(body))
	return nil
}

// recordTarget turns job/<id>, session/<id> or a job's id into a kind and
// an id. The start of an id is looked up as for every other command.
func (a *App) recordTarget(ctx context.Context, client *api.Client, typed string) (string, string, error) {
	kindName := "job"
	if before, _, found := strings.Cut(typed, "/"); found {
		kindName = kindOf(before)
	}
	var id string
	var err error
	switch kindName {
	case "job":
		id, err = a.jobID(ctx, client, typed)
	case "session":
		_, after, _ := strings.Cut(typed, "/")
		id, err = a.sessionID(ctx, client, after)
	default:
		return "", "", exit.Usagef("%q is not a job or a session; a run record is for job/<id> or session/<id>", typed)
	}
	if err != nil {
		return "", "", err
	}
	// The id becomes part of a file name.
	if !isUUID(id) {
		return "", "", exit.New(exit.Failed, "the server named %q, which is not an id", id)
	}
	return kindName, strings.ToLower(id), nil
}

// sessionID turns a session's id, or at least its first eight characters,
// into its id.
func (a *App) sessionID(ctx context.Context, client *api.Client, typed string) (string, error) {
	wanted := strings.ToLower(strings.TrimSpace(typed))
	if isUUID(wanted) {
		return wanted, nil
	}
	if len(wanted) < 8 || strings.Trim(wanted, "0123456789abcdef-") != "" {
		return "", exit.Usagef("%q is not a session id; give the id or at least its first 8 characters", typed)
	}
	var answer struct {
		Threads []struct {
			ID string `json:"id"`
		} `json:"threads"`
	}
	request := api.Request{Method: routes.SessionList.Method, Path: routes.SessionList.Path, Known: true}
	if err := client.JSON(ctx, request, &answer); err != nil {
		return "", err
	}
	var found []string
	for _, session := range answer.Threads {
		if strings.HasPrefix(strings.ToLower(session.ID), wanted) && !contains(found, session.ID) {
			found = append(found, session.ID)
		}
	}
	switch len(found) {
	case 0:
		return "", exit.New(exit.NotFound, "there is no session of yours whose id starts with %q", wanted)
	case 1:
		return found[0], nil
	}
	return "", exit.Usagef("%q is the start of %d session ids: %s", wanted, len(found), strings.Join(found, ", ")).
		WithHint("give more characters of the id")
}

// fetchRecord downloads one record and checks it. The body is read as it
// arrives, without the 30 s deadline and the size cap of other reads.
func (a *App) fetchRecord(ctx context.Context, client *api.Client, kindName, id string) ([]byte, error) {
	route := routes.JobRunRecord
	path := jobPath(route, id)
	if kindName == "session" {
		route = routes.SessionRunRecord
		path = strings.Replace(route.Path, "{thread_id}", id, 1)
	}
	request := api.Request{Method: route.Method, Path: path, Known: true}
	var body []byte
	err := a.askAgain(ctx, func() error {
		stream, err := client.Stream(ctx, request, api.IdleTimeout)
		if err != nil {
			return err
		}
		defer stream.Close()
		body, err = io.ReadAll(io.LimitReader(stream, maxRecordBytes+1))
		if err != nil {
			return err
		}
		if len(body) > maxRecordBytes {
			return exit.New(exit.Failed, "the run record of %s/%s is larger than %d MiB", kindName, id, maxRecordBytes>>20)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if err := verifyRecord(body); err != nil {
		return nil, exit.New(exit.Failed, "the run record of %s/%s %v; nothing was written", kindName, id, err).
			WithHint("ask again; if it stays, the server's record is broken")
	}
	return body, nil
}

// askAgain runs try until it succeeds, fails for a reason that does not
// pass by itself, or failed len(recordPauses)+1 times.
func (a *App) askAgain(ctx context.Context, try func() error) error {
	for attempt := 0; ; attempt++ {
		err := try()
		if err == nil {
			return nil
		}
		var failure *exit.Error
		if ctx.Err() != nil || !errors.As(err, &failure) || !failure.Away {
			return err
		}
		if attempt == len(recordPauses) {
			if failure.Hint == "" {
				failure.Hint = fmt.Sprintf("srw asked %d times; try again later", attempt+1)
			}
			return failure
		}
		pause := recordPauses[attempt]
		fmt.Fprintf(a.Err, "%s; asking again in %s\n", failure.Message, pause)
		if err := a.sleep(ctx, pause); err != nil {
			return err
		}
	}
}

// recordHead reads the digest at the start of a record document or line.
func recordHead(data []byte) (string, error) {
	if len(data) < recordStart || !bytes.HasPrefix(data, []byte(digestStart+"sha256:")) ||
		string(data[recordStart-len(recordKey):recordStart]) != recordKey {
		return "", errors.New("is not a run record")
	}
	digest := string(data[len(digestStart) : recordStart-len(recordKey)])
	if _, err := hex.DecodeString(strings.TrimPrefix(digest, "sha256:")); err != nil {
		return "", errors.New("is not a run record")
	}
	return digest, nil
}

func sha256Of(data []byte) string {
	sum := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(sum[:])
}

// checkDigest compares a record's bytes with the digest it was served with.
func checkDigest(digest string, record []byte) error {
	if computed := sha256Of(record); computed != digest {
		return fmt.Errorf("does not match its digest: it names %s, its record hashes to %s", digest, computed)
	}
	return nil
}

// verifyRecord checks a served record: its digest, and each text against
// its key.
func verifyRecord(body []byte) error {
	digest, err := recordHead(body)
	if err != nil {
		return err
	}
	end := bytes.LastIndex(body, []byte(textsKey))
	if end < recordStart || !bytes.HasSuffix(body, []byte("}")) {
		return errors.New("is not a run record")
	}
	if err := checkDigest(digest, body[recordStart:end]); err != nil {
		return err
	}
	var texts map[string]string
	if err := json.Unmarshal(body[end+len(textsKey):len(body)-1], &texts); err != nil {
		return errors.New("is not a run record")
	}
	for key, text := range texts {
		if computed := sha256Of([]byte(text)); computed != key {
			return fmt.Errorf("holds a text that does not match its hash: it names %s, the text hashes to %s", key, computed)
		}
	}
	return nil
}

// writeFileAtomically writes a file beside its destination and renames it
// into place, so the destination is either the old file or all of the new
// one.
func writeFileAtomically(destination string, data []byte) error {
	failed := func(err error) error {
		return exit.New(exit.Failed, "cannot write %s: %v", destination, unwrapPath(err))
	}
	file, err := os.CreateTemp(filepath.Dir(destination), "."+filepath.Base(destination)+".*")
	if err != nil {
		return failed(err)
	}
	temporary := file.Name()
	defer os.Remove(temporary)
	if _, err := file.Write(data); err != nil {
		file.Close()
		return failed(err)
	}
	if err := file.Chmod(0o644); err != nil {
		file.Close()
		return failed(err)
	}
	if err := file.Sync(); err != nil {
		file.Close()
		return failed(err)
	}
	if err := file.Close(); err != nil {
		return failed(err)
	}
	if err := os.Rename(temporary, destination); err != nil {
		return failed(err)
	}
	return nil
}

// exportState is the cursor file of a project's export: what it was started
// with, the server's cursor of the next page, and how much of each file the
// completed pages wrote. What lies beyond belongs to a page that broke off
// and is cut away before that page is asked for again.
type exportState struct {
	Project string  `json:"project"`
	Kind    string  `json:"kind"`
	Since   *string `json:"since"`
	Until   *string `json:"until"`
	// Cursor is the server's cursor of the next page; nil before the first
	// page and after the last.
	Cursor       *string `json:"cursor"`
	Complete     bool    `json:"complete"`
	Pages        int     `json:"pages"`
	Records      int     `json:"records"`
	RecordsBytes int64   `json:"records_bytes"`
	SumsBytes    int64   `json:"sums_bytes"`
}

// export is a project's export directory, open for writing.
type export struct {
	dir     string
	state   exportState
	records *os.File
	sums    *os.File
	// The writers of the page being read.
	recordsOut *bufio.Writer
	sumsOut    *bufio.Writer
}

// pageResult is what one page brought.
type pageResult struct {
	records int
	texts   int
	next    string
}

func (a *App) exportRecords(ctx context.Context, flags recordFlags) error {
	since, _ := recordTime("since", flags.since)
	until, _ := recordTime("until", flags.until)
	_, client, err := a.connect(true)
	if err != nil {
		return err
	}
	projectID, err := a.projectID(ctx, client, flags.project)
	if err != nil {
		return err
	}
	wanted := exportState{Project: projectID, Kind: kindOf(flags.kind), Since: formatTime(since), Until: formatTime(until)}
	out, err := openExport(flags.dir, wanted)
	if err != nil {
		return err
	}
	defer out.close()
	state := &out.state
	if state.Complete {
		fmt.Fprintf(a.Err, "The export in %s is complete: %d run records. Start another one in a new directory.\n", flags.dir, state.Records)
		return nil
	}
	if state.Pages > 0 {
		fmt.Fprintf(a.Err, "Continuing the export in %s after %d run records.\n", flags.dir, state.Records)
	}
	path := strings.Replace(routes.ProjectRunRecords.Path, "{project_id}", projectID, 1)
	for !state.Complete {
		// The cursor holds since and until; repeating them is not needed.
		query := url.Values{"kind": {state.Kind}}
		if state.Cursor != nil {
			query.Set("cursor", *state.Cursor)
		} else {
			if state.Since != nil {
				query.Set("since", *state.Since)
			}
			if state.Until != nil {
				query.Set("until", *state.Until)
			}
		}
		request := api.Request{
			Method: routes.ProjectRunRecords.Method, Path: path, Query: query, Known: true,
			Header: http.Header{"Accept": {"application/x-ndjson"}},
		}
		var page pageResult
		err := a.askAgain(ctx, func() error {
			if err := out.rewind(); err != nil {
				return err
			}
			stream, err := client.Stream(ctx, request, api.IdleTimeout)
			if err != nil {
				return err
			}
			defer stream.Close()
			page, err = out.readPage(stream)
			page.next = stream.Header.Get("X-Next-Cursor")
			return err
		})
		if err == nil && page.next != "" && state.Cursor != nil && page.next == *state.Cursor {
			err = exit.New(exit.Failed, "the server answered page %d with a cursor to the same page", state.Pages+1)
		}
		if err != nil {
			// The files end where the last complete page ended, as the
			// cursor file says.
			_ = out.rewind()
			var failure *exit.Error
			if errors.As(err, &failure) && failure.Status == http.StatusBadRequest {
				failure.Hint = "start the export again in a new directory"
			} else if errors.As(err, &failure) && state.Pages > 0 {
				failure.Hint = fmt.Sprintf("the %d run records of the complete pages are kept; the same command continues after them", state.Records)
			}
			return err
		}
		if err := out.commit(page); err != nil {
			return err
		}
		fmt.Fprintf(a.Err, "Page %d: %d run records, %d new texts.\n", state.Pages, page.records, page.texts)
	}
	fmt.Fprintf(a.Err, "Exported %d run records to %s.\n", state.Records, flags.dir)
	return nil
}

// openExport opens an export directory: a new or empty one starts an
// export, one with a cursor file continues it when it was started with the
// same project and kind.
func openExport(dir string, wanted exportState) (*export, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, exit.New(exit.Failed, "cannot create %s: %v", dir, unwrapPath(err))
	}
	out := &export{dir: dir}
	data, err := os.ReadFile(filepath.Join(dir, cursorFile))
	switch {
	case err == nil:
		if err := json.Unmarshal(data, &out.state); err != nil || out.state.Project == "" {
			return nil, exit.Usagef("%s is not the cursor of an export by srw", filepath.Join(dir, cursorFile))
		}
		if out.state.Pages == 0 {
			// No page was kept: the export starts again as asked now.
			out.state = wanted
			if err := out.saveState(); err != nil {
				return nil, err
			}
		} else if err := sameExport(dir, out.state, wanted); err != nil {
			return nil, err
		}
	case errors.Is(err, os.ErrNotExist):
		entries, err := os.ReadDir(dir)
		if err != nil {
			return nil, exit.New(exit.Failed, "cannot read %s: %v", dir, unwrapPath(err))
		}
		// texts/ alone is what an export leaves when it stopped before it
		// saved its cursor; a text there is named by its own hash.
		for _, entry := range entries {
			if entry.Name() != textsDir {
				return nil, exit.Usagef("%s holds files but no export; choose a new or empty directory", dir)
			}
		}
		out.state = wanted
		if err := out.saveState(); err != nil {
			return nil, err
		}
	default:
		return nil, exit.New(exit.Failed, "cannot read %s: %v", filepath.Join(dir, cursorFile), unwrapPath(err))
	}
	if err := os.MkdirAll(filepath.Join(dir, textsDir), 0o755); err != nil {
		return nil, exit.New(exit.Failed, "cannot create %s: %v", filepath.Join(dir, textsDir), unwrapPath(err))
	}
	for _, file := range []struct {
		name string
		size int64
		into **os.File
	}{{recordsFile, out.state.RecordsBytes, &out.records}, {sumsFile, out.state.SumsBytes, &out.sums}} {
		path := filepath.Join(dir, file.name)
		opened, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
		if err != nil {
			out.close()
			return nil, exit.New(exit.Failed, "cannot open %s: %v", path, unwrapPath(err))
		}
		*file.into = opened
		// Cutting a file back to the size the cursor names would pad a
		// shorter one with zeros.
		if info, err := opened.Stat(); err != nil || info.Size() < file.size {
			out.close()
			return nil, exit.New(exit.Failed, "%s is shorter than the complete pages of the export wrote; it was changed, so the export cannot continue", path).
				WithHint("start the export again in a new directory")
		}
	}
	return out, nil
}

// sameExport refuses to continue an export with other arguments than it was
// started with: its pages would mix two exports.
func sameExport(dir string, stored, wanted exportState) error {
	differs := func(what, was, now string) error {
		return exit.Usagef("%s holds an export with %s %s, not %s", dir, what, was, now).
			WithHint("repeat the arguments it was started with, or choose a new directory")
	}
	switch {
	case stored.Project != wanted.Project:
		return differs("project", stored.Project, wanted.Project)
	case stored.Kind != wanted.Kind:
		return differs("--kind", stored.Kind, wanted.Kind)
	case wanted.Since != nil && (stored.Since == nil || *stored.Since != *wanted.Since):
		return differs("--since", orNone(stored.Since), *wanted.Since)
	case wanted.Until != nil && (stored.Until == nil || *stored.Until != *wanted.Until):
		return differs("--until", orNone(stored.Until), *wanted.Until)
	}
	return nil
}

func orNone(value *string) string {
	if value == nil {
		return "none"
	}
	return *value
}

func (e *export) close() {
	for _, file := range []*os.File{e.records, e.sums} {
		if file != nil {
			file.Close()
		}
	}
}

// rewind cuts what a page that broke off wrote, so the page can be read
// again from its start.
func (e *export) rewind() error {
	for _, file := range []struct {
		file *os.File
		size int64
	}{{e.records, e.state.RecordsBytes}, {e.sums, e.state.SumsBytes}} {
		if err := file.file.Truncate(file.size); err != nil {
			return exit.New(exit.Failed, "cannot write %s: %v", file.file.Name(), unwrapPath(err))
		}
		if _, err := file.file.Seek(file.size, io.SeekStart); err != nil {
			return exit.New(exit.Failed, "cannot write %s: %v", file.file.Name(), unwrapPath(err))
		}
	}
	e.recordsOut = bufio.NewWriterSize(e.records, 1<<20)
	e.sumsOut = bufio.NewWriter(e.sums)
	return nil
}

// readPage writes the lines of one page as they arrive: each text into
// texts/ unless it is there, each record into records.ndjson and
// SHA256SUMS. Everything is checked before it is written.
func (e *export) readPage(stream io.Reader) (pageResult, error) {
	var page pageResult
	reader := bufio.NewReaderSize(stream, 1<<20)
	for {
		line, err := readLine(reader)
		if errors.Is(err, io.EOF) && len(line) == 0 {
			return page, nil
		}
		if errors.Is(err, io.EOF) {
			// The server ends every line; this page stopped in one.
			failure := exit.New(exit.Unreachable, "the page broke off in the middle of a line")
			failure.Away = true
			return page, failure
		}
		if err != nil {
			return page, err
		}
		line = line[:len(line)-1]
		switch {
		case bytes.HasSuffix(line, []byte(recordType)):
			if err := e.writeRecord(line); err != nil {
				return page, err
			}
			page.records++
		case bytes.HasSuffix(line, []byte(textType)):
			written, err := e.writeText(line)
			if err != nil {
				return page, err
			}
			if written {
				page.texts++
			}
		default:
			return page, exit.New(exit.Failed, "the export sent a line that is neither a record nor a text; this srw may be older than the server")
		}
	}
}

// readLine reads up to and with the next newline, at most maxRecordBytes.
func readLine(reader *bufio.Reader) ([]byte, error) {
	var line []byte
	for {
		chunk, err := reader.ReadSlice('\n')
		line = append(line, chunk...)
		if len(line) > maxRecordBytes {
			return nil, exit.New(exit.Failed, "a line of the export is larger than %d MiB", maxRecordBytes>>20)
		}
		if !errors.Is(err, bufio.ErrBufferFull) {
			return line, err
		}
	}
}

// writeRecord checks a record line and writes it as {"digest","record"}
// with the record's bytes as they arrived, and its SHA256SUMS line.
func (e *export) writeRecord(line []byte) error {
	digest, err := recordHead(line)
	if err != nil {
		return exit.New(exit.Failed, "the export sent a record line that %v", err)
	}
	record := line[recordStart : len(line)-len(recordType)]
	if err := checkDigest(digest, record); err != nil {
		return exit.New(exit.Failed, "a record of the export %v; the page was not kept", err)
	}
	var named struct {
		Work struct {
			ID string `json:"id"`
		} `json:"work"`
	}
	if err := json.Unmarshal(record, &named); err != nil || !isUUID(named.Work.ID) {
		return exit.New(exit.Failed, "a record of the export (%s) names no work id", digest)
	}
	written := []byte{}
	written = append(written, line[:recordStart]...)
	written = append(written, record...)
	written = append(written, "}\n"...)
	if _, err := e.recordsOut.Write(written); err != nil {
		return exit.New(exit.Failed, "cannot write %s: %v", e.records.Name(), unwrapPath(err))
	}
	if _, err := fmt.Fprintf(e.sumsOut, "%s  %s\n", named.Work.ID, digest); err != nil {
		return exit.New(exit.Failed, "cannot write %s: %v", e.sums.Name(), unwrapPath(err))
	}
	return nil
}

// writeText checks a text line and writes the text to texts/<hex> unless
// a page wrote it before. It says whether it wrote the file.
func (e *export) writeText(line []byte) (bool, error) {
	var text struct {
		Body   *string `json:"body"`
		SHA256 string  `json:"sha256"`
		Type   string  `json:"type"`
	}
	if err := json.Unmarshal(line, &text); err != nil || text.Body == nil || text.Type != "text" {
		return false, exit.New(exit.Failed, "the export sent a text line that is not one")
	}
	body := []byte(*text.Body)
	if computed := sha256Of(body); computed != text.SHA256 {
		return false, exit.New(exit.Failed, "a text of the export does not match its hash: it names %s, the text hashes to %s", text.SHA256, computed)
	}
	// The hash was computed here, so the name is 64 hex digits.
	path := filepath.Join(e.dir, textsDir, strings.TrimPrefix(text.SHA256, "sha256:"))
	if _, err := os.Stat(path); err == nil {
		return false, nil
	}
	if err := writeFileAtomically(path, body); err != nil {
		return false, err
	}
	return true, nil
}

// commit makes a page that was read whole part of the export: the files
// are flushed to the disk before the cursor file names their new sizes.
func (e *export) commit(page pageResult) error {
	sizes := [2]int64{}
	for index, file := range []struct {
		out  *bufio.Writer
		file *os.File
	}{{e.recordsOut, e.records}, {e.sumsOut, e.sums}} {
		if err := file.out.Flush(); err != nil {
			return exit.New(exit.Failed, "cannot write %s: %v", file.file.Name(), unwrapPath(err))
		}
		if err := file.file.Sync(); err != nil {
			return exit.New(exit.Failed, "cannot write %s: %v", file.file.Name(), unwrapPath(err))
		}
		size, err := file.file.Seek(0, io.SeekCurrent)
		if err != nil {
			return exit.New(exit.Failed, "cannot write %s: %v", file.file.Name(), unwrapPath(err))
		}
		sizes[index] = size
	}
	e.state.RecordsBytes, e.state.SumsBytes = sizes[0], sizes[1]
	e.state.Pages++
	e.state.Records += page.records
	if page.next == "" {
		e.state.Cursor, e.state.Complete = nil, true
	} else {
		next := page.next
		e.state.Cursor = &next
	}
	return e.saveState()
}

func (e *export) saveState() error {
	data, err := json.MarshalIndent(e.state, "", "  ")
	if err != nil {
		return err
	}
	return writeFileAtomically(filepath.Join(e.dir, cursorFile), append(data, '\n'))
}
