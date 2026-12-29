---
title: srw CLI
description: Install srw, the command-line client of Superhuman Remote Worker, log in, keep configuration as files and run jobs from a terminal or a pipeline.
---

# srw CLI

`srw` is one program that talks to an SRW installation from a terminal or a
pipeline. It does two things: it keeps configuration as files (experts,
connectors, workspace templates, projects), and it runs work (start a job,
wait for it, read what the agent did, fetch the result).

It uses the same API as the Cockpit and can do what its token allows. Every
command, flag and environment variable is listed in the
[srw CLI reference](cli-reference.md).

## Install

On Linux and macOS:

```bash
curl -fsSL https://docs.superhuman-remote-worker.com/install.sh | sh
```

The script downloads the archive for your machine from the GitHub release,
checks it against the release's `checksums.txt`, and puts `srw` into
`~/.local/bin`. It does not use `sudo` and does not edit your shell profile.
Pass `--version 0.3.0` for a specific release, or `--dir /some/bin` for
another directory:

```bash
curl -fsSL https://docs.superhuman-remote-worker.com/install.sh | sh -s -- --version 0.3.0 --dir "$HOME/bin"
```

To install by hand, download `srw_<os>_<arch>.tar.gz` (`linux` or `darwin`,
`amd64` or `arm64`) and `checksums.txt` from the
[release](https://github.com/superhuman-remote-worker/srw/releases/latest),
check the archive with `sha256sum -c checksums.txt --ignore-missing`, and
unpack `srw` into a directory on your `PATH`. To check who built the
archive, name the one you downloaded:

```bash
gh attestation verify srw_linux_amd64.tar.gz --repo superhuman-remote-worker/srw
```

On Windows, download `srw_windows_amd64.zip`, unpack `srw.exe` into a
directory on your `PATH`, and run it from PowerShell. The program is not
signed, so Windows may ask before the first start.

In a pipeline you can use the image instead:
`ghcr.io/superhuman-remote-worker/srw-cli`, tagged `vX.Y.Z` and `latest`. Its
entrypoint is `srw`, so `docker run --rm -e SRW_API_URL -e SRW_TOKEN
ghcr.io/superhuman-remote-worker/srw-cli get jobs` runs one command. It has a
shell, so it also works as a job image. GitHub Actions starts a `container:`
with a command of its own; GitLab CI needs the entrypoint cleared:

```yaml
deploy-experts:
  image:
    name: ghcr.io/superhuman-remote-worker/srw-cli:v0.3.0
    entrypoint: [""]
  script:
    - srw apply -f experts/
```

Use the `srw` of your installation's version. `srw version` shows both and
warns when they differ.

## Log in

Create a personal access token in the Cockpit under **Settings → API Keys**.
For everyday use tick `jobs:read`, `jobs:write` and `resources:write`, and
`projects:write` if you want to create or delete projects from files. Then:

```bash
srw login --server https://api.example.com
```

`srw` asks for the token without showing it, checks it, and saves the server
and the token as a *context*. The server is the address of the API, the same
one the [API guide](api.md) uses.

```bash
srw whoami
```

shows the user, the server, and the token's name, scopes and expiry.
`srw logout` removes the token from your machine. It stays valid on the
server until you revoke it in the Cockpit.

## A first walkthrough

Store an expert from a file, start a job with it, wait, and fetch the result.

```yaml
# reviewer.yaml
apiVersion: srw/v1alpha1
kind: Expert
metadata:
  name: reviewer
spec:
  runtime:
    adapter: srw/v1
    config:
      config_name: worker_base
      prompts:
        persona: Review the change you are given and list concrete problems.
```

```bash
srw validate -f reviewer.yaml        # check the file, change nothing
srw apply -f reviewer.yaml           # store it
srw get experts                      # it is in the list

srw run "Review the README and write output/review.md" --expert reviewer --wait
```

`run` prints `job/<id>` and, with `--wait`, waits for the job. By default a
job stops for your review when its work is done. `srw` then exits with code
10 and says how to continue:

```bash
srw logs job/<id>                    # what the agent did
srw files job/<id> --recursive       # what it produced
srw cp job/<id>:output/review.md .   # fetch a file
srw approve job/<id>                 # accept the result
```

A job is named by its id or by the first eight characters of it. Use
`--autonomy full` when no person should be asked; the job then completes by
itself and `--wait` exits with 0.

## Configuration as files

| Command | Does |
|---|---|
| `srw validate -f FILE` | Checks syntax and structure. Stores nothing. |
| `srw preview -f FILE` | Shows what an apply would resolve to. Stores nothing. |
| `srw apply -f FILE` | Stores the resources. A Job document also starts the job. |
| `srw get KIND [NAME]` | Lists experts, projects, connectors, workspace templates, jobs, scheduled jobs or sessions, or shows one. |
| `srw export KIND NAME` | Prints a stored resource as a manifest you can apply again. |
| `srw delete KIND NAME` | Deletes a stored resource, a project or a job. |

`-f` can be repeated, and a directory means its `.yaml`, `.yml` and `.json`
files. Several files are checked and applied as one bundle, and an error
names the file it is in.

An expert's skill list may name a skill folder next to the manifest, the way
Kustomize's `configMapGenerator` names files:

```yaml
# reviewer.yaml, next to skills/interview-notes/SKILL.md
spec:
  runtime:
    adapter: srw/v1
    config:
      config:
        skills:
          - $ref: code-review
          - file: skills/interview-notes
```

`srw` reads the folder and sends its files inline, so the server stores the
skill and never reads a file. The folder must be inside the manifest's
folder, hold a `SKILL.md` and only text files; hidden files and
`__pycache__` are skipped. Only a manifest that names a skill folder is
rewritten before it is sent; every other file goes as it is. A manifest read
from standard input cannot name one.

`apply` asks the server for a preview first and applies exactly what the
preview saw. If someone changed a resource in between, nothing is applied
and `srw` exits with code 5; run it again. To apply exactly what you
reviewed, save the preview and pass it back:

```bash
srw preview -f team.yaml > plan.json
srw apply -f team.yaml --plan plan.json
```

By default a file is stored in your own account. `--project NAME` stores it
in a project, and `--catalog` in the shared catalog (admins only).

The manifest format is described in the
[manifest examples](https://github.com/superhuman-remote-worker/srw/tree/main/examples/manifests).

## Running work

| Command | Does |
|---|---|
| `srw run "TASK"` | Starts a job. The task can also come from `-f FILE` or standard input. |
| `srw run "TASK" --at TIME` or `--in DELAY` | Plans a job that starts once, later (see [below](#start-a-job-later)). |
| `srw wait JOB` | Waits and reports the outcome as an exit code. |
| `srw logs JOB` | Prints what the agent did. `-f` follows a running job. |
| `srw describe job JOB` | Status, why it stopped, the agent's task list, to-dos and the completion report. |
| `srw files JOB` and `srw cp JOB:PATH DEST` | Lists and copies the job's files. |
| `srw record job/JOB` | Saves the job's run record: how it ran, as the API serves it. |
| `srw cancel`, `pause`, `resume`, `approve` | Control a job. `resume --feedback "…"` sends a job in review back to work; a job in review needs the feedback. |

`files` and `cp` read current stored files for a virtual job. Jobs with Git
show their last push; newer edits appear after the next push. Virtual files
remain accessible after the job ends, until the job is deleted. Framework
files stay hidden. An unavailable store reports an error.

`srw record` checks a run record's digest and writes its bytes unchanged, so
the file can be cited by that digest. `srw record session/ID` saves a
session's, `srw get jobs -o name | srw record - --dir DIR` one file per job,
and `srw record --project PROJECT --dir DIR` exports a project's; running it
again continues an interrupted export. [Reproducing a job](reproducing-a-job.md)
says what a record holds.

`srw run --network no-internet` runs a job whose workspace reaches only the
cluster's own services. The other networks are `internet-only` (the public
internet too) and `home-allowed` (private and LAN addresses too). Without the
flag the job gets its project's default network, then the installation's.
Anyone may choose a narrower network than the default; only an admin may
choose a wider one, and the server's refusal names the networks you may
choose. `srw describe job` shows the network a job runs on and where it came
from.

### Start a job later

```bash
srw run -f report.md --at 2027-01-15T15:00 --timezone Europe/Berlin
srw run "Check the deployment again" --in 3h

srw get scheduledjobs                # what is planned, and what could not start
srw cancel scheduledjob/<id>         # it does not start
```

The job starts once, at that time, and is an ordinary job from then on, with an
id of its own. All other flags of `srw run` apply to it, except `--wait`. `srw`
prints in words when it will run, so check the weekday and the zone there.

- `--at` takes a date and a clock time. Without `--timezone` it is read in the
  time zone of your account (in the Cockpit: Settings, General). `srw` does not guess
  one from your computer.
- `--in` takes a delay: `45m`, `3h`, `2d` or `1h30m`.
- A job that the server refuses when its time comes is not started. It stays in
  the list as `failed` with the reason, and the person it belongs to gets a
  notification.
- `srw get scheduledjobs --status started` lists those that did start; with
  `-o json` each has the `job_id` of its job.

To change the time or the task, use the Cockpit, or send the change to the API:

```bash
echo '{"start_in": "2h"}' | srw api -X PATCH /api/scheduled-jobs/<id> --input -
```

For work that repeats, use an [automation](api.md#automations).

A project's default network has no command of its own. Set it through the API
with a token that has the `admin` scope; a project owner without one sets it in
the Cockpit's project settings:

```bash
echo '{"network_tier": "no-internet"}' | srw api -X PATCH /api/projects/PROJECT_ID --input -
echo '{"network_tier": null}' | srw api -X PATCH /api/projects/PROJECT_ID --input -  # the installation's default again
```

## Your legion

`srw legion` shows one block per project. Each officer gets one dot at the top,
followed by one dot per job, ordinary automation and session in the colour of
its model. A ringed dot (`⊙`) is working or waiting for you. A block shows up
to 13 units below the officers and counts the rest as `+N`. The legend names each model with the
number of dots on it, and counts all units by state. It stands beside the
grid on a terminal of 80 columns or more, and under it otherwise:

```text
Platform     9 units, 1 officer, 3 projects
●
⊙ ⊙ ● ● +2   Dots by model
             a ● Claude Opus 5.5 · Anthropic     3
Research     b ● DeepSeek V4.1 Flash · DeepSeek  3
⊙ ●          c ● GPT-6.2 · OpenAI                2
             ⊙ working, or waiting for you
No project   Officers appear above the other dots
●
             Units by state
             waiting for you                     1
             working                             2
             standing by                         6
             paused                              0
```

- **Colour follows the terminal.** `NO_COLOR` turns it off, and
  `FORCE_COLOR`, or `CLICOLOR_FORCE` other than `0`, turns it on in a pipe.
  `COLORTERM`, `TERM` and `WT_SESSION` tell `srw` how many colours the
  terminal has. A model's colour is the shade the Cockpit's dark theme gives
  it (see [Model colours](models.md#model-colours)), or the nearest one the
  terminal has; Ink is the terminal's own text colour. Models that share a
  colour in the Cockpit share it here.
- **Letters where dots would not tell the models apart.** Without colour (in
  a pipe or with `NO_COLOR`), on a terminal of 16 colours, on Windows outside
  Windows Terminal, and when two different model colours would look the same
  on this terminal, every dot is its model's letter from the legend (`a`,
  `b`, …), in upper case when it is working or waiting for you.
- **Your personal project is "Personal project".** As in the Cockpit, the
  block of your own personal project reads **Personal project** while it has
  the name it got at sign-up; a name you gave it shows as is, and another
  user's personal project shows its name with the owner in brackets. `srw`
  asks `GET /api/auth/me` which project is yours.
- **`--mine`.** With a token that has the `admin` scope, the legion holds
  everyone's jobs, automations and officers, as **All data** does in the
  Cockpit; `--mine` shows what **Only my data** shows. Sessions are always
  your own.
- **`-o json` or `-o yaml`** prints the server's answer,
  `GET /api/me/legion`, unchanged, with the projects' stored names. There is
  no `-o name`.

The terminal changes how the grid looks, never what it says: in a pipe it is
the same grid, in letters.

## Memories

Without a flag, `srw memory` reads and changes your own note. A project has
[memories](api.md#memories) of its own, and a job that starts with one goes on
as whoever it belongs to:

```bash
srw memory new website/Anna
srw memory names website
srw run "Check the links on the start page" -p website --memory Anna
srw memory list --of website/Anna
srw memory add "The staging site needs the VPN." --of website/Anna --section rules
```

`--of PROJECT/NAME` selects a memory for `list`, `add`, `edit`, `rm`, `history`
and `restore`. `--officer PROJECT/NAME` selects the one an officer has, for the
first four. `rename` and `delete` need the owner's role in the project,
everything else that changes a memory the editor's.

The headings of these memories are `rules` (how to work), `handled` (handled
work, the default), `open` (open work) and `references`.

Use a token with `memory:read` for listing and `memory:write` for edits.
Resolving a project name also needs `jobs:read`. A project ID works directly.

## Knowledge bases

```bash
srw kb list                                             # the ones you can reach
srw kb list Home --tag family --sort title              # the notes of one
srw kb list Home --property 'due<=2027-01-31' --sort property.due
srw kb get Home shopping                                # a note's text
srw kb search 'how do we renew certificates'            # by meaning and words
srw kb search --kind file receipts --kb Home --limit 10 # files including similar pictures
srw kb search --kind file 'blue bowl on a table' --kb Home
srw kb search --kind note receipts -o name              # note IDs only
srw kb search --mode exact --kb Home -- '- [ ]'         # every open item, with its line

srw kb create Home 'Summer party' --type plan --set due=2027-06-12 -f party.md
srw kb edit Home shopping --old '- [ ] Milk' --new '- [x] Milk' --line
srw kb edit Home shopping --append '- [ ] Soap' --section Drugstore
srw kb mv Home shopping lists/                          # keep the file name
srw kb mv Home shopping lists/groceries                 # rename it
srw kb batch Home -f party.yaml --dry-run               # check the changes
srw kb batch Home -f party.yaml --message 'Plan the party menu'

srw kb history Home shopping --limit 5                  # the last five changes
srw kb history Home shopping COMMIT                     # the text at that commit
srw kb restore Home shopping COMMIT --id old-list       # a copy beside the original
srw kb restore Home shopping COMMIT --version VERSION

srw kb rm Home shopping
srw kb deleted Home                                     # notes you can bring back
srw kb restore Home shopping                            # undo the deletion
```

`srw kb search` shows up to five matching files after the notes. Each path
comes with its size and, when available, a label and the IDs of notes that
show it. Use `--kind file` to search files alone and apply `--limit` to them.
With [picture search](models.md#search-in-pictures) on, the default
`hybrid` mode also looks at what pictures show. A files-only search
includes the closest pictures even below the model's **Lowest score**.
Use `--kind file --mode words` for names, folders and link labels alone.
Picture search notices and the number of pictures still waiting for the
model go to standard error.
Use `--kind note` for notes alone. Giving both flags searches both.
With `-o name`, `file/knowledge/…` lines follow the `note/ID` lines.
Older servers can still search notes if you leave out `--kind`.

An edit changes only what it names, in the newest text. `-f` replaces the whole
text and needs `--version` or `--overwrite`. The same goes for restoring a note
that still exists. Use the `version` from `srw kb get Home shopping -o json`
for `VERSION`. With `--overwrite` you replace whatever is there.

`srw kb mv` keeps the note's ID. End a folder with `/` to keep the file
name too. Use `knowledge/` to move a note back to the top folder.
When moving by note ID, `srw` adds `.md` if missing. So `lists/groceries` becomes
`knowledge/lists/groceries.md` and `test.v2` becomes `knowledge/test.v2.md`.
Leave `[`, `]`, `#`, `^` and `|` out of the whole path and avoid `.md.md`
at the end. Use `--message` for the commit and `--version` to move only
the version you read.

The command prints the new path and how many other files had
[links updated](api.md#how-links-work). Use `-o json` to see which files,
or `--no-links` to leave all links alone. A move skips paths outside the
knowledge folder, code examples and links in reserved header fields other
than `related`. A link in a code example can show as unresolved afterwards.

`srw kb batch` reads one JSON or YAML file, or standard input with `-f -`.
For example, save this as `party.yaml`.

```yaml
operations:
  - op: create
    title: Pie
    folder: knowledge/recipes
  - op: update
    id: shopping
    append: '- [ ] Flour'
```

The [operations](api.md#several-changes-at-once) run in order, in one
commit. `--dry-run` checks them without writing anything. Flags override
`dry_run`, `message` and `idempotency_key` in the file. Each move updates
links by default. If you move a menu with `update_links: false`, that
move leaves links alone. If you also move a recipe with `update_links: true`,
links to the recipe change even in the menu.
Use `put_file` for text, `delete_file` to delete by path and `move_file`
to move a file in the same commit as its note. Upload pictures first with
`kb upload`. See the [limits on moves](api.md#several-changes-at-once).

You get one line per operation, or the whole answer with `-o json` or
`-o yaml`. With `-o name` you get `note/ID`, or `file/PATH` for a file
without a note ID. If the server refuses the batch, nothing is written. For
`operations_refused`, `srw` exits with code 1 and prints one line per
failed operation on stderr, counting from 1. With `-o json`, `error.errors`
gives the server's indexes, counting from 0.

**If the answer is lost**, `kb create`, `kb edit`, `kb mv`, `kb restore`
and `kb batch` ask again with the same key. They do the same if the server
says the change may have been written. You can give `--idempotency-key`
yourself. If you leave it out of both the command and the file, `srw`
makes a new key for each write.

If the outcome stays unknown, `srw` exits with code 6 and prints the key
on stderr (`error.idempotency_key` with `-o json`). Repeat the same
command with `--idempotency-key KEY`, using that key and the same input,
including any file or standard input. A new key can append a line twice.

For `COMMIT`, copy the full ID from the `COMMIT` column of `srw kb history`.
`FROM` gives the old path for a move and the source commit for a restore.
History follows a note's ID across moves and works after you delete it too.
If a push renames a file without an `id:` line and changes its ID, history
under the new ID starts with `moved`. Use the old ID for earlier changes.
`history` and `deleted` fetch all pages unless you set `--limit`. With
`-o json` each list is in `items`.

Leave out `COMMIT` to bring back the last version before deletion. With
`--id` you create a new note whose history starts with `restored`. Use
`--path knowledge/lists/shopping.md` to give a deleted note or a copy a
different path. Use `--message` to explain a [restore](api.md#history-and-undo).

`srw kb deleted` leaves out notes created and deleted by pushes between
repository checks. Removing a note leaves its history in Git. Deleting
the whole project also deletes its managed repository.

A knowledge base is named by its name or its ID, a note by its ID. `--property`
filters by any field of the notes' headers. A field that no note has is named on
stderr, and so is a search that could only compare words because the embedding
model did not answer. A token can be limited to one knowledge base
(`knowledge:read:<id>`); see
[A token for one knowledge base](api.md#a-token-for-one-knowledge-base).

### Files and pictures

Use `srw kb files` to see paths, sizes in bytes and versions. Give a prefix
to narrow the list. With `--json`, the entries are in `items`. With `-o name`
you get one path per line.

```bash
srw kb upload Garden bowl.png knowledge/pics/
srw kb files Garden knowledge/pics/ --json
srw kb download Garden knowledge/pics/bowl.png -o copy.png
srw kb mv Garden knowledge/pics/bowl.png knowledge/menu/
srw kb rm Garden knowledge/menu/bowl.png --yes --json
```

`upload` creates `knowledge/<file name>` by default. Give the full path to
name the file or end a folder with `/` to keep its name. For a note, upload
the whole `.md` file, including its header. Use `--version VERSION` to replace
only the version you saw in `kb files`. Use `--replace` to replace whatever
is there. The server gives its limit if your file is too large.

If the upload reply is lost, `srw` exits with code 6. You can repeat a
guarded upload with the same bytes. A file that already has those bytes
needs no new commit. Check the current version before repeating `--replace`
so you do not overwrite another edit.

`download` saves the file under its name in the current folder. Use `-o FILE`
for another name, `-o DIR` for an existing folder or `-o -` for a pipe.
`srw` refuses to print the bytes on a terminal. It replaces a local file
only with `--force` and only after the download finishes. With a file on
disk, `--json` prints the local destination, remote path, version and size.

`mv` and `rm` take either a note ID or a path starting with `knowledge/`.
When moving by path, give the complete new file name including any extension.
A final `/` keeps the name. Use `--version` to guard either command.
`rm` asks first on a terminal and needs `--yes` elsewhere.

To [undo a file deletion](api.md#move-delete-and-undo), copy `previous_commit`
from the `rm --json` answer above and use it for `COMMIT`.

```bash
srw kb download Garden knowledge/menu/bowl.png --commit COMMIT -o saved.png
srw kb upload Garden saved.png knowledge/menu/bowl.png
```

These file commands need a project knowledge base and a server that lists
`files` in `knowledge_api` at `GET /api/version`.

## Everything else

`srw api PATH` sends a request with your token to any path of the API and
prints the answer. Use it for a route that has no command of its own:

```bash
srw api /api/models
srw api '/api/jobs?status=failed&limit=5'
srw api -X POST /api/jobs --input job.json
```

The method is `GET` unless `-X` names another. The token goes only to the
configured server; an address of another server is refused. The routes are
described in the [API guide](api.md).

`srw cache list` and `srw cache delete` show and remove the prepared
workspace artifacts of an account, a project or the shared catalog. They
need an installation that runs VM workspaces.

## Output and exit codes

Tables are for people. For a script, add `-o json`, `-o yaml` or `-o name`
(`kind/id`), or set `SRW_OUTPUT`. The
format never depends on whether the output goes to a terminal.
`validate`, `preview`, `apply` and `api` print JSON by default.
All `kb` commands accept `--json`. On `kb download`, `-o` names the
destination.

| Code | Meaning |
|---|---|
| 0 | Success |
| 1 | The operation failed (anything not listed below) |
| 2 | Wrong usage |
| 3 | Not logged in, or the token may not do this |
| 4 | Not found: the API says the object does not exist |
| 5 | Conflict: something changed in between |
| 6 | The outcome is unknown. A change was sent and the answer was lost, the server could not confirm the write, or a proxy answered after passing the request on (a 502 or a timeout). |
| 7 | The API could not be reached, or its certificate was not accepted. Also a proxy's answer in the API's place, such as Cloudflare's 52x, unless the request was a change that may have reached the API (then 6) |
| 8 | `wait`: the job failed or was cancelled |
| 9 | `wait`: timed out |
| 10 | `wait`: the job stopped and needs a person |
| 130 | Interrupted |

`srw validate`, `srw preview`, `srw export`, `srw kb search` and
`srw kb batch --dry-run` change nothing. If the connection breaks, `srw`
asks again. If it still gets no answer, it exits with code 7.

Errors go to standard error, one line per issue for a person, or
`{"error": {...}}` when the command's output is JSON.

## Token scopes per command

| Commands | Scopes the token needs |
|---|---|
| `whoami`, `version` | any |
| `get`, `describe`, `logs`, `wait`, `files`, `cp`, `record`, `validate`, `preview`, `export`, `cache list` | `jobs:read` |
| `get sessions`, `record session/ID` | `chat:read` |
| `record --project … --kind session` | `jobs:read` and `chat:read` |
| `kb list`, `kb get`, `kb search`, `kb history`, `kb deleted`, `kb files`, `kb download` | `knowledge:read`, or `knowledge:read:ID` for one knowledge base |
| `kb create`, `kb edit`, `kb mv`, `kb batch`, `kb rm`, `kb restore`, `kb upload` | `knowledge:write` and also `knowledge:read` to look up a name, or `knowledge:write:ID` for one knowledge base, which includes reading |
| `memory` | `memory:read`, or `memory:write` to change something; also `jobs:read` to name a project by its name |
| `legion` | `jobs:read`; your sessions show only with `chat:read` as well |
| `run`, `cancel`, `pause`, `resume`, `approve`, `delete job` | `jobs:write`; also `jobs:read` for names, id prefixes and `delete job` |
| `apply`, `delete` of a stored resource | `resources:write` |
| `apply` with a Job document | also `jobs:write` |
| `apply` or `delete` of a Project | also `projects:write` |
| Changes to the shared catalog, `cache delete` | `admin` |
| `api` | what the route needs; see the [scope table](api.md#scopes) |

A token without the `admin` scope acts without admin rights even when its
owner is an admin. `srw whoami` says so.

## In a pipeline

Set two variables instead of logging in. A saved login is not used then.

```bash
export SRW_API_URL=https://api.example.com
export SRW_TOKEN=ak_...        # from your secret store

srw apply -f experts/
srw run -f task.md --expert reviewer --autonomy full --wait --timeout 2h
```

- `--autonomy full` lets the job complete without a person. A job whose agent
  could not do the task then ends as failed, so `--wait` reports it. Without it the
  job stops for review and `--wait` exits with 10. If a review is what you
  want, `srw wait JOB --for status=pending_review` exits with 0 at that
  point.
- `wait` and `logs -f` ride out a server that stops answering in the middle,
  for example during an upgrade: they ask again for up to ten minutes before
  they exit with code 7.
- `srw wait JOB --for status=pending_review && srw approve JOB` works as
  written, and so does `srw resume JOB --feedback "…"`: for a moment after a
  job stops for review the server still refuses both, and `approve` and
  `resume` send the request again for up to 20 seconds.
- When the answer to `run` is lost, srw asks again and gets the job that was
  started, not a second one. A pipeline step that may itself run again passes
  its own key, `srw run -f task.md --idempotency-key "$CI_PIPELINE_ID"`: the
  same command with the same key gets the same job, and another task with that
  key is refused (code 5). With `--at` or `--in` the same holds for the planned
  job; when that one was cancelled or could not start, srw says so and exits with
  code 1. `srw apply` takes the flag too. A server older than
  this does not know keys for `run`; srw then exits with code 6, and you look
  at `srw get jobs` before starting the job again.
- Give the pipeline its own token with only the scopes it needs.

## Several servers

Each `srw login` saves a context, named after the server unless you pass
`--context NAME`.

```bash
srw config get-contexts
srw config use-context staging
srw --context production get jobs
```

`SRW_CONTEXT` selects a context for one shell. A server given with
`--server` or `SRW_API_URL` always means "use the environment": the token
then comes from `SRW_TOKEN`, and the two ways are never mixed. In
particular, an exported `SRW_TOKEN` is never sent to the server of a saved
context.

The files are in `~/.config/srw/` on every system (or `$XDG_CONFIG_HOME/srw`,
or beside the file named by `SRW_CONFIG`): `config.yaml` holds no secret,
`credentials.yaml` holds the tokens and is readable by you only. A context
can fetch its token from a command instead, for example a password manager:

```yaml
contexts:
  production:
    server: https://api.example.com
    token-command: ["pass", "show", "srw/production"]
```

## Proxies and private certificates

`srw` uses the proxy from `HTTPS_PROXY` and `NO_PROXY`. For a server whose
certificate comes from your own certificate authority, pass `--ca-file` with
the authority's PEM file at `srw login`; it is saved with the context. Plain
`http://` is accepted only for a server on your own machine, unless you pass
`--insecure-http`.

## Security notes

- The config file can name a command that `srw` runs (`token-command`). It
  is read only from the config directory, never from the working directory.
  Do not accept a `config.yaml` from someone you would not run a script from.
- An export can contain credentials, because it is the stored document.
  `srw export` warns when it does. Keep secrets in secret references before
  a file goes into a repository.
- If you are not the owner of a resource, you see it with secret values
  removed. `srw export` refuses such a view, because applying it back would
  delete those values.
- `srw` never prints the token.

## Troubleshooting

| Message | What to do |
|---|---|
| `no server configured` | Run `srw login`, or set `SRW_API_URL` and `SRW_TOKEN`. |
| `the token is unknown, revoked or expired` | Create a new token under **Settings → API Keys**. |
| `Insufficient token scope: requires …` | Create a token that also has the named scope. |
| `this server does not have …` | The server is older than your `srw`. Install the `srw` of the server's version. |
| `the server runs SRW …, which has no legion` (or `the server has no legion`) on `srw legion` | The server is older than the legion. `srw version` shows both versions; the legion needs a newer server. |
| `the server's TLS certificate was not accepted` | Pass `--ca-file` with your certificate authority's file. |
| `the API at … is not answering: … from something in front of it` (or `from Cloudflare in front of it`) | A proxy answered instead of the API. The server may be restarting; if it stays, the address is not the API's. |
| `… got 502 … from something in front of it; the request may have reached the API before that` | A change got a proxy's answer instead of the API's (exit 6). Look at the object (`srw get`, `srw describe job`) before you send it again. `srw cancel` looks by itself and exits 0 when the job is cancelled; `srw delete job` looks and sends the delete again while the job is still there. |
| `… redirects to …` | The server address is not the API's. Check `https`, the host and the path. |
| `completion finalizing`, `job changed while control was being committed` or `pinned approval agent changed` on `srw approve` or `srw resume` | The job has only just stopped for review and the server has not finished stopping it. Both commands send the request again by themselves for up to 20 seconds. If it stays, look at the job with `srw describe job` and run the command again. |
| `The workspace of this job's last run is still being cleaned up` on `srw resume` | The job failed or was cancelled a moment ago, and the server is still saving the files of its workspace and deleting it. Nothing has changed: run the command again a minute later. If it stays for more than half an hour, an administrator has to check the workspace. |
| `The files of this job's workspace could not be saved yet` on `srw resume` | The job has ended and SRW keeps its workspace because it could not save the files in it. The refused resume makes it try again at once, so run the command again a few minutes later. The job's IDE can open the saved files then; the resumed job itself starts again from its Git repository. `srw resume JOB --discard-unsaved-files` gives the files up: they are lost for good. |
| `This job has not started yet, so it cannot take feedback` on `srw resume --feedback` | The job is still starting its workspace. Leave out `--feedback`: the job starts on its own once its workspace is ready. |
| `This job's last completion report could not be processed and is parked …` | The server could not process the job's last report and stopped trying. Resume, approve and the other job controls answer this until an administrator unparks the report (`POST /api/admin/completion-commands/{id}/unpark`, the id is in the message) or force-resolves it. `srw approve` does not ask again for this one. |
| `Workspace authority retirement is incomplete`, `The job's workspace is still being released`, `A process in the job's workspace has not ended yet`, or `strict checkpoint prune blocked by workspace recovery authority` | The server is still releasing the job's workspace. `srw delete job` asks again by itself for up to three minutes, and `srw cancel` exits 0 when the job is cancelled. If it stays, look at the job with `srw get` and run the command again. A reason can follow the first text. When it names a volume claim that is being deleted, someone deleted that claim in Kubernetes, and an administrator has to look at the workspace. |
| `Git can't be reached right now` on `srw delete job` | The Git server of the installation did not answer, or answered with an error of its own. Nothing of the job was deleted. `srw` asks again by itself for up to three minutes. It says meanwhile that the server is still releasing the job's workspace; that is not the reason here. If it stays, look at the Git server and at the log of the orchestrator. |
| `SRW can't delete its Git repository` on `srw delete job` | Nothing of the job was deleted. An administrator has to do something first; the log of the orchestrator names the reason, and `DELETE /api/jobs/{id}` in [the API](api.md) says what to do about each. Then run the command again. |
| `The job's VM does not answer, so it is being stopped from outside` on `srw delete job` | The server stops the VM and deletes its disk by itself, which takes longer than `srw` waits. Run the command again after the minutes that the message names. |
| `this version of SRW cannot delete such a disk` or `cannot finish the delete of its VM` on `srw delete job` | A disk of the job was kept when its VM was stopped, or its VM was recorded without a resource charge, or the job runs in the shared pool on a VM that only a switch of the server (`orchestrator.vmJobCancelRetention`) gives back, or its first VM was never made. Nothing was deleted and the job is unchanged. Run the command again after the server was updated. |
| `an earlier delete of its VM is not finished` on `srw delete job`, or `the delete of its VM is not finished` on `srw resume` | Somebody deleted only the VM of the job (`DELETE /api/vms/{id}`, with the job's ID), and that did not get through. The job is unchanged. Send that request again, then run the command again. If the VM does not answer, this version of the server cannot finish it: run the command again after the server was updated. |
| `the creation of its VM has stopped` on `srw delete job` | Nothing was deleted and the job is unchanged. Run `srw resume`. When the job has its VM, cancel it with `srw cancel`, then run the command again. If the message says not to cancel the job, wait until it has ended instead. |
| `the recovery of its VM is paused` on `srw delete job` | The recovery does not go on by itself. Choose **Retry recovery** at the job in the list of jobs, or cancel the job with `srw cancel` if it has not ended. Then run the command again. |
| `it could not be checked whether its node … is still there` on `srw delete job` | The VM controller could not ask the cluster about the VM's node. Run the command again after a few minutes. If it stays, look at the log of the VM controller: it names a missing permission. |
| `its stop cannot be proven` or `the stop cannot be proven` on `srw delete job` | The job's VM does not answer and waiting does not help. An operator does what the message says: starts the VM once with `virtctl`, or brings the VM's node back or removes it with `kubectl delete node`. Then you delete the job again. |

Shell completion: `srw completion bash`, `zsh`, `fish` or `powershell` print
the script and say how to load it. On macOS, bash completion needs
bash-completion v2 and a newer Bash than the system's.

## Licence

`srw` is open source under the same licence as the platform, the Apache
License 2.0. You may use it in your own pipelines, mirror it and redistribute
it; a redistribution keeps the `LICENSE` and `NOTICE` files that come in each
archive.
