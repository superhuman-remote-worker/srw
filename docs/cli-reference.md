---
title: srw CLI reference
description: Every command, flag, example and environment variable of srw, the command-line client of Superhuman Remote Worker.
---

# srw CLI reference

This page lists every command of `srw` with its flags and examples, and the
environment variables it reads. The commands are generated from the program's
own help text, so they match the version of the documentation you are
reading. For installing, logging in and a first walkthrough, see
[srw CLI](cli.md).

## Global flags

On `srw kb download`, `-o` names a destination. Use `--json` for JSON output.

| Flag | Meaning |
|---|---|
| `--ca-file string` | PEM file of certificate authorities to trust instead of the system's |
| `--context string` | Saved login to use instead of the current one (also: SRW_CONTEXT) |
| `--insecure-http` | Allow http:// for a server that is not on this machine |
| `-o, --output string` | Output format: json, yaml or name (also: SRW_OUTPUT) |
| `--server string` | API address. Uses the environment, not a saved login (also: SRW_API_URL) |
| `--token-stdin` | Read the token from the first line of standard input |

## Environment variables

| Variable | Meaning |
|---|---|
| `SRW_API_URL` | API address. Setting it uses the environment instead of a saved login, as --server does |
| `COCKPIT_API_URL` | Older name of SRW_API_URL, read when that is not set |
| `SRW_TOKEN` | Token for a server given by --server or SRW_API_URL. It is never sent to the server of a saved login. Without it, the first line of ~/.config/srw/token is used |
| `SRW_CONTEXT` | Saved login to use instead of the current one, as --context does |
| `SRW_OUTPUT` | Output format, as -o does: json, yaml or name |
| `SRW_CONFIG` | Absolute path of the config file, in place of ~/.config/srw/config.yaml. credentials.yaml is read beside it |
| `XDG_CONFIG_HOME` | When it is an absolute path, the config directory is $XDG_CONFIG_HOME/srw |
| `HTTPS_PROXY` | Proxy for requests to the API. NO_PROXY lists the hosts that bypass it |
| `NO_COLOR` | Any value but empty: srw legion prints no colour |
| `FORCE_COLOR` | Any value but empty: srw legion prints colour also into a pipe or a file, unless NO_COLOR is set |
| `CLICOLOR_FORCE` | Any value but empty or 0: as FORCE_COLOR |
| `COLORTERM` | truecolor or 24bit: srw legion uses 24-bit colour |
| `TERM` | dumb: srw legion prints no colour. A name with 256color: 256 colours. Otherwise, without COLORTERM or WT_SESSION, 16 colours |
| `WT_SESSION` | Set by Windows Terminal: srw legion uses 24-bit colour. In a Windows console without it, the legion's dots are letters |

## srw api

Send an authenticated request to any API path.

```text
srw api PATH [flags]
```

```text
Send a request to a path of the API and print the answer as it comes. This is
the way to reach a route that has no command of its own.

The method is GET unless -X names another; it is never guessed from the
input. The path starts with a slash and may carry a query string. Addresses
of other servers are refused: the token goes only to the configured server.
```

| Flag | Meaning |
|---|---|
| `-H, --header stringArray` | Request header as name:value (repeatable) |
| `-i, --include` | Print the status line and the response headers first |
| `--input string` | File to send as the request body; - reads standard input |
| `-X, --method string` | HTTP method (default GET) |

Examples:

```text
  srw api /api/models
  srw api '/api/jobs?status=failed&limit=5'
  srw api -X PUT /api/jobs/0b5c…/cancel
  srw api -X POST /api/jobs --input job.json
```

## srw apply

Store manifests, and start the jobs they describe.

```text
srw apply -f FILE [flags]
```

```text
Store the resources in the manifests. A Job document also starts the job.

srw first asks the server for a preview and then applies with what the
preview saw, so an apply is refused (exit 5) when a resource changed in
between; run it again then. To apply exactly what you reviewed, save a preview
and pass it with --plan.

The token needs resources:write. A Job document also needs jobs:write, and a
Project document projects:write.
```

| Flag | Meaning |
|---|---|
| `--account` | Your own account (the default) |
| `--catalog` | The shared catalog |
| `--dry-run string` | server: stop after the preview and print it |
| `--expected-version stringArray` | IDENTITY=VERSION for one resource (repeatable) |
| `--expected-versions string` | JSON file: resource identity to resourceVersion |
| `-f, --file stringArray` | Manifest file or directory; repeatable; - reads standard input |
| `--format string` | Format of the files: json or yaml (default: by extension, else yaml) |
| `--idempotency-key string` | Send the identical request with the same key to recover a lost answer |
| `--plan srw preview` | JSON output of srw preview for these same files and scope |
| `--plan-revision string` | The planRevision of a preview you reviewed |
| `-p, --project string` | A project, by name or id |
| `--scope-kind string` | Scope kind: Account, Project or Catalog (with --scope-name) |
| `--scope-name string` | Scope name: me, a project id, or shared (with --scope-kind) |

Examples:

```text
  srw apply -f team.yaml
  srw apply -f team.yaml --dry-run=server
  srw apply -f job.yaml --idempotency-key "$CI_PIPELINE_ID"
```

## srw approve

Approve a job that stopped for review.

```text
srw approve JOB [flags]
```

```text
Approve a job that stopped for a person. A job that stopped at the end of its
work completes. A job that stopped between two phases continues with the
next phase.

A job shows that it stopped for review a moment before the server has
finished stopping it. An approval in that moment is refused as a conflict;
srw sends it again for up to 20 seconds while the job still waits for review.
```

| Flag | Meaning |
|---|---|
| `--notes string` | A note for the record (used when the job completes) |

## srw cache

Inspect or evict prepared workspace artifacts.

```text
List or delete the prepared workspace artifacts of a scope. The server needs
Kubernetes manifest hosting and a VM provisioner for these.
```

## srw cache delete

Delete one prepared workspace artifact.

```text
srw cache delete ARTIFACT_ID [flags]
```

| Flag | Meaning |
|---|---|
| `--account` | Your own account (the default) |
| `--catalog` | The shared catalog |
| `-p, --project string` | A project, by name or id |
| `--scope-kind string` | Scope kind: Account, Project or Catalog (with --scope-name) |
| `--scope-name string` | Scope name: me, a project id, or shared (with --scope-kind) |

## srw cache list

List the prepared workspace artifacts of a scope.

```text
srw cache list [flags]
```

| Flag | Meaning |
|---|---|
| `--account` | Your own account (the default) |
| `--catalog` | The shared catalog |
| `-p, --project string` | A project, by name or id |
| `--scope-kind string` | Scope kind: Account, Project or Catalog (with --scope-name) |
| `--scope-name string` | Scope name: me, a project id, or shared (with --scope-kind) |

## srw cancel

Cancel a job, or one that is planned.

```text
srw cancel JOB
```

```text
Cancel a job. It ends as cancelled.

`srw cancel scheduledjob/ID` cancels a job that is planned for later (srw run
--at, --in): it does not start. It also clears away one that could not start.

The server releases the job's workspace before it answers, which can take a
while. If it answers with an error although the job did end cancelled, srw
says so and exits 0.
```

## srw completion

Generate the autocompletion script for the specified shell.

```text
Generate the autocompletion script for srw for the specified shell.
See each sub-command's help for details on how to use the generated script.
```

## srw completion bash

Generate the autocompletion script for bash.

```text
srw completion bash
```

```text
Generate the autocompletion script for the bash shell.

This script depends on the 'bash-completion' package.
If it is not installed already, you can install it via your OS's package manager.

To load completions in your current shell session:

	source <(srw completion bash)

To load completions for every new session, execute once:

#### Linux:

	srw completion bash > /etc/bash_completion.d/srw

#### macOS:

	srw completion bash > $(brew --prefix)/etc/bash_completion.d/srw

You will need to start a new shell for this setup to take effect.
```

| Flag | Meaning |
|---|---|
| `--no-descriptions` | disable completion descriptions |

## srw completion fish

Generate the autocompletion script for fish.

```text
srw completion fish [flags]
```

```text
Generate the autocompletion script for the fish shell.

To load completions in your current shell session:

	srw completion fish | source

To load completions for every new session, execute once:

	srw completion fish > ~/.config/fish/completions/srw.fish

You will need to start a new shell for this setup to take effect.
```

| Flag | Meaning |
|---|---|
| `--no-descriptions` | disable completion descriptions |

## srw completion powershell

Generate the autocompletion script for powershell.

```text
srw completion powershell [flags]
```

```text
Generate the autocompletion script for powershell.

To load completions in your current shell session:

	srw completion powershell | Out-String | Invoke-Expression

To load completions for every new session, add the output of the above command
to your powershell profile.
```

| Flag | Meaning |
|---|---|
| `--no-descriptions` | disable completion descriptions |

## srw completion zsh

Generate the autocompletion script for zsh.

```text
srw completion zsh [flags]
```

```text
Generate the autocompletion script for the zsh shell.

If shell completion is not already enabled in your environment you will need
to enable it.  You can execute the following once:

	echo "autoload -U compinit; compinit" >> ~/.zshrc

To load completions in your current shell session:

	source <(srw completion zsh)

To load completions for every new session, execute once:

#### Linux:

	srw completion zsh > "${fpath[1]}/_srw"

#### macOS:

	srw completion zsh > $(brew --prefix)/share/zsh/site-functions/_srw

You will need to start a new shell for this setup to take effect.
```

| Flag | Meaning |
|---|---|
| `--no-descriptions` | disable completion descriptions |

## srw config

Manage the saved logins (contexts).

```text
A context is one server with its options. `srw login` creates one; these
commands list, switch, change and remove them. Tokens are kept in a separate
file and are never shown.

The config file can name a command that prints the token (token-command), so
it is read only from the config directory, never from the working directory.
```

## srw config delete-context

Remove a context and its saved token.

```text
srw config delete-context NAME
```

## srw config get-contexts

List the contexts.

```text
srw config get-contexts
```

## srw config set-context

Create a context, or change its server and options.

```text
srw config set-context NAME [flags]
```

```text
Create a context, or change one. Uses the global flags --server, --ca-file
and --insecure-http, and --project for the default project. It stores no
token; `srw login --context NAME` does.
```

| Flag | Meaning |
|---|---|
| `--project string` | Default project of the context (a name or an id) |

## srw config use-context

Make a context the current one.

```text
srw config use-context NAME
```

## srw config view

Print the config file's content, without tokens.

```text
srw config view
```

## srw cp

Copy a job file to this machine.

```text
srw cp JOB:PATH (DEST | -)
```

```text
Copy one job file to a local file, or to standard output with -.
Virtual jobs show current stored files (up to 50 MiB). Jobs with Git
show their last push; their file size limit is 10 MiB.
```

Examples:

```text
  srw cp job/0b5c2f6e:output/report.md report.md
  srw cp 0b5c2f6e:output/report.md - | less
```

## srw delete

Delete a stored resource, a project or a job.

```text
srw delete (UID | KIND NAME) [flags]
```

```text
Delete a resource. On a terminal srw asks first; elsewhere it needs --yes, or
--expected-version for a stored resource addressed by its UID.

Deleting a project deletes the whole project: its repositories, its cloud
folder and its group. The token needs resources:write, and projects:write for
a project.

Deleting a job also releases its workspace, which can take a minute or two
after the job has ended. srw waits for it: it asks again while the server
answers that it is still releasing the workspace. When the answer is lost on
the way, srw looks at the job and sends the delete again while the job is
still there.
```

| Flag | Meaning |
|---|---|
| `--account` | Your own account (the default) |
| `--catalog` | The shared catalog |
| `--expected-version int` | Delete only if the resource is still at this version |
| `-p, --project string` | A project, by name or id |
| `--scope-kind string` | Scope kind: Account, Project or Catalog (with --scope-name) |
| `--scope-name string` | Scope name: me, a project id, or shared (with --scope-kind) |
| `-y, --yes` | Do not ask |

Examples:

```text
  srw delete expert reviewer
  srw delete 0b5c2f6e-… --expected-version 4
```

## srw describe

Show what a job is doing and why it stopped.

```text
srw describe job JOB
```

```text
One screen about a job: its status, why it is where it is, its to-dos, what
it handed over when it stopped, and its completion report.
```

Examples:

```text
  srw describe job 0b5c2f6e
  srw describe job/0b5c2f6e
```

## srw export

Print a stored resource as a manifest that can be applied again.

```text
srw export (UID | KIND NAME) [flags]
```

```text
Print the manifest a resource was stored from, as YAML, or as JSON with
-o json. This is the one output that is meant to be applied again.

A reader who is not the owner gets the document with secret values removed.
Applying such a file would remove those values, so export refuses it unless
--allow-redacted is given. An owner's export can contain credentials: keep
secrets in secret references before a file goes into a repository.
```

| Flag | Meaning |
|---|---|
| `--account` | Your own account (the default) |
| `--allow-redacted` | Export a document that has secret values removed |
| `--catalog` | The shared catalog |
| `-p, --project string` | A project, by name or id |
| `--scope-kind string` | Scope kind: Account, Project or Catalog (with --scope-name) |
| `--scope-name string` | Scope name: me, a project id, or shared (with --scope-kind) |

Examples:

```text
  srw export expert reviewer > reviewer.yaml
  srw export 0b5c2f6e-…
```

## srw files

List a job's files.

```text
srw files JOB [PATH] [flags]
```

```text
List a job's files. Virtual jobs show their current stored files.
Jobs with Git show the files from their last push.
```

| Flag | Meaning |
|---|---|
| `-r, --recursive` | List subdirectories too |

Examples:

```text
  srw files job/0b5c2f6e
  srw files 0b5c2f6e output --recursive
```

## srw get

List objects, or show one.

```text
srw get [KIND [NAME] | UID] [flags]
```

```text
List what you can see of a kind, or show one object.

Kinds: job, expert, project, workspacetemplate, connector, session, scheduledjob (singular or plural; wt is short for
workspacetemplate). Experts, projects and connectors are listed as the Cockpit
lists them, voices for live jobs among the experts with the type "voice".
--stored shows the manifest store's view of one scope instead.

Scheduled jobs are those planned to start once at a set time (srw run --at).
The list has what is still to come and what could not start; --status planned,
started, failed or cancelled chooses.

Two older forms print JSON: `srw get UID` reads one stored resource, and
`srw get [--kind KIND]` without a kind argument lists the stored resources of
a scope.
```

| Flag | Meaning |
|---|---|
| `--account` | Your own account (the default) |
| `--all` | Jobs, sessions: read every page, not only the first |
| `--catalog` | The shared catalog |
| `--kind string` | With no kind argument: only stored resources of this manifest kind |
| `--limit int` | Jobs, scheduled jobs: how many to read per request, 1 to 500 (default 50) |
| `--no-headers` | Print the table without its header line |
| `--no-trunc` | Print full ids |
| `--origin stringArray` | Jobs: only this origin, for example user or automation (repeatable) |
| `-p, --project string` | A project, by name or id |
| `--scope-kind string` | Scope kind: Account, Project or Catalog (with --scope-name) |
| `--scope-name string` | Scope name: me, a project id, or shared (with --scope-kind) |
| `--search string` | Jobs: only those whose task, name or id matches |
| `--status stringArray` | Jobs, scheduled jobs: only this status (repeatable) |
| `--stored` | Show the manifest store's view of the chosen scope |
| `--subjobs` | Jobs: also list the jobs that other jobs started |

Examples:

```text
  srw get jobs --status failed
  srw get experts
  srw get project website -o yaml
  srw get wt --project website
  srw get scheduledjobs
  srw get 0b5c2f6e-…
```

## srw kb

Work with notes and files in knowledge bases.

```text
Name a knowledge base by its name or id. A project stores notes and other
files in Git. You can also read notes from a connected knowledge base.

The token needs knowledge:read to read and knowledge:write to make changes.
For one knowledge base use knowledge:read:ID or knowledge:write:ID.
```

| Flag | Meaning |
|---|---|
| `--json` | Print the result as JSON |

## srw kb batch

Make several changes in one commit.

```text
srw kb batch KB -f FILE [flags]
```

```text
Give a JSON or YAML file with 1 to 200 entries in a list called operations.
The server applies them in order. If it refuses the batch, srw names the
operations that failed and writes nothing. Use --dry-run to check first.
```

| Flag | Meaning |
|---|---|
| `--dry-run` | Check the changes without writing them or using up the key |
| `-f, --file string` | Read the changes from this JSON or YAML file, or from standard input with - |
| `--idempotency-key string` | Repeat the same change with this key to recover a lost answer (default: a new key per run) |
| `--message string` | Commit message for all changes |

Examples:

```text
  srw kb batch Home -f recipes.yaml --dry-run
  srw kb batch Home -f recipes.yaml --message 'Sort the recipes'
  echo '{"operations":[{"op":"create","title":"Soup"}]}' | srw kb batch Home -f -
```

## srw kb create

Create a note.

```text
srw kb create KB TITLE [flags]
```

```text
Create a note. Its id is made from the title. If a note has that id already, srw
says so and creates nothing.
```

| Flag | Meaning |
|---|---|
| `--description string` | One sentence that says what is in the note |
| `-f, --file string` | Read the text from this file, or from standard input with - |
| `--folder string` | Folder for the note, e.g. knowledge/recipes |
| `--id string` | The note's id, instead of one made from the title |
| `--idempotency-key string` | Repeat the same change with this key to recover a lost answer (default: a new key per run) |
| `--message string` | Commit message |
| `--set stringArray` | A header field of your own, NAME=VALUE; NAME= removes it; can be repeated |
| `--status string` | active, resolved, superseded or archived |
| `--tag stringArray` | A tag; can be repeated |
| `--type string` | What kind of note it is, e.g. plan, decision or issue |

Examples:

```text
  srw kb create Home 'Summer party' --type plan --set due=2027-06-12 -f party.md
  echo '- [ ] Milk' | srw kb create Home Shopping --folder knowledge/lists -f -
```

## srw kb deleted

List deleted notes you can bring back, newest first.

```text
srw kb deleted KB [flags]
```

| Flag | Meaning |
|---|---|
| `--limit int` | At most this many notes (default all) |
| `--no-headers` | Leave the table's header line out |
| `--no-trunc` | Print ids in full on a terminal as well |

Examples:

```text
  srw kb deleted Home
```

## srw kb download

Copy a file from a knowledge base to this machine.

```text
srw kb download KB PATH [flags]
```

```text
Give a path from srw kb files. The file keeps its name in the current folder
unless you give -o. Use -o - to pipe the bytes to another command.
With --json, a download to disk prints the destination, version and size.
```

| Flag | Meaning |
|---|---|
| `--commit string` | Read the file at this commit |
| `--force` | Replace an existing local file |
| `-o, --output string` | Local file, folder or - for standard output |

Examples:

```text
  srw kb download Garden knowledge/pictures/bowl.png
  srw kb download Garden knowledge/soup.md --commit COMMIT -o - | less
```

## srw kb edit

Change the text or the fields of a note.

```text
srw kb edit KB NOTE [flags]
```

```text
Change a note. Everything you do not name stays as it is, and what somebody else
changed in the meantime stays too.

-f replaces the whole text. Say which version you read with --version (from
`srw kb get KB NOTE -o json`), or --overwrite to replace whatever is there.
```

| Flag | Meaning |
|---|---|
| `--all` | Replace --old everywhere |
| `--append string` | Text for the end of the note, on a line of its own |
| `--description string` | One sentence that says what is in the note |
| `-f, --file string` | Replace the whole text with this file, or standard input with - |
| `--idempotency-key string` | Repeat the same change with this key to recover a lost answer (default: a new key per run) |
| `--line` | --old and --new are complete lines; an empty --new removes the line |
| `--message string` | Commit message |
| `--new string` | What to put in its place |
| `--old string` | Text to replace; it must stand in the note once |
| `--overwrite` | With -f: replace whatever text is there |
| `--section string` | A heading: --append goes to the end of its section |
| `--set stringArray` | A header field of your own, NAME=VALUE; NAME= removes it; can be repeated |
| `--status string` | active, resolved, superseded or archived |
| `--tag stringArray` | Add this tag; can be repeated |
| `--title string` | New title |
| `--type string` | What kind of note it is, e.g. plan, decision or issue |
| `--untag stringArray` | Remove this tag; can be repeated |
| `--version string` | Change it only if it still is this version |

Examples:

```text
  srw kb edit Home shopping --old '- [ ] Milk' --new '- [x] Milk' --line
  srw kb edit Home shopping --append '- [ ] Soap' --section Drugstore
  srw kb edit Home shopping --status resolved --set due=
```

## srw kb files

List notes and other files in Git.

```text
srw kb files KB [PREFIX] [flags]
```

| Flag | Meaning |
|---|---|
| `--no-headers` | Leave the table's header line out |

Examples:

```text
  srw kb files Garden
  srw kb files Garden knowledge/pictures/ --json
```

## srw kb get

Print the text of a note.

```text
srw kb get KB NOTE
```

```text
Print the text of a note, without its header. -o json or -o yaml prints the note
with its header fields, version, links and index state.
```

Examples:

```text
  srw kb get Home shopping
  srw kb get Home shopping -o json
```

## srw kb history

List a note's changes or show its text at one commit.

```text
srw kb history KB NOTE [COMMIT] [flags]
```

```text
List the changes, newest first, even for a deleted note. FROM gives the old
path for a move and the source commit for a restore. Pass a full commit id
to read the note as it was then.
```

| Flag | Meaning |
|---|---|
| `--limit int` | At most this many changes (default all) |
| `--no-headers` | Leave the table's header line out |

Examples:

```text
  srw kb history Home shopping --limit 5
  srw kb history Home shopping 8fc251949677d7e3a58f6ef427cb6035bf92fb88
```

## srw kb list

List your knowledge bases, or the notes of one.

```text
srw kb list [KB] [flags]
```

| Flag | Meaning |
|---|---|
| `--all-tags` | With several --tag: only notes that have all of them |
| `--folder string` | Only paths that start with this, e.g. knowledge/recipes/ |
| `--limit int` | At most this many notes (default all) |
| `--no-headers` | Leave the table's header line out |
| `--no-trunc` | Print ids in full on a terminal as well |
| `--property stringArray` | Only notes with this header field: NAME=VALUE, NAME\>=VALUE, NAME\<=VALUE, or NAME; can be repeated |
| `--sort string` | modified_at, created_at, title, path or property.NAME; add :asc or :desc |
| `--status stringArray` | Only notes with this status: active, resolved, superseded or archived; can be repeated |
| `--tag stringArray` | Only notes with this tag; repeated, any of them |
| `--type stringArray` | Only notes of this type; can be repeated |

Examples:

```text
  srw kb list
  srw kb list Home --tag family --sort title
  srw kb list Home --type plan --property 'due<=2027-01-31' --sort property.due
```

## srw kb mv

Move or rename a note or file and update its links.

```text
srw kb mv KB NOTE_OR_PATH PATH [flags]
```

```text
Give a note id or a path starting with knowledge/. End the destination with /
to keep the file name. You can leave out knowledge/ on the destination.
With a note id you can also leave out .md. The note keeps its id.
Links are updated in the same commit unless you give --no-links.
```

| Flag | Meaning |
|---|---|
| `--idempotency-key string` | Repeat the same change with this key to recover a lost answer (default: a new key per run) |
| `--message string` | Commit message |
| `--no-links` | Leave all links as they are |
| `--version string` | Move it only if it still is this version |

Examples:

```text
  srw kb mv Home shopping lists/
  srw kb mv Home shopping lists/groceries --message 'Rename the shopping list'
  srw kb mv Garden knowledge/bowl.png pictures/
```

## srw kb restore

Bring back a deleted note or an earlier version.

```text
srw kb restore KB NOTE [COMMIT] [flags]
```

```text
Without COMMIT, bring back a deleted note as it was before deletion. With
COMMIT, use the note as it was at that commit. Find it with `srw kb history`.

To replace a note, give --version with the version you read from
`srw kb get KB NOTE -o json`, or use --overwrite. With --id you get a new
note and the original stays as it is.
```

| Flag | Meaning |
|---|---|
| `--id string` | Create a new note with this id beside the original |
| `--idempotency-key string` | Repeat the same change with this key to recover a lost answer (default: a new key per run) |
| `--message string` | Commit message |
| `--overwrite` | Replace whatever text is there |
| `--path string` | Where to put a deleted or new note, e.g. knowledge/lists/shopping.md |
| `--version string` | Change it only if it still is this version |

Examples:

```text
  srw kb restore Home shopping
  srw kb restore Home shopping COMMIT --version VERSION
  srw kb restore Home shopping COMMIT --id old-list
```

## srw kb rm

Delete a note or file.

```text
srw kb rm KB NOTE_OR_PATH [flags]
```

```text
Give a note id or a path starting with knowledge/. On a terminal srw asks
first. Elsewhere it needs --yes. The contents stay in Git history.
```

| Flag | Meaning |
|---|---|
| `--version string` | Delete it only if it still is this version |
| `-y, --yes` | Do not ask |

Examples:

```text
  srw kb rm Garden knowledge/pictures/bowl.png --yes --json
```

## srw kb search

Search notes and files.

```text
srw kb search TEXT [flags]
```

```text
Search by meaning and words, as the agents do. With --mode words only words
count; --mode exact finds a text and --mode regex a regular expression, both line
by line and in any upper or lower case. Without --status only active notes are
searched, and without --kb every knowledge base you can reach.
Files match paths and link labels. With a picture model, hybrid search also
finds pictures by what they show. Up to five files appear beside the notes.
Use --kind file to apply --limit to files and include weaker picture matches.
```

| Flag | Meaning |
|---|---|
| `--all-tags` | With several --tag: only notes that have all of them |
| `--folder string` | Only paths that start with this, e.g. knowledge/recipes/ |
| `--kb stringArray` | Search this knowledge base, by name or id; can be repeated |
| `--kind stringArray` | Search note or file, or repeat for both (the default) |
| `--limit int` | At most this many hits, up to 50 (default 20) |
| `--mode string` | hybrid, words, exact or regex (default hybrid) |
| `--property stringArray` | Only notes with this header field: NAME=VALUE, NAME\>=VALUE, NAME\<=VALUE, or NAME; can be repeated |
| `--status stringArray` | Only notes with this status: active, resolved, superseded or archived; can be repeated |
| `--tag stringArray` | Only notes with this tag; repeated, any of them |
| `--type stringArray` | Only notes of this type; can be repeated |

Examples:

```text
  srw kb search 'how do we renew certificates'
  srw kb search --kb Home --mode exact -- '- [ ]'
  srw kb search --tag recipe --mode words soup
  srw kb search --kind file receipts
```

## srw kb upload

Store a file or a complete Markdown note.

```text
srw kb upload KB FILE [PATH] [flags]
```

```text
Create knowledge/<file name> or give a full path under knowledge/. End a
folder with / to keep the file name. To replace a file, give its version
from srw kb files or use --replace.
```

| Flag | Meaning |
|---|---|
| `--replace` | Replace whatever is there |
| `--version string` | Replace only this version |

Examples:

```text
  srw kb upload Garden bowl.png knowledge/pictures/
  srw kb upload Garden soup.md --version VERSION
```

## srw legion

Show your jobs, automations and sessions as dots, one block per project.

```text
srw legion [flags]
```

```text
Show your legion, as the Cockpit does: one block per project, its officers
first, then one dot per job, automation or session in the colour of
its model. A ringed dot (⊙) is working or waiting for you. A block shows at
most 13 unit dots. +N counts the rest. The legend names the models with the dots
of each, and counts all units by state.

Models can share a colour (a maker's, the same default pick, or an admin's
choice); the legend names every model of a colour. Without colour (NO_COLOR,
a pipe), on a terminal of 16 colours, or where two different colours would
look the same, the dots are letters: each model has its letter in the legend,
in upper case for working or waiting.

A token with the admin scope sees everyone's jobs, automations and officers,
as "All data" in the Cockpit; --mine shows what "Only my data" shows.
-o json or -o yaml prints the server's answer unchanged. The token needs
jobs:read; sessions show only with chat:read as well.
```

| Flag | Meaning |
|---|---|
| `--mine` | Show what a member sees, as "Only my data" does for an admin in the Cockpit |

Examples:

```text
  srw legion
  srw legion --mine
  srw legion -o json | jq .totals
```

## srw login

Save a server and a token on this machine.

```text
srw login
```

```text
Save a server and a personal access token as a context, and make it the
current one. Create the token in the Cockpit under Settings → API Keys.

The token is asked for without echo. In a script, pass it on standard input
with --token-stdin. The context is named after the server's host unless
--context names it.
```

Examples:

```text
  srw login --server https://api.example.com
  pass show srw/dev | srw login --server https://api.dev.example.com --context dev --token-stdin
```

## srw logout

Remove a saved token from this machine.

```text
srw logout
```

```text
Remove the token of the current context, or of --context, from this machine.
The token stays valid on the server: a token cannot revoke tokens. Revoke it
in the Cockpit under Settings → API Keys.
```

## srw logs

Show what the agent did.

```text
srw logs JOB [flags]
```

```text
Print a job's audit trail: the model's steps and the tools it called. This
is the record the Cockpit shows.

-f follows a running job and ends when the job ends or stops for a person.
It exits 0 whatever the job's result; use `srw wait` for the outcome. A
server that stops answering in the middle is asked again for up to ten
minutes.
```

| Flag | Meaning |
|---|---|
| `--all-steps` | Also show the memory steps |
| `--filter string` | Show only: messages, tools or errors |
| `-f, --follow` | Keep printing while the job runs |
| `--tail int` | Show only the last N entries (at most 200) |

Examples:

```text
  srw logs job/0b5c2f6e --tail 20
  srw logs 0b5c2f6e -f --filter tools
```

## srw memory

Read and change your note and the memories of projects.

```text
Your sessions keep a short note about you: who you are, how you want things
done, what is at stake now, and where things are. It lives in your personal
vault as memory/MEMORY.md, and these commands change it line by line, the same
way your sessions do. A line is named by a few words that occur in it.

A project has memories of its own: a session or job that starts with one goes on
as whoever it belongs to. --of PROJECT/NAME selects one of them, --officer
PROJECT/NAME the one an officer has. Every member of the project can read them.
The token needs memory:read to read and memory:write to change.
```

## srw memory add

Add a line; the date is added for you.

```text
srw memory add TEXT [flags]
```

| Flag | Meaning |
|---|---|
| `--of string` | Select a project's memory, as PROJECT/NAME. A project name requires jobs:read |
| `--officer string` | Select the shared memory of PROJECT/NAME. A project name requires jobs:read |
| `--section string` | The heading: about, how, stakes or where (default how); for a project's memory rules, handled, open or references (default handled) |

## srw memory clear

Delete your whole note.

```text
srw memory clear [flags]
```

```text
Delete your whole note. Your sessions start without it; earlier versions stay
in the history of your vault.
```

| Flag | Meaning |
|---|---|
| `--yes` | Confirm the deletion |

## srw memory delete

Delete a memory.

```text
srw memory delete PROJECT/NAME [flags]
```

```text
Delete a memory. Its text is gone from SRW; earlier versions stay in the history
of the project's repository. Refused while an officer or an automation has it.
Only a project owner may.
```

| Flag | Meaning |
|---|---|
| `--yes` | Confirm the deletion |

## srw memory edit

Replace the line that contains WORDS with TEXT.

```text
srw memory edit WORDS TEXT [flags]
```

| Flag | Meaning |
|---|---|
| `--of string` | Select a project's memory, as PROJECT/NAME. A project name requires jobs:read |
| `--officer string` | Select the shared memory of PROJECT/NAME. A project name requires jobs:read |

## srw memory history

List the changes of your note, or show it at one commit.

```text
srw memory history [COMMIT] [flags]
```

| Flag | Meaning |
|---|---|
| `--of string` | Select a project's memory, as PROJECT/NAME. A project name requires jobs:read |
| `--page int` | Page of 20 changes, newest first (default 1) |

## srw memory list

Show your note.

```text
srw memory list [flags]
```

| Flag | Meaning |
|---|---|
| `--of string` | Select a project's memory, as PROJECT/NAME. A project name requires jobs:read |
| `--officer string` | Select the shared memory of PROJECT/NAME. A project name requires jobs:read |

## srw memory names

List a project's memories and who has them.

```text
srw memory names PROJECT
```

## srw memory new

Make a memory.

```text
srw memory new PROJECT/NAME [flags]
```

```text
Make a memory: somebody new in a project. Start work as that one with
srw run --memory NAME. With --copy-of it starts with what another memory of the
project knows, and goes its own way from there.
```

| Flag | Meaning |
|---|---|
| `--copy-of string` | Start with the text of this memory of the project |

## srw memory pause

Stop your sessions from seeing or changing the note.

```text
srw memory pause
```

## srw memory project

Turn personal memory on or off for the sessions of a project.

```text
srw memory project PROJECT on|off
```

```text
Turn personal memory on or off for the sessions of a project you own. Off: new
sessions there neither see nor change anyone's personal notes, and running ones
have their saves refused. The notes themselves are kept.

Naming the project by its id needs only memory:write; naming it by name also
needs jobs:read, to look the name up.
```

## srw memory rename

Give a memory another name.

```text
srw memory rename PROJECT/NAME NEW-NAME
```

```text
Give a memory another name. Work that has it keeps it. Only a project owner may.
```

## srw memory restore

Make a version your note, or write the saved copy back.

```text
srw memory restore [COMMIT] [flags]
```

```text
With COMMIT, that version of the note becomes your note. Without it, the copy
SRW keeps is written back to your vault, for a memory file that went missing.
```

| Flag | Meaning |
|---|---|
| `--of string` | Select a project's memory, as PROJECT/NAME. A project name requires jobs:read |

## srw memory review

Save what was said in a session to your note.

```text
srw memory review SESSION [flags]
```

```text
A model reads what was said in one of your sessions since its last review and
keeps your note up to date, as "Save to memory" in the Cockpit does. The
command waits for the review unless --no-wait is given. SESSION is the
session's id.
```

| Flag | Meaning |
|---|---|
| `--no-wait` | Queue the review and return |

## srw memory rm

Remove the line that contains WORDS.

```text
srw memory rm WORDS [flags]
```

```text
Remove the line that contains WORDS. It is gone from future sessions; earlier
versions stay in the history of your vault.
```

| Flag | Meaning |
|---|---|
| `--of string` | Select a project's memory, as PROJECT/NAME. A project name requires jobs:read |
| `--officer string` | Select the shared memory of PROJECT/NAME. A project name requires jobs:read |

## srw memory unpause

Let your sessions use the note again.

```text
srw memory unpause
```

## srw pause

Pause a running job.

```text
srw pause JOB
```

```text
Pause a job that is running. It stays paused until someone resumes it.
```

## srw preview

Show what an apply would resolve to, without changing anything.

```text
srw preview -f FILE [flags]
```

```text
Resolve manifests against what is stored and show the result. Nothing is
stored and nothing is started. The answer carries a planRevision; an apply
given that revision is refused when anything changed in between.

--resolution bundle resolves the files against each other only.
```

| Flag | Meaning |
|---|---|
| `--account` | Your own account (the default) |
| `--catalog` | The shared catalog |
| `-f, --file stringArray` | Manifest file or directory; repeatable; - reads standard input |
| `--format string` | Format of the files: json or yaml (default: by extension, else yaml) |
| `-p, --project string` | A project, by name or id |
| `--resolution string` | stored: against what is stored; bundle: the files against each other only (default stored) |
| `--scope-kind string` | Scope kind: Account, Project or Catalog (with --scope-name) |
| `--scope-name string` | Scope name: me, a project id, or shared (with --scope-kind) |

Examples:

```text
  srw preview -f team.yaml > plan.json
  srw apply -f team.yaml --plan plan.json
```

## srw record

Download the run record of a job or a session.

```text
srw record (job/ID | session/ID | - | --project PROJECT --dir DIR) [flags]
```

```text
Download a run record: one JSON document that says how a job or a session
ran. It holds the configuration as asked for and as resolved, each start
with its images, workspace, network and connectors, what the model received,
and a list of what SRW could not record. Every reader gets the same bytes,
and the document names its own digest. srw checks the digest and the hash of
every long text, then writes the bytes unchanged; a record that does not
match is not written. -o does not change the record.

One record goes to standard output, to --file, or with --dir to
<kind>-<id>.json. With - the ids come from standard input, one per line
(job/<id>, session/<id> or a job's id), as `srw get jobs -o name` prints
them; several need --dir.

--project exports the records of a project's jobs, or with --kind session
your sessions in it, created from --since until --until, into --dir:

  records.ndjson   one {"digest","record"} line per record
  texts/<hex>      each long text once; a record names it as
                   {"$text": "sha256:<hex>", "bytes": N}
  SHA256SUMS       "<id>  <digest>" per record
  cursor           where the export stands

The export goes page by page. When it is interrupted, the same command with
the same --dir continues after the last complete page. The first page fixes
--until (default: when the export starts), so work created later is not in
it. A running job's record still changes until the job ends.

TIME is RFC 3339 (2026-11-01T08:00:00Z) or a date (2026-11-01, midnight UTC).
When the audit store cannot be read, the server answers 503; srw asks again
for about a minute, then stops.
```

| Flag | Meaning |
|---|---|
| `--dir string` | Directory to write into: \<kind\>-\<id\>.json per record, or a project's export |
| `--file string` | Write the record to this file instead of standard output |
| `--kind string` | With --project: job or session (default job) |
| `-p, --project string` | Export the records of this project, by name or id |
| `--since string` | With --project: only work created at or after this TIME |
| `--until string` | With --project: only work created before this TIME |

Examples:

```text
  srw record job/0b5c2f6e > run-record.json
  srw record session/7d1e9a40-… --file session.json
  srw get jobs --status failed -o name | srw record - --dir failed
  srw record --project thesis --since 2026-11-01 --dir thesis-records
```

## srw resume

Continue a job, optionally with feedback.

```text
srw resume JOB [flags]
```

```text
Continue a paused or failed job. On a job that stopped for review, resume
sends it back to work and needs --feedback to say what to change; to accept
the work as it is, use srw approve. On a job that is running, resume
interrupts it and queues it again.

A job shows that it stopped for review a moment before the server has
finished stopping it. A resume in that moment is refused as a conflict; srw
sends it again for up to 20 seconds while the job still waits for review.

A job that has just failed or was cancelled can be resumed once the server has
cleaned up its workspace. Until then resume is refused as a conflict; run it
again a minute later.

A failed or cancelled job whose files could not be saved keeps its workspace,
and resume is refused until they are saved. The job's IDE can open them then;
the resumed job itself starts again from its Git repository.
--discard-unsaved-files gives them up: they are lost for good.
```

| Flag | Meaning |
|---|---|
| `--discard-unsaved-files` | Delete the kept workspace of a finished job whose files could not be saved, and start again from Git |
| `--feedback string` | What the job should do differently |

## srw run

Start a job, now or once at a set time.

```text
srw run [TASK] [flags]
```

```text
Start a job with a task. The task is the argument, a file (-f), or standard
input.

With --wait, srw waits for the job and exits by its outcome, as `srw wait`
does: 0 completed, 8 failed or cancelled, 10 stopped for a person, 9 timed
out. By default a job stops for review when its work is done (exit 10);
--autonomy full lets it complete by itself.

--phases makes the job plan its work in phases, for long tasks; without the
flag the project and the expert decide.

--network chooses the network of the job's workspace: no-internet (the
cluster's own services only), internet-only (and the public internet) or
home-allowed (and private and LAN addresses). Without the flag the job gets
the project's default, then the installation's. Anyone may choose a narrower
network than the default; only an administrator may choose a wider one.

--memory starts the job as somebody: it reads what that memory of the project
holds and writes down there what it did. srw memory names PROJECT lists them.

--at and --in plan the job instead of starting it: it starts once, at that
time, and is an ordinary job from then on. --at takes a date and a clock time
in --timezone, or in the time zone of your account; --in takes a delay such
as 45m, 3h or 2d. srw prints when it will run. `srw get scheduledjobs` lists
what is planned and `srw cancel scheduledjob/ID` cancels it.

When the server's answer is lost, srw asks again and gets the job that was
started, never a second one. A script that may run the same command again
passes its own --idempotency-key: the same command with the same key gets
the same job. With a server too old for keys srw does not ask again (exit
6); check `srw get jobs` before starting the job again.
```

| Flag | Meaning |
|---|---|
| `--at string` | Start the job once at this date and clock time, for example 2027-01-15T15:00 |
| `--autonomy string` | When the job stops for a person: full, review, partial, guided, dependent |
| `--connector stringArray` | Connector to attach, by id (repeatable); replaces the defaults |
| `--expert string` | Expert that runs the job: a built-in name or an expert's id |
| `-f, --file string` | Read the task from a file; - reads standard input |
| `--idempotency-key string` | Repeating the command with the same key gets the same job instead of a second one (default: a new key per run) |
| `--in string` | Start the job once after this delay, for example 45m, 3h or 2d |
| `--interval duration` | With --wait: ask at this fixed interval instead of backing off |
| `--lane string` | Execution lane: pinned or stateless |
| `--memory string` | The project's memory the job starts with, by name or id: it goes on as that one |
| `--model string` | Model for this job |
| `--network string` | Network of the job's workspace: no-internet, internet-only or home-allowed |
| `--no-connectors` | Attach no connector |
| `--phases` | Plan the job in phases (for long work); --phases=false works on the task directly |
| `--priority int` | Priority, 0 to 10 (default 5) |
| `-p, --project string` | Project to run the job in, by name or id |
| `--timeout duration` | With --wait: give up after this long (0: never), for example 90m |
| `--timezone string` | Time zone of --at, for example Europe/Berlin (default: your account's) |
| `--wait` | Wait for the job and exit by its outcome |

Examples:

```text
  srw run "Summarise the open issues" --expert scholar
  srw run -f task.md -p website --autonomy full --wait --timeout 2h
  git diff | srw run --expert reviewer --wait
  srw run -f report.md --at 2027-01-15T15:00 --timezone Europe/Berlin
  srw run "Check the deployment again" --in 3h
  srw run -f task.md --idempotency-key "$CI_PIPELINE_ID"
```

## srw validate

Check manifests without storing or starting anything.

```text
srw validate -f FILE [flags]
```

```text
Check the syntax and the structure of manifests. Nothing is stored, nothing is
started, and no access is checked.

-f can be repeated. A directory means its .yaml, .yml and .json files. Several
files are checked as one bundle, and an error names the file it is in.
```

| Flag | Meaning |
|---|---|
| `-f, --file stringArray` | Manifest file or directory; repeatable; - reads standard input |
| `--format string` | Format of the files: json or yaml (default: by extension, else yaml) |

Examples:

```text
  srw validate -f team.yaml
  srw validate -f experts/ -f project.json
  cat team.yaml | srw validate -f -
```

## srw version

Show the version of srw and of the server.

```text
srw version [flags]
```

```text
Show the version of this srw and of the server it is set up for. srw works
with the server of its own minor version; a difference is reported here and
by `srw login`, not by every command.
```

| Flag | Meaning |
|---|---|
| `--client` | Show the version of srw only; do not ask the server |

## srw wait

Wait for a job and exit by its outcome.

```text
srw wait JOB [flags]
```

```text
Wait until a job ends or stops for a person, and say which with the exit
code:

   0  completed, or it reached a status named with --for
   8  failed or cancelled
  10  stopped and needs a person: in review, waiting for a reply, or paused
      by someone
   9  --timeout passed
   7  the server stopped answering for more than ten minutes
 130  interrupted; the job keeps running

A job paused by the system counts as running: it is picked up again by
itself. A status srw does not know counts as running too.

A server that stops answering in the middle, for example while it is
upgraded, is asked again for up to ten minutes.
```

| Flag | Meaning |
|---|---|
| `--for string` | Stop at these statuses with exit 0: status=\<status\>[,\<status\>] |
| `--interval duration` | Ask at this fixed interval instead of backing off from 2s to 15s |
| `--timeout duration` | Give up after this long (0: never), for example 90m |

Examples:

```text
  srw wait job/0b5c2f6e --timeout 2h
  srw wait 0b5c2f6e --for status=pending_review
```

## srw whoami

Show the user, the server and the token in use.

```text
srw whoami
```

