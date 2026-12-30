# Connectors — giving agents access to external systems and data

A **connector** is a stored configuration for something the agent should work
with: a database, MCP server, mailbox, cloud folder, git repository, knowledge
base, or credential file. You create connectors once, then attach them to
projects or individual jobs and sessions. Attaching is what grants access —
agents never see connectors you didn't attach. An administrator can limit who
may create connectors (the `create_datasources` grant); **New Connector** is
then greyed out for everybody else.

## Supported types

- **MCP Server** — tools discovered from a remote HTTP/SSE server, when MCP
  connectors are enabled on the deployment. A local stdio command no longer
  runs inside the agent; a stdio server's image runs as a managed MCP server.
- **PostgreSQL, MongoDB, and Neo4j** — relational, document, and graph
  database access.
- **WebDAV** — cloud file storage (this is how the built-in cloud storage and
  services like Nextcloud/OpenCloud are attached); the agent can list, read,
  and — if allowed — write and delete files there.
- **Email** — mailbox search, reading, drafts, and optionally sending, within
  the configured folders and access tier.
- **Repository** — a git repository the agent can work with.
- **OKF Knowledge Base** — centrally indexed Markdown knowledge the agent can
  search and read.
- **Credential files** — kubeconfig, SSH key, or a generic file the agent
  needs to reach some other system, delivered to a sandbox or VM workspace.
  A kubeconfig or generic file lands at its path under the workspace home
  (kubeconfigs are merged into `~/.kube/config`, so `kubectl` works as is);
  an SSH key is held by an ssh-agent and never written to disk. A file's
  path must be in a credential location (`~/.kube/`, `~/.aws/`, `~/.azure/`,
  `~/.docker/`, `~/.srw-files/`, a few `~/.config/<app>/` directories,
  `~/.netrc`, `~/.pgpass`), and the files go when the session ends or the job
  finishes. A job that ends while paused or waiting for review keeps them in
  its workspace until the job is deleted.
- **Credentials** — named environment variables for API keys or website
  logins, delivered to a sandbox or VM workspace. Scripts read them from the
  environment; browser forms use `browser_type(ref=..., env_var="NAME")`.
  Once attached, credentials stay for the session and cannot be detached.
  Output is not filtered, and expiry is controlled by the credential provider.
- **Generic** — a free-form connection definition for anything else.

Email and OKF Knowledge Base setup have focused guide topics because their
access and indexing models are different from ordinary read-only/read-write
connectors.

## What attaching one does

When a job or session starts with a connector attached, the agent
automatically gets the matching access:

- An MCP server contributes the permitted tools from its connector's selection.
- A PostgreSQL connector gives it SQL query and schema-inspection tools, and
  a tool that writes a query's rows into a workspace file for analysis.
- A MongoDB connector gives it query, aggregation, and schema tools.
- A Neo4j connector gives it graph (Cypher) query and schema tools.
- A WebDAV connector gives it cloud file tools.
- Repository and credential-file connectors prepare the workspace and
  credentials the agent needs.

The workspace README lists every attached connector with a **Description**
line: the note the project gives it on its **Connectors** tab, or else the
connector's own description. Write there what an agent should know before it
uses the connector, such as which tables matter or what must not change.

## Choosing MCP tools

In **Connectors**, create or edit a remote or managed MCP connector. The
choice under **Tools** applies to everyone using it. **All available tools**
is the default and includes tools the server adds later.

1. To restrict access, choose **Only selected tools** and **Load tools**.
   Editors can browse with the credentials in the form before saving or
   attaching the connector. **Test Connection** also works on a draft.
   Managed discovery starts a temporary server. Private network access
   requires an existing authorized project link.
2. Search by name or description. Tick individual names or use **Select all
   current tools** to include every listed name, even rows hidden by search.
   Future names stay off. **Clear selection** lets you save zero server tools
   after confirmation. Separate resource helpers may still read and save files.
3. Save the connector. Switch back to **All available tools** and save to
   include future names again.

If a list is incomplete, check the connection and credentials and choose
**Retry**. Your choices are preserved. A tool marked **Unavailable** stays
selected until you remove it and may work again if the exact name returns.
If another editor saved first, note your changes, reopen the connector and
apply them to the latest selection.

A tool may perform several actions. Selecting it allows all its arguments
subject to existing checks. A remote server reports its own hints. Managed
access levels, agent permissions and server questions still apply.

Removing a tool takes effect in running jobs and sessions within 30 seconds.
A request already sent can finish. Changes invalidate pending approvals for
this connector. Additions appear on a fresh tool list. If SRW cannot confirm
the selection, it withholds this connector's server tools until the check succeeds.

## MCP servers: the token and Test Connection

For a remote MCP server, enter the token alone in **Bearer Token** (SRW
sends it as `Authorization: Bearer …`) or use **Custom Headers**.
**Test Connection** tries the details in the form before you save them.
On a new connector it loads the catalog. For an existing remote connector
it runs a connection test. Use **Load tools** for the full list.

When editing, leave the token blank to test the saved one at the same
address. If the test says **HTTP 401: the server asks for a credential**,
none was sent. **…refused the credential** means the server rejected it.

## Changing a connector's address

A saved token, password or key is never sent to an address it was not saved
for. When an edit changes the scheme, host or port of the address, SRW asks
for the credential again; another path on the same host keeps the saved one.
An SSH key stays, since no server ever receives it.

## MCP servers: questions and files

An MCP server can ask a question while one of its tools runs, such as "Spend
6 Buzz to run imageGen?". The MCP connector's setting **When the server asks a
question mid-call** decides what such a question gets: **Decline**, or
**Accept yes/no confirmations**. **Follow the installation default** uses the
**MCP server questions default** an administrator sets under **Settings →
Users**; without one, the question is declined.

- A job and an **Autonomous** session apply the setting; nobody is asked.
- A **Read-only** or **Auto-accept** session shows the question as a card when
  the setting would decline it, with **Accept**, **Decline** and **Always
  accept in this session**. The last accepts this question and every later
  yes/no question from that server in the session.
- A question that needs typed input or a link to open always comes to the user
  as a card in a Read-only or Auto-accept session, and is declined in a job or
  an Autonomous session.
- **Stop** while a card waits closes it unanswered: the server is told the
  question was cancelled, and its tool returns before the turn stops.
- When SRW answers a question on its own, the tool result says what it
  answered and which setting decided, so the agent can tell the user what to
  change.

A server can also offer files, such as a picture one of its tools generated
and links to. The agent reads one with `read_mcp_resource` (a model that takes
images sees the picture) or saves it into the workspace with
`save_mcp_resource`. The two tools are there while an attached remote MCP
server offers files; a managed (stdio) MCP server does not pass them on yet.

## Read-only vs. read-write

Managed database and WebDAV attachments can be marked **read-only**. Read-only
connectors expose only querying and reading; read-write connectors additionally
allow writes (SQL execute, document inserts/updates, graph writes, cloud file
writes and deletes). Other connector types use their own boundary: email has
an access tier, MCP follows the server and credentials, and credential files
carry whatever access their underlying credential grants.

## Where to attach

- **On a project** — every job in the project can use it, and it becomes part
  of the project's shared context. Best for the data a team works with
  continuously.
- **On a single job or session** — one-off access for one piece of work.

Jobs an agent creates on your behalf (for example, a session delegating work)
inherit the connector selection of their parent unless overridden.

## Add access to the current session

If a task needs an external account, first check the supported type above and
explain what access is needed and why. A saved connector and a session
attachment are separate steps:

1. Open **Connectors** to create or configure the appropriate connection. Use
   the focused `datasources-email` or `datasources-okf` guide for those types.
   Keep passwords, tokens, and keys in the connector's credential controls.
2. Return to the connected session and open **Session settings →
   Connectors** (**Settings** in the chat header opens **Session
   settings**). Select the eligible connector for this conversation. If the
   list fails to load, use **Retry**; an empty or failed list is not proof
   that a type is unsupported.
3. Changes apply automatically from the next response. Read any error, then
   send the agent a follow-up so it can check its newly bound tools and try
   the operation. An attachment alone is not proof that the service is ready.

Repository and **Credentials** attachments need a Container or VM workspace;
upgrade a Virtual session under **Settings → Workspace** first. Knowledge-base
attachments are fixed during a live session; choose those when starting a
session. **Credentials** cannot be detached once attached. Other removals
close connections after the current response finishes; information the agent
already read remains in the conversation. Removing a connector does not
revoke its underlying provider credential or undo prior actions.

## When a service has no named connector

Check whether its supported interface matches an existing connector, such as
WebDAV, a repository, or an MCP server. An MCP server must actually exist and
be compatible; a **Generic** connection definition does not create tools or
implement an integration by itself.

An external provider may also offer an API or CLI usable from a shell-capable
workspace, a website usable with Browser tools, or an export/import workflow
the user can carry out with the agent's help. Verify the provider's current
documentation and required access before choosing that route. Read
`canvas-and-browser` for browser enablement and a user-controlled login;
`files-and-integrations` covers external hosting prerequisites. Explain which
parts the agent can do now, the smallest setup step the user needs to take,
and useful work that can begin while access is pending. No named connector
does not by itself make the user's goal impossible.
