---
guide_id: datasources.email.connect
content_type: how_to
capability_ids:
  - datasources.email
  - datasources.email.send
journey_ids:
  - datasources.email.create
---

# Connect an Email mailbox

An **Email connector** lets an agent search and read selected mailbox folders,
move or flag messages, create drafts, and—under the strictest settings—send
mail. Creating the connector does not give every agent access: you must also
select it for a project, job, or session.

Sharing only part of a mailbox therefore has two required parts: restrict the
connector with **Folder allowlist**, then explicitly select that connector for
the project, job, or session that needs it. Do not stop after saving the
allowlist.

The folder allowlist scopes the saved connector; it does **not** attach the
connector. Finish by selecting it for this session or other intended run.

## Shortest safe setup

1. Open **Connectors** in Cockpit and choose **New Connector**.
2. Enter a name and select **Email (IMAP/SMTP, Microsoft 365)**.
3. Choose a provider preset, then enter the mailbox username and a
   provider-issued **app password**. Use the custom option for another
   IMAP/SMTP service.
4. Pick the least-powerful access tier that fits the task.
5. In **Folder allowlist**, enter comma-separated folders such as `AI` or
   `AI, AI/Processed`. An entry includes its subfolders. Leaving this empty
   shares the whole mailbox.
6. For drafts or sending, set the Drafts folder, From address, and any
   recipients the agent may use for a new message.
7. Choose **Test Connection** before relying on the connector. On a new form,
   this saves the private connector first and then tests it; **Create** saves
   without running the test.
8. Select the connector when creating a job or session, or link it to a
   project and select it for the work that needs it.

Email connectors are private to their owner and cannot be published to every
user.

## Choose an access tier

| Tier | Agent access |
|---|---|
| **Read** | List folders, list/search messages, and read messages without marking them read |
| **Read/write** | Read access plus moving messages and changing flags such as read/unread or starred |
| **Draft** (default) | Read/write access plus saving plain-text drafts for you to review and send |
| **Send** | Draft access plus sending, subject to the send controls below |

A project-level read-only attachment clamps an Email connector to **Read**,
even if its stored tier is broader.

## Share only selected mail

The folder allowlist is the practical sharing boundary. A useful pattern is to
create an `AI` folder in your mail client and move only messages you want the
agent to see into it. Configure `AI`; its subfolders are included
automatically. Keep the list empty only when whole-mailbox access is intended.

The allowlist controls browsing and message mutations. Drafts are saved to the
mailbox's special-use Drafts folder (or the configured fallback).

## Drafting and sending safely

- Add a plain-text company signature once in the connector. Attach workspace files to a draft or message up to 18 MB combined. A smaller server limit takes precedence.
- For new drafts, list addresses or domains such as `@example.org`. Reply drafts can include the original participants.
- For unattended sending, **every** recipient must match, including Reply-To and Cc. An empty list permits nobody. To allow anyone, enter `*` and confirm that choice. Older wildcard entries need fresh confirmation.
- Use **Draft** for human review in your mail client. Approving a job never sends a draft.
- Check the actual sender, Reply-To and attachments before acting on a message. The headers and both versions of a message can be misleading. A displayed Authentication-Results header alone cannot prove identity.

### Decide who can send

- In a session, examine the final sender, recipients, subject, body, and attachment names, sizes and hashes. **Approve and send** releases just this version. A file change requires another review. The agent can also leave a regular draft for your mail client.
- Jobs and automations start with **Draft only**. To enable automatic delivery, the connector owner needs the `email_autonomous_send` grant and must enable unattended sending. Select the mailbox explicitly. Choose **Send only at full autonomy** or select specific opted-in project addresses. Selected contacts allow text-only delivery even during review-mode work. Edited addresses need fresh selection. Neither mode bypasses the recipient list.
- The admin's AI notice is enabled by default for unattended mail. Review the wording in Admin alongside the mailbox's separate company signature.
- After an uncertain delivery, check Sent and the recipient before taking further action. Repeating the same message in this run checks the delivery record. Changing it or starting a new job creates a different submission.
- Give the agent the draft number to replace or withdraw an unchanged draft it created in this run. Replacements go to Drafts first. The original then moves to Trash. Keep human edits in your mail client.
- With several mailboxes, specify the connector name for every operation except searching and listing folders. Those two can cover all attached mailboxes. File paths include a separate folder per mailbox. Choose lower access per use for a read-only check.

## Information the agent keeps

Mail the agent reads may appear in tool history, audit records, the workspace and its Git history, snapshots and project memory. People with access to the project can see information copied there even without mailbox access. Detaching a mailbox leaves these copies in place. Project memory can outlive the session. Choose folders and project membership accordingly.

## Start work on new mail

Use an officer's scheduled checks for a quiet inbox. For immediate starts, an external automation such as n8n can call the authenticated worker automation's `run-now` endpoint. Keep the approved prompt and have the worker read the message through the connector.

## Provider notes

Cockpit has presets for personal Gmail, Fastmail, iCloud Mail, Yahoo Mail,
mailbox.org, and GMX. Most providers require two-factor authentication and an
app-specific password; a normal account password often will not work.

Google Workspace OAuth is deferred. Personal Outlook.com accounts and Proton Mail require a separate supported configuration.

### Microsoft 365 setup for an Exchange administrator

1. Register a single-tenant app in Microsoft Entra. Use a dedicated test mailbox first. Avoid tenant-wide Entra mail permissions. They add to Exchange grants.
2. Select **Microsoft 365 (Graph)**, enter tenant ID, application ID and primary mailbox address. Generate a certificate when saving. Reopen the connector and download the public certificate for upload under the app's certificates. A client secret with its expiry date is an alternative. The edit form warns during the last 30 days.
3. In Enterprise applications, find the service principal's object ID. Use Exchange Online PowerShell with your own IDs and mailbox. Give read-only agents `Application Mail.Read`. For moving, flagging or drafting use `Application Mail.ReadWrite`. Add `Application Mail.Send` under the same scope only for identities that should send.

```powershell
Connect-ExchangeOnline
New-ServicePrincipal -AppId $appId -ObjectId $enterpriseObjectId -DisplayName "SRW"
New-ManagementScope -Name "SRW sales" -RecipientRestrictionFilter "PrimarySmtpAddress -eq 'sales@example.test'"
New-ManagementRoleAssignment -App $appId -Role "Application Mail.ReadWrite" -CustomResourceScope "SRW sales"
Test-ServicePrincipalAuthorization -Identity $appId -Resource sales@example.test
Test-ServicePrincipalAuthorization -Identity $appId -Resource outside@example.test
```

4. Verify the second mailbox is outside scope. Allow for propagation and use **Test Connection** to check token and folder access. Before live use, independently test that the draft identity cannot send and cannot access the second mailbox. The built-in test does not send mail. This setup still needs acceptance on a real tenant.

See [Microsoft's Exchange application RBAC guide](https://learn.microsoft.com/en-us/exchange/permissions-exo/application-rbac).

### IMAP and SMTP certificates

Test validates each TLS endpoint. Compare a reported certificate fingerprint with the administrator through a separate trusted channel before choosing **Trust this certificate**. Retest and save. A changed certificate or host requires another check.

## If the agent still cannot use it

Check that the connector was selected for this specific job or session, not
only created. For project work, project linkage makes a connector eligible but
does not silently attach it to every run. Also check that the requested action
fits the effective tier and configured folders.
