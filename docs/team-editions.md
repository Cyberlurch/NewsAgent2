# Cybermed team editions

The regular Cybermed audience is independent. A local reading profile, a prior
subscription, a role on a team or an inbound request alone grants no permission
to send a team edition.

## Private administration

1. Ask the person to confirm the mailbox, topics and desired frequency. Keep the
   confirmation with the administrator. The public reader never receives a
   subscriber list.
2. In the private editor, record the confirmed preferences. Enable only
   confirmed addresses. To pause, clear the enabled checkbox. Remove withdrawn
   addresses. A change of mailbox requires fresh confirmation.
3. Replace the repository Actions secret `TEAM_SUBSCRIPTIONS_JSON` with the
   complete configuration. Use the private editor's export. Never paste an
   address into a workflow input, issue, pull request or log. Save a private
   working copy only in storage approved for recipient data. GitHub does not
   return the secret for later editing. To stop the team stream, remove the
   secret or set it to `{"version":2,"recipients":[]}`.

Each profile has exactly the fields below. The example is inactive.

```json
{
  "version": 2,
  "recipients": [
    {
      "email": "reader@example.test",
      "areas": ["resp", "renal"],
      "cadence": "weekly",
      "enabled": false,
      "confirmed": false
    }
  ]
}
```

Only `enabled: true` together with `confirmed: true` activates a profile.
The whole list is validated before any SMTP handoff. Duplicate addresses,
unknown topics and non-boolean controls fail validation. A single address has
one cadence with a union of topic choices. The sender handles pause, update
and unsubscribe requests through the published editorial mailbox. The
administrator must process requests and replace the secret before the next
run. The links compose email requests, not automatic changes.

## Selection and delivery

The separate scheduled workflow uses Stockholm dates. Daily runs on weekdays
and Monday covers Saturday to Monday. Weekly runs on Friday and includes the
preceding Saturday through Friday. Monthly runs on the first day of a month
and covers the complete previous calendar month, including when the first day
is a weekend. Dates refer to additions, regardless of the original print year.

The source is a read-only projection of ordinary Daily digests plus the
reviewed website selection. Publication notices supersede earlier papers.
Each reader receives at most one issue per period, with overlapping topics
merged and empty selections skipped. Notices and guidance are retained even
when they exceed the usual eight-paper brief. Links lead to PubMed, WHO,
verified PMC records or Cybermed. The issue uses editorial summaries or
source-verified saved findings when available. It makes no new model calls.
Weekly issues can include one Journal Club selection among matching highlights.

The manual workflow cannot deliver to subscribers. Select `test` for exactly
one Daily Cybermed test address from `TEST_RECIPIENTS_CONFIG_JSON`. This labels
the email as a test and shows respiratory and renal papers from the last 30 days.
No mail is sent for an empty selection. A manual check does not send anything.

Each message has a private one-address envelope. The job checks existing
Cybermed delivery holds for real editions. Team-only bounces do not feed back
into the regular journal. The editor must review those separately. The
workflow reserves an opaque keyed identifier for each real address, cadence
and period before handing off to SMTP. If delivery becomes uncertain, do not
automatically retry. A reservation is not proof of receipt. Check the sender
account and delivery logs before manual reconciliation. The original delivery
journal and newsletter state are never modified by this workflow.

## Private editor

Build a blank standalone copy and check it offline from the repository root.

```sh
python tools/build_team_admin.py --output out/admin/Cybermed-Teamverwaltung.html
node tools/check_team_admin.mjs out/admin/Cybermed-Teamverwaltung.html
```

Open the file locally in a current desktop browser. It loads no remote scripts
or subscriber data. Use **Öppna lista** to open the encrypted working file
or import the current version 2 JSON. Edits to the address, cadence or area
selection clear both checkboxes. Save each profile with **Spara i listan**.

Choose **Spara krypterat** and keep the downloaded `.cybermed` file in
approved private storage. The password cannot be recovered. Check that the
file opens before discarding an earlier copy. The editor uses browser Web
Crypto with AES-256-GCM and a fresh random salt and IV at each save. It
derives a key with PBKDF2-SHA-256 and 600,000 iterations. The HTML remains
blank. In-memory edits disappear when the tab closes.

Use **Till GitHub** to review the active count and copy the complete JSON to
the repository secret above. The clipboard then contains unencrypted personal
data. Clear the clipboard and any clipboard history afterwards. Never upload
a working file or list to the web host, repository or Actions artifacts.
