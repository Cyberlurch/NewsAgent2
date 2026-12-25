# Automatic recovery in scheduled editions

The regular jobs do the work. Recovery neither creates a separate schedule nor
sends an alert, a probe email or a retrospective edition. Existing integrity
checks and ambiguous SMTP outcomes can still stop a job. Monitor the count-only
diagnostics and delivery journal through the usual private workflow artifacts.

## Source and editorial checks

- [PubMed collection](pubmed-ingestion.md) prioritizes stalled queries, reserves
  capacity for other topics and splits damaged batches. Held PMIDs stay pending.
- [Clinical verification](clinical-editorial-policy.md) samples up to three
  publications on a production Daily. It uses PubMed abstracts and available
  identity-checked PMC excerpts. It cannot certify every clinical claim.
- After the usual FOAMed quality filters, a publisher gets its first slot before
  a second article can take one. Published articles retain editorial order.
  Weekly allows at most five per publisher, Monthly and Yearly two. Empty slots
  can stay empty. Publisher identity uses the article host with a name fallback.
- [Transcript recovery](cyberlurch-discovery.md) gives timeouts a bounded
  opportunity on the next eligible run. It preserves the preselection ceiling.
- HTML editions use an inline teal masthead and shaded findings for Cybermed,
  and a navy masthead with amber accents and serif titles for Cyberlurch.
  Both remain readable without remote images, downloaded fonts or tracking.

## Address holds

New production editions consult receipts for the same newsletter and recipient
key. During a rolling 14-day window, an explicit SMTP address refusal (550,
551 or 553 followed by 5.1.1 or 5.1.10) is sufficient to hold that recipient.
A 4xx response, a generic 550, a full mailbox, DATA failure or spam policy
response does not qualify. Only a fresh edition can initiate a mailbox check.

For the exact SMTP host smtp.ionos.de with the login equal to the sender
address, the job can also read recent delivery reports from that sender's
IONOS INBOX. It reuses that account's login over verified TLS to the fixed
imap.ionos.de endpoint on port 993. The read-only search selects at most the
20 latest matching reports and requests the first 64 KiB with BODY.PEEK.
No mailbox flags, forwarding rules, lists or secrets change. The process
environment switch BOUNCE_IMAP_ENABLED=0 disables this mailbox check.

Only structured failed-address reports with a null return path and an exact
original Message-ID count. Both the recipient HMAC and that edition's SMTP
acceptance must match. Two distinct matching editions within the window are
required. Correlation is a precaution, not proof of a DSN's authenticity.
Free text, duplicates, tests, and uncorrelated reports do not count.
The check runs again on each fresh edition. If IMAP is inaccessible or reports
have been removed, only available evidence counts. No other host receives
credentials. A test send never reads the production mailbox.

Receipts record only pseudonymous IDs in optional suppressed and hard_bounces
fields, and the original hard failure time. The configured audience remains
bound to each receipt. Held addresses are never recorded as accepted. When the
evidence expires, the address automatically rejoins the next eligible edition.
There is no catch-up mailing. If everyone is held, SMTP is skipped and the
edition fails closed with no_deliverable_recipients. Partial and uncertain
outcomes retain [manual recovery guards](delivery-recovery.md). Preserve support
for the new optional receipt fields on rollback once any such rows exist.

Reference material includes [IONOS mail server settings](https://www.ionos.de/hilfe/e-mail/allgemeine-themen/serverinformationen-fuer-imap-pop3-und-smtp/),
[RFC 3464](https://www.rfc-editor.org/rfc/rfc3464) and
[RFC 3463](https://www.rfc-editor.org/rfc/rfc3463).
