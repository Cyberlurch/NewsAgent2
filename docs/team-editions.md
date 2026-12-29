# Cybermed subscriptions

## Reading and delivery

[Prenumerera](https://democrit.org/cybermed/#team) offers the full Cybermed
Report or a selection of one or more topics. A new subscription becomes
active when the mailbox owner opens the link and confirms on the page.
An existing address receives a management link instead. No message goes
to the newsletter audience as a result of changing a preference.

[Avsluta](https://democrit.org/cybermed/#avsluta) sends a personal stop link to
the registered mailbox. Each managed issue already includes this link at
the bottom, in both HTML and plain text. Open it and choose **Ja, avsluta**
to end all Cybermed deliveries. Loading the URL alone changes nothing.
The link grants no access to the profile. A preference change or a new
signup invalidates old links. **Prenumerera igen** starts a fresh signup.

[Ändra prenumeration](https://democrit.org/cybermed/#manage) sends a
15-minute link. Changes require the latest revision. Saving or stopping
invalidates other pending links for the same address. Stopping deletes the
active profile. A new signup needs fresh confirmation. The reading profile
under Mitt urval is independent of email delivery.

[Redaktion](https://democrit.org/cybermed/#admin) sends a login link only
to the designated editorial mailbox. Follow the link and choose Logga in.
Search by address or area. Use Lägg till or Ändra to record a request
confirmed directly by the reader. Choose the full report, topics, or both.
Avsluta alla utskick removes the address from both streams. Logga ut ends
the session. The server session expires after 30 minutes at the latest.

The full report uses the ordinary journalled Daily, Weekly and Monthly
delivery with the annual review going to their union. The topic edition
combines matching articles into one issue per address and cadence.
Daily covers weekdays and Monday includes the weekend. Weekly runs on
Friday. Monthly covers the previous calendar month. The topic workflow
uses Stockholm dates of addition. It skips empty issues. Delivery holds
and pre-SMTP claims still apply. The test route never fetches a real list.
After a claim with uncertain delivery, check SMTP before any resend.

For managed delivery, deploy the private PHP worker and reader before
updating the sender. The authenticated audience lookup only includes
opaque stop tokens when requested by the sender. Keep them out of reports,
receipts, preview files, analytics and logs. A missing or malformed link
set stops submission. The sender delivers one message per mailbox, with
a shared edition receipt and a separate SMTP Message-ID for each copy.
The HTTPS List-Unsubscribe link opens the confirmation screen. We do not
advertise a direct one-click POST endpoint.

## Deployment and migration

1. Use PHP 8.1+ with OpenSSL, PDO SQLite, HTTPS, mail enabled for the editorial
   domain and a writable private folder next to the Democrit document
   root. The database is in cybermed-private outside the website.
   Profiles and pending actions are encrypted using AES-256-GCM. Lookup
   indexes use a separately derived HMAC key. The first authenticated check
   or import creates a server-generated key in cybermed-private-keys,
   also outside the web root. Keep both directories private to the PHP user.
   Store encrypted backups of the key separately from database backups.
   Losing the key makes stored profiles unreadable. A missing or mismatched
   key must stop processing. Never regenerate it for an existing database.
   Test with `php tests/subscriptions_test.php`. This uses a temporary
   database and fake mail transport only.
2. Generate independent random 32-byte import and read credentials encoded
   as lowercase hex. Replace the __IMPORT_HASH__ and __READ_HASH__ template
   markers in a separate deployment copy of web/cybermed/subscriptions.php
   with the SHA-256 digests of the respective hex strings (no newline).
   Set __EDITOR__ to the verified editorial mailbox for this domain.
   Keep raw keys out of Git, web assets and logs. Run
   `python tools/ionos/build.py /private/configured.php /private/package`
   outside any served directory. Install private/cybermed-service.php in
   the parent of the document root. Only public/subscriptions.php goes
   into /cybermed/ alongside index.html. It contains no mailbox, keys or
   digests. The public entry point checks the PHP version and location.
   Run `python tests/test_ionos_gateway.py` for the isolated integration test.
   Check the HTTPS endpoint using the read credential in X-Cybermed-Key
   with JSON action check. Confirm mail support and verify anonymous
   requests cannot list or import profiles before cutover.
3. For initial setup only, supply CYBERMED_IMPORT_KEY as an Actions secret.
   To check the expected size before transfer, also supply a temporary
   CYBERMED_IMPORT_COUNTS secret, a JSON object with integer fields daily,
   weekly, monthly and total (distinct profiles). Set verify_counts to true
   on the dedicated one-time subscriber import on main. It reads
   only the Cybermed section of production recipient configuration and
   confirmed topic profiles. It has no SMTP credentials. The server commits
   the import and its permanent completion marker in one transaction.
   A repeat is rejected. Remove both temporary secrets after success.
4. Verify the per-cadence audience counts privately. Set the separate
   CYBERMED_AUDIENCE_KEY secret, then set CYBERMED_MANAGED to 1 as a
   repository variable. An outage or missing key now blocks delivery.
   Never fall back to a pre-migration list after readers can opt out.
   The combined historical secret may also serve Cyberlurch. Preserve
   that section when retiring legacy Cybermed configuration.
5. Publish the privacy information and the public index from
   tools/build_democrit.py. Keep all private data and SQLite backups
   outside web roots and build directories. Check login and the subscription
   forms. The old offline editor has no control over managed subscriptions.

The service limits profiles to 500. Only the authenticated sender can read
the audience for one cadence. The separate migration credential cannot read
addresses. Public actions require matching HTTPS origin and JSON. Pending
links use random tokens in URL fragments, stored as digests, with separate
purposes for confirmation, management and administration. Expired entries
are removed on subsequent transactions. No subscriber data belongs in
Actions logs, artifacts or the public archive.
