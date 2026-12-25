# Cybermed PubMed ingestion

Cybermed Daily previously searched one publication-date page per query. A
retry failure could look like zero results, and the Monday-only 72-hour
lookback could miss longer interruptions. Daily now keeps bounded ingestion
progress independently of SMTP receipts. Cyberlurch retains its existing
publication-date search and selection. Aggregates still read saved digests.

## Search and status semantics

[PubMed Help](https://pubmed.ncbi.nlm.nih.gov/help/#create-date-crdt) defines
Create Date as the date the citation was first created and recommends it for
finding additions since a previous query. It requires `[crdt]`; it is not
the publication date. Daily uses an explicit, parenthesized range:

```text
(ICU[Title] OR sepsis[Title]) AND
("2026/10/11"[crdt] : "2026/10/11"[crdt])
```

The documented date search granularity is a calendar day. The frozen edition
reference from the calendar plan determines the last searchable UTC date;
neither ingestion nor retries change the logical edition. A day range cannot
prove an exact intraday creation timestamp: a delayed job can see additions
later on the same date. We do not invent individual indexing timestamps or
claim a point-in-time medical database snapshot at 05:40. Today's snapshot is
provisional and is searched again after the day closes, or when the reference
changes within that day. Existing publication metadata remains separate; absent publication dates stay unknown in the new ingestion path.
The digest preserves the older-publication flag for audit.

Query metadata has these statuses:

| Status | Meaning |
| --- | --- |
| `complete` | Valid zero/open-work-free result, with the older closed-day frontier caught up and the current day searched. This does not certify all historical citations or SMTP delivery. |
| `incomplete` | Work remains: candidates awaiting generation, a day/record/request/time budget, or a provisional current day. Its IDs or unresolved search day remain durable. |
| `failed` | Transport/HTTP, response/schema/XML, missing IDs, changing search snapshot, or unsupported API volume prevents trustworthy retrieval. The query remains open; Daily continues with validated available content and a source-availability notice. |

`count=0` is a success only after validating ESearch. Valid records without an
abstract remain metadata records; optional abstract loading returns no text
for those records, but raises a typed error for a failed fetch. Exceptions
expose categories, never raw responses, recipient/contact parameters, keys or
request URLs. Existing optional content fallback remains separate.

The ESearch count is the actual server count. ID counts also include previously
fetched identities retained when a refreshed result drops them. Fetched/parsed
counts describe the cumulative active window, including already handled IDs;
`fetched_this_run` counts new records. Pages and HTTP attempts are separate.

## Bounded snapshots and progress

The dedicated `CYBERMED_PUBMED_INGESTION_PATH`, normally
`state/cybermed_pubmed_ingestion.json`, contains versioned query rows, an active
window's ID snapshot, bounded fetched candidates, recent handled IDs and generation
receipts. No delivery history is derived from it. A SHA-256 fingerprint of the
trimmed query plus `crdt-v1` separates changed search policies. Old versions and
unknown additive fields survive; they are not silently assigned the new
query's progress.

A missing store begins three days before the frozen UTC date. This is a bounded
initialization, not a reconstruction of older history. `processed_through` is
null until a closed day has actually been handled. A corrupt/invalid existing
store fails without repair, rename, deletion or byte changes. Reads do not
create files; writes validate the preimage and candidate and replace atomically.

The 23 December 2026 checkpoint showed the next unprocessed date between
26 November and 22 December for the 26 queries. Searching the overlap and
each new date separately consumed much of the request budget before any
records could be fetched.

Work starts with the oldest unresolved date. Established queries group up to
four closed UTC dates in a single ESearch, normally one overlap day plus three
new days. The initial search, an existing single-day snapshot and the current
provisional day retain their single-day behavior. A pending candidate stops
forward progress for that query. Repeated searches keep previously listed
pending IDs even when the current result drops them.

### Automatic catch-up

The internal ingestion diagnostics and optional per-query `recovery` state
record the UTC observation day, the number of unclosed dates (`lag_days`)
and consecutive edition days without a reduction in lag (`stalled_runs`,
capped at 31). A rerun on the same UTC day cannot double-count a stall.
Generation approval updates the figures after dispositions. A review hold
can still constrain `processed_through` even when retrieval has caught up.

The first PubMed slot rotates across all queries. Remaining PubMed slots
favor older frontiers, adding up to seven points for consecutive stalls to
the number of lag days. Other sources keep their positions. A query seven
days behind or stalled for two editions can examine up to five consecutive
windows instead of three. Before opening an additional window, the collector
checks that enough requests remain for a search and fetch for that window
and for each later query. Retries and pagination still share the hard cap.
No catch-up path bypasses pending work or sends a backlog notification.

Malformed XML, conflicting IDs or missing records cause the next EFetch to
use a smaller, rotated slice of the same snapshot. A successful fetch clears
that adjustment. Validated records can proceed while damaged records remain
open for retry. A rate limit or outage triggers no extra split requests.

A grouped snapshot records the first date in `day` and the last in
`window_end`. Candidate provenance uses a start/end range. A grouped receipt
is keyed by its last date and carries `window_start`. These boundaries describe
the search, never an individual paper's creation or publication date. After
all IDs have dispositions, the next boundary is the day after the last date.
A subsequent overlap only reuses previously handled IDs in the matching result.
Review holds continue to limit the reported processed boundary. Recent IDs
are retained for two frontier dates and serve only to handle overlap.
The separate [paper-delivery projection](paper-delivery.md) now handles durable
Daily receipt-based deduplication and evidenced source notices/updates; ingestion
checkpoints do not establish delivery.

ESearch uses `usehistory=y`; subsequent pages refer to its runtime-only
WebEnv/query key. Only a complete, validated ID list is persisted. An interrupted
discovery is restarted, never resumed using an offset into a mutable search.
Changed counts, duplicated IDs or missing history fail closed. Known fetched
candidates remain protected. EFetch validates the returned unique IDs against
the requested batch, including a syntactically valid but empty response.

[ESearch documentation](https://www.ncbi.nlm.nih.gov/books/NBK25499/#chapter4.ESearch)
limits PubMed retrieval to the first 10,000 IDs. An oversized range falls back
to its earliest single day within the existing request budget. A single day
above 10,000 results stops that query with `api_result_limit` and keeps it
open for a narrower query policy. No truncated ID prefix can close a window.
The same cap protects saved snapshots. If a single-date overlap would combine
new IDs and prior grouped receipts into more than 10,000 IDs, that query
stays open with all receipts intact. A later grouped search can resume by
matching only the IDs present in its result.

| Setting | Default | Permitted range |
| --- | ---: | ---: |
| `CYBERMED_PUBMED_RETRIEVAL_SECONDS` | 120 | 1–120 |
| `CYBERMED_PUBMED_REQUESTS_MAX` | 60 | 1–60 |
| `CYBERMED_PUBMED_RECORDS_MAX` | 650 | 1–650 |
| `CYBERMED_PUBMED_PAGE_SIZE` | 500 | 1–10,000 |
| `CYBERMED_PUBMED_INITIAL_DAYS` | 3 | 1–7 |

Production Daily reserves a single EFetch, up to three records and ten seconds
of the configured active retrieval time for a later evidence sample. The
reservation requires at least three requests, four records and more than ten
seconds. The sample clock starts when the evidence check begins. A changed
source replaces the pending record in each active query, retaining its query
and window provenance. It cannot be acknowledged by the stale edition.

Retries count as requests. Rate-limit waits, bounded backoff/Retry-After and
request timeouts consume the shared monotonic retrieval budget. No new request
or sleep begins beyond it, and a response arriving after the deadline is not
accepted. An in-flight synchronous HTTP operation is not forcibly killed;
socket timeout behavior is not a hard wall-clock completion guarantee.
Daily ESearch also validates HTTP-200 pages inside that same retry loop. An
invalid count/ID/error response retries the identical page with the same
history and offset, without adding an outer retry budget. Exhaustion preserves
the source-error category and warns about degraded coverage; it is never treated as zero
results or ordinary incomplete coverage. Cross-page snapshot consistency and
the 10,000-ID limit remain separate fail-closed checks.
When few requests remain, the ID page grows to the bounded 10,000 maximum so
a small budget does not repeatedly retrieve the same incomplete prefix.
Fetch batches stay within the existing per-channel limit (default 25) and the
global record cap. PubMed query order rotates between runs; other channel
slots retain their order. Backlog details stay in diagnostics. An actual source
failure retains the unresolved window and produces a brief availability notice.

Model/output budgets are unchanged. Candidate selection sees no more than the
existing per-channel cap. Capacity omissions remain open across restarts;
explicit editorial rejection or existing sent cooldown is distinguishable from
generation. Candidates are consumed only after final generation approval and
generated-store persistence. Processing receipts retain generated/rejected IDs,
edition ID and content version and explicitly set `delivery_claim=false`.
Neither receipt type is an inbox-delivery claim.

## Article identity and evidence

The [NLM article identifiers](https://dtd.nlm.nih.gov/ncbi/pubmed/doc/out/250101/el-PubmedData.html)
belong to the direct article ID list under PubmedData. The collector ignores
bibliography IDs and considers valid article-level ELocationID values for
DOI and PII. A conflicting PMID fails the batch, including conflicts in
repeated direct identifiers. Ambiguous DOI, PII or PMC identifiers are
omitted individually while the original abstract remains available.
Title-only metadata cannot
serve as evidence. Study plans stay out of completed research summaries.
Broad respiratory journals need a clinical domain signal. These local screens
preserve the existing queries and checkpoints. Independent source corrections
and retraction notices retain their own route before selection.

NLM [retired the legacy PMC OA service](https://pmc.ncbi.nlm.nih.gov/about/new-in-pmc/)
in 2026. The [ID converter](https://pmc.ncbi.nlm.nih.gov/tools/id-converter-api/)
provides the current version. The [PMC Cloud dataset](https://pmc.ncbi.nlm.nih.gov/tools/pmcaws/)
provides the version's metadata and JATS XML. Only open-access records marked
as unretracted qualify. The requested PMID and version must agree across the
converter, metadata and article front matter. Missing identifiers, conflicts
or oversized downloads leave this enrichment unavailable. The body supplies
the excerpt, excluding the bibliography. For Unpaywall, check the returned DOI
and open-access flag, then require a matching DOI in PDF front matter or HTML
citation metadata. HTML also needs an identifiable article body. This may skip
genuine papers with incomplete metadata.

A public read-only check on 25 December returned nine IDs for the Br J Anaesth
25–28 November create-date range. All six requested records matched their IDs.
The independent PMC checks resolved PMIDs 11250747 and 20130781 to PMC13901.1
and PMC2808187.3 and retrieved matching XML. These samples cover the endpoints
and identity checks. They do not measure future availability or catch-up speed.

## Persistence and recovery

Validated ID snapshots and fetched metadata are atomically saved before model
work. They may survive a later generation/SMTP error without advancing a
processed/Sent/Daily-success marker. The closed-day frontier advances only when
all snapshot IDs have approved generated or terminal screening dispositions.
An editorial capacity omission does not close the day. Generation receipts
remain distinct from `accepted_by_smtp`, `partially_accepted` and
`outcome_unknown` in the unchanged delivery journal.

`none` and `test` use the central path registry and private scratch copies.
Digest backfill apply has no new permission to write ingestion state. Only the
Cybermed publication path includes this store, and the publisher validates its
schema and newsletter scope. A later cadence failure still prevents the normal
Git publication; no entire intermediate application state is always committed.

For production, `out/recovery/cybermed_pubmed_ingestion.json` is written before
each target write. It contains only this validated ingestion store, its initial
preimage hash and canonical content hash. It lives in the existing 30-day
delivery recovery artifact. The existing prior-failure recovery step imports
it with strict hashes and preimages, without providers or SMTP. Restored
artifact identities are recorded additively so importing an older artifact
again cannot roll back subsequent progress. A conflicting preimage stops for
operator review rather than replacing unknown state. Preview artifacts cannot
be promoted. The pre-SMTP generation approval manifest and its guards remain
unchanged; ingestion recovery cannot authorize sending.

Inspect the ingestion diagnostic artifact for each query's frontier/open work,
and the delivery journal separately for the edition's SMTP outcome. For a
failure after server acceptance, reconcile the existing receipt first; do not
rerun collection or resend blindly. For a saved approved pre-SMTP generation,
use the documented explicit replay in
[delivery recovery](delivery-recovery.md), with its existing approval and
hash checks. A Git push error remains a failed run with Git persistence metadata.

An abrupt crash before artifact upload can lose local work; the persisted
remote frontier then remains conservative and work can be rediscovered.
Missing recovery receipts, ambiguous SMTP outcomes or preimage conflicts
still require operator reconciliation. Git, ingestion files and SMTP do not
form a transaction; no exactly-once guarantee is made.

## Mocked catch-up example and rollback

An unresolved Thursday window contains IDs 1–5. Retrieval cap two fetches
1–2. Valid generation includes 1 and omits 2 because of capacity. Monday's
restart uses the stored snapshot, offers 2–3, then 4–5 on the next continuation;
it does not keep fetching IDs 1–2. A closed-day frontier advances only after all
five have explicit dispositions. A Wednesday/holiday interruption follows the
same rule, rather than relying on Monday's date. Today's records are checked
again after closure to catch additions after its provisional snapshot.

Before reverting the grouped collector, drain active grouped windows and
review recovery artifacts. The older collector only understands single-day
snapshots. Preserve the ingestion store and all digest and delivery history.
The update performs no state migration or historical regeneration.
