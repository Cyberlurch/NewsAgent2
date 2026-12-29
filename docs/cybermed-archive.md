# Cybermed selection and OPIVA literature archive

## Why change the selection?

At the 23 December 2026 snapshot, the last real Daily had nine PubMed records
(including a notice), 15 FOAMed records and two stars, both from NYSORA.
ROCKet, SAVE-ICU and PITSTOP show why relying on final indexing is fragile.
The underlying trial can arrive under the generic Journal Article type.
A trial mentioned in the background can also cause a false design match.
These are examples from stored selections. They do not measure recall against
all eligible literature or prove delivery to an inbox.

The 26 existing PubMed cursors at that snapshot had next dates from 26 November
to 22 December. Open dates measure unfinished work, not the number of missed
studies. Preserve all cursors and monitor lag per channel, including the two
new channels. The first rotating slot is protected. The two cross-journal
searches then receive priority within the same request, record and time limits.
Neither search resets an existing query. No historical rescan is run here.

## How a paper reaches a reader

1. PubMed remains the primary record. Cross-journal searches cover guidance,
   consensus, large clinical trials, Cochrane reviews and annual reviews.
   Existing eligibility, status and deduplication checks still apply.
2. Check title, publication type, setting, design, outcomes and available
   evidence. A randomized clinical trial with a patient-relevant endpoint and
   either a multicentre design or a sample hint of at least 500 ranks highly.
   Pilot studies, samples below 100 and identifiable secondary analyses lose
   priority. The sample is a ranking hint only. Subgroup numbers and abstract
   wording can mislead this rule. High-impact regional studies can still qualify.
3. Within a comparable band, take up to two intensive care papers for each
   turn of the other clinical fields. Retain perioperative, acute, paediatric
   and other relevant material. A new Daily may have zero to three paper
   favorites, independent of how many deep dives it contains. FOAMed has a
   separate limit of five Daily, eight Weekly and six Monthly items.
4. Saved editions carry versioned priority and source identifiers. Missing
   legacy priority remains neutral. Weekly, Monthly and Yearly consumers
   operate on stored material. The website excludes legacy stars without
   traceable new ranking data. Its initial editorial selection is independent
   of delivered newsletters and never changes newsletter history.

## Independent signals and gaps

The [reader directory](../web/cybermed/sources.json) contains society guidance,
peer-reviewed literature, Swedish sources, journal clubs, weekly and monthly
summaries, annual reviews and teaching resources. It is organized by clinical
responsibility. Only the following five endpoints supply automated signals.

| Service | Purpose | Important limitation |
| --- | --- | --- |
| [Critical Care Reviews](https://criticalcarereviews.com/latest-evidence/journal-watch) | Current ICU selection and weekly reading | Publisher links may lack a parseable DOI |
| [ESICM](https://www.esicm.org/resources/guidelines-consensus-statements/) | European guidance and statements | A web update date is not a publication date |
| [SSAI](https://ssai.info/guidelines/) | Nordic recommendations | Some entries link only to PDFs |
| [The Bottom Line](https://www.thebottomline.org.uk/feed/) | Critical appraisal and roundups | Only direct identifiers in the current feed count |
| [EAST](https://www.east.org/education-resources/east-monthly-literature-reviews) | Trauma literature reviews | An index linking only to child pages contributes no votes |

A matching PMID or DOI supplies one mention per service, capped at two for
ranking. A mention breaks ties within priority, and never raises evidence
strength. The reader's Omdiskuterat filter also accepts two editorial references
in the checked starter list. These signals measure attention among selected
sources. They cannot establish a global trend or guarantee complete coverage.
Society-only releases, paywalled or indirect links, missing abstracts, incomplete
indexing, non-English terms and collection lag need editorial review. Compare
the weekly selection to CCR Hot Trials, CCR Hot Guidelines, ESICM, SFAI, SSAI
and SCCM. Check annual reviews for gaps, retaining original publication dates.

The workflow variable `CYBERMED_CURATED_SOURCES=false` disables the new list
lookups and extra top-link checks. The workflow default is enabled. Up to five
list requests share a nominal 12-second window, with a 2 MB limit per response.
For at most three top papers, one batch conversion and three PMC OA metadata
checks can add up to four calls. The upper estimate is nine extra logical
requests per Daily, or 180 for 20 runs before retries. Network timeouts are
best effort. An unavailable source adds no votes. Check `curated_sources`,
`priority_selected`, `priority_domains`, `priority_independent_mentions`
and `top_pick_extra_pmc_links` after rollout. Watch for recurring zero-identifier
sources. No extra model step or change to the model, token or dollar limits.
The PubMed searches share the existing 60-request, 650-record, 120-second cap.

## Build and update the reader

From the repository root, with Python 3.12 and Node installed, run

```sh
python tools/build_cybermed_site.py --output out/reader
node tools/check_cybermed_site.mjs out/reader/index.html
```

Open `index.html` directly for an offline reading copy. The Node smoke test
checks generated markup and UI logic with simulated DOM objects. It does not
verify browser layout. An HTTP deployment serves that file and `archive.json`
side by side. The page checks the same origin at load and retains its embedded
copy on failure. The footer also accepts a newer validated archive locally.
Update the reader HTML when editorial cards, sources or code change.

After successful production Daily state publication the workflow builds these
two files into a separate 14-day Actions artifact. Its failure cannot trigger
another SMTP attempt. An artifact inherits repository read access. As of
27 December 2026 this repository is public. Treat artifacts as public data.
[GitHub artifact access](https://docs.github.com/en/actions/managing-workflow-runs-and-deployments/managing-workflow-runs/downloading-workflow-artifacts)
includes signed-in users who can read the repository. Never attach a saved
recipient list, private notes or credentials to a build. The interactive
recipient example starts empty and has no delivery capability.

## Public reader at [Democrit](https://democrit.org/cybermed/)

Run the following checks and publish only the generated public index to
the cybermed directory. The offline example above is a separate build.

```sh
python tools/build_democrit.py --output out/democrit/cybermed
node tools/check_cybermed_site.mjs out/democrit/cybermed/index.html --public
```

Översikt shows the weekly cover and up to three other recent top picks.
Arkiv combines free text search with a single expandable panel for topic,
publication type and sorting. Mitt urval opens the reader's saved filters.
Journal club opens this week's discussion. Källor, subscription management
and the private editor are in the footer.

The public HTML contains no subscriber data. It requests a public bibliography
from GitHub on HTTPS. A network failure leaves the dated embedded version
available. Subscription and administrative forms use a separate same-origin
service. See [subscriptions](team-editions.md) for deployment and migration.

The independent Cybermed reader archive workflow runs after successful
scheduled or dispatched Cybermed runs on main and on changes to the exporter,
workflow or daily digest on main. It reads current public main, validates
the export, and publishes only `archive.json` on an independent
`cybermed-reader` branch. Identical exports cause no write. The workflow
uses no mail, model or hosting credentials. Check the publication job, archive
date and reader footer independently of the success of the newsletter.
Disable this workflow to pause updates. Making the repository private stops
fresh exports but does not remove previously distributed copies. Never put
credentials, raw state or delivery data on the reader branch or web host.

The export projects allowlisted fields from ordinary production Daily PubMed
records, removing duplicates, protocols and superseded papers. Notices and
affected IDs override editorial cards. Unknown or absent status information
remains a limitation. Check PubMed before relying on an archived result.
The snapshot from 26 May through 23 December 2026 contains 142 real Daily
editions, 949 articles and 14 notices after filtering. Its metadata occupies
about 326 kB. Older records often lack curated links and summaries. The
starter cards add a separate editorial layer. New cards require identity,
source/date, design, scope and link checks in [picks.json](../web/cybermed/picks.json).

The reader links to the publisher, PubMed, Europe PMC or the society.
A link to recommendations is labelled separately. PMC access and the
[PMC reuse terms](https://pmc.ncbi.nlm.nih.gov/tools/openftlist/) vary by
article. Retain links by default. A future mirror would need per-version licence
checks, attribution, a withdrawal mechanism and separate storage. For scale,
243 historical starred PMIDs over 142 editions project to about 428 papers per
250 editions. At 2 MB each that is 0.86 GB a year if every file is eligible.
Three files every weekday edition would take about 1.5 GB a year at that size.
Neither estimate includes supplements or backups. No PDFs are hosted here.

## Personal selection and delivery

The 22 Swedish topic filters follow the OPIVA clinical structure with added
general and acute-care views. They omit personal assignments. A title can
match several teams or none. Topic tags are heuristic, particularly for sparse
areas like donation and documentation. Bookmarks and topic preferences stay
in local browser storage when available. The recipient editor keeps addresses
only in the current tab. Explicitly copied JSON contains addresses and must
remain private. Imports start paused. No editor action sends mail or modifies
existing recipient lists. Previews use the latest Daily date and rolling
1/7/30-day windows, independent of actual production scheduling.

The description above applies to the offline preview. For active subscriptions
use the [public reader and private administrator](team-editions.md).

## Reading and sharing

In the December 2026 revision, the initial export groups three matching pairs
of long titles in the same journal and year. Alternate PubMed IDs remain
searchable and linked. 960 cards represent 963 PMIDs in that snapshot, including
14 publication notices. The merged reader has 976 entries after editorial
overlap. Title-only tagging left 45 archive cards without a topic, down from
89 in the previous export. This measures coverage, not tagging accuracy.

The site can open `#week`, `#guidelines`, `#club`, and `#paper/PMID`.
Seven days means recently added to the latest available edition, including
editorial additions. It is not a publication-date cutoff. Swedish aliases,
PMID URLs and DOI links are handled in the browser.
Mitt urval stores an optional rolling count of weeks, months or years with
the local topic choices. An empty set of topics includes all subjects.
The range ends on the latest loaded Cybermed edition and filters by date
added. The previous calendar anniversary is excluded and clamped to the last
valid day of a shorter month. Weeks span exactly seven dates. The UI shows
both included dates. These preferences have no effect on email delivery. Shared links include
only the paper ID. Copying a journal club question is a local action.
## Weekly front page

The first successful reader export of each Stockholm week publishes up to
three eligible top picks in `edition.cover`. The trigger runs on Mondays
at 10:35 Stockholm time and after successful Cybermed runs. Daily refreshes
update the index, while retaining the cover positions. Withdrawn or affected
entries are replaced immediately on the next export. The Journal Club is
chosen separately and can refer to a different article.

The exporter reads the prior public JSON as data only, checks that the reader
branch has not moved and stores at most eight preceding Mondays with lists
of public IDs. A nine-paper pool can protect the lead for eight prior weeks.
With at least 27 distinct eligible papers no slot needs to repeat. Smaller
pools rotate least recently used leads before repeating them. Parallel
publications and duplicate identifiers are grouped. Publications newly added
since the previous Monday get priority among unused papers. Older material
is labelled *Ur arkivet*, including newly added papers with a known publication
date over 30 days before the issue Monday. Topic diversity, ICU relevance,
guidance and trials break ties.

All visitors see the same published selection. The issue stamp uses ISO weeks.
If GitHub is unavailable the embedded copy retains its actual issue stamp.
Each topic illustration is decorative, drawn locally from fixed SVG shapes.
Article metadata selects the theme and never supplies markup. No external
image service, additional tracking, mailing or model call is involved.

The weekly feature also supplies a discussion prompt for a selected paper.
Study-specific editorial text is matched by identifier. Generic reading
questions for other papers are distinct from clinical findings. Never infer
a clinical claim from an automated archive title.

The separate public export optionally checks Europe PMC for up to 12 batches
of 100 public PMIDs within 120 seconds plus a pending request timeout.
A timeout skips that batch. A refusal or unexpected response ends the lookup.
The job reports aggregate coverage and timeout counts without request data. It
requires concordant identifiers, open access and PMC availability. Only the
canonical PMC URL is generated. A failed check can remove an optional link
from the latest refresh. It cannot change a delivery or block the base export.
Check the published link count, notice handling, availability and lag after
each major change. This is a conservative subset of available full texts.

## Team editions, clinical interpretation and oversight

The public reader now links to the existing editorial contact through a
reviewed, user-initiated mail draft. No address fields, subscription database,
administrator UI or credentials are served. A submitted mail is a request.
Administration requires confirmed preferences and a separate protected update.
Use the [team administration guide](team-editions.md) and its dedicated
standalone editor. The original portable preview is a demonstration only.

The weekly reader is refreshed on Mondays and after successful Daily
publication. A date-labelled feature can come from the archive. Reader
and inbox selections can differ because each uses its own eligible set.
See [clinical prompts](practice-review.md) and the [coverage review](cybermed-coverage.md).
The separate team-delivery branch contains only keyed opaque reservations
in claims.txt. Production commits each before the SMTP handoff. No automatic
retry after an ambiguous failure. Do not delete the branch, reset the signing
key or infer acceptance from the presence of a reservation.

## Verification and rollback

Use the repository offline suite, check the exact PR head, and inspect the
next ordinary run for cursor progress, source availability, label counts,
receipts and archive generation after release. Preserve the journal and
production state. To roll back, disable supplemental lookups or revert the code
through review. Retain the additive fields and new cursors for a compatible
restart. Restore a known-good reader independently. Never resend an issue or
move a watermark just to rebuild the archive.
