# NewsAgent2 review · 25 December 2026

The review used the repository at `e2038f7`, saved editions, public source probes,
offline tests and isolated renders. No newsletters were sent, no production data
was changed and no paid model evaluation ran. The examples below are previews
built from copies of saved material. They do not prove inbox delivery.

## Cybermed

- The 23 December Weekly digest ranked an erratum and its associated status
  record alongside three papers. Status changes now supersede older conclusions
  before ranking. A reciprocal pair renders as one update with links to both
  records. A later unannotated original linked to a known notice goes to review.
  A protocol or analysis plan cannot supply trial findings.
- A saved cohort summary applied the null result for a different endpoint to
  the primary one. A targeted regression test uses invented data to reproduce
  this. The reader now uses endpoint-specific statements and retains the full
  comparisons in the detail view. A following significance or uncertainty
  statement stays with the comparison it qualifies. A quote about a different
  endpoint cannot support the primary result. Numeric validation checks units
  as well as values. A text match alone does not establish clinical validity.
- The Weekly replay for 21–23 December produced 14 papers, 15 identified
  educational articles and three top picks. The correction appeared separately.
  In a Monthly layout comparison using the same eight papers and six educational
  items, Markdown went from 3,619 to 1,696 whitespace-separated words. A short
  theme index replaces repeated summaries. This was a subset, not a closed
  December edition.
- In the 23 December ingestion snapshot, the 26 PubMed query cursors were
  1–27 calendar days behind that date (median 15.5). These are pending search
  windows, not counts of missing articles. Grouped closed days retain overlap
  and bounded pagination. Two public PMC samples passed identity checks
  (PMID 11250747 and 20130781). Unpaywall was tested with fixtures.
- [PubMed retrieval and recovery](pubmed-ingestion.md) and
  [FOAMed source checks](foamed-sources.md) document limits and evidence.
  ESICM, The Skeptics Guide to Emergency Medicine and The Praxis Project are
  educational sources. The Praxis Project replaces Thinking Critical Care.
  Access barriers yield no invented article body. Critical Care Reviews
  remained unsuitable for automatic article extraction. Deranged Physiology
  returned intermittent HTTP 502 responses.

## Cyberlurch

- [Channel verification](cyberlurch-discovery.md) covers 53 active IDs and
  795 feed entries. One unavailable clips feed is disabled. Feed identity
  does not verify claims made by a presenter or guarantee captions.
- A 25 December evening replay had usable material from 28 channels. Priority
  additions outside the Weekly cap gave one channel five of 13 entries. With
  the same input, ten entries covered ten channels and eight configured topics
  across five publishing days. Two entries had sufficient distinct points for
  Deep Dives. These are sample counts, not fixed quotas.
- In the standard saved-digest Weekly path, topic, channel and date diversity
  determine the selection after explicit favorites. Daily priorities break
  ties. Saved prose and attributed points stay with the video. The Weekly path
  does not pass summaries back through a transcript model. The explicit
  collection and supplemental modes remain separate.

## Delivery and rollout

Both Weekly runs completed with network access blocked and mail disabled.
Eight HTML previews were checked at 375 and 940 pixels for horizontal overflow,
empty links and stray Markdown. External styles, tracking images and diagnostic
blocks are excluded from reader mail. The text alternative retains citations
and clinical inequalities. These checks do not simulate every email client.

The offline suite, configuration checks and ten cadence scenarios exercise
delivery with stubs. The current daily digest archive has no Cybermed entry
for 1 December. The [scheduled run](https://github.com/Cyberlurch/NewsAgent2/actions/runs/46767115210)
was created at 23:10 UTC, already 2 December in Stockholm. Edition planning
stopped because the logical date was ambiguous. The [3 December change](https://github.com/Cyberlurch/NewsAgent2/commit/e7b5713285b80265b99064c1a1bbf0875e603dd4)
already separates morning dispatch from native fallback scheduling. No history
was synthesized and no edition was retried.

After deployment, monitor the next scheduled ingestion checkpoints and the
oldest pending day, new review records, feed access failures, transcript
coverage, accepted recipient counts and state persistence. Retain the delivery
journal and pending PubMed windows. Follow the collector-specific rollback
instructions before reverting a run that opened grouped windows.
