# Weekly Cybermed coverage review

The audit compares an independent sample to the stored production editions.
It does not send mail, change ranking, edit history or mark a paper as delivered.
The job uses the Python standard library and no credentials for source retrieval.
Treat the summary and JSON as public. They contain generated PubMed links, fixed
labels, counts, dates, sanitized short titles and topic codes. No raw page text, author fields,
source URLs supplied by a response or content from subscriber records is copied.

## Editorial routine

1. Read the source health table before the candidate list. An unavailable source,
   a page with no usable links (manual), or a capped list needs separate review.
   A zero count of unmatched records cannot establish complete coverage.
2. Open each priority PMID. Check whether it is a final paper in scope, whether a
   correction has appeared, and whether a late index date, a pending search
   window or editorial selection explains its absence. Verify the study design,
   scale, main endpoint and clinical applicability before assigning a priority.
3. Consult the JSON for the entire sample and compare Daily and Weekly inclusion.
   A Weekly digest deliberately includes fewer papers. Flag a missing major study
   or guideline for editorial review through normal selection. Do not edit the
   delivery journal, replay old issues or send a duplicate just to improve counts.

## Method and limitations

- The inclusive window is the last 42 days through the audit date in Stockholm.
  Europe PMC first publication dates can be estimated for partially dated papers.
  A date on a society page or a mention in a newsletter is not a publication date.
- [CCR Hot Guidelines](https://www.criticalcarereviews.com/latest-evidence/hot-guidelines),
  [Hot Trials](https://www.criticalcarereviews.com/latest-evidence/hot-trials)
  and [Journal Watch](https://criticalcarereviews.com/latest-evidence/journal-watch)
  count as one editorial source. [ESICM](https://www.esicm.org/resources/guidelines-consensus-statements/),
  [SSAI](https://ssai.info/guidelines/), [TBL](https://www.thebottomline.org.uk/feed/),
  [ESAIC](https://esaic.org/search-guidelines/), [SCCM](https://www.sccm.org/clinical-resources/guidelines)
  and [SFAI](https://sfai.se/riktlinje/riktlinjetrad/) are checked for direct
  identifier links. Indirect pages, PDFs and society-only documents can require
  a manual check, especially when MED has no matching record.
- [Europe PMC](https://europepmc.org/RestfulWebService) resolves candidate IDs
  against MED and runs three independent title and publication-type screens for
  guidance, potential multicentre or leading journal trials, and selected
  year-in-review or Cochrane articles. These searches give no editorial votes.
  Their dependence on MED means they cannot detect every missing index record.
  Missing publication types, titles outside the English search terms and
  alternative identifiers can reduce recall. The trial screen cannot verify size.
- Screened records exclude recognized notices, protocols, pilot and secondary
  analyses. Conflicting IDs, known affected papers and undated records are counted
  separately. Topic codes are title-based hints. Read the PubMed entry to confirm.
- Within each priority group the table alternates guidance and trial candidates.
  ICU topics and society guidance are promoted. Survey, experimental, and
  peripheral material stays available later in the list, as do guideline
  discussions and outpatient topics. The first 25 displayed rows collapse
  identical full titles after case, whitespace and final-period normalization.
  The JSON retains each PMID. This order is a
  review aid, never a clinical recommendation. Public titles use plain text,
  a 135-character limit and a placeholder for unsafe content.
- An unmatched reference already in the editorial website cards is marked
  `site only` by PMID, DOI or a specifically labeled parallel publication.
  Other article links do not count as matches. Check these references separately
  for newsletter coverage. The complete JSON includes all discrepancies.
- The script matches exact PMIDs and normalized DOIs against real Daily digests
  and Weekly snapshots explicitly marked production. Replays, backfills, test
  editions and legacy Weeklies without this marker do not count. A match in a
  previous edition remains visible. A new unmatched publication after the last
  Daily is pending. Without recent production history, no gap is inferred.
- Limits are 120 IDs per page, 170 for Journal Watch, 18 batches of 30 IDs,
  three MED searches and at most 250 results per response. No redirects, retries,
  reference crawling or externally supplied request targets. The nominal budget
  is 140 seconds plus a pending request timeout. A rate limit stops further MED
  requests. Unresolved identifiers can include capped or inaccessible records.

## Reproduction

Run from the repository root with Python 3.12. The results describe current
source snapshots, so rerunning an earlier date is not a historical backtest.

```sh
python3 -I -B tests/test_cybermed_coverage.py
python3 -I -B tools/cybermed_coverage.py --output /tmp/coverage.json --summary /tmp/coverage.md
```

The optional `--as-of YYYY-MM-DD` fixes the comparison date. The Markdown
summary appends to the specified file and shows at most 25 priority candidates.
The JSON output includes every screened eligible reference and separate counts
for failures and exclusions.
