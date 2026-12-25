# Cyberlurch Daily discovery and delivery memory

Daily discovers inexpensive metadata before acquiring content. Configured topic
buckets describe a **channel's configured role**, not a verified video's subject.
Existing bucket names/weights, personal sources, EN/DE/SV and medical editorial
policy are retained. No model classifies candidates for this step.

## Source review on 25 December 2026

The two YouTube lists now carry stable channel IDs. The main list has 53
active channels across the existing eight topics. All eight channels in
the manual subset use the same IDs as their main-list counterparts.

- [End Time Headlines](https://www.youtube.com/@end_time_headlines) moved
  from the unavailable `@EndtimeheadlinesOrg` handle. Its internal name is
  unchanged.
- [Blakwoodz](https://www.youtube.com/channel/UCCBw4Zr7ASXnGqAZohUl0Kg)
  had a failing handle redirect. A [previously covered video](https://www.youtube.com/watch?v=luqd9Z129vE)
  identified the same channel as the canonical owner page and feed.
- `@profjiangclips` returned HTTP 404 on repeat checks. Its three previously
  covered uploads were also unavailable. The row stays in the source list
  with `"enabled": false` for review. The separate
  [Predictive History](https://www.youtube.com/@PredictiveHistory) source
  remains active. Before reactivation, verify the original owner and supply
  a matching channel ID.

The public owner pages, their canonical links and the corresponding Atom
feeds agreed for all 53 active IDs. The feeds contained 795 entries in
total at review time. This count includes older entries outside a single
edition. Only available public metadata was checked. The feed typically
exposes the latest 15 entries, so a busy channel can publish more than
the feed retains between editions.

The collector checks the exact full ID or its 22-character suffix in the
two feed-level fields. YouTube supplies the suffix there, as in the
[tagesschau feed](https://www.youtube.com/feeds/videos.xml?channel_id=UC5NOEUbkLheQcaaRldYW5GA).
Individual entry uploader IDs must still match in full when supplied.
Conflicting video IDs and external video links are excluded. Watch, live
and Shorts links use one canonical watch URL per video. The fallback uses
the pinned channel URL. Neither an edit time nor discovery time establishes
publication. Undated flat entries can acquire a date within the existing
metadata budget and are excluded if still undated.

## Selection and cost boundaries

The deterministic selector first covers unseen configured topics. Within a
coverage tier it prefers sourced items over bare links, gives up to two
eligible transcript retries priority and then balances channel counts. Within a
balance tier it uses configured priority, newest known publication and stable ID.
Missing topics are `unknown`. The initial channel cap
is `ceil(pool_limit / 3)`; it relaxes only if no remaining channel is below that
cap, so sparse sources do not leave slots needlessly empty. Reasons are
`topic_coverage`, `channel_balance`, `transcript_recovery` and
`channel_cap_relaxed`. The same rule selects
the final Daily items, preventing a later priority sort from undoing coverage.

Limits remain at most **14 content acquisitions, 12 report items, 2 Deep Dives**;
lower configured limits apply. There is no extra content fallback pool. Empty
content attempts also count. Existing semantic-stage, managed-transcript,
chunking, fallback and model budgets remain in effect. Metadata-only candidates
continue to produce links/status without semantic model calls.

Synthetic comparison (not observed live coverage):

| Input | Previous selection | New selection | Content limit |
|---|---|---|---|
| 40 newer priority-channel news videos + one older small theological source | 14 priority videos | 13 priority + small source, with explicit cap relaxation | 14 both |
| Same pool, final report | 12 priority videos | 11 priority + small source | 12 both |
| Three channels with 100 API metadata IDs each, limit 150 | 300 requested IDs / 6 requests | 150 requested IDs / 3 requests | unchanged |

The API budget is one object per application invocation, across all YouTube
channels (not reset per channel). Each channel reserves `ceil(remaining IDs /
remaining channels)` before its listing. Unused shares pass to later channels;
there is no second discovery pass to reclaim shares from already visited
channels. This intentionally may underuse the budget when later channels are
empty. IDs are deduplicated and charged **before** each request, even when the
API fails or returns no item. Batches contain at most 50 IDs. There is no retry
of an already requested ID in that invocation, nor expensive enrichment as a
replacement. Configuration retains its default of 150; zero disables API
enrichment. Existing explicit operator overrides are not increased by this PR.

Count-only diagnostics distinguish requested IDs, successful enrichment,
requests, budget skips, eligibility reasons, topic count, largest selected
channel count and cap relaxations. They do not expose candidate text or
unbounded channel/ID lists. A short discovery counter record is also logged on
scheduled runs; existing manual diagnostic artifacts remain available.

## Transcript recovery

Daily tries the configured providers in order, once per provider. A usable
description or caption ends acquisition with its own source attribution.
An explicit video ID mismatch in a managed response disqualifies that text.
HTTP 401, 403 or 429 pauses further managed requests for this run. Other
configured sources remain available. A provider's longer `Retry-After` delay
is respected for that video.

After a managed timeout, request failure or HTTP 5xx, the video can be tried
again after six hours. If every fallback also fails, Daily can hold up to two
first attempts for the next weekday edition. It keeps at least one candidate
in the current pool and only defers when the next scheduled Daily falls after
the cooldown and before expiry. A Friday news item expiring by Monday stays
eligible as a direct link. HTTP 404, missing credentials, exhausted budgets,
empty results and a second failure do not trigger this deferral.

The next Daily checks the existing attempt records, candidate timestamps,
source configuration and delivery holds. Eligible retries share the usual
selection and provider limits. A retry can still lose its slot to topic
coverage, the channel cap or expiry. Previously sent videos are never
reopened for recovery. A newly recovered transcript can enter the normal
editorial pipeline. An unavailable transcript still allows a direct link
without a generated summary.

The existing `daily_candidate_counts` diagnostics include
`metadata_only_after_fallbacks`, `transcripts_deferred`,
`transcript_retries_due`, `transcript_retries_attempted` and
`transcripts_recovered`. Recovery counts actual transcript text returned
by any configured transcript provider. Descriptions do not count. Zero counts
may be omitted. No notifications, raw transcripts or extra jobs are added.

## Candidate state is not delivery state

`processed_items.json` has an optional, strictly validated
`cyberlurch_candidates: {version: 1, records: {...}}` section. Legacy stores need
no migration. No new production path, publication permission or maintenance
exception is introduced. Existing central `STATE_PATH` injection and
`none`/`test` scratch routing apply, including Health and caches.

| Event | Meaning |
|---|---|
| `screened` | Bounded metadata retained; no content acquisition or SMTP claim |
| eligible / deferred | Computed from publication TTL, attempts and delivery holds; unselected candidates can be reconsidered |
| `selected` | Content attempt recorded before acquisition, including crashes/empty results |
| `content_processed` | Nonempty content returned; not a summary-validation or SMTP claim |
| SMTP receipt | Existing authoritative edition/content-version journal status; acceptance is not inbox delivery |

At most 500 metadata records are retained, newest publication first on overflow.
Titles/descriptions/URLs/topics are bounded; no transcript or new full-text
archive is stored. News expires 72 hours after publication. A channel can opt
into a 14-day TTL using `"candidate_policy": "evergreen"` in its channel config.
Default remains news; no source is automatically opted in, and titles or
theological keywords do not extend TTL. Theological channels may contain timely
news too. Publication dates that are missing/future are not eligible. Rediscovery
does not refresh TTL or attempt history.

Each retained candidate gets at most 3 content attempts, at most once per UTC
edition day. Attempts include failed, empty and interrupted acquisition; a
same-day run therefore may defer a candidate after a pre-SMTP failure. TTLs and
bounded storage prioritize safety/cost over exhaustive coverage. Capacity
eviction can forget attempt counts if an item is later rediscovered, but never
extends its publication-bound TTL. Expired/evicted/attempt-limited candidates
are not claimed delivered. An unselected item can survive beyond the next
discovery window, provided its TTL and capacity allow it.

Only final Daily report IDs enter new delivery finalization intents. Empty
reports consume no candidate IDs. Digests may contain validated generated items
that were not transmitted; generation is not acceptance. Existing legacy
`processed` entries remain conservative suppression evidence without inventing
historical SMTP success. Replaying an older broad Daily intent now marks only
its overview/deep-dive IDs, preserving the original sealed intent itself.

Fresh collection derives cross-edition/cadence holds from valid production
Cyberlurch journal receipts/intents. Known SMTP acceptance, partial acceptance,
unknown outcomes and saved ready reports hold their YouTube IDs. This also
works if SMTP acceptance preceded a process-marker persistence failure. Older
broad intents are conservatively held; they are not rewritten. Saved aggregate
reading remains independent: this guard does not remove the intentional
Daily→Weekly→Monthly→Yearly retrospective references. Cybermed's paper ledger
is unchanged. No recipient index or plaintext addresses are added.

## Persistence and recovery

The candidate section is checkpointed independently of SMTP, before content
attempts and after returned content. Existing strict atomic state saving leaves
corrupt/invalid JSON unchanged and fails categorically. This is bounded ingestion
memory, not permission to commit arbitrary intermediate state on failure.

Production additionally retains `recovery/cyberlurch_candidates.json`: only the
validated candidate section, its original section preimage hash, and output
hash. Existing failure-artifact handling imports this allowlisted file for
Cyberlurch only and restores the section with a matching preimage. Other
process state is retained. Equal output is an idempotent no-op; conflicting
progress stops as `recovery_preimage_conflict`, requiring operator review.
Up to 4096 hashes of previously saved candidate-record checkpoints are retained
in this section. An already published/imported checkpoint is a no-op even
after later progress; the hash list is not a delivery ledger. If its bounded
history has evicted an old hash, conflicting recovery still stops for review.
The artifact travels with the existing journal/generated deltas and survives a
second recovery export. It contains public source metadata, no recipients.

Generation/SMTP/push failures remain visible. Restore failed-run artifacts
through the existing workflow recovery path, then inspect the journal. Known
acceptance can finalize markers without SMTP. Saved ready content uses the
existing explicit pre-SMTP replay command and sealed proof; partial/unknown
SMTP outcomes require operator reconciliation. A new edition is not a license
to resend. SMTP and Git still are not a shared transaction; no exactly-once
guarantee is made. Missing/expired recovery artifacts remain a blocker under
the existing workflow policy.

Rollback: revert code on a reviewed branch and retain journals/receipts and
saved state. Do not reset process markers/caches or resend old editions. Older
code tolerates the additive section but does not apply its eligibility rules;
rolling back also restores the old broad processed-marker behavior and API
budget defect. Review that operational tradeoff before using it.

## Related safeguards

[Source identity and text basis](cyberlurch-source-basis.md) covers channel
bindings, empty/error listing status, transcript grounding, attribution and
default-read-only source inspection. [Historical coverage](history-coverage.md)
and [delivery recovery](delivery-recovery.md) cover their separate boundaries.
These safeguards do not certify live source Health or exhaustive/fair coverage.
