"""A bounded second read of selected original publications for Cybermed Daily.

This runs before generation (source identity) and after enrichment (actual
prose). Nothing in this module sends mail or modifies the delivery ledger.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from hashlib import sha256

from . import collectors_pubmed as collector
from .clinical_reader import same_publication, verified_reader_summary
from .paper_delivery import NOTICE_REFS, is_source_notice, paper_metadata
from .pubmed_facts import build_pubmed_facts


def _papers(rows):
    return {str(row["id"]): row for row in rows
            if row.get("source") == "pubmed" and str(row.get("id", "")).isdigit()}


def _sample(rows, details, day):
    # Stable within an edition. Vary coverage across days even at fixed rank.
    ranked = sorted(rows, key=lambda pmid: sha256(f"{day}:{pmid}".encode()).digest())
    picks = [p for p in ranked if rows[p].get("top_pick")]
    deep = [p for p in ranked if p in details]
    return list(dict.fromkeys(deep[:1] + picks[:1] + ranked))[:3]


def _pmc_excerpt(row):
    # Set only by _apply_pmc_fulltext following PMID/PMCID/version checks.
    if row.get("_deep_dive_pmc_downloaded") and row.get("fulltext_source") == "pmc":
        return str(row.get("full_text_excerpt") or "")
    return ""


@dataclass
class EvidenceAudit:
    fresh: dict = field(default_factory=dict)
    sampled: set[str] = field(default_factory=set)
    withheld: set[str] = field(default_factory=set)
    counts: dict = field(default_factory=lambda: dict(
        sampled=0, matched=0, unavailable=0, withheld=0, abstracts=0,
        pmc_excerpts=0, summaries_retained=0, source_fallbacks=0))

    def validate(self, rows, *, language, details=()):
        """Rebind all views to an independent source, never to generated prose."""
        for pmid in sorted(self.sampled - self.withheld):
            copies = [r for r in rows if r.get("source") == "pubmed" and str(r.get("id")) == pmid]
            if not copies:
                continue
            fresh = self.fresh.get(pmid)
            raw = fresh or copies[0]
            excerpt = next((text for row in copies if (text := _pmc_excerpt(row))), "")
            # Never let a title, unverified OA text or model output substitute
            # for a missing abstract. Reuse an identity-verified PMC excerpt.
            source = {**raw, "text": "", "full_text_excerpt": excerpt}
            facts = build_pubmed_facts(source)
            if fresh and raw.get("abstract"):
                self.counts["abstracts"] += 1
            if excerpt:
                self.counts["pmc_excerpts"] += 1
            summary = None
            if fresh and (raw.get("abstract") or excerpt):
                for row in copies:
                    probe = {**source, "clinical_summary": row.get("clinical_summary"),
                             "clinical_context": row.get("clinical_context")}
                    if not verified_reader_summary(probe, facts=facts, language=language, rebind=True):
                        continue
                    # Check the quote against the originals themselves. Parsed
                    # facts can join nonadjacent lines or normalize unit case.
                    quote = " ".join(probe["clinical_summary"]["result_quote"].split())
                    if quote and any(quote in " ".join(part.split())
                                     for part in (raw.get("abstract") or "", excerpt)):
                        summary = probe["clinical_summary"]
                        break
            self.counts["summaries_retained" if summary else "source_fallbacks"] += 1
            for row in copies:
                row.pop("clinical_summary", None)
                if summary:
                    row["clinical_summary"] = summary
                row.update(pubmed_facts=facts.to_dict(), facts_version=facts.version,
                           source_basis=facts.source_basis, bottom_line=facts.core(language),
                           key_results=facts.primary_results, key_secondary_results=facts.secondary_results,
                           clinical_interpretation=facts.core(language), primary_endpoint=facts.primary_endpoint,
                           primary_result_direction=facts.direction, limitations=facts.limitations,
                           primary_result_significance=("not_significant" if facts.direction == "negative_or_null"
                                                        else "not_reported"))
            for mapping in details:
                for key in (pmid, "pubmed:" + pmid):
                    if key in mapping:
                        mapping[key] = facts.deep_dive(language)


def refresh_sample(overview, details, ingestion):
    """Refresh pending snapshots on change, preserving normal selection and holds."""
    audit = EvidenceAudit()
    rows = _papers(overview + details)
    budget = ingestion.release_audit()
    if not rows or budget is None:
        return audit
    ids = _sample(rows, _papers(details), ingestion.today)[:budget.max_records]
    audit.sampled.update(ids)
    audit.counts["sampled"] = len(ids)
    try:
        with collector.retrieval_budget(budget):
            budget.records += len(ids)
            records = collector.fetch_pubmed_records(ids)
        if len(records) != len(ids) or {r.get("id") for r in records} != audit.sampled:
            raise collector.PubMedError("missing_fetch_ids")
    except collector.PubMedError as error:
        # A conflicting identity requires a hold. Transient errors only
        # permit the source-derived fallback, never a verified summary.
        if error.category in {"missing_fetch_ids", "conflicting_article_ids"}:
            audit.withheld.update(ids)
            records = []
        else:
            audit.counts["unavailable"] = len(ids)
            return audit

    for record in records:
        pmid = record["id"]
        row = rows[pmid]
        original = row.get("paper_delivery") or paper_metadata(row)
        fresh = paper_metadata(record)
        if (not same_publication(row, pmid) or not same_publication(record, pmid)
                or is_source_notice(record)
                or original["source_version"] != fresh["source_version"]
                or original["doi"] != fresh["doi"]):
            audit.withheld.add(pmid)
            # A notice can also invalidate a different item in the same edition.
            audit.withheld.update(ref["pmid"] for ref in fresh["relations"]
                                  if ref["ref_type"] in NOTICE_REFS and ref["pmid"] in rows)
            if same_publication(record, pmid):
                ingestion.refresh_pending(pmid, record)
        else:
            audit.fresh[pmid] = record
    for group in (overview, details):
        group[:] = [row for row in group if str(row.get("id")) not in audit.withheld]
    audit.counts.update(matched=len(audit.sampled - audit.withheld), withheld=len(audit.withheld))
    return audit
