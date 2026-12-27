# Cybermed practice review and journal club

The email keeps the original title, source link and finding together. **Practice changing?**
adds an editorial reason to recheck a protocol, a limitation or a question about applicability.
The label describes a reading task. It does not grade evidence, judge a local protocol or
authorize a treatment change.

**Journal club of the week** sits immediately below one eligible finding in Weekly. It
prefers this issue’s selected PubMed papers, then a manually paired earlier guideline.
If no eligible paper has a star, one ordinary paper can host a discussion without gaining a star.
A missing pair is explicit. Newsletters with no eligible paper, publication notices alone,
and reports with unsupported layouts do not acquire an invented discussion.
Topics in a team message are handled by its own renderer.

## Source and update rules

- The source of a specific prompt is the PMID or WHO publication in
  [picks.json](../web/cybermed/picks.json). The 22 initial Top Picks each have an
  individually written rationale, clinical question and discussion prompt.
- Pairings below use earlier documents addressing the topic. The guidance date
  matters. A reference does not assert that a guideline is still current, or
  that it addressed the exact trial protocol. Check status and population before
  proposing local changes.
- For future unmapped publications, the renderer uses design and title cues
  for critical appraisal. It never infers an effect from a title. In the email,
  identical rationales are shown once per issue. Explicit low or unknown source
  confidence, a changed source, a linked notice or an unsupported link disqualify an item.
- The web edition ranks the prior completed ISO week by the date added.
  In a week without eligible prior additions it can use the current week's
  picks. If neither week has one, it rotates an older pick and labels the
  archive context. The launch week and the following issue may share a lead.
  The website and newsletter have distinct pools. The newsletter always uses
  the actual contents of that issue. Suppressed PMIDs and DOIs have priority.
- The editorial module uses Python's standard library without network or
  filesystem access. Its presentation changes do not modify stored digests,
  core findings, receipt keys or recipient settings.

## Earlier guidance checked for the initial pairings

| Paper | Comparison for discussion |
| --- | --- |
| [REMAP-CAP influenza](https://pubmed.ncbi.nlm.nih.gov/43198583/) | [WHO influenza guidance, 2024](https://pubmed.ncbi.nlm.nih.gov/39374347/) |
| [ICRAKI](https://pubmed.ncbi.nlm.nih.gov/42873070/) | [Multidisciplinary ICU renal replacement guideline, January 2026](https://pubmed.ncbi.nlm.nih.gov/41535952/) |
| [FISSH](https://pubmed.ncbi.nlm.nih.gov/43078115/) | [Surviving Sepsis Campaign, adults, 2026](https://pubmed.ncbi.nlm.nih.gov/41869847/) |
| [PET](https://pubmed.ncbi.nlm.nih.gov/43167983/) | [ESICM adult ARDS guidance, 2023](https://pubmed.ncbi.nlm.nih.gov/37326646/) |
| [PROSpect](https://pubmed.ncbi.nlm.nih.gov/42956771/) | [PALICC-2, paediatric ARDS, 2023](https://pubmed.ncbi.nlm.nih.gov/36661420/) |

For a new comparison, verify the paper, its findings and limitations, the
guideline's earlier publication date, and population match. Update
`_CARDS` and `PRIOR_GUIDANCE` in [practice_review.py](../src/newsagent2/practice_review.py)
and run `python -m pytest -q tests/test_practice_review.py tests/test_cybermed_briefing.py`.
