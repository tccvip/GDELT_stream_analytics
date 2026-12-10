# ADR-007: Window-scoped Gold quality (separating generation completeness from window quality)

**Status:** Proposed, 2026-12-10. Analysis only. The quality policy and Gold formulas are **unchanged** until a
separate decision.
**Related:** ADR-006 (incremental Gold; option B depends on this), P11 record in the
[hardening log](../../verification/stage_c_hardening_log.md).

## 1. Observation (P11, attempt 9)

- Epoch 2 (`8bb9ab9aa30f`) admitted 3 `INVALID_UTF8` rows, in GKG translingual slots 02:45 and 03:00. Epoch 1 had
  none.
- At epoch 1's endpoint 02:45, every one of the 93,065 window rows changed `quality_complete` from true to false.
- 51,406 bursts changed eligibility from `INSUFFICIENT_HISTORY` to `INCOMPLETE_OR_DEGRADED`.
- All counts, shares, baselines and burst values were identical.
- All 211,116 epoch-2 windows are quality-incomplete.
- P10 (one slot, 14 rejects) was likewise incomplete everywhere.

## 2. Why: two global rules in `storage/gold.py`

1. **Lines 195–202 (population level).**
   - If any canonical row of a dataset is non-VALID (`DISPUTED`, …) or any quarantine row exists, the whole population
     (`events_feed_union_v1`, `web_mentions_v1`, `web_documents_v1`) is marked `quality_complete = false` in
     **every** window.
   - Event disputes also degrade mentions.
2. **Lines 303–305 (scope level).** If **any** parser rejection exists in the pinned Silver head, every coverage row
   (every window end, width and dataset) gets `quality = False`. The comment cites the bounded path's "conservative
   global quarantine quality policy".

Neither rule looks at **where** the problem is. A rejected row in one 15-minute file degrades every window of the
cumulative scope, including windows that end before that file's slot, and it stays degraded for every successor
epoch of the domain.

**Consequences for continuous operation:**
- Baseline training samples require `h.quality_complete` (`gold.py:220`), and burst eligibility requires
  `t.quality_complete` (`gold.py:236`).
- Once any reject exists in a cumulative domain, every baseline loses its eligible history and every burst becomes
  `INCOMPLETE_OR_DEGRADED`, so **A07 can never rank again** in that domain.
- Rejects are common in real data: P10's slot had 14 and P11's eight slots had 3. Over a 28-day baseline horizon the
  rule effectively disables A07.
- This is a semantic property of the current policy, not a computation defect.

## 3. Proposed model

Separate two concepts that the current flag conflates.

**Generation-level input completeness** (property of the whole generation; already partly recorded):
- Every admitted source version is complete (C4 gate); this is unchanged.
- Parser rejects, quarantine and non-VALID counts per dataset and per source slot, recorded in the manifest
  (`pinned_input_quality` already holds totals) and exposed on the serving status.
- It describes the generation and **does not alter per-window flags**.

**Window-level quality** `quality_complete(T, W, population)` is false only if a problem is attributable to the
window interval `[T − W, T)` for the datasets feeding that population:
- **Canonical non-VALID rows:** attributed by their `observed_at`, exactly as they are counted.
- **Parser-rejected and quarantine rows:** they have no trusted parsed time, so they are attributed to their **source
  file slot** `[slot, slot + 15 min)`.
  - This is a proxy: GDELT stamps a file's rows at or near the file timestamp. Verify it against GDELT's field
    definitions per dataset before adoption.
- **Event disputes:** still degrade mentions, but only in windows containing the disputed event's observation.
- Source completeness (`source_complete`, `missing_sources`) is unchanged.

**Baselines and bursts:** no formula change. Their existing eligibility tests read the window-level flags, so a
reject removes only the affected training samples and current windows.

## 4. Predicted effect on P11 (estimate from the live epoch-2 publication; not a measurement)

| Endpoint | Width | Population | Rows | Quality-complete now | Window-scoped (predicted) |
|---|---|---|---|---|---|
| 02:45 | all | all | 93,065 | 0 | **93,065** (same as epoch 1) |
| 03:45 | 15 | all | 12,083 | 0 | 12,083 |
| 03:45 | 60 / 1,440 | events, mentions | 40,109 | 0 | 40,109 |
| 03:45 | 60 / 1,440 | `web_documents_v1` (GKG) | 65,859 | 0 | **0** (the interval contains slots 02:45 and 03:00) |
| **Total** | | | **211,116** | **0** | **145,257** |

Query and output: `.local-data/optA-20261210/q1-scoped-quality-prediction.jsonl`.

## 5. Risks and requirements

- **Semantic change:** published flags, burst eligibility and ranks change for affected windows. Historical
  publications are not rewritten; new generations differ from old ones. It needs a policy version (`m05-v2`) and
  disclosure in the dashboard text.
- **Attribution proxy:** a rejected row's true observation time is unknown. If GDELT emits rows whose times differ
  from the file slot, the proxy could leave a degraded window flagged complete. Mitigations:
  - verify per dataset;
  - widen attribution to the file's span of observed times;
  - keep the generation-level counts visible.
- **One policy everywhere:** M06 streaming, the B3 batch reference and the bounded path must implement the identical
  rule, or B3 parity fails. Reference parity stays the acceptance gate.
- **Tests:** rejects inside, before and after each window width; disputes; quarantine without a time; mentions via
  event disputes; baselines losing only affected samples; and a P11 replay reproducing the §4 prediction.
- **ADR-006 dependency:** with the global rule, the first reject forces a full recompute of every cell. Window
  scoping is a prerequisite for any benefit from incremental Gold (option B).

## 6. Decision requested

1. Adopt window-scoped quality as policy `m05-v2`, or keep the global rule and accept that A07 cannot rank in
   cumulative domains with rejects.
2. If adopted: approve the GDELT field verification for the slot-attribution proxy and the implementation across all
   three Gold paths, with B3 parity and the P11 replay as acceptance gates.
