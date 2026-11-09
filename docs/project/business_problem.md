# Business problem and analytical meaning

Status: proposed analytical definitions for review, not validated detection quality.

News analysts, media intelligence teams, geopolitical researchers, and monitoring organizations need to distinguish a real increase in news attention from normal fluctuations in publishing volume. The primary question is: **Which topics increased most strongly in the latest window relative to historical behavior?**

The platform should return a ranked list containing topic/entity, window boundaries, current article count, share of coverage, expected count, absolute excess, relative lift, baseline support, score, source diversity, representative source identifiers, and data-completeness status. Users must be able to inspect the supporting country, category, time, and outlet distributions.

## Definitions proposed for the initial system

- A topic is a GKG theme code; an entity is a person or organization label extracted upstream. Identifying entirely new semantic topics using embeddings or clustering is a stretch goal.
- Event activity counts unique GDELT event identifiers first observed in a window. It does not count independently verified real-world incidents.
- Topic/entity attention counts distinct source documents containing each label, once per document per window. Mention attention counts distinct event-document pairs; these are different measures and must be named separately.
- Country activity uses action location; actor affiliation and all countries mentioned in a document are separate dimensions. Geographic concentration initially reports country share and a concentration index, with a map for valid coordinates.
- Rolling views cover `[T-W, T)` for W = 15 minutes, 1 hour, or 24 hours, advancing every 15 minutes in UTC. A one-hour tumbling bucket alone does not satisfy the rolling-view requirement.
- News-observation timestamps drive low-latency monitoring; reported occurrence date supports historical event-date exploration. Preserve both. Do not infer sub-day occurrence times from a day field.

These are design choices motivated by the [dataset findings](../data/gdelt_dataset_analysis.md), and require review.

## Baseline and burst proposal

For a dimension d and a complete window ending T, let `x` be its distinct-document count and `N` the count of all eligible distinct documents in that window. Let `p=x/N`. Over the previous 28 calendar days, calculate the same-width window ending at the same UTC clock time on each day, excluding the current day and any incomplete source windows. Include genuine zero-count topic windows; missing files are not zero observations.

From these prior coverage shares calculate mean `mu`, sample standard deviation `s`, and support `n`. Report:

- Expected count: `N * mu`; excess: `x - N * mu`.
- Relative lift: `(p + epsilon) / (mu + epsilon) - 1`.
- Ranking score: `(p - mu) / max(s, sigma_floor)`.

Initial experimental settings: `epsilon=0.0001`, `sigma_floor=0.0001`, `x>=10`, excess `>=5`, and at least seven complete baseline observations. These are tunable hypotheses, not calibrated thresholds or statistical significance guarantees. With `N=0`, return unavailable, not a burst. Newly appearing topics lacking baseline support go to a separate new-topic list. Sort by score, then excess, then stable topic identifier; retain lift so analysts can compare interpretations of “strongest.”

A synthetic illustration: if current coverage is 50/1,000 articles and baseline mean share is 0.01 with standard deviation 0.005, expected count is 10, excess is 40, and score is 8. This is arithmetic, not an observed GDELT result.

Pin the baseline version, eligible source population, normalization rules, and input cutoff for every score. A live query must use a complete baseline snapshot whose training cutoff precedes its window start. Replaying history must reproduce the baseline available at that simulated time; using later data would introduce leakage.

## Interpretation and evaluation

Higher attention is not proof of increased event severity. Translation, syndication, outlet coverage changes, entity ambiguity, geocoding, and extraction errors can create apparent bursts. Source-normalized shares reduce one source of bias but do not remove these effects. Display counts and completeness alongside rankings; do not claim causal or predictive validity.

Evaluate usefulness with a small, documented set of known news periods and analyst inspection of ranked themes and supporting documents. Evaluate numerical correctness separately against a bounded batch reference. Candidate quality measures are top-k agreement, ranking stability under replay, alert frequency, and sensitivity to thresholds, source outages, and syndicated coverage. No labeled ground truth or detection accuracy has yet been established.
