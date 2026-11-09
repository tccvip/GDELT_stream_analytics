# Preliminary data model and contracts

Status: refined Candidate A contracts for review under [proposed ADR-001](../architecture/adr/ADR-001-spark-hybrid-baseline.md). These are logical contracts, not implemented schemas; Candidate A is preferred but not approved.

## Shared ingestion envelope

Each Kafka record represents one raw source row, never an entire ZIP: `envelope_version`, `dataset`, `feed` (English/translingual), `source_url`, `source_file_sha256`, `file_update_time_utc`, `row_number`, `raw_row_bytes` (binary or base64), `record_id`, `ingested_at_utc`, `run_id`. Kafka adds topic/partition/offset. Proposed transport identity is `SHA256(file_checksum || row_number)` using unambiguous field encoding. Keep business identity separate from transport identity. Retain invalid bytes for quarantine; do not silently decode with replacement characters.

Partition by event ID for Events/Mentions and document identity for GKG, with deterministic routing for malformed rows. Three dataset topics, with feed in the envelope, are sufficient initially; archive replay uses isolated topics and run namespaces. Size broker/client limits against measured maximum rows plus encoding overhead, not average row size. Producer retries do not deduplicate a new replay run automatically.

## Logical tables and grains

| Layer / table | Grain and proposed identity | Principal attributes |
| --- | --- | --- |
| Bronze source objects | Original compressed file, keyed by dataset/feed/date/name/checksum | Original bytes, source URL, checksum, byte length, discovery/download times |
| Control ingestion ledger | Dataset/feed/source URL/content checksum | Expected size/MD5 when available, SHA-256, state, attempts, error, row count, published progress |
| Silver events | One canonical `GLOBALEVENTID`; feed retained as provenance | Reported day, first-observed timestamp, actors, CAMEO codes, action country/coordinates, quality flags |
| Silver mentions | One source mention occurrence, using a fingerprint of typed fields | Event ID, first-event-observed timestamp, mention update timestamp, source/document, sentence/offsets, confidence, tone |
| Silver documents | One `GKGRECORDID`; business article key is collection + exact document identifier | Observation timestamp, source, distinct theme/person/org arrays, locations, tone, translation metadata |
| Silver event_document | Distinct `(event_id, document_key)` for event-article attention | First/last observation, mention occurrences and quality, optional GKG match |
| Silver document_dimension | Distinct `(document_key, observation_time, dimension_type, dimension_value)` | Theme/person/org membership, raw and normalized labels |
| Silver quarantine | Source checksum + row number + validation rule | Original byte reference, reason, parser version, resolution status |
| Control canonical operations | Stable query-epoch/batch or batch-run/manifest operation ID | Intent, old/new dirty keys, per-table commit receipts, input snapshot vector, unresolved-commit status |
| Gold window metrics | `(metric, dimensions, time_basis, window_start, window_end, publication_id)` | Absolute value, source population, input cutoff, completeness, writer, generation |
| Gold baselines | `(dimension, width, UTC comparison slot, baseline_version)` | Training interval, support, mean/stddev share, denominator policy, cutoff |
| Gold topic bursts | `(topic/entity, width, window_end, baseline_version, publication_id)` | Counts/share, expectation, excess, lift, score, support, eligibility |
| Control window ownership | `(metric_id,metric_version,identity_policy_version,population,time_basis,width,window_end)` | Owner, lease, authority epoch, input/completeness revisions, accepted and serving heads |
| Control publications | One candidate/accepted complete metric/window generation | Expected row count/hash, input snapshot vector/offsets, baseline, epoch/revisions, state, activation sequence |
| Future Gold 15m cells | Bucket + population/policy + metric/dimension, with coherent cell manifest | Additive counts/sums or exact document/pair memberships; proposed optimization only |

Events/Mentions field semantics follow the [Event codebook](https://data.gdeltproject.org/documentation/GDELT-Event_Codebook-V2.0.pdf); GKG naming follows the [GKG 2.1 codebook](https://data.gdeltproject.org/documentation/GDELT-Global_Knowledge_Graph_Codebook-V2.1.pdf). Proposed derived identities and tables above are our design.

## Identity, deduplication and joins

Store event IDs as 64-bit integers or lossless strings; CAMEO codes and GKG IDs as strings. Proposed canonical event identity is `GLOBALEVENTID`, matching the upstream globally unique record concept, subject to a cross-feed audit. Preserve every raw source/feed reference. Equal IDs with equal typed content collapse to one fact; equal IDs with conflicting content become a disputed identity, retaining all variants and excluding that identity from strict analytical counts until a versioned resolution. A later discovered conflict retracts prior contributions through dirty-window repair. Different IDs are different GDELT records even if they appear to describe one real incident; no semantic incident deduplication is claimed.

Mentions have no assumed universal single-column primary key. Initially fingerprint all typed source fields to remove exact repeated occurrences; preserve provenance separately. Also materialize distinct event-document pairs so repeated mentions do not inflate article attention. Define whether a later observation of the same URL represents an article revision before extending deduplication across dates.

The article-count policy is distinct exact `document_key=(collection,document_identifier)` within a window, **without feed in that key**. Retain GKG record counts separately. Equal GKG IDs/content collapse with provenance; conflicting content for the same record ID follows the disputed-record rule. Distinct GKG record IDs for the same document remain observation records, not additional articles. Union theme/entity memberships over that document's eligible observations **inside the window**, including both selected feeds; do not import labels observed only outside it. Repeated enhanced offsets contribute one membership. N counts all distinct eligible documents, including documents with no themes. A document observed in multiple windows may appear once in each; do not globally assign all its attention to its earliest observation.

Exact same typed Mentions occurrences across feeds collapse under the occurrence fingerprint; variants with different offsets/metadata can remain occurrences, while attention still deduplicates `(event_id,document_key)` within the filtered window. Event references to disputed identities are excluded from strict event-attention metrics with exclusion counts; unmatched non-disputed IDs can remain unenriched attention facts. Missing GKG matches do not erase Mentions.

Feed-specific provenance is always retained and the population version records whether one or both feeds are selected. Exact URLs are compared conservatively; alternate URLs, translated copies and syndicated articles are not automatically the same document. A changed URL can therefore overstate unique stories. Reused URLs/content revisions cannot be fully distinguished from GDELT metadata alone: the baseline policy counts one exact identifier within a window and discloses this limitation. Cross-feed overlap, entity label variation and collision/conflict rates must be profiled; changing identity policy requires reviewed versioning/replay, not silent merging.

Events → Mentions joins by event ID. Mentions → GKG joins by compatible collection + exact document identifier, then optionally a separately versioned URL-normalization map. Keep original identifiers; aggressive query-string removal can merge unrelated articles. These are many-to-many relationships. Aggregate at the intended grain before joining; do not count expanded theme × entity × location Cartesian products as events or articles. Unmatched references remain valid facts and are reconciled later. Mandatory GKG trends need no streaming three-table join.

The global `event_document` bridge supports lookup and first/last coverage; its first/last timestamps alone cannot reconstruct attention in every intervening window. Compute windowed event-document attention from Mentions observations filtered to that window, then deduplicate pairs. Do not infer continuous attention between first and last mention.

## Timestamp contract

| Dataset / field | Meaning retained | Initial monitoring time basis |
| --- | --- | --- |
| Events `SQLDATE` / codebook Day | Reported occurrence date with day precision; it can predate discovery by years | Separate daily occurrence-date exploration only; never invent sub-day time |
| Events `DATEADDED` | First GDELT observation/update timestamp for the coded event record | `event_first_observed_at`; new-event 15m/1h/24h counts |
| Mentions `EventTimeDate` | First observation of the referenced event, not time of this mention | Event vintage/enrichment; not the current attention clock |
| Mentions `MentionTimeDate` | Timestamp of this upstream mention update | `mention_observed_at`; attention windows over occurrences then distinct pairs |
| GKG `DATE` | Codebook describes document publication time but also common file-level timing; retain the actual upstream value | `document_observation_proxy_at`; themes/entity attention, explicitly not independently verified publisher time |
| Any source filename timestamp | Update slot identified by the source archive | Completeness/provenance and delay audit; not a replacement for an invalid timed field |
| Local arrival / Gold / serving times | Retrieval, Kafka acknowledgement, analytical commit and query activation | Processing/freshness measurements only, not analytical event-time substitution |

The [Event/Mentions codebook](https://data.gdeltproject.org/documentation/GDELT-Event_Codebook-V2.0.pdf) and [GKG codebook](https://data.gdeltproject.org/documentation/GDELT-Global_Knowledge_Graph_Codebook-V2.1.pdf) support upstream meanings; the monitoring column names and metric choices are proposed project semantics. "Event-time processing" here means grouping by the chosen record observation clock, not asserting physical occurrence time. Preserve UTC precision and original values; retain a separately verified publisher timestamp only if a future data source supplies one.

Unknown/invalid timestamps are quarantined or explicitly excluded from timed metrics; never silently substitute ingestion time or advance a clock from the maximum future-dated record. File-slot/field disagreements are surfaced as quality anomalies with a reviewed parser rule. Window ends follow the [explicit observation/replay clock](../architecture/window_computation.md), while retrieval/publication times allow latency to be measured independently.

## Late data, gaps and validation

Persist all valid late observations in canonical Silver, regardless of hot-window eligibility. Dirty-key enumeration includes each changed fact's old/new times and dimensions; historical correction, conflict resolution and source completeness changes use the same mechanism. The proposed hot horizon is two hours of **window-end age**, not record age. Beyond-hot keys remain queued until repair and dependent baselines/scores are versioned; previously published results retain their as-of cutoff and pending-correction status.

Track expected dataset/feed/quarter-hour intervals independently of row counts. A slot is source-complete only after every required file is verified/published and its acknowledged offset barriers have been consumed, or after equivalent bounded-input validation. A verified zero-row file is empty; 404, download failure, missing feed or unconsumed offsets are unknown/incomplete. Quarantined/disputed exclusions are a separate quality status. Partial exploratory results may be served with coverage metadata, but strict complete-window burst rankings exclude incomplete/degraded intervals; baseline support excludes them rather than adding zeroes.

Represent `source_complete`, `quality_complete`, expected/observed slots per feed, excluded/conflicting rows, input cutoff and pending dirty revision alongside every publication. Later recovered files trigger recomputation rather than appending another total to a visible result. Completeness is determined for the metric's required datasets, not by a global pipeline heartbeat.

Initial checks: expected field count, strict decoding, identifier/timestamp validity, coordinate range, known numeric domains, and nonempty required keys. Preserve optional missing values as null and count them. Keep unknown theme codes as values; taxonomy growth is not automatically a malformed record.

Action location, actor affiliation and document-mentioned countries must have different column names. Retain original geographic code system and a versioned crosswalk to the dashboard's ISO codes; do not equate actor three-character codes with two-character geographic codes. Retain unmatched codes as unknown. Country concentration proposes `HHI=sum(country_share^2)` over valid action countries, alongside valid/unknown denominators. A document containing multiple countries contributes once to each country's document-presence measure, which is explicitly non-additive across countries.

## Storage and publication

Candidate A uses Parquet-backed Iceberg for Silver and Gold, partitioned initially by observation day; baseline tables also include width/slot. Candidate B uses immutable Parquet generations and explicit committed manifests. Do not partition by high-cardinality entities or by every 15-minute window. File-size targets such as 128–256 MiB are tuning hypotheses; sparse partitions need not reach them.

Publish complete metric/window generations of absolute values, including zero/empty-window metadata, not additive retries. A publication chooses one authority for that whole window, so removing a dimension in a corrected generation cannot leave a stale row visible. Only the canonical commit owner may accept a staged candidate after epoch/revision checks; Gold object existence is insufficient. The serving reader selects the highest authorized activation sequence, then one publication's rows. It must not take the maximum count, mix generations, or sum every stored version. The [commit protocol](../architecture/data_flow.md#commit-and-publication-protocol) defines retry and incomplete/stale-generation rejection.

Future 15m-cell scalar counts are additive only where identities cannot occur in multiple cells under the same metric. Rolling document and event-document distinct counts require exact membership union across 1/4/96 coherent cells, including denominator membership. See the [optimization contract](../architecture/window_computation.md#optimization-stages-after-the-initial-baseline); no scalar-sum shortcut is approved.

Version envelopes, parsers, taxonomy/country maps, metric definitions and baseline rules. Preserve additive compatibility where possible; incompatible changes create a new generation with replay and explicit review. See [data flow](../architecture/data_flow.md) for recovery and authority transitions.
