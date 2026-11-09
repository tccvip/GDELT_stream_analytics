# Preliminary data model and contracts

Status: proposal for architecture review. These are logical contracts, not implemented schemas.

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
| Gold window metrics | `(metric, dimensions, time_basis, window_start, window_end, publication_id)` | Absolute value, source population, input cutoff, completeness, writer, generation |
| Gold baselines | `(dimension, width, UTC comparison slot, baseline_version)` | Training interval, support, mean/stddev share, denominator policy, cutoff |
| Gold topic bursts | `(topic/entity, width, window_end, baseline_version, publication_id)` | Counts/share, expectation, excess, lift, score, support, eligibility |
| Control publications | One complete metric/window generation | Expected row count/hash, source offsets/snapshots, authority, status, published time |

Events/Mentions field semantics follow the [Event codebook](https://data.gdeltproject.org/documentation/GDELT-Event_Codebook-V2.0.pdf); GKG naming follows the [GKG 2.1 codebook](https://data.gdeltproject.org/documentation/GDELT-Global_Knowledge_Graph_Codebook-V2.1.pdf). Proposed derived identities and tables above are our design.

## Identity, deduplication and joins

Store event IDs as 64-bit integers or lossless strings; CAMEO codes and GKG IDs as strings. Verify event-ID behavior across feeds before assuming they can be consolidated without conflicts. Same ID/different content goes to conflict handling, never last-write-wins without a documented rule.

Mentions have no assumed universal single-column primary key. Initially fingerprint all typed source fields to remove exact repeated occurrences; preserve provenance separately. Also materialize distinct event-document pairs so repeated mentions do not inflate article attention. Define whether a later observation of the same URL represents an article revision before extending deduplication across dates.

The first article-count policy is distinct exact `(collection, document_identifier)` within a window; retain GKG record counts separately. Union repeated labels in a document, including repeated enhanced offsets. A changed URL can still be the same syndicated story; semantic syndication deduplication is outside the first implementation.

Events → Mentions joins by event ID. Mentions → GKG joins by compatible collection + exact document identifier, then optionally a separately versioned URL-normalization map. Keep original identifiers; aggressive query-string removal can merge unrelated articles. These are many-to-many relationships. Aggregate at the intended grain before joining; do not count expanded theme × entity × location Cartesian products as events or articles. Unmatched references remain valid facts and are reconciled later. Mandatory GKG trends need no streaming three-table join.

The global `event_document` bridge supports lookup and first/last coverage; its first/last timestamps alone cannot reconstruct attention in every intervening window. Compute windowed event-document attention from Mentions observations filtered to that window, then deduplicate pairs. Do not infer continuous attention between first and last mention.

## Time, validation and geographic rules

Persist reported event date, upstream update/observation timestamp, local arrival time and processing/publication time separately in UTC. Use first observation for new-event windows, mention observation for event-attention windows, and GKG DATE for topic windows, with its upstream timestamp limitations exposed. Unknown timestamps are quarantined or explicitly excluded from timed metrics; never silently replace them with ingestion time.

Initial checks: expected field count, strict decoding, identifier/timestamp validity, coordinate range, known numeric domains, and nonempty required keys. Preserve optional missing values as null and count them. Keep unknown theme codes as values; taxonomy growth is not automatically a malformed record.

Action location, actor affiliation and document-mentioned countries must have different column names. Retain original geographic code system and a versioned crosswalk to the dashboard's ISO codes; do not equate actor three-character codes with two-character geographic codes. Retain unmatched codes as unknown. Country concentration proposes `HHI=sum(country_share^2)` over valid action countries, alongside valid/unknown denominators. A document containing multiple countries contributes once to each country's document-presence measure, which is explicitly non-additive across countries.

## Storage and publication

Candidate A uses Parquet-backed Iceberg for Silver and Gold, partitioned initially by observation day; baseline tables also include width/slot. Candidate B uses immutable Parquet generations and explicit committed manifests. Do not partition by high-cardinality entities or by every 15-minute window. File-size targets such as 128–256 MiB are tuning hypotheses; sparse partitions need not reach them.

Publish complete metric/window generations of absolute values, including zero/empty-window metadata, not additive retries. A publication chooses one authority for that whole window, so removing a dimension in a corrected generation cannot leave a stale row visible. A batch repair supersedes the provisional stream generation only after validation. The serving reader selects one complete generation and then its rows. It must not take the maximum count, mix generations, or sum every stored version.

Version envelopes, parsers, taxonomy/country maps, metric definitions and baseline rules. Preserve additive compatibility where possible; incompatible changes create a new generation with replay and explicit review. See [data flow](../architecture/data_flow.md) for recovery and authority transitions.
