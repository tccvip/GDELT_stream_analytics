# Project context — Phase 0.1 / 0.2

Status: architecture review; Candidate A is the user-selected preferred baseline, pending explicit approval. Research/review date: 2026-11-09.

Global News Event Stream Analytics with GDELT is a distributed data engineering platform for historical exploration and near-real-time monitoring of global news. Its central engineering question is how to detect emerging topics and changes in attention with low processing latency and correct recovery behavior.

The intended deliverable is an integrated, reproducible system: automated ingestion, distributed messaging and storage, batch and streaming processing, analytical serving, visualization, monitoring, and measured experiments. Scripts and notebooks may support investigation; they do not substitute for the platform.

Authoritative inputs are the user's project brief and subsequent hardware clarification. [Requirements](requirements.md) preserve the coursework constraints; [business problem](business_problem.md) defines useful outputs. Repository working rules remain in [AGENTS.md](../../AGENTS.md).

## Environment and evidence

- User-reported local machine: Ubuntu, approximately 6.6 GiB physical RAM and 7.6 GiB swap. These figures were not independently measured. Exact CPU and free disk remain unverified.
- Initial development and component tests must work locally, starting services incrementally. Local Spark and Docker Compose are allowed. Swap is not additional processing RAM.
- Final deployment must demonstrate distributed storage and compute on Kubernetes or cloud. Cloud credits, university resources, cluster access, and budget are unconfirmed; paid services are not assumed.
- At inspection, the repository contained a minimal README and the root working instructions. There was no application, dependency manifest, deployment configuration, or test suite to evaluate.
- This phase creates documentation only. Official files were downloaded into memory for investigation using temporary research scripts outside the repository; nothing was deployed.

Throughout these documents, **verified** means checked against cited primary documentation or explicitly reported sample observations; **estimate** means calculated under stated assumptions; **proposal** means an unapproved design; **hypothesis** requires an experiment. Documentation capabilities do not establish that a particular combination of versions works here.

## Review map

Start with [dataset analysis](../data/gdelt_dataset_analysis.md), then [candidates](../architecture/architecture_candidates.md), [comparison](../architecture/architecture_comparison.md), and [recommendation](../architecture/recommended_architecture.md). Supporting documents define [data contracts](../data/preliminary_data_model.md), [data flow](../architecture/data_flow.md), [responsibilities](../architecture/component_responsibilities.md), the [roadmap](../planning/development_roadmap.md), and [experiment plan](../planning/experiment_plan.md).

The review refinement adds [window computation and exact 15m-cell optimization design](../architecture/window_computation.md), a [planned storage compatibility prototype](../planning/storage_compatibility_prototype.md), and [proposed ADR-001](../architecture/adr/ADR-001-spark-hybrid-baseline.md). Candidate B remains conditional. The user's baseline preference does not authorize application implementation, prototype execution or infrastructure deployment. Initial discovery verification below is historical evidence for the original 12 documents, not a claim that the newly specified prototypes or experiments have run.

## Phase 0 verification record

Executed research commands: `python3 /tmp/gdelt_phase0_probe.py`, `python3 /tmp/gdelt_phase0_translation_probe.py`, and `python3 /tmp/gdelt_phase0_encoding_probe.py`. These temporary investigation utilities produced the file observations, including HTTP/encoding failures, in the dataset document. Its embedded reproduction command recovers core byte/schema/checksum diagnostics without depending on those temporary files. Official documentation was also inspected through web tools.

Documentation checks: `git status --short`, `git diff --check`, `wc -l docs/project/*.md docs/data/*.md docs/architecture/*.md docs/planning/*.md`, and `python3 /tmp/check_phase0_docs.py`. The final checker verifies exactly 12 required Markdown documents, relative links/anchors, balanced code fences, final newlines, trailing whitespace, and per-file `git diff --no-index --check /dev/null <document>` diagnostics. Its first ad-hoc version misclassified the expected no-index added-file exit status as an error; the corrected wrapper accepts that status only when there are no diagnostics.

Final structural checks pass. Mermaid syntax was manually reviewed but not rendered; external links were researched but not exhaustively revalidated by the structural checker. Application tests, compilation, deployment, distributed correctness, full-week profiling and performance experiments were not run because this phase has no application implementation. The pre-existing untracked `AGENTS.md` was preserved; no commit or push was performed.

## Architecture-refinement verification record

The refinement began with a clean `git status --short`. Executed `git diff --check`, `git diff --stat`, `git diff --numstat`, and `python3 /tmp/check_architecture_review_docs.py`; the updated temporary documentation checker passes the expected 15 Markdown documents, 89 relative links/anchors, balanced fences, newlines and whitespace, including added-file diff diagnostics. The three Mermaid diagrams were reviewed as text and not rendered. Official Iceberg, PostgreSQL and Spark documentation was rechecked for the refined coordination/compatibility claims. No application tests/build, compatibility prototype, deployment, benchmark or recovery run was performed. Proposed ADR-001 remains pending approval; no commit or push was performed.
