# DeltaForge Demos

**326 ASSERT-validated demos. 15,100+ machine-checked assertions. 25 subsurface and energy formats, beside Delta Lake, Iceberg, healthcare, EDI, graph and geospatial. Every result reproducible from seed data.**

This repository is the public proof that DeltaForge does what it says.

## Why this exists

Every evaluator asks the same question: *does it really work?* This repo is the answer. Each demo is a self-contained scenario that:

1. Builds tables, registers external sources, and loads realistic seed data.
2. Runs analytical queries that pin down behaviour with inline `ASSERT` annotations.
3. Validates the engine against pre-calculated expected values, refusing to pass on any drift.
4. Tears itself down cleanly so the next run starts from a fresh state.

If a demo passes on your install, the engine implements that capability correctly. If it fails, the failure is concrete: a specific query, an expected value, and the actual value the engine produced.

## Trust signals

**Mathematical, not anecdotal.** The 15,100+ assertions are not "looks about right" checks. They cover exact row counts, column-by-column expected values, statistical aggregates, time-travel snapshots, and cross-format equivalence comparisons.

**Independently verified.** Every assertion value was computed outside the engine before being written into the SQL, so the test never grades the engine using output from the same engine. Verification methods vary by demo: 35 of the 51 subsurface demos ship a `compute_proofs.py` that computes the expected values without the engine, with the format's own open reader where there is one (segyio, ObsPy, lasio, dlisio, resfo, xtgeo, OpenVDS, GDAL, PROJ and others); a handful of the most intricate EDI scenarios ship committed Python proof scripts under `demo-proofs/` that re-parse the raw X12 / EDIFACT payloads end to end; other demos were verified by hand calculation against the seed data, by cross-checking against reference implementations of the source format, or by running an alternative tool over the same input. In every case the expected value is traceable back to the raw source, not to a previous run of the system under test.

**Deterministic.** Demos are reproducible across platforms and runs. Seed data is fixed. Random-looking values are seeded. Time-travel demos pin to absolute version IDs and timestamps so snapshot queries return identical results every time.

**Production-shape data.** No toy "hello world" tables. The demos use realistic payloads: SEG-Y lines, DLIS wireline runs and navigation from the Volve field, Dutch well logs from 1958 to 1990, the Norne reservoir model, FHIR R4 patient bundles, HL7 v2 lab results, X12 837 claims, EDIFACT customs messages, TRADACOMS retail orders, EANCOM ORDERS/DESADV/INVOIC chains, NYT RSS, arXiv Atom feeds, GPS hexes, NetScience co-authorship graphs, multi-sheet Excel workbooks, multi-vendor XML clinical resources.

**Regression-locked.** The same `queries.sql` files that read as documentation are consumed by the automated test harness. If the engine ever drifts from documented behaviour, a build breaks before any release ships.

## Coverage

| Category | Demos | What it proves |
|---|---:|---|
| Delta Lake | 113 | CRUD, MERGE patterns (SCD2, dedup, idempotent upsert, composite keys, multi-source, soft delete), time travel, partitioning, schema evolution and column mapping, deletion vectors, OPTIMIZE / VACUUM / RESTORE, Z-order, bloom filters, change data feed, computed columns, constraints, GDPR erasure, audit trail versioning |
| [Subsurface and energy](#subsurface-and-energy-data) | 51 | Seismic, well logs, reservoir models, simulation decks and output, survey navigation, geotechnical data, drilling and production documents, shapefiles and rasters, read in place in 25 formats and loaded incrementally into Delta |
| Iceberg | 51 | Format V1, V2, and V3. UniForm interop with Delta, position deletes, equality deletes, Puffin deletion vectors, partition transforms, hidden partitions, copy-on-write and merge-on-read, time travel, large manifest handling |
| EDI | 19 | HIPAA 837 / 835 / 270 / 271 / 276 / 277, X12 850 and 856, EDIFACT (customs, invoice reconciliation, international trade), TRADACOMS (UK retail, utility billing, deep JSON access), EANCOM ORDERS / DESADV / INVOIC |
| Graph analytics | 17 | Cypher pattern matching, variable-length paths, weighted shortest paths, PageRank, community detection, GPU-accelerated graph workloads, real-world networks (Karate Club, EU email, NetScience, polbooks, LDBC SNB) |
| DISCOVER onboarding | 11 | Files registered as tables from their own bytes: Avro, CSV, Excel, JSON, ORC, Parquet, XML, EDI X12, FHIR bulk export, HL7 v2 |
| REST APIs | 11 | Live ingestion from arXiv (Atom XML), Frankfurter FX, GitHub topic search, NASA APOD, Open-Meteo, PokeAPI, public-holiday calendars, Rust release feed, JSONPlaceholder, httpbin auth flows, a brewery catalog registered by DISCOVER |
| FHIR | 6 | R4 patient demographics, clinical observations, medication prescriptions, clinical records, multi-vendor XML resources, hospital bundle ingest |
| ORC | 6 | Banking transactions, clinical trials, energy meters, insurance claims, server logs, warehouse inventory |
| JSON | 5 | Country factbook, customer records, music catalog, subtree capture, typed billing events |
| Geospatial | 5 | H3 hexagonal indexing, GIS emergency response, maritime shipping lanes, point-in-polygon, GPS fleet tracking |
| XML | 5 | Schema evolution, e-commerce order lines, multi-vendor FHIR, NYT RSS, subtree capture |
| CSV | 5 | Northwind, sales quickstart, veterinary clinic, options testbench, concurrent call-record ingestion |
| HL7 v2 | 4 | ADT patient admin, lab orders / results, clinical workflows, typed chemistry panels |
| Pseudonymisation | 4 | Banking KYC quickstart, apply, lifecycle, healthcare PII handling |
| Avro | 3 | E-commerce orders, insurance claims, IoT sensors (logical types, schema evolution, compression) |
| Excel | 3 | Sales analytics, multi-sheet reporting, options testbench |
| Protobuf | 3 | Address book, freight shipping manifests, sensor networks |
| Parquet | 2 | Flight delays, supply-chain analytics |
| AI | 1 | A language model called from SQL over support tickets |
| Charts | 1 | Server-rendered chart pipeline |

326 demos in total. 18 beginner, 177 intermediate, 131 advanced.

## Subsurface and energy data

51 demos with 3,941 assertions cover the file formats of exploration, drilling, reservoir modelling and site investigation. The files are read where they are: `DISCOVER` recognises a format by its bytes, and a table over a folder of them answers SQL without a conversion step. Most of the demos are incremental loads, with one delivery per day appended to Delta and one delivery run twice to show that nothing is counted twice.

| Domain | Formats | Demos |
|---|---|---|
| Seismic | SEG-Y, Seismic Unix, SEG-D | [segy-2d-survey-index](demos/subsurface/segy-2d-survey-index/), [segy-trace-header-audit](demos/subsurface/segy-trace-header-audit/), [segy-seismic-unix-exchange](demos/subsurface/segy-seismic-unix-exchange/), [segd-field-record-qc](demos/subsurface/segd-field-record-qc/) |
| Seismic volumes | ZGY, SGZ, VDS | [zgy-interpretation-volume-audit](demos/subsurface/zgy-interpretation-volume-audit/), [sgz-compressed-cube-fidelity](demos/subsurface/sgz-compressed-cube-fidelity/), [vds-velocity-model-ingest](demos/subsurface/vds-velocity-model-ingest/), [vds-multichannel-attribute-qc](demos/subsurface/vds-multichannel-attribute-qc/), [vds-wavelet-tolerance-ladder](demos/subsurface/vds-wavelet-tolerance-ladder/) |
| Well logs | LAS 1.2, 2.0 and 3.0, DLIS, LIS | [las-well-log-library](demos/subsurface/las-well-log-library/), [las-version-data-room](demos/subsurface/las-version-data-room/), [las-damaged-archive-rescue](demos/subsurface/las-damaged-archive-rescue/), [dlis-wireline-petrophysics](demos/subsurface/dlis-wireline-petrophysics/), [dlis-job-inventory-audit](demos/subsurface/dlis-job-inventory-audit/), [lis-tape-archive-recovery](demos/subsurface/lis-tape-archive-recovery/), [lis-run-record-forensics](demos/subsurface/lis-run-record-forensics/) |
| Reservoir models | RESQML, GRDECL, ROFF, RMS well | [resqml-model-handover](demos/subsurface/resqml-model-handover/), [resqml-property-array-handover](demos/subsurface/resqml-property-array-handover/), [grdecl-static-model](demos/subsurface/grdecl-static-model/), [grdecl-fault-seal-screening](demos/subsurface/grdecl-fault-seal-screening/), [roff-geomodel-export-audit](demos/subsurface/roff-geomodel-export-audit/), [rmswell-blocked-well-handover](demos/subsurface/rmswell-blocked-well-handover/), [rms-project-export-audit](demos/subsurface/rms-project-export-audit/) |
| Surfaces | Irap, ZMAP+ | [irap-rms-horizon-handover](demos/subsurface/irap-rms-horizon-handover/), [zmap-depth-surfaces](demos/subsurface/zmap-depth-surfaces/) |
| Reservoir simulation | ECLIPSE decks and output | [eclipse-deck-change-control](demos/subsurface/eclipse-deck-change-control/), [eclipse-history-match-review](demos/subsurface/eclipse-history-match-review/), [eclipse-vendor-output-crosscheck](demos/subsurface/eclipse-vendor-output-crosscheck/), [eclipse-summary-well-surveillance](demos/subsurface/eclipse-summary-well-surveillance/) |
| Survey navigation | P1/90, P1/11, P2/11, P6/11, SEG-P1 | [ukooa-survey-navigation](demos/subsurface/ukooa-survey-navigation/), [p111-4d-source-repeatability](demos/subsurface/p111-4d-source-repeatability/), [p2nav-raw-positioning-qc](demos/subsurface/p2nav-raw-positioning-qc/), [bingrid-3d-survey-grid-audit](demos/subsurface/bingrid-3d-survey-grid-audit/), [iogp-record-selection](demos/subsurface/iogp-record-selection/), [segp1-datum-audit](demos/subsurface/segp1-datum-audit/) |
| Site investigation | AGS3, AGS4 | [ags4-wind-farm-site-investigation](demos/subsurface/ags4-wind-farm-site-investigation/), [ags3-archive-migration](demos/subsurface/ags3-archive-migration/) |
| Drilling and production | WITSML, PRODML | [witsml-drilling-operations](demos/subsurface/witsml-drilling-operations/), [witsml-realtime-log-curves](demos/subsurface/witsml-realtime-log-curves/), [prodml-production-allocation](demos/subsurface/prodml-production-allocation/), [energistics-document-reshaping](demos/subsurface/energistics-document-reshaping/) |
| Geospatial | Shapefile, GeoJSON, GeoTIFF | [shapefile-surface-footprint](demos/subsurface/shapefile-surface-footprint/), [shapefile-zipped-licence-delivery](demos/subsurface/shapefile-zipped-licence-delivery/), [geojson-induced-seismicity](demos/subsurface/geojson-induced-seismicity/), [geojson-vessel-track-sequences](demos/subsurface/geojson-vessel-track-sequences/), [geotiff-raster-catalog](demos/subsurface/geotiff-raster-catalog/), [geotiff-seabed-slope-screening](demos/subsurface/geotiff-seabed-slope-screening/), [geotiff-compressed-map-archive](demos/subsurface/geotiff-compressed-map-archive/) |
| Across formats | several in one demo | [north-sea-field](demos/subsurface/north-sea-field/), [data-exchange-selective-intake](demos/subsurface/data-exchange-selective-intake/), [interrupted-transfer-recovery](demos/subsurface/interrupted-transfer-recovery/) |

Where open data that may be redistributed was found, the demos ship it: Volve field data and Dutch NLOG well logs from the OSDU Forum's open test data, the Norne model, BOEM leases and blocks, USGS earthquakes and navigation. Where none does, a generator beside the demo writes the files, and the demo names the scenario it reproduces. [What each demo shows](demos/subsurface/README.md) and [where every file comes from, under which licence](demos/subsurface/ATTRIBUTION.md) are listed there.

Damaged data is part of it. Files that are cut short, records with parts missing and headers that contradict the data are assertions too: what is read, what is refused, and what the error says.

## Run any demo

```bash
delta-forge-cli demo-test <node> <zone> demos/edi/edi-hipaa-claims-financial
delta-forge-cli demo-test <node> <zone> demos/subsurface/north-sea-field
```

Each `ASSERT` is checked. The runner reports pass / fail per query and a final summary. No fixtures or scaffolding required beyond a running engine.

## Anatomy of a demo

```
demos/<category>/<demo-name>/
├── setup.sql        Tables, seed data, external source registration
├── queries.sql      Analytical queries with inline ASSERT annotations
├── cleanup.sql      Object teardown
├── demo.toml        Metadata, tags, difficulty, target objects
├── data/            The files the demo reads, where it reads files
├── compute_proofs.py  The expected values without the engine, where it ships them
└── README.md        What the demo proves, in business terms, where there is one
```

The annotation format is documented in `QUERY_ANNOTATIONS.md`. Supported annotations include exact row counts, range bounds, pipe-delimited value matrices, ordering constraints, set membership, and tolerance windows for floating-point comparisons.

## manifest.json

A single machine-readable index of all 326 demos with categories, tags, difficulty, estimated runtime, data size, and target objects. The CLI test runner, the evaluation tooling, and the GUI all consume this manifest to discover and execute demos.

## Adding a demo

1. Create a folder under the appropriate category.
2. Write `setup.sql`, `queries.sql` (with `ASSERT` annotations), and `cleanup.sql`.
3. Add `demo.toml` with metadata.
4. If your assertions involve non-trivial aggregation, add a Python proof (`compute_proofs.py` in the folder, or a script under `demo-proofs/`) that re-derives the expected values from the raw source data.
5. Regenerate `manifest.json`.

Bar for inclusion: the demo must run end-to-end clean on a fresh engine, every assertion must hold deterministically, and the demo's `README.md` must explain what business capability it proves.
