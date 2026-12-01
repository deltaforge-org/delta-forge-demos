# Subsurface and energy demos

Upstream energy formats read in place: seismic, well logs, reservoir models,
simulation decks, survey navigation, geotechnical data and geospatial rasters.
Twenty-five formats are supported, and every one has a demo of its own.

Almost every demo here is an **incremental load**, not a read. A landing
folder receives one delivery per day, `DISCOVER` registers it from the file's
own bytes rather than its extension, and a re-runnable loader appends only what
has not landed yet, keyed on the source file name. Each of those demos runs one
delivery twice and asserts the row count did not move, because that assertion is
the only thing that distinguishes an incremental load from a reload that happens
to look right the first time.

The exception is [las-version-data-room](las-version-data-room/), which is a
single delivery on purpose. Its subject is the three versions of one format
rather than the arrival of files over time, and adding a second tranche would
put two variables in a demo whose whole point is to leave the version as the
only one.

| Demo | Format | Data | What it shows |
| --- | --- | --- | --- |
| [dlis-wireline-petrophysics](dlis-wireline-petrophysics/) | DLIS RP66 V1, V2 | **real Volve** | Two deliveries, the second six channels wider, so the load widens the table. Depth in two different units across one drop; the -999.25 sentinel becomes a real NULL. Ends on net pay in the Hugin Formation. A third delivery re-issues one log in RP66 V2, made from the real file, and is accepted only once all 1637 frames match. |
| [lis-tape-archive-recovery](lis-tape-archive-recovery/) | LIS-79 | **real Volve** plus one written tape | Tape Image Format stripped, the curve list found in record type 64, a specification split across two physical records rejoined. The real tape has no null convention and carries a density correction of minus 57338, so the load applies physical validity rules. |
| [segd-field-record-qc](segd-field-record-qc/) | SEG-D rev 1, 2, 3 | written for the demo | A crew's daily field records, with two planted faults the QC finds: one record short six channels, one recorded at the wrong sample interval. Three days in all three revisions; the rev 3 records carry a storage unit label, 96-byte channel set descriptors, 24-bit samples and trace header extensions a reader must skip by count. |
| [segy-2d-survey-index](segy-2d-survey-index/) | SEG-Y | **real Volve** | A 2D survey delivered line by line into a CDP index. 12 MB per line, read as 240 bytes per trace. 186 traces carry no source coordinate and the loader nulls them once. |
| [ukooa-survey-navigation](ukooa-survey-navigation/) | UKOOA P1/90 | **real Volve** | Navigation delivered per line into a shot-point database. Found two reader bugs: C records dropped as comments, and right-justified degrees parsed from the left. |
| [las-version-data-room](las-version-data-room/) | LAS 1.2, 2.0, 3.0 | written for the demo | Six wells in a divestment data room, logged 1979 to 2024 across three versions of the standard. LAS 1.2 writes a well entry's label before the colon and its value after, so read as 2.0 the two oldest wells are both called `WELL`, silently. LAS 3.0 names its sections by topic, delimits with a comma or a tab, declares a text curve with `{S}`, and ships a core table in the same file at a different grain. |
| [las-well-log-library](las-well-log-library/) | LAS 2.0 | **real NLOG** | Seven Dutch wells logged 1958 to 1990, whose curve sets differ by thirty years of tool development. One table over the union; the well header rides on every row so the library groups by well and field with no join. |
| [eclipse-history-match-review](eclipse-history-match-review/) | ECLIPSE binary | written for the demo | Two history-match runs of simulator output. Long form in, pivoted to one row per cell per report step. Every array spans two records because 1152 cells beats the format's 1000-element limit. |
| [witsml-drilling-operations](witsml-drilling-operations/) | WITSML | written for the demo | Definitive surveys from one platform template, read through the XML engine under a curated profile so nobody writes an XPath. Ends on a real anti-collision scan: two wells within 3 m at 550 m TVD. |
| [prodml-production-allocation](prodml-production-allocation/) | PRODML | written for the demo | A year of monthly regulator returns per facility. Water volumes follow from the oil and the cut, so the 50 percent crossover the demo finds is real: May for the mature facility, December for another, never for the third. |
| [geojson-induced-seismicity](geojson-induced-seismicity/) | GeoJSON | USGS earthquake catalogue (public domain) | Induced seismicity near produced-water disposal in Oklahoma and the Permian. Three real monthly pulls, 34 then 47 then 64 events, three magnitude scales mixed, geometry kept whole so a coordinate array does not become a column per ordinate. |
| [shapefile-surface-footprint](shapefile-surface-footprint/) | Shapefile | BOEM leases and blocks (public domain) | Every active oil and gas lease on the US Outer Continental Shelf against the official block grid. 1870 lease polygons and 29,186 blocks, DBF names truncated to ten characters, NAD27 rather than WGS84, and ninety years of still-active leases. |
| [geotiff-raster-catalog](geotiff-raster-catalog/) | GeoTIFF | written for the demo | Six tiles catalogued from their tag directories without reading a pixel. Overview pyramids give three rows per file; finds a tile in the wrong UTM zone and one at half resolution. |
| [resqml-model-handover](resqml-model-handover/) | RESQML | written for the demo | Two .epc model versions audited for what they depend on. The reader records the HDF5 arrays an object names without following them, so a missing companion file is a row rather than a grid with no geometry. |
| [zmap-depth-surfaces](zmap-depth-surfaces/) | ZMAP+ | written for the demo | Two depth-conversion iterations and a base surface. Asserts the column-major node order and the 1e30 sentinel, then computes two billion cubic metres of gross rock volume. |
| [roff-geomodel-export-audit](roff-geomodel-export-audit/) | ROFF | written for the demo | The model RMS keeps, against the GRDECL it exports. Byte order read from the file's own byteswap test, K on the fastest axis, and code names carried beside the discrete codes. |
| [irap-rms-horizon-handover](irap-rms-horizon-handover/) | Irap | written for the demo | One horizon in both Irap containers, binary and classic ASCII, checked node for node. X fastest, the ASCII header in a different field order, a per-container undefined threshold, row zero at the south edge. Ends on gross rock volume. |
| [grdecl-static-model](grdecl-static-model/) | GRDECL | Norne field, `OPM/opm-data` (ODbL) + written | Two decks written in opposite styles. The real Norne model spends 5.7 MB on 453,376 values with no repeats and one wholly inactive layer; a coarse sector deck writes 36,000 values as 62 tokens, so a reader that skips the run-length expansion returns 62 cells and no error. |
| [eclipse-deck-change-control](eclipse-deck-change-control/) | ECLIPSE `.DATA` deck | written for the demo | Two revisions of a history-match deck archived under change control. INCLUDE followed, a nested one resolved beside the file that names it; `HYSTER  /` at column 1 read as a record; `WBHP` then a bare slash kept as a marker row; run-length groups kept compressed. Ends on what revision B changed. |
| [rmswell-blocked-well-handover](rmswell-blocked-well-handover/) | RMS well | written for the demo | Blocked wells from two RMS projects. Well names with spaces parsed from the right, a missing kelly bushing, and facies codes that mean different rocks in each project: counted by code, one well's net-to-gross falls from 72.7 to 27.3 percent. |
| [ags4-wind-farm-site-investigation](ags4-wind-farm-site-investigation/) | AGS4 | written for the demo | An offshore wind site investigation in two campaigns. Eight groups per file, read long form and pivoted per group; quoted commas and doubled inch marks; a borehole `0412` that stays text; SPT refusals as the AGS null. Ends on the bearing sand. |
| [bingrid-3d-survey-grid-audit](bingrid-3d-survey-grid-audit/) | IOGP P6/11 | written for the demo | Three copies of one bin grid, with the coordinate systems in opposite orders and one copy that does not type them. Resolved from the header, two positions per record read past a trailing extension field, 2.5 square kilometres agreed by all three. |
| [p2nav-raw-positioning-qc](p2nav-raw-positioning-qc/) | IOGP P2/11 | written for the demo | Raw positioning QC for two sail lines, long form with the specification's own field numbers. Additional Field Lists kept whole; a skipped shot found in the clock; six shots with a degraded network sent back for a reshoot. |
| [p111-4d-source-repeatability](p111-4d-source-repeatability/) | IOGP P1/11 and UKOOA P1/90 | written for the demo | A 1998 base survey in P1/90 and its 2026 monitor in P1/11, one DISCOVER, one table. Packed against decimal degrees; 35 of 40 shots repeat within 10 m and a crosscurrent pushes five off line. |
| [zgy-interpretation-volume-audit](zgy-interpretation-volume-audit/) | ZGY | written for the demo | An int16 and a float32 copy of one bricked cube. Coarsest level first, K fastest, constant and never-written bricks; storage zero reads 0.000122, and clipping moves the brightest trace to a different bin. |
| [sgz-compressed-cube-fidelity](sgz-compressed-cube-fidelity/) | SGZ and SEG-Y | written for the demo, decoded with `zfpy` | A SEG-Y cube and four ZFP copies at 16, 8 and 4 bits. 104.9, 56.8 and 32.8 dB against the original; two layouts at one rate identical to the bit. Found and fixed a defect in the ZFP encoder the fixtures use. |
| [vds-velocity-model-ingest](vds-velocity-model-ingest/) | VDS | written for the demo | A velocity model ingested to OSDU three times, uncompressed, RLE and Zip, all decoding identically. A constant salt chunk, no-value chunks outside the aperture, and one chunk never written, which reads as NULL like them and is found by the 256 traces that stop short at it. |
| [las-damaged-archive-rescue](las-damaged-archive-rescue/) | LAS 2.0 | written for the demo | An acquired log archive in Windows-1251, as a ZIP, a gzip and two damaged copies. `on_damage` skips or stops, a lost line of a wrapped file does not shift the curves after it, and `header_lines` gets the mud weights out of the remarks. |
| [dlis-job-inventory-audit](dlis-job-inventory-audit/) | DLIS | written with `dliswriter` | One file is several: passes, frames and metadata. The inventory, the sets, waveforms as arrays, every value of every frame, and a transfer that stopped two thirds of the way. |
| [lis-run-record-forensics](lis-run-record-forensics/) | LIS-79 | written for the demo | Everything on a tape that is not a curve: well site data, tool string, remarks, a second frame layout, and a copy from a drive that gave up. |
| [segy-trace-header-audit](segy-trace-header-audit/) | SEG-Y | written with segyio | Every field of every trace header, the EBCDIC reel header, statics and elevations scaled, dead channels proved zero, a recording delay, and a line cut inside a trace. |
| [witsml-realtime-log-curves](witsml-realtime-log-curves/) | WITSML 1.3.1.1, 1.4.1.1, 2.1 | written for the demo | The curves inside `logData`, where a 1.4.1.1 log lists its values in another order than it declares its curves. |
| [geotiff-seabed-slope-screening](geotiff-seabed-slope-screening/) | GeoTIFF | written with GDAL | Pixel values rather than tags: four compressions, two predictors and a BigTIFF as one seabed, with slopes worked out in SQL. |
| [vds-multichannel-attribute-qc](vds-multichannel-attribute-qc/) | VDS | written with OpenVDS | One file of three channels, amplitude, fold and a flag for each trace, checked against each other, and prestack gathers of four axes. |
| [shapefile-zipped-licence-delivery](shapefile-zipped-licence-delivery/) | Shapefile | written with GDAL | Two layers in one ZIP with a code page each, two licences withdrawn by the dBASE deletion mark, and holes told from parts. |
| [geojson-vessel-track-sequences](geojson-vessel-track-sequences/) | GeoJSON sequences | written with GDAL | Newline-delimited and RFC 8142 feeds as one table, and reports without a fix kept as rows. |
| [eclipse-vendor-output-crosscheck](eclipse-vendor-output-crosscheck/) | ECLIPSE output | written with resfo | One run as binary, as formatted text and as a little-endian file a step: 36,000 elements compared and none that differs. |
| [grdecl-fault-seal-screening](grdecl-fault-seal-screening/) | GRDECL | written with xtgeo | Corner points: a fault found in SQL, its throw, and what it has put against what. |
| [resqml-property-array-handover](resqml-property-array-handover/) | RESQML with HDF5 | written with resqpy | The numbers a package keeps beside itself: properties, an integer facies, corner points, and a NaN. |
| [eclipse-summary-well-surveillance](eclipse-summary-well-surveillance/) | ECLIPSE summary and RFT | written with resfo | Vectors named by a specification and numbered in the steps, four formation tests turned into fluid gradients, and a run that was still going. |
| [segy-seismic-unix-exchange](segy-seismic-unix-exchange/) | SEG-Y, Seismic Unix | written with segyio and ObsPy | One line in ten sample encodings and both byte orders of Seismic Unix: 12,000 samples in each of nine pairs and none that differs. |
| [vds-wavelet-tolerance-ladder](vds-wavelet-tolerance-ladder/) | VDS | written with OpenVDS | One cube under three wavelet tolerances, normalised and lossless, with what each took away. The tolerance is a target, not a bound. |
| [geotiff-compressed-map-archive](geotiff-compressed-map-archive/) | GeoTIFF | written with GDAL and tifffile | One map in ten lossless compressions, LERC with a bound, JPEG, three kinds of fax, and three sheets in a file. |
| [rms-project-export-audit](rms-project-export-audit/) | ROFF, RMS well, Irap | written with roffio and xtgeo | What undefined is worth: a mean porosity of 0.199, or of -39.8 where -999 is left in. Wells, parameters and two surfaces. |
| [data-exchange-selective-intake](data-exchange-selective-intake/) | LAS, DLIS, SGZ, Shapefile, GRDECL | written with lasio, dliswriter, seismic-zfp and pyshp | Taking of each file what is needed, and what is left out changes nothing of what is left. |
| [segp1-datum-audit](segp1-datum-audit/) | SEG-P1 | **real USGS** (public domain) | Both headers say NAD83. All 516 positions are 211 m off on it and within a metre on Clarke 1866. PROJ is the measure. |
| [ags3-archive-migration](ags3-archive-migration/) | AGS3 and AGS4 | written with python-ags4 | A 1998 delivery held against its reissue, letter for letter, and the two mistakes of whoever typed it. |
| [iogp-record-selection](iogp-record-selection/) | P1/11, P2/11, P6/11 | written for the demo | The records a question is about, and a bin grid whose header calls the map the grid. |
| [energistics-document-reshaping](energistics-document-reshaping/) | WITSML, PRODML, GeoJSON | written for the demo | Documents that are not shaped as the profiles expect, read by saying where the rows are. |
| [interrupted-transfer-recovery](interrupted-transfer-recovery/) | SEG-Y, SEG-D, GRDECL, P1/90, P2/11, P6/11, AGS4, WITSML, GeoJSON | written for the demo | Nine deliveries a broken line cut short, read as far as they are whole and held against the ones that were sent again. |
| [north-sea-field](north-sea-field/) | SEG-Y, LAS, ZMAP+, GRDECL, UKOOA P1/90 | written for the demo | The cross-format integration demo: five formats over one field, joined on real coordinates. |

## Where the data comes from

Some demos ship real third-party data and some ship data written for them.
[ATTRIBUTION.md](ATTRIBUTION.md) records which is which, under what licence,
and the exact original path of every real file.

The short version: the OSDU Forum's open test data covers SEG-Y, LAS, UKOOA
P1/90, SEG-P1, DLIS and LIS, and those demos use it. It publishes nothing in
the remaining formats, but other open corpora do cover several of them:

| Format | Source | Licence |
|---|---|---|
| RESQML | `bp/resqpy` example packages | MIT |
| GRDECL | Norne field model, `OPM/opm-data` | ODbL 1.0 + DbCL 1.0 |
| Shapefile | BOEM lease and block layers | US public domain |
| GeoJSON | USGS earthquake catalogue | US public domain |

SEG-D, ECLIPSE binary, ZMAP+, WITSML, PRODML and GeoTIFF still ship data
written by a generator committed beside them, as do the nine demos for the
formats that followed (the ECLIPSE deck, RMS well, AGS4, the three IOGP
formats, ZGY, SGZ and VDS), each with an independent `compute_proofs.py`. Each generator names the real
scenario it reproduces and the specification behaviour it exercises.
ATTRIBUTION.md records which open sources were examined for these and why the
ones that exist were or were not adopted, including the one that is blocked on
having no licence at all.

## Regenerating the written data

Demos whose data is written for them carry a `generate_data.py`. It is
deterministic, so regenerating produces byte identical files:

```text
python demos/subsurface/<demo>/generate_data.py
```

The full format list, with row shapes and options, is on the Subsurface page in
the GUI (`/subsurface`) and in `wiki/features/subsurface-formats.md`.
