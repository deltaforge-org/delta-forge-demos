-- ============================================================================
-- Simulation Deck Change Control: ECLIPSE .DATA Revisions - Verification
-- ============================================================================
-- Two revisions of one history-match deck, each stitched together from four
-- or five files by INCLUDE:
--
--   2026-03-02  rev A   B-1H, B-2H producing, C-1H injecting, twelve months
--   2026-03-09  rev B   adds B-3H from its own file, cuts B-2H from 2000 to
--                       1500 sm3/d, raises injection, forecasts two years
--
-- A deck is read in long form, one row per item, and nearly everything that
-- goes wrong in reading one goes wrong silently. Five properties decide
-- whether a reader gets it right, and all five are asserted here:
--
--   1. A keyword with no data is still a fact. OIL, WATER, GAS and DISGAS
--      declare the phases; `WBHP` then a bare `/` asks for a vector for every
--      well. Drop them and the deck no longer says what it simulates.
--   2. `HYSTER  /` under SATOPTS sits at column 1 and looks exactly like a
--      keyword. The slash on its line is what makes it a record.
--   3. INCLUDE is followed, and a nested INCLUDE resolves beside the file
--      that names it, not beside the deck.
--   4. `300*0.28` is three hundred cells, kept as one row with a repeat count.
--   5. END ends the deck. Revision A has a shut-in parked below it.
--
-- Every expected value was computed by compute_proofs.py, a second deck reader
-- written from the ECLIPSE input grammar rather than from the engine's.
-- ============================================================================


-- ============================================================================
-- 1. WHAT DISCOVER DECIDED
-- ============================================================================
-- The deck is recognised from its RUNSPEC section. The include files sit in
-- the same landing folder and are not part of the table: their extension is
-- one DISCOVER does not sample, and the deck reader lists .DATA files only.

DISCOVER {{zone_name}}.reservoir_simulation.decks
    PATH '{{data_subdir}}/landing'
    WITH (FILE_METADATA = true)
    PRINT;


-- ============================================================================
-- 2. TWO DECKS, NINE FILES
-- ============================================================================
-- Two rows, one per deck, and yet revision A draws its items from four files
-- and revision B from five. That difference is the include tree: the table
-- lists decks, and the reader follows each deck into the files it names.
-- Revision B is 22 items longer because its schedule adds a well from its
-- own file and a third rate limit.

ASSERT ROW_COUNT = 2
ASSERT VALUE items = 172 WHERE df_file_name = '2026-03-02_nordland_rev_a.DATA'
ASSERT VALUE items = 194 WHERE df_file_name = '2026-03-09_nordland_rev_b.DATA'
ASSERT VALUE files_read = 4 WHERE df_file_name = '2026-03-02_nordland_rev_a.DATA'
ASSERT VALUE files_read = 5 WHERE df_file_name = '2026-03-09_nordland_rev_b.DATA'
ASSERT VALUE keywords = 50 WHERE df_file_name = '2026-03-02_nordland_rev_a.DATA'
ASSERT VALUE keywords = 50 WHERE df_file_name = '2026-03-09_nordland_rev_b.DATA'
SELECT df_file_name,
       COUNT(*)                     AS items,
       COUNT(DISTINCT source_file)  AS files_read,
       COUNT(DISTINCT keyword)      AS keywords
FROM {{zone_name}}.reservoir_simulation.decks
GROUP BY df_file_name
ORDER BY df_file_name;


-- ============================================================================
-- 3. KEYWORDS THAT CARRY NO DATA ARE STILL ROWS
-- ============================================================================
-- Twenty keywords in each revision take no data at all: the eight section
-- markers bar EDIT, which this deck does not use, the phase switches, METRIC,
-- UNIFOUT, and the summary vectors. Each is one marker row with record and
-- item index -1.
--
-- SUMMARY holds eight of them, and two are the case that is easy to lose:
-- `WBHP` followed by a bare `/` is a vector for every well, a keyword whose
-- only record is empty. It carries no item, and without its marker row the
-- deck would not say that bottom-hole pressure is reported at all.

ASSERT ROW_COUNT = 7
ASSERT VALUE markers = 7 WHERE deck_section = 'RUNSPEC'
ASSERT VALUE markers = 1 WHERE deck_section = 'GRID'
ASSERT VALUE markers = 1 WHERE deck_section = 'PROPS'
ASSERT VALUE markers = 1 WHERE deck_section = 'REGIONS'
ASSERT VALUE markers = 1 WHERE deck_section = 'SOLUTION'
ASSERT VALUE markers = 8 WHERE deck_section = 'SUMMARY'
ASSERT VALUE markers = 1 WHERE deck_section = 'SCHEDULE'
SELECT "section"   AS deck_section,
       COUNT(*)    AS markers
FROM {{zone_name}}.reservoir_simulation.decks
WHERE df_file_name = '2026-03-02_nordland_rev_a.DATA'
  AND record_index = -1
GROUP BY "section"
ORDER BY "section";


ASSERT ROW_COUNT = 1
ASSERT VALUE phases_declared = 4
ASSERT VALUE all_well_vectors = 2
ASSERT VALUE marker_items = 0
SELECT COUNT(*) FILTER (WHERE keyword IN ('OIL', 'WATER', 'GAS', 'DISGAS'))  AS phases_declared,
       COUNT(*) FILTER (WHERE keyword IN ('WBHP', 'WOPR'))                   AS all_well_vectors,
       COUNT(*) FILTER (WHERE item_index <> -1)                              AS marker_items
FROM {{zone_name}}.reservoir_simulation.decks
WHERE df_file_name = '2026-03-02_nordland_rev_a.DATA'
  AND record_index = -1;


-- ============================================================================
-- 4. RECORDS THAT LOOK LIKE KEYWORDS
-- ============================================================================
-- `HYSTER  /` and `NODIR   REVERS /` both start at column 1 in uppercase, the
-- exact shape of a keyword. The slash on the line is what says they are the
-- records of SATOPTS and ENDSCALE, and no keyword dictionary is needed to
-- know it. A reader that got this wrong would report a keyword HYSTER and a
-- SATOPTS with no options.
--
-- EQLDIMS carries prose after its slash with no `--` in front of it, and a
-- `1*` that is one DEFAULTED item rather than the number one. TITLE's data is
-- the next line whole, comma and all.

ASSERT ROW_COUNT = 7
ASSERT VALUE text = 'HYSTER' WHERE keyword = 'SATOPTS'
ASSERT VALUE text = 'NODIR' WHERE keyword = 'ENDSCALE' AND item_index = 0
ASSERT VALUE text = 'REVERS' WHERE keyword = 'ENDSCALE' AND item_index = 1
ASSERT VALUE value = 1 WHERE keyword = 'EQLDIMS' AND item_index = 0
ASSERT VALUE text IS NULL WHERE keyword = 'EQLDIMS' AND item_index = 1
ASSERT VALUE is_default = true WHERE keyword = 'EQLDIMS' AND item_index = 1
ASSERT VALUE value = 20 WHERE keyword = 'EQLDIMS' AND item_index = 2
ASSERT VALUE text = 'Nordland Ridge sector model, history match rev A' WHERE keyword = 'TITLE'
SELECT keyword,
       item_index,
       text,
       value,
       is_default
FROM {{zone_name}}.reservoir_simulation.decks
WHERE df_file_name = '2026-03-02_nordland_rev_a.DATA'
  AND keyword IN ('SATOPTS', 'ENDSCALE', 'EQLDIMS', 'TITLE')
ORDER BY keyword, item_index;


ASSERT ROW_COUNT = 1
ASSERT VALUE phantom_keywords = 0
SELECT COUNT(*) AS phantom_keywords
FROM {{zone_name}}.reservoir_simulation.decks
WHERE keyword IN ('HYSTER', 'NODIR', 'REVERS');


-- ============================================================================
-- 5. INCLUDE WAS FOLLOWED, AND THE NESTED ONE RESOLVED IN THE RIGHT PLACE
-- ============================================================================
-- Items by the file they were written in. Revision B's schedule names
-- `wells/infill.inc`, and that path is relative to include/, where the
-- schedule lives, not to landing/, where the deck lives. Resolved against the
-- deck, the file would not exist; resolved correctly, it contributes 15 items.
--
-- PORO is written in grid.inc and still belongs to the GRID section, because
-- an INCLUDE is a literal insertion into the deck at the point it appears.

ASSERT ROW_COUNT = 9
ASSERT VALUE items = 54 WHERE df_file_name = '2026-03-02_nordland_rev_a.DATA' AND defined_in = '2026-03-02_nordland_rev_a.DATA'
ASSERT VALUE items = 22 WHERE df_file_name = '2026-03-02_nordland_rev_a.DATA' AND defined_in = 'grid.inc'
ASSERT VALUE items = 30 WHERE df_file_name = '2026-03-02_nordland_rev_a.DATA' AND defined_in = 'props.inc'
ASSERT VALUE items = 66 WHERE df_file_name = '2026-03-02_nordland_rev_a.DATA' AND defined_in = 'schedule_r1.inc'
ASSERT VALUE items = 54 WHERE df_file_name = '2026-03-09_nordland_rev_b.DATA' AND defined_in = '2026-03-09_nordland_rev_b.DATA'
ASSERT VALUE items = 22 WHERE df_file_name = '2026-03-09_nordland_rev_b.DATA' AND defined_in = 'grid.inc'
ASSERT VALUE items = 30 WHERE df_file_name = '2026-03-09_nordland_rev_b.DATA' AND defined_in = 'props.inc'
ASSERT VALUE items = 73 WHERE df_file_name = '2026-03-09_nordland_rev_b.DATA' AND defined_in = 'schedule_r2.inc'
ASSERT VALUE items = 15 WHERE df_file_name = '2026-03-09_nordland_rev_b.DATA' AND defined_in = 'infill.inc'
SELECT df_file_name,
       regexp_replace(source_file, '^.*[/\\]', '')  AS defined_in,
       COUNT(*)                                      AS items
FROM {{zone_name}}.reservoir_simulation.decks
GROUP BY df_file_name, regexp_replace(source_file, '^.*[/\\]', '')
ORDER BY df_file_name, defined_in;


ASSERT ROW_COUNT = 4
ASSERT VALUE text = 'include/grid.inc' WHERE occurrence = 0
ASSERT VALUE text = 'include/props.inc' WHERE occurrence = 1
ASSERT VALUE text = 'include/schedule_r2.inc' WHERE occurrence = 2
ASSERT VALUE text = 'wells/infill.inc' WHERE occurrence = 3
ASSERT VALUE deck_section = 'SCHEDULE' WHERE occurrence = 3
SELECT occurrence,
       "section"  AS deck_section,
       text
FROM {{zone_name}}.reservoir_simulation.decks
WHERE df_file_name = '2026-03-09_nordland_rev_b.DATA'
  AND keyword = 'INCLUDE'
ORDER BY occurrence;


ASSERT ROW_COUNT = 1
ASSERT VALUE poro_section = 'GRID'
ASSERT VALUE poro_defined_in = 'grid.inc'
SELECT MIN("section")                                     AS poro_section,
       MIN(regexp_replace(source_file, '^.*[/\\]', ''))   AS poro_defined_in
FROM {{zone_name}}.reservoir_simulation.decks
WHERE df_file_name = '2026-03-02_nordland_rev_a.DATA'
  AND keyword = 'PORO';


-- ============================================================================
-- 6. RUN-LENGTH GROUPS STAY COMPRESSED
-- ============================================================================
-- `300*0.28 300*0.24 300*0.19 300*0.12` is porosity for 1200 cells, one group
-- per layer. The deck index keeps it as four rows with a repeat count; the
-- cell values are what USING GRDECL is for. Summing the repeat counts must
-- give back the cell count DIMENS declares, 20 x 15 x 4, and every grid array
-- in the deck but TOPS (which covers the top layer only) must agree.

ASSERT ROW_COUNT = 1
ASSERT VALUE dimens_cells = 1200
ASSERT VALUE poro_rows = 4
ASSERT VALUE poro_cells = 1200
ASSERT VALUE permx_cells = 1200
ASSERT VALUE ntg_cells = 1200
ASSERT VALUE tops_cells = 300
SELECT CAST(MAX(CASE WHEN keyword = 'DIMENS' AND item_index = 0 THEN value END)
          * MAX(CASE WHEN keyword = 'DIMENS' AND item_index = 1 THEN value END)
          * MAX(CASE WHEN keyword = 'DIMENS' AND item_index = 2 THEN value END) AS BIGINT)
                                                                 AS dimens_cells,
       COUNT(*) FILTER (WHERE keyword = 'PORO')                  AS poro_rows,
       SUM(CASE WHEN keyword = 'PORO'  THEN "repeat" END)        AS poro_cells,
       SUM(CASE WHEN keyword = 'PERMX' THEN "repeat" END)        AS permx_cells,
       SUM(CASE WHEN keyword = 'NTG'   THEN "repeat" END)        AS ntg_cells,
       SUM(CASE WHEN keyword = 'TOPS'  THEN "repeat" END)        AS tops_cells
FROM {{zone_name}}.reservoir_simulation.decks
WHERE df_file_name = '2026-03-02_nordland_rev_a.DATA';


-- Defaulted items: `1*` in COMPDAT and WCONINJE, `4*` in WCONPROD. A defaulted
-- item has no text and no value, and `4*` is one row standing for four items,
-- so revision A's ten defaulted rows stand for sixteen defaulted items.

ASSERT ROW_COUNT = 1
ASSERT VALUE defaulted_rows = 10
ASSERT VALUE defaulted_items = 16
ASSERT VALUE defaults_with_a_value = 0
SELECT COUNT(*)                                                    AS defaulted_rows,
       SUM("repeat")                                               AS defaulted_items,
       COUNT(*) FILTER (WHERE text IS NOT NULL OR value IS NOT NULL) AS defaults_with_a_value
FROM {{zone_name}}.reservoir_simulation.decks
WHERE df_file_name = '2026-03-02_nordland_rev_a.DATA'
  AND is_default;


-- ============================================================================
-- 7. NOTHING BELOW END
-- ============================================================================
-- An engineer parked a B-1H shut-in below END in revision A while testing a
-- scenario. The simulator stops reading at END, so the shut-in never
-- happened, and a reader that went on would archive a well control the run
-- never saw. WCONPROD occurs once, with twelve items, and nothing says SHUT.

ASSERT ROW_COUNT = 1
ASSERT VALUE wconprod_occurrences = 1
ASSERT VALUE wconprod_items = 12
ASSERT VALUE shut_in_items = 0
SELECT COUNT(DISTINCT occurrence) FILTER (WHERE keyword = 'WCONPROD')  AS wconprod_occurrences,
       COUNT(*) FILTER (WHERE keyword = 'WCONPROD')                    AS wconprod_items,
       COUNT(*) FILTER (WHERE text = 'SHUT')                           AS shut_in_items
FROM {{zone_name}}.reservoir_simulation.decks
WHERE df_file_name = '2026-03-02_nordland_rev_a.DATA';


-- ============================================================================
-- 8. ARCHIVE REVISION A
-- ============================================================================

INSERT INTO {{zone_name}}.reservoir_simulation.deck_archive
SELECT 'A'                                             AS revision,
       '2026-03-02'                                    AS issued_on,
       d.df_file_name                                  AS source_deck,
       d."section"                                     AS deck_section,
       d.keyword,
       d.occurrence,
       d.record_index,
       d.item_index,
       d.text                                          AS item_text,
       d.value                                         AS item_value,
       d."repeat"                                      AS repeat_count,
       d.is_default,
       regexp_replace(d.source_file, '^.*[/\\]', '')   AS defined_in
FROM {{zone_name}}.reservoir_simulation.decks d
WHERE d.df_file_name = '2026-03-02_nordland_rev_a.DATA'
  AND NOT EXISTS (
      SELECT 1
      FROM {{zone_name}}.reservoir_simulation.deck_archive a
      WHERE a.source_deck = d.df_file_name
  );


-- ============================================================================
-- 9. REVISION A LANDED
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE items = 172
ASSERT VALUE revisions = 1
SELECT COUNT(*)                  AS items,
       COUNT(DISTINCT revision)  AS revisions
FROM {{zone_name}}.reservoir_simulation.deck_archive;


-- ============================================================================
-- 10. THE SAME ARCHIVE STEP AGAIN
-- ============================================================================

INSERT INTO {{zone_name}}.reservoir_simulation.deck_archive
SELECT 'A'                                             AS revision,
       '2026-03-02'                                    AS issued_on,
       d.df_file_name                                  AS source_deck,
       d."section"                                     AS deck_section,
       d.keyword,
       d.occurrence,
       d.record_index,
       d.item_index,
       d.text                                          AS item_text,
       d.value                                         AS item_value,
       d."repeat"                                      AS repeat_count,
       d.is_default,
       regexp_replace(d.source_file, '^.*[/\\]', '')   AS defined_in
FROM {{zone_name}}.reservoir_simulation.decks d
WHERE d.df_file_name = '2026-03-02_nordland_rev_a.DATA'
  AND NOT EXISTS (
      SELECT 1
      FROM {{zone_name}}.reservoir_simulation.deck_archive a
      WHERE a.source_deck = d.df_file_name
  );


-- ============================================================================
-- 11. THE RE-RUN ADDED NOTHING
-- ============================================================================

ASSERT ROW_COUNT = 1
ASSERT VALUE items = 172
SELECT COUNT(*) AS items
FROM {{zone_name}}.reservoir_simulation.deck_archive;


-- ============================================================================
-- 12. ARCHIVE REVISION B
-- ============================================================================

INSERT INTO {{zone_name}}.reservoir_simulation.deck_archive
SELECT 'B'                                             AS revision,
       '2026-03-09'                                    AS issued_on,
       d.df_file_name                                  AS source_deck,
       d."section"                                     AS deck_section,
       d.keyword,
       d.occurrence,
       d.record_index,
       d.item_index,
       d.text                                          AS item_text,
       d.value                                         AS item_value,
       d."repeat"                                      AS repeat_count,
       d.is_default,
       regexp_replace(d.source_file, '^.*[/\\]', '')   AS defined_in
FROM {{zone_name}}.reservoir_simulation.decks d
WHERE d.df_file_name = '2026-03-09_nordland_rev_b.DATA'
  AND NOT EXISTS (
      SELECT 1
      FROM {{zone_name}}.reservoir_simulation.deck_archive a
      WHERE a.source_deck = d.df_file_name
  );


-- ============================================================================
-- 13. THE WELL REGISTER, PER REVISION
-- ============================================================================
-- WELSPECS pivoted from items into wells: item 0 is the name, 1 the group,
-- 2 and 3 the I and J of the wellhead cell, 4 the reference depth, 5 the
-- preferred phase. The reader knows none of that; it is the SQL that knows
-- what a WELSPECS item means. Revision B's B-3H comes from infill.inc, which
-- is WELSPECS occurrence 1, the second WELSPECS keyword in the deck.

ASSERT ROW_COUNT = 7
ASSERT VALUE wellhead_i = 16 WHERE revision = 'B' AND well = 'B-3H'
ASSERT VALUE wellhead_j = 9 WHERE revision = 'B' AND well = 'B-3H'
ASSERT VALUE reference_depth_m = 2015 WHERE revision = 'B' AND well = 'B-3H'
ASSERT VALUE defined_in = 'infill.inc' WHERE revision = 'B' AND well = 'B-3H'
ASSERT VALUE occurrence = 1 WHERE revision = 'B' AND well = 'B-3H'
ASSERT VALUE defined_in = 'schedule_r1.inc' WHERE revision = 'A' AND well = 'C-1H'
ASSERT VALUE preferred_phase = 'WATER' WHERE revision = 'A' AND well = 'C-1H'
ASSERT VALUE well_group = 'SOUTH' WHERE revision = 'B' AND well = 'C-1H'
SELECT revision,
       MAX(CASE WHEN item_index = 0 THEN item_text END)                     AS well,
       MAX(CASE WHEN item_index = 1 THEN item_text END)                     AS well_group,
       CAST(MAX(CASE WHEN item_index = 2 THEN item_value END) AS BIGINT)    AS wellhead_i,
       CAST(MAX(CASE WHEN item_index = 3 THEN item_value END) AS BIGINT)    AS wellhead_j,
       CAST(MAX(CASE WHEN item_index = 4 THEN item_value END) AS BIGINT)    AS reference_depth_m,
       MAX(CASE WHEN item_index = 5 THEN item_text END)                     AS preferred_phase,
       MIN(defined_in)                                                      AS defined_in,
       occurrence
FROM {{zone_name}}.reservoir_simulation.deck_archive
WHERE keyword = 'WELSPECS'
GROUP BY revision, occurrence, record_index
ORDER BY revision, occurrence, record_index;


-- ============================================================================
-- 14. WHAT REVISION B CHANGED
-- ============================================================================
-- The oil rate limit (WCONPROD item 3) per producer in each revision. The
-- review this archive exists for: B-1H unchanged, B-2H cut from 2000 to 1500
-- sm3/d after early water, and B-3H new at 1800.

ASSERT ROW_COUNT = 3
ASSERT VALUE rev_a_orat = 2500 WHERE well = 'B-1H'
ASSERT VALUE rev_b_orat = 2500 WHERE well = 'B-1H'
ASSERT VALUE change = 'unchanged' WHERE well = 'B-1H'
ASSERT VALUE rev_a_orat = 2000 WHERE well = 'B-2H'
ASSERT VALUE rev_b_orat = 1500 WHERE well = 'B-2H'
ASSERT VALUE change = 'changed' WHERE well = 'B-2H'
ASSERT VALUE rev_a_orat IS NULL WHERE well = 'B-3H'
ASSERT VALUE rev_b_orat = 1800 WHERE well = 'B-3H'
ASSERT VALUE change = 'added' WHERE well = 'B-3H'
WITH limits AS (
    SELECT revision,
           MAX(CASE WHEN item_index = 0 THEN item_text END)                  AS well,
           CAST(MAX(CASE WHEN item_index = 3 THEN item_value END) AS BIGINT) AS orat
    FROM {{zone_name}}.reservoir_simulation.deck_archive
    WHERE keyword = 'WCONPROD'
    GROUP BY revision, occurrence, record_index
)
SELECT b.well,
       a.orat  AS rev_a_orat,
       b.orat  AS rev_b_orat,
       CASE WHEN a.orat IS NULL THEN 'added'
            WHEN a.orat = b.orat THEN 'unchanged'
            ELSE 'changed' END AS change
FROM limits b
LEFT JOIN limits a
  ON a.well = b.well AND a.revision = 'A'
WHERE b.revision = 'B'
ORDER BY b.well;


-- ============================================================================
-- 15. PORE VOLUME, WITHOUT EXPANDING AN ARRAY
-- ============================================================================
-- DZ and PORO are both written one run-length group per layer, so group k of
-- one lines up with group k of the other and the pore volume is a sum over
-- four rows rather than twelve hundred. The repeat counts are checked to
-- agree group by group first: the join is only valid because they do.
-- 100 by 100 m cells, 85 percent net: 23.15 million cubic metres.

ASSERT ROW_COUNT = 1
ASSERT VALUE layers = 4
ASSERT VALUE misaligned_groups = 0
ASSERT VALUE pore_volume_m3 = 23154000
WITH dz AS (
    SELECT item_index, repeat_count, item_value AS thickness_m
    FROM {{zone_name}}.reservoir_simulation.deck_archive
    WHERE revision = 'B' AND keyword = 'DZ'
),
poro AS (
    SELECT item_index, repeat_count, item_value AS porosity
    FROM {{zone_name}}.reservoir_simulation.deck_archive
    WHERE revision = 'B' AND keyword = 'PORO'
),
ntg AS (
    SELECT MAX(item_value) AS net_to_gross
    FROM {{zone_name}}.reservoir_simulation.deck_archive
    WHERE revision = 'B' AND keyword = 'NTG'
)
SELECT COUNT(*)                                                         AS layers,
       COUNT(*) FILTER (WHERE dz.repeat_count <> poro.repeat_count)     AS misaligned_groups,
       CAST(ROUND(SUM(dz.repeat_count * 100.0 * 100.0 * dz.thickness_m
                      * poro.porosity * ntg.net_to_gross)) AS BIGINT)   AS pore_volume_m3
FROM dz
JOIN poro ON poro.item_index = dz.item_index
CROSS JOIN ntg;


-- ============================================================================
-- VERIFY: All Checks
-- ============================================================================
-- The change-control summary, one row per issued revision: how many wells,
-- how many producers, the total oil rate the schedule allows, the injection
-- rate, and how far the forecast runs. `12*30.4` is twelve report steps of
-- 30.4 days, one row in the archive; the forecast length is value times
-- repeat, 365 days in revision A and 730 in revision B.

ASSERT ROW_COUNT = 2
ASSERT VALUE items = 172 WHERE revision = 'A'
ASSERT VALUE items = 194 WHERE revision = 'B'
ASSERT VALUE wells = 3 WHERE revision = 'A'
ASSERT VALUE wells = 4 WHERE revision = 'B'
ASSERT VALUE producers = 2 WHERE revision = 'A'
ASSERT VALUE producers = 3 WHERE revision = 'B'
ASSERT VALUE total_orat_limit = 4500 WHERE revision = 'A'
ASSERT VALUE total_orat_limit = 5800 WHERE revision = 'B'
ASSERT VALUE injection_rate = 4000 WHERE revision = 'A'
ASSERT VALUE injection_rate = 4500 WHERE revision = 'B'
ASSERT VALUE report_steps = 12 WHERE revision = 'A'
ASSERT VALUE report_steps = 24 WHERE revision = 'B'
ASSERT VALUE forecast_days = 365 WHERE revision = 'A'
ASSERT VALUE forecast_days = 730 WHERE revision = 'B'
SELECT revision,
       MIN(issued_on)                                                            AS issued_on,
       COUNT(*)                                                                  AS items,
       COUNT(*) FILTER (WHERE keyword = 'WELSPECS' AND item_index = 0)           AS wells,
       COUNT(*) FILTER (WHERE keyword = 'WELSPECS' AND item_index = 5
                          AND item_text = 'OIL')                                 AS producers,
       CAST(SUM(CASE WHEN keyword = 'WCONPROD' AND item_index = 3
                     THEN item_value END) AS BIGINT)                             AS total_orat_limit,
       CAST(SUM(CASE WHEN keyword = 'WCONINJE' AND item_index = 4
                     THEN item_value END) AS BIGINT)                             AS injection_rate,
       SUM(CASE WHEN keyword = 'TSTEP' THEN repeat_count END)                    AS report_steps,
       CAST(ROUND(SUM(CASE WHEN keyword = 'TSTEP'
                           THEN item_value * repeat_count END)) AS BIGINT)       AS forecast_days
FROM {{zone_name}}.reservoir_simulation.deck_archive
GROUP BY revision
ORDER BY revision;
