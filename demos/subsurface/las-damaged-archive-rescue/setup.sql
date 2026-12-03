-- ============================================================================
-- Damaged Log Archive Rescue - Setup Script
-- ============================================================================
-- A licence changes hands, and the log archive comes with it on whatever the
-- last owner had: a ZIP somebody made in 1998, one file compressed on its own,
-- a copy off a diskette and a copy off a tape. Six wells of the Severnaya
-- field, all LAS 2.0, and not one of them as a reader expects it:
--
--   1974_severnaya.zip          wells 101, 102 and 103, with an inventory that
--                               is not a log beside them
--   1983_severnaya_104.las.gz   well 104, compressed
--   1991_severnaya_105.las      well 105, two lines damaged
--   1996_severnaya_106.las      well 106, three lines to a step, one line lost
--
-- The text is Windows-1251. LAS has no way to say so, and a reader that takes
-- it for anything else does not fail: every well is called something, and it
-- is not what the well is called.
--
-- Four options do the rescue, and each is a decision somebody has to make
-- rather than one a reader may make for them:
--
--   encoding        what the text is in
--   file_extension  which files of the folder are logs
--   on_damage       what to do about a step that does not match the curves
--   header_lines    read the header instead, remarks and all
--
-- The wells are invented and the files were written for this demo. The damage
-- is of the kinds that old copies really have.
--
--   1. log_rows        external, every step that can be read
--   2. log_rows_stop   external, what is before the first damage in each file
--   3. header_lines    external, one row per header line
--   4. rescued_logs    DELTA, what goes into the new owner's log library
-- ============================================================================

-- ----------------------------------------------------------------------------
-- STEP 1: Zone and schema
-- ----------------------------------------------------------------------------

CREATE ZONE IF NOT EXISTS {{zone_name}} TYPE EXTERNAL
    COMMENT 'External tables - demo datasets and file-backed data';

CREATE SCHEMA IF NOT EXISTS {{zone_name}}.log_rescue
    COMMENT 'Severnaya log archive: damaged LAS in Windows-1251, ZIP and gzip';


-- ----------------------------------------------------------------------------
-- STEP 2: The steps that can be read
-- ----------------------------------------------------------------------------
-- Without on_damage the query would fail, and say which line of which file is
-- wrong. That is the default because the alternative is a number nobody chose.
-- 'skip' leaves the damaged steps out and reads on.
--
-- A folder is listed for .las and .las.zip. The archive's ZIP is called
-- neither, so file_extension says what to list; .gz of either needs no
-- mention. The inventory inside the ZIP is not a log and is not read.
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.log_rescue.log_rows
USING LAS
LOCATION '{{data_subdir}}/archive'
OPTIONS (
    encoding = 'windows-1251',
    file_extension = 'las,zip',
    on_damage = 'skip',
    file_metadata = '{"columns":["df_file_name","df_row_number"]}',
    blank_undefined = 'true'
);

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.log_rescue.log_rows_stop
USING LAS
LOCATION '{{data_subdir}}/archive'
OPTIONS (
    encoding = 'windows-1251',
    file_extension = 'las,zip',
    on_damage = 'stop',
    file_metadata = '{"columns":["df_file_name","df_row_number"]}',
    blank_undefined = 'true'
);


-- ----------------------------------------------------------------------------
-- STEP 3: The headers, line by line
-- ----------------------------------------------------------------------------
-- What the tool was, what the mud weighed and what went wrong with the copy
-- are in ~Other, which is remarks and belongs to no curve. header_lines reads
-- every line of every header as a row.
-- ----------------------------------------------------------------------------

CREATE EXTERNAL TABLE IF NOT EXISTS {{zone_name}}.log_rescue.header_lines
USING LAS
LOCATION '{{data_subdir}}/archive'
OPTIONS (
    encoding = 'windows-1251',
    file_extension = 'las,zip',
    header_lines = 'true',
    file_metadata = '{"columns":["df_file_name","df_row_number"]}',
    blank_undefined = 'true'
);


-- ----------------------------------------------------------------------------
-- STEP 4: The curated log library
-- ----------------------------------------------------------------------------

CREATE DELTA TABLE IF NOT EXISTS {{zone_name}}.log_rescue.rescued_logs (
    well          VARCHAR,
    contractor    VARCHAR,
    source_file   VARCHAR,
    depth_m       DOUBLE,
    gamma         DOUBLE,
    neutron_gamma DOUBLE,
    sp_mv         DOUBLE,
    sonic         DOUBLE
) LOCATION '{{data_subdir}}/curated/rescued_logs';
