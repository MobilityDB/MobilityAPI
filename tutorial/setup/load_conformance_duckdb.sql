-- The conformance fixture of tutorial/setup/load_conformance.sql, in DuckDB with
-- MobilityDuck: the same collections, features and temporal properties, so the
-- tier answers the same documents over either engine. A DuckDB value carries no
-- SRID, so each trip column states it in its type, tgeompoint('EPSG:25832'), and
-- the trajectory of a feature is a GEOMETRY of that reference system, whose GeoJSON
-- carries the crs MobilityDB writes from the SRID of the value.
--
--   duckdb <file>.duckdb -unsigned -c "LOAD '<mobilityduck.duckdb_extension>'" \
--     -f tutorial/setup/load_conformance_duckdb.sql

CREATE OR REPLACE TABLE collections (
  id          text PRIMARY KEY,
  title       text,
  description text,
  item_type   text,
  crs         integer
);

INSERT INTO collections (id, title, description, item_type, crs) VALUES
  ('conformance', 'conformance',
   'A fixed two-feature corpus for the OGC API - Moving Features Part 1 abstract tests',
   'movingfeature', 25832),
  ('conformance_alt', 'conformance_alt',
   'A second collection, so a delete cannot pass by acting on the only one',
   'movingfeature', 25832);

CREATE OR REPLACE TABLE conformance (
  id    integer PRIMARY KEY,
  mmsi  bigint,
  name  text,
  trip  tgeompoint('EPSG:25832')
);

INSERT INTO conformance (id, mmsi, name, trip) VALUES
  (1, 219000001, 'Alpha', tgeompoint
     '[SRID=25832;POINT(575000 6220000)@2026-01-01 08:00:00+00,
       SRID=25832;POINT(576000 6220500)@2026-01-01 08:10:00+00,
       SRID=25832;POINT(577500 6221000)@2026-01-01 08:25:00+00,
       SRID=25832;POINT(579000 6222000)@2026-01-01 08:45:00+00]'),
  (2, 219000002, 'Bravo', tgeompoint
     '[SRID=25832;POINT(574000 6219000)@2026-01-01 09:00:00+00,
       SRID=25832;POINT(574800 6219400)@2026-01-01 09:12:00+00,
       SRID=25832;POINT(575600 6220100)@2026-01-01 09:30:00+00]');

CREATE OR REPLACE TABLE conformance_alt (
  id    integer PRIMARY KEY,
  mmsi  bigint,
  name  text,
  trip  tgeompoint('EPSG:25832')
);

INSERT INTO conformance_alt (id, mmsi, name, trip) VALUES
  (1, 219000003, 'Charlie', tgeompoint
     '[SRID=25832;POINT(570000 6215000)@2026-01-01 10:00:00+00,
       SRID=25832;POINT(571000 6215500)@2026-01-01 10:20:00+00]');

CREATE OR REPLACE TABLE mf_tproperty (
  cid text NOT NULL, fid bigint NOT NULL, name text NOT NULL,
  ptype text NOT NULL, uom text, description text,
  vfloat tfloat, vint tint, vtext ttext, vbool tbool,
  PRIMARY KEY (cid, fid, name)
);

INSERT INTO mf_tproperty (cid, fid, name, ptype, uom, description, vfloat) VALUES
  ('conformance', 1, 'speed', 'TReal', 'http://www.opengis.net/def/uom/UCUM/0/km_h-1', 'Speed over ground', tfloat
     '[12.5@2026-01-01 08:00:00+00, 14.0@2026-01-01 08:10:00+00,
       11.25@2026-01-01 08:25:00+00, 13.75@2026-01-01 08:45:00+00]');

INSERT INTO mf_tproperty (cid, fid, name, ptype, uom, description, vint) VALUES
  ('conformance', 1, 'heading', 'TInteger', 'http://www.opengis.net/def/uom/UCUM/0/deg', 'Course over ground', tint
     '[45@2026-01-01 08:00:00+00, 50@2026-01-01 08:10:00+00,
       40@2026-01-01 08:25:00+00]');

INSERT INTO mf_tproperty (cid, fid, name, ptype, uom, description, vtext) VALUES
  ('conformance', 1, 'status', 'TText', '', 'Navigational status', ttext
     '[under way@2026-01-01 08:00:00+00, moored@2026-01-01 08:45:00+00]');

INSERT INTO mf_tproperty (cid, fid, name, ptype, uom, description, vbool) VALUES
  ('conformance', 1, 'anchored', 'TBoolean', '', 'Whether the vessel is at anchor', tbool
     '[false@2026-01-01 08:00:00+00, true@2026-01-01 08:45:00+00]');

INSERT INTO mf_tproperty (cid, fid, name, ptype, uom, description, vfloat) VALUES
  ('conformance', 2, 'speed', 'TReal', 'http://www.opengis.net/def/uom/UCUM/0/km_h-1', 'Speed over ground', tfloat
     '[9.0@2026-01-01 09:00:00+00, 10.5@2026-01-01 09:30:00+00]');
