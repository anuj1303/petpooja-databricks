-- Petpooja POS — Unity Catalog data layer
-- Loaded by petpooja.installer after the parquet files are uploaded to the volume.
-- {{CATALOG}} / {{SCHEMA}} / {{VOLUME}} are templated by the installer.
-- One statement per ';'.

CREATE OR REPLACE TABLE {{CATALOG}}.{{SCHEMA}}.outlets
AS SELECT * FROM read_files('/Volumes/{{CATALOG}}/{{SCHEMA}}/{{VOLUME}}/_load/outlets.parquet', format => 'parquet');

CREATE OR REPLACE TABLE {{CATALOG}}.{{SCHEMA}}.menu_items
AS SELECT * FROM read_files('/Volumes/{{CATALOG}}/{{SCHEMA}}/{{VOLUME}}/_load/menu_items.parquet', format => 'parquet');

CREATE OR REPLACE TABLE {{CATALOG}}.{{SCHEMA}}.orders
AS SELECT * FROM read_files('/Volumes/{{CATALOG}}/{{SCHEMA}}/{{VOLUME}}/_load/orders.parquet', format => 'parquet');

CREATE OR REPLACE TABLE {{CATALOG}}.{{SCHEMA}}.order_items
AS SELECT * FROM read_files('/Volumes/{{CATALOG}}/{{SCHEMA}}/{{VOLUME}}/_load/order_items.parquet', format => 'parquet');

CREATE OR REPLACE TABLE {{CATALOG}}.{{SCHEMA}}.wastage
AS SELECT * FROM read_files('/Volumes/{{CATALOG}}/{{SCHEMA}}/{{VOLUME}}/_load/wastage.parquet', format => 'parquet');

CREATE OR REPLACE TABLE {{CATALOG}}.{{SCHEMA}}.staff
AS SELECT * FROM read_files('/Volumes/{{CATALOG}}/{{SCHEMA}}/{{VOLUME}}/_load/staff.parquet', format => 'parquet')
