{#-
  The "loader" step. Raw logs land in the lake as Hive-style Parquet partitions:
      data/raw/events/ingest_date=2026-10-15/events_0.parquet
  This hook exposes them as views, so dbt can treat them as sources:
      raw_events.events  ->  read_parquet('data/raw/events/*/*.parquet', hive_partitioning = true)
  A filter on ingest_date is pushed down to the file listing, so DuckDB only opens the partitions a
  query needs (partition pruning). Runs on every invocation and costs nothing.
  Paths starting with data/ are read from env var LUMEN_DATA_DIR when it is set, so the
  orchestration demo can run on its own copy of the lake.
-#}
{% macro register_raw_files() %}
    {% if execute %}
        {% for source in graph.sources.values() %}
            {% set path = source.meta.get('parquet_path') or source.source_meta.get('parquet_path') %}
            {% if path %}
                {% set data_dir = env_var('LUMEN_DATA_DIR', 'data') %}
                {% if path.startswith('data/') %}{% set path = data_dir ~ path[4:] %}{% endif %}
                {% set hive = source.meta.get('hive_partitioned', false) %}
                {% do run_query("create schema if not exists " ~ source.schema) %}
                {% do run_query(
                    "create or replace view " ~ source.schema ~ "." ~ source.identifier ~
                    " as select * from read_parquet('" ~ path ~ "'" ~
                    (", hive_partitioning = true, hive_types = {'ingest_date': date}" if hive else "") ~ ")"
                ) %}
            {% endif %}
        {% endfor %}
    {% endif %}
{% endmacro %}
