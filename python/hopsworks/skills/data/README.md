# Data skills

Data discovery, external data sources, Trino SQL, Spark, Delta table maintenance,
and Airflow orchestration. The live, canonical
list is `hops skills list --bucket data`.

- [hops-airflow](hops-airflow/SKILL.md) — Orchestrate Hopsworks jobs with Airflow: where DAG files must live and which operators exist.
- [hops-data-discovery](hops-data-discovery/SKILL.md) — Find available data: feature groups, data sources, free-text search, files.
- [hops-data-sources](hops-data-sources/SKILL.md) — Mount a table as an external feature group, ingest into a new FG via DLTHub, or copy SharePoint folders and S3, GCS or ADLS files into a dataset.
- [hops-confluence-search](hops-confluence-search/SKILL.md) — Search Confluence pages that a Confluence data source mirrored into a feature group, with DuckDB in a terminal.
- [hops-email-search](hops-email-search/SKILL.md) — Search emails that a Gmail or Outlook data source copied into a feature group, with DuckDB in a terminal.
- [hops-files-search](hops-files-search/SKILL.md) — Search the files a SharePoint sync or an S3/GCS/ADLS files ingestion copied in, through the index feature group, with the DuckDB CLI.
- [hops-ontology](hops-ontology/SKILL.md) — Build or use an ontology system: an auto-generated business glossary and a chat over the project's feature groups, SQL data sources and documents, answered through a generated semantic project, from the `ontology` factory.
- [hops-partitioning](hops-partitioning/SKILL.md) — Whether a derived feature group should be partitioned by hour, day or week, from the source table's files.
- [hops-analytics](hops-analytics/SKILL.md) — Analytics layers: the analytics_table tag, silver tables built from bronze feature groups, and gold layers of Kimball data marts built from silver, each refreshed by incremental jobs.
- [hops-delta](hops-delta/SKILL.md) — Maintain Delta feature groups: optimize, vacuum, checkpoint, and choosing a write mode and layout.
- [hops-dbt](hops-dbt/SKILL.md) — Run dbt models over feature groups in Trino, validate with data tests, produce an execution graph.
- [hops-semantic](hops-semantic/SKILL.md): Define metrics as datasets and calculations in `knowledge:` YAML over feature groups, or scaffold them, compile and tag them, query them with MetricFlow SQL from the CLI, the SDK, the agent tools, apps and Arrow Flight SQL clients, and export saved queries into feature groups.
- [hops-semantic-views](hops-semantic-views/SKILL.md): Scope a semantic view to one business domain, compose it from datasets, relationships, calculations and saved queries, and keep it under 100k tokens so agents can read it whole.
- [hops-sharepoint-search](hops-sharepoint-search/SKILL.md) — Search the files a SharePoint sync copied in, through its index feature group, with the DuckDB CLI.
- [hops-spark](hops-spark/SKILL.md) — PySpark on Hopsworks (Spark Connect + Delta config).
- [hops-synthetic-data](hops-synthetic-data/SKILL.md) — Generate seeded synthetic batch tables or live event streams into feature groups with Polars.
- [hops-table-maintenance](hops-table-maintenance/SKILL.md) — Diagnose and fix table layout in offline feature groups (compaction, clustering, snapshot cleanup).
- [hops-trino-sql](hops-trino-sql/SKILL.md) — Query feature store tables via Trino SQL with the `hops` CLI.
- [hops-unstructured-data](hops-unstructured-data/SKILL.md) — Parse unstructured files into a feature group.
