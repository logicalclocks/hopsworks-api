# Glue catalog over an S3 or GCS data source

A Glue data source can serve as the catalog of a feature group whose files are on an S3 or GCS data source (Hopsworks 5.3+).
Glue then holds the table, and the S3 or GCS data source's credentials read and write the files.
Use it when the files are on GCS, or on S3 under other credentials than the Glue ones.
With one set of credentials for both, the Glue data source alone is enough: `data_source=fs.get_data_source("glue_catalog")`.

The CLI has no option for a catalog; use Python.

## Create

```python
from hsfs.core.data_source import DataSource

ds = DataSource(
    storage_connector=fs.get_data_source("gcs_lake").storage_connector,   # S3 or GCS, holds the files
    catalog=fs.get_data_source("glue_catalog").storage_connector,         # Glue, holds the table
    database="sales",          # default: the Glue data source's database
    table="transactions_1",    # default: <name>_<version>
    path="transactions",       # folder of the files, relative to the S3 or GCS data source
)

fg = fs.create_feature_group(
    name="transactions",
    version=1,
    description="...",
    primary_key=["id"],
    time_travel_format="ICEBERG",   # or "DELTA"; "HUDI" is refused
    data_source=ds,
)
fg.insert(df)

ext = fs.create_external_feature_group(
    name="events", version=1, data_format="parquet", data_source=ds, features=[...]
)
ext.save()
```

- A table that already exists in Glue sets the path; leave `path` out.
  Its location must lie under the S3 or GCS data source's bucket and path.
- Otherwise Hopsworks registers the folder at `path` in Glue.
  For an external feature group the folder must hold the files already, and `path` is required.
- An ICEBERG folder that was written through another catalog has no `v<N>.metadata.json` and is refused.

## Move an existing feature group

`fg.update_catalog` keeps the feature group's id, features, commits, statistics, online data and feature views.
A catalog cannot be changed or removed afterwards, so confirm the Glue data source, database and table with the user first.

```python
fg = fs.get_feature_group("transactions", version=1)

# on an S3 or GCS data source
fg.update_catalog(fs.get_data_source("glue_catalog").storage_connector)

# on a Glue data source alone: the same Glue data source, plus the S3 data source to read the files through
fg.update_catalog(
    fs.get_data_source("glue").storage_connector,
    storage_connector=fs.get_data_source("s3_lake").storage_connector,
)
```

Stop the jobs that write an ICEBERG feature group before the move and start them again after it: one that loaded the feature group before the move still commits by path, and its commits do not reach the catalog table.

## Deleting

- Deleting a managed feature group deletes its files and its Glue table; `delete_data=False` keeps both.
- Deleting an external feature group keeps both.
- Deleting the Glue data source deletes the feature groups that use it as their catalog.

## Errors

| Code | Meaning |
| --- | --- |
| 270389 | The client cannot use a feature group with a catalog: upgrade a Python client older than 5.3; the Java client does not support catalogs |
| 270390 | The table's files are not where the Glue data source alone can read them: create it with a storage data source and the Glue data source as `catalog` |
| 270391 | The feature group got a catalog or was deleted during the move: get it again to see its state |
