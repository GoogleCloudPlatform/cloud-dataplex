# Import metadata from Informix

Import metadata from an Informix database into Knowledge Catalog with the
Knowledge Catalog connector. An import creates entries for the server (the
*source instance* in the [README](../README.md)) and the recipe database. The
import also creates one entry per owner schema and one entry per table or view.
Every table and view entry carries a `schema` aspect and a `sql-access` aspect.
The `schema` aspect of a table also holds its primary key and foreign keys. The
[README](../README.md) covers Google Cloud prerequisites, CLI flags, and run
checks shared across all sources.

The connector extracts metadata with the Informix source of the open-source
DataHub ingestion library, called *the extractor* on this page. Settings under
`source.config` in the recipe belong to that source. See
[Extractor](../README.md#extractor) in the README for version pins, recipe
limits, output files, and network behavior.

## Before you begin

*   **Google Cloud prerequisites.** Complete
    [Before you begin](../README.md#before-you-begin) in the README.
*   **Network access and TLS.** The host that runs the connector must reach the
    Informix TLS listener port (`onsocssl`). The recipe template enables TLS by
    default (`SSLCONNECTION=true`). If you use a private CA, add
    `SSL_TRUSTSTORE` and `SSL_TRUSTSTORE_PASSWORD` inside `extra_props`, and
    pass the password via `INFORMIX_TRUSTSTORE_PASSWORD`. If you use
    `accept_ibm_jdbc_license: true`, the host also needs HTTPS access to
    `repo1.maven.org` on the first run.
*   **Java runtime and JDBC driver.** The extra installs `JPype1` and a bundled
    Java runtime (`jdk4py`). You must also supply IBM's proprietary Informix
    JDBC JAR (`com.ibm.informix:jdbc`, default `4.50.10`) and `org.mongodb:bson`
    (default `4.11.1`) through `driver_jar_paths`, or set
    `accept_ibm_jdbc_license: true`. Downloaded JARs cache in `driver_cache_dir`
    (default `~/.datahub/jars/informix`).
*   **Read-only Informix user.** Create or pick an Informix user with `CONNECT`
    privilege on the target database and `SELECT` access on the system catalogs
    (`systables`, `syscolumns`, `sysxtdtypes`, `sysconstraints`, `sysindexes`,
    `sysreferences`, and `sysviews`). The extractor only reads catalog tables.

## Install the connector

Install the connector with the Informix extra in an isolated, ephemeral Python
virtual environment or container, pinned to a signed release tag (replace `TAG`
with the latest `kc-connector-v*` release tag, for example
`kc-connector-v0.1.0`). For details, see
[Install the connector](../README.md#install-the-connector) in the README.

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install 'kc-connector[informix] @ git+https://github.com/GoogleCloudPlatform/cloud-dataplex.git@TAG#subdirectory=managed-connectivity/kc-connector'
```

## Configure the recipe

1.  Copy the bundled recipe template,
    [informix.yaml](../kc_connector/recipes/informix.yaml), to `recipe.yaml`:

    ```bash
    cp "$(python3 -c 'import kc_connector; print(kc_connector.__path__[0])')/recipes/informix.yaml" recipe.yaml
    ```

1.  Edit `recipe.yaml` and review every value marked `CHANGE`.

1.  Export connection values into environment variables. Never write passwords
    into `recipe.yaml`. If any variable is unset, the connector stops before a
    connection attempt.

    ```bash
    export INFORMIX_HOST_PORT='HOST:TLS_PORT'
    export INFORMIX_SERVER='INFORMIXSERVER_NAME'
    export INFORMIX_USER='USER'
    export INFORMIX_PASSWORD='PASSWORD'
    ```

    The template enables TLS by default with
    `extra_props: "SSLCONNECTION=true"`. For a custom CA truststore, set
    `extra_props` to
    `"SSLCONNECTION=true;SSL_TRUSTSTORE=/path/to/truststore.jks;SSL_TRUSTSTORE_PASSWORD=${INFORMIX_TRUSTSTORE_PASSWORD}"`
    and export `INFORMIX_TRUSTSTORE_PASSWORD`. For local tests against a non-TLS
    server only, point `INFORMIX_HOST_PORT` at the non-TLS port (usually `9088`)
    and comment out `extra_props` or delete `SSLCONNECTION=true`.

1.  Configure the JDBC driver in `recipe.yaml`. Either uncomment
    `driver_jar_paths` and list local paths for both JAR files, or set
    `accept_ibm_jdbc_license: true`.

### Key recipe settings

| Setting | Purpose | Template value |
| :-- | :-- | :-- |
| `host_port` | Required Informix host and TLS listener port (`HOST:PORT`). | `${INFORMIX_HOST_PORT}` |
| `server` | Required Informix server name (`INFORMIXSERVER`). | `${INFORMIX_SERVER}` |
| `database` | Required Informix database name. One recipe extracts one database. | `stores` |
| `username`, `password` | Informix credentials from environment variables. | `${INFORMIX_USER}`, `${INFORMIX_PASSWORD}` |
| `extra_props` | Semicolon-separated JDBC properties. Enables TLS by default (`SSLCONNECTION=true`). Append `SSL_TRUSTSTORE`, `SSL_TRUSTSTORE_PASSWORD=${INFORMIX_TRUSTSTORE_PASSWORD}`, or locale properties (such as `DB_LOCALE=en_US.utf8`) when needed. Comment out `extra_props` or delete `SSLCONNECTION=true` only for local tests. | `"SSLCONNECTION=true"` |
| `driver_jar_paths` | Local paths to `com.ibm.informix:jdbc` and `org.mongodb:bson` JARs. Recommended for offline hosts. | Commented out |
| `accept_ibm_jdbc_license` | Set to `true` to accept the IBM Informix JDBC license and download both JARs from Maven Central. Ignored when you set `driver_jar_paths`. | `false` |
| `platform_instance` | Required logical name for this deployment (not a host name). Must match `^[a-z0-9][a-z0-9_-]{0,62}$`. Use one `platform_instance` and entry group per database, and do not change it after the first import. | `sales-prod` |
| `schema_pattern.allow`, `schema_pattern.deny` | Regular expressions matched against the owner (`systables.owner`). | `.*`, empty |
| `table_pattern.allow`, `table_pattern.deny` | Regular expressions matched against `DATABASE.OWNER.TABLE`, for example `'^stores\.informix\.orders$'` (write `\\.` in double quotes). | `.*`, empty |
| `view_pattern.allow`, `view_pattern.deny` | Regular expressions matched against `DATABASE.OWNER.VIEW`. Defaults to `table_pattern` if omitted. | `.*`, empty |
| `include_tables`, `include_views` | Booleans that include or exclude base tables (`T`) and views (`V`). | `true`, `true` |
| `include_foreign_keys` | Boolean that extracts foreign keys from `sysconstraints` and `sysreferences`. Set to `false` to skip foreign keys. | `true` |
| `include_row_counts`, `include_view_lineage`, `include_ownership` | Required, must be `false`. The extractor defaults all three to `true`, and the connector does not import those outputs. | `false` |

**Immutable `platform_instance`.** If you change `platform_instance` after an
import, the connector stops because the target entry group holds entries for the
earlier instance name.

**Pattern rules.** `schema_pattern`, `table_pattern`, and `view_pattern` match
at the left edge of the text, not the full string. End a pattern with `$` to
match an exact name (for example `^stores\.informix\.orders$`).

**Recipe checks.** Before a connection opens, the connector checks these rules
and stops if any fails:

*   `include_row_counts`, `include_view_lineage`, and `include_ownership` must
    be set to `false`. The extractor defaults all three to `true`, and the
    connector does not import those outputs.
*   `domain` must not be set.
*   `convert_urns_to_lowercase`, `profiling.enabled`, and
    `classification.enabled` must be `false` or unset.
*   `include_tables`, `include_views`, `include_foreign_keys`, and
    `accept_ibm_jdbc_license` must be YAML booleans (`true` or `false`) when
    set.

## Run the connector

1.  Run the connector without `--bucket` first. The dry run checks the recipe,
    writes the import file locally, and lists deletions without changes in
    Google Cloud:

    ```bash
    kc-connector run \
      --recipe recipe.yaml \
      --entry-group projects/PROJECT/locations/LOCATION/entryGroups/ENTRY_GROUP
    ```

1.  Add `--bucket` to upload the file and run the import job:

    ```bash
    kc-connector run \
      --recipe recipe.yaml \
      --entry-group projects/PROJECT/locations/LOCATION/entryGroups/ENTRY_GROUP \
      --bucket gs://BUCKET
    ```

Informix adds no source flags. See
[Run the connector](../README.md#run-the-connector) in the README for all flags
and exit codes.

### Extractor warnings and empty results

The connector accepts one extractor warning, prints the warning under
`extractor warning accepted as normal for this source:`, and continues:

*   **`Unmapped Informix column type`:** A column uses an opaque, user-defined,
    or unrecognized Informix type (such as `JSON` or `BSON`). The connector
    imports the column with `metadataType: OTHER` and keeps the Informix
    `dataType`.

Any other warning stops the run at step 3 of
[Checks during a run](../README.md#checks-during-a-run). The connector prints
each warning with the `extractor warning:` prefix, and the run ends on standard
error with the `refused:` prefix. In particular, `Failed to ingest table` stops
the run so a partial extraction never deletes entries. Fix the cause from the
warning text, or exclude the affected object with `schema_pattern`,
`table_pattern`, or `view_pattern`, and run the connector again.

**Empty databases and filters.** Even when no tables or views match the recipe
filters, the extractor emits the `Database` container entry. The import file
then holds the instance and database entries, so `--allow-empty` does not apply.
On a populated entry group, the deletion check stops the run when deletions
exceed `--max-delete-percent`.

### Example output

Output of the upload-and-import command for one database (`stores`), two owners
(`informix` and `sales`), two tables, and one view into an empty entry group
(names are placeholders):

```text
reading the recipe recipe.yaml
recipe: source informix, platform_instance sales-prod
reading the target entry group projects/PROJECT/locations/LOCATION/entryGroups/ENTRY_GROUP
credentials: Application Default Credentials
target: 0 existing entries of the import job's entry types; none is of another source instance
running the extraction
extractor warning accepted as normal for this source: Unmapped Informix column type: Column type has no DataHub mapping; using NullType. (extra_json coltype=40 native=JSON). It means: a column has an opaque, user-defined, or unrecognized Informix type; the column is imported with metadataType OTHER and its Informix dataType kept.
extraction: 39 records for 6 entities, no failure
extractor output not used: 6 x browsePathsV2, 6 x status, 1 x viewProperties
schema fields left out, because Knowledge Catalog rejects their names or takes no more than 10,000 fields in one schema: 1
conversion: 7 entries
deletion check: the import deletes none of the 0 existing entries
wrote the import file NAME.jsonl (7 entries)
uploading the import file to gs://BUCKET/informix/sales-prod/TIMESTAMP/NAME.jsonl
starting the import job JOB_ID
to see the state of the import job, run:
  gcloud dataplex metadata-jobs describe JOB_ID \
    --project=PROJECT \
    --location=LOCATION
import job started, not finished: projects/PROJECT/locations/LOCATION/metadataJobs/JOB_ID. Whether it succeeds shows in its state.
```

## Imported entries

Examples below use table `orders` and view `active_orders` under owner
`informix` in database `stores`, with `platform_instance: sales-prod`.

| Informix object | Entry type | Entry ID | Fully qualified name |
| :-- | :-- | :-- | :-- |
| Server | `database-instance` | `instance/sales-prod` | `informix:sales-prod` |
| Database | `database-database` | `instance/sales-prod/databases/stores` | `informix:sales-prod.stores` |
| Schema (owner) | `database-schema` | `instance/sales-prod/databases/stores/schemas/informix` | `informix:sales-prod.stores.informix` |
| Table | `database-table` | `instance/sales-prod/databases/stores/schemas/informix/tables/orders` | `informix:sales-prod.stores.informix.orders` |
| View | `database-view` | `instance/sales-prod/databases/stores/schemas/informix/views/active_orders` | `informix:sales-prod.stores.informix.active_orders` |

One recipe extracts one database (the recipe requires `database`). In Informix,
the owner of a table or view (`systables.owner`) serves as its schema. The
extractor emits a schema container only for owners with at least one selected
table or view. Tables and views share one subtype-less fully qualified name
format.

*   **Entry ID.** The connector keeps ASCII letters, digits, `.`, `_`, and `-`
    in database, schema, table, and view names. The connector encodes every
    other character as UTF-8 bytes with `~` and two uppercase hex digits (`a/b`
    becomes `a~2Fb`), and never rewrites `platform_instance`.
*   **Fully qualified name.** The connector wraps any segment with `.`, `:`, a
    backtick, or whitespace in backticks and doubles embedded backticks
    (`events.v2` becomes `` informix:sales-prod.stores.sales.`events.v2` ``).
*   **Entry source.** `system` is `INFORMIX`. `displayName` keeps the Informix
    name unchanged (`platform_instance` for the server). `resource` follows the
    hierarchy with the project from `--entry-group` and unchanged Informix
    names: `projects/PROJECT/instances/sales-prod` for the server and
    `projects/PROJECT/instances/sales-prod/databases/stores/schemas/informix/tables/orders`
    for a table (`/views/` for a view).

### Find an imported entry

Every imported entry has a resource name in this form:

```text
projects/PROJECT/locations/LOCATION/entryGroups/ENTRY_GROUP/entries/ENTRY_ID
```

For table `orders` under owner `informix` in database `stores`, the full
resource name is:

```text
projects/PROJECT/locations/LOCATION/entryGroups/ENTRY_GROUP/entries/instance/sales-prod/databases/stores/schemas/informix/tables/orders
```

The `name` field in the import file uses this exact form with the project number
in place of the project ID. You can pass the resource name verbatim to
`projects.locations.lookupEntry` (as the `entry` parameter) or
`projects.locations.entryGroups.entries.get` with no URL encoding. Both project
ID and project number work. For `entries.get`, keep the `/` characters in the
entry ID literal because percent-encoding them as `%2F` returns `404`.

The `gcloud dataplex` commands below use the active `gcloud` account (for
example from `gcloud auth login`), not Application Default Credentials.

Look up the entry with `gcloud`:

```bash
gcloud dataplex entries lookup \
  instance/sales-prod/databases/stores/schemas/informix/tables/orders \
  --entry-group=ENTRY_GROUP \
  --location=LOCATION \
  --project=PROJECT \
  --view=all
```

Or call `projects.locations.lookupEntry` directly with Application Default
Credentials:

```bash
curl -H "Authorization: Bearer $(gcloud auth application-default print-access-token)" \
  "https://dataplex.googleapis.com/v1/projects/PROJECT/locations/LOCATION:lookupEntry?entry=projects/PROJECT/locations/LOCATION/entryGroups/ENTRY_GROUP/entries/instance/sales-prod/databases/stores/schemas/informix/tables/orders&view=ALL"
```

If your Application Default Credentials come from
`gcloud auth application-default login`, add `-H "X-Goog-User-Project: PROJECT"`
if the API requests a quota project. Omit `--view=all` or `&view=ALL` only when
you do not need columns and keys.

Search by fully qualified name when you do not know the entry ID. Keep double
quotes around the fully qualified name and single quotes around the query so
names with backticks or spaces work:

```bash
gcloud dataplex entries search \
  'fully_qualified_name="informix:sales-prod.stores.informix.orders"' \
  --project=PROJECT \
  --scope=projects/PROJECT
```

Search requires `dataplex.projects.search` on `PROJECT`. Dataplex Catalog Viewer
(`roles/dataplex.catalogViewer`) grants that permission on the project.

Common `lookupEntry` pitfalls:

*   **Match the entry group location.** Calling
    `projects/PROJECT/locations/global:lookupEntry` returns `400`. Use the
    `LOCATION` of the entry group.
*   **Pass the full entry resource name.** Passing `entrySource.resource`, the
    display name, the entry ID alone, or the fully qualified name returns `400`.

### Properties

Knowledge Catalog stores entry metadata in *aspects*. Every entry has a
`source-metadata` aspect with `system: INFORMIX` and a `nativeType` (`SERVER`,
`DATABASE`, `SCHEMA`, `TABLE`, or `VIEW`). Table and view entries also carry the
`schema` aspect and the `sql-access` aspect (`dialect: Informix`).

The connector writes no properties from the extractor output. Container
properties only repeat the database or owner name that the entry already gives.
View properties hold the SQL definition that the connector never imports. Only
the connector's own string properties appear in `source-metadata`:

| Property | Entry | Value | When present |
| :-- | :-- | :-- | :-- |
| `schema_fields_omitted` | Table, View | Count of omitted columns plus names if they fit in 4,096 bytes (for example `1 (@internal_tag)`), or `0` if none. | Always. |
| `primary_key_omitted` | Table | `true` when the connector omits a primary key because it omits a key column. | Only when omitted. |
| `foreign_keys_omitted` | Table | Count of omitted foreign keys plus names if they fit in 4,096 bytes (for example `1 (fk_items_product)`). | Only when omitted. |

### Fields and types

Table and view columns appear in the `schema` aspect. Each field keeps the
Informix type string from `syscolumns` and `sysxtdtypes` in `dataType` and maps
to a Knowledge Catalog `metadataType`:

| In Informix | `dataType` | `metadataType` |
| :-- | :-- | :-- |
| `CHAR`, `VARCHAR`, `NCHAR`, `NVARCHAR`, `LVARCHAR` | `CHAR(N)`, `VARCHAR(N)`, `NCHAR(N)`, `NVARCHAR(N)`, `LVARCHAR(N)` | `STRING` |
| `TEXT`, `CLOB` | `TEXT`, `CLOB` | `STRING` |
| `SMALLINT`, `INTEGER`, `INT8`, `BIGINT`, `SERIAL`, `SERIAL8`, `BIGSERIAL`, `FLOAT`, `SMALLFLOAT`, `DECIMAL`, `MONEY` | Uppercase name | `NUMBER` |
| `BOOLEAN` | `BOOLEAN` | `BOOLEAN` |
| `BYTE`, `BLOB` | `BYTE`, `BLOB` | `STRING` |
| `DATE` | `DATE` | `DATETIME` |
| `DATETIME` | `DATETIME` | `DATETIME` |
| `INTERVAL` | `INTERVAL` | `DATETIME` |
| `SET`, `MULTISET`, `LIST` | `SET`, `MULTISET`, `LIST` | `OTHER` |
| Named `ROW` (`CREATE ROW TYPE`) | Uppercase `sysxtdtypes` name | `OTHER` |
| `DISTINCT` (`CREATE DISTINCT TYPE`) | Uppercase `sysxtdtypes` name | Base type |
| Opaque or UDT (`JSON`, `BSON`, spatial) | Uppercase `sysxtdtypes` name | `OTHER` |
| Unknown `coltype` code | `UNKNOWN(code)` | `OTHER` |

Character types omit `(N)` when `syscolumns.collength` is `0`. A `DISTINCT` type
inherits the `metadataType` of its base type, and a chained `DISTINCT` over an
opaque built-in maps to `OTHER`.

*   **Mode.** `REQUIRED` when Informix sets the `NOT NULL` bit (`0x100` in
    `syscolumns.coltype`), and `NULLABLE` otherwise.
*   **Order.** Columns keep the Informix catalog order (`syscolumns.colno`).
*   **Dotted column names.** Columns are flat, so dots inside a delimited column
    name (for example `col.with.dot`) stay part of the column name.
*   **Omitted fields.** The connector omits columns whose names contain `@` or
    `*`, empty column names, and columns beyond 10,000 in one table or view. The
    connector never renames a column.

### Keys

The `schema` aspect of a table also holds the keys of the table. Views have no
keys.

*   **Primary key.** `primaryKey.fields` lists the primary key columns in table
    column order. A table without a primary key has no `primaryKey`.
*   **Foreign keys.** `foreignKeys` holds one item per foreign key with its
    `name`, the entry name of the target table in `referencedTable`, and
    `fieldMappings` in key order. A table without foreign keys has no
    `foreignKeys`.

    ```json
    {
      "name": "fk_items_order",
      "referencedTable": "projects/PROJECT_NUMBER/locations/LOCATION/entryGroups/ENTRY_GROUP/entries/instance/sales-prod/databases/stores/schemas/informix/tables/orders",
      "fieldMappings": [{"field": "order_id", "referencedField": "id"}]
    }
    ```

*   **Whole-or-nothing key rules.** If the connector omits any primary key
    column from the schema, the connector omits the primary key and sets
    `primary_key_omitted`. If a recipe filter excludes a target table, the
    connector omits that foreign key and records the key in
    `foreign_keys_omitted`. If the connector omits any foreign key column from
    either schema, the connector omits that foreign key too.
*   **Not written.** The extractor does not report constraint enforcement or
    `ON DELETE` actions.

## Metadata that is not imported

The connector does not import these Informix objects and details:

*   System catalog tables (`systables.tabid < 100`) and non-table, non-view
    `systables` entries (synonyms, sequences, external tables), which the
    extractor skips.
*   Databases other than the single database in the recipe.
*   Owners with zero selected tables or views.
*   Stored procedures, functions, triggers, indexes, unique constraints, check
    constraints, column defaults, and descriptions.
*   `DECIMAL` and `MONEY` precision and scale, reserved minimum space on
    `VARCHAR` and `NVARCHAR`, and nested fields of `ROW`, `SET`, `MULTISET`, and
    `LIST` columns.
*   View definitions (`sysviews.viewtext`), view lineage, approximate row counts
    (`systables.nrows`), ownership metadata (`include_ownership: false`,
    although `systables.owner` still names each schema), domains, users, roles,
    and privileges.

## Entries that an import deletes

Each import deletes entries of its entry types in the target entry group that
are absent from the import file (see
[Checks during a run](../README.md#checks-during-a-run)). Plan around two rules:

*   **One entry group and one recipe per database.** Two recipes with the same
    `platform_instance` and entry group overwrite and delete each other's
    entries. Use a separate `platform_instance` and entry group for each
    database on the same server.
*   **Narrow filters delete entries.** If you narrow `schema_pattern`,
    `table_pattern`, or `view_pattern`, the import deletes unmatched entries. If
    you set `include_tables` or `include_views` to `false`, the import also
    deletes those entries.

## Size limits

Knowledge Catalog enforces per-entry limits:

*   **Entry ID, fully qualified name, and resource:** 4,000 characters.
*   **Display name:** 500 characters.
*   **`schema` aspect:** 2 MiB (keys count toward this limit).
*   **`source-metadata` and `sql-access` aspects:** 120 KiB.

If any object exceeds a limit, the connector stops the run and never shortens a
name. Exclude the object with `schema_pattern`, `table_pattern`, or
`view_pattern`.

## Limitations

*   **One database per recipe.** The recipe requires a single `database` name
    and extracts only that database.
*   **Owners act as schemas.** Informix lacks a separate schema catalog object.
    The extractor uses `systables.owner` as the schema name and omits owners
    with no selected tables or views.
*   **Primary key column order.** The extractor marks primary key columns with a
    boolean flag and omits their declared order. For `PRIMARY KEY (b, a)` on a
    table with columns `a, b`, `primaryKey.fields` lists `a, b`.
*   **Filtered foreign key targets.** If a recipe filter excludes a target
    table, the connector omits that foreign key and records it in
    `foreign_keys_omitted` (see [Keys](#keys)). The same rule applies when the
    connector omits a foreign key column.
*   **Proprietary JDBC driver.** You must supply `com.ibm.informix:jdbc` and
    `org.mongodb:bson` via `driver_jar_paths` or set
    `accept_ibm_jdbc_license: true`.
*   **Partial column type detail.** The extractor omits precision and scale for
    `DECIMAL` and `MONEY`, reserved minimum space for `VARCHAR` and `NVARCHAR`,
    and nested fields for `ROW`, `SET`, `MULTISET`, and `LIST` types. Opaque
    types (such as `JSON` and `BSON`) emit `Unmapped Informix column type` and
    map to `OTHER`.
*   **Per-table extractor errors.** If reading columns fails for one table or
    view, the extractor reports `Failed to ingest table` as a warning and skips
    the object. The connector refuses that warning and stops the run so partial
    extractions never delete entries.
*   **View definitions read during extraction.** Even with
    `include_view_lineage: false`, the extractor reads `sysviews.viewtext` for
    selected views and writes `viewProperties` into the extractor output. The
    connector counts `viewProperties` as unused output. If `sysviews` is
    unreadable, the extractor emits a warning that stops the run.
*   **Extractor maturity.** The Informix extractor has alpha support status.
*   **Deletion check coverage.** See [Limitations](../README.md#limitations) in
    the README.
