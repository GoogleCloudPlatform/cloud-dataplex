# Import metadata from IBM Db2

Import metadata from an IBM Db2 database into Knowledge Catalog with the
Knowledge Catalog connector. An import creates entries for the server (the
*source instance* in the [README](../README.md)) and the recipe database. The
import also creates one entry per schema and one entry per table or view. Every
table and view entry carries a `schema` aspect and a `sql-access` aspect. The
[README](../README.md) covers Google Cloud prerequisites, CLI flags, and run
checks shared across all sources.

The connector extracts metadata with the IBM Db2 source of the open-source
DataHub ingestion library, called *the extractor* on this page. Settings under
`source.config` in the recipe belong to that source. See
[Extractor](../README.md#extractor) in the README for version pins, recipe
limits, output files, and network behavior.

## Before you begin

*   **Google Cloud prerequisites.** Complete
    [Before you begin](../README.md#before-you-begin) in the README.
*   **Supported host platform.** Run the connector on x86-64 Linux
    (`glibc >= 2.34`) or macOS. On ARM Linux, pip skips `ibm_db_sa` and `ibm_db`
    via environment markers, so extraction fails at runtime. The `db2+pyodbc`
    and `db2+pyodbc400` schemes also require system `unixODBC` (`libodbc.so.2`)
    and an IBM ODBC driver in `odbcinst.ini`.
*   **Network access.** Allow outbound TCP traffic from the connector host to
    the Db2 server TLS port (usually `50001`).
*   **Driver and license terms.** The `db2` extra installs `ibm_db_sa`,
    `ibm_db`, and `pyodbc`. When you install `ibm_db`, pip downloads the IBM
    Data Server Driver (`clidriver`) under IBM terms. Connections to Db2 LUW
    need no separate client license. Connections to Db2 for z/OS or IBM i
    require an IBM Db2 Connect license file in
    `site-packages/clidriver/license/` inside your virtual environment.
*   **Read-only Db2 user.** Create or pick a Db2 user with `CONNECT` privilege
    on the target database. On restrictive Db2 LUW databases, also grant
    `SELECT` on the `SYSCAT` catalog views (`SYSCAT.SCHEMATA`, `SYSCAT.TABLES`,
    `SYSCAT.COLUMNS`, `SYSCAT.VIEWS`, `SYSCAT.TABCONST`, `SYSCAT.KEYCOLUSE`,
    `SYSCAT.REFERENCES`, `SYSCAT.INDEXES`, and `SYSCAT.INDEXCOLUSE`). Db2 for
    z/OS uses `SYSIBM.*` catalog views, and Db2 for IBM i uses `QSYS2.*`. The
    extractor reads only catalog metadata and does not query table rows.

## Install the connector

Install the connector with the IBM Db2 extra in an isolated, ephemeral Python
virtual environment or container, pinned to a signed release tag (replace `TAG`
with the latest `kc-connector-v*` release tag, for example
`kc-connector-v0.1.0`). For details, see
[Install the connector](../README.md#install-the-connector) in the README.

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install 'kc-connector[db2] @ git+https://github.com/GoogleCloudPlatform/cloud-dataplex.git@TAG#subdirectory=managed-connectivity/kc-connector'
```

## Configure the recipe

1.  Copy the bundled recipe template,
    [db2.yaml](../kc_connector/recipes/db2.yaml), to `recipe.yaml`:

    ```bash
    cp "$(python3 -c 'import kc_connector; print(kc_connector.__path__[0])')/recipes/db2.yaml" recipe.yaml
    ```

1.  Edit `recipe.yaml` and review every value marked `CHANGE`.

1.  Export connection values into environment variables. Never write passwords
    into `recipe.yaml`. If any variable is unset, the connector stops before a
    connection opens.

    ```bash
    export DB2_HOST='HOST:50001'
    export DB2_USER='USER'
    export DB2_PASSWORD='PASSWORD'
    ```

1.  Set `uri_args.SSLServerCertificate` in `recipe.yaml` to an absolute path for
    your Db2 CA certificate. If a system-trusted CA signs the server
    certificate, delete `SSLServerCertificate` and keep `Security: SSL`. For
    local tests without TLS, delete the `uri_args` block and set `DB2_HOST` to
    `HOST:50000`.

### Key recipe settings

| Setting | Purpose | Template value |
| :-- | :-- | :-- |
| `host_port` | Db2 host and port (`HOST:PORT`). | `${DB2_HOST}` |
| `scheme` | SQLAlchemy driver scheme (`db2` for `ibm_db_sa` CLI, `db2+pyodbc`, or `db2+pyodbc400`). The `pyodbc` schemes require system `unixODBC` and `odbcinst.ini`. | `db2` |
| `database` | Required Db2 database name. One recipe extracts one database. | `SALES` |
| `username`, `password` | Db2 credentials from environment variables. | `${DB2_USER}`, `${DB2_PASSWORD}` |
| `uri_args` | TLS and driver parameters (`Security: SSL` and an absolute `SSLServerCertificate` path). Delete only for local tests. | `Security: SSL`, `SSLServerCertificate: /path/to/db2-ca.arm` |
| `platform_instance` | Required logical name for this database deployment (not a host name). Must match `^[a-z0-9][a-z0-9_-]{0,62}$`. Use one `platform_instance` and entry group per database, and do not change it after the first import. | `sales-prod` |
| `schema_pattern.allow`, `schema_pattern.deny`, `schema_pattern.ignoreCase` | Regular expressions matched against bare schema names with exact case (`ignoreCase: false`). `^SYS.*$` denies uppercase built-in `SYS*` schemas without skipping delimited lowercase user schemas. | `allow: [".*"]`, `deny: ["^NULLID$", "^SQLJ$", "^SYS.*$", "^QSYS2$"]`, `ignoreCase: false` |
| `table_pattern.allow`, `table_pattern.deny` | Regular expressions matched against `DATABASE.SCHEMA.TABLE` (`ignoreCase: true`), for example `'^SALES\.APP\.ORDERS$'` (write `\\.` in double quotes). | `allow: [".*"]`, `deny: []` |
| `view_pattern.allow`, `view_pattern.deny` | Regular expressions matched against `DATABASE.SCHEMA.VIEW` (`ignoreCase: true`). Delete `view_pattern` to inherit `table_pattern`. | `allow: [".*"]`, `deny: []` |
| `include_tables`, `include_views` | Booleans that include or exclude base tables and views. | `true`, `true` |

**Immutable `platform_instance`.** If you change `platform_instance` after an
import, the connector stops because the target entry group holds entries for the
earlier name.

**Pattern rules.** `schema_pattern`, `table_pattern`, and `view_pattern` match
at the left edge of the text. The template sets `ignoreCase: false` on
`schema_pattern` for exact case matches, and `table_pattern` and `view_pattern`
default to `ignoreCase: true`. End a pattern with `$` to match an exact name
(for example `^SALES\.APP\.ORDERS$`).

**Recipe checks.** Before a connection opens, the connector checks these rules
and stops if any rule fails. Every boolean setting below requires a YAML boolean
(`true` or `false`), not a string, number, or `null`:

*   `include_view_lineage` and `include_stored_procedures` must equal `false`.
    The extractor defaults both to `true`, and the connector does not import
    lineage or stored procedures.
*   `profiling.enabled`, `classification.enabled`, `convert_urns_to_lowercase`,
    and `stateful_ingestion.enabled` must equal `false` or stay unset.
*   `domain` must stay unset.
*   `include_tables` and `include_views` must equal `true` or `false` when set.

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

IBM Db2 adds no source flags. See
[Run the connector](../README.md#run-the-connector) in the README for all flags
and exit codes.

### Extractor warnings and empty results

The connector accepts zero extractor warnings for IBM Db2. Any warning stops the
run so a partial extraction never deletes entries (except the shared zero-record
`No metadata was produced by the source` rule in the README). Unmapped Db2
column types log at `INFO` level rather than `WARN` and do not stop the run.

**Empty databases and filters.** Even when no schemas match the recipe filters,
the extractor emits the `Database` container entry. The import file then holds
the instance and database entries, so `--allow-empty` does not apply. On a
populated entry group, the deletion check stops the run when deletions exceed
`--max-delete-percent`.

### Example output

Output of the upload-and-import command for one database (`SALES`), three
schemas (`ANALYTICS`, `APP`, and `EMPTY_SCHEMA`), seven tables, and two views
into an empty entry group (names are placeholders):

```text
reading the recipe recipe.yaml
recipe: source db2, platform_instance sales-prod
reading the target entry group projects/PROJECT/locations/LOCATION/entryGroups/ENTRY_GROUP
credentials: Application Default Credentials
target: 0 existing entries of the import job's entry types; none is of another source instance
running the extraction
extraction: 70 records for 13 entities, no failure
extractor output not used: 13 x browsePathsV2, 13 x status, 2 x viewProperties
schema fields left out, because Knowledge Catalog rejects their names or takes no more than 10,000 fields in one schema: 2
conversion: 14 entries
deletion check: the import deletes none of the 0 existing entries
wrote the import file NAME.jsonl (14 entries)
uploading the import file to gs://BUCKET/db2/sales-prod/TIMESTAMP/NAME.jsonl
starting the import job JOB_ID
to see the state of the import job, run:
  gcloud dataplex metadata-jobs describe JOB_ID \
    --project=PROJECT \
    --location=LOCATION
import job started, not finished: projects/PROJECT/locations/LOCATION/metadataJobs/JOB_ID. Whether it succeeds shows in its state.
```

## Imported entries

Examples below use table `ORDERS` and view `OPEN_ORDERS` in schema `APP` of
database `SALES`, with `platform_instance: sales-prod`.

| IBM Db2 object | Entry type | Entry ID | Fully qualified name |
| :-- | :-- | :-- | :-- |
| Server | `database-instance` | `instance/sales-prod` | `db2:sales-prod` |
| Database | `database-database` | `instance/sales-prod/databases/SALES` | `db2:sales-prod.SALES` |
| Schema | `database-schema` | `instance/sales-prod/databases/SALES/schemas/APP` | `db2:sales-prod.SALES.APP` |
| Table | `database-table` | `instance/sales-prod/databases/SALES/schemas/APP/tables/ORDERS` | `db2:sales-prod.SALES.APP.ORDERS` |
| View | `database-view` | `instance/sales-prod/databases/SALES/schemas/APP/views/OPEN_ORDERS` | `db2:sales-prod.SALES.APP.OPEN_ORDERS` |

One recipe extracts one database, and the extractor converts the database name
to upper case. The extractor emits empty schemas when `schema_pattern` matches
them. Tables and views share one four-segment fully qualified name format
without a subtype.

*   **Entry ID.** The connector keeps ASCII letters, digits, `.`, `_`, and `-`
    in database, schema, table, and view names. The connector encodes every
    other character as UTF-8 bytes with `~` and two uppercase hex digits (`a/b`
    becomes `a~2Fb`), and never rewrites `platform_instance`.
*   **Fully qualified name.** The connector wraps any segment with `.`, `:`, a
    backtick, or whitespace in backticks and doubles embedded backticks
    (`ORDERS.V2` becomes `` db2:sales-prod.SALES.APP.`ORDERS.V2` ``).
*   **Entry source.** `system` is `IBM_DB2`. `displayName` keeps the IBM Db2
    name (`platform_instance` for the server, and upper case for the database).
    `resource` follows the hierarchy with the project from `--entry-group`:
    `projects/PROJECT/instances/sales-prod` for the server and
    `projects/PROJECT/instances/sales-prod/databases/SALES/schemas/APP/tables/ORDERS`
    for a table (`/views/` for a view), with the database upper-cased and the
    other names unchanged.

### Find an imported entry

Every imported entry carries a full Knowledge Catalog resource name:

```text
projects/PROJECT/locations/LOCATION/entryGroups/ENTRY_GROUP/entries/ENTRY_ID
```

For table `ORDERS` in schema `APP` of database `SALES`, the resource name is:

```text
projects/PROJECT/locations/LOCATION/entryGroups/ENTRY_GROUP/entries/instance/sales-prod/databases/SALES/schemas/APP/tables/ORDERS
```

The `name` field in the import file uses this form with the project number in
place of the project ID. You can pass it verbatim to
`projects.locations.lookupEntry` (in the `entry` query parameter) or
`projects.locations.entryGroups.entries.get` with no URL encoding. Both project
ID and project number work. For `entries.get`, keep the `/` characters in the
entry ID literal because percent-encoding them (`%2F`) returns `404`.

The `gcloud dataplex` commands below are optional helpers that require the
gcloud CLI and an active gcloud account (for example from `gcloud auth login`),
not Application Default Credentials.

Look up the entry with `gcloud`:

```bash
gcloud dataplex entries lookup \
  instance/sales-prod/databases/SALES/schemas/APP/tables/ORDERS \
  --entry-group=ENTRY_GROUP \
  --location=LOCATION \
  --project=PROJECT \
  --view=all
```

You can also pass the full resource name directly as the positional argument
without `--entry-group`, `--location`, or `--project`.

Alternatively, call `projects.locations.lookupEntry` with Application Default
Credentials (requires the gcloud CLI to print the access token):

```bash
curl -H "Authorization: Bearer $(gcloud auth application-default print-access-token)" \
  "https://dataplex.googleapis.com/v1/projects/PROJECT/locations/LOCATION:lookupEntry?entry=projects/PROJECT/locations/LOCATION/entryGroups/ENTRY_GROUP/entries/instance/sales-prod/databases/SALES/schemas/APP/tables/ORDERS&view=ALL"
```

If your Application Default Credentials are end-user credentials from
`gcloud auth application-default login`, add `-H "X-Goog-User-Project: PROJECT"`
when the API requests a quota project. Without `--view=all` or `&view=ALL`,
`lookupEntry` omits the columns and keys of a table or view.

Search by fully qualified name when you do not know the entry ID. Keep the
double quotes around the fully qualified name and single quotes around the query
so backticked or spaced names work:

```bash
gcloud dataplex entries search \
  'fully_qualified_name="db2:sales-prod.SALES.APP.ORDERS"' \
  --project=PROJECT \
  --scope=projects/PROJECT
```

Search requires `dataplex.projects.search` on `PROJECT`. Dataplex Catalog Viewer
(`roles/dataplex.catalogViewer`) grants that permission on the project. Dataplex
Entry and EntryLink Owner (`roles/dataplex.entryOwner`) also grants it when set
on the project rather than only on the entry group.

Common `lookupEntry` pitfalls:

*   **Match the entry group location in the request path.** Calling
    `projects/PROJECT/locations/global:lookupEntry` returns `400`. Use the
    `LOCATION` of the entry group.
*   **Pass the full entry resource name.** Passing `entrySource.resource`
    (`projects/PROJECT/instances/sales-prod/databases/SALES/schemas/APP/tables/ORDERS`),
    the display name (`ORDERS`), the entry ID alone
    (`instance/sales-prod/databases/SALES/schemas/APP/tables/ORDERS`), or the
    fully qualified name (`db2:sales-prod.SALES.APP.ORDERS`) returns `400`.

### Properties

Knowledge Catalog stores entry metadata in *aspects*. Every entry has a
`source-metadata` aspect with `system: IBM_DB2` and a `nativeType` (`SERVER`,
`DATABASE`, `SCHEMA`, `TABLE`, or `VIEW`). Table and view entries also carry the
`schema` aspect and the `sql-access` aspect (`dialect: IBM Db2`).

The connector writes no properties from the extractor. Server entries carry no
`source-metadata` properties. Database and schema entries carry
`description_omitted_chars` only when an entry description exceeds 2,000 UTF-16
code units. Table and view entries carry these string properties:

| Property | Entry | Value | When present |
| :-- | :-- | :-- | :-- |
| `schema_fields_omitted` | Table, View | Count of omitted columns plus names (`2 (PRICE*USD, EMAIL@HOME)`), or `0` if none. Writes only the count if the full string exceeds 4,096 UTF-8 bytes. | Always. |
| `primary_key_omitted` | Table | `true`: the table has a primary key, and the connector omits it when a key column stays out of `schema` (see [Keys](#keys)). | When omitted. |
| `foreign_keys_omitted` | Table | Count of omitted foreign keys plus names when all keys carry names and fit in 4,096 UTF-8 bytes (`1 (FK_ORDERS_CUSTOMER)`). | When omitted. |
| `description_omitted_chars` | Database, Schema, Table, View | UTF-16 code-unit count of an entry description over 2,000 units (does not apply to column descriptions). | When omitted. |

### Fields and types

Table and view columns appear in the `schema` aspect. The extractor reflects
columns through SQLAlchemy and `ibm_db_sa` (`>=0.4.4,<0.5.0`, tested with
`0.4.4`) and emits `nativeDataType` plus type classes. The connector writes
`nativeDataType` into `dataType` and maps each column to a `metadataType`
matching managed Cloud SQL and AlloyDB connectors:

| In IBM Db2 | `dataType` | `metadataType` |
| :-- | :-- | :-- |
| `SMALLINT`, `INTEGER`, `BIGINT`, `DECIMAL`, `REAL`, `DOUBLE` | `SMALLINT`, `INT`, `BIGINT`, `DECIMAL(p, s)`, `REAL`, `DOUBLE` | `NUMBER` |
| `BOOLEAN` | `BOOLEAN` | `BOOLEAN` |
| `CHAR`, `VARCHAR`, `CLOB`, `GRAPHIC`, `VARGRAPHIC`, `DBCLOB`, `XML` | `CHAR(n)`, `VARCHAR(n)`, `CLOB`, `GRAPHIC(n)`, `VARGRAPHIC(n)`, `DBCLOB(1M)`, `XML` | `STRING` |
| `CHAR FOR BIT DATA`, `VARCHAR FOR BIT DATA`, `BLOB` | `CHAR(n)`, `VARCHAR(n)`, `BLOB(1M)` | `STRING` |
| `DATE`, `TIME`, `TIMESTAMP`, `TIMESTAMP(p)` | `DATE`, `TIME`, `TIMESTAMP` (precision `(p)` omitted) | `DATETIME` |
| `DECFLOAT`, `BINARY`, `VARBINARY`, `LONG VARCHAR`, `LONG VARGRAPHIC` | `"null"` (string) | `OTHER` |

*   **Mode.** `REQUIRED` when Db2 reports `NOT NULL`, `REPEATED` for array
    columns (`metadataType: OTHER`), and `NULLABLE` otherwise. Because Db2
    records column nullability for views in `SYSCAT.COLUMNS`, view columns also
    preserve `REQUIRED` and `NULLABLE`.
*   **Order.** Columns keep the order returned by the extractor.
*   **Comments.** Table, view, and column `REMARKS` become entry and field
    descriptions.
*   **Dotted column names.** Columns are flat, so dots inside a delimited column
    name (for example `ORDER.DATE`) stay part of the column name.
*   **Omitted fields.** The connector omits columns whose names contain `@` or
    `*`, empty column names, and columns beyond 10,000 in one table or view. The
    connector never renames a column.

### Keys

The `schema` aspect of a table also holds the primary key and foreign keys of
the table. Views carry no keys.

*   **Primary key.** `primaryKey.fields` lists the primary key columns in table
    column order (see [Limitations](#limitations)). Tables without a primary key
    omit `primaryKey`.
*   **Foreign keys.** `foreignKeys` lists one item per foreign key: its `name`
    (when reported), the target entry resource name in `referencedTable`, and
    each column pair in `fieldMappings` in key order. Cross-schema foreign keys
    appear when the target table is in the same import. Tables without foreign
    keys omit `foreignKeys`.

    ```json
    {
      "name": "FK_ORDERS_CUSTOMER",
      "referencedTable": "projects/PROJECT_NUMBER/locations/LOCATION/entryGroups/ENTRY_GROUP/entries/instance/sales-prod/databases/SALES/schemas/APP/tables/CUSTOMERS",
      "fieldMappings": [{"field": "CUSTOMER_ID", "referencedField": "CUSTOMER_ID"}]
    }
    ```

*   **Whole-or-nothing keys.** The connector omits the primary key and sets
    `primary_key_omitted: "true"` if `schema` excludes any key column. The
    connector omits a foreign key and counts it in `foreign_keys_omitted` when
    the import excludes the target table (filtered out or unreadable). It also
    omits a foreign key when `schema` excludes any key column on either table.

*   **Not written.** Unique constraints, check constraints, and foreign key
    `ON UPDATE` or `ON DELETE` actions do not appear in extractor output.

## Metadata that is not imported

The connector does not import these IBM Db2 objects and details:

*   Built-in system schemas (`NULLID`, `SQLJ`, `SYSCAT`, `SYSFUN`, `SYSIBM`,
    `SYSIBMADM`, `SYSIBMINTERNAL`, `SYSIBMTS`, `SYSPROC`, `SYSPUBLIC`,
    `SYSSTAT`, `SYSTOOLS`, and `QSYS2`), which the profile skips
    case-sensitively even if a recipe clears `schema_pattern.deny`. The
    template's `^SYS.*$` regex uses `ignoreCase: false` to skip uppercase
    built-in `SYS*` schemas without dropping delimited lowercase user schemas.
*   Databases other than the single database in the recipe.
*   Stored procedures (which the recipe must switch off with
    `include_stored_procedures: false`).
*   User-defined functions, triggers, sequences, aliases, nicknames, and
    materialized query tables.
*   Indexes, unique constraints, check constraints, foreign key `ON UPDATE` and
    `ON DELETE` actions, and table partitions.
*   View SQL definitions, view lineage, column-level lineage, data profiling,
    and classification results.
*   Users, roles, privileges, owners, tags, creation times, update times, row
    counts, and storage sizes.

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
*   **Entry description:** 2,000 UTF-16 code units. The connector omits longer
    entry descriptions and records the count in `description_omitted_chars`.
    Column descriptions do not use this check.
*   **`schema` aspect:** 2 MiB (table keys count towards this limit).
*   **`source-metadata` and `sql-access` aspects:** 120 KiB.

If any object exceeds a hard limit, the connector stops the run and never
shortens a name. Exclude the object with `schema_pattern`, `table_pattern`, or
`view_pattern`.

## Limitations

*   **Primary key column order follows table order.** The extractor marks
    primary key columns without their ordinal inside a composite key. For
    `PRIMARY KEY (B, A)` on columns `A, B`, `primaryKey.fields` lists `A, B`.
*   **Filters can omit foreign keys.** A recipe filter or missing catalog
    privilege can exclude a referenced table. The connector then omits every
    foreign key to that table and records the count in `foreign_keys_omitted`
    (see [Keys](#keys)).
*   **Supported platforms.** The extractor runs only on x86-64 Linux
    (`glibc >= 2.34`) or macOS. On ARM Linux, pip skips `ibm_db_sa` and
    `ibm_db`, so extraction fails at runtime.
*   **IBM Db2 Connect license for z/OS and IBM i.** `ibm_db` connects directly
    to Db2 LUW. Connections to Db2 for z/OS or Db2 for IBM i require a licensed
    IBM Db2 Connect client file installed into
    `site-packages/clidriver/license/`.
*   **One database per recipe.** The recipe requires one `database` name, and
    the extractor converts that name to upper case.
*   **`ibm_db_sa` column type limits.** Tested with `ibm_db_sa` `0.4.4`, the
    dialect does not map `DECFLOAT`, `BINARY`, `VARBINARY`, `LONG VARCHAR`, or
    `LONG VARGRAPHIC`, so those columns emit string `dataType: "null"` and
    `metadataType: OTHER`. The dialect also ignores `CODEPAGE=0`, so
    `CHAR FOR BIT DATA` and `VARCHAR FOR BIT DATA` appear with
    `metadataType: STRING`, and `TIMESTAMP(p)` omits `(p)`.
*   **Inoperative views.** `ibm_db_sa` reads view columns from `SYSCAT.COLUMNS`,
    so an inoperative view (`SYSCAT.VIEWS.VALID='N'`) still reflects columns
    without extractor warnings.
*   **View definitions read during extraction.** Even with
    `include_view_lineage: false`, the extractor writes view SQL into
    `viewProperties` and `datasetProperties.customProperties.view_definition` in
    the extractor output. The connector discards both and counts `viewProperties`
    as unused output.
*   **Extractor maturity.** The IBM Db2 extractor has alpha support status.
*   **Deletion check coverage.** See [Limitations](../README.md#limitations) in
    the README.
