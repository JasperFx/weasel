# Tables

The `Table` class in `Weasel.Sqlite.Tables` provides full DDL generation, delta detection, and schema migration for SQLite tables.

## Creating a Table

<!-- snippet: sample_sqlite_create_table -->
<a id='snippet-sample_sqlite_create_table'></a>
```cs
var table = new Table("users");
table.AddColumn<int>("id").AsPrimaryKey().AutoIncrement();
table.AddColumn<string>("name").NotNull();
table.AddColumn<string>("email").NotNull();
table.AddColumn("settings", "TEXT"); // raw type
```
<sup><a href='https://github.com/JasperFx/weasel/blob/master/src/DocSamples/SqliteSamples.cs#L38-L44' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_sqlite_create_table' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

## Primary Keys and AUTOINCREMENT

Use `AsPrimaryKey()` and `AutoIncrement()` for `INTEGER PRIMARY KEY AUTOINCREMENT` columns:

<!-- snippet: sample_sqlite_autoincrement -->
<a id='snippet-sample_sqlite_autoincrement'></a>
```cs
var table = new Table("users");
table.AddColumn<int>("id").AsPrimaryKey().AutoIncrement();
```
<sup><a href='https://github.com/JasperFx/weasel/blob/master/src/DocSamples/SqliteSamples.cs#L49-L52' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_sqlite_autoincrement' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

## Generated Columns

SQLite 3.31+ supports `GENERATED ALWAYS AS` columns with `Stored` or `Virtual` types:

<!-- snippet: sample_sqlite_generated_columns -->
<a id='snippet-sample_sqlite_generated_columns'></a>
```cs
var table = new Table("users");
table.AddColumn("email_domain", "TEXT")
    .GeneratedAs("substr(email, instr(email, '@') + 1)", GeneratedColumnType.Stored);
```
<sup><a href='https://github.com/JasperFx/weasel/blob/master/src/DocSamples/SqliteSamples.cs#L57-L61' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_sqlite_generated_columns' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

Generated columns are read back during delta detection, so a table declaring one converges on the second migration run rather than re-adding the column every time. Adding a `Virtual` generated column to an existing table is an `ALTER TABLE ADD COLUMN`; adding a `Stored` one is not — SQLite rejects that outright, so Weasel migrates it through a table recreation instead.

The generation *expression* is not read back from the database (unlike PostgreSQL, where it comes from the catalog). A column is matched on name and type only, so changing the expression of an existing generated column is not detected as a delta and will not migrate on its own.

## Foreign Keys

Foreign keys must be defined inline at table creation. SQLite does not support `ALTER TABLE ADD CONSTRAINT`:

<!-- snippet: sample_sqlite_foreign_keys -->
<a id='snippet-sample_sqlite_foreign_keys'></a>
```cs
var orders = new Table("orders");
orders.AddColumn<int>("id").AsPrimaryKey().AutoIncrement();
orders.AddColumn<int>("user_id").NotNull();

// Define foreign key referencing users table
orders.ForeignKeys.Add(new ForeignKey("fk_orders_user")
{
    ColumnNames = new[] { "user_id" },
    LinkedTable = new SqliteObjectName("users"),
    LinkedNames = new[] { "id" }
});
```
<sup><a href='https://github.com/JasperFx/weasel/blob/master/src/DocSamples/SqliteSamples.cs#L66-L78' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_sqlite_foreign_keys' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

::: warning
Foreign key enforcement is disabled by default in SQLite. Enable it via PRAGMA settings using [SqliteHelper](/sqlite/helper).
:::

## Indexes

Add indexes using `IndexDefinition`, including expression and partial indexes:

<!-- snippet: sample_sqlite_indexes -->
<a id='snippet-sample_sqlite_indexes'></a>
```cs
var table = new Table("users");

// Unique index
var emailIdx = new IndexDefinition("idx_email") { IsUnique = true };
emailIdx.AgainstColumns("email");
table.Indexes.Add(emailIdx);

// Expression index on JSON path
var jsonIdx = new IndexDefinition("idx_settings_theme");
jsonIdx.ForJsonPath("settings", "$.theme");
table.Indexes.Add(jsonIdx);

// Partial index with WHERE clause
var activeIdx = new IndexDefinition("idx_active_users");
activeIdx.AgainstColumns("name");
activeIdx.Predicate = "active = 1";
table.Indexes.Add(activeIdx);
```
<sup><a href='https://github.com/JasperFx/weasel/blob/master/src/DocSamples/SqliteSamples.cs#L83-L101' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_sqlite_indexes' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

## STRICT Mode and WITHOUT ROWID

Enable strict type checking (SQLite 3.37+) or the WITHOUT ROWID optimization:

<!-- snippet: sample_sqlite_strict_and_without_rowid -->
<a id='snippet-sample_sqlite_strict_and_without_rowid'></a>
```cs
var table = new Table("users");
table.StrictTypes = true;   // CREATE TABLE ... (...) STRICT
table.WithoutRowId = true;  // CREATE TABLE ... (...) WITHOUT ROWID
```
<sup><a href='https://github.com/JasperFx/weasel/blob/master/src/DocSamples/SqliteSamples.cs#L106-L110' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_sqlite_strict_and_without_rowid' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

## Schema Support

Tables default to the `main` schema. Use `SqliteObjectName` or `MoveToSchema` for temporary tables:

<!-- snippet: sample_sqlite_schema_support -->
<a id='snippet-sample_sqlite_schema_support'></a>
```cs
// Temporary table
var temp = new Table(new SqliteObjectName("temp", "session_data"));
// DDL: CREATE TABLE IF NOT EXISTS "temp"."session_data" (...)

// Move existing table definition to temp schema
var table = new Table("users");
table.MoveToSchema("temp");
```
<sup><a href='https://github.com/JasperFx/weasel/blob/master/src/DocSamples/SqliteSamples.cs#L115-L123' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_sqlite_schema_support' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

## Delta Detection and Table Recreation

Weasel detects differences between expected and actual schema states. When a change cannot be applied with `ALTER TABLE` (such as adding a constraint or changing a column type), Weasel automatically recreates the table:

1. Create new table with the desired schema
2. Copy data with `INSERT INTO new_table SELECT * FROM old_table`
3. Drop the old table
4. Rename the new table

Supported incremental changes include `ADD COLUMN`, `DROP COLUMN` (3.35+), and `RENAME COLUMN` (3.25+).

An `ADD COLUMN` is incremental only when the column's default is a constant: a number, string or blob literal, `NULL`, `TRUE` or `FALSE`. SQLite refuses `ADD COLUMN` with any other default, such as `CURRENT_TIMESTAMP` or `(datetime('now'))`, once the table has rows, so Weasel adds such a column by recreating the table. The copy leaves the new column out, so every existing row gets the default evaluated for it, and the default stays on the column for later inserts.

### What a recreation keeps that the model does not declare

The new table is built from the model, so a recreation leaves out whatever the model does not declare, just as the incremental path would drop it. The table's triggers are always put back, and so are:

- **An index named in `IgnoredIndexes`**, on any table, from the `CREATE INDEX` statement SQLite stored for it.
- **Everything undeclared on an `AddOnlyMigrations` table** (the default for a table mapped from an EF Core model):
  - a column and its rows, from its definition in the stored `CREATE TABLE` text, so its collation, `CHECK`, `DEFAULT`, generation expression and inline `REFERENCES` come back as they were
  - an index, from its stored `CREATE INDEX` statement
  - a foreign key, unless the model declares one over the same columns to the same table under another name; SQLite never addresses a foreign key by name, so that is the same constraint
  - a `UNIQUE` or `CHECK` table constraint, which the SQLite model cannot declare

An `AddOnlyMigrations` table whose primary key includes a column the model does not declare is refused instead: the key is the model's to declare. The migration throws `SchemaMigrationException` naming the column, before any statement runs.
