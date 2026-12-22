# Tables

The `Table` class in `Weasel.SqlServer.Tables` provides a fluent API for defining SQL Server tables, including columns, primary keys, foreign keys, indexes, and partitioning.

## Defining a Table

<!-- snippet: sample_ss_define_table -->
<a id='snippet-sample_ss_define_table'></a>
```cs
var table = new Table("dbo.users");

table.AddColumn<int>("id").AsPrimaryKey().AutoIncrement();
table.AddColumn<string>("name").NotNull();
table.AddColumn<string>("email").NotNull().AddIndex(idx => idx.IsUnique = true);
table.AddColumn<DateTime>("created_at").DefaultValueByExpression("GETUTCDATE()");
```
<sup><a href='https://github.com/JasperFx/weasel/blob/master/src/DocSamples/SqlServerSamples.cs#L54-L61' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_ss_define_table' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

## Column Configuration

The `AddColumn` method returns a `ColumnExpression` with a fluent API:

- `AsPrimaryKey()` -- marks the column as part of the primary key
- `AutoNumber()` -- adds IDENTITY to the column
- `NotNull()` / `AllowNulls()` -- controls nullability
- `DefaultValue(value)` -- sets a default value (int, long, double, or string)
- `DefaultValueByExpression(expr)` -- sets a default using a SQL expression
- `DefaultValueFromSequence(sequence)` -- default from a named sequence
- `AddIndex(configure?)` -- adds an index on this column
- `ForeignKeyTo(table, column)` -- adds a foreign key constraint
- `ComputedAs(expression, persisted?)` -- makes this a computed column

## Computed Columns

SQL Server computed columns (`[name] AS (expression) [PERSISTED]`) derive their type from the expression — the declared column type is not emitted. The expression and PERSISTED flag are read back from `sys.computed_columns` by `FetchExisting`, and participate in delta detection with canonicalized expression comparison — changing either migrates the column with a lossless drop and re-add (the data is derived). Computed columns the model does not declare are left untouched.

<!-- snippet: sample_ss_computed_columns -->
<a id='snippet-sample_ss_computed_columns'></a>
```cs
var table = new Table("dbo.people");

table.AddColumn<string>("first_name");
table.AddColumn<string>("last_name");

// [full_name] AS (first_name + ' ' + last_name) — the declared type
// is not emitted; SQL Server derives it from the expression
table.AddColumn<string>("full_name")
    .ComputedAs("first_name + ' ' + last_name");

// PERSISTED computed columns are stored on disk and indexable
table.AddColumn<int>("name_length")
    .ComputedAs("len(first_name) + len(last_name)", persisted: true);
```
<sup><a href='https://github.com/JasperFx/weasel/blob/master/src/DocSamples/SqlServerSamples.cs#L66-L80' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_ss_computed_columns' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

## Foreign Keys

<!-- snippet: sample_ss_foreign_keys -->
<a id='snippet-sample_ss_foreign_keys'></a>
```cs
var orders = new Table("dbo.orders");
orders.AddColumn<int>("id").AsPrimaryKey().AutoIncrement();
orders.AddColumn<int>("user_id").NotNull()
    .ForeignKeyTo("dbo.users", "id", onDelete: Weasel.SqlServer.CascadeAction.Cascade);
orders.AddColumn<decimal>("total").NotNull();
```
<sup><a href='https://github.com/JasperFx/weasel/blob/master/src/DocSamples/SqlServerSamples.cs#L85-L91' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_ss_foreign_keys' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

`ALTER TABLE ... ADD CONSTRAINT` has no `IF NOT EXISTS` of its own, so the generated DDL is guarded
by an `OBJECT_ID` lookup for a constraint (`N'F'`) of that name in the table's schema:

```sql
IF OBJECT_ID(N'dbo.fkey_orders_user_id', N'F') IS NULL
ALTER TABLE dbo.orders
ADD CONSTRAINT fkey_orders_user_id FOREIGN KEY(user_id)
 REFERENCES dbo.users(id) ON DELETE CASCADE;
```

## Indexes

<!-- snippet: sample_ss_indexes -->
<a id='snippet-sample_ss_indexes'></a>
```cs
var index = new IndexDefinition("ix_users_email")
{
    Columns = new[] { "email" },
    IsUnique = true,
    IsClustered = false,
    Predicate = "email IS NOT NULL"  // filtered index
};
table.Indexes.Add(index);
```
<sup><a href='https://github.com/JasperFx/weasel/blob/master/src/DocSamples/SqlServerSamples.cs#L98-L107' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_ss_indexes' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

Indexes support `IncludedColumns`, `FillFactor`, `SortOrder`, and `IsClustered` properties.

`CREATE INDEX` is likewise guarded, by a `sys.indexes` lookup for an index of that name on that
table. `sys.indexes` rather than `OBJECT_ID` because an index name is unique per table, not per
schema:

```sql
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'ix_users_email' AND object_id = OBJECT_ID(N'dbo.users'))
    CREATE UNIQUE INDEX ix_users_email ON dbo.users (email) WHERE email IS NOT NULL;
```

The matching drop is `DROP INDEX IF EXISTS`, so both halves of a migration can be replayed. Both
forms, and the `CREATE OR ALTER` used for procedures, need SQL Server 2016 SP1 or later. See
[batch separators and re-runnable scripts](/sqlserver/#batch-separators-and-re-runnable-scripts).

Changes to a table that already exists are guarded the same way. A new column is added only when
`COL_LENGTH` finds no column of that name, a dropped column uses `DROP COLUMN IF EXISTS`, and
primary keys and check constraints are looked up by name before they are added:

```sql
IF COL_LENGTH(N'dbo.users', N'nickname') IS NULL
    alter table dbo.users add nickname varchar(100) NULL;
```

### Building an index online

An offline index build makes the table's writers wait until it finishes. On a large table that can be
seconds. Set `IsOnline` to build the index with `WITH (ONLINE = ON)` instead:

```cs
table.Indexes.Add(new IndexDefinition("ix_users_email")
{
    Columns = new[] { "email" },
    IsOnline = true
});
```

Only Enterprise and Developer editions, Azure SQL Database, Azure SQL Managed Instance and Azure SQL
Edge have online index operations. Any other edition refuses `ONLINE = ON` when it compiles the
batch. So Weasel checks the edition when the script runs, and builds the index offline on the other
editions. The online build goes through `EXEC`, because only dynamic SQL is compiled after the check:

```sql
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'ix_users_email' AND object_id = OBJECT_ID(N'dbo.users'))
BEGIN
    -- ONLINE = ON needs Enterprise or Developer edition, Azure SQL Database, Azure SQL Managed Instance or Azure SQL Edge.
    -- On any other edition the index is built offline, and the table's writers wait while it builds.
    IF CAST(SERVERPROPERTY('EngineEdition') AS int) IN (3, 5, 8, 9)
        EXEC(N'CREATE INDEX ix_users_email ON dbo.users (email) WITH (ONLINE = ON);');
    ELSE
        CREATE INDEX ix_users_email ON dbo.users (email);
END
```

The same script therefore works on every edition, including a patch script written now and applied
to another server later. `IsOnline` says how the index is built, not what it is. SQL Server does not
record it, so delta detection treats an online and an offline build of the same index as equal, and
turning it on or off never causes a migration. A `JsonIndexDefinition` refuses it.

## Delta Detection

Compare the expected table definition against the actual database state:

<!-- snippet: sample_ss_delta_detection -->
<a id='snippet-sample_ss_delta_detection'></a>
```cs
await using var conn = new SqlConnection(connectionString);
await conn.OpenAsync();

var delta = await table.FindDeltaAsync(conn);
// delta.Difference is None, Create, Update, or Recreate
```
<sup><a href='https://github.com/JasperFx/weasel/blob/master/src/DocSamples/SqlServerSamples.cs#L115-L121' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_ss_delta_detection' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

## Generating DDL

<!-- snippet: sample_ss_generate_ddl -->
<a id='snippet-sample_ss_generate_ddl'></a>
```cs
var migrator = new SqlServerMigrator();
var writer = new StringWriter();
table.WriteCreateStatement(migrator, writer);
Console.WriteLine(writer.ToString());
```
<sup><a href='https://github.com/JasperFx/weasel/blob/master/src/DocSamples/SqlServerSamples.cs#L157-L162' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_ss_generate_ddl' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->
