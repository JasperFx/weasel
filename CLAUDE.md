# CLAUDE.md - Weasel Project Guide

## What is Weasel?

Weasel is a low-level database abstraction and schema migration library for .NET, extracted from the [Marten](https://martendb.io) project. It provides a unified API for managing database schemas across PostgreSQL, SQL Server, Oracle, and SQLite.

**Core Capabilities:**
- Programmatic definition of database objects (tables, sequences, functions, stored procedures)
- Schema migrations with delta detection (what changed between expected and actual state)
- DDL generation and validation
- Multi-tenancy support
- CLI tools for migrations

## Technology Stack

- **Language:** C# 13.0 / .NET 10.0, 11.0
- **Nullable Reference Types:** Enabled (required throughout)
- **PostgreSQL:** Npgsql driver with NetTopologySuite support
- **SQL Server:** Microsoft.Data.SqlClient
- **Oracle:** Oracle.ManagedDataAccess.Core
- **SQLite:** Microsoft.Data.Sqlite with JSON1 extension support
- **Firebird:** FirebirdSql.Data.FirebirdClient, for Firebird 3, 4 and 5
- **Testing:** xUnit v3, Shouldly, NSubstitute. Test projects import
  `Tests.Build.props` for the shared runner packages and `OutputType=Exe`
  (required by v3), rather than declaring them individually.
- **Build:** Nuke.Build

## Project Structure

```
src/
├── Weasel.Core/              # Core abstractions (ISchemaObject, Migrator, SchemaMigration)
│   ├── Migrations/           # Migration infrastructure (IDatabase interface)
│   ├── CommandLine/          # CLI tools
│   └── MultiTenancy/         # Multi-tenant support
├── Weasel.Postgresql/        # PostgreSQL implementation
│   ├── Tables/               # Table handling with partitioning
│   │   └── Partitioning/     # Hash, Range, List partition strategies
│   └── Functions/            # PL/pgSQL function support
├── Weasel.SqlServer/         # SQL Server implementation
│   ├── Tables/               # Table handling
│   ├── Procedures/           # Stored procedure support
│   └── Functions/            # T-SQL function support
├── Weasel.Oracle/            # Oracle implementation
│   └── Tables/               # Table handling with Oracle-specific features
├── Weasel.Sqlite/            # SQLite implementation (NEW!)
│   └── Tables/               # Table handling with JSON support
├── Weasel.Firebird/          # Firebird 3, 4 and 5 implementation
│   ├── Tables/               # Guarded table DDL, computed columns
│   ├── Views/                # CREATE OR ALTER views
│   ├── Functions/            # PSQL functions
│   ├── Procedures/           # PSQL stored procedures
│   └── Triggers/             # PSQL triggers
├── Weasel.EntityFrameworkCore/ # EF Core bridge: DbContext -> Weasel mapping,
│   │                         #   EF migration file generation (translation layer,
│   │                         #   emitter, snapshot differ, db-ef-migration CLI)
│   └── CommandLine/          # db-ef-migration add | script | baseline
└── *Tests/                   # Test projects for each library
```

## Build Commands

```bash
# Restore and build
dotnet restore
dotnet build

# Build release
dotnet build -c Release

# Using Nuke build scripts
./build.sh          # Unix/macOS
.\build.ps1         # Windows PowerShell
```

## Test Commands

```bash
# Run all tests
dotnet test

# Run specific test projects
dotnet test src/Weasel.Core.Tests/Weasel.Core.Tests.csproj
dotnet test src/Weasel.Postgresql.Tests/Weasel.Postgresql.Tests.csproj
dotnet test src/Weasel.SqlServer.Tests/Weasel.SqlServer.Tests.csproj
dotnet test src/Weasel.Sqlite.Tests/Weasel.Sqlite.Tests.csproj

# Target specific framework
dotnet test --framework net10.0
```

**Database Setup for Integration Tests:**
```bash
docker compose up  # For PostgreSQL, SQL Server, Oracle
# SQLite tests require no setup - they use in-memory or temporary databases
```

Before pushing, run the whole CI test matrix locally with `./build.sh LocalGate` (see "Local gate"
below).

**Connection Strings (environment variables):**
- `weasel_postgresql_testing_database` - PostgreSQL connection. The default database is `weasel_testing`,
  not `marten_testing`: lanes are named `<database>_w{n}`, and on a Postgres shared with Marten its lanes
  are `marten_testing_w{n}` (weasel#733)
- `weasel_mysql_testing_database`, `weasel_oracle_testing_database` - MySQL and Oracle connections (read
  by the EF Core suite too)
- `weasel_sqlserver_testing_database` - SQL Server connection
- `weasel_firebird_testing_database` - Firebird connection; the database file it names is only a
  directory, since each test class creates a file of its own beside it. docker-compose publishes
  Firebird 3, 4 and 5 on ports 3063, 3064 and 3065, and the default is 3065
- SQLite tests don't require environment variables

## Key Abstractions

### ISchemaObject Interface
All database objects (tables, sequences, functions) implement this:
- `WriteCreateStatement()` - DDL to create the object
- `WriteDropStatement()` - DDL to drop the object
- `CreateDeltaAsync()` - Detect differences between expected and actual state

### Provider Pattern
Each database has:
- `*Database` class implementing `IDatabase`
- `*Migrator` class with SQL formatting rules
- `*Provider` class for schema introspection

### SchemaMigration
Aggregates deltas across objects, determines action needed: `None`, `Update`, `Create`, `Delete`, `Recreate`

### Adding a new schema object type

Schema teardown splits two ways, and only one of them is safe against additions:

| Provider | `DropSchemaAsync` strategy |
|---|---|
| PostgreSQL | `DROP SCHEMA … CASCADE` — the server cascades |
| MySQL | `DROP DATABASE IF EXISTS` — the server cascades |
| SQLite | enumerates `sqlite_master` |
| SQL Server | enumerates `information_schema` / `sys` |
| Oracle | enumerates `all_*` |
| Firebird | enumerates `RDB$*` where `RDB$SYSTEM_FLAG = 0`, repeating until a pass drops nothing |

**Whenever a new object type becomes creatable, the four enumerating teardowns have to learn
about it too.** They will not fail loudly — the object simply survives, and the next thing that
depends on an empty schema breaks instead. SQL Server's teardown was silently broken for views for
as long as nothing could create one (weasel#464); Oracle's was the same trap, found before it was
armed (weasel#465).

So: adding an `ISchemaObject` is not done until `DropSchemaAsync` on SQLite, SQL Server, Oracle and
Firebird drops it, with a test that creates one and asserts the schema is empty afterwards. Note
also that Oracle's `DropSchemaAsync` empties the schema rather than dropping it — a session cannot
drop its own user — and that a materialized view's container table appears in `all_tables` under
the same name. Firebird's empties the database: it has no schemas, and the connection doing the
work is attached to the database.

#### The introspection query has to terminate itself

The same shape of trap, one layer down. `SchemaMigration` concatenates every object of a migration
into a single command, separated by `StartNewCommand()` — which is a **no-op on every provider
except Oracle and Firebird**. So each object's `ConfigureQueryCommand` output must end in `;`, or
it runs straight into the next object's query:

```
Npgsql.PostgresException : 42601: syntax error at or near "select"
```

It only fails in combination. The object is fine alone, and fine when it happens to be last, which
is exactly why per-object tests never caught it: PostgreSQL's stored procedure, user-defined type
and trigger all shipped unterminated (weasel#515), SQLite's trigger with them, and MySQL's four
(weasel#518). SQL Server's five survived only because T-SQL treats the separator as optional.

**Oracle is the exception, and must stay unterminated.** ODP.NET will not execute several
statements from one command, so `OracleDbCommandBuilder` overrides `StartNewCommand` to split the
batch and hand back one command per statement. A `;` there is a syntax error, not a fix — so do not
"tidy up" Oracle to match the others.

**Firebird is the same exception.** It executes one statement per command too, so
`FirebirdDbCommandBuilder` splits on `StartNewCommand` as Oracle's builder does, and its queries
stay unterminated. Firebird would accept one trailing `;`, but the builder strips it rather than
relying on it, and the test holds Firebird's queries unterminated alongside Oracle's.

`Weasel.Core.Tests/introspection_queries_terminate_themselves.cs` enforces all of this, including
Oracle's and Firebird's exemptions. It also asserts that every `ISchemaObject` type in every
provider assembly has an instance registered in it — a Firebird type in `firebirdObjects()` — so
**a new schema object type fails the build until it is added there**. That is deliberate: adding
the instance is what gets the query checked. Do not satisfy the failure by narrowing the reflection
scan.

### SQL Server binds column names when it compiles the batch

SQL Server compiles a whole batch before running any of it, and resolves column names against
tables that already exist at that point — deferred name resolution covers only tables that do not
exist yet. So a delta that adds a column and, in the same batch, anything whose **expression** names
that column fails with error 207, `Invalid column name`, and the `ALTER TABLE ... ADD` never runs
either (weasel#668).

The line is expression vs. name list, which is why this arrived as a bug report about a *filtered*
index rather than about indexes:

| In the same batch as the column add | |
|---|---|
| filtered index predicate, check constraint, computed column definition | compiled → error 207 |
| index key columns, index `INCLUDE` list, foreign key columns | resolved at execution → fine |

`TableDelta.WriteUpdate` and `WriteRollback` (Weasel.SqlServer) therefore end the batch after
*every* column statement, not once after the pass: a computed column can be derived from another
column the same delta is adding, so two statements inside the missing-columns pass alone are enough
to hit it. **Anything new emitted after a column change in those two methods needs to assume the
column is not visible until the separator.** `Weasel.SqlServer.Tests/Tables/adding_a_column_and_something_that_references_it.cs`
covers both sides of the table above, including the three shapes that work, so a reordering cannot
quietly break them.

This one is SQL Server's alone. PostgreSQL analyzes each statement of a multi-statement command as
it reaches it, Oracle already sends one statement per command, and MySQL and SQLite parse per
statement.

### A parameter-type resolver must be able to say "I don't know"

`determineParameterType` is a chain: memo, then nullable, then enum, then array, then DBNull, then
open generic, then `return false`. Five of the seven providers resolved the first step through a
private helper that ended in `?? <catch-all>`:

```csharp
private SqlDbType? ResolveSqlDbType(Type type)
    => ResolveParameterTypeFromMemo(type) ?? SqlDbType.Variant;   // never null
```

That can never return null, so the chain always stopped at step one and **every branch after it was
dead code** — including weasel#404's "null means unmapped, defer to the driver". PostgreSQL and
Firebird fell through properly, which is exactly why the divergence read as a PostgreSQL quirk
instead of a bug in the other five. Four tests in `SqlServerProviderTests` carried the skip reason
"Different backing behaviour than for Postgres"; that *was* the bug (weasel#758).

**The catch-all is not a harmless default — on SQL Server it is a seek-killer.** `DbType.Object` and
`SqlDbType.Variant` go out as `sql_variant`, and sql_variant sits near the top of SQL Server's data
type precedence list. So comparing one against a column converts **the column**, once per row:

```
guid col, DbType.Object     Clustered Index Scan   CONVERT_IMPLICIT(sql_variant,[probe_guid].[id],0)
guid col, DbType.Guid       Clustered Index Seek
```

Every type missing from the memo paid that, which on SQL Server meant `Guid`, `short`, `byte`,
`float`, `char`, `DateOnly` and `TimeOnly`. So **a missing `store<T>()` is a performance bug, not a
gap** — check the memo before concluding a provider "doesn't support" a type.

Three things that follow:

- **Two branches were revived by making the chain honest**, and both were left as explicit
  catch-alls rather than changed: an enum would have started binding as an integer, and an array
  would have started throwing the refusal written below it. `enums_and_arrays_keep_the_behaviour_they_had`
  in `Weasel.Core.Tests/parameter_types_resolve_or_defer.cs` pins them (weasel#761).
- **`AddParameters` is a separate path and has its own trap.** Both overloads resolved through
  `ToParameterType` on the *type*, which skips the value-aware seam weasel#403 added — so a UTC
  `DateTime` in a parameter bag was bound as `timestamp without time zone` and **Npgsql threw**,
  while the same value through `AddNamedParameter` worked. Anything keyed off a value rather than a
  type has to go through `TryGetDbTypeForValue`.
- **`DateTime` was mapped to a date-only parameter type** on the generic provider and SQL Server, so
  the time of day was silently dropped (weasel#759). `DateTime2` round trips exactly and seeks
  against both a `datetime` and a `datetime2` column; the generated column type stays `datetime` so
  nobody gets a schema diff. The parameter and column types deliberately disagree in name.

Verify a parameter-type claim by reading the **actual** plan, not by reasoning about precedence:
run the query, then pull `sys.dm_exec_query_plan` for it and look for `CONVERT_IMPLICIT` and which
side it names. Several intuitions here were wrong — `DateTime2` against a `datetime` column seeks
cleanly, and a `varchar` parameter against an `nvarchar` column seeks while the reverse scans.

### A `Type`-keyed seam cannot be a generic, because of Native AOT

`MakeGenericType` closes an instantiation whose type arguments are all **reference** types — they
share one canonical body — and fails when any argument is a **value** type, because that needs code
ILC never generated. So any API whose only entry point is a generic is unreachable from a consumer
that holds `Type`s, which is what Marten's `ProviderGraph` and Polecat's `DocumentMapping` do:

```
System.NotSupportedException: 'Weasel.Core.Identity.ValueTypeIdentification`3[Doc,FooId,System.Guid]'
is missing native code or metadata.
```

**Reflection is not the way out, and this is the part that keeps being rediscovered.** Holding the
instance as `object` and invoking through `MethodInfo` fails differently — `GetMethods()` comes back
empty and you get `Sequence contains no matching element`, because nothing statically references
those members and the trimmer took their metadata too. The seam has to be something referenced: a
**non-generic interface** the generic one satisfies (weasel#689), and a **non-generic factory** that
builds the implementation (weasel#690).

Two things that are easy to get wrong:

- **Default-implement every member of the non-generic facade on the generic interface.** Adding a
  base interface is only non-breaking because the runtime finds those bodies for types compiled
  before it existed — otherwise it is the `TypeLoadException` of the section below.
- **Branch on `RuntimeFeature.IsDynamicCodeSupported`, not on a caught `NotSupportedException`.** It
  is a published feature switch: ILC substitutes it to `false` and trims the dead branch, so the AOT
  build neither warns about the `MakeGenericType` it will never reach nor carries it. A `catch`
  would do neither, and would swallow real failures. Keep the generic path for hosts that have
  dynamic code — the reflected fallback is slower, and most processes are not natively published.

Note what is *not* broken: a strategy generic in the document type alone constructs fine under AOT,
because a document type is a class. That is why this arrives looking narrow. `Weasel.Core.AotSmoke`
builds with `IsAotCompatible`, `TrimMode=full` and the IL codes as errors, so a new call site that
loses the guard fails CI — but the analyzer cannot prove the runtime half, so **publish it natively
and run it** (`dotnet publish src/Weasel.Core.AotSmoke -r <rid> -p:PublishAot=true`) before believing
an AOT claim.

### Every new interface member needs a default implementation

**Weasel does not ship breaking changes.** Adding a member to a public interface without a default
implementation is one, even though nothing in this repository can tell you so:

- Weasel builds. Weasel's own tests pass — every in-tree implementer gets the new member.
- Downstream **restores**, and downstream **compiles** if you rebuild it from source.
- The CLR then refuses the type the first time a host loads it.

```
System.TypeLoadException: Method 'get_ParameterCount' in type
'Marten.Internal.CompiledQueries.CompiledQueryPlan' from assembly
'Marten, Version=9.45.0.0' does not have an implementation.
```

That is weasel#682: `ParameterCount` went onto `Weasel.Core.ICommandBuilder` abstract, and every
**already-published** Marten, Polecat and Fisher stopped loading against it. NuGet resolves Weasel up
on its own, so upgrading Weasel alone was enough to break a working application. It reached master
with 22/22 green CI.

So: **a new member on a public interface gets `=> default-expression`, always.** `ICommandBuilder`,
`ISchemaObject`, `ISchemaObjectDelta`, `IDatabase` and friends all have implementers outside this
repository — `Marten.Internal.CompiledQueries.CompiledQueryPlan`, `Polecat.Linq.Joins.AliasingCommandBuilder`
and `Fisher.Linq.SqlGeneration.LiteralRenderingCommandBuilder` are the known ones, and there will be
others nobody has told us about.

**Choose the default so a stale implementer's answer cannot be mistaken for a real one.** The
temptation is a neutral-looking zero or empty; that is usually the wrong direction to be wrong in.
`ParameterCount` defaults to `UnknownParameterCount` (`-1`) rather than `0` precisely because `0` is
a legitimate count that would tell a caller the command's whole parameter budget was free, which is
the opposite of safe for a member that exists to keep callers under a limit. Document the sentinel on
the member and say what a caller must do when it sees one.

When there is genuinely no safe default, the answer is a **separate capability interface** a builder
may also implement, with callers type-testing — not an abstract member on the existing one, and not a
major-version break scheduled for later.

`Weasel.Core.Tests/parameter_count_reports_the_current_command.cs` holds the two guards for this:
a reflected interface method is non-abstract exactly when it carries a default body, and a stand-in
implementer pins the sentinel's value and sign.

**None of that is a substitute for the only check that actually catches this class of defect:** boot
a host against a **published** downstream package, not one you rebuilt from source. Rebuilding
Marten and Polecat from source is what hid weasel#682 through a full local verification pass. The
cheap version is a throwaway console project referencing the downstream package plus the local Weasel
build, forcing the interface map:

```csharp
var t = typeof(Marten.IDocumentStore).Assembly
    .GetType("Marten.Internal.CompiledQueries.CompiledQueryPlan");
var map = t.GetInterfaceMap(typeof(Weasel.Core.ICommandBuilder));   // throws if the type is unloadable
```

weasel#616 is the same category one level shallower: defaulting a parameter on a public method
changed its signature, so `WolverineFx.SqlServer` threw `MissingMethodException` against
Weasel.SqlServer 9.33.0. That one reached NuGet and needed 9.34.0 to repair it. Restore was clean,
compile was clean, and it only failed when a host booted.

### CreationStyle Enum
- `CreateIfNotExists` - Safe creation (default)
- `DropThenCreate` - Drop existing first

## Code Style

Configured via `.editorconfig`:
- 4 spaces indentation
- LF line endings
- Predefined types for primitives (`int` not `Int32`)
- No unnecessary `this.` qualification
- Accessibility modifiers always required
- Object/collection initializers preferred
- Null propagation and coalesce expressions preferred
- Use Pascal casing for internal or public members
- Use Camel casing for private or protected members
- Use an underscore prefix for private fields

## Common Patterns

**Async with Cancellation:** All I/O operations use `async/await` with `CancellationToken`

**Fluent Configuration:** Builders and extension methods for object setup

**Delta Detection:** Compare expected schema object state against actual database state

## Key Files

| File | Purpose |
|------|---------|
| `Weasel.Core/ISchemaObject.cs` | Core interface for all database objects |
| `Weasel.Core/Migrations/IDatabase.cs` | Database abstraction with migration support |
| `Weasel.Core/SchemaMigration.cs` | Schema change detection and aggregation |
| `Weasel.Postgresql/PostgresqlDatabase.cs` | PostgreSQL implementation |
| `Weasel.SqlServer/SqlServerMigrator.cs` | SQL Server formatting rules |
| `Weasel.Sqlite/SqliteHelper.cs` | Simplified connection and migrator creation with PRAGMA configuration |
| `Weasel.Sqlite/SqliteObjectName.cs` | Schema-aware object naming (main/temp schemas) |
| `Weasel.Sqlite/Tables/Table.cs` | SQLite table definition with JSON, indexes, and foreign keys |
| `Weasel.Sqlite/Views/View.cs` | SQLite view definition with delta detection |

## CI/CD

GitHub Actions workflows:
- `ci-build-postgres.yml` - PostgreSQL CI (Ubuntu, multiple PostgreSQL versions)
- `ci-build-mssql.yml` - SQL Server CI (Ubuntu)
- `ci-build-oracle.yml` - Oracle CI (Ubuntu)
- `ci-build-sqlite.yml` - SQLite CI (Ubuntu, Windows, macOS - multi-platform)
- `ci-build-firebird.yml` - Firebird CI (Ubuntu, Firebird 3, 4 and 5)
- `publish_nuget.yml` - NuGet publishing

**Supervised test runs (JasperFx/bobcat#565):** every workflow's Test step runs
`./build.sh Test<Engine> --framework <tfm> --configuration <cfg>` (`TestCore`, `TestSqlite`,
`TestPostgresql`, `TestSqlServer`, `TestMySql`, `TestOracle`, `TestFirebird`, `TestEfCore`) instead of
`dotnet test`. The targets live in `build/SupervisedTests.cs` and `build/TestTargets.cs`: each runs the
already-built test executable (every test project is a Microsoft.Testing.Platform host, via
`UseMicrosoftTestingPlatformRunner` in `Tests.Build.props`) through Bobcat's supervisor. Things to know:

- **Postgres, SQL Server and Firebird run on several worker processes** (4, clamped to half the cores, so
  2 on a hosted runner; `--test-workers N` overrides). Postgres and SQL Server get a database per lane
  (`<db>_w0..`, `weasel_w0..`) through the same `weasel_*_testing_database` variable the suites already
  read; Firebird needs nothing, because every test class already has a database file of its own. A test
  that creates something **server-scoped** (a database, a role, a login, a Firebird file) must give it a
  name no other test class uses, or two lanes will fight over it.
- **No retries.** `dotnet test` gave a test one attempt; so does this. A test can opt in with
  `[Trait("Retry", "2")]`, and none does. Since Bobcat 1.0 such a retry runs alone in a fresh process;
  `[Trait("RetryWarm", "true")]` asks for a same-process one.
- **Theory data xUnit cannot serialize** runs as one test under one uid that reports every row. Bobcat
  1.0 judges it by its worst row and names the collapse (the "Collapsed theories" section of the
  supervisor report, and a note under the job summary's table), so a failing row fails the job.
  Prefer serializable theory data anyway: a collapsed theory counts as one test, and the ledger
  cannot match its duration (it is discovered under the method name and recorded under a row's).
- **The ledger travels as a CI artifact; nothing is committed.** Each leg's "Download the previous
  test ledger" step fetches `test-ledger-<CI_JOB_NAME>` from the newest successful master run into
  `artifacts/test-ledger/`; the run balances lanes on it, folds itself in, and the upload step sends
  it on. Tests are keyed by display name, so one ledger serves any framework or machine: to balance a
  local run the same way, `gh run download <run> -n test-ledger-postgres-net10.0-cstrue -D artifacts/test-ledger`.
  A missing ledger only means lanes balance by test count.

### Local gate (`./build.sh LocalGate`, weasel#733)

One command that runs every suite the eight `ci-build-*.yml` workflows run, as fast as the machine
allows, on Bobcat.Supervisor's `Gate` (`build/LocalGate.cs`; Bobcat's
[local gates](https://github.com/JasperFx/bobcat/blob/main/docs/local-gates.md)). Run it before a push:

```bash
docker compose up -d                       # the gate never starts, stops or resets a container
./build.sh LocalGate                       # newest framework (net11.0), Debug
./build.sh LocalGate --framework all       # net10.0 and net11.0: the CI matrix
./build.sh LocalGate --gate-workers 6      # worker budget across all suites (default: half the cores)
./build.sh LocalGate --gate-legs sqlserver2019,sqlserver2022,firebird3,firebird4
./build.sh LocalGate --gate-only SqlServer Core   # only the suites whose project name contains one of these
./build.sh CompileDocSamples               # the docs samples alone
./build.sh VerifyLocalGateCoverage         # every test project is in the gate or in NotGated
```

**The rule (weasel#984):** on a day CI is off, a push to `master` is gated by a green
`./build.sh LocalGate --framework all` on the commit being pushed. Run it under the machine lock on a shared box,
against Weasel's own containers (below), and say in the commit or PR that it was the gate.

What it does, in order: preflights every server by a **real connection** (Postgres also creates the
configured database if it is missing; Oracle's listener answers long before its PDB opens, so a port
check is not enough), restores the solution once and builds exactly the test projects plus
`src/DocSamples` and `src/Weasel.Core.AotSmoke` for each framework (a broken docs sample fails the gate, and so
does an AOT-clean Weasel.Core API gaining an annotation, which ci-build-core.yml's full build catches), then runs one supervisor per
`(project, framework)` unit, longest first, and prints one line per unit plus the full report of any
unit that was not clean. Exit code is the worst unit's; every unit runs even when one is red.

- **Units and tracks.** Core, Sqlite, Postgresql, CommandLine, SqlServer, MySql, Oracle, Firebird and
  EfCore, each with the workers and lane isolation its CI target uses and the same supervisor policy
  (`applyWeaselPolicy`, no retries). Each external server is one exclusive **track**, so no two suites
  ever share a server at once: CommandLine is on the Postgres track (it drops real schemas there), and
  EfCore holds Postgres, SQL Server, Firebird and Oracle (its MySQL tests are compiled out everywhere:
  Pomelo has no EF Core 10 release, weasel#736). Core and SQLite are limited by the worker budget alone.
- **Configuration.** CI builds Core and SQLite in Release and everything else in Debug; the gate
  normalises to **Debug** (the Nuke default locally). `--configuration Release` overrides it.
- **Servers.** It reads the same `weasel_*_testing_database` variables the suites do, defaulting to the
  suites' own defaults: Postgres `localhost:5432/weasel_testing`, SQL Server `localhost,1435`, MySQL
  `localhost:3306`, Oracle `localhost:1521/FREEPDB1`, Firebird 5 `localhost:3065`. On a shared machine
  those ports are often taken (Marten's Postgres holds 5432, Wolverine's MySQL and Oracle 3306 and
  1521): start Weasel's compose under its own project name with `WEASEL_*_PORT` set and point the
  variables at it, e.g.

  ```bash
  WEASEL_POSTGRES_PORT=5436 WEASEL_MYSQL_PORT=3307 WEASEL_ORACLE_PORT=1522 \
    docker compose -p weasel up -d postgresql sqlserver oracle mysql firebird5
  export weasel_postgresql_testing_database="Host=localhost;Port=5436;Database=weasel_testing;Username=postgres;password=postgres"
  export weasel_mysql_testing_database="Server=localhost;Port=3307;Database=weasel_testing;Uid=weasel;Pwd=P@55w0rd;"
  export weasel_oracle_testing_database="Data Source=localhost:1522/FREEPDB1;User Id=weasel;Password=P@55w0rd;"
  ```
- **Postgres connections.** The Postgres suite on 4 lanes peaked at 89 client connections (sampled
  every 200ms) against the stock `max_connections` of 100. The gate reads `max_connections` first and
  runs `(max_connections - 10) / 25` lanes, at most 4: a stock server gets 3, compose's Postgres (set to
  200) gets 4. Only one unit at a time uses a server, so that is the whole budget.
- **Optional legs** (`--gate-legs`), not defaults: the CI matrix's other server versions, run after the
  gate against containers of their own, in rounds of at most one leg per suite. `sqlserver2019` and
  `sqlserver2022` (compose profile `legs`, ports 1436/1437, variables
  `weasel_sqlserver2019_testing_database` / `weasel_sqlserver2022_testing_database`) and `firebird3` /
  `firebird4` (compose services `firebird3`/`firebird4`, ports 3063/3064, variables
  `weasel_firebird3_testing_database` / `weasel_firebird4_testing_database`). Start them with
  `docker compose --profile legs up -d sqlserver2022 firebird3 firebird4`. The SQL Server images are
  amd64 only; on Apple silicon they run under Rosetta.
- **Records.** Each unit's ledger and run report land in `artifacts/test-ledger/` as the CI targets'
  do (`local.<project>.<tfm>.*`), so the next run balances lanes on them, plus the gate's own report
  (`local.gate.report.txt`); `.bobcat/gate-durations.json` (gitignored) orders the next run.
- **Visibility in the Bobcat monitor (weasel#984).** Every unit's run is published to a Bobcat monitor when one
  answers at `BOBCAT_MONITOR_URL` (default `http://localhost:5525`, critterstack), tagged
  `{BOBCAT_RUN_TAG}/<project>.<tfm>`, so a critterstack plan's gate can wait on it: set
  `BOBCAT_RUN_TAG={plan}/{node}` exactly as the plan gives it. The whole gate is published there too, as one
  progress ("Weasel LocalGate"): the gate's build and every unit as steps (each following its unit's run live),
  a step per round of legs, and a summary line per gate (units, clean, flaky, failed, indeterminate, not run,
  durations, exit code). With no `BOBCAT_RUN_TAG` the units are tagged under the progress id.
  `BOBCAT_MONITOR=0` turns all of it off; on a CI runner nothing listens and nothing is sent.
- **Every test project is in the gate.** A project referencing `xunit.v3` (directly or through
  `Tests.Build.props`) in `Weasel.slnx` or under `src/` must be in `GatedProjects` or in `NotGated` with its
  reason (`build/LocalGate.cs`). `VerifyLocalGateCoverage` checks it, and runs in the gate, in `Compile` and at
  the start of every CI test target, so a new suite left out of the gate fails CI too.
- **Wall clock** on an 18-core Apple silicon machine (budget 9 workers), newest framework: about
  **1m00s-1m20s warm** (incremental build included) against about 2m-2m45s for the same units one after
  the other, and about 2m with a cold build. Firebird and SQL Server (40-55s on 4 lanes) and Oracle
  (25-40s, one worker) are the long poles; everything else is under 15s. `--framework all` (18 units)
  took 2m05s against 3m46s one after the other. The build step is about 12s warm and 30s cold per
  framework, the docs samples a few seconds of it. The optional legs add their own time after the gate (SQL Server 2022 about 25s, Firebird 3
  and 4 about 35s-1m40s).
- **Why a custom build step.** Bobcat's default build is `dotnet build <solution> -f <tfm>`, which fails
  on any project in the solution that does not target that framework (bobcat#774) and builds every
  project besides; `buildForGate` builds only what the gate runs.

### Local packs for the .NET 11 release train (weasel#735)

The Nuke host (`build/build.csproj`) targets net10.0. Three targets in `build/LocalTrain.cs`:

```bash
./build.sh Pack --version 10.0.0-local.1 --feed ~/code/_local_nuget_feed   # the nine shipped packages
./build.sh AotSmoke                       # native-AOT publish of Weasel.Core.AotSmoke, then runs the binary
scripts/take-local-upstream.sh 3.0.0-local.1 ~/code/_local_nuget_feed       # pin JasperFx* to a local pack
```

`take-local-upstream.sh` rewrites the JasperFx pins in `Directory.Packages.props` and registers the feed in a
gitignored `nuget.config`; run it with the released version to put the pins back.

**SQLite CI Workflow:**
The SQLite workflow tests on multiple operating systems (Ubuntu, Windows, macOS) and all supported .NET versions (8.0, 9.0, 10.0) to ensure cross-platform compatibility. SQLite tests require no database services since SQLite is file-based and embedded.

## Version

Defined in `Directory.Build.props`

## SQLite Support

### Overview

Weasel.Sqlite provides full support for SQLite databases with JSON1 extension compatibility. SQLite is a lightweight, serverless database engine perfect for embedded applications, mobile apps, and local development.

### Key Features

- **Schema Support**: Full support for "main" and "temp" schemas
- **JSON Support**: Full TEXT-based JSON storage with JSON1 extension functions
- **AUTOINCREMENT**: INTEGER PRIMARY KEY AUTOINCREMENT support
- **Generated Columns**: GENERATED ALWAYS AS ... STORED/VIRTUAL (SQLite 3.31+)
- **Foreign Keys**: Inline constraint definitions (no ALTER TABLE support)
- **Expression Indexes**: Support for json_extract() and custom expressions
- **Partial Indexes**: WHERE clause support for filtered indexes
- **STRICT Tables**: Strict type checking (SQLite 3.37+)
- **WITHOUT ROWID**: Performance optimization for tables
- **PRAGMA Configuration**: Comprehensive settings via SqliteHelper with Action-based API
- **Views**: Full CREATE/DROP/ALTER (via drop+recreate) with delta detection

### SQLite-Specific Limitations

SQLite has limited ALTER TABLE support compared to other databases:

- **No ALTER TABLE ADD CONSTRAINT**: Foreign keys must be defined at table creation
- **No ALTER TABLE DROP CONSTRAINT**: Requires table recreation
- **Limited ALTER COLUMN**: Most column changes require table recreation
- **ALTER TABLE ADD COLUMN**: Supported (column must be nullable or have DEFAULT)
- **ALTER TABLE DROP COLUMN**: Supported (SQLite 3.35+)
- **ALTER TABLE RENAME COLUMN**: Supported (SQLite 3.25+)

### Usage Example

```csharp
using Weasel.Sqlite;
using Weasel.Sqlite.Tables;
using Microsoft.Data.Sqlite;

// Create connection with PRAGMA settings using SqliteHelper
await using var connection = await SqliteHelper.CreateConnectionAsync(
    "Data Source=myapp.db",
    configurePragmas: settings =>
    {
        settings.JournalMode = JournalMode.WAL;
        settings.ForeignKeys = true;
        settings.CacheSize = -64000; // 64MB
    }
);

// Create a table with JSON support
var table = new Table("users");

// Add columns
table.AddColumn<int>("id").AsPrimaryKey().AutoIncrement();
table.AddColumn<string>("name").NotNull();
table.AddColumn<string>("email").NotNull();
table.AddColumn("settings", "TEXT"); // JSON column

// Add a generated column
table.AddColumn("email_domain", "TEXT")
    .GeneratedAs("substr(email, instr(email, '@') + 1)", GeneratedColumnType.Stored);

// Create an index on JSON path
var emailIndex = new IndexDefinition("idx_email") { IsUnique = true };
emailIndex.AgainstColumns("email");
table.Indexes.Add(emailIndex);

// Create an expression index for JSON
var settingsIndex = new IndexDefinition("idx_settings_theme");
settingsIndex.ForJsonPath("settings", "$.theme");
table.Indexes.Add(settingsIndex);

// Enable STRICT mode for type safety
table.StrictTypes = true;

// Generate DDL using migrator from SqliteHelper
var migrator = SqliteHelper.CreateMigrator();
var writer = new StringWriter();
table.WriteCreateStatement(migrator, writer);

// Execute DDL
var cmd = connection.CreateCommand();
cmd.CommandText = writer.ToString();
await cmd.ExecuteNonQueryAsync();
```

### Testing

```bash
# Run SQLite tests (no Docker required - in-memory database)
dotnet test src/Weasel.Sqlite.Tests/Weasel.Sqlite.Tests.csproj

# Target specific framework
dotnet test --framework net10.0
```

### Type Mappings

| .NET Type | SQLite Type | Storage Class |
|-----------|-------------|---------------|
| `int`, `long`, `short`, `byte` | INTEGER | INTEGER |
| `bool` | INTEGER | INTEGER |
| `float`, `double`, `decimal` | REAL | REAL |
| `string`, `char` | TEXT | TEXT |
| `DateTime`, `DateTimeOffset` | TEXT | TEXT (ISO8601) |
| `Guid` | TEXT | TEXT |
| `byte[]` | BLOB | BLOB |
| **Complex types (JSON)** | **TEXT** | **TEXT** |

### JSON1 Extension

Weasel.Sqlite assumes JSON1 extension is available. To verify:

```sql
SELECT json('{"test": true}');
```

Most SQLite builds include JSON1 by default. If not available, you'll need to recompile SQLite with JSON1 enabled.

### Implemented Components

✅ **Complete:**
- **SqliteProvider** - Type mappings with TEXT fallback for JSON
- **SqliteMigrator** - DDL generation with transaction support (no schema SQL generation)
- **SqliteObjectName** - Schema-aware name parsing supporting "main" and "temp" schemas
- **SqliteHelper** - Simplified connection creation with Action-based PRAGMA configuration
- **SchemaUtils** - Identifier quoting with reserved keywords
- **CommandBuilder & CommandExtensions** - SQL helpers
- **TableColumn** - AUTOINCREMENT, generated columns, constraints
- **ForeignKey** - Inline FK definitions (no ALTER TABLE)
- **IndexDefinition** - Expression indexes, JSON path support, partial indexes
- **Table** - Full DDL generation and fluent API with schema support
- **View** - Full view support with CREATE/DROP/ALTER (via drop+recreate) and schema support
- **ViewDelta** - View change detection and migration generation
- **SqlitePragmaSettings** - Comprehensive PRAGMA configuration with Default, HighPerformance, and HighSafety presets

✅ **Also Complete:**
- **Table.Deltas.cs** - Delta detection entry points (`CreateDeltaAsync`, `FindDeltaAsync`)
- **Table.FetchExisting.cs** - Schema introspection via PRAGMA queries with index SQL parsing
- **TableDelta.cs** - Full delta detection, incremental alters, table recreation, rename column detection, rollback support
- **Full integration tests** - 365+ tests covering delta detection, migration execution, column operations, index management, and rename column support

### Schema Support

SQLite supports two built-in schemas:

1. **main** - The primary database schema (default)
2. **temp** - Temporary objects that exist only for the connection lifetime

```csharp
using Weasel.Sqlite;
using Weasel.Sqlite.Tables;

// Default: Create table in "main" schema (no schema prefix in DDL)
var usersTable = new Table("users");
var usersIdentifier = usersTable.Identifier; // Schema: "main", Name: "users"
// DDL: CREATE TABLE IF NOT EXISTS "users" (...)

// Explicitly specify main schema
var mainTable = new Table(new SqliteObjectName("main", "products"));
// DDL: CREATE TABLE IF NOT EXISTS "products" (...)
// Note: "main" schema does NOT add schema prefix

// Create temporary table in "temp" schema
var tempTable = new Table(new SqliteObjectName("temp", "session_data"));
// DDL: CREATE TABLE IF NOT EXISTS "temp"."session_data" (...)
// Note: "temp" schema DOES add quoted schema prefix

// Move table to different schema
var cacheTable = new Table("cache");
cacheTable.MoveToSchema("temp"); // Now in temp schema
// DDL: CREATE TABLE IF NOT EXISTS "temp"."cache" (...)

// Convenience constructor defaults to "main" schema
var table1 = new Table("my_table");
var table2 = new Table(new SqliteObjectName("my_table"));
// Both create the same table in "main" schema
```

**Schema Prefix Behavior:**
- Objects in `main` schema: No schema prefix (e.g., `"users"`)
- Objects in `temp` schema: Quoted schema prefix (e.g., `"temp"."session_data"`)
- All other schemas: Quoted schema prefix (e.g., `"attached_db"."table_name"`)

**Temporary Schema (`temp`):**
- Objects automatically dropped when connection closes
- Useful for session-scoped data, intermediate calculations, or caching
- Cannot be referenced by views in the main schema
- Faster than main schema (typically stored in memory)

### Migration Strategy

Due to SQLite's ALTER TABLE limitations, schema changes often require table recreation:

1. Create new table with desired schema
2. Copy data: `INSERT INTO new_table SELECT * FROM old_table`
3. Drop old table
4. Rename new table

This is handled automatically by the delta detection system (when fully implemented).

### SqliteHelper - Simplified Connection and Configuration

The `SqliteHelper` class provides a streamlined API for creating connections with PRAGMA configuration and creating migrators:

```csharp
using Weasel.Sqlite;
using Microsoft.Data.Sqlite;

// Basic connection (uses default PRAGMA settings)
await using var connection = await SqliteHelper.CreateConnectionAsync(
    "Data Source=myapp.db"
);

// Connection with custom PRAGMA settings via Action
await using var connection = await SqliteHelper.CreateConnectionAsync(
    "Data Source=myapp.db",
    configurePragmas: settings =>
    {
        settings.JournalMode = JournalMode.WAL;
        settings.Synchronous = SynchronousMode.NORMAL;
        settings.ForeignKeys = true;
        settings.CacheSize = -64000; // 64MB cache
        settings.TempStore = TempStoreMode.MEMORY;
    }
);

// Using predefined profiles
await using var highPerfConn = await SqliteHelper.CreateConnectionAsync(
    "Data Source=myapp.db",
    configurePragmas: settings => settings.ApplyHighPerformance()
);

await using var highSafetyConn = await SqliteHelper.CreateConnectionAsync(
    "Data Source=myapp.db",
    configurePragmas: settings => settings.ApplyHighSafety()
);

// Create a migrator
var migrator = SqliteHelper.CreateMigrator();
```

**SqliteHelper Methods:**
- `CreateConnectionAsync(connectionString, configurePragmas?, ct?)` - Creates and opens connection with PRAGMA settings
- `CreateMigrator()` - Creates a SqliteMigrator instance for DDL generation

### Connection String

```csharp
// In-memory database
var connectionString = "Data Source=:memory:";

// File-based database
var connectionString = "Data Source=myapp.db";

// Shared cache mode
var connectionString = "Data Source=myapp.db;Cache=Shared";

// Read-only mode
var connectionString = "Data Source=myapp.db;Mode=ReadOnly";
```

**Note:** Foreign keys and other settings should be configured via SqliteHelper's `configurePragmas` Action rather than in the connection string, as this provides better type safety and validation.

### PRAGMA Settings

Weasel.Sqlite provides comprehensive PRAGMA configuration for optimal database performance and reliability through the `SqlitePragmaSettings` class. PRAGMA settings control critical database behavior like journaling, caching, and synchronization.

**Three Built-in Presets:**

1. **Default** - Balanced settings for general-purpose applications
   - WAL (Write-Ahead Logging) journal mode for concurrent reads
   - NORMAL synchronous mode for good safety/performance balance
   - 64MB cache size
   - Foreign key constraints enabled
   - Incremental auto-vacuum

2. **HighPerformance** - Maximum speed (reduced safety)
   - WAL journal mode
   - OFF synchronous mode (risk of corruption on power loss)
   - 128MB cache size
   - No auto-vacuum overhead

3. **HighSafety** - Maximum durability and data integrity
   - WAL journal mode
   - FULL synchronous mode
   - Secure delete enabled
   - Full auto-vacuum
   - Longer busy timeout (10 seconds)

**Usage with SqliteHelper:**

```csharp
// Use default settings
await using var connection = await SqliteHelper.CreateConnectionAsync(
    "Data Source=myapp.db"
    // configurePragmas not specified = uses SqlitePragmaSettings.Default
);

// Use high-performance profile
await using var connection = await SqliteHelper.CreateConnectionAsync(
    "Data Source=myapp.db",
    configurePragmas: settings => settings.ApplyHighPerformance()
);

// Use high-safety profile
await using var connection = await SqliteHelper.CreateConnectionAsync(
    "Data Source=myapp.db",
    configurePragmas: settings => settings.ApplyHighSafety()
);

// Custom settings via Action
await using var connection = await SqliteHelper.CreateConnectionAsync(
    "Data Source=myapp.db",
    configurePragmas: settings =>
    {
        settings.JournalMode = JournalMode.WAL;
        settings.Synchronous = SynchronousMode.NORMAL;
        settings.CacheSize = -32000; // 32MB (negative = KiB)
        settings.ForeignKeys = true;
        settings.BusyTimeout = 5000;
        settings.WalAutoCheckpoint = 1000; // Checkpoint every 1000 pages
    }
);

// Manually apply PRAGMA settings to an existing connection
var settings = SqlitePragmaSettings.Default;
await using var connection = new SqliteConnection("Data Source=myapp.db");
await connection.OpenAsync();
await settings.ApplyToConnectionAsync(connection);
```

**Important PRAGMA Settings:**

| Setting | Default | Description |
|---------|---------|-------------|
| `JournalMode` | WAL | Transaction logging mode. WAL allows concurrent readers with single writer |
| `Synchronous` | NORMAL | How often SQLite syncs to disk. FULL=safest, NORMAL=balanced, OFF=fastest |
| `CacheSize` | -64000 | Cache size in KiB (negative) or pages (positive). -64000 = 64MB |
| `TempStore` | MEMORY | Where temporary tables are stored (MEMORY is fastest) |
| `MmapSize` | 268435456 | Memory-mapped I/O size in bytes (256MB default). Improves read performance |
| `PageSize` | 4096 | Database page size. Must be set before database creation. 4096 optimal for modern systems |
| `ForeignKeys` | true | Enable foreign key constraint enforcement (disabled by default in SQLite) |
| `AutoVacuum` | INCREMENTAL | Automatic space reclamation. INCREMENTAL allows manual shrinking |
| `BusyTimeout` | 5000 | Milliseconds to wait when database is locked |
| `SecureDelete` | false | Overwrite deleted data with zeros (slower but more secure) |
| `WalAutoCheckpoint` | null | Pages to accumulate before auto-checkpoint (WAL mode only) |

**Generate SQL Script for Diagnostics:**

```csharp
var settings = SqlitePragmaSettings.Default;
var script = settings.ToSqlScript();
Console.WriteLine(script);

// Output:
// -- SQLite PRAGMA Settings
// PRAGMA journal_mode = WAL;
// PRAGMA synchronous = NORMAL;
// PRAGMA cache_size = -64000;
// PRAGMA temp_store = 2;
// PRAGMA mmap_size = 268435456;
// PRAGMA page_size = 4096;
// PRAGMA foreign_keys = ON;
// PRAGMA auto_vacuum = 2;
// PRAGMA busy_timeout = 5000;
// PRAGMA secure_delete = OFF;
// PRAGMA case_sensitive_like = OFF;
```

**Notes:**

- PRAGMA settings are applied **after** opening a connection (not in connection string)
- Some settings like `page_size` and `auto_vacuum` can only be set before database creation
- WAL mode doesn't work with in-memory databases (`:memory:`)
- PRAGMA settings don't persist in SQLite - they must be applied each time a connection opens
- Foreign key constraints are disabled by default in SQLite and must be explicitly enabled
- Use SqliteHelper for consistent PRAGMA application across your application

### Views

Weasel.Sqlite provides comprehensive support for SQLite views with schema migration capabilities:

```csharp
using Weasel.Sqlite.Views;

// Create a simple view (defaults to "main" schema)
var view = new View("active_users", "SELECT id, name, email FROM users WHERE active = 1");

// Generate DDL
var migrator = SqliteHelper.CreateMigrator();
var writer = new StringWriter();
view.WriteCreateStatement(migrator, writer);
Console.WriteLine(writer.ToString());
// Output:
// DROP VIEW IF EXISTS "active_users";
// CREATE VIEW "active_users" AS SELECT id, name, email FROM users WHERE active = 1;

// Create a view in temp schema
var tempView = new View(new SqliteObjectName("temp", "session_summary"),
    "SELECT session_id, COUNT(*) as event_count FROM temp.session_data GROUP BY session_id");
view.WriteCreateStatement(migrator, writer);
// Output:
// DROP VIEW IF EXISTS "temp"."session_summary";
// CREATE VIEW "temp"."session_summary" AS SELECT ...

// Create a view with JOIN
var orderSummaryView = new View("user_order_summary", @"
    SELECT u.id, u.name, COUNT(o.id) as order_count, SUM(o.amount) as total_amount
    FROM users u
    LEFT JOIN orders o ON u.id = o.user_id
    GROUP BY u.id, u.name");

// Create a view with JSON extraction
var productDetailsView = new View("product_details", @"
    SELECT
        id,
        name,
        json_extract(metadata, '$.category') as category,
        json_extract(metadata, '$.price') as price
    FROM products");

// Check if a view exists in the database
await using var connection = new SqliteConnection("Data Source=myapp.db");
await connection.OpenAsync();

var exists = await view.ExistsInDatabaseAsync(connection);

// Fetch existing view definition from database
var existing = await view.FetchExistingAsync(connection);

// Detect changes (delta)
var delta = new ViewDelta(expectedView, actualView);
if (delta.Difference == SchemaPatchDifference.None)
{
    // View matches
}
else if (delta.Difference == SchemaPatchDifference.Create)
{
    // View doesn't exist - create it
}
else if (delta.Difference == SchemaPatchDifference.Update)
{
    // View exists but has changed - drop and recreate
}
```

**View Features:**
- Full CREATE VIEW and DROP VIEW support
- Schema introspection via `sqlite_master` table
- Delta detection with whitespace-insensitive SQL comparison
- Support for complex views (JOINs, aggregations, CTEs)
- JSON extraction via `json_extract()` function
- Automatic view recreation on changes (SQLite doesn't support ALTER VIEW)
- Case-insensitive identifier handling

**View Limitations:**
- SQLite views are read-only (no INSERT/UPDATE/DELETE)
- No materialized views (use tables with triggers instead)
- Changes require DROP + CREATE (handled automatically by ViewDelta)
- Views cannot reference temporary tables

### Custom Functions

Unlike PostgreSQL and SQL Server, SQLite does not store user-defined functions as database objects. Instead, functions are registered programmatically via the `Microsoft.Data.Sqlite` API and exist only for the lifetime of the connection.

```csharp
using Microsoft.Data.Sqlite;

await using var connection = new SqliteConnection("Data Source=myapp.db");
await connection.OpenAsync();

// Register a scalar function
connection.CreateFunction(
    name: "double_value",
    (int value) => value * 2,
    isDeterministic: true);

// Use the function in queries
var cmd = connection.CreateCommand();
cmd.CommandText = "SELECT id, double_value(amount) FROM orders";
await using var reader = await cmd.ExecuteReaderAsync();

// Register an aggregate function
connection.CreateAggregate(
    name: "string_concat",
    seed: () => new List<string>(),
    func: (List<string> list, string value) =>
    {
        list.Add(value);
        return list;
    },
    resultSelector: list => string.Join(", ", list),
    isDeterministic: true);
```

**Function Characteristics:**
- Functions are connection-scoped (not stored in the database)
- Must be re-registered for each new connection
- Support scalar and aggregate functions
- Deterministic functions can be optimized by SQLite
- No ALTER FUNCTION or DROP FUNCTION SQL (functions unregister when connection closes)

**Best Practices:**
- Register functions on `SqliteDataSource` through a `SqliteFunctionRegistry` (and extensions through `SqliteExtensionSettings`) so every connection it opens gets them; registering on a single connection is the classic "sometimes isn't there" bug. See `docs/sqlite/functions.md` (weasel#588)
- Use extension methods to encapsulate function registration logic
- Consider wrapping function registration in a helper class for reuse
- Document custom functions in application code since they're not visible in the database schema

### Important Notes

- **Schemas**: SQLite supports "main" (default/primary) and "temp" (temporary) schemas. Objects in "main" don't need schema prefix in DDL, "temp" objects do
- **Foreign Keys**: Disabled by default in SQLite. Enable via SqliteHelper's PRAGMA configuration
- **Case Sensitivity**: SQLite is case-insensitive by default for identifiers
- **Type Affinity**: SQLite uses type affinity rather than strict typing (unless STRICT mode is enabled)
- **JSON Storage**: Uses TEXT columns with JSON1 functions for querying
- **Views**: Read-only, no ALTER VIEW support (changes require drop+recreate)
- **Custom Functions**: Registered programmatically per connection (not stored in database)
- **SqliteHelper**: Use `CreateConnectionAsync()` for consistent PRAGMA application and `CreateMigrator()` for DDL generation
