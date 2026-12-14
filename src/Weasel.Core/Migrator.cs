using System.Data.Common;
using JasperFx;
using ImTools;
using JasperFx.Core;
using Weasel.Core.Migrations;

namespace Weasel.Core;

/// <summary>
///     Governs the rules and formatting for generating SQL exports of schema objects
/// </summary>
public abstract class
    Migrator
{
    public static readonly string SCHEMA = "%SCHEMA%";
    public static readonly string TABLENAME = "%TABLENAME%";
    public static readonly string FUNCTION = "%FUNCTION%";
    public static readonly string SIGNATURE = "%SIGNATURE%";
    public static readonly string COLUMNS = "%COLUMNS%";
    public static readonly string NON_ID_COLUMNS = "%NON_ID_COLUMNS%";
    public static readonly string METADATA_COLUMNS = "%METADATA_COLUMNS%";

    // weasel#942: the templates themselves, copy-on-write and published with a CAS, so two threads
    // missing at once agree on one SqlTemplate per name and neither loses the other's entry.
    private ImHashMap<string, SqlTemplate> _templates = ImHashMap<string, SqlTemplate>.Empty;

    /// <summary>
    ///     Extra DDL templates by name, read by <see cref="ReadTemplatesAsync" />. Prefer
    ///     <see cref="TemplateFor" />.
    /// </summary>
    /// <remarks>
    ///     Kept as a <see cref="LightweightCache{TKey,TValue}" /> field so code compiled against it keeps
    ///     binding, but it is only a memo in front of <see cref="TemplateFor" /> now (weasel#942). Its own
    ///     miss path publishes without a CAS (jasperfx#1415), so a concurrent miss can still drop an
    ///     entry from <em>this</em> memo -- which no longer loses anything, because the next read asks
    ///     <see cref="TemplateFor" /> again and gets the same <see cref="SqlTemplate" /> instance back.
    ///     Assigning through its indexer bypasses <see cref="TemplateFor" />; mutate the instance it
    ///     returns instead.
    /// </remarks>
    public readonly LightweightCache<string, SqlTemplate> Templates;

    protected Migrator(string defaultSchemaName)
    {
        DefaultSchemaName = defaultSchemaName;
        Templates = new LightweightCache<string, SqlTemplate>(TemplateFor);
    }

    /// <summary>
    ///     The template of this name, created empty on first use. Thread safe: every caller asking for
    ///     the same name gets the same instance (weasel#942).
    /// </summary>
    public SqlTemplate TemplateFor(string name)
    {
        ArgumentNullException.ThrowIfNull(name);

        while (true)
        {
            var current = Volatile.Read(ref _templates);
            if (current.TryFind(name, out var existing))
            {
                return existing;
            }

            var created = new SqlTemplate(name);
            if (ReferenceEquals(Interlocked.CompareExchange(ref _templates, current.AddOrUpdate(name, created), current),
                    current))
            {
                return created;
            }
        }
    }

    public abstract IDatabaseWithTables CreateDatabase(DbConnection connection, string? identifier = null);

    /// <summary>
    /// Creates a database using a DbDataSource for connection management.
    /// Override in provider-specific migrators to preserve data source authentication.
    /// </summary>
    public virtual IDatabaseWithTables CreateDatabase(DbDataSource dataSource, string? identifier = null)
    {
        using var conn = dataSource.CreateConnection();
        return CreateDatabase(conn, identifier);
    }

    public abstract bool MatchesConnection(DbConnection connection);

    public abstract IDatabaseProvider Provider { get; }

    public abstract ITable CreateTable(DbObjectName identifier);

    /// <summary>
    ///     Create an empty, provider-specific sequence definition for the given
    ///     identifier, or null when the database engine has no sequence support
    ///     (MySQL, SQLite). Callers building migrations from an external model
    ///     (e.g. EF Core's HiLo / HasSequence) use this to include sequences.
    /// </summary>
    public virtual SequenceBase? CreateSequence(DbObjectName identifier) => null;

    /// <summary>
    ///     Should all generated DDL files be written with transactional semantics
    ///     so that everything succeeds or everything fails together
    /// </summary>
    public bool IsTransactional { get; set; } = true;

    /// <summary>
    ///     Refuse a change that can only be applied by dropping and recreating the object, even
    ///     under <see cref="AutoCreate.All" /> (weasel#600). Off by default, so nothing changes
    ///     for anyone who does not ask for it.
    /// </summary>
    /// <remarks>
    ///     <see cref="AutoCreate.All" /> is the only mode that reaches the migrator's
    ///     drop-and-recreate branch -- every other one is refused by
    ///     <see cref="SchemaMigration.AssertPatchingIsValid" /> first. That makes <c>All</c> an
    ///     all-or-nothing choice: convenient for the additive changes a developer makes all day,
    ///     and silently destructive on the one change that cannot be applied in place. This flag
    ///     separates the two, so <c>All</c> can be used for its convenience while a change that
    ///     would empty a table still stops and asks.
    /// </remarks>
    public bool RefuseDestructiveChanges { get; set; }

    internal static readonly TimeSpan DefaultProvisioningCommandTimeout = TimeSpan.FromMinutes(2);

    /// <summary>
    ///     The command timeout for database provisioning statements: the <c>CREATE DATABASE</c> in
    ///     <see cref="EnsureDatabaseExistsAsync" /> and, on PostgreSQL, extension installs. Default is
    ///     two minutes. Every other statement keeps the connection's own command timeout.
    /// </summary>
    /// <remarks>
    ///     <c>CREATE DATABASE</c> copies a template and forces a checkpoint, so a timeout tuned for
    ///     queries can fail it on a busy server (weasel#875). A connection whose own command timeout is
    ///     longer, or unlimited, keeps it. Zero, a negative value or <see cref="Timeout.InfiniteTimeSpan" />
    ///     means no limit.
    /// </remarks>
    public TimeSpan ProvisioningCommandTimeout { get; set; } = DefaultProvisioningCommandTimeout;

    public SqlFormatting Formatting { get; set; } = SqlFormatting.Pretty;

    /// <summary>
    ///     Alters the syntax used to create tables in DDL
    /// </summary>
    public CreationStyle TableCreation { get; set; } = CreationStyle.CreateIfNotExists;

    /// <summary>
    ///     Alters the user rights for the upsert functions in DDL
    /// </summary>
    public SecurityRights UpsertRights { get; set; } = SecurityRights.Invoker;

    /// <summary>
    ///     Option to use this database role during DDL scripts
    /// </summary>
    public string? Role { get; set; }

    public string DefaultSchemaName { get; }

    /// <summary>
    ///     Opt-in: stamp a fingerprint of the configured schema's expected DDL into
    ///     <c>{DefaultSchemaName}.weasel_schema_fingerprint</c> after every successful FULL
    ///     <c>ApplyAllConfiguredChangesToDatabaseAsync</c>, and skip the apply entirely (a single
    ///     SELECT instead of full catalog introspection) when the stamp already matches the current
    ///     configuration. Any configuration change — including newly registered managed partitions —
    ///     changes the fingerprint and re-enables the full apply.
    ///     <para>
    ///     A matching stamp is TRUSTED: schema drift applied outside Weasel is not detected while the
    ///     stamp matches. <c>AssertDatabaseMatchesConfigurationAsync</c> remains the verification route.
    ///     Feature-level applies (<c>EnsureStorageExistsAsync</c>) neither read nor write the stamp.
    ///     Intended for deployments with many databases and/or many replicas, where repeated no-op
    ///     applies (per pod start, per rolling update) are measurably expensive.
    ///     </para>
    /// </summary>
    public bool UseSchemaFingerprinting { get; set; }

    /// <summary>
    ///     The name to use in SQL for one of the fingerprint tables <see cref="UseSchemaFingerprinting" />
    ///     keeps, <c>{DefaultSchemaName}.{tableName}</c> by default.
    /// </summary>
    /// <remarks>
    ///     A provider whose database has no schema to qualify a table with -- Firebird before 6 -- names
    ///     the table alone. Every other provider keeps the default, and with it the SQL it has always
    ///     sent.
    /// </remarks>
    protected internal virtual string FingerprintTableName(string tableName) => $"{DefaultSchemaName}.{tableName}";

    /// <summary>
    ///     Read [name].table and [name].function files from the named directory
    ///     to serve as templates for extra DDL (GRANT's probably)
    /// </summary>
    /// <param name="directory"></param>
    public async Task ReadTemplatesAsync(string directory, CancellationToken ct = default)
    {
        foreach (var file in FileSystem.FindFiles(directory, FileSet.Shallow("*.function")))
        {
            var name = Path.GetFileNameWithoutExtension(file).ToLowerInvariant();
            TemplateFor(name).FunctionCreation = await File.ReadAllTextAsync(file, ct).ConfigureAwait(false);
        }

        foreach (var file in FileSystem.FindFiles(directory, FileSet.Shallow("*.table")))
        {
            var name = Path.GetFileNameWithoutExtension(file).ToLowerInvariant();

            TemplateFor(name).TableCreation = await File.ReadAllTextAsync(file, ct).ConfigureAwait(false);
        }
    }


    /// <summary>
    ///     Write templated SQL to the supplied file name, creating its directory if it does not exist
    /// </summary>
    /// <param name="filename"></param>
    /// <param name="writeStep"></param>
    public async Task WriteTemplatedFile(string filename, Action<Migrator, TextWriter> writeStep,
        CancellationToken ct = default)
    {
        // Not FileSystem.CreateDirectoryIfNotExists: it skips any path without a separator, so the
        // "migrations" of "migrations/patch.sql" was never created
        var directory = Path.GetDirectoryName(filename);
        if (!string.IsNullOrEmpty(directory))
        {
            Directory.CreateDirectory(directory);
        }

        await using var stream = new FileStream(filename, FileMode.Create);
        var writer = new StreamWriter(stream) { AutoFlush = true };

        WriteScript(writer, writeStep);

        await stream.FlushAsync(ct).ConfigureAwait(false);
    }

    /// <summary>
    ///     Write out a templated SQL script with all rules
    /// </summary>
    /// <param name="writer"></param>
    /// <param name="writeStep">A continuation to write the inner SQL</param>
    public abstract void WriteScript(TextWriter writer, Action<Migrator, TextWriter> writeStep);

    /// <summary>
    ///     Writes the necessary SQL to create the supplied schema names
    /// </summary>
    /// <param name="schemaNames"></param>
    /// <param name="writer"></param>
    public abstract void WriteSchemaCreationSql(IEnumerable<string> schemaNames, TextWriter writer);

    /// <summary>
    ///     Writes the necessary SQL to drop the supplied schema names
    /// </summary>
    /// <param name="schemaNames"></param>
    /// <param name="writer"></param>
    public abstract void WriteSchemaDropSql(IEnumerable<string> schemaNames, TextWriter writer);

    /// <summary>
    ///     Apply all the differences in the supplied SchemaMigration to the supplied database connection
    /// </summary>
    /// <param name="conn"></param>
    /// <param name="migration"></param>
    /// <param name="autoCreate"></param>
    /// <param name="logger"></param>
    public Task ApplyAllAsync(
        DbConnection conn,
        SchemaMigration migration,
        AutoCreate autoCreate,
        IMigrationLogger? logger = null,
        CancellationToken ct = default
    )
    {
        if (autoCreate == AutoCreate.None)
        {
            return Task.CompletedTask;
        }

        if (migration.Difference == SchemaPatchDifference.None)
        {
            return Task.CompletedTask;
        }

        if (!migration.Deltas.Any())
        {
            return Task.CompletedTask;
        }

        migration.AssertPatchingIsValid(autoCreate);

        logger ??= new DefaultMigrationLogger();

        // The migrator's only data-destroying branch, and until weasel#600 the only thing that
        // announced it was the DROP appearing in the DDL as it executed. Warn first, once per
        // object, before any statement runs.
        if (!RefuseDestructiveChanges)
        {
            foreach (var delta in migration.Deltas)
            {
                if (DestructiveChange.DropsAndRecreates(delta))
                {
                    logger.DestructiveChange(DestructiveChange.Describe(delta));
                }
            }
        }

        // The mirror image, and just as invisible without saying it: a difference this migration is
        // deliberately NOT applying, because the table is add-only (weasel#629).
        foreach (var delta in migration.Deltas)
        {
            if (delta is ISchemaObjectDeltaWithWithheldDrops { WithheldDrops.Count: > 0 } withholding)
            {
                logger.WithheldDrop(
                    AddOnlyMigration.Describe(delta.SchemaObject.Identifier, withholding.WithheldDrops));
            }
        }

        return executeDelta(migration, conn, autoCreate, logger, ct);
    }

    protected abstract Task executeDelta(
        SchemaMigration migration,
        DbConnection conn,
        AutoCreate autoCreate,
        IMigrationLogger logger,
        CancellationToken ct = default
    );

    /// <summary>
    ///     Run the rollback SQL <see cref="SchemaMigration.RollbackAllAsync" /> wrote for
    ///     <paramref name="migration" />, one command per batch. Most dialects report a single batch,
    ///     but SQL Server's rollback text can carry <c>GO</c> separators, which the server will not
    ///     accept inside a command (weasel#593).
    /// </summary>
    /// <remarks>
    ///     The rollback counterpart of <see cref="executeDelta" />, for a provider whose rollback
    ///     needs the connection prepared the way its apply does: SQLite's reverse table rebuild needs
    ///     the same foreign key and <c>ALTER TABLE</c> handling, and the same transaction, as the
    ///     forward one.
    /// </remarks>
    protected internal virtual async Task executeRollback(
        SchemaMigration migration,
        DbConnection conn,
        string sql,
        CancellationToken ct = default
    )
    {
        foreach (var batch in SplitIntoBatches(sql))
        {
            await conn
                .CreateCommand(batch)
                .ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }
    }

    /// <summary>
    ///     The order <see cref="SchemaMigration.WriteAllRollbacks" /> undoes a migration's deltas in, for
    ///     <see cref="SchemaMigration.RollbackAllAsync" /> and a migration file's drop script alike. The
    ///     base keeps the order they were applied in, which a database that cascades a drop, or leaves
    ///     whatever used the dropped object invalid, is content with. A provider whose database refuses to
    ///     drop an object another still uses overrides it.
    /// </summary>
    protected internal virtual IEnumerable<ISchemaObjectDelta> OrderRollbacks(IReadOnlyList<ISchemaObjectDelta> deltas)
        => deltas;

    /// <summary>
    ///     Does this exception mean the connection's role was refused for want of privilege,
    ///     rather than because the statement itself was wrong? Overridden by each provider with
    ///     its own error codes; the base returns false, so a provider that has not opted in keeps
    ///     raising the raw driver exception exactly as before (weasel#598).
    /// </summary>
    public virtual bool IsInsufficientPrivilege(Exception exception)
    {
        return false;
    }

    /// <summary>
    ///     The login the given connection is using, for
    ///     <see cref="InsufficientDatabasePrivilegeException" />'s message. The base reads the
    ///     usual connection-string keys, which covers every provider that authenticates with a
    ///     user name; a provider whose connection object reports the resolved login directly
    ///     should override. Returns null under integrated / managed-identity authentication,
    ///     where there is no user name to name.
    /// </summary>
    public virtual string? RoleFor(DbConnection conn)
    {
        var connectionString = conn.ConnectionString;
        if (connectionString.IsEmpty())
        {
            return null;
        }

        try
        {
            var builder = new DbConnectionStringBuilder { ConnectionString = connectionString };
            foreach (var key in UserNameConnectionStringKeys)
            {
                if (builder.TryGetValue(key, out var value) && value?.ToString().IsNotEmpty() == true)
                {
                    return value.ToString();
                }
            }
        }
        catch (ArgumentException)
        {
            // A connection string the generic builder cannot parse tells us nothing about the
            // role, and this is only ever running to decorate an exception that is already being
            // thrown. Say nothing rather than replace the real failure with a parse failure.
        }

        return null;
    }

    private static readonly string[] UserNameConnectionStringKeys =
        ["Username", "User Id", "UserId", "User ID", "User", "Uid"];

    /// <summary>
    ///     Wrap a failed migration statement in
    ///     <see cref="InsufficientDatabasePrivilegeException" /> when the provider recognises it
    ///     as a permission failure; otherwise hand the original exception straight back, so the
    ///     caller can rethrow it untouched.
    /// </summary>
    protected Exception TranslateMigrationFailure(DbConnection conn, string? statement, Exception exception)
    {
        if (!IsInsufficientPrivilege(exception))
        {
            return exception;
        }

        return new InsufficientDatabasePrivilegeException(RoleFor(conn), conn.Database, statement, exception);
    }

    /// <summary>
    ///     Write the SQL updates for a single delta object to the TextWriter
    /// </summary>
    /// <param name="writer"></param>
    /// <param name="delta"></param>
    /// <returns></returns>
    public bool WriteUpdate(TextWriter writer, ISchemaObjectDelta delta)
    {
        switch (delta.Difference)
        {
            case SchemaPatchDifference.None:
                return false;

            case SchemaPatchDifference.Create:
                writeCreation(delta, writer);
                return true;

            case SchemaPatchDifference.Update:
                delta.WriteUpdate(this, writer);
                return true;

            case SchemaPatchDifference.Invalid:
                if (delta is ISchemaObjectDeltaWithRebuild { CanRebuildInPlace: true })
                {
                    // The delta cannot express the change as an ALTER, but it can make it without
                    // discarding the data. Dropping and recreating would be a silent data loss
                    // (weasel#477).
                    delta.WriteUpdate(this, writer);
                    return true;
                }

                if (RefuseDestructiveChanges)
                {
                    // Reached from every path that would emit the DDL, db-patch included, so a
                    // team that has turned this on never gets a migration script with the DROP in
                    // it either (weasel#600).
                    throw new SchemaMigrationException(
                        $"Refusing to drop and recreate {delta.SchemaObject.Identifier} because "
                        + $"{DestructiveChange.DescribeReason(delta)}, and "
                        + $"{nameof(Migrator)}.{nameof(RefuseDestructiveChanges)} is set. Any rows in it would be "
                        + "lost. Clear the flag to allow it, or make the change by hand.");
                }

                delta.SchemaObject.WriteDropStatement(this, writer);
                writeCreation(delta, writer);
                return true;
        }

        return false;
    }

    private void writeCreation(ISchemaObjectDelta delta, TextWriter writer)
    {
        if (delta is ISchemaObjectDeltaWithDeferrableForeignKeys { HasDeferredForeignKeys: true } deferrable)
        {
            deferrable.WriteCreateWithoutDeferredForeignKeys(this, writer);
            return;
        }

        delta.SchemaObject.WriteCreateStatement(this, writer);
    }

    /// <summary>
    ///     Create a line in a SQL statement to execute the given script file name. Used in
    ///     generating database creation SQL by feature
    /// </summary>
    /// <param name="scriptName"></param>
    /// <returns></returns>
    public abstract string ToExecuteScriptLine(string scriptName);

    /// <summary>
    ///     Write the delta "up" and matching "down" file at the same location
    /// </summary>
    /// <remarks>
    ///     The up file creates the schemas of the objects the patch changes, if they do not exist yet.
    ///     The down file never drops a schema: it rolls back each object the patch touched, and a
    ///     <c>drop schema ... cascade</c> would also destroy everything else in that schema, including
    ///     objects this migration does not model and schemas the patch never changed (weasel#706).
    /// </remarks>
    /// <param name="filename"></param>
    /// <param name="migration"></param>
    public async Task WriteMigrationFileAsync(string filename, SchemaMigration patch, CancellationToken ct = default)
    {
        if (!Path.IsPathRooted(filename))
        {
            filename = AppContext.BaseDirectory.AppendPath(filename);
        }

        await WriteTemplatedFile(filename, (r, w) =>
        {
            if (patch.ChangedSchemas.Any())
            {
                WriteSchemaCreationSql(patch.ChangedSchemas, w);
            }

            patch.WriteAllUpdates(w, r, AutoCreate.All);
        }, ct).ConfigureAwait(false);

        var dropFile = SchemaMigration.ToDropFileName(filename);
        await WriteTemplatedFile(dropFile, (r, w) => patch.WriteAllRollbacks(w, r), ct).ConfigureAwait(false);
    }

    /// <summary>
    ///     Throw an exception if the supplied name is an invalid identifier for
    ///     this database engine
    /// </summary>
    /// <param name="name"></param>
    /// <summary>
    ///     A command builder for this dialect, used by <c>SchemaMigration.DetermineAsync</c> to
    ///     assemble the batch of introspection queries.
    /// </summary>
    /// <remarks>
    ///     The default is the dialect-neutral <see cref="DbCommandBuilder" />, which concatenates
    ///     every statement into one command and reads one result set per statement. Oracle
    ///     overrides it: ODP.NET will not execute several statements from a single command, so its
    ///     builder splits the batch and the reader chains across the pieces (weasel#474). A provider
    ///     that does not override this behaves exactly as it always has.
    /// </remarks>
    public virtual DbCommandBuilder CreateCommandBuilder(DbConnection conn) => new(conn);

    /// <summary>
    ///     The most parameters this dialect will accept in one command. Schema introspection batches
    ///     every object's query together, so this caps how many objects can be inspected per round
    ///     trip.
    /// </summary>
    /// <remarks>
    ///     The default suits the providers whose ceiling is PostgreSQL's 65535, set below it to leave
    ///     headroom rather than to work around a lower limit. SQL Server's ceiling is 2100 and is
    ///     overridden there.
    /// </remarks>
    public virtual int MaxParametersPerCommand => 60000;

    /// <summary>
    ///     Split rendered DDL into the pieces this dialect needs to receive as separate commands.
    /// </summary>
    /// <remarks>
    ///     The default is a single piece, which is what every dialect but SQL Server wants. SQL Server
    ///     overrides it because a stored procedure definition has to be the first statement of its
    ///     batch, and the separator that starts a new batch, <c>GO</c>, is a sqlcmd directive that the
    ///     server itself rejects (weasel#593). A provider that does not override this behaves exactly
    ///     as it always has.
    /// </remarks>
    public virtual IReadOnlyList<string> SplitIntoBatches(string sql) => [sql];

    public abstract void AssertValidIdentifier(string name);

    /// <summary>
    ///     Assert that a name this dialect will write into DDL but which is not a database object in
    ///     its own right — a column, a primary key constraint, a check constraint — is safe to emit.
    /// </summary>
    /// <remarks>
    ///     Same safety rules as <see cref="AssertValidIdentifier" />, without the length limit. A
    ///     local identifier is only ever emitted inside its own table's DDL and never addressed by
    ///     name afterwards, and <see cref="TableBase{TColumn,TIndex,TForeignKey}.TruncatedNameIdentifier" />
    ///     already reconciles a truncated one against the catalog — so refusing to create it would
    ///     reject schemas the delta comparison is built to handle (weasel#485).
    ///     <para>
    ///     The default defers to <see cref="AssertValidIdentifier" /> so an out-of-tree provider that
    ///     has not considered the distinction keeps the stricter behaviour. Every in-tree provider
    ///     overrides it.
    ///     </para>
    /// </remarks>
    public virtual void AssertValidLocalIdentifier(string name) => AssertValidIdentifier(name);

    /// <summary>
    ///     True when <paramref name="columnName" /> refers to an engine-managed
    ///     system / pseudo column that must never be emitted as a real column in
    ///     generated DDL (the engine rejects <c>CREATE TABLE</c> with such a name).
    ///     The default is that no name is reserved; provider migrators override for
    ///     their engine's system columns.
    ///     <para>
    ///     Used by the EF Core integration to skip properties EF maps to a system
    ///     column — e.g. Npgsql's <c>IsRowVersion()</c> maps a <c>uint</c>
    ///     concurrency token to PostgreSQL's implicit <c>xmin</c> column rather than
    ///     creating a new one (weasel#290).
    ///     </para>
    /// </summary>
    public virtual bool IsSystemColumn(string columnName) => false;

    /// <summary>
    ///     The column type to store a JSON document in when a caller building a migration from an
    ///     external model knows a column holds JSON but the model does not name its store type.
    /// </summary>
    /// <remarks>
    ///     Used by the EF Core integration for the container column of a <c>ToJson()</c> owned type
    ///     or complex property: EF's <c>GetContainerColumnType()</c> returns null unless the model
    ///     spells the type out, and the fallback used to be the literal <c>"jsonb"</c> — which is
    ///     PostgreSQL's answer emitted on every provider, so a <c>ToJson()</c> mapping produced
    ///     invalid DDL on SQL Server and everywhere else (weasel#628). Each provider's own
    ///     "complex type falls through to JSON storage" type is the right answer here, so the
    ///     overrides match <c>GetDatabaseType</c>'s final fallback.
    /// </remarks>
    public virtual string DefaultJsonColumnType => "jsonb";

    /// <summary>
    ///     Is this exception a transient failure to *connect* to the database — as opposed to a failure of
    ///     the migration itself — such that retrying the same work after a backoff is likely to succeed?
    ///     The default is <c>false</c>; provider-specific migrators override it with the error codes they
    ///     know to be transient.
    ///     <para>
    ///     Only connection-level refusals belong here. A DDL error is not transient, and blanket-retrying
    ///     one just delays a failure the operator needs to see.
    ///     </para>
    /// </summary>
    public virtual bool IsTransientConnectionFailure(Exception exception) => false;

    /// <summary>
    ///     Did this exception come from reading the catalog <em>while another applier was rewriting it</em>,
    ///     such that reading again is likely to succeed? Unlike
    ///     <see cref="IsTransientConnectionFailure" />, this is about the introspection read itself rather
    ///     than about connecting, and it is consulted by
    ///     <see cref="SchemaMigration.DetermineAsync(DbConnection, Migrator, CancellationToken, ISchemaObject[])" />,
    ///     which re-reads from scratch rather than retrying a statement.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         The default is <c>false</c>, which treats every introspection failure as real. That is the
    ///         safe direction to be wrong in: a provider that has not opted in behaves exactly as before,
    ///         and a genuine failure is never retried into a slower version of itself.
    ///     </para>
    ///     <para>
    ///         Two providers answer true today. Firebird (weasel#723): its catalog keeps a view's, routine's
    ///         or trigger's source in a BLOB, the row carries only the BLOB's id, and a concurrent
    ///         <c>CREATE OR ALTER</c> can collect the blob between the read of the row and the read of the
    ///         blob -- "BLOB not found", which is not a failure of anything the reader did. SQL Server
    ///         (weasel#900): a catalog read chosen as the victim of a deadlock with another connection's
    ///         DDL, error 1205.
    ///     </para>
    /// </remarks>
    public virtual bool IsConcurrentIntrospectionFailure(Exception exception) => false;

    /// <summary>
    ///     Release the pooled connections associated with the supplied connection, which is supplied closed
    ///     purely to identify the pool. The default is a no-op; provider-specific migrators override it with
    ///     their driver's pool-clearing call.
    ///     <para>
    ///     This hangs off <see cref="Migrator" /> rather than off a database class because it has to be
    ///     reachable for every provider: only PostgreSQL and SQLite have their own <c>IDatabase</c> base
    ///     class, while SQL Server, MySQL and Oracle databases are built on <see cref="DatabaseBase{T}" />
    ///     directly by consumers. Every database has a provider-specific <see cref="Migrator" />, so putting
    ///     it here means those consumers get pool release without implementing anything.
    ///     </para>
    ///     <para>
    ///     <b>Scope differs by provider.</b> The classic ADO.NET drivers key their pools by connection
    ///     string within the process, so clearing is process-wide for that connection string and will also
    ///     evict idle connections held by anything else using it. Connections currently in use are not
    ///     killed -- they are discarded when returned -- so this is safe, but it is a wider blast radius
    ///     than <c>PostgresqlDatabase</c>'s data-source-scoped override. Bear that in mind when calling this
    ///     from inside a running host rather than from one-shot tooling like <c>db-apply</c>.
    ///     </para>
    /// </summary>
    /// <param name="connection">An unopened connection identifying the pool to clear</param>
    /// <param name="ct">Cancellation Token</param>
    public virtual ValueTask ReleaseConnectionPoolAsync(DbConnection connection, CancellationToken ct = default) =>
        ValueTask.CompletedTask;

    /// <summary>
    ///     Ensures that the database referenced by the supplied connection's connection string exists,
    ///     creating it if necessary. This is a lightweight operation that only creates the database --
    ///     it does not run any schema migrations or DDL.
    /// </summary>
    /// <param name="connection">A connection whose ConnectionString identifies the target database</param>
    /// <param name="ct">Cancellation token</param>
    public virtual Task EnsureDatabaseExistsAsync(DbConnection connection, CancellationToken ct = default)
    {
        throw new NotSupportedException(
            $"EnsureDatabaseExistsAsync is not supported by {GetType().Name}. Override this method in a provider-specific migrator.");
    }

    /// <summary>
    ///     Generates SQL to delete all data from the specified tables.
    ///     Tables must be provided in deletion order (children first, parents last)
    ///     so that foreign key constraints are respected.
    /// </summary>
    /// <param name="tables">Table identifiers in child-first deletion order</param>
    /// <param name="resetIdentity">Whether to reset identity/sequence/autoincrement counters</param>
    /// <returns>SQL string ready for execution</returns>
    public abstract string GenerateDeleteAllSql(IReadOnlyList<DbObjectName> tables, bool resetIdentity = true);

    /// <summary>
    ///     <see cref="GenerateDeleteAllSql" /> for a provider that has to look at the database to know
    ///     what it can emit. The default answers with the connectionless form, which is right for every
    ///     provider whose reset statement is always valid.
    /// </summary>
    /// <remarks>
    ///     SQLite overrides it because <c>sqlite_sequence</c> exists in a database only once something
    ///     in it has been declared <c>AUTOINCREMENT</c>, and a <c>DELETE</c> naming a table that is not
    ///     there fails when the statement is prepared -- before any guard in the SQL itself could be
    ///     read (weasel#546).
    /// </remarks>
    public virtual Task<string> GenerateDeleteAllSqlAsync(
        DbConnection conn,
        IReadOnlyList<DbObjectName> tables,
        bool resetIdentity = true,
        CancellationToken ct = default
    )
    {
        return Task.FromResult(GenerateDeleteAllSql(tables, resetIdentity));
    }
}
