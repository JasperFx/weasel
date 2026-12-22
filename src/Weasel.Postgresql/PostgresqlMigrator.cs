using System.Data.Common;
using System.Text;
using JasperFx;
using JasperFx.Core;
using Npgsql;
using Weasel.Core;
using Weasel.Core.Migrations;
using Weasel.Postgresql.Migrations;
using Weasel.Postgresql.Tables;
using Weasel.Postgresql.Tables.Partitioning;

namespace Weasel.Postgresql;

public class PostgresqlMigrator: Migrator
{
    private const string BeginScript = @"DO $$
BEGIN";

    private const string EndScript = @"END
$$;
";

    public PostgresqlMigrator(): base(PostgresqlProvider.Instance.DefaultDatabaseSchemaName)
    {
    }

    /// <summary>
    ///     Used to validate database object name lengths against Postgresql's NAMEDATALEN property to avoid
    ///     Marten getting confused when comparing database schemas against the configuration. See
    ///     https://www.postgresql.org/docs/current/static/sql-syntax-lexical.html
    ///     for more information. This does NOT adjust NAMEDATALEN for you.
    /// </summary>
    public int NameDataLength { get; set; } = 64;

    /// <summary>
    ///     Build an index that is being added to a table which already exists with
    ///     <c>CREATE INDEX CONCURRENTLY</c>, without the caller having to mark each
    ///     <see cref="IndexDefinition.IsConcurrent" /> by hand. Default is false.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///     A plain <c>CREATE INDEX</c> holds ACCESS EXCLUSIVE on the table for the whole build, so on a
    ///     table with rows in it a migration is a write outage. Which of the two a given index needs is
    ///     not a property of the index — it is whether the table is being created (nothing to scan, and
    ///     the statement belongs inline in the <c>CREATE TABLE</c> script) or altered (rows to scan, and
    ///     a lock that matters). The delta already knows which, so this lets it decide instead of every
    ///     caller declaring it per index.
    ///     </para>
    ///     <para>
    ///     Off by default because it changes what a generated patch script is rather than only how fast
    ///     it runs: a concurrent build cannot run inside a transaction, so a written script ends with a
    ///     section of concurrent builds that has to run outside one (weasel#961; see
    ///     <see cref="ConcurrentIndexSectionHeader" />). Applying it through <see cref="PostgresqlMigrator" />
    ///     is unaffected — it already splits on the index-creation markers and each statement auto-commits. A failed
    ///     concurrent build also leaves an invalid index behind that has to be dropped before a retry,
    ///     where a transactional migration rolls back clean.
    ///     </para>
    /// </remarks>
    public bool BuildIndexesConcurrentlyOnAlter { get; set; }

    public override bool MatchesConnection(DbConnection connection)
    {
        return connection is NpgsqlConnection;
    }

    public override IDatabaseProvider Provider => PostgresqlProvider.Instance;

    /// <summary>
    ///     Write out a templated SQL script with all rules
    /// </summary>
    /// <param name="writer"></param>
    /// <param name="writeStep">A continuation to write the inner SQL</param>
    public override void WriteScript(TextWriter writer, Action<Migrator, TextWriter> writeStep)
    {
        if (IsTransactional)
        {
            writer.WriteLine("DO LANGUAGE plpgsql $tran$");
            writer.WriteLine("BEGIN");
            writer.WriteLine("");
        }

        if (Role.IsNotEmpty())
        {
            writer.WriteLine($"SET ROLE {Role};");
            writer.WriteLine("");
        }

        // The DO block is one transaction already, and plpgsql has no BEGIN/COMMIT statements to open
        // another: a delta that needs one (a partitioning rebuild, weasel#882) writes into this and leaves
        // its own out. Either body also collects the concurrent index builds, which cannot run in it
        // (weasel#961).
        IScriptBody body = IsTransactional ? new TransactionalScriptBody() : new ScriptBody();
        writeStep(this, (TextWriter)body);
        writer.Write(body.ToString());

        if (Role.IsNotEmpty())
        {
            writer.WriteLine("RESET ROLE;");
            writer.WriteLine("");
        }

        if (IsTransactional)
        {
            writer.WriteLine("");
            writer.WriteLine("END;");
            writer.WriteLine("$tran$;");
        }

        writeConcurrentIndexBuilds(writer, body.ConcurrentIndexBuilds);
    }

    /// <summary>
    ///     The first line of the section a written script ends with when it builds indexes concurrently
    ///     (weasel#961), or drops them concurrently (weasel#963).
    /// </summary>
    public const string ConcurrentIndexSectionHeader =
        "-- weasel: the statements below build indexes CONCURRENTLY (weasel#961).";

    // weasel#961. PostgreSQL refuses CREATE INDEX CONCURRENTLY inside a transaction block or a function, so a
    // script that carried one among its other DDL failed however it was applied: inside its own DO block, under
    // psql --single-transaction, or in a migration tool's per-script transaction. The builds go after the rest of
    // the script instead, each one as the index wrote it (the partitioned form's ON ONLY, per-partition builds and
    // ATTACHes together), under a header that says how to run them.
    private void writeConcurrentIndexBuilds(TextWriter writer, IReadOnlyList<string> builds)
    {
        if (builds.Count == 0)
        {
            return;
        }

        writer.WriteLine("");
        writer.WriteLine(ConcurrentIndexSectionHeader);
        writer.WriteLine("-- They must run outside a transaction, after everything above has committed, one statement at a time.");
        writer.WriteLine("-- PostgreSQL refuses CREATE INDEX CONCURRENTLY and DROP INDEX CONCURRENTLY inside a transaction block or a function, so they are");
        writer.WriteLine("-- not part of the script above. Do not apply them with psql --single-transaction or inside a migration");
        writer.WriteLine("-- tool's per-script transaction: give them a script of their own that runs without one.");
        writer.WriteLine("");

        if (Role.IsNotEmpty())
        {
            writer.WriteLine($"SET ROLE {Role};");
            writer.WriteLine("");
        }

        foreach (var build in builds)
        {
            writer.WriteLine(build);
        }

        if (Role.IsNotEmpty())
        {
            writer.WriteLine("");
            writer.WriteLine("RESET ROLE;");
        }
    }

    /// <summary>
    ///     Write the creation of one index. A concurrent build written into a script (<see cref="WriteScript" />)
    ///     is held back and written after the rest of it (weasel#961); anywhere else it is written in place, as
    ///     before. A concurrent drop comes through here too, between the same markers (weasel#963).
    /// </summary>
    internal static void WriteIndexCreation(TextWriter writer, string sql)
    {
        if (writer is IScriptBody body && sql.Contains(IndexDefinition.IndexCreationBeginComment, StringComparison.Ordinal))
        {
            body.ConcurrentIndexBuilds.Add(sql);
            return;
        }

        writer.WriteLine(sql);
    }

    public override void WriteSchemaCreationSql(IEnumerable<string> schemaNames, TextWriter writer)
    {
        writer.Write(BeginScript);

        foreach (var schemaName in schemaNames) WriteSql(schemaName, writer);

        writer.WriteLine(EndScript);
        writer.WriteLine();
    }

    public override void WriteSchemaDropSql(IEnumerable<string> schemaNames, TextWriter writer)
    {
        foreach (var schemaName in schemaNames)
        {
            writer.WriteLine(SchemaObjectsExtensions.DropStatementFor(schemaName));
        }
    }

    private static void WriteSql(string databaseSchemaName, TextWriter writer)
    {
        // Two independent hazards, and each guard here covers exactly one of them. Neither replaces the
        // other, so removing either reintroduces a real failure.
        //
        // The outer IF NOT EXISTS is about PERMISSIONS, not existence. PostgreSQL checks CREATE on the
        // *database* before it evaluates CREATE SCHEMA's own IF NOT EXISTS, so a role holding CREATE on the
        // schema but not on the database - the documented way to let an application own its own tables while
        // a migration role owns the schema - is refused with "42501 permission denied for database" even
        // when the schema is already there. Since every delta that touches a schema re-emits this statement,
        // that aborts the whole migration script, every table in it included, with nothing to do. Reading
        // pg_catalog.pg_namespace first costs one catalog lookup and asks for no privilege the caller has no
        // reason to hold. Weasel.SqlServer has always guarded this way - see
        // SqlServerMigrator.CreateSchemaStatementFor - and this brings PostgreSQL into line with it.
        // pg_namespace rather than information_schema.schemata deliberately: the latter is filtered by the
        // caller's privileges on the schema, and a schema it cannot see is exactly one it must not try to
        // create.
        //
        // Unquote before escaping, because the check and the create have to agree on what the name
        // is. ToQualifiedName below passes a name the caller already delimited straight through, and
        // DbObjectName.Parse hands one back whole -- it splits on '.' and keeps the parts as written --
        // so a table declared as "MySchema".things arrives here spelled with its quotes. pg_namespace
        // holds the bare name, so escaping the delimited spelling into the literal asks for
        // nspname = '"MySchema"', which nothing ever matches: the guard is then permanently false and
        // the 42501 above comes straight back for exactly the names that had to be quoted.
        //
        // The inner EXCEPTION block is about CONCURRENCY (#282) and is still required. No existence check,
        // this one or PostgreSQL's own, is concurrent-safe: two sessions can both pass it and then race on
        // the insert into pg_namespace, surfacing as "23505 duplicate key value violates unique constraint
        // pg_namespace_nspname_index" / "42P06 schema X already exists". Any other error still propagates.
        writer.WriteLine(
            $"""
                   IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = '{SchemaUtils.EscapeLiteral(SchemaUtils.Unquote(databaseSchemaName))}') THEN
                     BEGIN
                       EXECUTE 'CREATE SCHEMA IF NOT EXISTS {PostgresqlProvider.Instance.ToQualifiedName(databaseSchemaName)}';
                     EXCEPTION
                       WHEN duplicate_schema THEN NULL;
                       WHEN unique_violation THEN NULL;
                     END;
                   END IF;

             """);
    }

    /// <summary>
    ///     PostgreSQL reports every privilege refusal as <c>42501 insufficient_privilege</c> --
    ///     "permission denied for database", "permission denied for schema",
    ///     "must be owner of table" all land here (weasel#598).
    /// </summary>
    public override bool IsInsufficientPrivilege(Exception exception)
    {
        return exception is PostgresException { SqlState: PostgresErrorCodes.InsufficientPrivilege };
    }

    /// <summary>
    ///     Npgsql resolves the login itself, which covers the cases the generic connection-string
    ///     read cannot -- a data source built in code, or a password-less connection whose user
    ///     name came from the environment.
    /// </summary>
    public override string? RoleFor(DbConnection conn)
    {
        return conn is NpgsqlConnection npgsql && npgsql.UserName.IsNotEmpty()
            ? npgsql.UserName
            : base.RoleFor(conn);
    }

    protected override Task executeDelta(
        SchemaMigration migration,
        DbConnection conn,
        AutoCreate autoCreate,
        IMigrationLogger logger,
        CancellationToken ct = default
    ) => executeDelta(migration, conn, autoCreate, logger, lostRaces: 0, ct);

    /// <summary>
    ///     How many times one migration may lose a create race and be determined again before the
    ///     failure is reported. Each loss means another session committed objects this migration also
    ///     creates, so a second loss needs a third session; the bound is what keeps a genuine
    ///     <c>42P07</c> or <c>42710</c> from looping.
    /// </summary>
    private const int MaxLostCreateRaces = 3;

    private async Task executeDelta(
        SchemaMigration migration,
        DbConnection conn,
        AutoCreate autoCreate,
        IMigrationLogger logger,
        int lostRaces,
        CancellationToken ct
    )
    {
        foreach (var (sql, provisioning, explicitTransaction) in BuildMigrationCommands(migration, autoCreate))
        {
            var cmd = conn.CreateCommand(sql);
            if (provisioning)
            {
                cmd.WithProvisioningTimeout(ProvisioningCommandTimeout);
            }

            logger.SchemaChange(cmd.CommandText);

            try
            {
                await executeWithConcurrencyRetryAsync(cmd, explicitTransaction, ct).ConfigureAwait(false);
            }
            catch (Exception e)
            {
                if (explicitTransaction)
                {
                    // A statement that failed inside BEGIN leaves the transaction open and aborted, where
                    // an implicit one would have been rolled back. Close it, or every later command on
                    // this connection is refused with 25P02.
                    await rollbackAsync(cmd).ConfigureAwait(false);
                }

                if (lostRaces < MaxLostCreateRaces
                    && e is PostgresException race && IsLostCreateRace(race.SqlState, race.SchemaName))
                {
                    // Another session created what this command was creating, and has committed it. The
                    // failed command rolled back whole, and the commands before it are applied, so the
                    // migration is stale rather than wrong: determine it again against the catalog as it
                    // is now and apply what is still missing, which is nothing when the other session
                    // was creating the same thing. Re-running the same SQL would not do: only the table
                    // is IF NOT EXISTS, and the indexes after it would fail with 42P07 (weasel#918).
                    var objects = migration.Deltas.Select(x => x.SchemaObject).ToArray();
                    var redetermined = await SchemaMigration.DetermineAsync(conn, this, ct, objects)
                        .ConfigureAwait(false);

                    if (redetermined.Difference != SchemaPatchDifference.None)
                    {
                        await executeDelta(redetermined, conn, autoCreate, logger, lostRaces + 1, ct)
                            .ConfigureAwait(false);
                    }

                    return;
                }

                var failure = TranslateMigrationFailure(conn, cmd.CommandText, e);

                if (logger is DefaultMigrationLogger)
                {
                    if (ReferenceEquals(failure, e))
                    {
                        throw;
                    }

                    throw failure;
                }

                logger.OnFailure(cmd, failure);
            }
        }
    }

    /// <summary>
    ///     The migration's DDL in execution order, one entry per command. Index creation is split out as
    ///     before, and an extension install runs as a command of its own flagged as provisioning, so it
    ///     gets <see cref="Migrator.ProvisioningCommandTimeout" /> while the rest keep the connection's
    ///     timeout (weasel#875).
    /// </summary>
    /// <remarks>
    ///     Each command runs as one transaction. Npgsql sends a command's statements as one pipeline, which
    ///     PostgreSQL runs in an implicit transaction, and that is enough for everything but
    ///     <c>LOCK TABLE</c>, which PostgreSQL only takes inside a transaction block. A partitioning
    ///     rebuild locks its table (weasel#882), so in a migration with one every command other than a
    ///     concurrent index build is wrapped in <c>BEGIN</c> / <c>COMMIT</c>: the same transaction it ran
    ///     in before, opened explicitly. The rebuild writes no transaction of its own into it.
    /// </remarks>
    internal IReadOnlyList<(string Sql, bool Provisioning, bool ExplicitTransaction)> BuildMigrationCommands(
        SchemaMigration migration, AutoCreate autoCreate)
    {
        migration.AssertPatchingIsValid(autoCreate);

        var explicitTransactions = migration.Deltas.Any(x => x is TableDelta { PartitionDelta: PartitionDelta.Rebuild });

        var commands = new List<(string Sql, bool Provisioning, bool ExplicitTransaction)>();
        StringWriter newWriter() => explicitTransactions ? new OneTransactionWriter() : new StringWriter();
        var writer = newWriter();

        void flush()
        {
            foreach (var (sql, concurrentIndex) in splitOnIndexCreation(writer.ToString()))
            {
                if (explicitTransactions && !concurrentIndex && sql.IsNotEmpty() && sql.Trim().IsNotEmpty())
                {
                    commands.Add(($"begin;{Environment.NewLine}{sql}{Environment.NewLine}commit;{Environment.NewLine}", false, true));
                }
                else
                {
                    commands.Add((sql, false, false));
                }
            }

            writer = newWriter();
        }

        if (migration.Schemas.Any())
        {
            WriteSchemaCreationSql(migration.Schemas, writer);
        }

        foreach (var delta in migration.Deltas)
        {
            if (delta.SchemaObject is Extension)
            {
                var extension = new StringWriter();
                if (WriteUpdate(extension, delta))
                {
                    flush();
                    commands.Add((extension.ToString(), true, false));
                }

                continue;
            }

            WriteUpdate(writer, delta);
        }

        migration.WriteDeferredForeignKeys(writer, this);
        flush();

        return commands;
    }

    /// <summary>
    ///     The script split into commands on the index creation markers, each flagged with whether it is a
    ///     concurrent index build: the part between a begin and an end marker, which cannot run inside a
    ///     transaction block. Empty parts are dropped, as the plain split on both markers did.
    /// </summary>
    private static IEnumerable<(string Sql, bool ConcurrentIndex)> splitOnIndexCreation(string script)
    {
        var position = 0;
        while (position < script.Length)
        {
            var begin = script.IndexOf(IndexDefinition.IndexCreationBeginComment, position, StringComparison.Ordinal);
            if (begin < 0)
            {
                yield return (script.Substring(position), false);
                yield break;
            }

            if (begin > position)
            {
                yield return (script.Substring(position, begin - position), false);
            }

            var start = begin + IndexDefinition.IndexCreationBeginComment.Length;
            var end = script.IndexOf(IndexDefinition.IndexCreationEndComment, start, StringComparison.Ordinal);
            if (end < 0)
            {
                if (start < script.Length)
                {
                    yield return (script.Substring(start), true);
                }

                yield break;
            }

            if (end > start)
            {
                yield return (script.Substring(start, end - start), true);
            }

            position = end + IndexDefinition.IndexCreationEndComment.Length;
        }
    }

    /// <summary>
    ///     True when the SQL a delta writes into <paramref name="writer" /> already runs inside one transaction
    ///     that the migrator opened. That is every command of a migration applied with a partitioning rebuild
    ///     in it, which the migrator wraps in <c>BEGIN</c> / <c>COMMIT</c>, and the <c>DO</c> block of a
    ///     transactional script (<see cref="Migrator.IsTransactional" />).
    ///     <para>
    ///         A custom delta that needs a transaction block for its own statements, such as a
    ///         <c>LOCK TABLE</c>, checks this in <c>WriteUpdate</c> and writes its own <c>begin;</c> and
    ///         <c>commit;</c> only when it is false. Inside the migrator's transaction, its own
    ///         <c>commit;</c> would end that transaction early and leave the rest of the command outside it.
    ///     </para>
    /// </summary>
    /// <param name="writer">The writer the migrator handed to the delta's <c>WriteUpdate</c></param>
    public static bool RunsInOneTransaction(TextWriter writer) => writer is OneTransactionWriter;

    /// <summary>
    ///     A script whose statements run as one transaction that something else has opened
    /// </summary>
    private class OneTransactionWriter: StringWriter;

    /// <summary>
    ///     What <see cref="WriteScript" /> hands its continuation: the script's body, and the concurrent index
    ///     builds held back from it (weasel#961)
    /// </summary>
    private interface IScriptBody
    {
        List<string> ConcurrentIndexBuilds { get; }
    }

    private sealed class TransactionalScriptBody: OneTransactionWriter, IScriptBody
    {
        public List<string> ConcurrentIndexBuilds { get; } = new();
    }

    private sealed class ScriptBody: StringWriter, IScriptBody
    {
        public List<string> ConcurrentIndexBuilds { get; } = new();
    }

    private static async Task rollbackAsync(DbCommand failed)
    {
        if (failed.Connection is not { State: System.Data.ConnectionState.Open } conn)
        {
            return;
        }

        try
        {
            await using var rollback = conn.CreateCommand();
            rollback.CommandText = "rollback;";
            // Not the migration's token: a cancelled migration still has to close its transaction
            await rollback.ExecuteNonQueryAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception)
        {
            // Best effort: the failure that got here is the one to report
        }
    }

    /// <summary>
    ///     Maximum number of attempts (including the first) for a single migration
    ///     statement that fails with a transient catalog-concurrency error. The
    ///     migration DDL Weasel emits is idempotent (<c>IF NOT EXISTS</c> /
    ///     <c>CREATE OR REPLACE</c>) and each statement auto-commits independently,
    ///     so re-running a statement that lost a catalog race is safe.
    /// </summary>
    private const int MaxConcurrencyRetries = 3;

    /// <summary>
    ///     Execute a single migration statement, retrying a bounded number of times
    ///     on the transient PostgreSQL catalog-concurrency errors that surface when
    ///     two sessions lazily ensure storage against the same database at once
    ///     (weasel#293, follow-up to #282). A jittered backoff keeps two racers from
    ///     retrying in lockstep. A create that lost the race to create the same object is
    ///     not retried here: see <see cref="IsLostCreateRace" />.
    /// </summary>
    private static async Task executeWithConcurrencyRetryAsync(DbCommand cmd, bool explicitTransaction,
        CancellationToken ct)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                return;
            }
            catch (PostgresException e)
                when (attempt < MaxConcurrencyRetries && IsTransientCatalogConcurrency(e.SqlState, e.MessageText))
            {
                var delayMs = (50 * attempt) + Random.Shared.Next(0, 50);
                await Task.Delay(delayMs, ct).ConfigureAwait(false);

                // The command opened its transaction with BEGIN, so the failure left it aborted rather
                // than rolled back, and running the command again inside it would fail with 25P02
                if (explicitTransaction)
                {
                    await rollbackAsync(cmd).ConfigureAwait(false);
                }

                // Some transient PostgreSQL errors (40P01 deadlock_detected and
                // XX000 "tuple concurrently updated" in particular) leave the
                // underlying Npgsql connection in a Closed or Broken state —
                // Npgsql moves a connection to Broken when the server-side
                // error has aborted the session. Without this guard, the next
                // ExecuteNonQueryAsync on the same cmd throws
                // InvalidOperationException("Connection is not open"), which
                // falls out of the catch filter (not a PostgresException) and
                // surfaces as a hard migration failure — defeating the retry.
                //
                // Repro before this guard: recurring intermittent failure on
                // EventSourcingTests.end_to_end_event_capture_and_fetching_the_stream.
                // query_before_saving(tenancyStyle: Conjoined) in JasperFx/marten
                // PRs #4576, #4578, #4582, #4584 — all hit this exact path.
                await EnsureConnectionOpenAsync(cmd, ct).ConfigureAwait(false);
            }
        }
    }

    /// <summary>
    ///     Re-open a <see cref="DbCommand"/>'s connection if a previous
    ///     transient failure has left it in a non-<see cref="ConnectionState.Open"/>
    ///     state. A <see cref="ConnectionState.Broken"/> connection must be
    ///     closed first — <c>OpenAsync</c> on a Broken connection throws. Pure
    ///     over <see cref="DbCommand"/> + <see cref="ConnectionState"/> so the
    ///     reopen rules can be exercised with a fake command in
    ///     <c>PostgresqlMigratorConcurrencyRetryTests</c>.
    /// </summary>
    internal static async Task EnsureConnectionOpenAsync(DbCommand cmd, CancellationToken ct)
    {
        if (cmd.Connection is null) return;
        if (cmd.Connection.State == System.Data.ConnectionState.Open) return;

        if (cmd.Connection.State == System.Data.ConnectionState.Broken)
        {
            await cmd.Connection.CloseAsync().ConfigureAwait(false);
        }

        await cmd.Connection.OpenAsync(ct).ConfigureAwait(false);
    }

    /// <summary>
    ///     True for the PostgreSQL SQLSTATEs that signal a transient, retry-safe
    ///     concurrency conflict while applying idempotent migration DDL:
    ///     <list type="bullet">
    ///         <item><c>40001</c> serialization_failure</item>
    ///         <item><c>40P01</c> deadlock_detected</item>
    ///         <item>
    ///             <c>XX000</c> internal_error <b>only</b> when the message is
    ///             "tuple concurrently updated" — two backends updated the same
    ///             system-catalog row (e.g. <c>pg_proc</c> under concurrent
    ///             <c>CREATE OR REPLACE FUNCTION</c>). <c>XX000</c> is a catch-all,
    ///             so the message guard prevents blanket-retrying unrelated
    ///             internal errors.
    ///         </item>
    ///     </list>
    ///     Pure over the two string inputs so it is unit-testable without
    ///     constructing a <see cref="PostgresException" />.
    /// </summary>
    internal static bool IsTransientCatalogConcurrency(string? sqlState, string? messageText)
    {
        return sqlState switch
        {
            PostgresErrorCodes.SerializationFailure => true,
            PostgresErrorCodes.DeadlockDetected => true,
            PostgresErrorCodes.InternalError =>
                messageText is not null
                && messageText.Contains("tuple concurrently updated", StringComparison.OrdinalIgnoreCase),
            _ => false
        };
    }

    /// <summary>
    ///     True when a create lost a race with another session creating the same object (weasel#918).
    ///     <c>CREATE TABLE IF NOT EXISTS</c>, like every other <c>IF NOT EXISTS</c> PostgreSQL offers, is not
    ///     atomic: it checks the catalog for the name and then inserts, so a session that passes the check
    ///     while another session's create is still uncommitted waits on that session's catalog entry, and
    ///     once it commits fails with one of:
    ///     <list type="bullet">
    ///         <item>
    ///             <c>23505</c> unique_violation <b>on a catalog index</b>, such as
    ///             <c>pg_type_typname_nsp_index</c> for a table's row type or <c>pg_class_relname_nsp_index</c>
    ///             for a relation. The schema of the violated index is the guard: a unique violation in any
    ///             other schema is a user index refusing duplicate data, which no retry will fix.
    ///         </item>
    ///         <item><c>42P07</c> duplicate_table, when the second check inside the create sees it</item>
    ///         <item>
    ///             <c>42710</c> duplicate_object, <c>type "..." already exists</c>, when the other session
    ///             commits after this one's relation-name check but before its row-type check. Rare, and only
    ///             seen under many sessions at once; CI caught it on the 10.0.0 release PR.
    ///         </item>
    ///     </list>
    ///     By the time this error is raised the other session has committed, so the migration that lost is
    ///     stale and <c>executeDelta</c> determines it again rather than reporting a failure. Made once
    ///     here for every object type, rather than written into the DDL of each as the schema guard of
    ///     weasel#282 is.
    /// </summary>
    internal static bool IsLostCreateRace(string? sqlState, string? schemaName)
    {
        return sqlState switch
        {
            PostgresErrorCodes.UniqueViolation => schemaName == "pg_catalog",
            PostgresErrorCodes.DuplicateTable => true,
            PostgresErrorCodes.DuplicateObject => true,
            _ => false
        };
    }

    /// <summary>
    ///     Clears the connection-string-keyed pool for the supplied connection.
    ///     <para>
    ///     <see cref="PostgresqlDatabase" /> overrides <c>ReleaseConnectionPoolAsync</c> to clear its
    ///     <see cref="NpgsqlDataSource" /> directly, which is more precise, so this is only reached by
    ///     PostgreSQL databases built on <see cref="DatabaseBase{T}" /> with a connection string instead.
    ///     Without it those databases would be the one provider combination that silently released nothing.
    ///     </para>
    /// </summary>
    public override ValueTask ReleaseConnectionPoolAsync(DbConnection connection, CancellationToken ct = default)
    {
        if (connection is NpgsqlConnection npgsql)
        {
            NpgsqlConnection.ClearPool(npgsql);
        }

        return ValueTask.CompletedTask;
    }

    public override bool IsTransientConnectionFailure(Exception exception)
    {
        // Npgsql does not always surface the server's refusal bare. An NpgsqlMultiHostDataSource (which
        // PostgresqlDatabase.CreateConnection explicitly supports) aggregates its per-host failures, and a
        // failure to connect commonly arrives as an outer exception wrapping the PostgresException that
        // actually carries the SQLSTATE. Matching only the outermost exception would leave this predicate --
        // and therefore the whole retry -- inert for exactly the case it exists to handle.
        foreach (var e in ExceptionChain.Flatten(exception))
        {
            if (e is PostgresException pg && IsTransientConnectionFailure(pg.SqlState)) return true;
        }

        return false;
    }

    /// <summary>
    ///     True for the PostgreSQL SQLSTATEs that signal a transient refusal to accept a new connection,
    ///     where the same work retried after a backoff is likely to get through (weasel#356):
    ///     <list type="bullet">
    ///         <item><c>53300</c> too_many_connections — the server is at <c>max_connections</c></item>
    ///         <item><c>53400</c> configuration_limit_exceeded</item>
    ///         <item><c>57P03</c> cannot_connect_now — the server is still starting up</item>
    ///     </list>
    ///     Deliberately excludes the rest of class 53 (insufficient_resources): <c>53100</c> disk_full and
    ///     <c>53200</c> out_of_memory are real conditions that retrying will not clear.
    ///     Pure over the SQLSTATE so it is unit-testable without constructing a
    ///     <see cref="PostgresException" />.
    /// </summary>
    internal static bool IsTransientConnectionFailure(string? sqlState)
    {
        return sqlState is PostgresErrorCodes.TooManyConnections
            or PostgresErrorCodes.ConfigurationLimitExceeded
            or PostgresErrorCodes.CannotConnectNow;
    }

    public override string ToExecuteScriptLine(string scriptName)
    {
        return $"\\i {scriptName}";
    }

    public static string CreateSchemaStatementFor(string schemaName)
    {
        return $"create schema if not exists {PostgresqlProvider.Instance.ToQualifiedName(schemaName)};";
    }

    /// <summary>
    ///     PostgreSQL's implicit system columns. PostgreSQL rejects
    ///     <c>CREATE TABLE</c> with a column named any of these
    ///     ("42701: column name X conflicts with a system column name"), so they
    ///     must be skipped when generating DDL. <c>oid</c> is intentionally
    ///     excluded — it is no longer a system column on ordinary tables (PG 12+)
    ///     and is a valid user column name.
    /// </summary>
    private static readonly HashSet<string> SystemColumns =
        new(StringComparer.OrdinalIgnoreCase) { "tableoid", "xmin", "cmin", "xmax", "cmax", "ctid" };

    public override bool IsSystemColumn(string columnName) => SystemColumns.Contains(columnName);

    /// <summary>
    ///     The character PostgreSQL delimits identifiers with. A <c>"</c> closes a quoted identifier, and
    ///     <see cref="SchemaUtils.QuoteName(string)" /> does not double an embedded one -- so a name carrying one
    ///     does not stay inside its own quotes. The rest of what is rejected is universal and lives in
    ///     <see cref="IdentifierValidation" />.
    /// </summary>
    private const string UnsafeIdentifierCharacters = "\"";

    /// <summary>
    ///     Validates a database object name before it is written into DDL.
    /// </summary>
    /// <remarks>
    ///     This is the only identifier check in the stack -- <see cref="DbObjectName" /> and
    ///     <see cref="PostgresqlObjectName" /> do no validation of their own -- so it rejects the characters
    ///     that let a name escape the statement it is written into: the double quote above, plus the
    ///     semicolon, the single quote and whitespace that <see cref="IdentifierValidation.FindProblem" />
    ///     rejects for every provider (weasel#416).
    /// </remarks>
    public override void AssertValidIdentifier(string name)
    {
        AssertValidLocalIdentifier(name);

        if (name.Length < NameDataLength)
        {
            return;
        }

        throw new PostgresqlIdentifierTooLongException(NameDataLength, name);
    }

    /// <summary>
    ///     The safety half of <see cref="AssertValidIdentifier" />, without the length limit.
    /// </summary>
    /// <remarks>
    ///     A column, primary key or check constraint name is only ever emitted inside its own
    ///     table's DDL and is never addressed by name afterwards, and the delta comparison already
    ///     reads both sides through TruncatedNameIdentifier so a name PostgreSQL truncated still
    ///     matches. Refusing to create one would reject schemas the rest of Weasel handles
    ///     (weasel#485). The safety rules still apply in full.
    /// </remarks>
    public override void AssertValidLocalIdentifier(string name)
    {
        var problem = IdentifierValidation.FindProblem(name, UnsafeIdentifierCharacters);
        if (problem != null)
        {
            throw new PostgresqlIdentifierInvalidException(name, problem);
        }
    }

    public override async Task EnsureDatabaseExistsAsync(DbConnection connection, CancellationToken ct = default)
    {
        var builder = new NpgsqlConnectionStringBuilder(connection.ConnectionString);
        var databaseName = builder.Database;

        if (string.IsNullOrEmpty(databaseName))
        {
            throw new ArgumentException("The connection string does not specify a database name.");
        }

        builder.Database = "postgres";
        await using var adminConn = new NpgsqlConnection(builder.ConnectionString);
        await adminConn.OpenAsync(ct).ConfigureAwait(false);

        if (!await adminConn.DatabaseExists(databaseName, ct).ConfigureAwait(false))
        {
            try
            {
                await new DatabaseSpecification().BuildDatabase(adminConn, databaseName, ProvisioningCommandTimeout, ct)
                    .ConfigureAwait(false);
            }
            catch (PostgresException e) when (e.SqlState == PostgresErrorCodes.DuplicateDatabase)
            {
                // A concurrent caller created it between the existence check and this statement
                // (weasel#415). That is the outcome we wanted anyway. Unlike SQL Server, PostgreSQL
                // accepts connections to the new database as soon as CREATE DATABASE returns, so
                // there is nothing further to wait for.
            }
        }
    }

    public override ITable CreateTable(DbObjectName identifier)
    {
        return new Tables.Table(identifier);
    }

    public override SequenceBase CreateSequence(DbObjectName identifier)
    {
        return new Sequence(identifier);
    }

    public DatabaseWithTables CreateDatabase(NpgsqlDataSource dataSource)
    {
        var builder = new NpgsqlConnectionStringBuilder(dataSource.ConnectionString);
        return new DatabaseWithTables(builder.Database ?? "weasel", dataSource);
    }

    public override IDatabaseWithTables CreateDatabase(DbConnection connection, string? identifier = null)
    {
        if (connection is not NpgsqlConnection)
        {
            throw new ArgumentException("Expected NpgsqlConnection", nameof(connection));
        }

        var dataSource = new NpgsqlDataSourceBuilder(connection.ConnectionString).Build();
        var builder = new NpgsqlConnectionStringBuilder(connection.ConnectionString);
        return new DatabaseWithTables(identifier ?? builder.Database ?? "weasel", dataSource);
    }

    public override string GenerateDeleteAllSql(IReadOnlyList<DbObjectName> tables, bool resetIdentity = true)
    {
        if (tables.Count == 0)
        {
            return string.Empty;
        }

        var sb = new StringBuilder();
        sb.Append("TRUNCATE TABLE ");
        sb.Append(string.Join(", ", tables.Select(t => t.QualifiedName)));

        if (resetIdentity)
        {
            sb.Append(" RESTART IDENTITY");
        }

        sb.Append(" CASCADE;");

        return sb.ToString();
    }

    public override IDatabaseWithTables CreateDatabase(DbDataSource dataSource, string? identifier = null)
    {
        if (dataSource is not NpgsqlDataSource npgsqlDataSource)
        {
            return base.CreateDatabase(dataSource, identifier);
        }

        var builder = new NpgsqlConnectionStringBuilder(dataSource.ConnectionString);
        return new DatabaseWithTables(identifier ?? builder.Database ?? "weasel", npgsqlDataSource);
    }
}
