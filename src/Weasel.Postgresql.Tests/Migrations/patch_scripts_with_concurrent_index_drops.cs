using System.Text.RegularExpressions;
using JasperFx;
using Shouldly;
using Weasel.Core;
using Weasel.Postgresql.Tables;
using Xunit;

namespace Weasel.Postgresql.Tests.Migrations;

/// <summary>
///     weasel#963, the follow-up to weasel#961. A concurrent index's drop was written as <c>DROP INDEX CONCURRENTLY</c>
///     among the rest of the DDL, as in a rollback (<c>.drop</c>) script. PostgreSQL refuses it inside a transaction block, a function or a multi-statement command (25001), so
///     those scripts failed when applied in a transaction. A concurrent drop now goes where a concurrent build goes,
///     unless the script recreates the index in place straight after it, and an index on a partitioned table is
///     dropped plainly.
/// </summary>
[Collection("concurrent_partition_indexes")]
public partial class patch_scripts_with_concurrent_index_drops: IntegrationContext
{
    private const string Header = PostgresqlMigrator.ConcurrentIndexSectionHeader;

    public patch_scripts_with_concurrent_index_drops()
        : base("gh963_drops", ConnectionSource.ConcurrentIndexConnectionString)
    {
    }

    public override async ValueTask InitializeAsync()
    {
        await ResetSchema();
    }

    private Table plainTable(bool withIndex, string indexedColumn = "body")
    {
        var table = new Table(new PostgresqlObjectName(SchemaName, "docs"));
        table.AddColumn<Guid>("id").AsPrimaryKey();
        table.AddColumn<string>("body");
        table.AddColumn<int>("rank");

        if (withIndex)
        {
            table.Indexes.Add(new IndexDefinition("idx_gh963_docs") { Columns = [indexedColumn], IsConcurrent = true });
        }

        return table;
    }

    private Table partitionedTable(bool withIndex)
    {
        var table = new Table(new PostgresqlObjectName(SchemaName, "partitioned"));
        table.AddColumn<Guid>("id").AsPrimaryKey();
        table.AddColumn<string>("tenant_id").AsPrimaryKey().NotNull()
            .PartitionByListValues()
            .AddPartition("one", "one")
            .AddPartition("two", "two");
        table.AddColumn<string>("body");

        if (withIndex)
        {
            table.Indexes.Add(new IndexDefinition("idx_gh963_part_body") { Columns = ["body"], IsConcurrent = true });
        }

        return table;
    }

    // A concurrent index on a generated column: a changed generation expression drops and re-adds the column, and the
    // delta drops and recreates the index around that (weasel#638)
    private Table generatedTable(string path)
    {
        var table = new Table(new PostgresqlObjectName(SchemaName, "generated"));
        table.AddColumn<int>("id").AsPrimaryKey();
        table.AddColumn("data", "jsonb").NotNull();
        table.AddColumn<string>("gc_name").GeneratedAs($"data->>'{path}'");

        table.Indexes.Add(new IndexDefinition("idx_gh963_gc_name") { Columns = ["gc_name"], IsConcurrent = true });
        return table;
    }

    /// <summary>
    ///     The patch that takes the database to <paramref name="expected" /> and its rollback, written as
    ///     <c>WriteMigrationFileAsync</c> writes the two files.
    /// </summary>
    private async Task<(string Patch, string Rollback)> writeScriptsAsync(Table expected, bool transactional = true)
    {
        await using var conn = await theDataSource.OpenConnectionAsync();
        var migration = await SchemaMigration.DetermineAsync(conn, expected);
        migration.Difference.ShouldBe(SchemaPatchDifference.Update);

        var migrator = new PostgresqlMigrator { IsTransactional = transactional };

        var patch = new StringWriter();
        migrator.WriteScript(patch, (r, w) => migration.WriteAllUpdates(w, r, AutoCreate.All));

        var rollback = new StringWriter();
        migrator.WriteScript(rollback, (r, w) => migration.WriteAllRollbacks(w, r));

        return (patch.ToString(), rollback.ToString());
    }

    /// <summary>
    ///     Apply a script the way a migration tool does: the script in one transaction, then the section the header
    ///     opens one statement at a time with no transaction around them, as the header asks.
    /// </summary>
    private async Task applyLikeAMigrationToolAsync(string script)
    {
        var split = script.IndexOf(Header, StringComparison.Ordinal);
        var transactional = split < 0 ? script : script[..split];
        var outside = split < 0 ? string.Empty : script[split..];

        await using (var conn = await theDataSource.OpenConnectionAsync())
        {
            await using var tx = await conn.BeginTransactionAsync();
            await using var cmd = conn.CreateCommand();
            cmd.Transaction = tx;
            cmd.CommandText = transactional;
            await cmd.ExecuteNonQueryAsync();
            await tx.CommitAsync();
        }

        foreach (var statement in StatementEnd().Split(outside).Select(stripComments).Where(x => x.Length > 0))
        {
            await using var conn = await theDataSource.OpenConnectionAsync();
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = statement;
            await cmd.ExecuteNonQueryAsync();
        }
    }

    private static string stripComments(string sql)
        => string.Join(Environment.NewLine,
            sql.Split('\n').Select(x => x.TrimEnd('\r')).Where(x => !x.TrimStart().StartsWith("--"))).Trim();

    [GeneratedRegex(@";[ \t]*\r?$", RegexOptions.Multiline)]
    private static partial Regex StatementEnd();

    private async Task<bool> indexExistsAsync(string name)
    {
        await using var conn = await theDataSource.OpenConnectionAsync();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = "select count(*) from pg_class c join pg_namespace n on n.oid = c.relnamespace "
                          + "where n.nspname = @schema and c.relname = @name";
        cmd.Parameters.AddWithValue("schema", SchemaName);
        cmd.Parameters.AddWithValue("name", name);
        return (long)(await cmd.ExecuteScalarAsync())! > 0;
    }

    private async Task shouldMatchAsync(Table expected)
    {
        await using var conn = await theDataSource.OpenConnectionAsync();
        (await SchemaMigration.DetermineAsync(conn, expected)).Difference.ShouldBe(SchemaPatchDifference.None);
    }

    [Fact]
    public async Task a_rollback_writes_the_concurrent_drop_after_the_transactional_script()
    {
        await CreateSchemaObjectInDatabase(plainTable(false));

        var (_, rollback) = await writeScriptsAsync(plainTable(true));

        var header = rollback.IndexOf(Header, StringComparison.Ordinal);
        header.ShouldBeGreaterThan(0);

        // Nothing concurrent inside the DO block, which is a function as far as PostgreSQL is concerned
        var endOfBlock = rollback.IndexOf("$tran$;", StringComparison.Ordinal);
        endOfBlock.ShouldBeGreaterThan(0);
        endOfBlock.ShouldBeLessThan(header);
        rollback[..header].ShouldNotContain("CONCURRENTLY", Case.Insensitive);

        stripComments(rollback[header..]).ShouldContain("drop index concurrently if exists", Case.Insensitive);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task a_rollback_that_drops_a_concurrent_index_applies_in_a_transaction(bool transactional)
    {
        var before = plainTable(false);
        await CreateSchemaObjectInDatabase(before);

        var (patch, rollback) = await writeScriptsAsync(plainTable(true), transactional);

        await applyLikeAMigrationToolAsync(patch);
        (await indexExistsAsync("idx_gh963_docs")).ShouldBeTrue();

        await applyLikeAMigrationToolAsync(rollback);

        (await indexExistsAsync("idx_gh963_docs")).ShouldBeFalse();
        await shouldMatchAsync(before);
    }

    /// <summary>
    ///     A changed index is dropped and created again under the same name. Its rollback drops the new definition and
    ///     restores the old one in place, so the drop stays where it is, written plainly: held back to the end, it would
    ///     run after the restore.
    /// </summary>
    [Fact]
    public async Task a_rollback_of_a_changed_concurrent_index_restores_the_old_definition()
    {
        var before = plainTable(true);
        await CreateSchemaObjectInDatabase(before);

        var (patch, rollback) = await writeScriptsAsync(plainTable(true, indexedColumn: "rank"));

        await applyLikeAMigrationToolAsync(patch);
        await shouldMatchAsync(plainTable(true, indexedColumn: "rank"));

        stripComments(rollback).ShouldNotContain("drop index concurrently", Case.Insensitive);

        await applyLikeAMigrationToolAsync(rollback);

        (await indexExistsAsync("idx_gh963_docs")).ShouldBeTrue();
        await shouldMatchAsync(before);
    }

    /// <summary>
    ///     PostgreSQL cannot drop a partitioned index concurrently at all, so its drop is always written plainly.
    /// </summary>
    [Fact]
    public async Task a_rollback_drops_a_partitioned_index_plainly()
    {
        var before = partitionedTable(false);
        await CreateSchemaObjectInDatabase(before);

        var (patch, rollback) = await writeScriptsAsync(partitionedTable(true));

        await applyLikeAMigrationToolAsync(patch);
        (await indexExistsAsync("idx_gh963_part_body")).ShouldBeTrue();

        stripComments(rollback).ShouldNotContain("drop index concurrently", Case.Insensitive);

        await applyLikeAMigrationToolAsync(rollback);

        (await indexExistsAsync("idx_gh963_part_body")).ShouldBeFalse();
        await shouldMatchAsync(before);
    }

    /// <summary>
    ///     A changed generation expression drops and re-adds the column, and the index on it is dropped before that and
    ///     created again after it, in place (weasel#638). The drop stays in place and is written plainly: held back to
    ///     the end of the script, it would drop the index the script had just created again.
    /// </summary>
    [Fact]
    public async Task a_recreated_index_on_a_regenerated_column_is_dropped_in_place()
    {
        await CreateSchemaObjectInDatabase(generatedTable("name"));
        var expected = generatedTable("full_name");

        var (patch, _) = await writeScriptsAsync(expected);

        stripComments(patch).ShouldNotContain("drop index concurrently", Case.Insensitive);
        var drop = patch.IndexOf("drop index if exists", StringComparison.OrdinalIgnoreCase);
        drop.ShouldBeGreaterThan(0);
        drop.ShouldBeLessThan(patch.IndexOf("drop column gc_name", StringComparison.OrdinalIgnoreCase));

        await applyLikeAMigrationToolAsync(patch);

        (await indexExistsAsync("idx_gh963_gc_name")).ShouldBeTrue();
        await shouldMatchAsync(expected);
    }

    /// <summary>
    ///     The same change applied through the migrator, which runs the drop with the column's drop and re-add in one
    ///     command, and so in one implicit transaction.
    /// </summary>
    [Fact]
    public async Task a_recreated_concurrent_index_applies_through_the_migrator()
    {
        await CreateSchemaObjectInDatabase(generatedTable("name"));
        var expected = generatedTable("full_name");

        await using var conn = await theDataSource.OpenConnectionAsync();
        var migration = await SchemaMigration.DetermineAsync(conn, expected);
        await new PostgresqlMigrator().ApplyAllAsync(conn, migration, AutoCreate.CreateOrUpdate);

        (await indexExistsAsync("idx_gh963_gc_name")).ShouldBeTrue();
        await shouldMatchAsync(expected);
    }
}
