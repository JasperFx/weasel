using System.Text.RegularExpressions;
using JasperFx;
using Npgsql;
using Shouldly;
using Weasel.Core;
using Weasel.Postgresql.Tables;
using Xunit;

namespace Weasel.Postgresql.Tests.Migrations;

/// <summary>
///     weasel#961. A written patch script used to carry <c>CREATE INDEX CONCURRENTLY</c> among the rest of its DDL,
///     inside the script's own <c>DO</c> block when it is transactional. PostgreSQL refuses a concurrent build inside a
///     transaction block or a function, so the script failed however it was applied. The migrator now writes the
///     concurrent builds after the rest of the script, under a comment block saying they must run outside a
///     transaction.
/// </summary>
[Collection("concurrent_partition_indexes")]
public partial class patch_scripts_with_concurrent_indexes: IntegrationContext
{
    private const string Header = PostgresqlMigrator.ConcurrentIndexSectionHeader;

    public patch_scripts_with_concurrent_indexes()
        : base("gh961_patch", ConnectionSource.ConcurrentIndexConnectionString)
    {
    }

    public override async ValueTask InitializeAsync()
    {
        await ResetSchema();
    }

    private Table plainTable(bool withIndex)
    {
        var table = new Table(new PostgresqlObjectName(SchemaName, "docs"));
        table.AddColumn<Guid>("id").AsPrimaryKey();
        table.AddColumn<string>("body");
        table.AddColumn<int>("rank");

        if (withIndex)
        {
            table.Indexes.Add(new IndexDefinition("idx_gh961_docs_body") { Columns = ["body"], IsConcurrent = true });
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
            table.Indexes.Add(new IndexDefinition("idx_gh961_part_body") { Columns = ["body"], IsConcurrent = true });
        }

        return table;
    }

    /// <summary>
    ///     The patch that takes the database to <paramref name="expected" />, written as <c>db-patch</c> writes it.
    /// </summary>
    private async Task<string> writePatchAsync(Table expected, bool transactional = true)
    {
        await using var conn = await theDataSource.OpenConnectionAsync();
        var migration = await SchemaMigration.DetermineAsync(conn, expected);
        migration.Difference.ShouldBe(SchemaPatchDifference.Update);

        var migrator = new PostgresqlMigrator { IsTransactional = transactional };
        var writer = new StringWriter();
        migrator.WriteScript(writer, (r, w) => migration.WriteAllUpdates(w, r, AutoCreate.All));
        return writer.ToString();
    }

    /// <summary>
    ///     Apply a patch the way a migration tool does: the script in one transaction, then the section the header
    ///     opens one statement at a time with no transaction around them, as the header asks.
    /// </summary>
    private async Task applyLikeAMigrationToolAsync(string patch)
    {
        var split = patch.IndexOf(Header, StringComparison.Ordinal);
        var transactional = split < 0 ? patch : patch[..split];
        var outside = split < 0 ? string.Empty : patch[split..];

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

    private async Task<bool> indexIsValidAsync(string name)
    {
        await using var conn = await theDataSource.OpenConnectionAsync();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = "select coalesce(bool_and(i.indisvalid), false) from pg_index i "
                          + "join pg_class c on c.oid = i.indexrelid "
                          + "join pg_namespace n on n.oid = c.relnamespace "
                          + "where n.nspname = @schema and c.relname = @name";
        cmd.Parameters.AddWithValue("schema", SchemaName);
        cmd.Parameters.AddWithValue("name", name);
        return (bool)(await cmd.ExecuteScalarAsync())!;
    }

    [Fact]
    public async Task a_concurrent_index_is_written_after_the_transactional_script()
    {
        await CreateSchemaObjectInDatabase(plainTable(false));

        var patch = await writePatchAsync(plainTable(true));

        var header = patch.IndexOf(Header, StringComparison.Ordinal);
        header.ShouldBeGreaterThan(0);

        // Nothing concurrent inside the DO block, which is a function as far as PostgreSQL is concerned
        var endOfBlock = patch.IndexOf("$tran$;", StringComparison.Ordinal);
        endOfBlock.ShouldBeGreaterThan(0);
        endOfBlock.ShouldBeLessThan(header);
        patch[..header].ShouldNotContain("CONCURRENTLY", Case.Insensitive);

        patch[header..].ShouldContain("CREATE INDEX CONCURRENTLY idx_gh961_docs_body");
        patch[header..].ShouldContain("must run outside a transaction");
    }

    [Fact]
    public async Task a_patch_with_a_concurrent_index_applies_the_way_its_header_says()
    {
        await CreateSchemaObjectInDatabase(plainTable(false));
        var expected = plainTable(true);
        expected.AddColumn<string>("added");

        var patch = await writePatchAsync(expected);
        await applyLikeAMigrationToolAsync(patch);

        (await indexIsValidAsync("idx_gh961_docs_body")).ShouldBeTrue();

        await using var conn = await theDataSource.OpenConnectionAsync();
        (await SchemaMigration.DetermineAsync(conn, expected)).Difference.ShouldBe(SchemaPatchDifference.None);
    }

    [Fact]
    public async Task a_script_that_is_not_transactional_also_moves_the_concurrent_build_to_the_end()
    {
        await CreateSchemaObjectInDatabase(plainTable(false));
        var expected = plainTable(true);
        expected.AddColumn<string>("added");

        var patch = await writePatchAsync(expected, transactional: false);

        var header = patch.IndexOf(Header, StringComparison.Ordinal);
        header.ShouldBeGreaterThan(0);
        patch[..header].ShouldNotContain("CONCURRENTLY", Case.Insensitive);
        patch[..header].ShouldContain("added");

        await applyLikeAMigrationToolAsync(patch);
        (await indexIsValidAsync("idx_gh961_docs_body")).ShouldBeTrue();
    }

    /// <summary>
    ///     The partitioned form is three steps per partition: the parent index ON ONLY, each partition's index built
    ///     concurrently, and the ATTACH. All of it moves together, so the ATTACH never runs before the index it
    ///     attaches.
    /// </summary>
    [Fact]
    public async Task the_partitioned_form_moves_as_a_whole()
    {
        await CreateSchemaObjectInDatabase(partitionedTable(false));
        var expected = partitionedTable(true);

        var patch = await writePatchAsync(expected);

        var header = patch.IndexOf(Header, StringComparison.Ordinal);
        header.ShouldBeGreaterThan(0);
        patch[..header].ShouldNotContain("CONCURRENTLY", Case.Insensitive);
        patch[..header].ShouldNotContain("ATTACH PARTITION", Case.Insensitive);
        patch[..header].ShouldNotContain("ON ONLY", Case.Insensitive);

        // The statements only: the header itself names CREATE INDEX CONCURRENTLY
        var tail = stripComments(patch[header..]);
        tail.IndexOf("ON ONLY", StringComparison.OrdinalIgnoreCase)
            .ShouldBeLessThan(tail.IndexOf("CREATE INDEX CONCURRENTLY", StringComparison.OrdinalIgnoreCase));
        tail.IndexOf("CREATE INDEX CONCURRENTLY", StringComparison.OrdinalIgnoreCase)
            .ShouldBeLessThan(tail.IndexOf("ATTACH PARTITION", StringComparison.OrdinalIgnoreCase));

        await applyLikeAMigrationToolAsync(patch);

        (await indexIsValidAsync("idx_gh961_part_body")).ShouldBeTrue();
        await using var conn = await theDataSource.OpenConnectionAsync();
        (await SchemaMigration.DetermineAsync(conn, expected)).Difference.ShouldBe(SchemaPatchDifference.None);
    }

    [Fact]
    public async Task a_patch_without_a_concurrent_index_has_no_such_section()
    {
        await CreateSchemaObjectInDatabase(plainTable(false));
        var expected = plainTable(false);
        expected.Indexes.Add(new IndexDefinition("idx_gh961_docs_rank") { Columns = ["rank"] });

        var patch = await writePatchAsync(expected);

        patch.ShouldNotContain(Header);
        patch.ShouldNotContain("CONCURRENTLY", Case.Insensitive);
    }

    /// <summary>
    ///     Applying a migration through the migrator, rather than a written script, is unchanged: it already runs each
    ///     concurrent build as a command of its own.
    /// </summary>
    [Fact]
    public async Task applying_through_the_migrator_is_unchanged()
    {
        await CreateSchemaObjectInDatabase(plainTable(false));
        var expected = plainTable(true);

        await using var conn = await theDataSource.OpenConnectionAsync();
        var migration = await SchemaMigration.DetermineAsync(conn, expected);
        await new PostgresqlMigrator().ApplyAllAsync(conn, migration, AutoCreate.CreateOrUpdate);

        (await indexIsValidAsync("idx_gh961_docs_body")).ShouldBeTrue();
    }
}
