using JasperFx;
using Shouldly;
using Weasel.Core;
using Weasel.Core.Partitioning;
using Weasel.Postgresql.Tables;
using Weasel.Postgresql.Tables.Partitioning;
using Xunit;

namespace Weasel.Postgresql.Tests.Tables.partitioning;

/// <summary>
///     A rolling window keeps the partitions that have aged out of it, so a table can hold partitions its
///     expected window no longer names. A concurrent index added to such a table never became valid.
/// </summary>
/// <remarks>
///     <para>
///         weasel#494 builds the index as <c>CREATE INDEX ON ONLY parent</c>, then a child index per
///         partition, each attached to the parent. It looped over the partitions the <em>expected</em>
///         table names -- the window plus the default -- so an older partition still in the database got
///         no child. PostgreSQL marks a partitioned index valid only once every partition has an index
///         attached, so the parent stayed invalid.
///     </para>
///     <para>
///         weasel#503 reads an invalid index as drift, so the parent was then dropped and built again on
///         every run, and a validation of the database reported the same index every time.
///     </para>
/// </remarks>
[Collection("aged_partition_index")]
public class adding_an_index_when_a_partition_has_aged_out_of_the_window: IntegrationContext
{
    private const string IndexName = "ix_orders_customer";
    private static readonly DateTimeOffset July = new(2026, 7, 15, 12, 0, 0, TimeSpan.Zero);

    public adding_an_index_when_a_partition_has_aged_out_of_the_window()
        : base("aged_partition_index", ConnectionSource.ConcurrentIndexConnectionString)
    {
    }

    public override ValueTask InitializeAsync() => new(ResetSchema());

    private Table BuildTable(bool withIndex)
    {
        var table = new Table(new PostgresqlObjectName(SchemaName, "orders"));
        table.AddColumn<Guid>("id").AsPrimaryKey();
        table.AddColumn<DateTimeOffset>("created_at").AsPrimaryKey().NotNull();
        table.AddColumn<string>("customer");

        table.PartitionByRange("created_at").UsePartitionManager(
            new ManagedRangePartitions(RollingWindowPolicy.Monthly(1, 1), new TestClock(July)));

        if (withIndex)
        {
            var index = new IndexDefinition(IndexName) { IsConcurrent = true };
            index.AgainstColumns("customer");
            table.Indexes.Add(index);
        }

        return table;
    }

    private async Task ApplyAsync(bool withIndex) =>
        await new PostgresqlMigrator().ApplyAllAsync(theConnection,
            await SchemaMigration.DetermineAsync(theConnection, BuildTable(withIndex)), AutoCreate.CreateOrUpdate);

    private async Task<bool?> IsValidAsync(string indexName)
    {
        var result = await theConnection.CreateCommand(
                "select i.indisvalid from pg_index i "
                + "join pg_class c on c.oid = i.indexrelid "
                + "join pg_namespace n on n.oid = c.relnamespace "
                + $"where n.nspname = '{SchemaName}' and c.relname = '{indexName}'")
            .ExecuteScalarAsync();

        return result as bool?;
    }

    private async Task CreateAgedPartitionAsync()
    {
        // January is older than the window (June to August): a table's state once its window has rolled on.
        await theConnection.CreateCommand(
                $"create table {SchemaName}.orders_m202601 partition of {SchemaName}.orders "
                + "for values from ('2026-01-01 00:00:00+00') to ('2026-02-01 00:00:00+00')")
            .ExecuteNonQueryAsync();
    }

    [Fact]
    public async Task the_index_is_valid_and_the_next_run_finds_nothing_to_do()
    {
        await ApplyAsync(withIndex: false);
        await CreateAgedPartitionAsync();

        await ApplyAsync(withIndex: true);

        (await IsValidAsync(IndexName)).ShouldBe(true, "the parent index is not valid");
        (await IsValidAsync($"{IndexName}_m202601")).ShouldBe(true, "the aged partition got no index");

        (await SchemaMigration.DetermineAsync(theConnection, BuildTable(withIndex: true)))
            .Difference.ShouldBe(SchemaPatchDifference.None);
    }
}
