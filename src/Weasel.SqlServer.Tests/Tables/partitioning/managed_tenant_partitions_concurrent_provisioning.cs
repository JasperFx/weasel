using System.Collections.Concurrent;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging.Abstractions;
using Shouldly;
using Weasel.Core;
using Weasel.SqlServer.Tables;
using Weasel.SqlServer.Tables.Partitioning;
using Xunit;

namespace Weasel.SqlServer.Tests.Tables.partitioning;

/// <summary>
///     weasel#981: many callers provisioning new tenants at once through one
///     <see cref="ManagedTenantPartitions" />, as a burst of first writes does. Every caller used to open a
///     connection and then race the others: each picked the next ordinal from the same in-memory map, so all
///     but one hit the unique index, and every caller SPLIT every table at once, so they deadlocked one
///     another, consumed each other's NEXT USED filegroup and tried to add boundaries another caller had
///     just added. Each of them held a pooled connection all the while, and the pool ran dry behind them.
/// </summary>
[Collection("integration")]
public class managed_tenant_partitions_concurrent_provisioning: IntegrationContext
{
    private const string Schema = "mtp_burst";
    private const int TableCount = 3;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    // Partition functions and schemes are database-wide, so the tables get names of their own
    private readonly string _suffix = Guid.NewGuid().ToString("N")[..8];

    public managed_tenant_partitions_concurrent_provisioning(): base(Schema)
    {
    }

    public override async ValueTask InitializeAsync()
    {
        await ResetSchema();
    }

    public override async ValueTask DisposeAsync()
    {
        await ResetSchema();

        for (var i = 0; i < TableCount; i++)
        {
            var pf = $"pf_{Schema}_{tableName(i)}_tenant_ordinal";
            var ps = $"ps_{Schema}_{tableName(i)}_tenant_ordinal";
            await theConnection.CreateCommand($@"
IF EXISTS (SELECT 1 FROM sys.partition_schemes WHERE name = '{ps}')
    DROP PARTITION SCHEME [{ps}];
IF EXISTS (SELECT 1 FROM sys.partition_functions WHERE name = '{pf}')
    DROP PARTITION FUNCTION [{pf}];").ExecuteNonQueryAsync(Ct);
        }

        await base.DisposeAsync();
    }

    private string tableName(int i) => $"burst{i}_{_suffix}";

    [Theory]
    [InlineData(48)]
    [InlineData(100)]
    public async Task a_burst_of_new_tenants_on_a_small_pool_all_get_their_partitions(int callers)
    {
        // A pool of five and the suite's five second connect timeout: a caller that waits for a
        // connection longer than that fails with the pool timeout seen in Polecat's gate.
        var connectionString = new SqlConnectionStringBuilder(ConnectionSource.ConnectionString)
        {
            MaxPoolSize = 5,
            // A pool of its own, not shared with the rest of the suite
            ApplicationName = "weasel_982_" + _suffix
        }.ConnectionString;

        var database = new ConnectionCountingDatabase(connectionString);
        var manager = new ManagedTenantPartitions("tenants", new DbObjectName(Schema, "tenant_registry"));

        for (var i = 0; i < TableCount; i++)
        {
            var table = new Table(new DbObjectName(Schema, tableName(i)));
            table.AddColumn<int>("tenant_ordinal").AsPrimaryKey().NotNull();
            table.AddColumn<int>("id").AsPrimaryKey();
            table.PartitionByManagedTenants(manager);
            database.AddTable(table);
            await CreateSchemaObjectInDatabase(table);
        }

        var failures = new ConcurrentQueue<Exception>();
        var results = new ConcurrentDictionary<string, TenantPartitionAddResult>();

        using var start = new ManualResetEventSlim(false);
        var tasks = Enumerable.Range(1, callers).Select(i => Task.Run(async () =>
        {
            start.Wait(Ct);
            var tenantId = "tenant" + i;
            try
            {
                results[tenantId] = await manager.AddPartitionsToAllTables(NullLogger.Instance, database,
                    new[] { tenantId }, Ct);
            }
            catch (Exception e)
            {
                failures.Enqueue(e);
            }
        }, Ct)).ToArray();

        start.Set();
        await Task.WhenAll(tasks);

        if (!failures.IsEmpty)
        {
            var summary = failures
                .GroupBy(e => $"{e.GetType().Name}: {e.Message.Split('.')[0]}")
                .Select(g => $"{g.Count()} x {g.Key}");
            throw new Exception(
                $"{failures.Count} of {callers} provisioning calls failed:{Environment.NewLine}" +
                string.Join(Environment.NewLine, summary), failures.First());
        }

        results.Values.SelectMany(x => x.Tables)
            .Where(x => x.Status != PartitionMigrationStatus.Complete)
            .Select(x => x.Identifier.QualifiedName)
            .ShouldBeEmpty("Every table should have been SPLIT for every tenant");

        // One ordinal each, and no two alike
        var ordinals = results.Values.SelectMany(x => x.Ordinals.Values).OrderBy(x => x).ToArray();
        ordinals.ShouldBe(Enumerable.Range(1, callers).ToArray());

        for (var i = 0; i < TableCount; i++)
        {
            var boundaries = await boundaryCountAsync($"pf_{Schema}_{tableName(i)}_tenant_ordinal");

            // + 1 for the sentinel boundary 0
            boundaries.ShouldBe(callers + 1);
        }

        // One connection per call, never a second one inside it
        database.Created.ShouldBe(callers);
    }

    private async Task<int> boundaryCountAsync(string pf)
    {
        await using var cmd = theConnection.CreateCommand(@"
SELECT COUNT(*) FROM sys.partition_functions pf
JOIN sys.partition_range_values prv ON pf.function_id = prv.function_id
WHERE pf.name = @pf");
        cmd.Parameters.AddWithValue("@pf", pf);
        return (int)(await cmd.ExecuteScalarAsync(Ct))!;
    }

    private class ConnectionCountingDatabase: DatabaseWithTables
    {
        private int _created;

        public ConnectionCountingDatabase(string connectionString): base("mtp_burst", connectionString)
        {
        }

        public int Created => Volatile.Read(ref _created);

        public override SqlConnection CreateConnection()
        {
            Interlocked.Increment(ref _created);
            return base.CreateConnection();
        }
    }
}
