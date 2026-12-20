using JasperFx;
using JasperFx.MultiTenancy;
using Npgsql;
using Shouldly;
using Weasel.Core;
using Weasel.Core.Migrations;
using Weasel.Core.MultiTenancy;
using Weasel.Postgresql.Connections;
using Weasel.Postgresql.MultiTenancy;
using Xunit;

namespace Weasel.Postgresql.Tests.MultiTenancy;

/// <summary>
/// weasel#947: master-table tenancy built the way a store builds it -- each tenant database on the data source
/// a <see cref="DefaultNpgsqlDataSourceFactory" /> caches for its connection string, and told it owns it. The
/// factory hands that one data source to every database for the connection string, so whichever path disposes
/// a tenant database must leave the data source alone: the eviction a refresh makes, recording a cached tenant
/// again, and the database a cold lookup builds and then discards.
/// </summary>
[Collection("tenant_table_dialect")]
public class master_table_tenancy_shares_factory_data_sources: IntegrationContext
{
    private readonly DefaultNpgsqlDataSourceFactory _factory = new();
    private readonly List<SharingTenancy> _tenancies = [];

    public master_table_tenancy_shares_factory_data_sources(): base("tenant_data_sources")
    {
    }

    public override async ValueTask InitializeAsync()
    {
        await base.InitializeAsync();
        await ResetSchema();
        await theConnection.DropSchemaAsync(SchemaName);
    }

    public override async ValueTask DisposeAsync()
    {
        foreach (var tenancy in _tenancies) await tenancy.DisposeAsync();
        await _factory.DisposeAsync();
        await base.DisposeAsync();
    }

    private SharingTenancy TenancyFor()
    {
        var tenancy = new SharingTenancy(new MasterTableTenancyOptions<NpgsqlDataSource>(PostgresqlProvider.Instance)
        {
            ConnectionString = ConnectionSource.ConnectionString, SchemaName = SchemaName
        }, _factory);

        _tenancies.Add(tenancy);
        return tenancy;
    }

    private static async Task<int> QueryAsync(TenantDatabase database)
    {
        await using var conn = await database.DataSource.OpenConnectionAsync(TestContext.Current.CancellationToken);
        await using var cmd = new NpgsqlCommand("select 1", conn);
        return (int)(await cmd.ExecuteScalarAsync(TestContext.Current.CancellationToken))!;
    }

    [Fact]
    public async Task a_refresh_that_evicts_a_tenant_leaves_the_others_on_its_database_usable()
    {
        var token = TestContext.Current.CancellationToken;

        // Two tenants on one database, so one cached data source (the #947 scenario C).
        var tenancy = TenancyFor();
        await tenancy.AddDatabaseRecordAsync("red", ConnectionSource.ConnectionString, token);
        await tenancy.AddDatabaseRecordAsync("blue", ConnectionSource.ConnectionString, token);

        var red = (await tenancy.TryFindDatabaseAsync("red", token)).ShouldNotBeNull();
        var blue = (await tenancy.TryFindDatabaseAsync("blue", token)).ShouldNotBeNull();
        blue.DataSource.ShouldBeSameAs(red.DataSource);

        // Another node removes blue; this one learns of it on its next refresh, which evicts and disposes it.
        await TenancyFor().DeleteDatabaseRecordAsync("blue", token);
        await ((IDynamicTenantSource<string>)tenancy).RefreshAsync();
        tenancy.FindCachedDatabase("blue").ShouldBeNull();
        blue.Disposed.ShouldBeTrue();

        (await QueryAsync(red)).ShouldBe(1);
    }

    [Fact]
    public async Task a_tenant_disabled_elsewhere_and_enabled_again_is_usable_after_a_refresh()
    {
        var token = TestContext.Current.CancellationToken;

        // The #947 scenario B: disabled on another node, evicted here by a refresh, then enabled again.
        var tenancy = TenancyFor();
        await tenancy.AddDatabaseRecordAsync("red", ConnectionSource.ConnectionString, token);
        var before = (await tenancy.TryFindDatabaseAsync("red", token)).ShouldNotBeNull();
        (await QueryAsync(before)).ShouldBe(1);

        var otherNode = TenancyFor();
        await otherNode.DisableTenantAsync("red", token);
        await ((IDynamicTenantSource<string>)tenancy).RefreshAsync();
        before.Disposed.ShouldBeTrue();

        await otherNode.EnableTenantAsync("red", token);

        var after = (await tenancy.TryFindDatabaseAsync("red", token)).ShouldNotBeNull();
        after.ShouldNotBeSameAs(before);
        (await QueryAsync(after)).ShouldBe(1);
    }

    [Fact]
    public async Task a_tenant_disabled_and_enabled_on_this_node_is_usable()
    {
        var token = TestContext.Current.CancellationToken;

        // The #947 scenario A, which failed in 9.x already.
        var tenancy = TenancyFor();
        await tenancy.AddDatabaseRecordAsync("red", ConnectionSource.ConnectionString, token);
        (await QueryAsync((await tenancy.TryFindDatabaseAsync("red", token)).ShouldNotBeNull())).ShouldBe(1);

        await tenancy.DisableTenantAsync("red", token);
        await tenancy.EnableTenantAsync("red", token);

        (await QueryAsync((await tenancy.TryFindDatabaseAsync("red", token)).ShouldNotBeNull())).ShouldBe(1);
    }

    [Fact]
    public async Task recording_a_cached_tenant_again_keeps_it_usable()
    {
        var token = TestContext.Current.CancellationToken;

        // marten#6343: the same connection string again builds the replacement on the same cached data
        // source, then disposes the database it replaces.
        var tenancy = TenancyFor();
        await tenancy.AddDatabaseRecordAsync("red", ConnectionSource.ConnectionString, token);
        var replaced = (await tenancy.TryFindDatabaseAsync("red", token)).ShouldNotBeNull();

        await tenancy.AddDatabaseRecordAsync("red", ConnectionSource.ConnectionString, token);

        var current = (await tenancy.TryFindDatabaseAsync("red", token)).ShouldNotBeNull();
        current.ShouldNotBeSameAs(replaced);
        replaced.Disposed.ShouldBeTrue();
        current.DataSource.ShouldBeSameAs(replaced.DataSource);

        (await QueryAsync(current)).ShouldBe(1);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task a_cold_lookup_that_loses_the_race_leaves_the_winner_usable(bool synchronously)
    {
        var token = TestContext.Current.CancellationToken;

        // chrisbbe on #947: two lookups of a tenant nobody has resolved yet both build a database; one
        // publishes, and the other is disposed -- the async path through DisposeDatabaseAsync, the
        // synchronous one through DisposeDatabase.
        await TenancyFor().AddDatabaseRecordAsync("red", ConnectionSource.ConnectionString, token);

        var tenancy = TenancyFor();
        await tenancy.AllDisabledAsync(token); // provisions, so the synchronous path can read the table

        const int callers = 2;
        using var building = new Barrier(callers);
        tenancy.OnBuildDatabase = () => building.SignalAndWait(TimeSpan.FromSeconds(10)).ShouldBeTrue();

        var results = new TenantDatabase?[callers];
        var threads = Enumerable.Range(0, callers).Select(i => new Thread(() =>
        {
            if (synchronously)
            {
                tenancy.TryResolveTenant("red", out var resolution).ShouldBeTrue();
                results[i] = resolution.Database;
            }
            else
            {
                results[i] = tenancy.ResolveTenantAsync("red", CancellationToken.None).AsTask()
                    .GetAwaiter().GetResult().Database;
            }
        })).ToList();

        foreach (var thread in threads) thread.Start();
        foreach (var thread in threads) thread.Join();

        var winner = tenancy.FindCachedDatabase("red").ShouldNotBeNull();
        results.ShouldAllBe(x => ReferenceEquals(x, winner));
        tenancy.Built.Count.ShouldBe(callers);
        tenancy.Built.Single(x => !ReferenceEquals(x, winner)).Disposed.ShouldBeTrue();

        (await QueryAsync(winner)).ShouldBe(1);
    }

    [Fact]
    public async Task a_data_source_a_caller_supplies_is_still_the_databases_own_to_dispose()
    {
        // The rule is about the factory's cache only: a database told it owns a data source the factory
        // did not cache still disposes it.
        var dataSource = NpgsqlDataSource.Create(ConnectionSource.ConnectionString);
        var database = new TenantDatabase("red", dataSource);
        database.OwnsDataSource.ShouldBeTrue();

        await database.DisposeAsync();

        await Should.ThrowAsync<ObjectDisposedException>(async () => await dataSource.OpenConnectionAsync());
    }

    [Fact]
    public async Task a_database_on_a_factory_cached_data_source_leaves_it_to_the_factory()
    {
        await using var factory = new DefaultNpgsqlDataSourceFactory();
        var dataSource = factory.Create(ConnectionSource.ConnectionString);

        var database = new TenantDatabase("red", dataSource);
        database.OwnsDataSource.ShouldBeFalse();
        await database.DisposeAsync();

        factory.Create(ConnectionSource.ConnectionString).ShouldBeSameAs(dataSource);
        await using (var conn = await dataSource.OpenConnectionAsync(TestContext.Current.CancellationToken))
        {
            conn.State.ShouldBe(System.Data.ConnectionState.Open);
        }

        // The factory disposes what it cached.
        await factory.DisposeAsync();
        await Should.ThrowAsync<ObjectDisposedException>(async () => await dataSource.OpenConnectionAsync());
    }

    /// <summary>A tenant database built as a store builds one: on the factory's data source, told it owns it.</summary>
    public sealed class TenantDatabase(string tenantId, NpgsqlDataSource dataSource)
        : PostgresqlDatabase(new DefaultMigrationLogger(), AutoCreate.None, new PostgresqlMigrator(), tenantId,
            dataSource, ownsDataSource: true), IAsyncDisposable
    {
        public bool Disposed { get; private set; }

        public override IFeatureSchema[] BuildFeatureSchemas() => [];

        public new async ValueTask DisposeAsync()
        {
            Disposed = true;
            await base.DisposeAsync();
        }

        public void Dispose()
        {
            Disposed = true;
            if (OwnsDataSource) DataSource.Dispose();
        }
    }

    private sealed class SharingTenancy(
        MasterTableTenancyOptions<NpgsqlDataSource> options,
        INpgsqlDataSourceFactory factory)
        : MasterTableTenancyBase<TenantDatabase, NpgsqlDataSource>(options,
            PostgresqlMasterTenantTableDialect.DefaultTableName, PostgresqlMasterTenantTableDialect.Instance)
    {
        public Action? OnBuildDatabase { get; set; }

        public System.Collections.Concurrent.ConcurrentQueue<TenantDatabase> Built { get; } = new();

        protected override NpgsqlDataSource BuildDataSource(string connectionString) =>
            NpgsqlDataSource.Create(connectionString);

        protected override TenantDatabase BuildDatabase(string tenantId, string connectionString)
        {
            var database = new TenantDatabase(tenantId, factory.Create(connectionString));
            Built.Enqueue(database);
            OnBuildDatabase?.Invoke();
            return database;
        }

        protected override void DisposeDatabase(TenantDatabase database) => database.Dispose();
    }
}
