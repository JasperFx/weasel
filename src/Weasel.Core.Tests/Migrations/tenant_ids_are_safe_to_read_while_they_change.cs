using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using JasperFx;
using Npgsql;
using Shouldly;
using Weasel.Core.Migrations;
using Weasel.Postgresql;
using Weasel.Sqlite;
using Xunit;

namespace Weasel.Core.Tests.Migrations;

/// <summary>
/// weasel#941 (the root of marten#6291): <c>DatabaseBase.TenantIds</c> was a plain list that stores
/// write at runtime while <c>Describe()</c> copies it with no lock. These drive writers and
/// <c>Describe()</c> callers against each other from a <see cref="Barrier" />, through the new
/// <c>AddTenantId</c> / <c>RemoveTenantId</c> and through the obsolete list the way the stores still
/// write it today, on both providers whose <c>Describe()</c> copies the tenant ids.
/// </summary>
/// <remarks>
/// Neither database ever opens a connection: <c>Describe()</c> only parses the connection string.
/// </remarks>
public class tenant_ids_are_safe_to_read_while_they_change
{
    private const string Anchor = "anchor";
    private const int Rounds = 20_000;

    public static TheoryData<string> Providers => new() { "postgresql", "sqlite" };

    private static IDatabase databaseFor(string provider) => provider switch
    {
        "postgresql" => new PostgresqlTenantDatabase(),
        "sqlite" => new SqliteTenantDatabase(),
        _ => throw new ArgumentOutOfRangeException(nameof(provider))
    };

    [Theory]
    [MemberData(nameof(Providers))]
    public void describe_while_tenants_are_added_and_removed(string provider)
    {
        var database = databaseFor(provider);
        database.AddTenantId(Anchor).ShouldBeTrue();

        var failures = run(database, writers: 2, readers: 2, (i, n) =>
        {
            var tenantId = $"w{i}-{n % 8}";
            database.AddTenantId(tenantId);
            database.RemoveTenantId(tenantId);
        }, i => database.AddTenantId($"w{i}-final"));

        failures.ShouldBeEmpty();

        // Nothing lost: every add and remove landed.
        database.TenantIdsSnapshot.OrderBy(x => x, StringComparer.Ordinal)
            .ShouldBe([Anchor, "w0-final", "w1-final"]);
        database.Describe().TenantIds.Order(StringComparer.Ordinal).ShouldBe([Anchor, "w0-final", "w1-final"]);
    }

    [Theory]
    [MemberData(nameof(Providers))]
    public void describe_while_a_store_writes_the_obsolete_list_under_its_lock(string provider)
    {
        // Marten's SingleServerMultiTenancy shape: lock (database.TenantIds) { database.TenantIds.Fill(id) }.
        var database = databaseFor(provider);
#pragma warning disable CS0618
        var tenantIds = database.TenantIds;
        lock (tenantIds) tenantIds.Add(Anchor);

        var failures = run(database, writers: 2, readers: 2, (i, n) =>
        {
            var tenantId = $"w{i}-{n % 8}";
            lock (tenantIds) tenantIds.Add(tenantId);
            lock (tenantIds) tenantIds.Remove(tenantId);
        }, i =>
        {
            lock (tenantIds) tenantIds.Add($"w{i}-final");
        });
#pragma warning restore CS0618

        failures.ShouldBeEmpty();
        database.TenantIdsSnapshot.OrderBy(x => x, StringComparer.Ordinal)
            .ShouldBe([Anchor, "w0-final", "w1-final"]);
    }

    [Theory]
    [MemberData(nameof(Providers))]
    public void describe_while_a_store_writes_the_obsolete_list_without_a_lock(string provider)
    {
        // Marten's ShardedTenancy / Fisher's DynamicTenancy shape: one refresh loop writing the list
        // directly. A single unlocked writer cannot corrupt the list itself, but it used to tear the
        // unlocked copy Describe() made of it.
        var database = databaseFor(provider);
#pragma warning disable CS0618
        var tenantIds = database.TenantIds;
        tenantIds.Add(Anchor);

        var failures = run(database, writers: 1, readers: 3, (i, n) =>
        {
            var tenantId = $"w{i}-{n % 8}";
            tenantIds.Add(tenantId);
            tenantIds.Remove(tenantId);
        }, i => tenantIds.Add($"w{i}-final"));
#pragma warning restore CS0618

        failures.ShouldBeEmpty();
        database.TenantIdsSnapshot.OrderBy(x => x, StringComparer.Ordinal).ShouldBe([Anchor, "w0-final"]);
    }

    [Fact]
    public void adding_is_idempotent_and_removing_honours_the_comparison()
    {
        var database = new SqliteTenantDatabase();

        database.AddTenantId("Blue").ShouldBeTrue();
        database.AddTenantId("Blue").ShouldBeFalse();
        database.AddTenantId("green").ShouldBeTrue();
        database.TenantIdsSnapshot.ShouldBe(["Blue", "green"]);

        database.RemoveTenantId("blue").ShouldBeFalse();
        database.RemoveTenantId("blue", StringComparison.OrdinalIgnoreCase).ShouldBeTrue();
        database.RemoveTenantId("blue", StringComparison.OrdinalIgnoreCase).ShouldBeFalse();
        database.TenantIdsSnapshot.ShouldBe(["green"]);
    }

    [Fact]
    public void a_published_snapshot_never_changes_under_its_reader()
    {
        var database = new SqliteTenantDatabase();
        database.AddTenantId("blue");

        var snapshot = database.TenantIdsSnapshot;
        database.AddTenantId("green");
        database.RemoveTenantId("blue");

        snapshot.ShouldBe(["blue"]);
        database.TenantIdsSnapshot.ShouldBe(["green"]);
    }

#pragma warning disable CS0618
    [Fact]
    public void the_obsolete_list_and_the_snapshot_stay_in_step()
    {
        var database = new SqliteTenantDatabase();
        var list = database.TenantIds;

        // One instance for the life of the database, so a store's lock (database.TenantIds) keeps
        // locking the same object.
        database.TenantIds.ShouldBeSameAs(list);

        database.AddTenantId("blue");
        list.ShouldBe(["blue"]);

        // A direct write, as a store that has not moved yet makes, is folded into the snapshot...
        list.Add("green");
        list.Add("green");
        database.TenantIdsSnapshot.ShouldBe(["blue", "green"]);
        database.Describe().TenantIds.ShouldBe(["blue", "green"]);

        // ...and the new methods see it.
        database.AddTenantId("green").ShouldBeFalse();
        database.RemoveTenantId("green").ShouldBeTrue();
        list.ShouldBe(["blue"]);
        database.TenantIdsSnapshot.ShouldBe(["blue"]);

        list.Remove("blue");
        database.TenantIdsSnapshot.ShouldBeEmpty();
    }
#pragma warning restore CS0618

    /// <summary>
    /// Start <paramref name="writers" /> and <paramref name="readers" /> threads together. Each writer
    /// runs <paramref name="write" /> <see cref="Rounds" /> times, then <paramref name="last" /> once;
    /// each reader calls <c>Describe()</c> until every writer is done, and records any exception or
    /// any copy with a null, a duplicate, or without the anchor tenant every write leaves alone.
    /// </summary>
    private static List<string> run(IDatabase database, int writers, int readers, Action<int, int> write,
        Action<int> last)
    {
        var failures = new ConcurrentQueue<string>();
        var finished = 0;
        using var start = new Barrier(writers + readers);

        var threads = new List<Thread>();
        for (var i = 0; i < writers; i++)
        {
            var writer = i;
            threads.Add(new Thread(() =>
            {
                start.SignalAndWait();
                try
                {
                    for (var n = 0; n < Rounds; n++) write(writer, n);
                    last(writer);
                }
                catch (Exception e)
                {
                    failures.Enqueue($"writer: {e.GetType().Name}: {e.Message}");
                }
                finally
                {
                    Interlocked.Increment(ref finished);
                }
            }));
        }

        for (var i = 0; i < readers; i++)
        {
            threads.Add(new Thread(() =>
            {
                start.SignalAndWait();
                while (Volatile.Read(ref finished) < writers)
                {
                    try
                    {
                        var ids = database.Describe().TenantIds;
                        if (ids.Any(x => x is null)) failures.Enqueue("a null tenant id");
                        if (ids.Distinct().Count() != ids.Count) failures.Enqueue("a duplicate tenant id");
                        if (!ids.Contains(Anchor)) failures.Enqueue("the anchor tenant id went missing");
                    }
                    catch (Exception e)
                    {
                        failures.Enqueue($"Describe: {e.GetType().Name}: {e.Message}");
                    }
                }
            }));
        }

        foreach (var thread in threads) thread.Start();
        foreach (var thread in threads) thread.Join();

        return failures.Distinct().ToList();
    }

    private sealed class PostgresqlTenantDatabase(): PostgresqlDatabase(new DefaultMigrationLogger(),
        AutoCreate.None, new PostgresqlMigrator(), "tenant_ids",
        NpgsqlDataSource.Create("Host=localhost;Database=weasel_941"))
    {
        public override IFeatureSchema[] BuildFeatureSchemas() => [];
    }

    private sealed class SqliteTenantDatabase(): SqliteDatabase(new DefaultMigrationLogger(), AutoCreate.None,
        new SqliteMigrator(), "tenant_ids", "Data Source=:memory:")
    {
        public override IFeatureSchema[] BuildFeatureSchemas() => [];
    }
}
