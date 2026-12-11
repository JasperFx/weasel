using System;
using System.Collections.Generic;
using System.Reflection;
using System.Threading.Tasks;
using JasperFx;
using JasperFx.Core;
using JasperFx.Descriptors;
using Microsoft.Data.Sqlite;
using Shouldly;
using Weasel.Core.Migrations;
using Xunit;

namespace Weasel.Core.Tests.Migrations;

/// <summary>
///     weasel#934. The in-process migration lock's timeout is transient -- the thread holding it is
///     usually waiting on a slow or paused database -- but it was thrown as a bare
///     <see cref="TimeoutException" />, so a caller that wanted to retry it could only recognise it by
///     its message. It now has a type of its own, still a <see cref="TimeoutException" />.
/// </summary>
public class migration_lock_timeout_has_a_type_of_its_own
{
    [Fact]
    public async Task the_lock_throws_the_dedicated_type_with_what_timed_out()
    {
        var theLock = new TimedLock();

        using var _ = await theLock.Lock(1.Seconds(), "applying the schema for Documents");

        var ex = await Should.ThrowAsync<MigrationLockTimeoutException>(
            () => theLock.Lock(50.Milliseconds(), "applying the schema for Documents"));

        // Existing catch (TimeoutException) blocks keep catching it.
        ex.ShouldBeAssignableTo<TimeoutException>();

        ex.Timeout.ShouldBe(50.Milliseconds());
        ex.Description.ShouldBe("applying the schema for Documents");
        ex.Message.ShouldStartWith(
            "Timed out after 0.05s waiting for another thread in this process to finish applying the schema for Documents.");
    }

    [Fact]
    public async Task the_description_is_null_when_the_caller_names_nothing()
    {
        var theLock = new TimedLock();

        using var _ = await theLock.Lock(1.Seconds());

        var ex = await Should.ThrowAsync<MigrationLockTimeoutException>(() => theLock.Lock(50.Milliseconds()));

        ex.Description.ShouldBeNull();
        ex.Timeout.ShouldBe(50.Milliseconds());
    }

    /// <summary>
    ///     The site that matters: a runtime storage check waiting on another thread's migration of the
    ///     same database. The lock is taken directly, as a stalled migration would hold it, so the
    ///     check waits out its full five seconds and nothing touches a database.
    /// </summary>
    [Fact]
    public async Task a_storage_check_that_waits_out_another_threads_migration_throws_it()
    {
        var database = new LockedDatabase();

        var migrateLocker = typeof(DatabaseBase<SqliteConnection>)
            .GetField("_migrateLocker", BindingFlags.Instance | BindingFlags.NonPublic)!
            .GetValue(database)!;

        using var _ = await ((TimedLock)migrateLocker).Lock(1.Seconds(), "the test");

        var ex = await Should.ThrowAsync<MigrationLockTimeoutException>(
            async () => await database.EnsureStorageExistsAsync(typeof(Things)));

        ex.Timeout.ShouldBe(5.Seconds());
        ex.Description.ShouldBe("applying the schema for Things");
        ex.Message.ShouldContain("Timed out after 5s waiting for another thread in this process to finish "
                                 + "applying the schema for Things.");
    }

    /// <summary>The feature's storage type, which names it in the lock's description.</summary>
    private sealed class Things;

    private sealed class LockedDatabase(): DatabaseBase<SqliteConnection>(new DefaultMigrationLogger(),
        AutoCreate.CreateOrUpdate, new Sqlite.SqliteMigrator(), "locked", "Data Source=:memory:")
    {
        public override IFeatureSchema[] BuildFeatureSchemas() => [new ThingsFeature(Migrator)];

        public override IFeatureSchema FindFeature(Type featureType) => new ThingsFeature(Migrator);

        public override DatabaseDescriptor Describe() => new() { Engine = "test", DatabaseName = "locked" };
    }

    private sealed class ThingsFeature(Migrator migrator): FeatureSchemaBase("things", migrator)
    {
        public override Type StorageType => typeof(Things);

        protected override IEnumerable<ISchemaObject> schemaObjects()
        {
            var table = new Sqlite.Tables.Table("things");
            table.AddColumn<int>("id").AsPrimaryKey();
            return [table];
        }
    }
}
