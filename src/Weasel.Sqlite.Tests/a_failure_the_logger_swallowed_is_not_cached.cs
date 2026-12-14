using System.Data.Common;
using JasperFx;
using Microsoft.Data.Sqlite;
using Shouldly;
using Weasel.Core;
using Weasel.Core.Migrations;
using Weasel.Sqlite.Tables;
using Xunit;

namespace Weasel.Sqlite.Tests;

/// <summary>
///     weasel#939. Under a migration logger other than <see cref="DefaultMigrationLogger" />, a failed statement
///     goes to <see cref="IMigrationLogger.OnFailure" />, and when that returns the apply carries on and finishes
///     without throwing. <see cref="DatabaseBase{TConnection}" /> then cached the feature as checked anyway, so the
///     next <c>EnsureStorageExistsAsync</c> skipped it: the real DDL error was never seen again, and the feature
///     was never created even after the cause was gone.
/// </summary>
/// <remarks>
///     The failure is planted as an index that already has the table's name. SQLite refuses a
///     <c>CREATE TABLE</c> over an index name even with <c>IF NOT EXISTS</c>, which covers only tables and views,
///     and dropping the index removes the cause. Nothing here throws: the logger took the failure and returned,
///     and that contract is kept. What changes is that the failed feature is tried again.
/// </remarks>
public class a_failure_the_logger_swallowed_is_not_cached: IDisposable
{
    private const string ExistingIndexError = "there is already an index named";

    private readonly string _file = Path.Combine(Path.GetTempPath(), $"weasel-939-{Guid.NewGuid():N}.db");
    private readonly RecordingLogger _logger = new();
    private readonly FeatureDatabase _database;

    public a_failure_the_logger_swallowed_is_not_cached()
    {
        _database = new FeatureDatabase(_logger, $"Data Source={_file};Pooling=false");
    }

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        if (File.Exists(_file))
        {
            File.Delete(_file);
        }
    }

    [Fact]
    public async Task a_first_use_failure_is_tried_again_by_the_next_check()
    {
        _database.Add<Things>("swallowed_things");
        await blockAsync("swallowed_things");

        await _database.EnsureStorageExistsAsync(typeof(Things), TestContext.Current.CancellationToken);
        _logger.Failures.Count.ShouldBe(1);
        _logger.Failures[0].Message.ShouldContain(ExistingIndexError);

        // Before the fix the feature was cached here, so this ran nothing and the logger heard nothing
        await _database.EnsureStorageExistsAsync(typeof(Things), TestContext.Current.CancellationToken);
        _logger.Failures.Count.ShouldBe(2);
        _logger.Failures[1].Message.ShouldContain(ExistingIndexError);

        await unblockAsync("swallowed_things");

        await _database.EnsureStorageExistsAsync(typeof(Things), TestContext.Current.CancellationToken);
        _logger.Failures.Count.ShouldBe(2);
        (await tableExistsAsync("swallowed_things")).ShouldBeTrue();

        // A clean apply is cached as before: the next check runs no DDL at all
        var changes = _logger.Changes.Count;
        await _database.EnsureStorageExistsAsync(typeof(Things), TestContext.Current.CancellationToken);
        _logger.Changes.Count.ShouldBe(changes);
    }

    [Fact]
    public async Task an_explicit_apply_with_a_swallowed_failure_marks_no_feature_checked()
    {
        _database.Add<Things>("applied_things");
        await blockAsync("applied_things");

        // An explicit apply keeps the logger's contract: no exception
        await _database.ApplyAllConfiguredChangesToDatabaseAsync(ct: TestContext.Current.CancellationToken);
        _logger.Failures.Count.ShouldBe(1);

        // Before the fix MarkAllFeaturesAsChecked() made this a no-op
        await _database.EnsureStorageExistsAsync(typeof(Things), TestContext.Current.CancellationToken);
        _logger.Failures.Count.ShouldBe(2);

        await unblockAsync("applied_things");

        await _database.EnsureStorageExistsAsync(typeof(Things), TestContext.Current.CancellationToken);
        _logger.Failures.Count.ShouldBe(2);
        await _database.AssertDatabaseMatchesConfigurationAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task a_clean_explicit_apply_still_marks_every_feature_checked()
    {
        _database.Add<Things>("clean_things");

        await _database.ApplyAllConfiguredChangesToDatabaseAsync(ct: TestContext.Current.CancellationToken);
        _logger.Failures.ShouldBeEmpty();

        var changes = _logger.Changes.Count;
        await _database.EnsureStorageExistsAsync(typeof(Things), TestContext.Current.CancellationToken);
        _logger.Changes.Count.ShouldBe(changes);
    }

    /// <summary>
    ///     A feature whose own DDL succeeded, but whose dependency's failed, is not cached either. Once it is
    ///     cached, its next check returns before reaching the dependency, so the failed one would never be
    ///     tried again through it.
    /// </summary>
    [Fact]
    public async Task a_failed_dependency_leaves_the_feature_that_needs_it_unchecked()
    {
        _database.Add<Dependency>("swallowed_dependency");
        _database.Add<Things>("depending_things", typeof(Dependency));
        await blockAsync("swallowed_dependency");

        await _database.EnsureStorageExistsAsync(typeof(Things), TestContext.Current.CancellationToken);
        _logger.Failures.Count.ShouldBe(1);
        (await tableExistsAsync("depending_things")).ShouldBeTrue();

        await _database.EnsureStorageExistsAsync(typeof(Things), TestContext.Current.CancellationToken);
        _logger.Failures.Count.ShouldBe(2);

        await unblockAsync("swallowed_dependency");

        await _database.EnsureStorageExistsAsync(typeof(Things), TestContext.Current.CancellationToken);
        _logger.Failures.Count.ShouldBe(2);
        (await tableExistsAsync("swallowed_dependency")).ShouldBeTrue();
    }

    [Fact]
    public async Task the_default_logger_still_throws_the_statements_own_error()
    {
        var database = new FeatureDatabase(new DefaultMigrationLogger(TextWriter.Null),
            $"Data Source={_file};Pooling=false");
        database.Add<Things>("default_things");
        await blockAsync("default_things");

        var failure = await Should.ThrowAsync<SqliteException>(async () =>
            await database.EnsureStorageExistsAsync(typeof(Things), TestContext.Current.CancellationToken));
        failure.Message.ShouldContain(ExistingIndexError);

        await unblockAsync("default_things");

        await database.EnsureStorageExistsAsync(typeof(Things), TestContext.Current.CancellationToken);
        (await tableExistsAsync("default_things")).ShouldBeTrue();
    }

    private async Task blockAsync(string tableName)
    {
        await executeAsync($"CREATE TABLE IF NOT EXISTS blocker_{tableName} (id INTEGER);");
        await executeAsync($"CREATE INDEX {tableName} ON blocker_{tableName} (id);");
    }

    private Task unblockAsync(string tableName) => executeAsync($"DROP INDEX {tableName};");

    private async Task executeAsync(string sql)
    {
        await using var conn = new SqliteConnection($"Data Source={_file};Pooling=false");
        await conn.OpenAsync(TestContext.Current.CancellationToken);
        await conn.CreateCommand(sql).ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private async Task<bool> tableExistsAsync(string tableName)
    {
        await using var conn = new SqliteConnection($"Data Source={_file};Pooling=false");
        await conn.OpenAsync(TestContext.Current.CancellationToken);
        var count = await conn
            .CreateCommand($"SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = '{tableName}';")
            .ExecuteScalarAsync(TestContext.Current.CancellationToken);
        return Convert.ToInt64(count) == 1L;
    }

    private sealed class Things;

    private sealed class Dependency;

    /// <summary>Records each failure and returns, as a logger that does not want startup to stop would.</summary>
    private sealed class RecordingLogger: IMigrationLogger
    {
        public List<string> Changes { get; } = new();
        public List<Exception> Failures { get; } = new();

        public void SchemaChange(string sql)
        {
            Changes.Add(sql);
        }

        public void OnFailure(DbCommand command, Exception ex)
        {
            Failures.Add(ex);
        }
    }

    private sealed class FeatureDatabase(IMigrationLogger logger, string connectionString)
        : SqliteDatabase(logger, AutoCreate.CreateOrUpdate, new SqliteMigrator(), "weasel939", connectionString)
    {
        private readonly List<TableFeature> _features = new();

        public void Add<T>(string tableName, params Type[] dependsOn)
        {
            _features.Add(new TableFeature(typeof(T), Migrator, tableName, dependsOn));
        }

        public override IFeatureSchema[] BuildFeatureSchemas() => _features.ToArray<IFeatureSchema>();

        public override IFeatureSchema FindFeature(Type featureType) =>
            _features.Single(x => x.StorageType == featureType);
    }

    private sealed class TableFeature(Type storageType, Migrator migrator, string tableName, Type[] dependsOn)
        : FeatureSchemaBase(tableName, migrator)
    {
        public override Type StorageType => storageType;

        public override IEnumerable<Type> DependentTypes() => dependsOn;

        protected override IEnumerable<ISchemaObject> schemaObjects()
        {
            var table = new Table(tableName);
            table.AddColumn<int>("id").AsPrimaryKey();
            return [table];
        }
    }
}
