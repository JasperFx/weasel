using System.Data.Common;
using JasperFx;
using Npgsql;
using Shouldly;
using Weasel.Core;
using Weasel.Core.Migrations;
using Weasel.Postgresql.Tables;
using Xunit;

namespace Weasel.Postgresql.Tests.Migrations;

/// <summary>
///     weasel#939. Under a migration logger other than <see cref="DefaultMigrationLogger" />, a failed statement
///     goes to <see cref="IMigrationLogger.OnFailure" />, and when that returns the apply carries on and finishes
///     without throwing. <see cref="DatabaseBase{TConnection}" /> then cached the feature as checked anyway, so the
///     next <c>EnsureStorageExistsAsync</c> skipped it: the real DDL error was never seen again, and the feature
///     was never created even after the cause was gone.
/// </summary>
/// <remarks>
///     The failure is a foreign key to a table the model does not declare and the database does not have yet
///     (<c>42P01</c>). Creating that table by hand removes the cause. Nothing here throws: the logger took the
///     failure and returned, and that contract is kept. What changes is that the failed feature is tried again.
///     In the "public schema" collection because one test stamps a schema fingerprint, and the fingerprint
///     tests there drop the stamp table between tests.
/// </remarks>
[Collection("public schema")]
public class a_failure_the_logger_swallowed_is_not_cached: IntegrationContext
{
    private const string Schema = "weasel939";

    private readonly RecordingLogger _logger = new();
    private readonly FeatureDatabase _database;

    public a_failure_the_logger_swallowed_is_not_cached(): base(Schema)
    {
        _database = new FeatureDatabase(_logger, theDataSource);
    }

    public override async ValueTask InitializeAsync()
    {
        await ResetSchema();

        // The stamps outlive the schema, in the migrator's default schema. A stale stamp of this
        // configuration, such as one written by a run without the fix, would skip the first apply.
        await theConnection.CreateCommand("drop table if exists public.weasel_schema_fingerprints")
            .ExecuteNonQueryAsync(Token);
        await theConnection.CreateCommand("drop table if exists public.weasel_schema_fingerprint")
            .ExecuteNonQueryAsync(Token);
    }

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    [Fact]
    public async Task a_first_use_failure_is_tried_again_by_the_next_check()
    {
        _database.Add<Things>("things", "things_parent");

        await _database.EnsureStorageExistsAsync(typeof(Things), Token);
        _logger.Failures.Count.ShouldBe(1);
        undefinedTable(_logger.Failures[0]).ShouldBeTrue();

        // Before the fix the feature was cached here, so this ran nothing and the logger heard nothing
        await _database.EnsureStorageExistsAsync(typeof(Things), Token);
        _logger.Failures.Count.ShouldBe(2);
        undefinedTable(_logger.Failures[1]).ShouldBeTrue();

        await createParentAsync("things_parent");

        await _database.EnsureStorageExistsAsync(typeof(Things), Token);
        _logger.Failures.Count.ShouldBe(2);
        await _database.AssertDatabaseMatchesConfigurationAsync(Token);

        // A clean apply is cached as before: the next check runs no DDL at all
        var changes = _logger.Changes.Count;
        await _database.EnsureStorageExistsAsync(typeof(Things), Token);
        _logger.Changes.Count.ShouldBe(changes);
    }

    [Fact]
    public async Task an_explicit_apply_with_a_swallowed_failure_marks_no_feature_checked()
    {
        _database.Add<Things>("applied_things", "applied_parent");

        // An explicit apply keeps the logger's contract: no exception
        await _database.ApplyAllConfiguredChangesToDatabaseAsync(ct: Token);
        _logger.Failures.Count.ShouldBe(1);

        // Before the fix MarkAllFeaturesAsChecked() made this a no-op
        await _database.EnsureStorageExistsAsync(typeof(Things), Token);
        _logger.Failures.Count.ShouldBe(2);
        undefinedTable(_logger.Failures[1]).ShouldBeTrue();

        await createParentAsync("applied_parent");

        await _database.EnsureStorageExistsAsync(typeof(Things), Token);
        _logger.Failures.Count.ShouldBe(2);
        await _database.AssertDatabaseMatchesConfigurationAsync(Token);
    }

    /// <summary>
    ///     The fingerprint stamp is the other cache: a matching stamp skips the whole apply and marks every
    ///     feature checked. Stamped after a swallowed failure, it would hide the missing table from every later
    ///     apply for as long as the configuration stayed the same.
    /// </summary>
    [Fact]
    public async Task an_apply_with_a_swallowed_failure_is_not_fingerprinted()
    {
        _database.Migrator.UseSchemaFingerprinting = true;
        _database.Add<Things>("stamped_things", "stamped_parent");

        await _database.ApplyAllConfiguredChangesToDatabaseAsync(ct: Token);
        _logger.Failures.Count.ShouldBe(1);

        await createParentAsync("stamped_parent");

        // Before the fix the stamp matched, so this returned None without applying anything
        var difference = await _database.ApplyAllConfiguredChangesToDatabaseAsync(ct: Token);
        difference.ShouldNotBe(SchemaPatchDifference.None);
        _logger.Failures.Count.ShouldBe(1);
        await _database.AssertDatabaseMatchesConfigurationAsync(Token);
    }

    [Fact]
    public async Task a_clean_explicit_apply_still_marks_every_feature_checked()
    {
        _database.Add<Things>("clean_things", null);

        await _database.ApplyAllConfiguredChangesToDatabaseAsync(ct: Token);
        _logger.Failures.ShouldBeEmpty();

        var changes = _logger.Changes.Count;
        await _database.EnsureStorageExistsAsync(typeof(Things), Token);
        _logger.Changes.Count.ShouldBe(changes);
    }

    private static bool undefinedTable(Exception failure) =>
        failure is PostgresException { SqlState: PostgresErrorCodes.UndefinedTable }
        || failure.InnerException is PostgresException { SqlState: PostgresErrorCodes.UndefinedTable };

    private async Task createParentAsync(string tableName)
    {
        // ResetSchema left it open
        await theConnection.CreateCommand($"create table {Schema}.{tableName} (id integer primary key)")
            .ExecuteNonQueryAsync(Token);
    }

    private sealed class Things;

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

    private sealed class FeatureDatabase(IMigrationLogger logger, NpgsqlDataSource dataSource)
        : PostgresqlDatabase(logger, AutoCreate.CreateOrUpdate, new PostgresqlMigrator(), "weasel939", dataSource,
            false)
    {
        private readonly List<TableFeature> _features = new();

        public void Add<T>(string tableName, string? missingParent)
        {
            _features.Add(new TableFeature(typeof(T), Migrator, tableName, missingParent));
        }

        public override IFeatureSchema[] BuildFeatureSchemas() => _features.ToArray<IFeatureSchema>();

        public override IFeatureSchema FindFeature(Type featureType) =>
            _features.Single(x => x.StorageType == featureType);
    }

    private sealed class TableFeature(Type storageType, Migrator migrator, string tableName, string? missingParent)
        : FeatureSchemaBase(tableName, migrator)
    {
        public override Type StorageType => storageType;

        protected override IEnumerable<ISchemaObject> schemaObjects()
        {
            var table = new Table(new PostgresqlObjectName(Schema, tableName));
            table.AddColumn<int>("id").AsPrimaryKey();

            if (missingParent != null)
            {
                table.AddColumn<int>("parent_id")
                    .ForeignKeyTo(new PostgresqlObjectName(Schema, missingParent), "id");
            }

            return [table];
        }
    }
}
