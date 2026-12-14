using System.Data.Common;
using JasperFx;
using JasperFx.Descriptors;
using Microsoft.Data.SqlClient;
using Shouldly;
using Weasel.Core;
using Weasel.Core.Migrations;
using Weasel.SqlServer.Tables;
using Xunit;

namespace Weasel.SqlServer.Tests;

/// <summary>
///     weasel#939. Under a migration logger other than <see cref="DefaultMigrationLogger" />, a failed statement
///     goes to <see cref="IMigrationLogger.OnFailure" />, and when that returns the apply carries on and finishes
///     without throwing. <see cref="DatabaseBase{TConnection}" /> then cached the feature as checked anyway, so the
///     next <c>EnsureStorageExistsAsync</c> skipped it: the real DDL error was never seen again, and the feature
///     was never created even after the cause was gone.
/// </summary>
/// <remarks>
///     The failure is a foreign key to a table the model does not declare and the database does not have yet
///     (error 1767). Creating that table by hand removes the cause. Nothing here throws: the logger took the
///     failure and returned, and that contract is kept. What changes is that the failed feature is tried again.
/// </remarks>
[Collection("weasel939")]
public class a_failure_the_logger_swallowed_is_not_cached: IntegrationContext
{
    private const string Schema = "weasel939";

    private readonly RecordingLogger _logger = new();
    private readonly FeatureDatabase _database;

    public a_failure_the_logger_swallowed_is_not_cached(): base(Schema)
    {
        _database = new FeatureDatabase(_logger, ConnectionSource.ConnectionString);
    }

    public override async ValueTask InitializeAsync()
    {
        await ResetSchema();
    }

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    [Fact]
    public async Task a_first_use_failure_is_tried_again_by_the_next_check()
    {
        _database.Add<Things>("things", "things_parent");

        await _database.EnsureStorageExistsAsync(typeof(Things), Token);
        _logger.Failures.Count.ShouldBe(1);
        invalidReference(_logger.Failures[0]).ShouldBeTrue();

        // Before the fix the feature was cached here, so this ran nothing and the logger heard nothing
        await _database.EnsureStorageExistsAsync(typeof(Things), Token);
        _logger.Failures.Count.ShouldBe(2);
        invalidReference(_logger.Failures[1]).ShouldBeTrue();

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
        invalidReference(_logger.Failures[1]).ShouldBeTrue();

        await createParentAsync("applied_parent");

        await _database.EnsureStorageExistsAsync(typeof(Things), Token);
        _logger.Failures.Count.ShouldBe(2);
        await _database.AssertDatabaseMatchesConfigurationAsync(Token);
    }

    /// <summary>1767: "Foreign key ... references invalid table".</summary>
    private static bool invalidReference(Exception failure) =>
        failure is SqlException { Number: 1767 } || failure.InnerException is SqlException { Number: 1767 };

    private async Task createParentAsync(string tableName)
    {
        // ResetSchema left it open
        await using var cmd = theConnection.CreateCommand();
        cmd.CommandText = $"create table {Schema}.{tableName} (id int primary key)";
        await cmd.ExecuteNonQueryAsync(Token);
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

    private sealed class FeatureDatabase(IMigrationLogger logger, string connectionString)
        : DatabaseBase<SqlConnection>(logger, AutoCreate.CreateOrUpdate, new SqlServerMigrator(), "weasel939",
            connectionString)
    {
        private readonly List<TableFeature> _features = new();

        public void Add<T>(string tableName, string missingParent)
        {
            _features.Add(new TableFeature(typeof(T), Migrator, tableName, missingParent));
        }

        public override IFeatureSchema[] BuildFeatureSchemas() => _features.ToArray<IFeatureSchema>();

        public override IFeatureSchema FindFeature(Type featureType) =>
            _features.Single(x => x.StorageType == featureType);

        public override DatabaseDescriptor Describe() =>
            new() { Engine = SqlServerProvider.EngineName, DatabaseName = "weasel939", Identifier = Identifier };
    }

    private sealed class TableFeature(Type storageType, Migrator migrator, string tableName, string missingParent)
        : FeatureSchemaBase(tableName, migrator)
    {
        public override Type StorageType => storageType;

        protected override IEnumerable<ISchemaObject> schemaObjects()
        {
            var table = new Table(new SqlServerObjectName(Schema, tableName));
            table.AddColumn<int>("id").AsPrimaryKey();
            table.AddColumn<int>("parent_id").ForeignKeyTo($"{Schema}.{missingParent}", "id");
            return [table];
        }
    }
}
