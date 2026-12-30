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
///     A full apply takes the objects of every feature when it starts, and marked every feature as checked when it
///     was done. A feature that was added in between, as a document store does for a type it sees for the first time
///     on another thread, was marked too, although nothing had created it. Its first use then failed on a missing table.
/// </summary>
[Collection("public schema")]
public class a_feature_added_during_a_full_apply_is_not_marked_as_checked: IntegrationContext
{
    private const string Schema = "added_during_apply";

    private readonly AddingLogger _logger = new();
    private readonly FeatureDatabase _database;

    public a_feature_added_during_a_full_apply_is_not_marked_as_checked(): base(Schema)
    {
        _database = new FeatureDatabase(_logger, theDataSource);
    }

    public override async ValueTask InitializeAsync()
    {
        await ResetSchema();
    }

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    [Fact]
    public async Task the_first_use_creates_it()
    {
        _database.Add<Early>("early");
        _logger.OnFirstChange = () => _database.Add<Late>("late");

        await _database.ApplyAllConfiguredChangesToDatabaseAsync(ct: Token);
        (await tableExistsAsync("early")).ShouldBeTrue();
        (await tableExistsAsync("late")).ShouldBeFalse();

        await _database.EnsureStorageExistsAsync(typeof(Late), Token);
        (await tableExistsAsync("late")).ShouldBeTrue();
    }

    [Fact]
    public async Task the_features_that_were_applied_are_still_marked()
    {
        _database.Add<Early>("early");
        _logger.OnFirstChange = () => _database.Add<Late>("late");

        await _database.ApplyAllConfiguredChangesToDatabaseAsync(ct: Token);

        var changes = _logger.Changes;
        await _database.EnsureStorageExistsAsync(typeof(Early), Token);
        _logger.Changes.ShouldBe(changes);
    }

    private async Task<bool> tableExistsAsync(string tableName) =>
        await theConnection.CreateCommand($"select to_regclass('{Schema}.{tableName}') is not null")
            .ExecuteScalarAsync(Token) is true;

    private sealed class Early;

    private sealed class Late;

    /// <summary>Runs an action in the middle of the apply, at its first statement</summary>
    private sealed class AddingLogger: IMigrationLogger
    {
        public Action? OnFirstChange { get; set; }
        public int Changes { get; private set; }

        public void SchemaChange(string sql)
        {
            if (Changes++ == 0) OnFirstChange?.Invoke();
        }

        public void OnFailure(DbCommand command, Exception ex) => throw ex;
    }

    private sealed class FeatureDatabase(IMigrationLogger logger, NpgsqlDataSource dataSource)
        : PostgresqlDatabase(logger, AutoCreate.CreateOrUpdate, new PostgresqlMigrator(), Schema, dataSource, false)
    {
        private readonly List<TableFeature> _features = new();

        public void Add<T>(string tableName) => _features.Add(new TableFeature(typeof(T), Migrator, tableName));

        public override IFeatureSchema[] BuildFeatureSchemas() => _features.ToArray<IFeatureSchema>();

        public override IFeatureSchema FindFeature(Type featureType) =>
            _features.Single(x => x.StorageType == featureType);
    }

    private sealed class TableFeature(Type storageType, Migrator migrator, string tableName)
        : FeatureSchemaBase(tableName, migrator)
    {
        public override Type StorageType => storageType;

        protected override IEnumerable<ISchemaObject> schemaObjects()
        {
            var table = new Table(new PostgresqlObjectName(Schema, tableName));
            table.AddColumn<int>("id").AsPrimaryKey();
            return [table];
        }
    }
}
