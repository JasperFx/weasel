using System.Data.Common;
using Microsoft.Data.Sqlite;
using Weasel.Core.SqlGeneration;
using Weasel.Storage;
using Xunit;

namespace Weasel.Core.Tests.StorageHelpers;

/// <summary>
///     weasel#962: <see cref="SqliteVersionCheckedDeleteDialect" /> over the shared
///     <see cref="VersionCheckedDeleteScenarios" />, in memory. Guids are TEXT, as Fisher keeps them, so
///     the deletion is typed through a dialect that binds them as text. Each operation runs as a command
///     of its own: SQLite's command builder does not separate statements.
/// </summary>
public class version_checked_deletes_against_sqlite: VersionCheckedDeleteScenarios
{
    protected override IVersionCheckedDeleteDialect Dialect => SqliteVersionCheckedDeleteDialect.Instance;

    protected override IStorageDialect StorageDialect { get; } = new TextGuidDialect();

    protected override async Task<DbConnection> OpenAsync()
    {
        var connection = new SqliteConnection("Data Source=:memory:");
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        return connection;
    }

    protected override string TextType => "TEXT";
    protected override string GuidType => "TEXT";
    protected override string LongType => "INTEGER";
    protected override string FlagType => "INTEGER";
    protected override string TimestampType => "TEXT";

    protected override Task ExecuteAsync(DbConnection connection, IReadOnlyList<Weasel.Storage.IStorageOperation> operations)
        => OperationBatchExecutor.ExecuteEachAsync(operations, async (operation, token) =>
        {
            var builder = new Weasel.Sqlite.CommandBuilder((SqliteCommand)connection.CreateCommand());
            operation.ConfigureCommand(builder, SessionStub());
            return await builder.Compile().ExecuteReaderAsync(token);
        }, TestContext.Current.CancellationToken);

    /// <summary>Types parameters the way Fisher's dialect does; nothing else is used here.</summary>
    private sealed class TextGuidDialect: IStorageDialect
    {
        public void SetParameterType(DbParameter parameter, StorageColumnType type)
            => ((SqliteParameter)parameter).SqliteType = type switch
            {
                StorageColumnType.Long or StorageColumnType.Int or StorageColumnType.Boolean => SqliteType.Integer,
                _ => SqliteType.Text
            };

        public void SetIdParameterType(DbParameter parameter, Type rawSqlType)
            => ((SqliteParameter)parameter).SqliteType =
                rawSqlType == typeof(long) || rawSqlType == typeof(int) ? SqliteType.Integer : SqliteType.Text;

        public DbCommand BuildLoadCommand(string loaderSql, object rawId, string? tenant)
            => throw new NotSupportedException();

        public DbParameter CreateIdArrayParameter(Array rawIds, Type rawSqlType) => throw new NotSupportedException();

        public DbCommand BuildLoadManyCommand(string loadArraySql, DbParameter idArrayParameter, string? tenant)
            => throw new NotSupportedException();

        public ISqlFragment ByIdFilter(object rawId) => throw new NotSupportedException();

        public bool IsUndefinedTable(Exception exception) => false;
    }
}
