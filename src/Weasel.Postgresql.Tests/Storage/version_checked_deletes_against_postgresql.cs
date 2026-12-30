using System.Data.Common;
using Npgsql;
using Weasel.Core.Tests.StorageHelpers;
using Weasel.Storage;
using Xunit;

namespace Weasel.Postgresql.Tests.Storage;

/// <summary>
///     weasel#962: <see cref="PostgresqlVersionCheckedDeleteDialect" /> against a real server, over the
///     shared <see cref="VersionCheckedDeleteScenarios" />. The operations run as one <c>NpgsqlBatch</c>,
///     as Marten sends a unit of work.
/// </summary>
/// <remarks>
///     The tables are in the public schema, which tests of the "public schema" collection drop.
/// </remarks>
[Collection("public schema")]
public class version_checked_deletes_against_postgresql: VersionCheckedDeleteScenarios
{
    protected override IVersionCheckedDeleteDialect Dialect => PostgresqlVersionCheckedDeleteDialect.Instance;

    protected override async Task<DbConnection> OpenAsync()
    {
        var connection = new NpgsqlConnection(ConnectionSource.ConnectionString);
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        return connection;
    }

    protected override string TextType => "varchar(200)";
    protected override string GuidType => "uuid";
    protected override string LongType => "bigint";
    protected override string FlagType => "boolean";
    protected override string TimestampType => "timestamptz";

    protected override async Task ExecuteAsync(DbConnection connection, IReadOnlyList<Weasel.Storage.IStorageOperation> operations)
    {
        var builder = new BatchBuilder();
        OperationBatchExecutor.Configure(builder, operations, SessionStub());
        await using var batch = builder.Compile();
        batch.Connection = (NpgsqlConnection)connection;

        await OperationBatchExecutor.ExecuteAsync(batch, operations, (b, t) => b.ExecuteReaderAsync(t),
            OperationBatchOptions.Default, TestContext.Current.CancellationToken);
    }
}
