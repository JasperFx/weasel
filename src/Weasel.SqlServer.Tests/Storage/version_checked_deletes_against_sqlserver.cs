using System.Data.Common;
using Microsoft.Data.SqlClient;
using Weasel.Core.Tests.StorageHelpers;
using Weasel.Storage;
using Xunit;

namespace Weasel.SqlServer.Tests.Storage;

/// <summary>
///     weasel#962: <see cref="SqlServerVersionCheckedDeleteDialect" /> against a real server, over the
///     shared <see cref="VersionCheckedDeleteScenarios" />. The operations run as one <c>SqlBatch</c>,
///     as Polecat sends a unit of work, so the <c>output</c> result sets are walked in order.
/// </summary>
public class version_checked_deletes_against_sqlserver: VersionCheckedDeleteScenarios
{
    protected override IVersionCheckedDeleteDialect Dialect => SqlServerVersionCheckedDeleteDialect.Instance;

    protected override async Task<DbConnection> OpenAsync()
    {
        var connection = new SqlConnection(ConnectionSource.ConnectionString);
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        return connection;
    }

    protected override string TextType => "nvarchar(200)";
    protected override string GuidType => "uniqueidentifier";
    protected override string LongType => "bigint";
    protected override string FlagType => "bit";
    protected override string TimestampType => "datetimeoffset";

    protected override async Task ExecuteAsync(DbConnection connection, IReadOnlyList<Weasel.Storage.IStorageOperation> operations)
    {
        var builder = new BatchBuilder();
        OperationBatchExecutor.Configure(builder, operations, SessionStub());
        await using var batch = builder.Compile();
        batch.Connection = (SqlConnection)connection;

        await OperationBatchExecutor.ExecuteAsync(batch, operations, (b, t) => b.ExecuteReaderAsync(t),
            OperationBatchOptions.Default, TestContext.Current.CancellationToken);
    }
}
