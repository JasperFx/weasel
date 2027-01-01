using Npgsql;
using Shouldly;
using Weasel.Core;
using Weasel.Core.Tests.StorageHelpers;
using Weasel.Storage;
using Xunit;
using IStorageOperation = Weasel.Storage.IStorageOperation;

namespace Weasel.Postgresql.Tests.Storage;

/// <summary>
///     marten#6564: a unit of work that carries its own COMMIT, with refusals raised by PostgreSQL. Every test
///     works on a temporary table of its own connection, so nothing is left on the server.
/// </summary>
public class server_decided_batches
{
    private static readonly PostgresqlServerDecision theDialect = PostgresqlServerDecision.Instance;

    private static async Task<NpgsqlConnection> openWithTableAsync()
    {
        var connection = new NpgsqlConnection(ConnectionSource.ConnectionString);
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        await using var create = new NpgsqlCommand("create temp table guarded (id int primary key, name text)", connection);
        await create.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
        return connection;
    }

    private static void guarded(BatchBuilder builder, string sql, long token)
    {
        builder.StartNewCommand();
        theDialect.WriteRefusalGuardStart(builder);
        builder.Append(sql);
        theDialect.WriteRefusalGuardEnd(builder, token);
    }

    private static async Task<long> countAsync(NpgsqlConnection connection)
    {
        await using var count = new NpgsqlCommand("select count(*) from guarded", connection);
        return (long)(await count.ExecuteScalarAsync(TestContext.Current.CancellationToken))!;
    }

    [Fact]
    public async Task a_guarded_statement_returns_the_rows_it_changed()
    {
        await using var connection = await openWithTableAsync();
        var builder = new BatchBuilder();
        builder.Append("select 0");
        guarded(builder, "insert into guarded (id, name) values (1, 'one') returning id, name", ServerRefusalTokens.Next());

        var batch = builder.Compile();
        batch.Connection = connection;
        await using var reader = await batch.ExecuteReaderAsync(TestContext.Current.CancellationToken);
        await reader.NextResultAsync(TestContext.Current.CancellationToken);

        (await reader.ReadAsync(TestContext.Current.CancellationToken)).ShouldBeTrue();
        reader.GetInt32(0).ShouldBe(1);
        reader.GetString(1).ShouldBe("one");
        (await reader.ReadAsync(TestContext.Current.CancellationToken)).ShouldBeFalse();
    }

    [Fact]
    public async Task a_guarded_statement_that_changes_nothing_raises_its_token()
    {
        await using var connection = await openWithTableAsync();
        var token = ServerRefusalTokens.Next();
        var builder = new BatchBuilder();
        guarded(builder, "update guarded set name = 'x' where id = 42 returning id", token);

        var batch = builder.Compile();
        batch.Connection = connection;
        var ex = await Should.ThrowAsync<PostgresException>(() => batch.ExecuteNonQueryAsync(TestContext.Current.CancellationToken));

        ex.SqlState.ShouldBe(PostgresErrorCodes.InvalidTextRepresentation);
        theDialect.TryReadRefusal(new InvalidOperationException("wrapped", ex), out var read).ShouldBeTrue();
        read.ShouldBe(token);
        theDialect.TryReadRefusal(new InvalidOperationException("not a refusal"), out _).ShouldBeFalse();
    }

    [Fact]
    public async Task a_refusal_skips_the_commit_in_the_batch_and_nothing_is_kept()
    {
        await using var connection = await openWithTableAsync();
        await using var tx = await connection.BeginTransactionAsync(TestContext.Current.CancellationToken);

        var builder = new BatchBuilder();
        builder.Append("insert into guarded (id, name) values (1, 'kept?')");
        guarded(builder, "update guarded set name = 'x' where id = 42 returning id", ServerRefusalTokens.Next());
        builder.StartNewCommand();
        builder.Append(theDialect.CommitStatement);

        var batch = builder.Compile();
        batch.Connection = connection;
        batch.Transaction = tx;
        await Should.ThrowAsync<PostgresException>(() => batch.ExecuteNonQueryAsync(TestContext.Current.CancellationToken));
        await tx.RollbackAsync(TestContext.Current.CancellationToken);

        (await countAsync(connection)).ShouldBe(0);
    }

    [Fact]
    public async Task the_commit_in_the_batch_keeps_the_work_when_nothing_refuses()
    {
        await using var connection = await openWithTableAsync();
        await using var tx = await connection.BeginTransactionAsync(TestContext.Current.CancellationToken);

        var builder = new BatchBuilder();
        builder.Append("insert into guarded (id, name) values (1, 'one')");
        guarded(builder, "update guarded set name = 'two' where id = 1 returning id", ServerRefusalTokens.Next());
        builder.StartNewCommand();
        builder.Append(theDialect.CommitStatement);

        var batch = builder.Compile();
        batch.Connection = connection;
        batch.Transaction = tx;
        await batch.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);

        // Committed by the batch: a second transaction sees it
        (await countAsync(connection)).ShouldBe(1);
    }

    [Fact]
    public void only_operations_that_leave_their_refusals_to_the_database_can_commit_with_the_batch()
    {
        IStorageOperation[] noData = [new FakeNoDataOperation("select 1")];
        ServerDecidedBatch.CanCommitWithBatch(noData, false).ShouldBeTrue();

        IStorageOperation[] unknown = [new FakeNoDataOperation("select 1"), new FakeOperation(OperationRole.Other, sql: "select 2")];
        ServerDecidedBatch.CanCommitWithBatch(unknown, true).ShouldBeFalse();

        ServerDecidedBatch.CanCommitWithBatch([], true).ShouldBeFalse();
    }
}
