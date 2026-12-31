#nullable enable
using Weasel.Core;

namespace Weasel.Storage;

/// <summary>
///     An operation that reads an answer, but can leave the decision to refuse the unit of work to the database,
///     so that the unit of work's <c>COMMIT</c> can travel in its batch (marten#6564). See
///     <see cref="IServerDecisionDialect" />.
/// </summary>
public interface IServerDecidedOperation
{
    /// <summary>
    ///     Whether this operation leaves every refusal to the database once <see cref="DecideOnServer" /> is
    ///     called. <paramref name="raiseRefusals" />: whether the store lets an operation that refuses in
    ///     <c>PostprocessAsync</c> raise that refusal in SQL instead (an opt-in in the stores). An operation that
    ///     never refuses answers <see langword="true" /> either way.
    /// </summary>
    bool CanDecideOnServer(bool raiseRefusals);

    /// <summary>
    ///     Called before the operation writes its SQL, when the whole unit of work is decided by the database.
    ///     From then on <c>PostprocessAsync</c> must neither throw nor collect an exception, and a refusal arrives
    ///     as a provider exception that the operation's <c>IExceptionTransform</c> turns into what it always
    ///     raised.
    /// </summary>
    void DecideOnServer();
}

/// <summary>
///     Whether a unit of work can carry its own <c>COMMIT</c>, and getting it ready to (marten#6564).
/// </summary>
public static class ServerDecidedBatch
{
    /// <summary>
    ///     Whether every operation leaves its refusals to the database: a <see cref="NoDataReturnedCall" />, or an
    ///     <see cref="IServerDecidedOperation" /> that says it can. Queued SQL ahead of an operation that returns
    ///     rows is refused, because the stores check that alignment in their own code. Anything else keeps the
    ///     separate <c>COMMIT</c>.
    /// </summary>
    public static bool CanCommitWithBatch(IReadOnlyList<IStorageOperation> operations, bool raiseRefusals)
    {
        if (operations.Count == 0) return false;

        var queuedSql = false;
        for (var i = 0; i < operations.Count; i++)
        {
            if (!CanDecideOnServer(operations[i], raiseRefusals, ref queuedSql)) return false;
        }

        return true;
    }

    /// <summary>
    ///     The per-operation half of <see cref="CanCommitWithBatch" />, for a store that walks its operations
    ///     itself. <paramref name="queuedSql" /> carries whether queued SQL came before.
    /// </summary>
    public static bool CanDecideOnServer(IStorageOperation operation, bool raiseRefusals, ref bool queuedSql)
    {
        if (operation is NoDataReturnedCall)
        {
            queuedSql |= operation is QueuedSqlOperation;
            return true;
        }

        if (queuedSql) return false;

        return operation is IServerDecidedOperation decided && decided.CanDecideOnServer(raiseRefusals);
    }

    /// <summary>Call <see cref="IServerDecidedOperation.DecideOnServer" /> on every operation that has it.</summary>
    public static void Prepare(IReadOnlyList<IStorageOperation> operations)
    {
        for (var i = 0; i < operations.Count; i++)
        {
            if (operations[i] is IServerDecidedOperation decided) decided.DecideOnServer();
        }
    }

    /// <summary>
    ///     Prepare the operations, configure them into <paramref name="builder" /> as
    ///     <see cref="OperationBatchExecutor.Configure" /> does, and end the batch with the dialect's
    ///     <c>COMMIT</c> (and start it with its <c>BEGIN</c>, if it has one). Execute it with
    ///     <see cref="OperationBatchOptions.CommitsTransaction" /> set.
    /// </summary>
    public static void ConfigureWithCommit(ICommandBuilder builder, IReadOnlyList<IStorageOperation> operations,
        IStorageSession session, IServerDecisionDialect dialect)
    {
        ArgumentNullException.ThrowIfNull(dialect);

        Prepare(operations);

        if (dialect.BeginStatement is { } begin)
        {
            builder.Append(begin);
            builder.StartNewCommand();
        }

        OperationBatchExecutor.Configure(builder, operations, session);
        builder.StartNewCommand();
        builder.Append(dialect.CommitStatement);
    }
}
