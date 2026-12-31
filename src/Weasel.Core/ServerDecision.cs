#nullable enable
using System.Diagnostics.CodeAnalysis;

namespace Weasel.Core;

/// <summary>
///     What a dialect needs so that a unit of work can carry its own transaction in one batch, and save the
///     network round trip a separate <c>COMMIT</c> costs (marten#6564).
/// </summary>
/// <remarks>
///     <para>
///         A <c>COMMIT</c> at the end of a batch only runs when every statement before it succeeded, because the
///         database skips the rest of a batch after the first error. That is only safe when nothing in the batch
///         is refused by application code reading an answer, since by then the transaction is over. The second
///         half of this contract moves such refusals into the database: a guarded statement raises an error that
///         carries a token when it affects no row, and <see cref="TryReadRefusal" /> reads the token back so the
///         operation that wrote the statement can raise the exception it always raised.
///     </para>
///     <para>
///         PostgreSQL: Npgsql already sends <c>BEGIN</c> in the same round trip as the first command, so
///         <see cref="BeginStatement" /> is <see langword="null" />, and the refusal is a failed cast whose
///         message quotes the token, which needs no database function and so no migration.
///     </para>
///     <para>
///         SQL Server (not implemented yet): <c>SqlConnection.BeginTransaction</c> is a round trip of its own, so
///         the batch would start with <c>SET XACT_ABORT ON; BEGIN TRANSACTION</c> and end with
///         <c>COMMIT TRANSACTION</c>, with no <c>SqlTransaction</c> object, and <c>XACT_ABORT</c> makes an error
///         skip the <c>COMMIT</c> and roll back. The refusal would be <c>THROW</c> with the token in its message.
///         SQL Server surfaces a statement's error only when the reader reaches it, so the reader has to be
///         drained before anything counts as committed, which <c>Weasel.Storage.OperationBatchExecutor</c> does.
///     </para>
/// </remarks>
public interface IServerDecisionDialect
{
    /// <summary>
    ///     The statement that opens the transaction inside the batch, or <see langword="null" /> when the driver
    ///     already sends it in the batch's round trip.
    /// </summary>
    string? BeginStatement { get; }

    /// <summary>The statement that ends the batch and commits its transaction.</summary>
    string CommitStatement { get; }

    /// <summary>
    ///     Write what goes before a statement that must raise a refusal when it affects no row. The statement
    ///     has to return the rows it changed (<c>returning</c> on PostgreSQL); the guarded statement still
    ///     returns them, with the same leading columns, and may add columns of its own after them.
    /// </summary>
    void WriteRefusalGuardStart(ICommandBuilder builder);

    /// <summary>Write what goes after the guarded statement, with the token its refusal carries.</summary>
    void WriteRefusalGuardEnd(ICommandBuilder builder, long token);

    /// <summary>Whether <paramref name="exception" />, or one it wraps, is a guard's refusal, and its token.</summary>
    bool TryReadRefusal(Exception exception, out long token);
}

/// <summary>Tokens for <see cref="IServerDecisionDialect.WriteRefusalGuardEnd" />, unique in the process.</summary>
public static class ServerRefusalTokens
{
    private static long _last;

    public static long Next() => Interlocked.Increment(ref _last);
}

/// <summary>
///     A unit of work whose <c>COMMIT</c> travelled in its batch failed after the commit succeeded, while its
///     results were being read. The work is in the database: a store must never replay it.
/// </summary>
public class CommittedBatchException: Exception
{
    public CommittedBatchException(Exception inner)
        : base("The unit of work was committed, but reading its results failed afterwards: " + inner.Message, inner)
    {
    }

    /// <summary>Whether <paramref name="exception" /> is, or wraps, a <see cref="CommittedBatchException" />.</summary>
    public static bool IsIn(Exception? exception, [NotNullWhen(true)] out CommittedBatchException? committed)
    {
        for (var e = exception; e != null; e = e.InnerException)
        {
            if (e is CommittedBatchException found)
            {
                committed = found;
                return true;
            }
        }

        committed = null;
        return false;
    }
}
