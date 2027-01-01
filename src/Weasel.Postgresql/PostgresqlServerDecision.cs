#nullable enable
using Npgsql;
using Weasel.Core;

namespace Weasel.Postgresql;

/// <summary>
///     PostgreSQL's <see cref="IServerDecisionDialect" /> (marten#6564).
/// </summary>
/// <remarks>
///     A guarded statement becomes
///     <c>with weasel_guarded as (statement) select weasel_guarded.*, weasel_guard.weasel_ok from (select case when
///     exists (select 1 from weasel_guarded) then 1 else cast('marker' || count as integer) end as weasel_ok)
///     weasel_guard left join weasel_guarded on true</c>. It returns the statement's rows, plus one trailing column,
///     and when there are none the one-row driver still produces a row, so the cast runs and fails with
///     <c>22P02</c> and a message that quotes the marker. The count in the cast keeps the planner from folding it,
///     which would raise even when a row came back. (A join filter or a <c>where</c> on the statement's rows is
///     not enough: with no rows, PostgreSQL never evaluates it.)
/// </remarks>
public sealed class PostgresqlServerDecision: IServerDecisionDialect
{
    public const string RefusalMarker = "weasel: refused ";

    public static PostgresqlServerDecision Instance { get; } = new();

    private PostgresqlServerDecision()
    {
    }

    public string? BeginStatement => null;

    public string CommitStatement => "commit";

    public void WriteRefusalGuardStart(Weasel.Core.ICommandBuilder builder)
    {
        builder.Append("with weasel_guarded as (");
    }

    public void WriteRefusalGuardEnd(Weasel.Core.ICommandBuilder builder, long token)
    {
        builder.Append(
            ") select weasel_guarded.*, weasel_guard.weasel_ok from (select case when exists (select 1 from weasel_guarded) then 1 else cast('");
        builder.Append(RefusalMarker);
        builder.Append(token.ToString(System.Globalization.CultureInfo.InvariantCulture));
        builder.Append(", rows ' || (select count(*) from weasel_guarded) as integer) end as weasel_ok) weasel_guard left join weasel_guarded on true");
    }

    public bool TryReadRefusal(Exception exception, out long token)
    {
        for (var e = exception; e != null; e = e.InnerException)
        {
            if (e is not PostgresException { SqlState: PostgresErrorCodes.InvalidTextRepresentation } pg) continue;

            var start = pg.MessageText.IndexOf(RefusalMarker, StringComparison.Ordinal);
            if (start < 0) continue;

            var digits = pg.MessageText.AsSpan(start + RefusalMarker.Length);
            var length = 0;
            while (length < digits.Length && char.IsAsciiDigit(digits[length])) length++;
            if (long.TryParse(digits[..length], out token)) return true;
        }

        token = 0;
        return false;
    }
}
