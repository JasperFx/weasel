#nullable enable
using System.Text;

namespace Weasel.Storage;

/// <summary>
///     Renders a delete guarded by an expected Guid version or numeric revision (weasel#962): the
///     statement behind a store's <c>DeleteExpectedVersion</c> / <c>DeleteExpectedRevision</c>.
/// </summary>
/// <remarks>
///     <para>
///         The statement matches a row only when it exists, its version or revision <b>equals</b> the
///         expected one, it belongs to the tenant on a conjoined table, and, on a table that
///         soft-deletes, it is not already marked deleted. It <b>returns the id of the row it deleted</b>
///         (<c>returning</c> on PostgreSQL and SQLite, <c>output</c> on SQL Server), so the number of
///         rows read back is the number of rows deleted, and zero means the expectation failed. A
///         statement that returns rows is not a <see cref="NoDataReturnedCall" />, which keeps a batch's
///         result sets aligned with the operations after it.
///     </para>
///     <para>
///         Parameter placeholders are <c>?</c>, in this order: the id, the expected version or
///         revision, then the tenant id when <see cref="VersionCheckedDeleteTable.TenantIdColumn" /> is
///         set. <see cref="VersionCheckedDeletion" /> binds them.
///     </para>
///     <para>
///         Shipped implementations: <see cref="PostgresqlVersionCheckedDeleteDialect" />,
///         <see cref="SqlServerVersionCheckedDeleteDialect" /> and
///         <see cref="SqliteVersionCheckedDeleteDialect" />.
///     </para>
/// </remarks>
public interface IVersionCheckedDeleteDialect
{
    /// <summary>The guarded statement, with <c>?</c> placeholders in the order the remarks give.</summary>
    string BuildSql(VersionCheckedDeleteTable table, VersionCheckedDeleteStyle style, ExpectedVersionKind kind);
}

/// <summary>
///     The shared shape of the three shipped dialects, which differ in boolean literals, the
///     current-timestamp expression and how the deleted id comes back.
/// </summary>
public abstract class VersionCheckedDeleteDialectBase: IVersionCheckedDeleteDialect
{
    /// <summary>The literal a soft delete writes into the flag column.</summary>
    protected abstract string TrueLiteral { get; }

    /// <summary>The literal for a row that is not deleted.</summary>
    protected abstract string FalseLiteral { get; }

    /// <summary>The deleted-at value when the table does not name its own.</summary>
    protected abstract string CurrentTimestampSql { get; }

    /// <inheritdoc />
    public string BuildSql(VersionCheckedDeleteTable table, VersionCheckedDeleteStyle style, ExpectedVersionKind kind)
    {
        ArgumentNullException.ThrowIfNull(table);
        table.Validate(style, kind);

        var sql = new StringBuilder();
        if (style == VersionCheckedDeleteStyle.Hard)
        {
            sql.Append("delete from ").Append(table.QualifiedTableName);
        }
        else
        {
            sql.Append("update ").Append(table.QualifiedTableName)
                .Append(" set ").Append(table.DeletedColumn).Append(" = ").Append(TrueLiteral);

            if (table.DeletedAtColumn is not null)
            {
                sql.Append(", ").Append(table.DeletedAtColumn).Append(" = ")
                    .Append(table.DeletedAtValueSql ?? CurrentTimestampSql);
            }
        }

        writeOutputClause(sql, table, style);

        sql.Append(" where ").Append(table.IdColumn).Append(" = ?")
            .Append(" and ").Append(table.VersionColumnFor(kind)).Append(" = ?");

        if (table.TenantIdColumn is not null)
        {
            sql.Append(" and ").Append(table.TenantIdColumn).Append(" = ?");
        }

        if (table.DeletedColumn is not null)
        {
            sql.Append(" and ").Append(table.DeletedColumn).Append(" = ").Append(FalseLiteral);
        }

        writeReturningClause(sql, table);

        return sql.ToString();
    }

    /// <summary>
    ///     Written between the statement's head and its <c>where</c>: SQL Server's <c>output</c>. Default:
    ///     nothing.
    /// </summary>
    protected virtual void writeOutputClause(StringBuilder sql, VersionCheckedDeleteTable table,
        VersionCheckedDeleteStyle style)
    {
    }

    /// <summary>Written after the <c>where</c>: <c>returning</c>. Default: nothing.</summary>
    protected virtual void writeReturningClause(StringBuilder sql, VersionCheckedDeleteTable table)
    {
    }
}

/// <summary><see cref="IVersionCheckedDeleteDialect" /> for PostgreSQL: <c>returning</c> the id, <c>now()</c>.</summary>
public sealed class PostgresqlVersionCheckedDeleteDialect: VersionCheckedDeleteDialectBase
{
    /// <summary>The shared instance; the dialect holds no state.</summary>
    public static readonly PostgresqlVersionCheckedDeleteDialect Instance = new();

    /// <inheritdoc />
    protected override string TrueLiteral => "true";

    /// <inheritdoc />
    protected override string FalseLiteral => "false";

    /// <inheritdoc />
    protected override string CurrentTimestampSql => "now()";

    /// <inheritdoc />
    protected override void writeReturningClause(StringBuilder sql, VersionCheckedDeleteTable table)
        => sql.Append(" returning ").Append(table.IdColumn);
}

/// <summary>
///     <see cref="IVersionCheckedDeleteDialect" /> for SQL Server: <c>output deleted.id</c> /
///     <c>output inserted.id</c>, <c>bit</c> literals, <c>SYSDATETIMEOFFSET()</c>.
/// </summary>
/// <remarks>
///     An <c>output</c> clause without <c>into</c> is refused on a table with an enabled trigger. The
///     Critter Stack's document tables carry none.
/// </remarks>
public sealed class SqlServerVersionCheckedDeleteDialect: VersionCheckedDeleteDialectBase
{
    /// <summary>The shared instance; the dialect holds no state.</summary>
    public static readonly SqlServerVersionCheckedDeleteDialect Instance = new();

    /// <inheritdoc />
    protected override string TrueLiteral => "1";

    /// <inheritdoc />
    protected override string FalseLiteral => "0";

    /// <inheritdoc />
    protected override string CurrentTimestampSql => "SYSDATETIMEOFFSET()";

    /// <inheritdoc />
    protected override void writeOutputClause(StringBuilder sql, VersionCheckedDeleteTable table,
        VersionCheckedDeleteStyle style)
        => sql.Append(style == VersionCheckedDeleteStyle.Hard ? " output deleted." : " output inserted.")
            .Append(table.IdColumn);
}

/// <summary>
///     <see cref="IVersionCheckedDeleteDialect" /> for SQLite 3.35 or later: <c>returning</c> the id,
///     <c>1</c>/<c>0</c> flags, and an ISO-8601 UTC timestamp. A store that stamps deleted-at in
///     another format names it with <see cref="VersionCheckedDeleteTable.DeletedAtValueSql" />.
/// </summary>
public sealed class SqliteVersionCheckedDeleteDialect: VersionCheckedDeleteDialectBase
{
    /// <summary>The shared instance; the dialect holds no state.</summary>
    public static readonly SqliteVersionCheckedDeleteDialect Instance = new();

    /// <inheritdoc />
    protected override string TrueLiteral => "1";

    /// <inheritdoc />
    protected override string FalseLiteral => "0";

    /// <inheritdoc />
    protected override string CurrentTimestampSql => "strftime('%Y-%m-%dT%H:%M:%fZ', 'now')";

    /// <inheritdoc />
    protected override void writeReturningClause(StringBuilder sql, VersionCheckedDeleteTable table)
        => sql.Append(" returning ").Append(table.IdColumn);
}
