#nullable enable
namespace Weasel.Storage;

/// <summary>
///     Which column a version-checked delete compares the caller's expectation with (weasel#962).
/// </summary>
public enum ExpectedVersionKind
{
    /// <summary>
    ///     A Guid optimistic-concurrency version: Marten's <c>mt_version</c> under
    ///     <c>UseOptimisticConcurrency</c>, Polecat's and Fisher's <c>guid_version</c>.
    /// </summary>
    GuidVersion,

    /// <summary>
    ///     A numeric revision: Marten's <c>mt_version</c> under <c>UseNumericRevisions</c>, Polecat's
    ///     <c>version</c>, Fisher's <c>revision</c>. It matches only when it is <b>equal</b> to the
    ///     stored revision.
    /// </summary>
    NumericRevision
}

/// <summary>
///     Whether a version-checked delete removes the row or marks it deleted (weasel#962).
/// </summary>
public enum VersionCheckedDeleteStyle
{
    /// <summary>A <c>DELETE</c>: the row is removed.</summary>
    Hard,

    /// <summary>
    ///     An <c>UPDATE</c> that sets the soft-delete flag and stamps the deleted-at column. The version
    ///     and revision columns are left as they are.
    /// </summary>
    Soft
}

/// <summary>
///     The columns of one document table that a version-checked delete is rendered against
///     (weasel#962). A store builds one per document type from its own mapping and hands it to an
///     <see cref="IVersionCheckedDeleteDialect" />.
/// </summary>
/// <remarks>
///     <para>
///         Every name is written into the SQL exactly as given, so pass them already quoted where the
///         store quotes them (<c>[dbo].[pc_doc_user]</c>, <c>"public"."mt_doc_user"</c>). None may
///         contain <c>?</c>, which Weasel's command builders read as a parameter placeholder.
///     </para>
///     <para>
///         A table with a <see cref="DeletedColumn" /> soft-deletes, and every version-checked delete
///         against it, hard or soft, matches only a row that is not marked deleted: a row that is
///         already deleted is a concurrency failure, the same as a missing one.
///     </para>
/// </remarks>
/// <param name="QualifiedTableName">The document table, schema-qualified and quoted as the store writes it.</param>
public sealed record VersionCheckedDeleteTable(string QualifiedTableName)
{
    /// <summary>The primary-key column. Default: <c>id</c>.</summary>
    public string IdColumn { get; init; } = "id";

    /// <summary>
    ///     The Guid version column, or null when the document type has none. Required for an
    ///     <see cref="ExpectedVersionKind.GuidVersion" /> delete.
    /// </summary>
    public string? GuidVersionColumn { get; init; }

    /// <summary>
    ///     The numeric revision column, or null when the document type has none. Required for an
    ///     <see cref="ExpectedVersionKind.NumericRevision" /> delete. May be the same column as
    ///     <see cref="GuidVersionColumn" /> (Marten keeps both in <c>mt_version</c>).
    /// </summary>
    public string? RevisionColumn { get; init; }

    /// <summary>
    ///     The tenant id column of a conjoined table, or null for a single-tenant one. When set, the
    ///     statement carries a third parameter slot for the tenant.
    /// </summary>
    public string? TenantIdColumn { get; init; }

    /// <summary>
    ///     The soft-delete flag column, or null when the document type is deleted by removing its row.
    ///     Required for a <see cref="VersionCheckedDeleteStyle.Soft" /> delete.
    /// </summary>
    public string? DeletedColumn { get; init; }

    /// <summary>
    ///     The column a soft delete stamps with the time of deletion, or null for none.
    /// </summary>
    public string? DeletedAtColumn { get; init; }

    /// <summary>
    ///     The SQL expression a soft delete writes into <see cref="DeletedAtColumn" />, when the store's
    ///     own soft delete writes something other than the dialect's default (Fisher's ISO-8601 text,
    ///     say). Default: null, the dialect's current-timestamp expression.
    /// </summary>
    public string? DeletedAtValueSql { get; init; }

    /// <summary>The version or revision column for <paramref name="kind" />.</summary>
    /// <exception cref="InvalidOperationException">The table declares no such column.</exception>
    public string VersionColumnFor(ExpectedVersionKind kind)
    {
        var column = kind switch
        {
            ExpectedVersionKind.GuidVersion => GuidVersionColumn,
            ExpectedVersionKind.NumericRevision => RevisionColumn,
            _ => throw new ArgumentOutOfRangeException(nameof(kind), kind, null)
        };

        return column ?? throw new InvalidOperationException(kind == ExpectedVersionKind.GuidVersion
            ? $"{QualifiedTableName} declares no Guid version column, so a delete cannot check an expected version."
            : $"{QualifiedTableName} declares no numeric revision column, so a delete cannot check an expected revision.");
    }

    /// <summary>
    ///     Refuse a table that cannot render: a blank or placeholder-bearing name, or a soft delete with
    ///     no flag column.
    /// </summary>
    public void Validate(VersionCheckedDeleteStyle style, ExpectedVersionKind kind)
    {
        check(QualifiedTableName, nameof(QualifiedTableName));
        check(IdColumn, nameof(IdColumn));
        check(VersionColumnFor(kind), kind == ExpectedVersionKind.GuidVersion
            ? nameof(GuidVersionColumn)
            : nameof(RevisionColumn));
        checkOptional(TenantIdColumn, nameof(TenantIdColumn));
        checkOptional(DeletedColumn, nameof(DeletedColumn));
        checkOptional(DeletedAtColumn, nameof(DeletedAtColumn));
        checkOptional(DeletedAtValueSql, nameof(DeletedAtValueSql));

        if (style == VersionCheckedDeleteStyle.Soft && DeletedColumn is null)
        {
            throw new InvalidOperationException(
                $"{QualifiedTableName} declares no soft-delete column, so a version-checked delete cannot be a soft delete.");
        }
    }

    private static void checkOptional(string? value, string name)
    {
        if (value is not null)
        {
            check(value, name);
        }
    }

    private static void check(string value, string name)
    {
        if (string.IsNullOrWhiteSpace(value))
        {
            throw new ArgumentException($"{name} must not be blank.", name);
        }

        if (value.Contains('?'))
        {
            throw new ArgumentException(
                $"{name} '{value}' contains '?', which Weasel's command builders read as a parameter placeholder.",
                name);
        }
    }
}
