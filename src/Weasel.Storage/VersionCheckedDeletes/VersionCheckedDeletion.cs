#nullable enable
using System.Data;
using System.Data.Common;
using JasperFx;
using Weasel.Core;

namespace Weasel.Storage;

/// <summary>
///     One version-checked delete statement for a document table, rendered once and reused for every
///     delete of that table (weasel#962). Build it where the store builds its other per-table SQL, and
///     ask it for a <see cref="VersionCheckedDeletion" /> per delete.
/// </summary>
public sealed class VersionCheckedDeleteStatement
{
    /// <summary>Render the statement for one table, delete style and expectation kind.</summary>
    /// <param name="dialect">The engine's dialect.</param>
    /// <param name="table">The table's columns.</param>
    /// <param name="style">Remove the row, or mark it deleted.</param>
    /// <param name="kind">Check a Guid version or a numeric revision.</param>
    public VersionCheckedDeleteStatement(IVersionCheckedDeleteDialect dialect, VersionCheckedDeleteTable table,
        VersionCheckedDeleteStyle style, ExpectedVersionKind kind)
    {
        ArgumentNullException.ThrowIfNull(dialect);
        ArgumentNullException.ThrowIfNull(table);

        Table = table;
        Style = style;
        Kind = kind;
        Sql = dialect.BuildSql(table, style, kind);
    }

    /// <summary>The table the statement was rendered against.</summary>
    public VersionCheckedDeleteTable Table { get; }

    /// <summary>Whether the statement removes the row or marks it deleted.</summary>
    public VersionCheckedDeleteStyle Style { get; }

    /// <summary>Whether the statement checks a Guid version or a numeric revision.</summary>
    public ExpectedVersionKind Kind { get; }

    /// <summary>True when the statement has a tenant slot, which every deletion must then fill.</summary>
    public bool BindsTenant => Table.TenantIdColumn is not null;

    /// <summary>The SQL, with <c>?</c> placeholders for the id, the expectation and the tenant.</summary>
    public string Sql { get; }

    /// <summary>A delete of <paramref name="id" /> that succeeds only at Guid version <paramref name="version" />.</summary>
    /// <param name="documentType">The document type, for the unit of work and the failure.</param>
    /// <param name="id">The document's id as the caller knows it (a strong-typed id, say).</param>
    /// <param name="rawId">The id as bound to SQL.</param>
    /// <param name="version">The version the row must still carry.</param>
    /// <exception cref="InvalidOperationException">The statement checks a numeric revision.</exception>
    public VersionCheckedDeletion ForExpectedVersion(Type documentType, object id, object rawId, Guid version)
    {
        if (Kind != ExpectedVersionKind.GuidVersion)
        {
            throw new InvalidOperationException(
                $"This statement checks a numeric revision on {Table.QualifiedTableName}, not a Guid version.");
        }

        return new VersionCheckedDeletion(this, documentType, id, rawId, version);
    }

    /// <summary>A delete of <paramref name="id" /> that succeeds only at revision <paramref name="revision" />.</summary>
    /// <param name="documentType">The document type, for the unit of work and the failure.</param>
    /// <param name="id">The document's id as the caller knows it (a strong-typed id, say).</param>
    /// <param name="rawId">The id as bound to SQL.</param>
    /// <param name="revision">The revision the row must still be at, compared for equality.</param>
    /// <exception cref="InvalidOperationException">The statement checks a Guid version.</exception>
    public VersionCheckedDeletion ForExpectedRevision(Type documentType, object id, object rawId, long revision)
    {
        if (Kind != ExpectedVersionKind.NumericRevision)
        {
            throw new InvalidOperationException(
                $"This statement checks a Guid version on {Table.QualifiedTableName}, not a numeric revision.");
        }

        return new VersionCheckedDeletion(this, documentType, id, rawId, revision);
    }
}

/// <summary>
///     A delete guarded by an expected Guid version or numeric revision, as a storage operation
///     (weasel#962). Not an <see cref="IDeletion" />: that contract is a <see cref="NoDataReturnedCall" />,
///     and this statement returns the deleted row's id.
/// </summary>
public interface IVersionCheckedDeletion: IStorageOperation
{
    /// <summary>The document's id as the caller gave it.</summary>
    object Id { get; }

    /// <summary>The document being deleted, when the caller deleted by document. Null for a delete by id.</summary>
    object? Document { get; set; }

    /// <summary>Whether the delete removes the row or marks it deleted.</summary>
    VersionCheckedDeleteStyle Style { get; }

    /// <summary>Whether <see cref="Expected" /> is a Guid version or a numeric revision.</summary>
    ExpectedVersionKind Kind { get; }

    /// <summary>The expected version (a <see cref="Guid" />) or revision (a <see cref="long" />).</summary>
    object Expected { get; }

    /// <summary>
    ///     The number of rows the statement deleted, once it has been postprocessed: 1 when the
    ///     expectation held, 0 when it did not. Null before then.
    /// </summary>
    int? RowsAffected { get; }
}

/// <summary>
///     The <see cref="IVersionCheckedDeletion" /> a <see cref="VersionCheckedDeleteStatement" /> builds.
///     Binds the id, the expectation and the tenant; reads the returned ids back into
///     <see cref="RowsAffected" />; and, when nothing was deleted, records the failure
///     <see cref="FailureFactory" /> builds.
/// </summary>
public sealed class VersionCheckedDeletion: IVersionCheckedDeletion
{
    private readonly VersionCheckedDeleteStatement _statement;
    private readonly object _rawId;

    internal VersionCheckedDeletion(VersionCheckedDeleteStatement statement, Type documentType, object id,
        object rawId, object expected)
    {
        _statement = statement;
        DocumentType = documentType ?? throw new ArgumentNullException(nameof(documentType));
        Id = id ?? throw new ArgumentNullException(nameof(id));
        _rawId = rawId ?? throw new ArgumentNullException(nameof(rawId));
        Expected = expected;
    }

    /// <inheritdoc />
    public Type DocumentType { get; }

    /// <inheritdoc />
    public object Id { get; }

    /// <inheritdoc />
    public object? Document { get; set; }

    /// <inheritdoc />
    public VersionCheckedDeleteStyle Style => _statement.Style;

    /// <inheritdoc />
    public ExpectedVersionKind Kind => _statement.Kind;

    /// <inheritdoc />
    public object Expected { get; }

    /// <inheritdoc />
    public int? RowsAffected { get; private set; }

    /// <summary>The SQL this deletion runs.</summary>
    public string Sql => _statement.Sql;

    /// <summary>
    ///     The tenant bound into the statement's tenant slot. Required when the table is conjoined
    ///     (<see cref="VersionCheckedDeleteStatement.BindsTenant" />), ignored otherwise.
    /// </summary>
    public string? TenantId { get; set; }

    /// <summary>
    ///     The store's dialect, to type the parameters as its columns are typed (Fisher's Guids are
    ///     text, say). Null types each parameter by the standard <see cref="System.Data.DbType" /> for its
    ///     value's CLR type, which is right for PostgreSQL and SQL Server columns of the matching type.
    /// </summary>
    public IStorageDialect? Dialect { get; set; }

    /// <summary>
    ///     The raw id's SQL type for <see cref="IStorageDialect.SetIdParameterType" />. Default: the raw
    ///     id's own type.
    /// </summary>
    public Type? RawIdSqlType { get; set; }

    /// <summary>
    ///     Builds the exception recorded when nothing was deleted, so a store raises its own. Return
    ///     null to record nothing and read <see cref="RowsAffected" /> instead. Default: null, which
    ///     records JasperFx's <see cref="ConcurrencyException" /> for the document type and id.
    /// </summary>
    public Func<IVersionCheckedDeletion, Exception?>? FailureFactory { get; set; }

    /// <inheritdoc />
    public OperationRole Role() => OperationRole.Deletion;

    /// <inheritdoc />
    public void ConfigureCommand(ICommandBuilder builder, IStorageSession session)
    {
        if (_statement.BindsTenant && TenantId is null)
        {
            throw new InvalidOperationException(
                $"{_statement.Table.QualifiedTableName} is conjoined, so a version-checked delete of {DocumentType.FullName} #{Id} needs a tenant id.");
        }

        var parameters = builder.AppendWithDbParameters(_statement.Sql, '?');

        parameters[0].Value = _rawId;
        parameters[1].Value = Expected;
        if (_statement.BindsTenant)
        {
            parameters[2].Value = TenantId;
        }

        if (Dialect is null)
        {
            // A command builder may have typed its placeholders already (Weasel's PostgreSQL builder
            // makes them text), so the value alone is not enough.
            foreach (var parameter in parameters)
            {
                typeByValue(parameter);
            }

            return;
        }

        Dialect.SetIdParameterType(parameters[0], RawIdSqlType ?? _rawId.GetType());
        Dialect.SetParameterType(parameters[1],
            Kind == ExpectedVersionKind.GuidVersion ? StorageColumnType.Guid : StorageColumnType.Long);
        if (_statement.BindsTenant)
        {
            Dialect.SetParameterType(parameters[2], StorageColumnType.String);
        }
    }

    private static void typeByValue(DbParameter parameter)
    {
        DbType? type = parameter.Value switch
        {
            Guid => DbType.Guid,
            long => DbType.Int64,
            int => DbType.Int32,
            short => DbType.Int16,
            string => DbType.String,
            _ => null
        };

        // Clear whatever the builder typed the placeholder as first: Npgsql keeps a placeholder's
        // NpgsqlDbType through a later DbType assignment.
        parameter.ResetDbType();
        if (type is { } dbType)
        {
            parameter.DbType = dbType;
        }
    }

    /// <inheritdoc />
    public async Task PostprocessAsync(DbDataReader reader, IList<Exception> exceptions, CancellationToken token)
    {
        var rows = 0;
        while (await reader.ReadAsync(token).ConfigureAwait(false))
        {
            rows++;
        }

        RowsAffected = rows;

        if (rows > 0)
        {
            return;
        }

        var failure = FailureFactory is null
            ? new ConcurrencyException(DocumentType, Id)
            : FailureFactory(this);

        if (failure is not null)
        {
            exceptions.Add(failure);
        }
    }
}
