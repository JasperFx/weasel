#nullable enable
using System;
using System.Data.Common;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Weasel.Storage.Metadata;

namespace Weasel.Storage;

/// <summary>
/// W3 spike (M9): <see cref="IDocumentMetadataBinder{TDoc}"/> for the
/// <c>mt_deleted</c> column on a soft-delete mapping. Each write resets
/// the flag to <c>false</c> — saving a previously soft-deleted document
/// undeletes it. Matches the codegen path's
/// <c>UpsertFunction</c> behavior (the column appears in both the
/// INSERT VALUES list and the ON CONFLICT DO UPDATE SET clause).
/// </summary>
/// <remarks>
/// Read path: if the document declares an <c>[SoftDeleted]</c>-annotated
/// member, the loaded boolean is projected onto it. Otherwise the
/// column is in the table but absent from the SELECT projection.
/// </remarks>
public sealed class DocumentSoftDeletedBinder<TDoc>: IDocumentMetadataBinder<TDoc>
    where TDoc : notnull
{
    private readonly Action<TDoc, bool>? _setter;

    private readonly IStorageDialect _dialect;

    public DocumentSoftDeletedBinder(string columnName, IStorageDialect dialect, MemberInfo? member)
    {
        ColumnName = columnName;
        _dialect = dialect;
        if (member is not null)
        {
            _setter = MetadataMemberSetter.For<TDoc, bool>(member);
        }
    }

    public string ColumnName { get; }

    public string ValueSql => "?";

    public void BindParameter(DbParameter parameter, TDoc document, IStorageSession session)
    {
        parameter.Value = false;
        _dialect.SetParameterType(parameter, StorageColumnType.Boolean);
    }

    public void Apply(DbDataReader reader, int columnOrdinal, TDoc document, IStorageSession session)
    {
        if (_setter is null) return;
        if (reader.IsDBNull(columnOrdinal)) return;

        var value = reader.GetFieldValue<bool>(columnOrdinal);
        _setter(document, value);
    }

    public BulkColumnValue GetBulkValue(TDoc document)
        => new(false, StorageColumnType.Boolean);
}
