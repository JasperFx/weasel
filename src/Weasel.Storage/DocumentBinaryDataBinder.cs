#nullable enable
using System;
using System.Data.Common;
using JasperFx;

namespace Weasel.Storage;

/// <summary>
///     The <see cref="IDocumentMetadataBinder{TDoc}" /> for the binary payload column of a document that implements
///     <see cref="IBinaryDocument" /> (weasel#956, from marten#6351). Writes <see cref="IBinaryDocument.BinaryData" />
///     to the column on every insert, update, upsert, overwrite and bulk load, and puts the column's bytes back on the
///     document after the selector has deserialized the JSON.
/// </summary>
/// <remarks>
///     <para>
///         Shared by Marten (<c>mt_binary bytea</c>), Polecat (<c>binary_data varbinary(max)</c>) and Fisher
///         (<c>binary_data BLOB</c>). Only the parameter type is provider-specific, and it goes through
///         <see cref="IStorageDialect.SetParameterType" />'s <see cref="StorageColumnType.Binary" /> arm, so nothing
///         here depends on a driver. The column's name and DDL stay with each store.
///     </para>
///     <para>
///         The parameter is bound without a size. SqlClient sizes an unsized <c>varbinary</c> parameter from its value
///         and sends anything over 8000 bytes as <c>varbinary(max)</c>, so the column's whole range binds there too.
///     </para>
/// </remarks>
public sealed class DocumentBinaryDataBinder<TDoc>: IDocumentMetadataBinder<TDoc>
    where TDoc : notnull
{
    private readonly IStorageDialect _dialect;

    public DocumentBinaryDataBinder(string columnName, IStorageDialect dialect)
    {
        ColumnName = columnName ?? throw new ArgumentNullException(nameof(columnName));
        _dialect = dialect ?? throw new ArgumentNullException(nameof(dialect));
    }

    public string ColumnName { get; }

    public string ValueSql => "?";

    public void BindParameter(DbParameter parameter, TDoc document, IStorageSession session)
    {
        _dialect.SetParameterType(parameter, StorageColumnType.Binary);
        parameter.Value = (object?)((IBinaryDocument)document).BinaryData ?? DBNull.Value;
    }

    public void Apply(DbDataReader reader, int columnOrdinal, TDoc document, IStorageSession session)
    {
        // Assigned either way, so a document whose stored payload is NULL reads back with null rather than with
        // whatever a constructor or initializer put there.
        ((IBinaryDocument)document).BinaryData = reader.IsDBNull(columnOrdinal)
            ? null
            : reader.GetFieldValue<byte[]>(columnOrdinal);
    }

    public BulkColumnValue GetBulkValue(TDoc document)
    {
        var bytes = ((IBinaryDocument)document).BinaryData;
        return bytes is null
            ? BulkColumnValue.TypedNull(StorageColumnType.Binary)
            : new BulkColumnValue(bytes, StorageColumnType.Binary);
    }
}
