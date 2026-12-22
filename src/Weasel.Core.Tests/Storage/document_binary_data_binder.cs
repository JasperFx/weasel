using System;
using System.Data;
using Microsoft.Data.Sqlite;
using NSubstitute;
using Shouldly;
using Weasel.Storage;
using Xunit;

namespace Weasel.Core.Tests.StorageHelpers;

/// <summary>
///     weasel#956: <see cref="DocumentBinaryDataBinder{TDoc}" />, lifted from the identical copies in Marten
///     (marten#6351), Polecat (polecat#1244) and Fisher (fisher#784). The stores' own suites cover it against their
///     databases; this pins the store-neutral contract.
/// </summary>
public class document_binary_data_binder
{
    private readonly IStorageDialect theDialect = Substitute.For<IStorageDialect>();
    private readonly IStorageSession theSession = Substitute.For<IStorageSession>();
    private readonly DocumentBinaryDataBinder<BinaryFile> theBinder;

    public document_binary_data_binder()
    {
        theBinder = new DocumentBinaryDataBinder<BinaryFile>("mt_binary", theDialect);
    }

    [Fact]
    public void the_column_is_a_bound_parameter()
    {
        theBinder.ColumnName.ShouldBe("mt_binary");
        theBinder.ValueSql.ShouldBe("?");
        ((IDocumentMetadataBinder<BinaryFile>)theBinder).IsServerSide.ShouldBeFalse();
    }

    [Fact]
    public void binds_the_payload_as_binary()
    {
        var parameter = new SqliteParameter();
        byte[] payload = [1, 2, 3];

        theBinder.BindParameter(parameter, new BinaryFile { BinaryData = payload }, theSession);

        theDialect.Received(1).SetParameterType(parameter, StorageColumnType.Binary);
        parameter.Value.ShouldBeSameAs(payload);
    }

    [Fact]
    public void binds_a_null_payload_as_db_null()
    {
        var parameter = new SqliteParameter();

        theBinder.BindParameter(parameter, new BinaryFile(), theSession);

        theDialect.Received(1).SetParameterType(parameter, StorageColumnType.Binary);
        parameter.Value.ShouldBe(DBNull.Value);
    }

    [Fact]
    public void reads_the_payload_back_onto_the_document()
    {
        using var reader = readerOver([4, 5, 6]);
        var document = new BinaryFile();

        theBinder.Apply(reader, 0, document, theSession);

        document.BinaryData.ShouldBe(new byte[] { 4, 5, 6 });
    }

    [Fact]
    public void a_null_column_reads_back_as_null_whatever_the_document_started_with()
    {
        using var reader = readerOver(null);
        var document = new BinaryFile { BinaryData = [9, 9] };

        theBinder.Apply(reader, 0, document, theSession);

        document.BinaryData.ShouldBeNull();
    }

    [Fact]
    public void an_empty_payload_reads_back_empty_not_null()
    {
        using var reader = readerOver([]);
        var document = new BinaryFile();

        theBinder.Apply(reader, 0, document, theSession);

        document.BinaryData.ShouldBe(Array.Empty<byte>());
    }

    [Fact]
    public void bulk_value_carries_the_payload_as_binary()
    {
        byte[] payload = [7, 8];

        var value = theBinder.GetBulkValue(new BinaryFile { BinaryData = payload });

        value.Type.ShouldBe(StorageColumnType.Binary);
        value.Value.ShouldBeSameAs(payload);
    }

    [Fact]
    public void bulk_value_of_no_payload_is_a_typed_null()
    {
        var value = theBinder.GetBulkValue(new BinaryFile());

        value.Type.ShouldBe(StorageColumnType.Binary);
        value.Value.ShouldBe(DBNull.Value);
    }

    private static DataTableReader readerOver(byte[]? payload)
    {
        var table = new DataTable();
        table.Columns.Add("mt_binary", typeof(byte[]));
        table.Rows.Add(payload is null ? DBNull.Value : payload);

        var reader = table.CreateDataReader();
        reader.Read().ShouldBeTrue();
        return reader;
    }
}
