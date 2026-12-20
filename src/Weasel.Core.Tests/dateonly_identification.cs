using System.Globalization;
using System.Reflection;
using JasperFx.Core;
using JasperFx.Core.Reflection;
using Shouldly;
using Weasel.Core.Identity;
using Weasel.Core.Sequences;
using Weasel.Storage;
using Xunit;

namespace Weasel.Core.Tests;

/// <summary>
///     weasel#951: DateOnly document ids, raw and inside a strong-typed wrapper. Always assigned: nothing
///     generates one, and <c>default(DateOnly)</c> is refused as "not assigned".
/// </summary>
public class dateonly_identification
{
    private static readonly DateOnly Christmas = new(2026, 12, 25);

    private readonly ISequenceSource theSequences = new NoSequences();

    public static TheoryData<string> Strategies() => new() { "raw", "generic wrapper", "reflected wrapper" };

    [Fact]
    public void the_storage_vocabulary_has_a_date()
    {
        // Appended, so the members a dialect already switches on keep their values.
        ((int)StorageColumnType.Date).ShouldBe((int)StorageColumnType.Binary + 1);
    }

    [Fact]
    public void a_raw_dateonly_id_is_built_from_runtime_types()
    {
        Identifications.ForAssignedDateOnly(typeof(DayDoc), IdMemberOf<DayDoc>())
            .ShouldBeOfType<DateOnlyIdentification<DayDoc>>();
    }

    [Fact]
    public void a_dateonly_wrapper_is_built_from_runtime_types()
    {
        Identifications.ForValueType(typeof(BookingDayDoc), IdMemberOf<BookingDayDoc>(),
                ValueTypeInfo.ForType(typeof(BookingDay)), typeof(BookingDayDoc))
            .ShouldBeOfType<ValueTypeIdentification<BookingDayDoc, BookingDay, DateOnly>>();
    }

    [Theory]
    [MemberData(nameof(Strategies))]
    public void an_assigned_id_is_kept(string strategy)
    {
        var (identification, document) = Build(strategy, Christmas);

        var id = identification.AssignIfMissing(document, theSequences);

        identification.ToRawSqlValue(id).ShouldBe(Christmas);
        identification.ToRawSqlValue(identification.Identity(document)).ShouldBe(Christmas);
    }

    [Theory]
    [MemberData(nameof(Strategies))]
    public void a_default_id_is_refused_rather_than_generated(string strategy)
    {
        var (identification, document) = Build(strategy, default);

        var refusal = Should.Throw<InvalidOperationException>(() =>
            identification.AssignIfMissing(document, theSequences));

        refusal.Message.ShouldContain("assigned DateOnly ids");
        refusal.Message.ShouldContain(document.GetType().Name);
    }

    [Theory]
    [MemberData(nameof(Strategies))]
    public void binds_as_a_dateonly(string strategy)
    {
        Build(strategy, Christmas).Identification.RawSqlType.ShouldBe(typeof(DateOnly));
    }

    /// <summary>
    ///     What the providers hand a date column out as through <c>GetValue</c>: a DateOnly, a DateTime (Npgsql,
    ///     SqlClient, MySqlConnector) or the yyyy-MM-dd text SQLite stored.
    /// </summary>
    public static TheoryData<string, object> ColumnValues()
    {
        var data = new TheoryData<string, object>();
        foreach (var strategy in new[] { "raw", "generic wrapper", "reflected wrapper" })
        {
            data.Add(strategy, Christmas);
            data.Add(strategy, new DateTime(2026, 12, 25));
            data.Add(strategy, "2026-12-25");
        }

        return data;
    }

    [Theory]
    [MemberData(nameof(ColumnValues))]
    public void reads_back_whatever_the_provider_hands_a_date_out_as(string strategy, object columnValue)
    {
        var identification = Build(strategy, Christmas).Identification;

        var id = identification.ReadIdFromReader(new GetValueOnlyReader(columnValue), 0);

        identification.ToRawSqlValue(id).ShouldBe(Christmas);
    }

    [Theory]
    [InlineData("fa-IR")]
    [InlineData("th-TH")]
    [InlineData("de-DE")]
    public void text_is_read_invariantly_whatever_the_culture(string culture)
    {
        var before = CultureInfo.CurrentCulture;
        try
        {
            CultureInfo.CurrentCulture = new CultureInfo(culture);

            new DateOnlyIdentification<DayDoc>(IdMemberOf<DayDoc>())
                .ReadIdFromReader(new GetValueOnlyReader("2026-12-25"), 0)
                .ShouldBe(Christmas);
        }
        finally
        {
            CultureInfo.CurrentCulture = before;
        }
    }

    [Fact]
    public void text_that_is_not_the_canonical_form_is_refused()
    {
        Should.Throw<FormatException>(() =>
            new DateOnlyIdentification<DayDoc>(IdMemberOf<DayDoc>())
                .ReadIdFromReader(new GetValueOnlyReader("12/25/2026"), 0));
    }

    private (IIdentification Identification, object Document) Build(string strategy, DateOnly id) => strategy switch
    {
        "raw" => (new DateOnlyIdentification<DayDoc>(IdMemberOf<DayDoc>()), new DayDoc { Id = id }),
        "generic wrapper" => (new ValueTypeIdentification<BookingDayDoc, BookingDay, DateOnly>(
            IdMemberOf<BookingDayDoc>(), ValueTypeInfo.ForType(typeof(BookingDay)), typeof(BookingDayDoc)),
            new BookingDayDoc { Id = new BookingDay(id) }),
        _ => (new ReflectedValueTypeIdentification(typeof(BookingDayDoc), IdMemberOf<BookingDayDoc>(),
                ValueTypeInfo.ForType(typeof(BookingDay)), typeof(BookingDayDoc), SequentialGuid.PostgresOrder),
            new BookingDayDoc { Id = new BookingDay(id) })
    };

    private static MemberInfo IdMemberOf<T>() => typeof(T).GetProperty("Id")!;

    public readonly record struct BookingDay(DateOnly Value);

    public class DayDoc
    {
        public DateOnly Id { get; set; }
    }

    public class BookingDayDoc
    {
        public BookingDay Id { get; set; }
    }

    private sealed class NoSequences: ISequenceSource
    {
        public ISequence SequenceFor(Type documentType) =>
            throw new InvalidOperationException("A DateOnly id never draws on a sequence.");
    }

    /// <summary>A reader that, like a real provider, answers GetValue with the column's own CLR type.</summary>
    private sealed class GetValueOnlyReader(object value): System.Data.Common.DbDataReader
    {
        public override T GetFieldValue<T>(int ordinal) => (T)value;
        public override object GetValue(int ordinal) => value;
        public override int FieldCount => 1;
        public override bool HasRows => true;
        public override bool IsClosed => false;
        public override int RecordsAffected => 0;
        public override int Depth => 0;
        public override object this[int ordinal] => value;
        public override object this[string name] => value;
        public override bool Read() => true;
        public override bool NextResult() => false;
        public override bool IsDBNull(int ordinal) => false;
        public override Type GetFieldType(int ordinal) => value.GetType();
        public override string GetName(int ordinal) => "id";
        public override int GetOrdinal(string name) => 0;
        public override string GetDataTypeName(int ordinal) => value.GetType().Name;
        public override System.Collections.IEnumerator GetEnumerator() => throw new NotSupportedException();
        public override bool GetBoolean(int ordinal) => throw new NotSupportedException();
        public override byte GetByte(int ordinal) => throw new NotSupportedException();
        public override long GetBytes(int ordinal, long dataOffset, byte[]? buffer, int bufferOffset, int length) =>
            throw new NotSupportedException();
        public override char GetChar(int ordinal) => throw new NotSupportedException();
        public override long GetChars(int ordinal, long dataOffset, char[]? buffer, int bufferOffset, int length) =>
            throw new NotSupportedException();
        public override DateTime GetDateTime(int ordinal) => throw new NotSupportedException();
        public override decimal GetDecimal(int ordinal) => throw new NotSupportedException();
        public override double GetDouble(int ordinal) => throw new NotSupportedException();
        public override float GetFloat(int ordinal) => throw new NotSupportedException();
        public override Guid GetGuid(int ordinal) => throw new NotSupportedException();
        public override short GetInt16(int ordinal) => throw new NotSupportedException();
        public override int GetInt32(int ordinal) => throw new NotSupportedException();
        public override long GetInt64(int ordinal) => throw new NotSupportedException();
        public override string GetString(int ordinal) => throw new NotSupportedException();
        public override int GetValues(object[] values) => throw new NotSupportedException();
    }
}
