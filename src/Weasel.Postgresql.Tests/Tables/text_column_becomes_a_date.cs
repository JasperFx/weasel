using Npgsql;
using Shouldly;
using Weasel.Core;
using Weasel.Postgresql.Tables;
using Xunit;

namespace Weasel.Postgresql.Tests.Tables;

/// <summary>
///     weasel#951: a column that held ISO dates as text becomes a <c>date</c> column -- a DCB tag or id a store
///     kept as a string before it moved to DateOnly. Postgres has no assignment cast from text to date, so the
///     delta has to say how to convert.
/// </summary>
[Collection("text_to_date")]
public class text_column_becomes_a_date: IntegrationContext
{
    public text_column_becomes_a_date(): base("text_to_date")
    {
    }

    public override ValueTask InitializeAsync() => new(ResetSchema());

    [Theory]
    [InlineData("text")]
    [InlineData("varchar")]
    [InlineData("varchar(100)")]
    public async Task the_delta_converts_the_existing_values(string textType)
    {
        var before = new Table("text_to_date.days");
        before.AddColumn<int>("id").AsPrimaryKey();
        before.AddColumn("value", textType);
        await CreateSchemaObjectInDatabase(before);

        await theConnection.CreateCommand(
                "insert into text_to_date.days (id, value) values (1, '2026-12-25'), (2, '2027-01-01')")
            .ExecuteNonQueryAsync(TestContext.Current.CancellationToken);

        var after = new Table("text_to_date.days");
        after.AddColumn<int>("id").AsPrimaryKey();
        after.AddColumn<DateOnly>("value");
        after.ColumnFor("value")!.Type.ShouldBe("date");

        var delta = await after.FindDeltaAsync(theConnection);
        delta.Difference.ShouldBe(SchemaPatchDifference.Update);

        var writer = new StringWriter();
        delta.WriteUpdate(new PostgresqlMigrator(), writer);
        writer.ToString().ShouldContain("using value::date");

        await after.ApplyChangesAsync(theConnection);
        (await after.FindDeltaAsync(theConnection)).HasChanges().ShouldBeFalse();

        await using var cmd = new NpgsqlCommand("select value from text_to_date.days order by id", theConnection);
        await using var reader = await cmd.ExecuteReaderAsync(TestContext.Current.CancellationToken);
        var values = new List<DateOnly>();
        while (await reader.ReadAsync(TestContext.Current.CancellationToken))
        {
            values.Add(await reader.GetFieldValueAsync<DateOnly>(0, TestContext.Current.CancellationToken));
        }

        values.ShouldBe([new DateOnly(2026, 12, 25), new DateOnly(2027, 1, 1)]);
    }

    [Fact]
    public void other_column_type_changes_render_as_they_always_have()
    {
        var table = new Table("text_to_date.days");
        var expected = new TableColumn("value", "bigint");
        var actual = new TableColumn("value", "integer");

        expected.AlterColumnTypeSql(table, actual)
            .ShouldBe("alter table text_to_date.days alter column value type bigint;");
    }
}
