using Shouldly;
using Weasel.Postgresql.Tables;
using Weasel.Postgresql.Tests.Tables.Indexes;
using Xunit;

namespace Weasel.Postgresql.Tests.Tables;

/// <summary>
///     weasel#973, the follow-ups to #969: create the index, read it back from PostgreSQL, and expect no
///     delta, as <c>detecting_table_deltas.no_delta_for_a_predicate_with_a_type_alias</c> does for #969's
///     aliases. Real changes of type or length are still an update.
/// </summary>
[Collection("cast_aliases_973")]
public class index_cast_alias_round_trips(): IndexDeltasDetectionContext("cast_aliases_973")
{
    [Theory]
    // Every type name in lower case, not only the renamed ones
    [InlineData("(data ->> 'number')::Integer > 10")]
    [InlineData("(data ->> 'number')::NUMERIC is not null")]
    // PostgreSQL prints timestamp and time with "without time zone"
    [InlineData("created_datetime::date::timestamp is not null")]
    [InlineData("created_datetime::timestamp(3) is not null")]
    [InlineData("created_datetime::time is not null")]
    [InlineData("created_datetime::time(3) is not null")]
    // float is double precision; float(p) is real up to 24 bits
    [InlineData("(data ->> 'number')::float is not null")]
    [InlineData("(data ->> 'number')::float(10) is not null")]
    [InlineData("(data ->> 'number')::float(30) is not null")]
    // A bare number compared with a float or numeric cast is printed with a cast of its own
    [InlineData("(data ->> 'number')::float8 > 1")]
    [InlineData("(data ->> 'number')::float8 > 1.5")]
    [InlineData("(data ->> 'number')::float > 1")]
    [InlineData("(data ->> 'number')::float4 > 2")]
    [InlineData("(data ->> 'number')::numeric > 1")]
    [InlineData("(data ->> 'number')::decimal(10,2) > 1")]
    // char(n) is printed as character(n), char as character(1), and a literal compared with it gets ::bpchar
    [InlineData("(data ->> 'code')::char(3) = 'abc'")]
    [InlineData("(data ->> 'code')::char = 'a'")]
    [InlineData("user_name::character(2) = 'ab'")]
    // A sized varchar cast on a literal keeps its length (GH-968 strips only the cast)
    [InlineData("'{a}'::varchar(10)[] is not null")]
    public async Task no_delta_for_a_predicate_with_a_type_alias(string predicate)
    {
        theTable.ModifyColumn("user_name").AddIndex(i => i.Predicate = predicate);

        await AssertNoDeltasAfterPatching();
    }

    [Theory]
    [InlineData("'{a}'::varchar(10)[] is not null", "'{a}'::varchar(20)[] is not null")]
    [InlineData("user_name::varchar(10) = 'abc'::varchar(10)", "user_name::varchar(10) = 'abc'::varchar(20)")]
    [InlineData("created_datetime::timestamp(3) is not null", "created_datetime::timestamp(6) is not null")]
    [InlineData("created_datetime::time is not null", "created_datetime::date::timestamp is not null")]
    [InlineData("(data ->> 'number')::float(10) is not null", "(data ->> 'number')::float(30) is not null")]
    [InlineData("(data ->> 'number')::float8 > 1", "(data ->> 'number')::float8 > 2")]
    [InlineData("(data ->> 'number')::numeric > 1", "(data ->> 'number')::numeric(10,2) > 1")]
    [InlineData("(data ->> 'code')::char(3) = 'abc'", "(data ->> 'code')::char(4) = 'abc'")]
    public async Task a_real_change_of_the_cast_is_an_update(string before, string after)
    {
        IndexDefinition index = null!;
        theTable.ModifyColumn("user_name").AddIndex(i =>
        {
            i.Predicate = before;
            index = i;
        });
        await AssertNoDeltasAfterPatching();

        index.Predicate = after;

        await AssertIndexUpdate(index.Name);
        await AssertNoDeltasAfterPatching();
    }

    // weasel#973, the cases #977 parked. PostgreSQL prints a negative number, or one it has to keep typed, as a
    // quoted literal with a cast: > -1 is > ('-1'::integer)::double precision, and 1e3 is ('1000'::numeric).
    [Theory]
    [InlineData("(data ->> 'number')::float8 > -1")]
    [InlineData("(data ->> 'number')::float8 > -1.5")]
    [InlineData("(data ->> 'number')::float4 > -1")]
    [InlineData("(data ->> 'number')::numeric > -1")]
    [InlineData("(data ->> 'number')::numeric > -1.5")]
    [InlineData("(data ->> 'number')::int > -1")]
    [InlineData("id > -2147483649")]
    [InlineData("(data ->> 'number')::numeric > '1'::integer")]
    // An exponent is printed as the plain number it stands for
    [InlineData("(data ->> 'number')::float8 > 1e3")]
    [InlineData("(data ->> 'number')::float8 > 1.5E-3")]
    [InlineData("(data ->> 'number')::float8 > 2.50e1")]
    [InlineData("(data ->> 'number')::numeric > 1e3")]
    public async Task no_delta_for_a_number_postgresql_prints_as_a_typed_literal(string predicate)
    {
        theTable.ModifyColumn("user_name").AddIndex(i => i.Predicate = predicate);

        await AssertNoDeltasAfterPatching();
    }

    // PostgreSQL prints '2020-01-01'::timestamp as '2020-01-01 00:00:00'::timestamp without time zone
    [Theory]
    [InlineData("created_datetime > '2020-01-01'::timestamp")]
    [InlineData("created_datetime > '2020-01-01 10:30'::timestamp")]
    [InlineData("created_datetime > '2020-01-01T10:30:00.500'::timestamp")]
    [InlineData("created_datetime > '2020-01-01 10:30:00.000'::timestamp")]
    [InlineData("created_datetime > '2020-01-01'::timestamp(3)")]
    [InlineData("created_datetime::time > '10:30'::time")]
    [InlineData("created_datetime > CAST('2020-01-01' AS timestamp)")]
    public async Task no_delta_for_a_date_or_time_literal(string predicate)
    {
        theTable.ModifyColumn("user_name").AddIndex(i => i.Predicate = predicate);

        await AssertNoDeltasAfterPatching();
    }

    // PostgreSQL prints a CAST(... as ...) as (...)::type, in a predicate and in an index column
    [Theory]
    [InlineData("CAST(data ->> 'number' AS int) > 10")]
    [InlineData("CAST(CAST(data ->> 'number' AS numeric) AS int) > 10")]
    public async Task no_delta_for_a_cast_call_in_a_predicate(string predicate)
    {
        theTable.ModifyColumn("user_name").AddIndex(i => i.Predicate = predicate);

        await AssertNoDeltasAfterPatching();
    }

    // A :: cast in an index column is read back by IndexDefinition.Parse as CAST(... as integer)
    [Theory]
    [InlineData("((data ->> 'number')::int)")]
    [InlineData("((data ->> 'number')::integer)")]
    [InlineData("((data ->> 'number')::bigint)")]
    [InlineData("((data ->> 'number')::float)")]
    [InlineData("((data ->> 'number')::numeric(10,2))")]
    public async Task no_delta_for_an_index_column_with_a_double_colon_cast(string column)
    {
        theTable.ModifyColumn("data").AddIndex(i => i.Columns = [column]);

        await AssertNoDeltasAfterPatching();
    }

    [Fact]
    public async Task no_delta_for_a_double_colon_cast_column_beside_a_plain_column()
    {
        theTable.ModifyColumn("data").AddIndex(i => i.Columns = ["user_name", "((data ->> 'number')::int)"]);

        await AssertNoDeltasAfterPatching();
    }

    [Theory]
    [InlineData("(data ->> 'number')::float8 > -1", "(data ->> 'number')::float8 > -2")]
    [InlineData("(data ->> 'number')::float8 > -1", "(data ->> 'number')::float8 > 1")]
    [InlineData("(data ->> 'number')::numeric > -1.5", "(data ->> 'number')::numeric > -1.25")]
    [InlineData("(data ->> 'number')::float8 > 1e3", "(data ->> 'number')::float8 > 1e4")]
    [InlineData("created_datetime > '2020-01-01'::timestamp", "created_datetime > '2020-01-02'::timestamp")]
    [InlineData("created_datetime > '2020-01-01 10:30'::timestamp", "created_datetime > '2020-01-01 10:31'::timestamp")]
    [InlineData("CAST(data ->> 'number' AS int) > 10", "CAST(data ->> 'number' AS bigint) > 10")]
    public async Task a_real_change_of_a_literal_or_cast_is_an_update(string before, string after)
    {
        IndexDefinition index = null!;
        theTable.ModifyColumn("user_name").AddIndex(i =>
        {
            i.Predicate = before;
            index = i;
        });
        await AssertNoDeltasAfterPatching();

        index.Predicate = after;

        await AssertIndexUpdate(index.Name);
        await AssertNoDeltasAfterPatching();
    }

    [Fact]
    public async Task a_real_change_of_a_double_colon_cast_column_is_an_update()
    {
        IndexDefinition index = null!;
        theTable.ModifyColumn("data").AddIndex(i =>
        {
            i.Name = "idx_people_cast_column";
            i.Columns = ["((data ->> 'number')::int)"];
            index = i;
        });
        await AssertNoDeltasAfterPatching();

        index.Columns = ["((data ->> 'number')::bigint)"];

        await AssertIndexUpdate(index.Name);
        await AssertNoDeltasAfterPatching();
    }
}
