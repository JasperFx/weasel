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

    // PostgreSQL prints a negative number as ('-1'::integer)::double precision
    [Fact(Skip = "Needs design: #973")]
    public async Task no_delta_for_a_negative_number_compared_with_a_float_cast()
    {
        theTable.ModifyColumn("user_name").AddIndex(i => i.Predicate = "(data ->> 'number')::float8 > -1");

        await AssertNoDeltasAfterPatching();
    }

    // PostgreSQL prints 1e3 as ('1000'::numeric)::double precision, rewriting the literal
    [Fact(Skip = "Needs design: #973")]
    public async Task no_delta_for_an_exponent_literal_compared_with_a_float_cast()
    {
        theTable.ModifyColumn("user_name").AddIndex(i => i.Predicate = "(data ->> 'number')::float8 > 1e3");

        await AssertNoDeltasAfterPatching();
    }

    // PostgreSQL prints '2020-01-01'::timestamp as '2020-01-01 00:00:00'::timestamp without time zone,
    // rewriting the literal's text
    [Fact(Skip = "Needs design: #973")]
    public async Task no_delta_for_a_timestamp_literal()
    {
        theTable.ModifyColumn("user_name").AddIndex(i => i.Predicate = "created_datetime > '2020-01-01'::timestamp");

        await AssertNoDeltasAfterPatching();
    }

    // A :: cast in an index column is read back as CAST(... as integer) by IndexDefinition.Parse, while the
    // declared column keeps its ::int, so the two never compare equal. CAST(... as int) columns already work.
    [Fact(Skip = "Needs design: #973")]
    public async Task no_delta_for_an_index_column_with_a_double_colon_cast()
    {
        theTable.ModifyColumn("data").AddIndex(i => i.Columns = ["((data ->> 'number')::int)"]);

        await AssertNoDeltasAfterPatching();
    }
}
