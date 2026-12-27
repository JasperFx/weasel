using Shouldly;
using Xunit;

namespace Weasel.Postgresql.Tests.Tables;

/// <summary>
///     weasel#973: the follow-ups to #969's cast alias normalization, at the level of
///     <see cref="CastTypeAliases.Normalize" /> itself
/// </summary>
public class CastTypeAliasesTests
{
    [Theory]
    // Every matched type name is lower case, not only the ones the alias table renames
    [InlineData("(a)::Integer", "(a)::integer")]
    [InlineData("(a)::INTERVAL", "(a)::interval")]
    [InlineData("CAST(a AS Integer)", "CAST(a as integer)")]
    // PostgreSQL spells out the zone of a plain timestamp or time
    [InlineData("(a)::timestamp without time zone", "(a)::timestamp")]
    [InlineData("(a)::timestamp(3) without time zone", "(a)::timestamp(3)")]
    [InlineData("(a)::time without time zone", "(a)::time")]
    [InlineData("(a)::time(3) without time zone", "(a)::time(3)")]
    [InlineData("(a)::timestamp", "(a)::timestamp")]
    // float is double precision; float(p) is real up to 24 bits
    [InlineData("(a)::float", "(a)::double precision")]
    [InlineData("(a)::FLOAT", "(a)::double precision")]
    [InlineData("(a)::float(10)", "(a)::real")]
    [InlineData("(a)::float(24)", "(a)::real")]
    [InlineData("(a)::float(25)", "(a)::double precision")]
    // char(n) is character(n), and a char without a length is char(1)
    [InlineData("(a)::char(3)", "(a)::character(3)")]
    [InlineData("(a)::character(3)", "(a)::character(3)")]
    [InlineData("(a)::char", "(a)::character(1)")]
    [InlineData("(a)::bpchar", "(a)::bpchar")]
    [InlineData("(a)::\"char\"", "(a)::\"char\"")]
    // The cast PostgreSQL gives a bare number compared with a double precision or numeric expression
    [InlineData("a > (1)::double precision", "a > 1")]
    [InlineData("a > (1.5)::double precision", "a > 1.5")]
    [InlineData("a > (1)::numeric", "a > 1")]
    [InlineData("a > 1::float8", "a > 1")]
    // ...but not a sized cast, which can round, nor a cast on something that is not a bare number
    [InlineData("a > 1.555::numeric(10,2)", "a > 1.555::numeric(10,2)")]
    [InlineData("a > 1::float(10)", "a > 1::real")]
    [InlineData("a > 1::float4", "a > 1::real")]
    [InlineData("a > f(1)::double precision", "a > f(1)::double precision")]
    [InlineData("a > col1::numeric", "a > col1::numeric")]
    [InlineData("a > '1'::numeric", "a > '1'::numeric")]
    // The ::bpchar PostgreSQL gives a literal compared with a character(n) expression
    [InlineData("(a)::character(3) = 'abc'::bpchar", "(a)::character(3) = 'abc'")]
    [InlineData("a = 'it''s'::bpchar", "a = 'it''s'")]
    // A negative number, or one PostgreSQL keeps typed, is printed as a quoted literal with a cast
    [InlineData("a > ('-1'::integer)::double precision", "a > -1")]
    [InlineData("a > ('-1.5'::numeric)::double precision", "a > -1.5")]
    [InlineData("a > ('-1'::integer)::numeric", "a > -1")]
    [InlineData("a > '-1.5'::numeric", "a > -1.5")]
    [InlineData("a > '-1'::integer", "a > -1")]
    [InlineData("a > '-2147483649'::bigint", "a > -2147483649")]
    // ...but a quoted number keeps its cast where the bare number would be another type
    [InlineData("a > '1000'::numeric", "a > '1000'::numeric")]
    [InlineData("a > '5'::bigint", "a > '5'::bigint")]
    [InlineData("a > '5'::int8", "a > '5'::bigint")]
    [InlineData("a > '3000000000'::int8", "a > 3000000000")]
    [InlineData("a > '1'::smallint", "a > '1'::smallint")]
    [InlineData("a > '1.5'::decimal", "a > 1.5")]
    [InlineData("a > (-1)::double precision", "a > -1")]
    [InlineData("a > -1::float8", "a > -1")]
    // An exponent is a numeric constant, printed as PostgreSQL prints the number it stands for, with
    // the scale it gives that number: quoted when it has no decimal point, as the bare number is an integer
    [InlineData("a > 1e3", "a > '1000'::numeric")]
    [InlineData("a > 1E3", "a > '1000'::numeric")]
    [InlineData("a > 1.5e-3", "a > 0.0015")]
    [InlineData("a > 2.50e1", "a > 25.0")]
    [InlineData("a > 100e-2", "a > 1.00")]
    [InlineData("a > 0.5e1", "a > '5'::numeric")]
    [InlineData("a > 1e+3", "a > '1000'::numeric")]
    [InlineData("a > -1e3", "a > '-1000'::numeric")]
    [InlineData("a > -2.5e-1", "a > -0.25")]
    [InlineData("a > 1e99999999999", "a > 1e99999999999")]
    [InlineData("a > ('1000'::numeric)::double precision", "a > '1000'::numeric")]
    [InlineData("a > (0.0015)::double precision", "a > 0.0015")]
    // ...but not inside a name or a quoted literal, nor a quoted number with any other cast
    [InlineData("col1e3 > 1", "col1e3 > 1")]
    [InlineData("a = '1e3'", "a = '1e3'")]
    [InlineData("a = '-1'::text", "a = '-1'::text")]
    [InlineData("a = 'x''-1'::integer", "a = 'x''-1'::integer")]
    // A plain timestamp or time literal in ISO form is written the way PostgreSQL prints it
    [InlineData("a > '2020-01-01'::timestamp", "a > '2020-01-01 00:00:00'::timestamp")]
    [InlineData("a > '2020-01-01 10:30'::timestamp", "a > '2020-01-01 10:30:00'::timestamp")]
    [InlineData("a > '2020-01-01T10:30:00.500'::timestamp", "a > '2020-01-01 10:30:00.5'::timestamp")]
    [InlineData("a > '2020-01-01 10:30:00.000'::timestamp", "a > '2020-01-01 10:30:00'::timestamp")]
    [InlineData("a > '2020-01-01 00:00:00'::timestamp without time zone", "a > '2020-01-01 00:00:00'::timestamp")]
    [InlineData("a > '2020-01-01'::timestamp(3)", "a > '2020-01-01 00:00:00'::timestamp(3)")]
    [InlineData("a > '10:30'::time", "a > '10:30:00'::time")]
    [InlineData("a > '10:30:00'::time without time zone", "a > '10:30:00'::time")]
    // ...but not one with a time zone, which PostgreSQL prints in the session's zone
    [InlineData("a > '2020-01-01'::timestamptz", "a > '2020-01-01'::timestamptz")]
    [InlineData("a > '2020-01-01'::timestamp with time zone", "a > '2020-01-01'::timestamptz")]
    [InlineData("a > '2020-01-01 10:30+02'::timestamp", "a > '2020-01-01 10:30+02'::timestamp")]
    [InlineData("a > '2020-01-01'::date", "a > '2020-01-01'::date")]
    public void normalizes(string sql, string expected)
    {
        CastTypeAliases.Normalize(sql).ShouldBe(expected);
    }

    [Theory]
    [InlineData("(a)::timestamp", "(a)::timestamptz")]
    [InlineData("(a)::time", "(a)::timetz")]
    [InlineData("(a)::char(3)", "(a)::char(4)")]
    [InlineData("(a)::float(10)", "(a)::float(30)")]
    [InlineData("a > (1)::double precision", "a > 2")]
    [InlineData("a > 1::numeric(10,2)", "a > 1::numeric(10,3)")]
    [InlineData("'x'::varchar(10)", "'x'::varchar(20)")]
    [InlineData("a > ('-1'::integer)::double precision", "a > -2")]
    [InlineData("a > ('-1'::integer)::double precision", "a > 1")]
    [InlineData("a > 1e3", "a > 1e4")]
    [InlineData("a > 1e3", "a > 1000.0")]
    [InlineData("a > 1e3", "a > 1000")]
    [InlineData("a > '1000'::numeric", "a > 1000")]
    [InlineData("a > '2020-01-01'::timestamp", "a > '2020-01-02'::timestamp")]
    [InlineData("a > '2020-01-01'::timestamp", "a > '2020-01-01'::timestamptz")]
    [InlineData("a > '10:30'::time", "a > '10:31'::time")]
    public void different_casts_stay_different(string first, string second)
    {
        CastTypeAliases.Normalize(first).ShouldNotBe(CastTypeAliases.Normalize(second));
    }

    // A CAST(... as ...) call is written as the (...)::type PostgreSQL prints it back as
    [Theory]
    [InlineData("CAST(a as integer)", "(a)::integer")]
    [InlineData("cast(data ->> 'n' AS int) > 1", "(data ->> 'n')::int > 1")]
    [InlineData("CAST(CAST(a AS numeric) AS int)", "((a)::numeric)::int")]
    [InlineData("CAST(a as numeric(10, 2))", "(a)::numeric(10, 2)")]
    // IndexDefinition.Parse splits a column at its commas, which leaves numeric(10,2) as numeric(10), 2
    [InlineData("btree (CAST(a as numeric(10), 2)));", "btree ((a)::numeric(10,2)));")]
    [InlineData("CAST(a as int, b)", "CAST(a as int, b)")]
    [InlineData("CAST(f(a, b) as int), b", "(f(a, b))::int, b")]
    [InlineData("CAST('2020-01-01' AS timestamp)", "'2020-01-01'::timestamp")]
    [InlineData("CAST ('it''s' as text)", "'it''s'::text")]
    // ...and nothing else: a name ending in cast, a quoted CAST(, an unbalanced CAST
    [InlineData("forecast(a as b)", "forecast(a as b)")]
    [InlineData("a = 'CAST(x as int)'", "a = 'CAST(x as int)'")]
    [InlineData("CAST(a as numeric(10", "CAST(a as numeric(10")]
    [InlineData("CAST(a)", "CAST(a)")]
    public void rewrites_cast_calls(string sql, string expected)
    {
        CastTypeAliases.RewriteCastCalls(sql).ShouldBe(expected);
    }
}
