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
    public void different_casts_stay_different(string first, string second)
    {
        CastTypeAliases.Normalize(first).ShouldNotBe(CastTypeAliases.Normalize(second));
    }
}
