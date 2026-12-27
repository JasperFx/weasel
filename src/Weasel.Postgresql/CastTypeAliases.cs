using System.Numerics;
using System.Text;
using System.Text.RegularExpressions;

namespace Weasel.Postgresql;

/// <summary>
///     Gives a type one spelling in the casts of an expression. PostgreSQL prints its own name for
///     a type back, so a declared ::int is read from the database as ::integer (weasel#965).
/// </summary>
internal static partial class CastTypeAliases
{
    private static readonly Dictionary<string, string> Names = new(StringComparer.OrdinalIgnoreCase)
    {
        ["int2"] = "smallint",
        ["int"] = "integer",
        ["int4"] = "integer",
        ["int8"] = "bigint",
        ["bool"] = "boolean",
        ["float4"] = "real",
        ["float8"] = "double precision",
        ["decimal"] = "numeric",
        ["numeric"] = "numeric",
        ["character varying"] = "varchar",
        ["timestamp with time zone"] = "timestamptz",
        ["time with time zone"] = "timetz",
        // weasel#973: PostgreSQL prints a plain timestamp or time with its zone spelled out
        ["timestamp without time zone"] = "timestamp",
        ["time without time zone"] = "time"
    };

    // Quoted literals and identifiers are matched first, so that nothing inside them is. The word
    // after a cast is taken whole, which keeps int apart from integer, interval and int8. PostgreSQL
    // prints the precision of a time type in the middle of its name: timestamp(3) with time zone.
    //
    // weasel#973 adds two shapes ahead of those. PostgreSQL gives a bare number compared with a
    // double precision or numeric expression a cast of its own, (1)::double precision, and a literal
    // compared with a character(n) expression a ::bpchar. Neither changes the value, so both come off.
    // A sized cast (numeric(10,2), float(10)) can round, so it stays. The number may be signed, or a
    // quoted number that LiteralRegex left typed, ('1000'::numeric)::double precision.
    [GeneratedRegex(
        """
        (?<![\w$.'"])(?<open>\()?(?<number>-?\d+(?:\.\d+)?|'-?\d+(?:\.\d+)?'::(?:numeric|bigint|smallint))(?(open)\))
          \s?::\s?(?:double\sprecision|float8|float|numeric|decimal)\b(?!\s?\()
        | (?<literal>'(?:[^']|'')*')\s?::\s?bpchar\b(?!\s?\()
        | '(?:[^']|'')*' | "(?:[^"]|"")*"
        | (?<cast>\s?::\s?|\bas\s)
          (?: (?<name>timestamp|time)\s?(?<size>\(\d+\))?(?<zone>\swith(?:out)?\stime\szone)\b
            | (?<name>character\svarying|[\w$]+)(?:\s?(?<size>\([\d\s,-]+\)))? )
        | \b(?<name>character\svarying)\b
        """,
        RegexOptions.IgnoreCase | RegexOptions.CultureInvariant | RegexOptions.IgnorePatternWhitespace)]
    private static partial Regex CastRegex();

    // weasel#973: literals PostgreSQL prints in a form of its own, matched ahead of CastRegex.
    //
    // - A quoted number with an integer, bigint or numeric cast. PostgreSQL prints a constant that would not
    //   read back as the same type without a cast that way: a negative integer is '-1'::integer, and an
    //   integer-valued numeric is '1000'::numeric. The cast comes off only where the bare number has the
    //   same type (NumberLiteral), so '1000'::numeric, which is not the integer 1000, keeps it.
    // - A number with an exponent, which is a numeric constant: PostgreSQL prints 1e3 as '1000'::numeric
    //   and 2.50e1 as 25.0.
    // - A plain timestamp or time literal in ISO form: PostgreSQL prints '2020-01-01'::timestamp as
    //   '2020-01-01 00:00:00'::timestamp without time zone. One with a time zone is printed in the
    //   session's zone, so it is left alone, as is any form that is not ISO.
    [GeneratedRegex(
        """
        '(?<quoted>-?\d+(?:\.\d+)?)'\s?::\s?(?<type>integer|int4|int|bigint|int8|smallint|int2|numeric|decimal)\b(?!\s?\()
        | (?<![\w$.'"])(?<mantissa>-?\d+(?:\.\d+)?)e(?<exponent>[+-]?\d+)(?![\w.])
        | '(?<date>\d{4}-\d{2}-\d{2})(?:[\sT](?<clock>\d{2}:\d{2}(?::\d{2}(?:\.\d{1,6})?)?))?'
          (?=\s?::\s?timestamp\b(?>(?:\s?\(\d+\))?)(?!\swith\s))
        | '(?<clock>\d{2}:\d{2}(?::\d{2}(?:\.\d{1,6})?)?)'
          (?=\s?::\s?time\b(?>(?:\s?\(\d+\))?)(?!\swith\s))
        | '(?:[^']|'')*' | "(?:[^"]|"")*"
        """,
        RegexOptions.IgnoreCase | RegexOptions.CultureInvariant | RegexOptions.IgnorePatternWhitespace)]
    private static partial Regex LiteralRegex();

    /// <summary>
    ///     Expects runs of whitespace to be collapsed to a single space already
    /// </summary>
    public static string Normalize(string sql)
    {
        sql = LiteralRegex().Replace(sql, match =>
        {
            if (match.Groups["quoted"].Success)
            {
                return NumberLiteral(match.Groups["quoted"].Value, match.Groups["type"].Value);
            }

            if (match.Groups["mantissa"].Success)
            {
                // An absurd exponent is compared as written rather than expanded
                if (!int.TryParse(match.Groups["exponent"].Value, out var exponent) || Math.Abs(exponent) > 1000)
                {
                    return match.Value;
                }

                return NumberLiteral(ExpandExponent(match.Groups["mantissa"].Value, exponent), "numeric");
            }

            if (match.Groups["clock"].Success || match.Groups["date"].Success)
            {
                var clock = match.Groups["clock"].Success ? formatClock(match.Groups["clock"].Value) : "00:00:00";
                return match.Groups["date"].Success
                    ? $"'{match.Groups["date"].Value} {clock}'"
                    : $"'{clock}'";
            }

            return match.Value;
        });

        return CastRegex().Replace(sql, match =>
        {
            if (match.Groups["number"].Success)
            {
                return match.Groups["number"].Value;
            }

            if (match.Groups["literal"].Success)
            {
                return match.Groups["literal"].Value;
            }

            var name = match.Groups["name"].Value + match.Groups["zone"].Value;
            if (name == "")
            {
                return match.Value;
            }

            // weasel#973: PostgreSQL prints every type name in lower case, not only the ones it renames
            var type = Names.TryGetValue(name, out var alias) ? alias : name.ToLowerInvariant();
            var cast = match.Groups["cast"].Value;
            cast = cast.Contains("::") ? "::" : cast.ToLowerInvariant();

            var size = match.Groups["size"].Value.Replace(" ", "");

            switch (type)
            {
                // PostgreSQL prints decimal(10) as numeric(10,0). A comma after CAST(... as numeric(10)
                // is the rest of a numeric(10,2) that IndexDefinition.Parse split into two columns.
                case "numeric" when size != "" && !size.Contains(',')
                                    && (cast == "::" || !sql.AsSpan(match.Index + match.Length).StartsWith(",")):
                    size = size.Replace(")", ",0)");
                    break;

                // weasel#973: float is double precision, and float(p) is real up to 24 bits of precision
                case "float":
                    type = size != "" && int.TryParse(size.Trim('(', ')'), out var precision) && precision <= 24
                        ? "real"
                        : "double precision";
                    size = "";
                    break;

                // weasel#973: char(n) is printed as character(n), and a char without a length is char(1)
                case "char" or "character":
                    type = "character";
                    if (size == "")
                    {
                        size = "(1)";
                    }

                    break;
            }

            return cast + type + size;
        });
    }

    /// <summary>
    ///     A number constant written the way PostgreSQL prints it: bare where the bare number reads back
    ///     as the same type, otherwise quoted with its type
    /// </summary>
    internal static string NumberLiteral(string number, string type)
    {
        type = type.ToLowerInvariant() switch
        {
            "int" or "int4" => "integer",
            "int8" => "bigint",
            "int2" => "smallint",
            "decimal" => "numeric",
            var other => other
        };

        var bare = type switch
        {
            // A bare integer is an integer while it fits in four bytes, and a bigint beyond that
            "integer" => !number.Contains('.') && BigInteger.Abs(BigInteger.Parse(number)) <= int.MaxValue,
            "bigint" => !number.Contains('.') && BigInteger.Abs(BigInteger.Parse(number)) is var value
                                              && value > int.MaxValue && value <= long.MaxValue,
            // A bare number with a decimal point is a numeric
            "numeric" => number.Contains('.'),
            _ => false
        };

        return bare ? number : $"'{number}'::{type}";
    }

    /// <summary>
    ///     1.5e-3 as 0.0015, keeping the scale PostgreSQL gives it: the digits after the point, less the exponent
    /// </summary>
    internal static string ExpandExponent(string mantissa, int exponent)
    {
        var negative = mantissa.StartsWith('-');
        var parts = mantissa.TrimStart('-').Split('.');
        var digits = parts[0] + (parts.Length > 1 ? parts[1] : "");
        var point = parts[0].Length + exponent;

        string number;
        if (point <= 0)
        {
            number = "0." + new string('0', -point) + digits;
        }
        else if (point >= digits.Length)
        {
            number = digits + new string('0', point - digits.Length);
        }
        else
        {
            number = digits[..point] + "." + digits[point..];
        }

        var integerDigits = number.Split('.')[0].TrimStart('0');
        number = (integerDigits == "" ? "0" : integerDigits) + number[number.Split('.')[0].Length..];

        return negative ? "-" + number : number;
    }

    /// <summary>
    ///     10:30 as 10:30:00, and 10:30:00.500 as 10:30:00.5, as PostgreSQL prints a time
    /// </summary>
    private static string formatClock(string clock)
    {
        var parts = clock.Split(':');
        var seconds = parts.Length > 2 ? parts[2] : "00";
        if (seconds.Contains('.'))
        {
            seconds = seconds.TrimEnd('0').TrimEnd('.');
        }

        return $"{parts[0]}:{parts[1]}:{seconds}";
    }

    /// <summary>
    ///     Writes each CAST(expression AS type) as (expression)::type, the form PostgreSQL prints a cast back
    ///     in (weasel#973). A quoted literal on its own is written without the parentheses, as PostgreSQL does.
    ///     Quoted literals and identifiers are left alone, and so is a CAST that does not close.
    /// </summary>
    internal static string RewriteCastCalls(string sql)
    {
        if (sql.IndexOf("cast", StringComparison.OrdinalIgnoreCase) < 0)
        {
            return sql;
        }

        var builder = new StringBuilder(sql.Length);
        var i = 0;
        while (i < sql.Length)
        {
            var c = sql[i];
            if (c is '\'' or '"')
            {
                var end = endOfQuoted(sql, i);
                builder.Append(sql, i, end - i);
                i = end;
                continue;
            }

            if (isCastCall(sql, i, out var open) && tryReadCast(sql, open, out var expression, out var type, out var close))
            {
                expression = RewriteCastCalls(expression.Trim());
                builder.Append(isQuotedLiteral(expression) ? expression : $"({expression})");
                builder.Append("::").Append(type);
                i = close + 1;
                continue;
            }

            builder.Append(c);
            i++;
        }

        return builder.ToString();
    }

    private static bool isCastCall(string sql, int index, out int open)
    {
        open = -1;
        if (index + 4 > sql.Length || string.Compare(sql, index, "cast", 0, 4, StringComparison.OrdinalIgnoreCase) != 0)
        {
            return false;
        }

        if (index > 0 && (char.IsLetterOrDigit(sql[index - 1]) || sql[index - 1] is '_' or '$' or '.'))
        {
            return false;
        }

        var next = index + 4;
        while (next < sql.Length && sql[next] == ' ')
        {
            next++;
        }

        if (next >= sql.Length || sql[next] != '(')
        {
            return false;
        }

        open = next;
        return true;
    }

    // Reads CAST(<expression> AS <type>) from its opening parenthesis: the AS is the last one at the top level
    private static bool tryReadCast(string sql, int open, out string expression, out string type, out int close)
    {
        expression = type = "";
        close = -1;
        var depth = 0;
        var asAt = -1;

        for (var i = open + 1; i < sql.Length; i++)
        {
            var c = sql[i];
            if (c is '\'' or '"')
            {
                i = endOfQuoted(sql, i) - 1;
                continue;
            }

            if (c == '(')
            {
                depth++;
            }
            else if (c == ')')
            {
                if (depth == 0)
                {
                    close = i;
                    break;
                }

                depth--;
            }
            else if (depth == 0 && c == ' ' && i + 4 <= sql.Length
                     && string.Compare(sql, i, " as ", 0, 4, StringComparison.OrdinalIgnoreCase) == 0)
            {
                asAt = i;
            }
        }

        if (close < 0 || asAt < 0)
        {
            return false;
        }

        expression = sql.Substring(open + 1, asAt - open - 1);
        type = sql.Substring(asAt + 4, close - asAt - 4).Trim();

        // IndexDefinition.Parse splits an index column at every comma, so a numeric(10,2) read back from
        // PostgreSQL is written as CAST(... as numeric(10), 2)). That is put back together; any other comma
        // after the type means this is not a cast this method understands.
        if (hasTopLevelComma(type))
        {
            var split = SplitSizeRegex().Match(type);
            if (!split.Success)
            {
                return false;
            }

            type = $"{split.Groups["name"].Value}({split.Groups["precision"].Value},{split.Groups["scale"].Value})";
        }

        return expression.Trim() != "" && type != "";
    }

    private static bool hasTopLevelComma(string text)
    {
        var depth = 0;
        foreach (var c in text)
        {
            switch (c)
            {
                case '(':
                    depth++;
                    break;
                case ')':
                    depth--;
                    break;
                case ',' when depth == 0:
                    return true;
            }
        }

        return false;
    }

    [GeneratedRegex(@"^(?<name>[\w ]+?)\s?\((?<precision>\d+)\),\s?(?<scale>\d+)$")]
    private static partial Regex SplitSizeRegex();

    private static int endOfQuoted(string sql, int start)
    {
        var quote = sql[start];
        var i = start + 1;
        while (i < sql.Length)
        {
            if (sql[i] == quote)
            {
                // A doubled quote is an escaped one
                if (i + 1 < sql.Length && sql[i + 1] == quote)
                {
                    i += 2;
                    continue;
                }

                return i + 1;
            }

            i++;
        }

        return sql.Length;
    }

    private static bool isQuotedLiteral(string expression)
    {
        return expression.Length > 1 && expression[0] == '\'' && endOfQuoted(expression, 0) == expression.Length;
    }
}
