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
    // A sized cast (numeric(10,2), float(10)) can round, so it stays.
    [GeneratedRegex(
        """
        (?<![\w$.'"])(?<open>\()?(?<number>\d+(?:\.\d+)?)(?(open)\))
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

    /// <summary>
    ///     Expects runs of whitespace to be collapsed to a single space already
    /// </summary>
    public static string Normalize(string sql)
    {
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
}
