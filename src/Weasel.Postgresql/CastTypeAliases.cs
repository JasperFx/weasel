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
        ["time with time zone"] = "timetz"
    };

    // Quoted literals and identifiers are matched first, so that nothing inside them is. The word
    // after a cast is taken whole, which keeps int apart from integer, interval and int8. PostgreSQL
    // prints the precision of a time type in the middle of its name: timestamp(3) with time zone.
    [GeneratedRegex(
        """
        '(?:[^']|'')*' | "(?:[^"]|"")*"
        | (?<cast>\s?::\s?|\bas\s)
          (?: (?<name>timestamp|time)\s?(?<size>\(\d+\))?(?<zone>\swith\stime\szone)\b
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
            var name = match.Groups["name"].Value + match.Groups["zone"].Value;
            if (name == "")
            {
                return match.Value;
            }

            var type = Names.GetValueOrDefault(name, name);
            var cast = match.Groups["cast"].Value;
            if (cast.Contains("::"))
            {
                cast = "::";
            }

            var size = match.Groups["size"].Value.Replace(" ", "");

            // PostgreSQL prints decimal(10) as numeric(10,0). A comma after CAST(... as numeric(10)
            // is the rest of a numeric(10,2) that IndexDefinition.Parse split into two columns.
            if (type == "numeric" && size != "" && !size.Contains(',')
                && (cast == "::" || !sql.AsSpan(match.Index + match.Length).StartsWith(",")))
            {
                size = size.Replace(")", ",0)");
            }

            return cast + type + size;
        });
    }
}
