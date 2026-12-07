using System.Text.RegularExpressions;

namespace Weasel.Sqlite.Tables;

/// <summary>
///     Recognizes the column defaults SQLite's <c>ALTER TABLE ... ADD COLUMN</c> accepts on a table
///     with rows: literals only (weasel#928).
/// </summary>
internal static partial class SqliteConstantDefault
{
    // A signed decimal or real literal: 1, -1, +2.5, .5, 1e3
    [GeneratedRegex(@"^[+-]?\s*(\d+(\.\d*)?|\.\d+)([eE][+-]?\d+)?$")]
    private static partial Regex NumericLiteral();

    // A signed hexadecimal integer: 0x1F
    [GeneratedRegex(@"^[+-]?\s*0[xX][0-9a-fA-F]+$")]
    private static partial Regex HexLiteral();

    // A string literal, with '' as the escaped quote
    [GeneratedRegex(@"^'([^']|'')*'$")]
    private static partial Regex StringLiteral();

    // A blob literal: X'00FF'
    [GeneratedRegex(@"^[xX]'([0-9a-fA-F]{2})*'$")]
    private static partial Regex BlobLiteral();

    /// <summary>
    ///     True only for a default this can prove is a literal. Anything it does not recognize is
    ///     treated as an expression.
    /// </summary>
    public static bool IsConstant(string expression)
    {
        var value = stripEnclosingParentheses(expression.Trim());

        if (value.Equals("NULL", StringComparison.OrdinalIgnoreCase)
            || value.Equals("TRUE", StringComparison.OrdinalIgnoreCase)
            || value.Equals("FALSE", StringComparison.OrdinalIgnoreCase))
        {
            return true;
        }

        return NumericLiteral().IsMatch(value)
               || HexLiteral().IsMatch(value)
               || StringLiteral().IsMatch(value)
               || BlobLiteral().IsMatch(value);
    }

    /// <summary>
    ///     <c>(42)</c> to <c>42</c>, and <c>(('a'))</c> to <c>'a'</c>. Only parentheses that enclose
    ///     the whole expression come off, so <c>(1) + (2)</c> is left alone; a parenthesis inside a
    ///     string literal does not count.
    /// </summary>
    private static string stripEnclosingParentheses(string value)
    {
        while (value.Length >= 2 && value[0] == '(' && value[^1] == ')' && closingParenthesisOfFirst(value) == value.Length - 1)
        {
            value = value[1..^1].Trim();
        }

        return value;
    }

    private static int closingParenthesisOfFirst(string value)
    {
        var depth = 0;
        var inString = false;

        for (var i = 0; i < value.Length; i++)
        {
            var c = value[i];

            if (c == '\'')
            {
                // '' inside a string is an escaped quote, which toggles twice and stays inside
                inString = !inString;
                continue;
            }

            if (inString)
            {
                continue;
            }

            if (c == '(')
            {
                depth++;
            }
            else if (c == ')')
            {
                depth--;
                if (depth == 0)
                {
                    return i;
                }
            }
        }

        return -1;
    }
}
