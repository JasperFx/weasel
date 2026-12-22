using Weasel.Core;
using Weasel.Postgresql.Functions;

namespace Weasel.Postgresql.Tables;

internal static class StringWriterExtensions
{
    public static void WriteCascadeAction(this TextWriter writer, string prefix, CascadeAction action)
    {
        switch (action)
        {
            case CascadeAction.Cascade:
                writer.WriteLine($"{prefix} CASCADE");
                break;
            case CascadeAction.Restrict:
                writer.WriteLine($"{prefix} RESTRICT");
                break;
            case CascadeAction.NoAction:
                return;
            case CascadeAction.SetDefault:
                writer.WriteLine($"{prefix} SET DEFAULT");
                break;
            case CascadeAction.SetNull:
                writer.WriteLine($"{prefix} SET NULL");
                break;
        }
    }

    /// <summary>
    ///     Drop <paramref name="index" />, concurrently when it is declared <see cref="IndexDefinition.IsConcurrent" />.
    /// </summary>
    /// <remarks>
    ///     weasel#963. PostgreSQL refuses <c>DROP INDEX CONCURRENTLY</c> inside a transaction block, a function or a
    ///     multi-statement command, exactly as it refuses a concurrent build. A concurrent drop is therefore written
    ///     between the index creation markers, as a concurrent build is: the migrator runs it as a command of its own,
    ///     and a written script holds it back with the builds and writes it after the rest of the script (weasel#961),
    ///     in the order it was written. An index on a partitioned table is always dropped plainly, because PostgreSQL
    ///     cannot drop a partitioned index concurrently.
    /// </remarks>
    public static void WriteDropIndex(this TextWriter writer, Table table, IndexDefinition index)
        => writer.WriteDropIndex(table, index, index.IsConcurrent);

    /// <summary>
    ///     Drop <paramref name="index" />, concurrently only when <paramref name="concurrently" /> says so. A drop that
    ///     the script recreates in place straight after has to stay in place, so it is written plainly.
    /// </summary>
    public static void WriteDropIndex(this TextWriter writer, Table table, IndexDefinition index, bool concurrently)
    {
        var sql = $"if exists {table.Identifier.Schema}.{index.QuotedName};";

        if (!concurrently || table.Partitioning != null)
        {
            writer.WriteLine($"drop index {sql}");
            return;
        }

        PostgresqlMigrator.WriteIndexCreation(writer,
            $"{IndexDefinition.IndexCreationBeginComment}{Environment.NewLine}drop index concurrently {sql}{Environment.NewLine}{IndexDefinition.IndexCreationEndComment}");
    }

    public static void WriteDropFunction(this TextWriter writer, Function function)
    {
        foreach (var drop in function.DropStatements())
        {
            var sql = drop;
            if (!sql.EndsWith("cascade", StringComparison.OrdinalIgnoreCase))
            {
                sql = sql.TrimEnd(';') + " cascade;";
            }

            writer.WriteLine(sql);
        }
    }

    public static void WriteReplaceFunction(this TextWriter writer, Migrator rules, Function oldFunction,
        Function newFunction)
    {
        writer.WriteDropFunction(oldFunction);
        newFunction.WriteCreateStatement(rules, writer);
    }
}
