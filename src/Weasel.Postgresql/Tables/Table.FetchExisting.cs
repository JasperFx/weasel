using System.Data.Common;
using Npgsql;
using Weasel.Core;
using Weasel.Postgresql.Tables.Partitioning;
using DbCommandBuilder = Weasel.Core.DbCommandBuilder;

namespace Weasel.Postgresql.Tables;

public partial class Table
{
    public override void ConfigureQueryCommand(DbCommandBuilder builder)
    {
        var schemaParam = builder.AddParameter(Identifier.Schema).ParameterName;
        var nameParam = builder.AddParameter(Identifier.Name).ParameterName;

        builder.Append($@"
select column_name, data_type, character_maximum_length, udt_name, column_default, is_nullable, is_generated, generation_expression
from information_schema.columns where table_schema = :{schemaParam} and table_name = :{nameParam}
order by ordinal_position;

select kcu.column_name as key_column
from information_schema.table_constraints tco
         join information_schema.key_column_usage kcu
              on kcu.constraint_name = tco.constraint_name
                  and kcu.constraint_schema = tco.constraint_schema
                  and kcu.constraint_name = tco.constraint_name
where tco.constraint_type = 'PRIMARY KEY' and kcu.table_schema = :{schemaParam} and kcu.table_name = :{nameParam}
order by kcu.ordinal_position;

SELECT *
FROM (
    SELECT
      R.rolname                AS user_name,
      ns.nspname               AS schema_name,
      -- The bare relname, not regclassout's rendering: that quotes mixed-case names (weasel#224) and
      -- reserved-word schemas such as order, and any spelling it chose that was not matched dropped
      -- every index of the table.
      t.relname                AS table_name,
      i.relname                AS index_name,
      pg_get_indexdef(i.oid) as ddl,
      idx.indisunique          AS is_unique,
      idx.indisprimary         AS is_primary,
      am.amname                AS index_type,
      idx.indkey,
           ARRAY(
               SELECT pg_get_indexdef(idx.indexrelid, k + 1, TRUE)
               FROM
                 generate_subscripts(idx.indkey, 1) AS k
               ORDER BY k
           ) AS index_keys,
      (idx.indexprs IS NOT NULL) OR (idx.indkey::int[] @> array[0]) AS is_functional,
      idx.indpred IS NOT NULL AS is_partial,
      -- Appended rather than inserted: readIndexesAsync reads positionally, so a column added
      -- anywhere above would shift every existing read. pg_get_indexdef renders an invalid index
      -- exactly like a valid one, so without this nothing distinguished the two (weasel#503).
      idx.indisvalid           AS is_valid,
      -- The functions the index calls, with their schemas. pg_get_indexdef leaves the schema off
      -- a function the connection finds through its search_path, and that alone does not say
      -- which function it is.
      ARRAY(
          SELECT DISTINCT quote_ident(fn.nspname) || '.' || quote_ident(f.proname)
          FROM pg_depend AS d
            JOIN pg_proc AS f ON f.oid = d.refobjid
            JOIN pg_namespace AS fn ON fn.oid = f.pronamespace
          WHERE d.classid = 'pg_class'::regclass AND d.objid = i.oid
            AND d.refclassid = 'pg_proc'::regclass
      )                        AS functions
    FROM pg_index AS idx
      JOIN pg_class AS i
        ON i.oid = idx.indexrelid
      JOIN pg_class AS t
        ON t.oid = idx.indrelid
      JOIN pg_am AS am
        ON i.relam = am.oid
      JOIN pg_namespace AS NS ON i.relnamespace = NS.OID
      JOIN pg_roles AS R ON i.relowner = r.oid
    WHERE
      -- Only the schema that was asked for. There used to be a NOT nspname LIKE 'pg%' beside this,
      -- meant to skip pg_catalog and pg_toast, but the line above already pins the query to one
      -- schema so it could never have excluded anything else -- except a user schema that happens
      -- to start with those two letters, which it excluded completely. pgcontrol, pgqueues, pgdata:
      -- every index in them read back as absent, every declared index was then reported Missing
      -- rather than Different, and the resulting bare CREATE INDEX failed with 42P07 on the second
      -- run and took the rest of the migration with it (weasel#504).
      nspname = :{schemaParam}
) ind
WHERE
      ind.table_name = :{nameParam};

SELECT c.conname                                     AS constraint_name,
       c.contype                                     AS constraint_type,
       sch.nspname                                   AS schema_name,
       tbl.relname                                   AS table_name,
       ARRAY_AGG(col.attname ORDER BY u.attposition) AS columns,
       pg_get_constraintdef(c.oid)                   AS definition
FROM pg_constraint c
       JOIN LATERAL UNNEST(c.conkey) WITH ORDINALITY AS u(attnum, attposition) ON TRUE
       JOIN pg_class tbl ON tbl.oid = c.conrelid
       JOIN pg_namespace sch ON sch.oid = tbl.relnamespace
       JOIN pg_attribute col ON (col.attrelid = tbl.oid AND col.attnum = u.attnum)
WHERE
	c.contype in ('f', 'c') and
	-- Skip constraint rows PostgreSQL clones from a parent: partition-inherited constraints, and
	-- the extra per-partition rows created for a foreign key that references a PARTITIONED table.
	-- They carry PostgreSQL-chosen names, they are not part of any table configuration, and they
	-- cannot be dropped on their own -- 42P16, cannot drop inherited constraint.
	c.conparentid = 0 and
	sch.nspname = :{schemaParam} and
	tbl.relname = :{nameParam}
GROUP BY constraint_name, constraint_type, schema_name, table_name, definition;

-- Table storage parameters (reloptions), then those of each direct partition. Kept ahead of SHOW
-- so the tail of the batch, which readPartitionsAsync leaves positioned, is unchanged.
select c.reloptions
from pg_class c
         join pg_namespace n on n.oid = c.relnamespace
where n.nspname = :{schemaParam} and c.relname = :{nameParam};

select pn.nspname as partition_schema, pt.relname as partition_name, pt.reloptions
from pg_class base_tb
         join pg_namespace ns on ns.oid = base_tb.relnamespace
         join pg_inherits i on i.inhparent = base_tb.oid
         join pg_class pt on pt.oid = i.inhrelid
         join pg_namespace pn on pn.oid = pt.relnamespace
where base_tb.relname = :{nameParam} and ns.nspname = :{schemaParam} and base_tb.relkind = 'p';

SHOW max_identifier_length;


select
    col.column_name,
    partition_strategy
from
    (select
         partrelid,
         partnatts,
         case partstrat
             when 'l' then 'list'
             when 'h' then 'hash'
             when 'r' then 'range' end as partition_strategy,
         unnest(partattrs) column_index
     from
         pg_partitioned_table) pt
        join
    pg_class par
    on
            par.oid = pt.partrelid
        join
    pg_namespace ns
    on
            ns.oid = par.relnamespace
        join
    information_schema.columns col
    on
                col.table_schema = ns.nspname
            and col.table_name = par.relname
            and ordinal_position = pt.column_index
where
    col.table_schema = :{schemaParam} and table_name = :{nameParam}
order by column_index;


   select pt.relname as partition_name,
          pg_get_expr(pt.relpartbound, pt.oid, true) as partition_expression
   from pg_class base_tb
            join pg_namespace ns on ns.oid = base_tb.relnamespace
            join pg_inherits i on i.inhparent = base_tb.oid
            join pg_class pt on pt.oid = i.inhrelid
   where base_tb.relname = :{nameParam} and ns.nspname = :{schemaParam};
");

    }


    public async Task<Table?> FetchExistingAsync(NpgsqlConnection conn, CancellationToken ct = default)
    {
        var builder = new DbCommandBuilder(conn);

        ConfigureQueryCommand(builder);

        await using var reader = await conn.ExecuteReaderAsync(builder, ct).ConfigureAwait(false);
        var result = await readExistingAsync(reader, ct).ConfigureAwait(false);
        try
        {
            await reader.CloseAsync().ConfigureAwait(false);
        }
        catch (NpgsqlException e)
        {
            if (e.SqlState != PostgresErrorCodes.UndefinedTable)
                throw;
        }
        return result;
    }

    private async Task<Table?> readExistingAsync(DbDataReader reader, CancellationToken ct = default)
    {
        var existing = new Table(Identifier);

        await readColumnsAsync(reader, existing, ct).ConfigureAwait(false);

        var pks = await readPrimaryKeysAsync(reader, ct).ConfigureAwait(false);
        existing.ReadPrimaryKeyColumns(pks);

        await readIndexesAsync(reader, existing, ct).ConfigureAwait(false);
        await readConstraintsAsync(reader, existing, ct).ConfigureAwait(false);
        await readStorageParametersAsync(reader, existing, ct).ConfigureAwait(false);

        markPrimaryKeyColumns(existing, pks);

        await readMaxIdentifierLength(reader, existing, ct).ConfigureAwait(false);
        await readPartitionsAsync(reader, existing, ct).ConfigureAwait(false);

        return !existing.Columns.Any()
            ? null
            : existing;
    }

    // #307: mark the primary-key columns of a table read back from the catalog. Under concurrent DDL
    // (e.g. multiple replicas/threads creating the same managed partition at once) the multi-result-set
    // catalog read in readExistingAsync can be torn: the primary-key query returns a column name that the
    // columns query did not (yet) include, so ColumnFor returns null. Guard against that rather than
    // dereferencing null and throwing a NullReferenceException — the caller re-reads and re-diffs anyway,
    // so a momentarily-missing column on a racing read is harmless. Internal for direct regression testing.
    internal static void markPrimaryKeyColumns(Table existing, IEnumerable<string> pks)
    {
        foreach (var pkColumn in pks)
        {
            if (existing.ColumnFor(pkColumn) is { } column)
            {
                column.IsPrimaryKey = true;
            }
        }
    }

    private static async Task readStorageParametersAsync(DbDataReader reader, Table existing, CancellationToken ct)
    {
        await reader.NextResultAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            existing.StorageParameters = ParseReloptions(await readReloptionsAsync(reader, 0, ct).ConfigureAwait(false));
        }

        await reader.NextResultAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            var schema = await reader.GetFieldValueAsync<string>(0, ct).ConfigureAwait(false);
            var name = await reader.GetFieldValueAsync<string>(1, ct).ConfigureAwait(false);
            existing.PartitionStorageParameters[PostgresqlObjectName.From(new DbObjectName(schema, name))] =
                ParseReloptions(await readReloptionsAsync(reader, 2, ct).ConfigureAwait(false));
        }
    }

    private static async Task<string[]?> readReloptionsAsync(DbDataReader reader, int ordinal, CancellationToken ct)
        => await reader.IsDBNullAsync(ordinal, ct).ConfigureAwait(false)
            ? null
            : await reader.GetFieldValueAsync<string[]>(ordinal, ct).ConfigureAwait(false);

    private static async Task readMaxIdentifierLength(
        DbDataReader reader,
        Table existing,
        CancellationToken ct = default
    )
    {
        await reader.NextResultAsync(ct).ConfigureAwait(false);

        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            var str = await reader.GetFieldValueAsync<string>(0, ct).ConfigureAwait(false);
            if (str != null && int.TryParse(str, out var maxIdentifierLength))
            {
                existing.MaxIdentifierLength = maxIdentifierLength;
            }
        }
    }

    private async Task readPartitionsAsync(DbDataReader reader, Table existing, CancellationToken ct = default)
    {
        await reader.NextResultAsync(ct).ConfigureAwait(false);

        var columns = new List<string>();
        string strategy = "none";
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            strategy = await reader.GetFieldValueAsync<string>(1, ct).ConfigureAwait(false);
            var columnOrExpression = await reader.GetFieldValueAsync<string>(0, ct).ConfigureAwait(false);

            columns.Add(columnOrExpression);
        }

        try
        {
            // Advance the reader no matter what so that this works in
            // series with other tables or objects even though we know there may
            // be no more data
            await reader.NextResultAsync(ct).ConfigureAwait(false);
        }
        catch (PostgresException e)
        {
            if (e.SqlState == PostgresErrorCodes.InvalidSchemaName)
                return;
            throw;
        }

        if (!columns.Any())
        {
            return;
        }

        switch (strategy)
        {
            case "list":
                var lists = new ListPartitioning { Columns = columns.ToArray() };
                await lists.ReadPartitionsAsync(Identifier, reader, ct).ConfigureAwait(false);
                existing.Partitioning = lists;
                break;

            case "range":
                var ranges = new RangePartitioning { Columns = columns.ToArray() };
                await ranges.ReadPartitionsAsync(Identifier, reader, ct).ConfigureAwait(false);
                existing.Partitioning = ranges;
                break;

            case "hash":
                var hash = await HashPartitioning.ReadPartitionsAsync(Identifier, columns, reader, ct).ConfigureAwait(false);
                existing.Partitioning = hash;
                break;

            default:
                return;

        }
    }

    private static async Task readColumnsAsync(DbDataReader reader, Table existing, CancellationToken ct = default)
    {
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            var column = await readColumnAsync(reader, ct).ConfigureAwait(false);

            existing._columns.Add(column);
        }
    }

    private static async Task<TableColumn> readColumnAsync(DbDataReader reader, CancellationToken ct = default)
    {
        // preserveCase: the catalog is reporting the column's real name, so folding it here throws
        // away the one piece of information this side of the delta exists to carry. information_schema
        // already gives the stored spelling -- lowercase for anything Weasel created unquoted, so
        // this changes nothing there -- and TableColumn.Equals / ItemDelta / ColumnFor all compare
        // names case-insensitively, so an expected "id" still pairs with an actual "Id".
        //
        // What it fixes is emission. Columns.Extras and Columns.Different render from the ACTUAL
        // column, and a folded name renders unquoted: "drop column total_amount" against a column
        // the catalog calls "Total_Amount", which fails with 42703 -- or, worse, succeeds against a
        // lowercase twin and drops the wrong column (weasel#627).
        var column = new TableColumn(await reader.GetFieldValueAsync<string>(0, ct).ConfigureAwait(false),
            await reader.GetFieldValueAsync<string>(1, ct).ConfigureAwait(false), preserveCase: true);

        if (column.Type.Equals("user-defined"))
        {
            column.Type = await reader.GetFieldValueAsync<string>(3, ct).ConfigureAwait(false);
        }
        else if (column.Type.Equals("array"))
        {
            column.Type = NormalizeArrayType(await reader.GetFieldValueAsync<string>(3, ct).ConfigureAwait(false));
        }

        if (!await reader.IsDBNullAsync(2, ct).ConfigureAwait(false))
        {
            var length = await reader.GetFieldValueAsync<int>(2, ct).ConfigureAwait(false);
            column.Type = $"{column.Type}({length})";
        }

        if (!await reader.IsDBNullAsync(4, ct).ConfigureAwait(false))
        {
            column.DefaultExpression = await reader.GetFieldValueAsync<string>(4, ct).ConfigureAwait(false);
        }

        column.AllowNulls = await reader.GetFieldValueAsync<string>(5, ct).ConfigureAwait(false) == "YES";

        // is_generated is 'ALWAYS' for generated columns and 'NEVER' otherwise
        // (identity columns report through is_identity, not here)
        if (await reader.GetFieldValueAsync<string>(6, ct).ConfigureAwait(false) == "ALWAYS")
        {
            // the catalog renders the expression normalized (casts, parens) —
            // stored raw, canonicalization happens at comparison time
            column.ComputedExpression = await reader.GetFieldValueAsync<string>(7, ct).ConfigureAwait(false);
        }

        return column;
    }

    private async Task readConstraintsAsync(DbDataReader reader, Table existing, CancellationToken ct = default)
    {
        // This is to screen out foreign keys from partitions
        var expectedDefinition = $"REFERENCES {existing.Identifier.QualifiedName.ToLowerInvariant()}(";

        await reader.NextResultAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            var name = await reader.GetFieldValueAsync<string>(0, ct).ConfigureAwait(false);
            var type = await reader.GetFieldValueAsync<char>(1, ct).ConfigureAwait(false);
            var schema = await reader.GetFieldValueAsync<string>(2, ct).ConfigureAwait(false);
            var definition = await reader.GetFieldValueAsync<string>(5, ct).ConfigureAwait(false);

            if (type == 'c')
            {
                // pg_get_constraintdef renders "CHECK ((expr))"; store the raw
                // expression — canonicalization happens at comparison time
                var expression = definition.Trim();
                if (expression.StartsWith("CHECK", StringComparison.OrdinalIgnoreCase))
                {
                    expression = expression[5..].Trim();
                }

                existing.CheckConstraints.Add(new TableCheckConstraint(name, expression));
                continue;
            }

            var fk = new ForeignKey(name);
            fk.Parse(definition, schema);

            existing.ForeignKeys.Add(fk);
        }
    }

    private async Task readIndexesAsync(DbDataReader reader, Table existing, CancellationToken ct = default)
    {
        await reader.NextResultAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            if (await reader.IsDBNullAsync(2, ct).ConfigureAwait(false))
            {
                continue;
            }

            var isPrimary = await reader.GetFieldValueAsync<bool>(6, ct).ConfigureAwait(false);
            if (isPrimary)
            {
                existing.PrimaryKeyName = await reader.GetFieldValueAsync<string>(3, ct).ConfigureAwait(false);
                continue;
            }

            var schemaName = await reader.GetFieldValueAsync<string>(1, ct).ConfigureAwait(false);
            var tableName = await reader.GetFieldValueAsync<string>(2, ct).ConfigureAwait(false);
            var ddl = await reader.GetFieldValueAsync<string>(4, ct).ConfigureAwait(false);
            var isValid = await reader.GetFieldValueAsync<bool>(12, ct).ConfigureAwait(false);
            var functions = await reader.GetFieldValueAsync<string[]>(13, ct).ConfigureAwait(false);


            if (Identifier.Schema == schemaName && Identifier.Name == tableName)
            {
                var index = IndexDefinition.Parse(ddl);
                index.IsValidInDatabase = isValid;
                index.ReadFunctionsWithoutSchema(ddl, functions);

                existing.Indexes.Add(index);
            }
        }
    }

    private static async Task<List<string>> readPrimaryKeysAsync(DbDataReader reader, CancellationToken ct = default)
    {
        var pks = new List<string>();
        await reader.NextResultAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            pks.Add(await reader.GetFieldValueAsync<string>(0, ct).ConfigureAwait(false));
        }

        return pks;
    }

    private static string NormalizeArrayType(string udtName)
    {
        return udtName switch
        {
            "_uuid" => "uuid[]",
            "_int2" => "smallint[]",
            "_int4" => "integer[]",
            "_int8" => "bigint[]",
            "_float4" => "real[]",
            "_float8" => "double precision[]",
            "_varchar" => "varchar[]",
            "_bool" => "boolean[]",
            "_numeric" => "decimal[]",
            "_text" => "text[]",
            "_timestamp" => "timestamp without time zone[]",
            "_timestamptz" => "timestamp with time zone[]",
            "_date" => "date[]",
            "_time" => "time without time zone[]",
            "_timetz" => "time with time zone[]",
            "_jsonb" => "jsonb[]",
            "_json" => "json[]",
            "_bytea" => "bytea[]",
            _ => udtName.StartsWith('_') ? udtName.Substring(1) + "[]" : udtName
        };
    }
}


