using System.Globalization;
using JasperFx.Core;
using Npgsql;
using Weasel.Core;
using Weasel.Postgresql.Tables.Indexes;
using Weasel.Postgresql.Tables.Partitioning;

namespace Weasel.Postgresql.Tables;

public partial class Table: TableBase<TableColumn, IndexDefinition, ForeignKey>, ISchemaObjectWithPostProcessing
{
    private readonly List<string> _primaryKeyColumns = new();

    public Table(DbObjectName name)
        : base(PostgresqlObjectName.From(name ?? throw new ArgumentNullException(nameof(name))))
    {
    }

    public Table(string tableName): this(DbObjectName.Parse(PostgresqlProvider.Instance, tableName))
    {
    }

    /// <summary>
    ///     Default is false. If true, Weasel assumes that *something* else like pg_partman is controlling
    ///     the database partitions outside of Weasel control
    /// </summary>
    public bool IgnorePartitionsInMigration { get; set; }

    /// <inheritdoc />
    public override IReadOnlyList<string> PrimaryKeyColumns => ApplyPrimaryKeyOrder(_primaryKeyColumns);

    /// <inheritdoc />
    protected override string DefaultPrimaryKeyName()
        => $"pkey_{Identifier.Name}_{PrimaryKeyColumns.Join("_")}";

    /// <summary>
    ///     Column / index / FK lookups are case-insensitive: PostgreSQL folds
    ///     unquoted identifiers to lowercase, so "Id" and id refer to the same
    ///     column in any sane schema. Case-preserved tables (see
    ///     <see cref="Core.ITable.PreserveIdentifierCase" />) keep working with
    ///     lookups written against the folded names.
    /// </summary>
    protected override StringComparison NameComparison => StringComparison.OrdinalIgnoreCase;

    /// <inheritdoc />
    protected override ForeignKey CreateForeignKey(string name) => new ForeignKey(name);

    protected override IndexDefinition CreateIndexFor(string name, string[] columnNames)
        => new IndexDefinition(name) { Columns = columnNames };

    /// <inheritdoc />
    protected override ITableColumn AddColumnAndReturn(string name, string columnType)
        => AddColumn(name, columnType).Column;

    /// <inheritdoc />
    protected override ITableColumn AddPrimaryKeyColumnAndReturn(string name, string columnType)
        => AddColumn(name, columnType).AsPrimaryKey().Column;

    /// <inheritdoc />
    protected override string GetDatabaseTypeFor(Type dotnetType)
        => PostgresqlProvider.Instance.GetDatabaseType(dotnetType, EnumStorage.AsInteger);

    /// <inheritdoc />
    protected override Migrator GetDefaultMigratorForBasicSql()
        => new PostgresqlMigrator { Formatting = SqlFormatting.Concise };

    /// <summary>
    ///     The pluggable DDL syntax strategy this table uses. Routed through for
    ///     DROP and CREATE-header emission as part of #270 step 8 (prototype);
    ///     step 9 will move the full CREATE algorithm to <c>TableBase</c> and the
    ///     strategy will own more of the emission.
    /// </summary>
    public IDdlSyntaxStrategy Syntax => PostgresqlDdlSyntax.Instance;

    public override void WriteCreateStatement(Migrator migrator, TextWriter writer)
        => WriteCreateStatement(migrator, writer, null);

    public void WriteCreateStatement(Migrator migrator, TextWriter writer, IReadOnlySet<string>? deferredForeignKeys)
        => WriteCreateStatement(migrator, writer, deferredForeignKeys, allowConcurrentIndexes: true);

    /// <summary>
    ///     As <see cref="WriteCreateStatement(Migrator, TextWriter, IReadOnlySet{string})" />. With
    ///     <paramref name="allowConcurrentIndexes" /> false, every index is built in place, including one
    ///     declared <see cref="IndexDefinition.IsConcurrent" />: for a table created inside a transaction,
    ///     which <c>CREATE INDEX CONCURRENTLY</c> refuses, and empty when its indexes are built, so building
    ///     them concurrently would buy nothing.
    /// </summary>
    internal void WriteCreateStatement(Migrator migrator, TextWriter writer, IReadOnlySet<string>? deferredForeignKeys,
        bool allowConcurrentIndexes)
    {
        if (migrator.TableCreation == CreationStyle.DropThenCreate)
        {
            Syntax.WriteDropTable(writer, Identifier);
        }
        Syntax.WriteCreateTableHeader(writer, Identifier, migrator.TableCreation);

        if (migrator.Formatting == SqlFormatting.Pretty)
        {
            var columnLength = Columns.Max(x => x.QuotedName.Length) + 4;
            var typeLength = Columns.Max(x => x.Type.Length) + 4;

            var lines = Columns.Select(column =>
                    $"    {column.QuotedName.PadRight(columnLength)}{column.Type.PadRight(typeLength)}{column.Declaration()}")
                .ToList();

            if (PrimaryKeyColumns.Any())
            {
                lines.Add(PrimaryKeyDeclaration());
            }

            lines.AddRange(CheckConstraints.Select(CheckConstraintDeclaration));

            for (var i = 0; i < lines.Count - 1; i++)
            {
                writer.WriteLine(lines[i] + ",");
            }

            writer.WriteLine(lines.Last());
        }
        else
        {
            var lines = Columns
                .Select(column => column.ToDeclaration())
                .ToList();

            if (PrimaryKeyColumns.Any())
            {
                lines.Add(PrimaryKeyDeclaration());
            }

            lines.AddRange(CheckConstraints.Select(CheckConstraintDeclaration));

            for (var i = 0; i < lines.Count - 1; i++)
            {
                writer.WriteLine(lines[i] + ",");
            }

            writer.WriteLine(lines.Last());
        }

        if (Partitioning != null)
        {
            Partitioning.WritePartitionBy(writer);
        }
        else
        {
            // A partitioned parent rejects storage parameters; they go on the partitions instead
            writer.WriteLine($"){StorageParametersClause()};");
        }

        foreach (var foreignKey in ForeignKeys)
        {
            if (deferredForeignKeys?.Contains(foreignKey.Name) == true)
            {
                continue;
            }

            writer.WriteLine();

            // Guarded, so the script re-runs: the tables above are IF NOT EXISTS, so a second run
            // reaches this and would fail 42710 without it (weasel#681)
            foreignKey.WriteGuardedAddStatement(this, writer);
        }

        if (Partitioning != null)
        {
            writer.WriteLine();
            Partitioning.WriteCreateStatement(writer, this);
        }

        // After the partitions, not before them. A concurrent index on a partitioned table is built
        // per partition and then attached, so the partitions have to exist first (weasel#494). For
        // every other index the order is immaterial -- an index created on a partitioned parent
        // propagates to partitions added later either way.
        foreach (var index in Indexes)
        {
            writer.WriteLine();
            PostgresqlMigrator.WriteIndexCreation(writer,
                allowConcurrentIndexes ? index.ToCreateSql(this) : index.ToCreateSql(this, concurrently: false));
        }
    }

    public override void WriteDropStatement(Migrator rules, TextWriter writer)
    {
        Syntax.WriteDropTable(writer, Identifier);
    }

    /// <inheritdoc />
    protected override string NormalizeIdentifier(string name) => SchemaUtils.Unquote(name);

    public override IEnumerable<DbObjectName> AllNames()
    {
        yield return Identifier;

        foreach (var index in Indexes) yield return new PostgresqlObjectName(Identifier.Schema, index.Name);

        foreach (var fk in ForeignKeys) yield return new PostgresqlObjectName(Identifier.Schema, fk.Name);
    }

    public void PostProcess(ISchemaObject[] allObjects)
    {
        if (!ForeignKeys.Any())
        {
            return;
        }

        foreach (var key in ForeignKeys)
        {
            var matching = allObjects.OfType<Table>().FirstOrDefault(x => x.Identifier.Equals(key.LinkedTable));
            if (matching != null)
            {
                key.TryToCorrectForLink(this, matching);
            }
        }
    }

    internal void ReadPrimaryKeyColumns(List<string> pks)
    {
        _primaryKeyColumns.Clear();
        _primaryKeyColumns.AddRange(pks);
    }

    /// <summary>
    ///     Mutate this table to change the identifier to being in a different schema.
    ///     Also updates any foreign key LinkedTable references that were in the table's
    ///     original schema to point to the new schema, so that FK references remain
    ///     consistent when tables are moved together.
    /// </summary>
    /// <param name="schemaName"></param>
    public void MoveToSchema(string schemaName)
    {
        var oldSchema = Identifier.Schema;
        Identifier = PostgresqlObjectName.From(new DbObjectName(schemaName, Identifier.Name));

        // Update FK references that pointed to the old schema so they follow the move
        foreach (var fk in ForeignKeys)
        {
            if (fk.LinkedTable != null &&
                string.Equals(fk.LinkedTable.Schema, oldSchema, StringComparison.OrdinalIgnoreCase))
            {
                fk.LinkedTable = new DbObjectName(schemaName, fk.LinkedTable.Name);
            }
        }
    }

    internal static string CheckConstraintDeclaration(TableCheckConstraint constraint)
        => $"CONSTRAINT {SchemaUtils.QuoteName(constraint.Name)} CHECK ({constraint.Expression})";

    internal string PrimaryKeyDeclaration()
    {
        // QuoteName only quotes identifiers that need it (uppercase characters
        // or reserved words), so all-lowercase conventional names emit exactly
        // as before while case-preserved names survive PostgreSQL's folding.
        var columns = PrimaryKeyColumns.Select(x => SchemaUtils.QuoteName(x)).Join(", ");
        return $"CONSTRAINT {SchemaUtils.QuoteName(PrimaryKeyName)} PRIMARY KEY ({columns})";
    }

    public ColumnExpression AddColumn(TableColumn column)
    {
        _columns.Add(column);
        column.Parent = this;

        return new ColumnExpression(this, column);
    }

    public ColumnExpression AddColumn(string columnName, string columnType)
    {
        var column = new TableColumn(columnName, columnType, PreserveIdentifierCase) { Parent = this };
        return AddColumn(column);
    }

    public ColumnExpression AddColumn<T>() where T : TableColumn, new()
    {
        var column = new T();
        return AddColumn(column);
    }

    public ColumnExpression AddColumn<T>(string columnName)
    {
        if (typeof(T).IsEnum)
        {
            throw new InvalidOperationException(
                "Database column types cannot be automatically derived for enums. Explicitly specify as varchar or integer");
        }

        var type = PostgresqlProvider.Instance.GetDatabaseType(typeof(T), EnumStorage.AsInteger);
        return AddColumn(columnName, type);
    }

    public async Task<bool> ExistsInDatabaseAsync(NpgsqlConnection conn, CancellationToken ct = default)
    {
        var cmd = conn
            .CreateCommand(
                "SELECT * FROM information_schema.tables WHERE table_name = :table AND table_schema = :schema;")
            .With("table", Identifier.Name)
            .With("schema", Identifier.Schema);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        var any = await reader.ReadAsync(ct).ConfigureAwait(false);
        await reader.CloseAsync().ConfigureAwait(false);
        return any;
    }

    /// <inheritdoc />
    /// <remarks>
    ///     PostgreSQL also clears the column from <see cref="PrimaryKeyColumns" />
    ///     since the PK list is stored as an explicit field on this provider.
    /// </remarks>
    public override void RemoveColumn(string columnName)
    {
        base.RemoveColumn(columnName);
        _primaryKeyColumns.Remove(columnName);
    }

    public ColumnExpression ModifyColumn(string columnName)
    {
        var column = ColumnFor(columnName) ??
                     throw new ArgumentOutOfRangeException(
                         $"Column '{columnName}' does not exist in table {Identifier}");
        return new ColumnExpression(this, column);
    }

    public IEnumerable<string> PartitionTableNames()
    {
        if (Partitioning == null)
        {
            yield break;
        }

        foreach (var tableName in Partitioning.PartitionTableNames(this)) yield return tableName;
    }

    public void ReadOtherTables(Table[] tables)
    {
        // The only reason this exists is to remove FK's that point to partitioned tables from the
        // weasel configuration
        foreach (var foreignKey in ForeignKeys.ToArray())
        {
            var otherTable = tables.FirstOrDefault(x => Equals(x.Identifier, foreignKey.LinkedTable));
            if (otherTable?.Partitioning != null)
            {
                var partitionNames = otherTable.PartitionTableNames().ToArray();
                ForeignKeys.RemoveAll(x => partitionNames.Contains(x.LinkedTable.Name));
            }
        }
    }

    public class ColumnExpression
    {
        private readonly Table _parent;

        public ColumnExpression(Table parent, TableColumn column)
        {
            _parent = parent;
            Column = column;
        }

        internal TableColumn Column { get; }

        public ColumnExpression ForeignKeyTo(string referencedTableName, string referencedColumnName,
            string? fkName = null, CascadeAction onDelete = CascadeAction.NoAction,
            CascadeAction onUpdate = CascadeAction.NoAction)
        {
            return ForeignKeyTo(DbObjectName.Parse(PostgresqlProvider.Instance, referencedTableName),
                referencedColumnName, fkName, onDelete, onUpdate);
        }

        public ColumnExpression ForeignKeyTo(Table referencedTable, string referencedColumnName, string? fkName = null,
            CascadeAction onDelete = CascadeAction.NoAction, CascadeAction onUpdate = CascadeAction.NoAction)
        {
            return ForeignKeyTo(referencedTable.Identifier, referencedColumnName, fkName, onDelete, onUpdate);
        }


        [Obsolete("Use Overload with PostgresqlObjectName identifier name")]
        public ColumnExpression ForeignKeyTo(DbObjectName referencedIdentifier, string referencedColumnName,
            string? fkName = null, CascadeAction onDelete = CascadeAction.NoAction,
            CascadeAction onUpdate = CascadeAction.NoAction)
        {
            return ForeignKeyTo(PostgresqlObjectName.From(referencedIdentifier), referencedColumnName, fkName, onDelete,
                onUpdate);
        }

        public ColumnExpression ForeignKeyTo(PostgresqlObjectName referencedIdentifier, string referencedColumnName,
            string? fkName = null, CascadeAction onDelete = CascadeAction.NoAction,
            CascadeAction onUpdate = CascadeAction.NoAction)
        {
            var fk = new ForeignKey(fkName ?? _parent.Identifier.ToIndexName("fkey", Column.Name))
            {
                LinkedTable = referencedIdentifier,
                ColumnNames = new[] { Column.Name },
                LinkedNames = new[] { referencedColumnName },
                OnDelete = onDelete,
                OnUpdate = onUpdate
            };

            _parent.ForeignKeys.Add(fk);

            return this;
        }

        // ---- Core.CascadeAction overloads (resolves #261) -----------------
        //
        // The four overloads above take the [Obsolete] Weasel.Postgresql.CascadeAction
        // enum. These siblings accept Weasel.Core.CascadeAction directly so callers
        // can opt out of the local enum entirely.
        //
        // To avoid call-site ambiguity with the existing overloads (which have
        // defaults), the Core variants require all three trailing arguments to be
        // passed explicitly. Once the local CascadeAction enum is removed in a
        // future major, defaults can be restored on these overloads.

        /// <summary>
        ///     Configure a foreign key from this column to a referenced table column
        ///     using <see cref="Core.CascadeAction" />. Provided alongside the
        ///     <c>[Obsolete]</c> <c>Weasel.Postgresql.CascadeAction</c> overload so
        ///     callers can migrate to the canonical cross-provider enum.
        /// </summary>
        public ColumnExpression ForeignKeyTo(string referencedTableName, string referencedColumnName,
            string? fkName, Core.CascadeAction onDelete, Core.CascadeAction onUpdate)
        {
            return ForeignKeyTo(DbObjectName.Parse(PostgresqlProvider.Instance, referencedTableName),
                referencedColumnName, fkName, onDelete, onUpdate);
        }

        /// <inheritdoc cref="ForeignKeyTo(string, string, string?, Core.CascadeAction, Core.CascadeAction)" />
        public ColumnExpression ForeignKeyTo(Table referencedTable, string referencedColumnName,
            string? fkName, Core.CascadeAction onDelete, Core.CascadeAction onUpdate)
        {
            return ForeignKeyTo(referencedTable.Identifier, referencedColumnName, fkName, onDelete, onUpdate);
        }

        /// <inheritdoc cref="ForeignKeyTo(string, string, string?, Core.CascadeAction, Core.CascadeAction)" />
        public ColumnExpression ForeignKeyTo(DbObjectName referencedIdentifier, string referencedColumnName,
            string? fkName, Core.CascadeAction onDelete, Core.CascadeAction onUpdate)
        {
            return ForeignKeyTo(PostgresqlObjectName.From(referencedIdentifier), referencedColumnName, fkName,
                onDelete, onUpdate);
        }

        /// <inheritdoc cref="ForeignKeyTo(string, string, string?, Core.CascadeAction, Core.CascadeAction)" />
        public ColumnExpression ForeignKeyTo(PostgresqlObjectName referencedIdentifier, string referencedColumnName,
            string? fkName, Core.CascadeAction onDelete, Core.CascadeAction onUpdate)
        {
            var fk = new ForeignKey(fkName ?? _parent.Identifier.ToIndexName("fkey", Column.Name))
            {
                LinkedTable = referencedIdentifier,
                ColumnNames = new[] { Column.Name },
                LinkedNames = new[] { referencedColumnName },
                DeleteAction = onDelete,
                UpdateAction = onUpdate
            };

            _parent.ForeignKeys.Add(fk);

            return this;
        }

        /// <summary>
        ///     Marks this column as being part of the parent table's primary key
        /// </summary>
        /// <returns></returns>
        public ColumnExpression AsPrimaryKey()
        {
            Column.IsPrimaryKey = true;
            Column.AllowNulls = false;
            _parent._primaryKeyColumns.Fill(Column.Name);
            return this;
        }

        public ColumnExpression AllowNulls()
        {
            Column.AllowNulls = true;
            return this;
        }

        public ColumnExpression NotNull()
        {
            Column.AllowNulls = false;
            return this;
        }

        /// <summary>
        ///     Makes this a generated column: GENERATED ALWAYS AS (expression)
        ///     STORED. PostgreSQL only supports stored generated columns.
        /// </summary>
        public ColumnExpression GeneratedAs(string expression)
        {
            Column.ComputedExpression = expression;
            Column.ComputedColumnIsStored = true;
            return this;
        }

        public ColumnExpression AddIndex(Action<IndexDefinition>? configure = null)
        {
            var index = new IndexDefinition(_parent.Identifier.ToIndexName("idx", Column.Name))
            {
                Columns = new[] { Column.Name }
            };

            if (_parent.HasIgnoredIndex(index.Name))
            {
                throw new ArgumentException($"Cannot add ignored index {index.Name} on table {_parent.Identifier}");
            }

            _parent.Indexes.Add(index);

            configure?.Invoke(index);

            return this;
        }

        public ColumnExpression AddFullTextIndex(
            string? regConfig = null,
            string? documentConfig = null,
            string? indexName = null,
            string? indexPrefix = null
        )
        {
            var index = new FullTextIndexDefinition(
                PostgresqlObjectName.From(_parent.Identifier),
                documentConfig ?? Column.Name,
                regConfig,
                indexName, indexPrefix);

            if (_parent.HasIgnoredIndex(index.Name))
            {
                throw new ArgumentException($"Cannot add ignored index {index.Name} on table {_parent.Identifier}");
            }

            _parent.Indexes.Add(index);

            return this;
        }

        /// <summary>
        ///     Mark this column as an auto-incrementing integer identity column.
        ///     PostgreSQL renders this as <c>SERIAL</c> (32-bit). For 64-bit
        ///     <c>BIGSERIAL</c> or 16-bit <c>SMALLSERIAL</c>, use
        ///     <see cref="BigAutoIncrement" /> or <see cref="SmallAutoIncrement" />.
        ///     <para>
        ///     Canonical cross-provider spelling — every provider's
        ///     <c>ColumnExpression</c> exposes <c>AutoIncrement()</c> with
        ///     provider-appropriate SQL emission, so polymorphic schema-building
        ///     code works without provider-specific casts (#270 step 10).
        ///     </para>
        /// </summary>
        public ColumnExpression AutoIncrement()
        {
            Column.Type = "SERIAL";
            return this;
        }

        /// <summary>Mark this column as a 64-bit auto-incrementing identity (<c>BIGSERIAL</c>).</summary>
        public ColumnExpression BigAutoIncrement()
        {
            Column.Type = "BIGSERIAL";
            return this;
        }

        /// <summary>Mark this column as a 16-bit auto-incrementing identity (<c>SMALLSERIAL</c>).</summary>
        public ColumnExpression SmallAutoIncrement()
        {
            Column.Type = "SMALLSERIAL";
            return this;
        }

        /// <summary>
        ///     Historical PostgreSQL-only spelling for <see cref="AutoIncrement" />.
        ///     Kept as an alias for backward compatibility; the cross-provider
        ///     canonical name is <c>AutoIncrement()</c> (#270 step 10).
        /// </summary>
        [Obsolete("Use AutoIncrement() — the cross-provider canonical name. Serial() will be removed in a future major.")]
        public ColumnExpression Serial() => AutoIncrement();

        /// <summary>
        ///     Historical PostgreSQL-only spelling for <see cref="BigAutoIncrement" />.
        /// </summary>
        [Obsolete("Use BigAutoIncrement() — the cross-provider canonical name. BigSerial() will be removed in a future major.")]
        public ColumnExpression BigSerial() => BigAutoIncrement();

        /// <summary>
        ///     Historical PostgreSQL-only spelling for <see cref="SmallAutoIncrement" />.
        /// </summary>
        [Obsolete("Use SmallAutoIncrement() — the cross-provider canonical name. SmallSerial() will be removed in a future major.")]
        public ColumnExpression SmallSerial() => SmallAutoIncrement();

        public ColumnExpression DefaultValueByString(string value)
        {
            return DefaultValueByExpression($"'{value}'");
        }

        public ColumnExpression DefaultValue(int value)
        {
            return DefaultValueByExpression(value.ToString());
        }

        public ColumnExpression DefaultValue(long value)
        {
            return DefaultValueByExpression(value.ToString());
        }

        public ColumnExpression DefaultValue(double value)
        {
            return DefaultValueByExpression(value.ToString(CultureInfo.InvariantCulture));
        }

        public ColumnExpression DefaultValueFromSequence(Sequence sequence)
        {
            return DefaultValueFromSequence(sequence.Identifier);
        }

        public ColumnExpression DefaultValueFromSequence(DbObjectName sequenceName)
        {
            return DefaultValueByExpression($"nextval('{IdentifierRules.EscapeLiteral(sequenceName.QualifiedName)}')");
        }

        public ColumnExpression DefaultValueByExpression(string expression)
        {
            Column.DefaultExpression = expression;

            return this;
        }

        public RangePartitioning PartitionByRange()
        {
            Column.IsPrimaryKey = true;
            _parent._primaryKeyColumns.Fill(Column.Name);
            return _parent.PartitionByRange(Column.Name);
        }

        /// <summary>
        ///     Partition this table using LIST partitioning of supplied values
        ///     on this column
        /// </summary>
        /// <returns></returns>
        /// <exception cref="NotImplementedException"></exception>
        public ListPartitioning PartitionByListValues()
        {
            Column.IsPrimaryKey = true;
            _parent._primaryKeyColumns.Fill(Column.Name);
            return _parent.PartitionByList(Column.Name);
        }

        /// <summary>
        ///     Partition this table using HASH partitioning on this column
        ///     using the following table suffixes as a series of partition
        ///     tables
        /// </summary>
        /// <param name="suffixNames">
        ///     List of table suffixes. Marten will create hashed partitions for each suffix that distributes
        ///     the data accordingly
        /// </param>
        public ColumnExpression PartitionByHash(params string[] suffixNames)
        {
            Column.IsPrimaryKey = true;
            _parent._primaryKeyColumns.Fill(Column.Name);
            _parent.PartitionByHash(new HashPartitioning { Columns = [Column.Name], Suffixes = suffixNames });

            return this;
        }
    }
}
