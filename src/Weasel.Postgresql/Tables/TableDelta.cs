using JasperFx.Core;
using Weasel.Core;
using Weasel.Postgresql;
using Weasel.Postgresql.Tables.Partitioning;

namespace Weasel.Postgresql.Tables;

public class TableDelta: SchemaObjectDelta<Table>, ISchemaObjectDeltaWithPostProcessing,
    ISchemaObjectDeltaWithDeferrableForeignKeys, ISchemaObjectDeltaWithReason,
    ISchemaObjectDeltaWithWithheldDrops
{
    private readonly List<string> _withheldDrops = new();

    /// <inheritdoc cref="ISchemaObjectDeltaWithWithheldDrops.WithheldDrops" />
    public IReadOnlyList<string> WithheldDrops => _withheldDrops;

    /// <summary>
    ///     Which change made this delta <see cref="SchemaPatchDifference.Invalid" />, for the
    ///     warning that precedes the drop and for the refusal that replaces it under every other
    ///     AutoCreate (weasel#600). Set by <c>determinePatchDifference</c>, which is the only place
    ///     that knows.
    /// </summary>
    public string? InvalidReason { get; private set; }



    public TableDelta(Table expected, Table? actual): base(expected, actual)
    {

    }

    private readonly HashSet<string> _deferredForeignKeys = new(StringComparer.OrdinalIgnoreCase);

    public bool HasDeferredForeignKeys => _deferredForeignKeys.Count > 0;

    public void DeferForeignKey(string name) => _deferredForeignKeys.Add(name);

    public IEnumerable<(string Name, DbObjectName LinkedTable)> ForeignKeysToCreate =>
        foreignKeysThisDeltaCreates()
            .Where(x => x.LinkedTable != null)
            .Select(x => (x.Name, x.LinkedTable!));

    private IEnumerable<ForeignKey> foreignKeysThisDeltaCreates()
        => Difference switch
        {
            SchemaPatchDifference.Create or SchemaPatchDifference.Invalid => Expected.ForeignKeys,
            SchemaPatchDifference.Update => ForeignKeys.Missing,
            _ => []
        };

    public void WriteCreateWithoutDeferredForeignKeys(Migrator rules, TextWriter writer)
        => Expected.WriteCreateStatement(rules, writer, _deferredForeignKeys);

    public void WriteDeferredForeignKeys(Migrator rules, TextWriter writer)
    {
        foreach (var foreignKey in Expected.ForeignKeys.Where(x => _deferredForeignKeys.Contains(x.Name)))
        {
            foreignKey.WriteAddStatement(Expected, writer);
        }
    }

    public IPartition[] MissingPartitions { get; private set; } = Array.Empty<IPartition>();

    public PartitionDelta PartitionDelta { get; private set; } = PartitionDelta.None;

    internal ItemDelta<TableColumn> Columns { get; private set; } = null!;
    internal ItemDelta<IndexDefinition> Indexes { get; private set; } = null!;

    internal ItemDelta<ForeignKey> ForeignKeys { get; private set; } = null!;

    internal ItemDelta<TableCheckConstraint> CheckConstraints { get; private set; } = null!;

    /// <summary>
    ///     Storage parameters the expected table declares whose value in the database differs or is absent,
    ///     one entry per relation to alter: the table itself, or each existing partition when the table is
    ///     partitioned (PostgreSQL rejects storage parameters on a partitioned parent). Only declared
    ///     parameters are compared; one that exists in the database but is not declared is left alone.
    /// </summary>
    internal StorageParameterChange[] StorageParameterChanges { get; private set; } = [];

    internal record StorageParameterChange(
        DbObjectName Target,
        (string Name, string Value, string? ActualValue)[] Parameters);

    /// <summary>
    ///     Foreign keys from OTHER tables that reference this table's primary key.
    ///     When the PK changes, these must be dropped and recreated.
    ///     Populated during <see cref="PostProcess" />.
    /// </summary>
    internal List<(Table OwnerTable, ForeignKey ForeignKey)> ReferencingForeignKeys { get; } = new();

    public SchemaPatchDifference PrimaryKeyDifference { get; private set; }

    protected override SchemaPatchDifference compare(Table expected, Table? actual)
    {
        if (actual == null)
        {
            // Nothing below this point runs, so every ItemDelta has to be built here as well --
            // against no actuals, which is exactly what a table that does not exist yet is. The
            // fields were left null, and HasChanges() threw a NullReferenceException for the one
            // case whose answer is unambiguously "yes, it needs creating" (weasel#658).
            noActuals(expected);

            return SchemaPatchDifference.Create;
        }

        _withheldDrops.Clear();

        Columns = new ItemDelta<TableColumn>(expected.Columns,
            droppable(expected, expected.Columns, actual.Columns, "column"),
            (e, a) => e.MatchesForDelta(a, expected.DetectColumnDrift));

        var expectedIndexes = expected.Indexes.Where(x => !expected.HasIgnoredIndex(x.Name)).ToArray();
        Indexes = new ItemDelta<IndexDefinition>(expectedIndexes,
            droppable(expected, expectedIndexes, actual.Indexes.Where(x => !expected.HasIgnoredIndex(x.Name)),
                "index"),
            (e, a) => e.Matches(a, Expected));

        ForeignKeys = new ItemDelta<ForeignKey>(expected.ForeignKeys,
            droppable(expected, expected.ForeignKeys, actual.ForeignKeys, "foreign key"));

        // Conservative check-constraint comparison: only the checks the expected
        // table declares participate, and actual constraints the expected table
        // doesn't know about (inline column checks, third-party constraints)
        // are never treated as extras to drop.
        var relevantActualChecks = actual.CheckConstraints
            .Where(a => expected.CheckConstraints.Any(e => e.Name.Equals(a.Name, StringComparison.OrdinalIgnoreCase)));
        CheckConstraints = new ItemDelta<TableCheckConstraint>(expected.CheckConstraints, relevantActualChecks,
            (e, a) => e.Matches(a));

        PrimaryKeyDifference = SchemaPatchDifference.None;
        if (expected.PrimaryKeyName.IsEmpty())
        {
            if (actual.PrimaryKeyName.IsNotEmpty())
            {
                PrimaryKeyDifference = SchemaPatchDifference.Update;
            }
        }
        else if (actual.PrimaryKeyName.IsEmpty())
        {
            PrimaryKeyDifference = SchemaPatchDifference.Create;
        }
        // Use case-insensitive comparison because PostgreSQL lowercases unquoted identifiers.
        // A table named "TestRecords" generates PK name pkey_TestRecords_id in code,
        // but PostgreSQL stores it as pkey_testrecords_id. See https://github.com/JasperFx/weasel/issues/224
        else if (!string.Equals(actual.PrimaryKeyName, expected.PrimaryKeyName, StringComparison.OrdinalIgnoreCase) &&
                 !string.Equals(actual.TruncatedNameIdentifier(actual.PrimaryKeyName),
                     expected.TruncatedNameIdentifier(expected.PrimaryKeyName), StringComparison.OrdinalIgnoreCase))
        {
            PrimaryKeyDifference = SchemaPatchDifference.Update;
        }
        // PK column comparison is case-insensitive for the same reason: an expected
        // case-preserved column ("Id") must match the catalog's "Id" or folded id.
        else if (!expected.PrimaryKeyColumns.SequenceEqual(actual.PrimaryKeyColumns, StringComparer.OrdinalIgnoreCase) &&
                 !expected.PrimaryKeyColumns.Select(expected.TruncatedNameIdentifier).SequenceEqual(
                     actual.PrimaryKeyColumns.Select(actual.TruncatedNameIdentifier), StringComparer.OrdinalIgnoreCase))
        {
            PrimaryKeyDifference = SchemaPatchDifference.Update;
        }

        StorageParameterChanges = compareStorageParameters(expected, actual);

        if (expected.Partitioning == null)
        {
            if (actual.Partitioning != null)
            {
                PartitionDelta = PartitionDelta.Rebuild;
            }
        }
        else
        {
            if (actual.Partitioning == null)
            {
                PartitionDelta = PartitionDelta.Rebuild;
            }
            else
            {
                PartitionDelta = expected.Partitioning.CreateDelta(expected, actual.Partitioning, out var missing);
                MissingPartitions = missing;
            }
        }

        return determinePatchDifference();
    }

    public override void WriteUpdate(Migrator rules, TextWriter writer)
    {
        if (Difference == SchemaPatchDifference.Invalid)
        {
            throw new InvalidOperationException($"TableDelta for {Expected.Identifier} is invalid");
        }

        if (Difference == SchemaPatchDifference.Create)
        {
            SchemaObject.WriteCreateStatement(rules, writer);
            return;
        }

        if (PartitionDelta == PartitionDelta.Rebuild)
        {
            writePartitionRebuild(rules, writer);
            return;
        }

        // Extra indexes
        foreach (var extra in Indexes.Extras) writer.WriteDropIndex(Expected, extra);

        // Different indexes
        foreach (var change in Indexes.Different) writer.WriteDropIndex(Expected, change.Actual);

        // A generation expression is changed by dropping and re-adding the column, and PostgreSQL takes
        // every index and constraint on that column down with it -- silently, unlike SQL Server, which
        // refuses the drop. An index that matches the model is in neither set above, so nothing put it
        // back and one apply left the schema not matching the model (weasel#638).
        var recreatedIndexes = matchedIndexesOnRegeneratedColumns();
        var recreatedForeignKeys = matchedForeignKeysOnRegeneratedColumns();

        // Dropped in place and plainly, never held back with the concurrent statements (weasel#963): the column's drop
        // below would take the index anyway, and a drop moved to the end of a script would remove the index recreated
        // after the column
        foreach (var index in recreatedIndexes) writer.WriteDropIndex(Expected, index, concurrently: false);
        foreach (var foreignKey in recreatedForeignKeys) foreignKey.WriteDropStatement(Expected, writer);

        writeMissingAndDifferentColumns(writer);

        writeForeignKeyUpdates(writer);
        writeCheckConstraintUpdates(writer);
        writeStorageParameterUpdates(writer);

        // Missing and changed indexes. This table exists, so every index written here is built against
        // rows -- which is the whole difference between a migration that blocks writes and one that does
        // not, and it is known here rather than where the index was declared.
        var concurrently = rules is PostgresqlMigrator { BuildIndexesConcurrentlyOnAlter: true };

        foreach (var indexDefinition in Indexes.Missing)
            PostgresqlMigrator.WriteIndexCreation(writer, indexDefinition.ToCreateSql(Expected, concurrently || indexDefinition.IsConcurrent, Actual));

        foreach (var change in Indexes.Different)
            PostgresqlMigrator.WriteIndexCreation(writer, change.Expected.ToCreateSql(Expected, concurrently || change.Expected.IsConcurrent, Actual));

        // ...and back
        foreach (var foreignKey in recreatedForeignKeys) foreignKey.WriteAddStatement(Expected, writer);

        foreach (var index in recreatedIndexes)
            PostgresqlMigrator.WriteIndexCreation(writer, index.ToCreateSql(Expected, concurrently || index.IsConcurrent, Actual));

        // Need to make Primary key changes before dropping extra columns
        writePrimaryKeyChanges(writer);

        // Extra columns
        foreach (var column in Columns.Extras) writer.WriteLine(column.DropColumnSql(Expected));

        if (this.PartitionDelta == PartitionDelta.Additive)
        {
            foreach (var partition in MissingPartitions)
            {
                writer.WriteLine();
                partition.WriteCreateStatement(writer, Expected);
            }
        }
    }

    /// <summary>
    ///     A change of partitioning cannot be made in place, so the table is copied aside, dropped, created
    ///     from the expected definition and filled again. Only the column changes are made against the old
    ///     table first, so the copy has every expected column to select. Indexes, the primary key, foreign
    ///     keys, check constraints and storage parameters all come from the create statement. Changing them
    ///     in place first is wasted work at best, and at worst illegal on the table that is still partitioned:
    ///     a primary key that loses the partition column fails with 0A000 (weasel#871).
    ///     <para>
    ///         The whole rebuild runs in one transaction that first takes <c>ACCESS EXCLUSIVE</c> on the
    ///         table. Without the lock, the copy aside reads a snapshot that misses a row another connection
    ///         has inserted but not yet committed, the drop then waits for that transaction, and the row is
    ///         dropped with the table (weasel#882). PostgreSQL refuses <c>LOCK TABLE</c> outside a transaction
    ///         block, so the rebuild opens one of its own unless the script it is written into already runs as
    ///         one transaction (<see cref="PostgresqlMigrator.RunsInOneTransaction" />).
    ///     </para>
    /// </summary>
    private void writePartitionRebuild(Migrator rules, TextWriter writer)
    {
        var ownTransaction = !PostgresqlMigrator.RunsInOneTransaction(writer);
        if (ownTransaction)
        {
            writer.WriteLine("begin;");
        }

        writer.WriteLine($"lock table {Expected.Identifier} in access exclusive mode;");

        writeMissingAndDifferentColumns(writer);

        // Extra columns are not dropped first: the copy back selects only the expected columns, and an
        // extra column may be the partition column, which PostgreSQL will not drop from a partitioned table.

        var columns = Expected.Columns.Select(x => x.Name).Join(", ");

        var tempName = PostgresqlObjectName.From(
            new DbObjectName(Expected.Identifier.Schema, Expected.Identifier.Name + "_temp"));
        writer.WriteLine($"create table {tempName} as select * from {Expected.Identifier};");
        writer.WriteLine($"drop table {Expected.Identifier} cascade;");

        // No concurrent index build: it cannot run inside the transaction, and the table is still empty
        Expected.WriteCreateStatement(rules, writer, _deferredForeignKeys, allowConcurrentIndexes: false);

        writer.WriteLine();

        writer.WriteLine($"insert into {Expected.Identifier}({columns}) select {columns} from {tempName};");

        writer.WriteLine($"drop table {tempName} cascade;");

        // The drop above cascaded to the foreign keys of other tables that reference this one
        foreach (var (ownerTable, fk) in ReferencingForeignKeys)
        {
            fk.WriteAddStatement(ownerTable, writer);
        }

        if (ownTransaction)
        {
            writer.WriteLine("commit;");
        }
    }

    private void writeMissingAndDifferentColumns(TextWriter writer)
    {
        // Missing columns
        foreach (var column in Columns.Missing) writer.WriteLine(column.AddColumnSql(Expected));

        // Different columns
        foreach (var change in Columns.Different)
        {
            if (change.Expected.ComputedDefinitionChanged(change.Actual))
            {
                // a generation expression can't be altered in place; the data is
                // derived, so drop + re-add is lossless
                writer.WriteLine(change.Expected.DropColumnSql(Expected));
                writer.WriteLine(change.Expected.AddColumnSql(Expected));
            }
            else if (change.Expected.Equals(change.Actual))
            {
                // same name/type — the difference is default/nullability drift
                change.Expected.WriteDriftCorrections(Expected, change.Actual, writer);
            }
            else
            {
                writer.WriteLine(change.Expected.AlterColumnTypeSql(Expected, change.Actual));
            }
        }
    }

    private void writePrimaryKeyChanges(TextWriter writer)
    {
        switch (PrimaryKeyDifference)
        {
            case SchemaPatchDifference.Invalid:
            case SchemaPatchDifference.Update:
                if (Expected.PrimaryKeyColumns.SequenceEqual(Actual!.PrimaryKeyColumns, StringComparer.OrdinalIgnoreCase))
                {
                    //for when PK constraint name changes only
                    writer.WriteLine(
                        $"alter table {Expected.Identifier} rename constraint {SchemaUtils.QuoteName(Actual!.PrimaryKeyName)} to {SchemaUtils.QuoteName(Expected.PrimaryKeyName)};");
                    break;
                }

                // CASCADE will also drop FKs from other tables that reference this PK.
                // We must recreate those FKs after the PK is altered.
                writer.WriteLine($"alter table {Expected.Identifier} drop constraint {SchemaUtils.QuoteName(Actual!.PrimaryKeyName)} CASCADE;");

                // A table that no longer declares a primary key only loses the old one (weasel#707)
                if (Expected.PrimaryKeyColumns.Count > 0)
                {
                    writer.WriteLine($"alter table {Expected.Identifier} add {Expected.PrimaryKeyDeclaration()};");
                }

                // Recreate foreign keys from other tables that were dropped by CASCADE
                foreach (var (ownerTable, fk) in ReferencingForeignKeys)
                {
                    fk.WriteAddStatement(ownerTable, writer);
                }

                break;

            case SchemaPatchDifference.Create:
                writer.WriteLine($"alter table {Expected.Identifier} add {Expected.PrimaryKeyDeclaration()};");
                break;
        }
    }

    /// <summary>
    ///     The columns this update changes by dropping and re-adding them, because their generation
    ///     expression changed.
    /// </summary>
    private HashSet<string> regeneratedColumnNames()
    {
        return Columns.Different
            .Where(x => x.Expected.ComputedDefinitionChanged(x.Actual))
            .Select(x => x.Expected.Name)
            .ToHashSet(StringComparer.OrdinalIgnoreCase);
    }

    /// <summary>
    ///     Indexes that match the model and sit on a column being regenerated, so PostgreSQL drops them
    ///     with the column and they have to be put back.
    /// </summary>
    /// <remarks>
    ///     Taken from Matched alone: an index that is Extra or Different is already dropped by the
    ///     passes above and, if Different, recreated by them.
    /// </remarks>
    private IReadOnlyList<IndexDefinition> matchedIndexesOnRegeneratedColumns()
    {
        var regenerated = regeneratedColumnNames();
        if (regenerated.Count == 0)
        {
            return [];
        }

        return Indexes.Matched
            .Where(x => x.Columns.Any(c => regenerated.Contains(SchemaUtils.Unquote(c))))
            .ToList();
    }

    /// <summary>
    ///     Foreign keys that match the model and sit on a column being regenerated. PostgreSQL drops the
    ///     constraint with the column.
    /// </summary>
    private IReadOnlyList<ForeignKey> matchedForeignKeysOnRegeneratedColumns()
    {
        var regenerated = regeneratedColumnNames();
        if (regenerated.Count == 0)
        {
            return [];
        }

        return ForeignKeys.Matched
            .Where(x => x.ColumnNames.Any(c => regenerated.Contains(SchemaUtils.Unquote(c))))
            .ToList();
    }

    private void writeForeignKeyUpdates(TextWriter writer)
    {
        foreach (var foreignKey in ForeignKeys.Missing.Where(x => !_deferredForeignKeys.Contains(x.Name)))
            foreignKey.WriteAddStatement(Expected, writer);

        foreach (var foreignKey in ForeignKeys.Extras) foreignKey.WriteDropStatement(Expected, writer);

        foreach (var change in ForeignKeys.Different)
        {
            change.Actual.WriteDropStatement(Expected, writer);

            // A deferred one goes back at the end of the migration, with the other deferred keys
            if (!_deferredForeignKeys.Contains(change.Expected.Name))
            {
                change.Expected.WriteAddStatement(Expected, writer);
            }
        }
    }

    private StorageParameterChange[] compareStorageParameters(Table expected, Table actual)
    {
        if (!expected.HasStorageParameters)
        {
            return [];
        }

        var declared = expected.DeclaredStorageParameters();

        // A partition mismatch (or a partitioned table that is not partitioned yet) is rebuilt, and the
        // rebuild creates everything with the declared parameters, so there is nothing to alter
        if ((expected.Partitioning == null) != (actual.Partitioning == null))
        {
            return [];
        }

        var targets = actual.Partitioning == null
            ? [(actual.Identifier, actual.StorageParameters)]
            : actual.PartitionStorageParameters.Select(x => (x.Key, x.Value)).ToArray();

        var changes = new List<StorageParameterChange>();
        foreach (var (target, existing) in targets)
        {
            var different = declared
                .Select(x => (x.Name, x.Value, ActualValue: existing[x.Name] as string))
                .Where(x => x.ActualValue == null || !Table.StorageValuesEqual(x.Value, x.ActualValue))
                .ToArray();

            if (different.Length > 0)
            {
                changes.Add(new StorageParameterChange(target, different));
            }
        }

        return changes.ToArray();
    }

    private void writeStorageParameterUpdates(TextWriter writer)
    {
        foreach (var change in StorageParameterChanges)
        {
            writer.WriteLine(Table.RenderAlterSet(change.Target, change.Parameters.Select(x => (x.Name, x.Value))));
        }
    }

    private void rollbackStorageParameters(TextWriter writer)
    {
        foreach (var change in StorageParameterChanges)
        {
            var restore = change.Parameters.Where(x => x.ActualValue != null).ToArray();
            if (restore.Length > 0)
            {
                writer.WriteLine(Table.RenderAlterSet(change.Target, restore.Select(x => (x.Name, x.ActualValue!))));
            }

            var reset = change.Parameters.Where(x => x.ActualValue == null).Select(x => x.Name).ToArray();
            if (reset.Length > 0)
            {
                writer.WriteLine(Table.RenderAlterReset(change.Target, reset));
            }
        }
    }

    private void writeCheckConstraintUpdates(TextWriter writer)
    {
        // Extras never appear here — unknown actual checks are filtered out of
        // the comparison entirely (see the delta construction)
        foreach (var check in CheckConstraints.Missing)
            writer.WriteLine($"alter table {Expected.Identifier} add {Table.CheckConstraintDeclaration(check)};");

        foreach (var change in CheckConstraints.Different)
        {
            writer.WriteLine($"alter table {Expected.Identifier} drop constraint {SchemaUtils.QuoteName(change.Actual.Name)};");
            writer.WriteLine($"alter table {Expected.Identifier} add {Table.CheckConstraintDeclaration(change.Expected)};");
        }
    }

    public override void WriteRollback(Migrator rules, TextWriter writer)
    {
        if (Actual == null)
        {
            Expected.WriteDropStatement(rules, writer);
            return;
        }

        rollbackStorageParameters(writer);

        foreach (var foreignKey in ForeignKeys.Missing) foreignKey.WriteDropStatement(Expected, writer);

        foreach (var change in ForeignKeys.Different) change.Expected.WriteDropStatement(Expected, writer);

        // roll back check-constraint changes: drop what was added, restore what was replaced
        foreach (var check in CheckConstraints.Missing)
            writer.WriteLine($"alter table {Expected.Identifier} drop constraint if exists {SchemaUtils.QuoteName(check.Name)};");

        foreach (var change in CheckConstraints.Different)
        {
            writer.WriteLine($"alter table {Expected.Identifier} drop constraint if exists {SchemaUtils.QuoteName(change.Expected.Name)};");
            writer.WriteLine($"alter table {Expected.Identifier} add {Table.CheckConstraintDeclaration(change.Actual)};");
        }

        // Extra columns
        foreach (var column in Columns.Extras) writer.WriteLine(column.AddColumnSql(Expected));

        // Different columns
        foreach (var change1 in Columns.Different)
        {
            if (change1.Expected.ComputedDefinitionChanged(change1.Actual))
            {
                // restore the actual column definition by drop + re-add
                writer.WriteLine(change1.Expected.DropColumnSql(Expected));
                writer.WriteLine(change1.Actual.AddColumnSql(Expected));
            }
            else if (change1.Expected.Equals(change1.Actual))
            {
                change1.Actual.WriteDriftCorrections(Expected, change1.Expected, writer);
            }
            else
            {
                writer.WriteLine(change1.Actual.AlterColumnTypeSql(Actual, change1.Expected));
            }
        }

        foreach (var change in ForeignKeys.Different) change.Actual.WriteAddStatement(Expected, writer);

        rollbackIndexes(writer);

        // Missing columns
        foreach (var column in Columns.Missing) writer.WriteLine(column.DropColumnSql(Expected));

        foreach (var foreignKey in ForeignKeys.Extras) foreignKey.WriteAddStatement(Expected, writer);

        switch (PrimaryKeyDifference)
        {
            case SchemaPatchDifference.Invalid:
            case SchemaPatchDifference.Update:
                // Rolling back a removed primary key: there is no expected one to drop (weasel#707)
                if (Expected.PrimaryKeyColumns.Count > 0)
                {
                    writer.WriteLine(
                        $"alter table {Expected.Identifier} drop constraint if exists {Expected.PrimaryKeyName};");
                }

                writer.WriteLine($"alter table {Expected.Identifier} add {Actual.PrimaryKeyDeclaration()};");
                break;

            case SchemaPatchDifference.Create:
                writer.WriteLine(
                    $"alter table {Expected.Identifier} drop constraint if exists {Expected.PrimaryKeyName};");
                break;
        }
    }

    public void PostProcess(IList<ISchemaObjectDelta> allDeltas)
    {
        correctForeignKeysToPartitionedTables(allDeltas);

        ReferencingForeignKeys.Clear();

        // When this table's PK is changing, find FKs from other tables that reference it.
        // Those FKs will be dropped by CASCADE and must be recreated after the PK is altered.
        // A partitioning rebuild drops the whole table with CASCADE, whether its PK changes or not.
        if ((PrimaryKeyDifference is SchemaPatchDifference.Invalid or SchemaPatchDifference.Update
             && Expected.PrimaryKeyColumns.Any()) || PartitionDelta == PartitionDelta.Rebuild)
        {
            var position = allDeltas.IndexOf(this);

            foreach (var otherDelta in allDeltas.OfType<TableDelta>())
            {
                if (ReferenceEquals(otherDelta, this)) continue;

                // The other delta's foreign keys have to be final before they are sorted below
                otherDelta.correctForeignKeysToPartitionedTables(allDeltas);

                // Check expected FKs that reference this table
                foreach (var fk in otherDelta.Expected.ForeignKeys)
                {
                    if (fk.LinkedTable == null ||
                        !fk.LinkedTable.QualifiedName.Equals(Expected.Identifier.QualifiedName,
                            StringComparison.OrdinalIgnoreCase))
                    {
                        continue;
                    }

                    if (!otherDelta.writesForeignKey(fk))
                    {
                        ReferencingForeignKeys.Add((otherDelta.Expected, fk));
                        continue;
                    }

                    // A key the other table's own delta adds is left to it, after any column it needs: put
                    // back here as well, it went on twice (42710), or before its column existed (42703)
                    // (weasel#883). If that delta comes first, the key waits until the end of the
                    // migration, since it needs the primary key this delta has not built yet.
                    if (allDeltas.IndexOf(otherDelta) < position)
                    {
                        otherDelta.DeferForeignKey(fk.Name);
                    }
                }
            }
        }
    }

    private bool _correctedForPartitionedTables;

    /// <summary>
    ///     Read the foreign keys to partitioned tables against the other tables of the migration. Run by
    ///     this delta's own <see cref="PostProcess" />, or earlier by another delta that needs this one's
    ///     foreign keys final, whichever comes first.
    /// </summary>
    private void correctForeignKeysToPartitionedTables(IList<ISchemaObjectDelta> allDeltas)
    {
        if (_correctedForPartitionedTables) return;
        _correctedForPartitionedTables = true;

        if (Actual?.Partitioning == null) return;

        var others = allDeltas.OfType<TableDelta>().Select(x => x.Actual)
            .Where(x => x?.Partitioning != null).Select(x => x!).ToArray();

        Actual.ReadOtherTables(others);

        // Correct the foreign keys
        Difference = compare(Expected, Actual);
    }

    /// <summary>
    ///     Does this delta add <paramref name="foreignKey" /> itself? It does when it creates or rebuilds
    ///     the whole table, and otherwise when the key is missing or different.
    /// </summary>
    private bool writesForeignKey(ForeignKey foreignKey)
    {
        if (Difference is not (SchemaPatchDifference.None or SchemaPatchDifference.Update)) return true;
        if (PartitionDelta == PartitionDelta.Rebuild) return true;

        return ForeignKeys.Missing.Any(x => x.Name.Equals(foreignKey.Name, StringComparison.OrdinalIgnoreCase))
               || ForeignKeys.Different.Any(x =>
                   x.Expected.Name.Equals(foreignKey.Name, StringComparison.OrdinalIgnoreCase));
    }

    private void rollbackIndexes(TextWriter writer)
    {
        // Missing indexes
        foreach (var indexDefinition in Indexes.Missing) writer.WriteDropIndex(Expected, indexDefinition);

        // Extra indexes
        foreach (var extra in Indexes.Extras) PostgresqlMigrator.WriteIndexCreation(writer, extra.ToCreateSql(Actual!));

        // Different indexes. The drop stays in place, because the index is created again right after it under the same
        // name, so it is written plainly even for a concurrent index (weasel#963): held back to the end of a script,
        // it would run after that creation
        foreach (var change in Indexes.Different)
        {
            writer.WriteDropIndex(Actual!, change.Expected, concurrently: false);
            PostgresqlMigrator.WriteIndexCreation(writer, change.Actual.ToCreateSql(Actual!));
        }
    }

    /// <summary>
    ///     The actual objects this delta is allowed to consider for removal. On an
    ///     <see cref="ITable.AddOnlyMigrations" /> table the actual side is narrowed to what the
    ///     model declares, so an undeclared object never becomes an Extra and is never dropped
    ///     (weasel#629). Otherwise everything the catalog reported is in play, exactly as before.
    /// </summary>
    private IEnumerable<T> droppable<T>(Table expected, IEnumerable<T> expectedItems,
        IEnumerable<T> actualItems, string kind) where T : INamed
        => expected.AddOnlyMigrations
            ? AddOnlyMigration.DeclaredOnly(expectedItems, actualItems, kind, _withheldDrops)
            : actualItems;

    private SchemaPatchDifference determinePatchDifference()
    {
        InvalidReason = null;

        if (!HasChanges())
        {
            return SchemaPatchDifference.None;
        }

        // If there are any columns that are different and at least one cannot
        // automatically generate an `ALTER TABLE` statement, the patch is invalid
        var unalterable = Columns.Different.Where(x => !x.Expected.CanAlter(x.Actual)).ToArray();
        if (unalterable.Any())
        {
            InvalidReason =
                $"{unalterable.Select(x => $"column '{x.Expected.Name}'").Join(" and ")} cannot be altered in place";
            return SchemaPatchDifference.Invalid;
        }

        // If there are any missing columns and at least one
        // cannot generate an `ALTER TABLE * ADD COLUMN` statement
        var unaddable = Columns.Missing.Where(x => !x.CanAdd()).ToArray();
        if (unaddable.Any())
        {
            InvalidReason =
                $"{unaddable.Select(x => $"column '{x.Name}'").Join(" and ")} cannot be added to an existing table";
            return SchemaPatchDifference.Invalid;
        }

        var differences = new (SchemaPatchDifference Difference, string Reason)[]
        {
            (Columns.Difference(), "a column change cannot be applied incrementally"),
            (ForeignKeys.Difference(), "a foreign key change cannot be applied incrementally"),
            (Indexes.Difference(), "an index change cannot be applied incrementally"),
            (CheckConstraints.Difference(), "a check constraint change cannot be applied incrementally"),
            // Always Update when it differs, never Invalid: ALTER TABLE ... SET (...) applies in
            // place on any existing table. So this entry can never be the MinBy winner that sets
            // InvalidReason, and the reason text exists only to describe the row.
            (StorageParameterChanges.Length > 0 ? SchemaPatchDifference.Update : SchemaPatchDifference.None,
                "a storage parameter change is applied in place and is never invalid"),
            // A primary key added to an existing table is an Update of that table: a table-level Create
            // means "the table is missing" and writes only CREATE TABLE IF NOT EXISTS (weasel#707)
            (PrimaryKeyDifference == SchemaPatchDifference.Create ? SchemaPatchDifference.Update : PrimaryKeyDifference,
                "the primary key cannot be changed in place"),
            (partitionDifference(), "the table's partitioning cannot be changed in place")
        };

        var worst = differences.MinBy(x => x.Difference);
        if (worst.Difference == SchemaPatchDifference.Invalid)
        {
            InvalidReason = worst.Reason;
        }

        return worst.Difference;
    }

    private SchemaPatchDifference partitionDifference()
    {
        switch (this.PartitionDelta)
        {
            case PartitionDelta.None:
                return SchemaPatchDifference.None;
            case PartitionDelta.Additive:
                return SchemaPatchDifference.Update;
            case PartitionDelta.Rebuild:
                return SchemaPatchDifference.Update;
        }

        return SchemaPatchDifference.None;
    }

    /// <summary>
    ///     Populate the deltas for a table that is not in the database at all: every column, index,
    ///     foreign key and check constraint the expected table declares is missing.
    /// </summary>
    private void noActuals(Table expected)
    {
        _withheldDrops.Clear();

        Columns = ItemDelta<TableColumn>.AllMissing(expected.Columns);
        Indexes = ItemDelta<IndexDefinition>.AllMissing(
            expected.Indexes.Where(x => !expected.HasIgnoredIndex(x.Name)));
        ForeignKeys = ItemDelta<ForeignKey>.AllMissing(expected.ForeignKeys);
        CheckConstraints = ItemDelta<TableCheckConstraint>.AllMissing(expected.CheckConstraints);
        StorageParameterChanges = [];
    }

    public bool HasChanges()
    {
        // A table that is not there yet has to be created, whatever else is or is not declared on it.
        if (Actual == null) return true;

        return Columns.HasChanges() || Indexes.HasChanges() || ForeignKeys.HasChanges() ||
               CheckConstraints.HasChanges() ||
               StorageParameterChanges.Length > 0 ||
               PrimaryKeyDifference != SchemaPatchDifference.None || PartitionDelta != PartitionDelta.None;
    }

    public override string ToString()
    {
        return $"TableDelta for {Expected.Identifier}";
    }
}
