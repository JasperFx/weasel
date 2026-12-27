#nullable enable
namespace Weasel.Storage;

/// <summary>
///     The order a save sends its single-document writes in, so a foreign key between two document tables is never
///     violated inside one save: a referenced document is written before what references it, and deleted after it
///     (weasel#972). Polecat (polecat#1255) and Fisher (fisher#797) each carried this; the store supplies what an
///     operation is through delegates and keeps only those.
/// </summary>
/// <remarks>
///     <para>
///         <b>What it moves.</b> Only a contiguous run of operations the store calls movable (single-document
///         writes and deletes by id), and only a run that touches two or more tables with a foreign key between
///         them. Anything else is a fence no operation is moved across, because it may read what an earlier write
///         left.
///     </para>
///     <para>
///         <b>The order.</b> The run's deletes first, the referencing tables' before the tables they reference, then
///         its writes, the referenced tables' first. Tables are ranked by <see cref="ForeignKeyOrdering.TryReferencedFirst{T}" />
///         over the tables in the order they first appear in the run, and operations are grouped by that rank.
///         Within one table the queue order stands: the sort is stable. A table's foreign key into itself is
///         ignored, so its rows keep the order they were queued in, which is what a parent-then-child save needs.
///     </para>
///     <para>
///         <b>When it leaves a run alone.</b> When the same conflict key is both written and deleted in the run,
///         because moving the delete ahead of the write would change what the save leaves behind; when the tables'
///         foreign keys form a cycle, which no order satisfies; and when the store cannot name the table of one of
///         the run's operations.
///     </para>
///     <para>
///         The list passed in is never changed. When nothing moves, the same instance comes back.
///     </para>
/// </remarks>
public static class ForeignKeyWriteOrder
{
    /// <summary>
    ///     <paramref name="operations" /> with each movable run in foreign key order, or the same list when nothing
    ///     needs to move.
    /// </summary>
    /// <param name="operations">The queued operations, in queue order.</param>
    /// <param name="isMovable">Whether an operation may be moved within its run; anything else is a fence.</param>
    /// <param name="tableOf">
    ///     The table a movable operation writes to or deletes from. <see langword="null" /> leaves the operation's
    ///     whole run as queued.
    /// </param>
    /// <param name="references">The tables a table's foreign keys reference.</param>
    /// <param name="isDelete">Whether a movable operation is a delete rather than a write.</param>
    /// <param name="conflictKey">
    ///     What identifies the thing a movable operation touches, such that a key both written and deleted in one run
    ///     leaves that run as queued: the table and document id for a store that knows the id of every write, or
    ///     just the table for one that does not.
    /// </param>
    public static IReadOnlyList<TOperation> Arrange<TOperation, TTable, TKey>(
        IReadOnlyList<TOperation> operations,
        Func<TOperation, bool> isMovable,
        Func<TOperation, TTable?> tableOf,
        Func<TTable, IEnumerable<TTable>> references,
        Func<TOperation, bool> isDelete,
        Func<TOperation, TKey> conflictKey)
        where TTable : class
        where TKey : notnull
    {
        ArgumentNullException.ThrowIfNull(operations);
        ArgumentNullException.ThrowIfNull(isMovable);
        ArgumentNullException.ThrowIfNull(tableOf);
        ArgumentNullException.ThrowIfNull(references);
        ArgumentNullException.ThrowIfNull(isDelete);
        ArgumentNullException.ThrowIfNull(conflictKey);

        if (operations.Count < 2) return operations;

        List<TOperation>? arranged = null;

        var start = 0;
        while (start < operations.Count)
        {
            if (!isMovable(operations[start]))
            {
                start++;
                continue;
            }

            var end = start + 1;
            while (end < operations.Count && isMovable(operations[end])) end++;

            if (end - start > 1 &&
                ordered(operations, start, end, tableOf, references, isDelete, conflictKey) is { } inOrder)
            {
                arranged ??= [.. operations];
                for (var i = 0; i < inOrder.Length; i++) arranged[start + i] = inOrder[i];
            }

            start = end;
        }

        return arranged ?? operations;
    }

    /// <summary>
    ///     The run [start, end) in foreign key order, or null when it needs none or must be left as queued.
    /// </summary>
    private static TOperation[]? ordered<TOperation, TTable, TKey>(IReadOnlyList<TOperation> operations, int start,
        int end, Func<TOperation, TTable?> tableOf, Func<TTable, IEnumerable<TTable>> references,
        Func<TOperation, bool> isDelete, Func<TOperation, TKey> conflictKey)
        where TTable : class
        where TKey : notnull
    {
        // The run's tables, in the order they first appear
        var tables = new List<TTable>();
        var tableSet = new HashSet<TTable>();
        var tableAt = new TTable[end - start];
        var deleteAt = new bool[end - start];
        for (var i = start; i < end; i++)
        {
            if (tableOf(operations[i]) is not { } table) return null;
            tableAt[i - start] = table;
            deleteAt[i - start] = isDelete(operations[i]);
            if (tableSet.Add(table)) tables.Add(table);
        }

        if (tables.Count < 2) return null;

        // What each table references among the run's other tables
        var referenced = new Dictionary<TTable, List<TTable>>();
        var anyReference = false;
        foreach (var table in tables)
        {
            var targets = new List<TTable>();
            foreach (var target in references(table))
            {
                if (target is null || Equals(target, table) || !tableSet.Contains(target) || targets.Contains(target))
                {
                    continue;
                }

                targets.Add(target);
            }

            referenced[table] = targets;
            anyReference |= targets.Count > 0;
        }

        if (!anyReference) return null;

        if (!ForeignKeyOrdering.TryReferencedFirst(tables, x => referenced[x], out var ranked)) return null;

        var ranks = new Dictionary<TTable, int>(ranked.Count);
        for (var i = 0; i < ranked.Count; i++) ranks[ranked[i]] = i;

        // A key both written and deleted in the run keeps the run as queued
        var writes = new HashSet<TKey>();
        var deletes = new HashSet<TKey>();
        for (var i = start; i < end; i++)
        {
            var key = conflictKey(operations[i]);
            var delete = deleteAt[i - start];
            if ((delete ? writes : deletes).Contains(key)) return null;
            (delete ? deletes : writes).Add(key);
        }

        // Deletes first, referencing tables before referenced ones; then writes, referenced tables first
        int sortKey(int index)
        {
            var rank = ranks[tableAt[index - start]];
            return deleteAt[index - start] ? -1 - rank : rank;
        }

        var indexes = Enumerable.Range(start, end - start).ToArray();
        var sorted = indexes.OrderBy(sortKey).ToArray(); // OrderBy is stable

        if (sorted.SequenceEqual(indexes)) return null;

        return sorted.Select(i => operations[i]).ToArray();
    }
}
