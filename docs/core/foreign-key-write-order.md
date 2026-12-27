# Foreign Key Write Order

A document store that lets one document table reference another needs to send a save's writes in an order
that never violates the foreign key: the referenced document written before what references it, and deleted
after it. `Weasel.Storage` has two pieces for that (weasel#972).

## `ForeignKeyOrdering.TryReferencedFirst`

`ForeignKeyOrdering.ReferencedFirst` orders items so each comes after what it references, and leaves a cycle in
whatever order its walk reached. `TryReferencedFirst` gives the same order, or `false` when the references form
a cycle, for a caller that would rather leave things as they were:

```cs
if (ForeignKeyOrdering.TryReferencedFirst(tables, table => table.ReferencedTables, out var ordered))
{
    // every table after the tables it references
}
```

A table that references itself is not a cycle, and a reference to something outside the items is ignored.

## `ForeignKeyWriteOrder.Arrange`

`ForeignKeyWriteOrder.Arrange` reorders a save's queued operations. The store says what each operation is
through delegates:

```cs
var arranged = ForeignKeyWriteOrder.Arrange(
    operations,
    isMovable: isSingleDocumentWriteOrDeleteById,
    tableOf: op => mappingFor(op.DocumentType),
    references: mapping => mapping.ForeignKeys.Select(x => mappingFor(x.ReferencedType)),
    isDelete: op => op is IDeletion,
    conflictKey: op => (mappingFor(op.DocumentType), op.TenantId, op.DocumentId));
```

- Only a contiguous **run** of movable operations is reordered. Anything else is a fence that nothing moves
  across, since it may read what an earlier write left.
- Within a run, deletes go first, referencing tables before the tables they reference, then writes,
  referenced tables first. Within one table the queue order stands.
- A run is left as queued when the tables' foreign keys form a cycle, when the same **conflict key** is both
  written and deleted in it, or when `tableOf` returns `null` for one of its operations. The conflict key is
  the document (table, tenant and id) for a store that knows the id of every write, or the table alone for one
  that does not.
- The list passed in is never changed, and when nothing moves the same instance comes back.
