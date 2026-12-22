# Version-Checked Deletes

`Weasel.Storage` has a shared hook for deleting a document only while it is still at the version the caller
expects (weasel#962). It is the plumbing behind `DeleteExpectedVersion` and `DeleteExpectedRevision` in Marten,
Polecat and Fisher. Weasel builds the statement, binds it and counts what it deleted; the store decides what a
failed check throws. None of the existing delete statements change.

## The rules

A version-checked delete matches a row only when all of these hold:

- the row exists;
- its version or revision is **equal** to the expected one. That goes for a numeric revision too: a delete
  expecting revision 3 matches a row at revision 3, and not one at 2 or 4;
- on a conjoined table, it belongs to the tenant;
- on a table that soft-deletes, it is not already marked deleted.

Anything else deletes nothing, and the delete reports a concurrency failure. A missing row and a row that was
already deleted are failures, the same as a stale version, so soft-deleting a document twice fails the second
time. A soft delete sets the deleted flag and the deleted-at column and leaves the version and revision alone.

## Describing the table and rendering the statement

A store describes the document table's columns with a `VersionCheckedDeleteTable` and renders the statement
once, with the engine's dialect, for the delete style and the kind of expectation. Then it asks the statement
for one `VersionCheckedDeletion` per delete:

<!-- snippet: sample_building_a_version_checked_delete -->
<a id='snippet-sample_building_a_version_checked_delete'></a>
```cs
var table = new VersionCheckedDeleteTable(_table)
{
    GuidVersionColumn = "guid_version",
    RevisionColumn = "revision",
    TenantIdColumn = conjoined ? "tenant_id" : null,
    DeletedColumn = style == VersionCheckedDeleteStyle.Soft || softDeletingTable ? "is_deleted" : null,
    DeletedAtColumn = style == VersionCheckedDeleteStyle.Soft ? "deleted_at" : null
};

// Render once per table, delete style and kind; reuse for every delete.
var statement = new VersionCheckedDeleteStatement(Dialect, table, style, kind);

var deletion = kind == ExpectedVersionKind.GuidVersion
    ? statement.ForExpectedVersion(typeof(VersionCheckedDoc), expected.Id, expected.Id, expected.Version)
    : statement.ForExpectedRevision(typeof(VersionCheckedDoc), expected.Id, expected.Id, expected.Revision);

// Required on a conjoined table, ignored otherwise.
deletion.TenantId = expected.Tenant;
```
<sup><a href='https://github.com/JasperFx/weasel/blob/master/src/Weasel.Core.Tests/Storage/VersionCheckedDeleteScenarios.cs#L297-L318' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_building_a_version_checked_delete' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

The names are written into the SQL exactly as given, so pass them quoted the way the store quotes them. The
shipped dialects are:

| Dialect | Returns the deleted id with | Soft-delete flag | Default deleted-at |
|---------|-----------------------------|------------------|--------------------|
| `PostgresqlVersionCheckedDeleteDialect` | `returning id` | `true` / `false` | `now()` |
| `SqlServerVersionCheckedDeleteDialect` | `output deleted.id` / `output inserted.id` | `1` / `0` | `SYSDATETIMEOFFSET()` |
| `SqliteVersionCheckedDeleteDialect` | `returning id` (SQLite 3.35+) | `1` / `0` | ISO-8601 UTC text |

When the store stamps deleted-at some other way, set `DeletedAtValueSql` to its own expression. The
statement's parameter slots are the id, the expected value, then the tenant when `TenantIdColumn` is set.

## Running it and reading the result

A `VersionCheckedDeletion` is an ordinary storage operation, so it goes into a unit of work's batch next to
everything else. Its statement returns the id of the row it deleted, which matters in two ways:

- It is **not** an `IDeletion` and not a `NoDataReturnedCall`. The batch reader hands it a result set like any
  other query, and the operations after it keep their own result sets.
- After postprocessing, `RowsAffected` is 1 when the check held and 0 when it failed.

When nothing was deleted, the deletion records JasperFx's `ConcurrencyException` for the document type and id.
To raise something else, set `FailureFactory`. Return `null` from it to record nothing and read `RowsAffected`
yourself. Like every other failure in a batch, it is thrown after the whole batch has run, and it is the store's
transaction that rolls the batch back.

`StorageChangeSet` reports a version-checked delete in `Deleted`, with its id.

Without a store `IStorageDialect`, the parameters are typed from their values (a `Guid` as `DbType.Guid`, a
`long` as `DbType.Int64`), which suits PostgreSQL and SQL Server columns of those types. A store whose columns
are typed differently, such as Fisher's Guids kept as text, sets `Dialect`.

## From a closed-shape storage

Storages built on the closed-shape family get two new members on `IDocumentStorage<T, TId>`:

```csharp
IVersionCheckedDeletion DeleteForIdExpectedVersion(TId id, Guid version, string tenantId);
IVersionCheckedDeletion DeleteForIdExpectedRevision(TId id, long revision, string tenantId);
```

They throw `InvalidOperationException` when the document type does not use that concurrency mode: Guid optimistic
concurrency for the first, numeric revisions for the second. The storage asks its rules object for the statement
the first time it needs one of each kind and keeps it. It fills in the tenant, the store's dialect and the raw id's
SQL type, then passes each deletion to `ConfigureVersionCheckedDeletion`. A sub-class storage delegates to its
hierarchy root. The store supplies the statement from its `IClosedShapeStorageRules`:

<!-- snippet: sample_store_rules_supplying_a_version_checked_delete -->
<a id='snippet-sample_store_rules_supplying_a_version_checked_delete'></a>
```cs
/// <summary>
///     A store's half: render the statement from its own mapping, in the delete style its ordinary
///     Delete uses, and raise its own exception when the check fails.
/// </summary>
internal sealed class VersionCheckingRules: FakeRules<Doc>, IClosedShapeStorageRules<Doc, Guid>
{
    public List<ExpectedVersionKind> StatementsBuilt { get; } = [];

    public VersionCheckedDeleteStatement BuildVersionCheckedDeleteStatement(IDocumentStorage<Doc, Guid> storage,
        ExpectedVersionKind kind)
    {
        StatementsBuilt.Add(kind);

        var table = new VersionCheckedDeleteTable(storage.TableName.QualifiedName)
        {
            GuidVersionColumn = "mt_version",
            RevisionColumn = "mt_version",
            TenantIdColumn = storage.TenancyStyle == TenancyStyle.Conjoined ? "tenant_id" : null,
            DeletedColumn = "mt_deleted",
            DeletedAtColumn = "mt_deleted_at"
        };

        return new VersionCheckedDeleteStatement(PostgresqlVersionCheckedDeleteDialect.Instance, table,
            VersionCheckedDeleteStyle.Soft, kind);
    }

    public void ConfigureVersionCheckedDeletion(VersionCheckedDeletion deletion)
        => deletion.FailureFactory = d => new ConcurrencyException(
            $"{d.DocumentType.Name} #{d.Id} was not at {d.Expected}", d.DocumentType, d.Id);
}
```
<sup><a href='https://github.com/JasperFx/weasel/blob/master/src/Weasel.Core.Tests/Storage/version_checked_deletes.cs#L313-L346' title='Snippet source file'>snippet source</a> | <a href='#snippet-sample_store_rules_supplying_a_version_checked_delete' title='Start of snippet'>anchor</a></sup>
<!-- endSnippet -->

Both rules members have default bodies. A store that does not implement `BuildVersionCheckedDeleteStatement`
gets a `NotSupportedException` from the storage, and so does a storage implemented outside Weasel before these
members existed.
