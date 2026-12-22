using System.Data.Common;
using JasperFx;
using NSubstitute;
using Shouldly;
using Weasel.Core;
using Weasel.Storage;
using Xunit;

namespace Weasel.Core.Tests.StorageHelpers;

/// <summary>
///     weasel#962: the version-checked delete run live, the same facts on every engine. Linked into
///     Weasel.Postgresql.Tests and Weasel.SqlServer.Tests; SQLite runs it in-memory here. Each engine
///     supplies its dialect, its column types and how a list of operations is executed.
/// </summary>
/// <remarks>
///     The contract (Jeremy, 2026-12-22): a delete with an expected version or revision where the row
///     is missing or already deleted is a concurrency failure; a version-checked soft delete matches
///     only a row that is not already marked deleted; a numeric revision matches only when it is equal
///     to the current one.
/// </remarks>
public abstract class VersionCheckedDeleteScenarios: IAsyncLifetime
{
    private readonly string _table = "weasel962_" + Guid.NewGuid().ToString("N")[..12];
    private DbConnection _connection = null!;

    protected abstract IVersionCheckedDeleteDialect Dialect { get; }

    /// <summary>The store dialect the deletion types its parameters with; null leaves it to the provider.</summary>
    protected virtual IStorageDialect? StorageDialect => null;

    protected abstract Task<DbConnection> OpenAsync();

    protected abstract string TextType { get; }
    protected abstract string GuidType { get; }
    protected abstract string LongType { get; }
    protected abstract string FlagType { get; }
    protected abstract string TimestampType { get; }

    /// <summary>Run the operations as the engine's stores do: one batch, or one command each.</summary>
    protected abstract Task ExecuteAsync(DbConnection connection, IReadOnlyList<Weasel.Storage.IStorageOperation> operations);

    public async ValueTask InitializeAsync()
    {
        _connection = await OpenAsync();
        await runAsync(
            $"create table {_table} (id {TextType} not null, tenant_id {TextType} not null, " +
            $"guid_version {GuidType} not null, revision {LongType} not null, is_deleted {FlagType} not null, " +
            $"deleted_at {TimestampType} null, primary key (id, tenant_id))");
    }

    public async ValueTask DisposeAsync()
    {
        try
        {
            await runAsync($"drop table {_table}");
        }
        finally
        {
            await _connection.DisposeAsync();
        }
    }

    public static TheoryData<VersionCheckedDeleteStyle, ExpectedVersionKind> Shapes() => new()
    {
        { VersionCheckedDeleteStyle.Hard, ExpectedVersionKind.GuidVersion },
        { VersionCheckedDeleteStyle.Hard, ExpectedVersionKind.NumericRevision },
        { VersionCheckedDeleteStyle.Soft, ExpectedVersionKind.GuidVersion },
        { VersionCheckedDeleteStyle.Soft, ExpectedVersionKind.NumericRevision }
    };

    // ---- the happy path ----

    [Theory]
    [MemberData(nameof(Shapes))]
    public async Task deletes_when_the_expectation_holds(VersionCheckedDeleteStyle style, ExpectedVersionKind kind)
    {
        var row = await seedAsync();
        var deletion = deletionFor(style, kind, row);

        await ExecuteAsync(_connection, [deletion]);

        deletion.RowsAffected.ShouldBe(1);
        var stored = await readAsync(row.Id);
        if (style == VersionCheckedDeleteStyle.Hard)
        {
            stored.ShouldBeNull();
        }
        else
        {
            // Marked deleted and stamped, and the version and revision are left alone.
            stored.ShouldNotBeNull();
            stored.Deleted.ShouldBeTrue();
            stored.HasDeletedAt.ShouldBeTrue();
            stored.Version.ShouldBe(row.Version);
            stored.Revision.ShouldBe(row.Revision);
        }
    }

    // ---- contract 1: a stale, missing or already-deleted row is a concurrency failure ----

    [Theory]
    [MemberData(nameof(Shapes))]
    public async Task a_stale_expectation_is_a_concurrency_failure(VersionCheckedDeleteStyle style,
        ExpectedVersionKind kind)
    {
        var row = await seedAsync();
        var deletion = deletionFor(style, kind, row with { Version = Guid.NewGuid(), Revision = row.Revision + 1 });

        var failure = await Should.ThrowAsync<ConcurrencyException>(() => ExecuteAsync(_connection, [deletion]));

        failure.DocType.ShouldBe(typeof(VersionCheckedDoc).FullName);
        failure.Id.ShouldBe(row.Id);
        deletion.RowsAffected.ShouldBe(0);
        (await readAsync(row.Id)).ShouldBe(row.AsStored());
    }

    [Theory]
    [MemberData(nameof(Shapes))]
    public async Task a_missing_row_is_a_concurrency_failure(VersionCheckedDeleteStyle style, ExpectedVersionKind kind)
    {
        var deletion = deletionFor(style, kind, new SeededRow("never-stored", "*DEFAULT*", Guid.NewGuid(), 1, false));

        await Should.ThrowAsync<ConcurrencyException>(() => ExecuteAsync(_connection, [deletion]));

        deletion.RowsAffected.ShouldBe(0);
    }

    [Theory]
    [MemberData(nameof(Shapes))]
    public async Task deleting_twice_with_the_same_expectation_is_a_concurrency_failure(
        VersionCheckedDeleteStyle style, ExpectedVersionKind kind)
    {
        var row = await seedAsync();
        await ExecuteAsync(_connection, [deletionFor(style, kind, row)]);
        var stamped = await readAsync(row.Id);

        var second = deletionFor(style, kind, row);
        await Should.ThrowAsync<ConcurrencyException>(() => ExecuteAsync(_connection, [second]));

        second.RowsAffected.ShouldBe(0);

        // A soft-deleted row is not re-stamped by the refused second delete.
        (await readAsync(row.Id)).ShouldBe(stamped);
    }

    // ---- contract 2: a version-checked soft delete matches only a row not already marked deleted ----

    [Theory]
    [MemberData(nameof(Shapes))]
    public async Task a_row_already_marked_deleted_is_a_concurrency_failure(VersionCheckedDeleteStyle style,
        ExpectedVersionKind kind)
    {
        // A hard delete against a table that soft-deletes refuses a deleted row too: the guard is the
        // table's, not the style's.
        var row = await seedAsync(deleted: true);
        var deletion = deletionFor(style, kind, row, softDeletingTable: true);

        await Should.ThrowAsync<ConcurrencyException>(() => ExecuteAsync(_connection, [deletion]));

        deletion.RowsAffected.ShouldBe(0);
        (await readAsync(row.Id)).ShouldBe(row.AsStored());
    }

    // ---- contract 3: a numeric revision matches only on equality ----

    [Theory]
    [InlineData(VersionCheckedDeleteStyle.Hard)]
    [InlineData(VersionCheckedDeleteStyle.Soft)]
    public async Task a_revision_matches_only_when_it_equals_the_current_one(VersionCheckedDeleteStyle style)
    {
        var row = await seedAsync(revision: 3);

        foreach (var wrong in new long[] { 2, 4, 0 })
        {
            var refused = deletionFor(style, ExpectedVersionKind.NumericRevision, row with { Revision = wrong });
            await Should.ThrowAsync<ConcurrencyException>(() => ExecuteAsync(_connection, [refused]));
            refused.RowsAffected.ShouldBe(0, $"revision {wrong}");
        }

        var accepted = deletionFor(style, ExpectedVersionKind.NumericRevision, row);
        await ExecuteAsync(_connection, [accepted]);
        accepted.RowsAffected.ShouldBe(1);
    }

    // ---- tenancy ----

    [Theory]
    [MemberData(nameof(Shapes))]
    public async Task a_conjoined_delete_matches_only_its_own_tenant(VersionCheckedDeleteStyle style,
        ExpectedVersionKind kind)
    {
        var id = Guid.NewGuid().ToString();
        var version = Guid.NewGuid();
        var red = await seedAsync(id: id, tenant: "red", version: version);
        var blue = await seedAsync(id: id, tenant: "blue", version: version);

        var other = deletionFor(style, kind, red with { Tenant = "green" }, conjoined: true);
        await Should.ThrowAsync<ConcurrencyException>(() => ExecuteAsync(_connection, [other]));

        var mine = deletionFor(style, kind, red, conjoined: true);
        await ExecuteAsync(_connection, [mine]);
        mine.RowsAffected.ShouldBe(1);

        (await readAsync(id, "blue")).ShouldBe(blue.AsStored());
    }

    // ---- the store's own failure ----

    [Fact]
    public async Task a_failure_factory_raises_the_store_s_own_exception()
    {
        var row = await seedAsync();
        var deletion = deletionFor(VersionCheckedDeleteStyle.Hard, ExpectedVersionKind.GuidVersion,
            row with { Version = Guid.NewGuid() });
        deletion.FailureFactory = d => new StoreConcurrencyException(d.Id, d.Expected);

        var failure = await Should.ThrowAsync<StoreConcurrencyException>(() => ExecuteAsync(_connection, [deletion]));

        failure.Id.ShouldBe(row.Id);
    }

    [Fact]
    public async Task a_failure_factory_that_answers_null_leaves_the_store_to_read_the_count()
    {
        var row = await seedAsync();
        var deletion = deletionFor(VersionCheckedDeleteStyle.Soft, ExpectedVersionKind.NumericRevision,
            row with { Revision = 99 });
        deletion.FailureFactory = _ => null;

        await ExecuteAsync(_connection, [deletion]);

        deletion.RowsAffected.ShouldBe(0);
    }

    // ---- batches ----

    [Fact]
    public async Task result_sets_stay_aligned_around_version_checked_deletes()
    {
        // The deletes return their row, so they are not NoDataReturnedCall: a batch must hand the
        // operation after each one its own result set, whether the delete matched or not.
        var stale = await seedAsync();
        var live = await seedAsync();

        var refused = deletionFor(VersionCheckedDeleteStyle.Soft, ExpectedVersionKind.GuidVersion,
            stale with { Version = Guid.NewGuid() });
        refused.FailureFactory = _ => null;
        var accepted = deletionFor(VersionCheckedDeleteStyle.Soft, ExpectedVersionKind.GuidVersion, live);
        var afterRefused = new FakeOperation(OperationRole.Other, sql: "select 7");
        var afterAccepted = new FakeOperation(OperationRole.Other, sql: "select 8");

        await ExecuteAsync(_connection, [refused, afterRefused, accepted, afterAccepted]);

        refused.RowsAffected.ShouldBe(0);
        accepted.RowsAffected.ShouldBe(1);
        afterRefused.Read.Select(Convert.ToInt32).ShouldBe([7]);
        afterAccepted.Read.Select(Convert.ToInt32).ShouldBe([8]);
    }

    [Fact]
    public async Task a_failed_check_in_a_batch_is_reported_after_the_whole_batch_ran()
    {
        var stale = await seedAsync();
        var live = await seedAsync();

        var refused = deletionFor(VersionCheckedDeleteStyle.Hard, ExpectedVersionKind.NumericRevision,
            stale with { Revision = 42 });
        var accepted = deletionFor(VersionCheckedDeleteStyle.Hard, ExpectedVersionKind.NumericRevision, live);

        await Should.ThrowAsync<ConcurrencyException>(() => ExecuteAsync(_connection, [refused, accepted]));

        // The store's transaction is what rolls this back; the check itself only reports.
        accepted.RowsAffected.ShouldBe(1);
    }

    // ---- support ----

    public sealed class VersionCheckedDoc;

    public sealed class StoreConcurrencyException(object id, object expected)
        : Exception($"Document {id} is not at {expected}")
    {
        public object Id { get; } = id;
    }

    public sealed record SeededRow(string Id, string Tenant, Guid Version, long Revision, bool Deleted)
    {
        public StoredRow AsStored() => new(Version, Revision, Deleted, false);
    }

    public sealed record StoredRow(Guid Version, long Revision, bool Deleted, bool HasDeletedAt);

    private VersionCheckedDeletion deletionFor(VersionCheckedDeleteStyle style, ExpectedVersionKind kind,
        SeededRow expected, bool conjoined = false, bool softDeletingTable = false)
    {
        #region sample_building_a_version_checked_delete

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

        #endregion

        deletion.Dialect = StorageDialect;
        return deletion;
    }

    private async Task<SeededRow> seedAsync(string? id = null, string tenant = "*DEFAULT*", Guid? version = null,
        long revision = 5, bool deleted = false)
    {
        var row = new SeededRow(id ?? Guid.NewGuid().ToString(), tenant, version ?? Guid.NewGuid(), revision, deleted);

        await using var command = _connection.CreateCommand();
        command.CommandText =
            $"insert into {_table} (id, tenant_id, guid_version, revision, is_deleted, deleted_at) " +
            "values (@id, @tenant, @version, @revision, @deleted, null)";
        add(command, "id", row.Id, StorageColumnType.String);
        add(command, "tenant", row.Tenant, StorageColumnType.String);
        add(command, "version", row.Version, StorageColumnType.Guid);
        add(command, "revision", row.Revision, StorageColumnType.Long);
        add(command, "deleted", row.Deleted, StorageColumnType.Boolean);
        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);

        return row;
    }

    private async Task<StoredRow?> readAsync(string id, string tenant = "*DEFAULT*")
    {
        await using var command = _connection.CreateCommand();
        command.CommandText =
            $"select guid_version, revision, is_deleted, deleted_at from {_table} where id = @id and tenant_id = @tenant";
        add(command, "id", id, StorageColumnType.String);
        add(command, "tenant", tenant, StorageColumnType.String);

        await using var reader = await command.ExecuteReaderAsync(TestContext.Current.CancellationToken);
        if (!await reader.ReadAsync(TestContext.Current.CancellationToken))
        {
            return null;
        }

        var version = reader.GetValue(0) is Guid guid ? guid : Guid.Parse(Convert.ToString(reader.GetValue(0))!);
        return new StoredRow(version, Convert.ToInt64(reader.GetValue(1)), Convert.ToBoolean(reader.GetValue(2)),
            !await reader.IsDBNullAsync(3, TestContext.Current.CancellationToken));
    }

    private void add(DbCommand command, string name, object value, StorageColumnType type)
    {
        var parameter = command.CreateParameter();
        parameter.ParameterName = name;
        parameter.Value = value;
        StorageDialect?.SetParameterType(parameter, type);
        command.Parameters.Add(parameter);
    }

    private async Task runAsync(string sql)
    {
        await using var command = _connection.CreateCommand();
        command.CommandText = sql;
        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    /// <summary>The session handed to <c>ConfigureCommand</c>; a version-checked delete never reads it.</summary>
    protected static IStorageSession SessionStub() => Substitute.For<IStorageSession>();
}
