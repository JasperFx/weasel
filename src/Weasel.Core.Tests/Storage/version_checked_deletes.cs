using System.Data.Common;
using JasperFx;
using JasperFx.MultiTenancy;
using Npgsql;
using NSubstitute;
using Shouldly;
using Weasel.Core.SqlGeneration;
using Weasel.Storage;
using Xunit;
using static Weasel.Core.Tests.closed_shape_document_storage_family;

namespace Weasel.Core.Tests.StorageHelpers;

/// <summary>
///     weasel#962: the shared hook for version-checked deletes, without a database. What each engine
///     does with the SQL is in <c>VersionCheckedDeleteScenarios</c>, run live per engine.
/// </summary>
public class version_checked_deletes
{
    private static readonly VersionCheckedDeleteTable Plain = new("public.mt_doc_user")
    {
        GuidVersionColumn = "mt_version", RevisionColumn = "mt_version"
    };

    private static readonly VersionCheckedDeleteTable SoftConjoined = new("public.mt_doc_user")
    {
        GuidVersionColumn = "mt_version",
        RevisionColumn = "mt_version",
        TenantIdColumn = "tenant_id",
        DeletedColumn = "mt_deleted",
        DeletedAtColumn = "mt_deleted_at"
    };

    // ---- rendering ----

    [Fact]
    public void postgresql_hard_delete()
    {
        PostgresqlVersionCheckedDeleteDialect.Instance
            .BuildSql(Plain, VersionCheckedDeleteStyle.Hard, ExpectedVersionKind.GuidVersion)
            .ShouldBe("delete from public.mt_doc_user where id = ? and mt_version = ? returning id");
    }

    [Fact]
    public void postgresql_soft_delete_on_a_conjoined_table()
    {
        PostgresqlVersionCheckedDeleteDialect.Instance
            .BuildSql(SoftConjoined, VersionCheckedDeleteStyle.Soft, ExpectedVersionKind.NumericRevision)
            .ShouldBe("update public.mt_doc_user set mt_deleted = true, mt_deleted_at = now() " +
                      "where id = ? and mt_version = ? and tenant_id = ? and mt_deleted = false returning id");
    }

    [Fact]
    public void a_hard_delete_on_a_soft_deleting_table_still_guards_the_flag()
    {
        PostgresqlVersionCheckedDeleteDialect.Instance
            .BuildSql(SoftConjoined, VersionCheckedDeleteStyle.Hard, ExpectedVersionKind.GuidVersion)
            .ShouldBe("delete from public.mt_doc_user where id = ? and mt_version = ? and tenant_id = ? " +
                      "and mt_deleted = false returning id");
    }

    [Fact]
    public void sql_server_writes_output_before_the_where()
    {
        var table = new VersionCheckedDeleteTable("[dbo].[pc_doc_user]")
        {
            GuidVersionColumn = "guid_version", RevisionColumn = "version", DeletedColumn = "is_deleted",
            DeletedAtColumn = "deleted_at"
        };

        SqlServerVersionCheckedDeleteDialect.Instance
            .BuildSql(table with { DeletedColumn = null, DeletedAtColumn = null }, VersionCheckedDeleteStyle.Hard,
                ExpectedVersionKind.GuidVersion)
            .ShouldBe("delete from [dbo].[pc_doc_user] output deleted.id where id = ? and guid_version = ?");

        SqlServerVersionCheckedDeleteDialect.Instance
            .BuildSql(table, VersionCheckedDeleteStyle.Soft, ExpectedVersionKind.NumericRevision)
            .ShouldBe("update [dbo].[pc_doc_user] set is_deleted = 1, deleted_at = SYSDATETIMEOFFSET() " +
                      "output inserted.id where id = ? and version = ? and is_deleted = 0");
    }

    [Fact]
    public void sqlite_takes_the_store_s_own_deleted_at_expression()
    {
        var table = new VersionCheckedDeleteTable("\"fisher_doc\"")
        {
            RevisionColumn = "revision", DeletedColumn = "is_deleted", DeletedAtColumn = "deleted_at",
            DeletedAtValueSql = "strftime('%s', 'now')"
        };

        SqliteVersionCheckedDeleteDialect.Instance
            .BuildSql(table, VersionCheckedDeleteStyle.Soft, ExpectedVersionKind.NumericRevision)
            .ShouldBe("update \"fisher_doc\" set is_deleted = 1, deleted_at = strftime('%s', 'now') " +
                      "where id = ? and revision = ? and is_deleted = 0 returning id");
    }

    // ---- refusals ----

    [Fact]
    public void a_soft_delete_needs_a_flag_column()
    {
        Should.Throw<InvalidOperationException>(() => PostgresqlVersionCheckedDeleteDialect.Instance
            .BuildSql(Plain, VersionCheckedDeleteStyle.Soft, ExpectedVersionKind.GuidVersion));
    }

    [Fact]
    public void the_kind_needs_its_column()
    {
        var table = new VersionCheckedDeleteTable("docs") { RevisionColumn = "revision" };

        Should.Throw<InvalidOperationException>(() => PostgresqlVersionCheckedDeleteDialect.Instance
            .BuildSql(table, VersionCheckedDeleteStyle.Hard, ExpectedVersionKind.GuidVersion));
    }

    [Theory]
    [InlineData("doc?s")]
    [InlineData(" ")]
    public void a_name_that_cannot_render_is_refused(string tableName)
    {
        Should.Throw<ArgumentException>(() => PostgresqlVersionCheckedDeleteDialect.Instance
            .BuildSql(Plain with { QualifiedTableName = tableName }, VersionCheckedDeleteStyle.Hard,
                ExpectedVersionKind.GuidVersion));
    }

    [Fact]
    public void a_statement_hands_out_only_its_own_kind()
    {
        var statement = new VersionCheckedDeleteStatement(PostgresqlVersionCheckedDeleteDialect.Instance, Plain,
            VersionCheckedDeleteStyle.Hard, ExpectedVersionKind.GuidVersion);

        Should.Throw<InvalidOperationException>(() => statement.ForExpectedRevision(typeof(Doc), "a", "a", 1));
    }

    [Fact]
    public void a_conjoined_statement_needs_a_tenant()
    {
        var deletion = new VersionCheckedDeleteStatement(PostgresqlVersionCheckedDeleteDialect.Instance,
                SoftConjoined, VersionCheckedDeleteStyle.Soft, ExpectedVersionKind.GuidVersion)
            .ForExpectedVersion(typeof(Doc), "a", "a", Guid.NewGuid());

        Should.Throw<InvalidOperationException>(() =>
            deletion.ConfigureCommand(new Weasel.Postgresql.CommandBuilder(), Substitute.For<IStorageSession>()));
    }

    // ---- binding ----

    [Fact]
    public void binds_the_id_the_expectation_and_the_tenant_in_order_and_types_them_through_the_dialect()
    {
        var dialect = Substitute.For<IStorageDialect>();
        var version = Guid.NewGuid();
        var deletion = new VersionCheckedDeleteStatement(PostgresqlVersionCheckedDeleteDialect.Instance,
                SoftConjoined, VersionCheckedDeleteStyle.Soft, ExpectedVersionKind.GuidVersion)
            .ForExpectedVersion(typeof(Doc), "user-1", "user-1", version);
        deletion.TenantId = "red";
        deletion.Dialect = dialect;
        deletion.RawIdSqlType = typeof(string);

        var builder = new Weasel.Postgresql.CommandBuilder();
        deletion.ConfigureCommand(builder, Substitute.For<IStorageSession>());
        var command = builder.Compile();

        command.Parameters.Cast<NpgsqlParameter>().Select(x => x.Value).ShouldBe(["user-1", version, "red"]);
        dialect.Received().SetIdParameterType(command.Parameters[0], typeof(string));
        dialect.Received().SetParameterType(command.Parameters[1], StorageColumnType.Guid);
        dialect.Received().SetParameterType(command.Parameters[2], StorageColumnType.String);
    }

    [Fact]
    public void a_revision_is_bound_as_a_long()
    {
        var dialect = Substitute.For<IStorageDialect>();
        var deletion = new VersionCheckedDeleteStatement(PostgresqlVersionCheckedDeleteDialect.Instance, Plain,
                VersionCheckedDeleteStyle.Hard, ExpectedVersionKind.NumericRevision)
            .ForExpectedRevision(typeof(Doc), 12, 12, 4);
        deletion.Dialect = dialect;

        var builder = new Weasel.Postgresql.CommandBuilder();
        deletion.ConfigureCommand(builder, Substitute.For<IStorageSession>());
        var command = builder.Compile();

        command.Parameters.Count.ShouldBe(2);
        command.Parameters[1].Value.ShouldBe(4L);
        dialect.Received().SetIdParameterType(command.Parameters[0], typeof(int));
        dialect.Received().SetParameterType(command.Parameters[1], StorageColumnType.Long);
    }

    [Fact]
    public void it_returns_a_result_set_and_reports_as_a_deletion_of_its_id()
    {
        var id = Guid.NewGuid();
        var deletion = new VersionCheckedDeleteStatement(PostgresqlVersionCheckedDeleteDialect.Instance, Plain,
                VersionCheckedDeleteStyle.Hard, ExpectedVersionKind.GuidVersion)
            .ForExpectedVersion(typeof(Doc), id, id, Guid.NewGuid());

        deletion.Role().ShouldBe(OperationRole.Deletion);
        deletion.ShouldNotBeAssignableTo<NoDataReturnedCall>();
        OperationBatchExecutor.ReturnsResultSet(deletion).ShouldBeTrue();
        deletion.RowsAffected.ShouldBeNull();

        new StorageChangeSet([deletion]).Deleted.Single().ShouldBe(new StorageDocumentDeletion(typeof(Doc), id));
    }

    [Fact]
    public async Task nothing_read_back_records_jasperfx_s_concurrency_exception_by_default()
    {
        var deletion = new VersionCheckedDeleteStatement(PostgresqlVersionCheckedDeleteDialect.Instance, Plain,
                VersionCheckedDeleteStyle.Hard, ExpectedVersionKind.NumericRevision)
            .ForExpectedRevision(typeof(Doc), "a", "a", 3);
        var exceptions = new List<Exception>();

        await deletion.PostprocessAsync(emptyReader(), exceptions, TestContext.Current.CancellationToken);

        deletion.RowsAffected.ShouldBe(0);
        var failure = exceptions.Single().ShouldBeOfType<ConcurrencyException>();
        failure.DocType.ShouldBe(typeof(Doc).FullName);
        failure.Id.ShouldBe("a");
    }

    // ---- the closed-shape storage seam ----

    [Fact]
    public void a_closed_shape_storage_asks_its_rules_once_per_kind_and_configures_each_deletion()
    {
        var rules = new VersionCheckingRules();
        var storage = ClosedShapeDocumentProviderFactory.BuildStorage(ClosedShapeTrackingMode.Lightweight,
            descriptor<Doc>(ConcurrencyMode.Optimistic, d => d.Id), rules);
        var id = Guid.NewGuid();
        var version = Guid.NewGuid();

        var first = storage.DeleteForIdExpectedVersion(id, version, "red").ShouldBeOfType<VersionCheckedDeletion>();
        storage.DeleteForIdExpectedVersion(Guid.NewGuid(), version, "red");

        rules.StatementsBuilt.ShouldBe([ExpectedVersionKind.GuidVersion]);
        first.Id.ShouldBe(id);
        first.Expected.ShouldBe(version);
        first.Kind.ShouldBe(ExpectedVersionKind.GuidVersion);
        first.Style.ShouldBe(VersionCheckedDeleteStyle.Soft);
        first.TenantId.ShouldBe("red");
        first.Dialect.ShouldBeSameAs(storage.Descriptor.Dialect);
        first.FailureFactory.ShouldNotBeNull();
    }

    [Fact]
    public void a_numeric_storage_checks_revisions()
    {
        var storage = ClosedShapeDocumentProviderFactory.BuildStorage(ClosedShapeTrackingMode.IdentityMap,
            descriptor<Doc>(ConcurrencyMode.Numeric, d => d.Id), new VersionCheckingRules());

        storage.DeleteForIdExpectedRevision(Guid.NewGuid(), 7, "red").Expected.ShouldBe(7L);
    }

    [Theory]
    [InlineData(ConcurrencyMode.Off)]
    [InlineData(ConcurrencyMode.Numeric)]
    public void a_guid_version_check_is_refused_without_optimistic_concurrency(ConcurrencyMode mode)
    {
        var storage = ClosedShapeDocumentProviderFactory.BuildStorage(ClosedShapeTrackingMode.Lightweight,
            descriptor<Doc>(mode, d => d.Id), new VersionCheckingRules());

        Should.Throw<InvalidOperationException>(() =>
            storage.DeleteForIdExpectedVersion(Guid.NewGuid(), Guid.NewGuid(), "red"));
    }

    [Theory]
    [InlineData(ConcurrencyMode.Off)]
    [InlineData(ConcurrencyMode.Optimistic)]
    public void a_revision_check_is_refused_without_numeric_revisions(ConcurrencyMode mode)
    {
        var storage = ClosedShapeDocumentProviderFactory.BuildStorage(ClosedShapeTrackingMode.Lightweight,
            descriptor<Doc>(mode, d => d.Id), new VersionCheckingRules());

        Should.Throw<InvalidOperationException>(() => storage.DeleteForIdExpectedRevision(Guid.NewGuid(), 1, "red"));
    }

    [Fact]
    public void a_store_that_supplies_no_statement_is_not_supported()
    {
        var storage = ClosedShapeDocumentProviderFactory.BuildStorage(ClosedShapeTrackingMode.Lightweight,
            descriptor<Doc>(ConcurrencyMode.Optimistic, d => d.Id), new FakeRules<Doc>());

        Should.Throw<NotSupportedException>(() =>
            storage.DeleteForIdExpectedVersion(Guid.NewGuid(), Guid.NewGuid(), "red"));
    }

    [Fact]
    public void a_sub_class_storage_deletes_through_its_root()
    {
        var root = ClosedShapeDocumentProviderFactory.BuildStorage(ClosedShapeTrackingMode.Lightweight,
            descriptor<Doc>(ConcurrencyMode.Optimistic, d => d.Id), new VersionCheckingRules());
        var storage = new ClosedShapeSubClassDocumentStorage<SubDoc, Doc, Guid>(root,
            Substitute.For<IClosedShapeSubClassRules<SubDoc, Doc, Guid>>());
        var id = Guid.NewGuid();

        storage.DeleteForIdExpectedVersion(id, Guid.NewGuid(), "red").Id.ShouldBe(id);
    }

    [Theory]
    [InlineData(typeof(IDocumentStorage<,>), nameof(IDocumentStorage<Doc, Guid>.DeleteForIdExpectedVersion))]
    [InlineData(typeof(IDocumentStorage<,>), nameof(IDocumentStorage<Doc, Guid>.DeleteForIdExpectedRevision))]
    [InlineData(typeof(IClosedShapeStorageRules<,>),
        nameof(IClosedShapeStorageRules<Doc, Guid>.BuildVersionCheckedDeleteStatement))]
    [InlineData(typeof(IClosedShapeStorageRules<,>),
        nameof(IClosedShapeStorageRules<Doc, Guid>.ConfigureVersionCheckedDeletion))]
    public void every_new_interface_member_has_a_default_body(Type type, string member)
    {
        // An implementer compiled before weasel#962 must still load (the weasel#682 lesson).
        type.GetMethod(member)!.IsAbstract.ShouldBeFalse();
    }

    public class SubDoc: Doc;

    #region sample_store_rules_supplying_a_version_checked_delete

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

    #endregion

    private static DbDataReader emptyReader()
    {
        var reader = Substitute.For<DbDataReader>();
        reader.ReadAsync(Arg.Any<CancellationToken>()).Returns(false);
        return reader;
    }
}
