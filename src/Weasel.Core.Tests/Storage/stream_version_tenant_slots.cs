using Npgsql;
using Shouldly;
using Weasel.Core.Tests.StorageHelpers;
using Weasel.Storage;
using Xunit;
using static Weasel.Core.Tests.StorageHelpers.StreamVersionTenantSupport;

namespace Weasel.Core.Tests.StorageHelpers;

/// <summary>
///     weasel#948 (marten#6317): the Numeric upsert, overwrite and update operations bind one tenant slot
///     inside each stream-version subquery that runs against the existing row, when the descriptor opts in
///     with <see cref="DocumentStorageDescriptor{TDoc,TId}.BindsStreamVersionTenant" /> on a conjoined
///     <c>UseVersionFromMatchingStream</c> mapping. Off, the layout is exactly what it was, which is what
///     Polecat and Marten 10.2 build their SQL against. Each test renders the operation through a real
///     command builder and reads back what every <c>?</c> was bound to, in order: an unbound slot or an
///     extra one fails the test rather than passing silently.
/// </summary>
public class stream_version_tenant_slots
{
    private const string Tenant = "tenant-a";
    private const long Revision = 7;
    private readonly TenantDoc theDocument = new() { Id = Guid.NewGuid() };

    public enum Op
    {
        Upsert,
        Overwrite,
        Update
    }

    // ---- conjoined + UseVersionFromMatchingStream: the case marten#6317 is about ----

    [Theory]
    [InlineData(Op.Upsert, "tenant id data rev id tenant rev type | rev rev rev rev")]
    [InlineData(Op.Overwrite, "tenant id data rev id tenant rev type | rev rev")]
    [InlineData(Op.Update, "data rev rev type id tenant | rev rev")]
    public void off_binds_exactly_today_s_slots(Op op, string expected)
    {
        slotsFor(op, conjoined: true, bindsTenant: false).ShouldBe(layout(expected));
    }

    [Theory]
    [InlineData(Op.Upsert, "tenant id data rev id tenant rev type | rev tenant rev rev tenant rev")]
    [InlineData(Op.Overwrite, "tenant id data rev id tenant rev type | rev tenant rev")]
    [InlineData(Op.Update, "data rev tenant rev type id tenant | rev tenant rev")]
    public void on_binds_the_tenant_inside_each_existing_row_subquery(Op op, string expected)
    {
        slotsFor(op, conjoined: true, bindsTenant: true).ShouldBe(layout(expected));
    }

    [Theory]
    [InlineData(Op.Upsert)]
    [InlineData(Op.Overwrite)]
    [InlineData(Op.Update)]
    public void the_tenant_slots_are_typed_as_strings(Op op)
    {
        var dialect = new RecordingDialect();
        var command = render(op, Descriptor("public", conjoined: true, bindsTenant: true, dialect));

        foreach (NpgsqlParameter parameter in command.Parameters)
        {
            if (Tenant.Equals(parameter.Value))
            {
                dialect.Types[parameter].ShouldBe(nameof(StorageColumnType.String));
            }
            else if (parameter.Value is long)
            {
                dialect.Types[parameter].ShouldBe(nameof(StorageColumnType.Long));
            }
        }
    }

    // ---- the flag has nothing to bind when there's no tenant or no stream lookup ----

    [Theory]
    [InlineData(Op.Upsert, "id data rev id rev type | rev rev rev rev")]
    [InlineData(Op.Overwrite, "id data rev id rev type | rev rev")]
    [InlineData(Op.Update, "data rev rev type id | rev rev")]
    public void not_conjoined_binds_the_same_slots_either_way(Op op, string expected)
    {
        slotsFor(op, conjoined: false, bindsTenant: false).ShouldBe(layout(expected));
        slotsFor(op, conjoined: false, bindsTenant: true).ShouldBe(layout(expected));
    }

    [Theory]
    [InlineData(Op.Upsert, "tenant id data rev rev type | rev rev rev rev")]
    [InlineData(Op.Overwrite, "tenant id data rev rev type | rev rev")]
    [InlineData(Op.Update, "data rev rev type id tenant | rev rev")]
    public void without_the_stream_version_binds_the_same_slots_either_way(Op op, string expected)
    {
        slotsFor(op, conjoined: true, bindsTenant: false, useStream: false).ShouldBe(layout(expected));
        slotsFor(op, conjoined: true, bindsTenant: true, useStream: false).ShouldBe(layout(expected));
    }

    // ---- binary compatibility: an init property, default off, on both constructors ----

    [Fact]
    public void off_by_default_on_both_constructors()
    {
        Descriptor("public", conjoined: true, bindsTenant: false).BindsStreamVersionTenant.ShouldBeFalse();

        fromPlan().BindsStreamVersionTenant.ShouldBeFalse();
        fromPlan(bindsTenant: true).BindsStreamVersionTenant.ShouldBeTrue();
    }

    private static DocumentStorageDescriptor<TenantDoc, Guid> fromPlan(bool bindsTenant = false)
    {
        var identification = new closed_shape_document_storage_family.GuidIdentification<TenantDoc>(d => d.Id);
        var serializer = NSubstitute.Substitute.For<IStorageSerializer>();
        var plan = new DocumentBinderPlan<TenantDoc>();

        // Set through the initializer when it's set at all, as a store opting in writes it.
        return bindsTenant
            ? new DocumentStorageDescriptor<TenantDoc, Guid>(identification, serializer, new RecordingDialect(), plan,
                "upsert", "insert", "update", "overwrite", true, ConcurrencyMode.Numeric, null, "docs",
                useVersionFromMatchingStream: true) { BindsStreamVersionTenant = true }
            : new DocumentStorageDescriptor<TenantDoc, Guid>(identification, serializer, new RecordingDialect(), plan,
                "upsert", "insert", "update", "overwrite", true, ConcurrencyMode.Numeric, null, "docs",
                useVersionFromMatchingStream: true);
    }

    // ---- helpers ----

    private IReadOnlyList<string> slotsFor(Op op, bool conjoined, bool bindsTenant, bool useStream = true)
    {
        var command = render(op, Descriptor("public", conjoined, bindsTenant, useStream: useStream));
        return command.Parameters.Select(p => token(p.Value)).ToArray();
    }

    private NpgsqlCommand render(Op op, DocumentStorageDescriptor<TenantDoc, Guid> descriptor)
    {
        IDocumentStorageOperation operation = op switch
        {
            Op.Upsert => new NumericClosedShapeUpsertOperation<TenantDoc, Guid>(theDocument, theDocument.Id, Tenant,
                descriptor, OperationRole.Upsert, null) { Revision = Revision },
            Op.Overwrite => new NumericClosedShapeOverwriteOperation<TenantDoc, Guid>(theDocument, theDocument.Id,
                Tenant, descriptor, null) { Revision = Revision },
            _ => new NumericClosedShapeUpdateOperation<TenantDoc, Guid>(theDocument, theDocument.Id, Tenant,
                descriptor, null) { Revision = Revision }
        };

        var builder = new Postgresql.CommandBuilder();
        operation.ConfigureCommand(builder, Session());
        return builder.Compile();
    }

    /// <summary>"a b | c d" — the bar only marks where the ON CONFLICT / guard slots start.</summary>
    private static string[] layout(string expected)
        => expected.Split(' ', StringSplitOptions.RemoveEmptyEntries).Where(x => x != "|").ToArray();

    private string token(object? value) => value switch
    {
        Tenant => "tenant",
        DotNetType => "type",
        string json when json.StartsWith('{') => "data",
        Guid id when id == theDocument.Id => "id",
        Revision => "rev",
        null => "UNBOUND",
        _ => $"unexpected:{value}"
    };
}
