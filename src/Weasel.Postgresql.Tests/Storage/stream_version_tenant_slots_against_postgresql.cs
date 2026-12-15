using Npgsql;
using Shouldly;
using Weasel.Core;
using Weasel.Core.Tests.StorageHelpers;
using Weasel.Storage;
using Xunit;
using static Weasel.Core.Tests.StorageHelpers.StreamVersionTenantSupport;

namespace Weasel.Postgresql.Tests.Storage;

/// <summary>
///     weasel#948 (marten#6317) against a real server: with
///     <see cref="DocumentStorageDescriptor{TDoc,TId}.BindsStreamVersionTenant" /> on, the Numeric upsert,
///     overwrite and update run the SQL Marten writes for a conjoined, tenant-partitioned
///     <c>mt_streams</c>, take the stream's version on every path, and PostgreSQL prunes the streams table to
///     the one tenant's partition. Off, the same statements reference <c>{table}.tenant_id</c> and every
///     partition is planned, which is the cost the issue measured.
/// </summary>
[Collection("weasel948")]
public class stream_version_tenant_slots_against_postgresql: IAsyncLifetime
{
    private const string Schema = "weasel948";
    private const string Tenant = "tenant-b";
    private static readonly string[] Tenants = ["tenant-a", "tenant-b", "tenant-c", "tenant-d"];

    private NpgsqlConnection theConnection = null!;
    private readonly IStorageSession theSession = Session();

    public async ValueTask InitializeAsync()
    {
        theConnection = new NpgsqlConnection(ConnectionSource.ConnectionString);
        await theConnection.OpenAsync(TestContext.Current.CancellationToken);

        var partitions = string.Join("\n", Tenants.Select((t, i) =>
            $"create table {Schema}.mt_streams_{i} partition of {Schema}.mt_streams for values in ('{t}');"));

        await execute($"""
                       drop schema if exists {Schema} cascade;
                       create schema {Schema};
                       create table {Schema}.mt_streams (
                           id uuid not null,
                           tenant_id varchar not null,
                           version bigint,
                           primary key (tenant_id, id)
                       ) partition by list (tenant_id);
                       {partitions}
                       create table {Schema}.mt_doc_tenant (
                           tenant_id varchar not null,
                           id uuid not null,
                           data jsonb not null,
                           mt_version bigint not null default 0,
                           mt_dotnet_type varchar,
                           primary key (tenant_id, id)
                       );
                       """);
    }

    public async ValueTask DisposeAsync()
    {
        await theConnection.DisposeAsync();
    }

    [Fact]
    public async Task every_path_takes_the_stream_version_with_the_tenant_bound()
    {
        var descriptor = Descriptor(Schema, conjoined: true, bindsTenant: true);
        var doc = new TenantDoc { Id = Guid.NewGuid() };

        // The same stream id under another tenant, at another version, which a lookup that lost its
        // tenant would find.
        await stream("tenant-a", doc.Id, 100);

        await stream(Tenant, doc.Id, 5);
        (await run(new NumericClosedShapeUpsertOperation<TenantDoc, Guid>(doc, doc.Id, Tenant, descriptor,
            OperationRole.Upsert, null))).ShouldBeEmpty();
        doc.Version.ShouldBe(5); // INSERT VALUES branch

        await stream(Tenant, doc.Id, 6);
        (await run(new NumericClosedShapeUpsertOperation<TenantDoc, Guid>(doc, doc.Id, Tenant, descriptor,
            OperationRole.Upsert, null))).ShouldBeEmpty();
        doc.Version.ShouldBe(6); // ON CONFLICT branch

        await stream(Tenant, doc.Id, 8);
        (await run(new NumericClosedShapeUpdateOperation<TenantDoc, Guid>(doc, doc.Id, Tenant, descriptor, null)))
            .ShouldBeEmpty();
        doc.Version.ShouldBe(8);

        await stream(Tenant, doc.Id, 9);
        (await run(new NumericClosedShapeOverwriteOperation<TenantDoc, Guid>(doc, doc.Id, Tenant, descriptor, null)))
            .ShouldBeEmpty();
        doc.Version.ShouldBe(9);

        (await versionOf(Tenant, doc.Id)).ShouldBe(9);
    }

    [Fact]
    public async Task the_guards_compare_against_the_bound_tenant_s_stream()
    {
        var descriptor = Descriptor(Schema, conjoined: true, bindsTenant: true);
        var doc = new TenantDoc { Id = Guid.NewGuid() };
        await stream(Tenant, doc.Id, 5);
        await stream("tenant-a", doc.Id, 1);
        await run(new NumericClosedShapeUpsertOperation<TenantDoc, Guid>(doc, doc.Id, Tenant, descriptor,
            OperationRole.Upsert, null));

        // An explicit revision behind the stream is refused by both guards...
        (await run(new NumericClosedShapeUpsertOperation<TenantDoc, Guid>(doc, doc.Id, Tenant, descriptor,
            OperationRole.Upsert, null) { Revision = 3 })).ShouldHaveSingleItem();
        (await run(new NumericClosedShapeUpdateOperation<TenantDoc, Guid>(doc, doc.Id, Tenant, descriptor, null)
            { Revision = 3 })).ShouldHaveSingleItem();

        // ...and one at or past it is taken.
        (await run(new NumericClosedShapeUpsertOperation<TenantDoc, Guid>(doc, doc.Id, Tenant, descriptor,
            OperationRole.Upsert, null) { Revision = 6 })).ShouldBeEmpty();
        (await run(new NumericClosedShapeUpdateOperation<TenantDoc, Guid>(doc, doc.Id, Tenant, descriptor, null)
            { Revision = 7 })).ShouldBeEmpty();
        (await versionOf(Tenant, doc.Id)).ShouldBe(7);
    }

    [Theory]
    [InlineData("upsert")]
    [InlineData("overwrite")]
    [InlineData("update")]
    public async Task on_plans_one_streams_partition_and_off_plans_them_all(string path)
    {
        var doc = new TenantDoc { Id = Guid.NewGuid() };
        await stream(Tenant, doc.Id, 5);

        var on = await planOf(path, Descriptor(Schema, conjoined: true, bindsTenant: true), doc);
        var off = await planOf(path, Descriptor(Schema, conjoined: true, bindsTenant: false), doc);

        // Every partition the existing-row lookups touch is Tenant's: mt_streams_1.
        partitionsIn(on).ShouldBe(["mt_streams_1"]);
        partitionsIn(off).Count.ShouldBe(Tenants.Length);
    }

    private async Task<string> planOf(string path, DocumentStorageDescriptor<TenantDoc, Guid> descriptor,
        TenantDoc doc)
    {
        IDocumentStorageOperation operation = path switch
        {
            "upsert" => new NumericClosedShapeUpsertOperation<TenantDoc, Guid>(doc, doc.Id, Tenant, descriptor,
                OperationRole.Upsert, null),
            "overwrite" => new NumericClosedShapeOverwriteOperation<TenantDoc, Guid>(doc, doc.Id, Tenant, descriptor,
                null),
            _ => new NumericClosedShapeUpdateOperation<TenantDoc, Guid>(doc, doc.Id, Tenant, descriptor, null)
        };

        var builder = new CommandBuilder(theConnection.CreateCommand());
        builder.Append("explain (costs off) ");
        operation.ConfigureCommand(builder, theSession);
        await using var command = builder.Compile();

        var lines = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(TestContext.Current.CancellationToken);
        while (await reader.ReadAsync(TestContext.Current.CancellationToken))
        {
            lines.Add(reader.GetString(0));
        }

        return string.Join("\n", lines);
    }

    /// <summary>
    ///     The distinct <c>mt_streams</c> partitions a plan scans: the relation after <c>on</c> in a scan
    ///     node, not the alias the planner prints after it.
    /// </summary>
    private static IReadOnlyList<string> partitionsIn(string plan)
        => System.Text.RegularExpressions.Regex.Matches(plan, @"\bon (mt_streams_\d+)\b")
            .Select(m => m.Groups[1].Value).Distinct().Order().ToArray();

    private async Task<IList<Exception>> run(IDocumentStorageOperation operation)
    {
        var builder = new CommandBuilder(theConnection.CreateCommand());
        operation.ConfigureCommand(builder, theSession);
        await using var command = builder.Compile();

        var exceptions = new List<Exception>();
        await using var reader = await command.ExecuteReaderAsync(TestContext.Current.CancellationToken);
        await operation.PostprocessAsync(reader, exceptions, TestContext.Current.CancellationToken);
        return exceptions;
    }

    private Task stream(string tenant, Guid id, long version)
        => execute($"""
                    insert into {Schema}.mt_streams (id, tenant_id, version) values ('{id}', '{tenant}', {version})
                    on conflict (tenant_id, id) do update set version = excluded.version
                    """);

    private async Task<long> versionOf(string tenant, Guid id)
    {
        await using var command = new NpgsqlCommand(
            $"select mt_version from {Schema}.mt_doc_tenant where tenant_id = '{tenant}' and id = '{id}'", theConnection);
        return (long)(await command.ExecuteScalarAsync(TestContext.Current.CancellationToken))!;
    }

    private async Task execute(string sql)
    {
        await using var command = new NpgsqlCommand(sql, theConnection);
        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }
}
