using System.Data.Common;
using Npgsql;
using NpgsqlTypes;
using NSubstitute;
using Weasel.Core.Identity;
using Weasel.Core.Sequences;
using Weasel.Core.SqlGeneration;
using Weasel.Storage;

namespace Weasel.Core.Tests.StorageHelpers;

/// <summary>
///     weasel#948 (marten#6317): a Numeric, <c>UseVersionFromMatchingStream</c> document mapping in the
///     shape Marten's closed-shape descriptor builder writes it, so the slot-layout tests and the live
///     PostgreSQL run share one fixture. <see cref="UpsertSql" />, <see cref="OverwriteSql" /> and
///     <see cref="UpdateSql" /> mirror <c>DocumentStorageDescriptorBuilder.BuildUpsertOrOverwriteSql</c>
///     and <c>BuildUpdateSql</c>; <c>bindTenant</c> swaps <c>{table}.tenant_id</c> for <c>?</c> in the
///     four stream-version subqueries that run against the existing row, which is the change marten#6317
///     makes. The client-side binders are the revision, then <c>mt_dotnet_type</c>, so the update's SET
///     has a slot after the revision CASE and a wrong slot count there shows up as a misplaced value.
/// </summary>
internal static class StreamVersionTenantSupport
{
    public const string DotNetType = "StreamVersionTenantDoc";

    public static string UpsertSql(string schema, bool conjoined, bool bindTenant, bool useStream = true)
        => upsertOrOverwrite(schema, conjoined, bindTenant, useStream, includeGuard: true);

    public static string OverwriteSql(string schema, bool conjoined, bool bindTenant, bool useStream = true)
        => upsertOrOverwrite(schema, conjoined, bindTenant, useStream, includeGuard: false);

    public static string UpdateSql(string schema, bool conjoined, bool bindTenant, bool useStream = true)
    {
        var table = $"{schema}.mt_doc_tenant";
        var auto = useStream
            ? streamVersion(schema, $"{table}.id", tenantOnRow(table, conjoined, bindTenant), $"{table}.mt_version + 1")
            : $"{table}.mt_version + 1";
        var where = conjoined ? "id = ? and tenant_id = ?" : "id = ?";
        var guard = useStream
            ? $"{streamVersion(schema, $"{table}.id", tenantOnRow(table, conjoined, bindTenant), "0")} <= ?"
            : $"{table}.mt_version < ?";

        return $"update {table} set data = ?, mt_version = CASE WHEN ? = 0 THEN {auto} ELSE ? END, mt_dotnet_type = ? " +
               $"where {where} and (? = 0 or {guard}) returning mt_version";
    }

    private static string upsertOrOverwrite(string schema, bool conjoined, bool bindTenant, bool useStream,
        bool includeGuard)
    {
        var table = $"{schema}.mt_doc_tenant";
        var columns = conjoined ? "tenant_id, id, data, mt_version, mt_dotnet_type" : "id, data, mt_version, mt_dotnet_type";
        var insertAuto = useStream ? streamVersion(schema, "?", conjoined ? "?" : null, "1") : "1";
        var values = (conjoined ? "?, ?, ?" : "?, ?") + $", CASE WHEN ? = 0 THEN {insertAuto} ELSE ? END, ?";
        var conflictKey = conjoined ? "(tenant_id, id)" : "(id)";

        var auto = useStream
            ? streamVersion(schema, $"{table}.id", tenantOnRow(table, conjoined, bindTenant), $"{table}.mt_version + 1")
            : $"{table}.mt_version + 1";
        var guardCheck = useStream
            ? $"{streamVersion(schema, $"{table}.id", tenantOnRow(table, conjoined, bindTenant), "0")} <= ?"
            : $"{table}.mt_version < ?";
        var guard = includeGuard ? $" where ? = 0 or {guardCheck}" : string.Empty;

        return $"insert into {table} ({columns}) values ({values}) " +
               $"on conflict {conflictKey} do update set data = excluded.data, " +
               $"mt_version = CASE WHEN ? = 0 THEN {auto} ELSE ? END, mt_dotnet_type = excluded.mt_dotnet_type{guard} " +
               "returning mt_version";
    }

    private static string? tenantOnRow(string table, bool conjoined, bool bindTenant)
        => !conjoined ? null : bindTenant ? "?" : $"{table}.tenant_id";

    private static string streamVersion(string schema, string idExpr, string? tenantExpr, string fallback)
    {
        var streams = $"{schema}.mt_streams";
        var tenant = tenantExpr is null ? string.Empty : $" and {streams}.tenant_id = {tenantExpr}";
        return $"COALESCE((select version from {streams} where {streams}.id = {idExpr}{tenant}), {fallback})";
    }

    public static DocumentStorageDescriptor<TenantDoc, Guid> Descriptor(string schema, bool conjoined, bool bindsTenant,
        IStorageDialect? dialect = null, bool useStream = true)
    {
        var revision = new RevisionBinder();
        IDocumentMetadataBinder<TenantDoc>[] binders = [revision, new DotNetTypeBinder()];

        return new DocumentStorageDescriptor<TenantDoc, Guid>(
            new Identification(),
            Substitute.For<IStorageSerializer>(),
            dialect ?? new RecordingDialect(),
            binders,
            binders,
            [],
            [],
            UpsertSql(schema, conjoined, bindsTenant, useStream),
            "insert",
            UpdateSql(schema, conjoined, bindsTenant, useStream),
            OverwriteSql(schema, conjoined, bindsTenant, useStream),
            conjoined,
            ConcurrencyMode.Numeric,
            null,
            revision,
            -1,
            null,
            -1,
            "mt_doc_tenant",
            useVersionFromMatchingStream: useStream)
        {
            BindsStreamVersionTenant = bindsTenant
        };
    }

    /// <summary>A session whose serializer writes <c>{"Id": …}</c> as jsonb, and nothing else.</summary>
    public static IStorageSession Session()
    {
        var serializer = Substitute.For<IStorageSerializer>();
        serializer.When(x => x.WriteToParameter(Arg.Any<DbParameter>(), Arg.Any<object?>())).Do(call =>
        {
            var parameter = call.Arg<DbParameter>();
            parameter.Value = $"{{\"Id\": \"{((TenantDoc)call.Arg<object?>()!).Id}\"}}";
            if (parameter is NpgsqlParameter npgsql)
            {
                npgsql.NpgsqlDbType = NpgsqlDbType.Jsonb;
            }
        });

        var session = Substitute.For<IStorageSession>();
        session.Serializer.Returns(serializer);
        return session;
    }

    public class TenantDoc
    {
        public Guid Id { get; set; }
        public long Version { get; set; }
    }

    private sealed class Identification: IIdentification<TenantDoc, Guid>
    {
        public Guid Identity(TenantDoc document) => document.Id;
        public Guid AssignIfMissing(TenantDoc document, ISequenceSource sequences) => document.Id;
    }

    private sealed class RevisionBinder: IRevisionMetadataBinder<TenantDoc>
    {
        public string ColumnName => "mt_version";
        public string ValueSql => "?";
        public StorageColumnType RevisionColumnType => StorageColumnType.Long;

        public void BindParameter(DbParameter parameter, TenantDoc document, IStorageSession session)
            => throw new InvalidOperationException("The operations bind the revision slots themselves.");

        public void ApplyRevisionTo(TenantDoc document, long revision) => document.Version = revision;
        public void Apply(DbDataReader reader, int columnOrdinal, TenantDoc document, IStorageSession session) { }
        public BulkColumnValue GetBulkValue(TenantDoc document) => throw new NotSupportedException();
    }

    private sealed class DotNetTypeBinder: IDocumentMetadataBinder<TenantDoc>
    {
        public string ColumnName => "mt_dotnet_type";
        public string ValueSql => "?";

        public void BindParameter(DbParameter parameter, TenantDoc document, IStorageSession session)
            => parameter.Value = DotNetType;

        public void Apply(DbDataReader reader, int columnOrdinal, TenantDoc document, IStorageSession session) { }
        public BulkColumnValue GetBulkValue(TenantDoc document) => throw new NotSupportedException();
    }

    /// <summary>
    ///     Records the <see cref="StorageColumnType" /> each slot was typed as, and types an
    ///     <see cref="NpgsqlParameter" /> to match so the live run sends what Marten's dialect would.
    /// </summary>
    internal sealed class RecordingDialect: IStorageDialect
    {
        public Dictionary<DbParameter, string> Types { get; } = new(ReferenceEqualityComparer.Instance);

        public void SetParameterType(DbParameter parameter, StorageColumnType type)
        {
            Types[parameter] = type.ToString();
            if (parameter is NpgsqlParameter npgsql)
            {
                npgsql.NpgsqlDbType = type switch
                {
                    StorageColumnType.String => NpgsqlDbType.Varchar,
                    StorageColumnType.Long => NpgsqlDbType.Bigint,
                    StorageColumnType.Int => NpgsqlDbType.Integer,
                    _ => npgsql.NpgsqlDbType
                };
            }
        }

        public void SetIdParameterType(DbParameter parameter, Type rawSqlType)
        {
            Types[parameter] = "Id";
            if (parameter is NpgsqlParameter npgsql && rawSqlType == typeof(Guid))
            {
                npgsql.NpgsqlDbType = NpgsqlDbType.Uuid;
            }
        }

        public DbCommand BuildLoadCommand(string loaderSql, object rawId, string? tenant) => throw new NotSupportedException();
        public DbParameter CreateIdArrayParameter(Array rawIds, Type rawSqlType) => throw new NotSupportedException();

        public DbCommand BuildLoadManyCommand(string loadArraySql, DbParameter idArrayParameter, string? tenant)
            => throw new NotSupportedException();

        public ISqlFragment ByIdFilter(object rawId) => throw new NotSupportedException();
        public bool IsUndefinedTable(Exception exception) => false;
    }
}
