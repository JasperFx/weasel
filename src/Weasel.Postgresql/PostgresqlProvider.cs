using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using ImTools;
using JasperFx.Core;
using JasperFx.Core.Reflection;
using Npgsql;
using NpgsqlTypes;
using Weasel.Core;

namespace Weasel.Postgresql;

public class PostgresqlProvider: DatabaseProvider<NpgsqlCommand, NpgsqlParameter, NpgsqlDbType>
{
    public const string EngineName = "PostgreSQL";

    public static readonly PostgresqlProvider Instance = new();

    private PostgresqlProvider(): base("public")
    {
    }

    // weasel#942: these live on the static Instance and AddTimespanTypes can run at any time, so they
    // are copy-on-write. A write builds new lists under _timespanTypesLock and publishes them; a list
    // once published is never added to again, so a reader enumerating one cannot see it change.
    private readonly Lock _timespanTypesLock = new();
    private List<Type> _containmentOperatorTypes = new();
    private List<Type> _timespanTypes = new();
    private List<Type> _timespanZTypes = new();

    /// <summary>
    ///     The CLR types registered as <c>timestamp</c> or <c>timestamptz</c>, with their nullable
    ///     forms. A snapshot: treat it as read-only and register through <see cref="AddTimespanTypes" />.
    /// </summary>
    /// <remarks>
    ///     Copy-on-write (weasel#942): each <see cref="AddTimespanTypes" /> publishes a new list rather
    ///     than adding to this one. Still typed <see cref="List{T}" /> so compiled callers keep binding.
    /// </remarks>
    public List<Type> ContainmentOperatorTypes => Volatile.Read(ref _containmentOperatorTypes);

    /// <summary>
    ///     The CLR types registered as <c>timestamp</c>, with their nullable forms. A snapshot: treat it
    ///     as read-only and register through <see cref="AddTimespanTypes" /> (weasel#942).
    /// </summary>
    public List<Type> TimespanTypes => Volatile.Read(ref _timespanTypes);

    /// <summary>
    ///     The CLR types registered as <c>timestamptz</c>, with their nullable forms. A snapshot: treat it
    ///     as read-only and register through <see cref="AddTimespanTypes" /> (weasel#942).
    /// </summary>
    public List<Type> TimespanZTypes => Volatile.Read(ref _timespanZTypes);

    [Obsolete("This property no longer has any effect. Identifiers are now always quoted when they are keywords or contain uppercase characters. This property will be removed in a future version.")]
    public bool UseCaseSensitiveQualifiedNames { get; set; } = false;

    protected override void storeMappings()
    {
        // Initialize PgTypeMemo with Types which are not available in Npgsql mappings
        DatabaseTypeMemo.Swap(d => d.AddOrUpdate(typeof(long), "bigint"));
        DatabaseTypeMemo.Swap(d => d.AddOrUpdate(typeof(Guid), "uuid"));
        DatabaseTypeMemo.Swap(d => d.AddOrUpdate(typeof(string), "varchar"));
        DatabaseTypeMemo.Swap(d => d.AddOrUpdate(typeof(float), "real"));

        // Default Npgsql mapping is 'numeric' but we are using 'decimal'
        DatabaseTypeMemo.Swap(d => d.AddOrUpdate(typeof(decimal), "decimal"));

        // Default Npgsql mappings is 'timestamp' but we are using 'timestamp without time zone'
        DatabaseTypeMemo.Swap(d => d.AddOrUpdate(typeof(DateTime), "timestamp without time zone"));

        AddTimespanTypes(NpgsqlDbType.Timestamp, ResolveTypes(NpgsqlDbType.Timestamp));
        AddTimespanTypes(NpgsqlDbType.TimestampTz, ResolveTypes(NpgsqlDbType.TimestampTz));

        RegisterMapping(typeof(uint), "oid", NpgsqlDbType.Oid);
    }


    // Lazily retrieve the CLR type to NpgsqlDbType and PgTypeName mapping from exposed INpgsqlTypeMapper.Mappings.
    // This is lazily calculated instead of precached because it allows consuming code to register
    // custom npgsql mappings prior to execution.
    private string? ResolveDatabaseType(Type type)
    {
        // Try the shared base memo (with nullable-promote) first; on a miss, ask
        // Npgsql's type-mapping plugin (handles JsonB, NpgsqlRange<T>, …) and
        // cache the answer so subsequent lookups are O(1).
        var cached = ResolveDatabaseTypeFromMemo(type);
        if (cached != null)
        {
            return cached;
        }

        var value = GetTypeMapping(type)?.DataTypeName;
        rememberDatabaseType(type, value);
        return value;
    }

    // Types the mapping registry was scanned for and had no NpgsqlDbType, stamped with the
    // registry version that scan saw. See ResolveNpgsqlDbType. weasel#804.
    private readonly Ref<ImHashMap<Type, int>> _unmappedParameterTypes = Ref.Of(ImHashMap<Type, int>.Empty);

    private NpgsqlDbType? ResolveNpgsqlDbType(Type type)
    {
        // Same pattern as ResolveDatabaseType but for the NpgsqlDbType enum.
        var cached = ResolveParameterTypeFromMemo(type);
        if (cached != null)
        {
            return cached;
        }

        // The memo cannot tell "never asked" from "asked, and the registry had nothing", because
        // it stores the null either way. So every type that falls through to the rest of
        // determineParameterType -- an enum, an array, a List<T>, a nullable enum -- used to scan
        // the whole registry again on every lookup: ConcurrentDictionary.Values takes every lock
        // and copies the collection, then a linear LastOrDefault over ~80 mappings, then a memo
        // swap. Measured at 450-1,050 ns and 0.9-1.9 KB per lookup, against ~6 ns and nothing
        // for a type the memo holds (weasel#804; ParameterTypeBenchmarks in Weasel.Benchmarks).
        //
        // The rescan is not purely waste: it is what lets a mapping registered through
        // NpgsqlTypeMapper.Mappings *after* a type was first looked up take effect. Keying the
        // negative answer on the registry's version keeps exactly that -- any registration
        // invalidates every remembered miss -- and the scan is skipped only when it would read
        // the same registry it read last time.
        var version = NpgsqlTypeMapper.Mappings.Version;
        if (_unmappedParameterTypes.Value.TryFind(type, out var scannedAt) && scannedAt == version)
        {
            return null;
        }

        var value = GetTypeMapping(type)?.NpgsqlDbType;
        rememberParameterType(type, value);

        if (value == null)
        {
            rememberUnmapped(type, version);
        }

        return value;
    }

    // Out of line so that the lookup above allocates no closure when it never writes. weasel#804.
    private void rememberUnmapped(Type type, int version)
    {
        _unmappedParameterTypes.Swap(d => d.AddOrUpdate(type, version));
    }

    protected override Type[] determineClrTypesForParameterType(NpgsqlDbType dbType)
    {
        return GetTypeMapping(dbType)?.ClrTypes ?? Type.EmptyTypes;
    }

    /// <summary>
    ///     PostgreSQL's choice between <c>timestamptz</c> and <c>timestamp</c> follows the
    ///     <see cref="DateTime.Kind" /> of the value, not its CLR type: Npgsql rejects a
    ///     <see cref="DateTimeKind.Utc" /> value written as <c>timestamp without time zone</c>.
    ///     A per-type mapping cannot express that, so resolve those from the value. Everything
    ///     else keys off the CLR type as usual. weasel#403.
    /// </summary>
    public override NpgsqlDbType? TryGetDbTypeForValue(object value)
    {
        switch (value)
        {
            case DateTime dateTime:
                return timestampTypeFor(dateTime);

            // Npgsql forbids mixing Kinds within one array, so the first element decides.
            // Covers DateTime[] and List<DateTime>, both of which are IReadOnlyList<DateTime>.
            case IReadOnlyList<DateTime> dateTimes:
                return NpgsqlDbType.Array |
                       (dateTimes.Count == 0 ? NpgsqlDbType.Timestamp : timestampTypeFor(dateTimes[0]));
        }

        return base.TryGetDbTypeForValue(value);
    }

    private static NpgsqlDbType timestampTypeFor(DateTime value)
    {
        return value.Kind == DateTimeKind.Utc ? NpgsqlDbType.TimestampTz : NpgsqlDbType.Timestamp;
    }

    private static NpgsqlTypeMapping? GetTypeMapping(Type type)
    {
        return NpgsqlTypeMapper
            .Mappings
            .LastOrDefault(mapping => mapping.ClrTypes.Contains(type));
    }

    private static NpgsqlTypeMapping? GetTypeMapping(NpgsqlDbType type)
    {
        return NpgsqlTypeMapper
            .Mappings
            .LastOrDefault(mapping => mapping.NpgsqlDbType == type);
    }

    public string ConvertSynonyms(string type)
    {
        switch (type.ToLowerInvariant())
        {
            case "character varying":
            case "varchar":
                return "varchar";

            case "boolean":
            case "bool":
                return "boolean";

            case "integer":
            case "serial":
                return "int";

            case "bigserial":
                return "bigint";

            case "smallserial":
                return "smallint";

            case "integer[]":
                return "int[]";

            case "boolean[]":
            case "bool[]":
                return "boolean[]";

            case "decimal[]":
            case "numeric[]":
                return "decimal[]";

            case "uuid[]":
                return "uuid[]";

            case "smallint[]":
                return "smallint[]";

            case "bigint[]":
                return "bigint[]";

            case "real[]":
                return "real[]";

            case "double precision[]":
                return "double precision[]";

            case "timestamp without time zone[]":
                return "timestamp[]";

            case "timestamp with time zone[]":
                return "timestamptz[]";

            case "decimal":
            case "numeric":
                return "decimal";

            case "timestamp without time zone":
                return "timestamp";

            case "timestamp with time zone":
                return "timestamptz";

            case "array":
            case "character varying[]":
            case "varchar[]":
            case "text[]":
                return "array";

            case "_text":
                return "array";
        }

        return type;
    }

    // Reflective interface enumeration on `type.ImplementedInterfaces` is gated by
    // earlier memo / IsNullable / IsArray / IsEnum branches — only types Npgsql doesn't
    // ship a built-in mapping for and that aren't directly enumerable hit this path.
    // The base contract for determineParameterType in DatabaseProvider<,,> is a
    // cold-path resolver, so AOT consumers that target only the pre-mapped types
    // never traverse this. weasel#263 audit.
    [UnconditionalSuppressMessage("Trimming", "IL2070",
        Justification = "Reflective IEnumerable<T> detection on an arbitrary CLR type. Only reached for types not in the memo / not arrays / not enums; AOT consumers that pre-register their types via storeMappings never hit this path. weasel#263.")]
    protected override bool determineParameterType(Type type, out NpgsqlDbType dbType)
    {
        var npgsqlDbType = ResolveNpgsqlDbType(type);
        if (npgsqlDbType != null)
        {
            dbType = npgsqlDbType.Value;
            return true;
        }

        // Every recursion below goes through determineParameterType, never through ToParameterType:
        // the latter throws for an unmapped type, which made TryGetDbType throw for a Nullable<T>,
        // array, sequence or range of one, and for IEnumerable<int> itself. weasel#826.
        if (type.IsNullable())
        {
            return determineParameterType(type.GetInnerTypeFromNullable(), out dbType);
        }

        // Integer was already right for the AsInteger column, so this is the same answer by a
        // shared route: resolving through the enum's underlying type means a long-backed enum
        // resolves to Bigint rather than silently narrowing to Integer, and the parameterless
        // overload cannot drift from ToParameterType(type, EnumStorage.AsInteger). weasel#761.
        if (type.IsEnum)
        {
            dbType = ToParameterType(type, EnumStorage.AsInteger);
            return true;
        }

        if (type.IsArray)
        {
            if (type == typeof(byte[]))
            {
                dbType = NpgsqlDbType.Bytea;
                return true;
            }

            // An array of an unmapped element is unmapped itself; Npgsql infers it or refuses it.
            if (determineParameterType(type.GetElementType()!, out var elementType))
            {
                dbType = NpgsqlDbType.Array | elementType;
                return true;
            }

            dbType = NpgsqlDbType.Unknown;
            return false;
        }

        var typeInfo = type.GetTypeInfo();

        var ilist = typeInfo.ImplementedInterfaces.FirstOrDefault(x =>
            x.GetTypeInfo().IsGenericType && x.IsGenericEnumerable()
        );

        // A sequence of an unmapped element -- Dictionary<string, int> is a sequence of
        // KeyValuePair -- carries on to the branches below rather than throwing. The self check
        // stops a type that enumerates itself from recursing until the stack runs out.
        if (ilist != null)
        {
            var element = ilist.GetGenericArguments()[0];
            if (element != type && determineParameterType(element, out var elementType))
            {
                dbType = NpgsqlDbType.Array | elementType;
                return true;
            }
        }

        if (typeInfo.IsGenericType && type.GetGenericTypeDefinition() == typeof(NpgsqlRange<>))
        {
            if (determineParameterType(type.GetGenericArguments()[0], out var boundType))
            {
                dbType = NpgsqlDbType.Range | boundType;
                return true;
            }

            dbType = NpgsqlDbType.Unknown;
            return false;
        }

        if (type == typeof(DBNull))
        {
            dbType = NpgsqlDbType.Unknown;
            return true;
        }

        if (typeInfo.IsConstructedGenericType)
        {
            return determineParameterType(type.GetGenericTypeDefinition(), out dbType);
        }

        dbType = NpgsqlDbType.Unknown;
        return false;
    }

    public override string GetDatabaseType(Type memberType, EnumStorage enumStyle)
    {
        if (memberType.IsEnum)
        {
            return enumStyle == EnumStorage.AsInteger ? "integer" : "varchar";
        }

        if (memberType.IsArray)
        {
            return GetDatabaseType(memberType.GetElementType()!, enumStyle) + "[]";
        }

        if (memberType.IsNullable())
        {
            return GetDatabaseType(memberType.GetInnerTypeFromNullable(), enumStyle);
        }

        if (ResolveDatabaseType(memberType) is { } result)
        {
            return result;
        }

        if (memberType.IsConstructedGenericType)
        {
            return GetDatabaseType(memberType.GetGenericTypeDefinition(), enumStyle);
        }

        return "jsonb";
    }

    public override void AddParameter(NpgsqlCommand command, NpgsqlParameter parameter)
    {
        command.Parameters.Add(parameter);
    }

    public override void SetParameterType(NpgsqlParameter parameter, NpgsqlDbType dbType)
    {
        parameter.NpgsqlDbType = dbType;
    }

    public bool HasTypeMapping(Type memberType)
    {
        if (memberType.IsNullable())
        {
            return HasTypeMapping(memberType.GetInnerTypeFromNullable());
        }

        // more complicated later
        return ResolveDatabaseType(memberType) != null || memberType.IsEnum;
    }

    /// <summary>
    ///     Construct a closed <see cref="Nullable{T}" /> over the supplied value type.
    ///     Uses <see cref="Type.MakeGenericType" /> at runtime, which AOT can't generate
    ///     code for ahead of time — AOT consumers that pre-register their types via
    ///     <see cref="storeMappings" /> bypass this helper and never JIT a new closed
    ///     <c>Nullable&lt;T&gt;</c>. weasel#263 audit.
    /// </summary>
    [RequiresDynamicCode("Type.MakeGenericType(Nullable<>) requires runtime IL generation. Pre-register types via storeMappings to avoid this path when publishing AOT.")]
    private Type GetNullableType(Type type)
    {
        type = Nullable.GetUnderlyingType(type) ?? type;
        if (type.IsValueType)
        {
            return typeof(Nullable<>).MakeGenericType(type);
        }

        return type;
    }

    /// <summary>
    ///     Register additional CLR types to be treated as PostgreSQL <c>timestamp</c> /
    ///     <c>timestamptz</c>. Internally calls <see cref="GetNullableType" /> which
    ///     constructs closed <see cref="Nullable{T}" /> generics via
    ///     <see cref="Type.MakeGenericType" />. <see cref="storeMappings" /> overrides an
    ///     abstract base and can't be annotated with
    ///     <see cref="T:System.Diagnostics.CodeAnalysis.RequiresDynamicCodeAttribute" />
    ///     without IL3051 against <c>DatabaseProvider&lt;,,&gt;.storeMappings</c>, so we
    ///     <see cref="UnconditionalSuppressMessageAttribute">suppress</see> the IL3050 here
    ///     with a Justification. AOT consumers that pre-register the nullable form alongside
    ///     the value type via <see cref="RegisterMapping" /> bypass this helper entirely.
    ///     weasel#263.
    /// </summary>
    [UnconditionalSuppressMessage("AOT", "IL3050",
        Justification = "Calls GetNullableType which uses Type.MakeGenericType for closed Nullable<T> construction. Pre-registering both T and Nullable<T> via RegisterMapping avoids this path; documented in the AOT audit (weasel#263).")]
    public void AddTimespanTypes(NpgsqlDbType npgsqlDbType, params Type[] types)
    {
        var withNullables = types.Union(types.Select(GetNullableType)).ToList();

        // weasel#942: copy, add, publish -- under a lock so two registrations cannot each copy the
        // same list and drop the other's types.
        lock (_timespanTypesLock)
        {
            var isTimestamp = npgsqlDbType == NpgsqlDbType.Timestamp;
            var current = isTimestamp ? _timespanTypes : _timespanZTypes;
            var added = withNullables.Where(t => !current.Contains(t)).ToList();

            var timespanTypes = new List<Type>(current);
            timespanTypes.AddRange(added);

            var containmentOperatorTypes = new List<Type>(_containmentOperatorTypes);
            containmentOperatorTypes.AddRange(added);

            if (isTimestamp)
            {
                Volatile.Write(ref _timespanTypes, timespanTypes);
            }
            else
            {
                Volatile.Write(ref _timespanZTypes, timespanTypes);
            }

            Volatile.Write(ref _containmentOperatorTypes, containmentOperatorTypes);
        }
    }

    public override string ToQualifiedName(string objectName)
    {
        if (string.IsNullOrEmpty(objectName) || (objectName.Length >= 2 && objectName[0] == '"' && objectName[^1] == '"'))
            return objectName;

        return SchemaUtils.QuoteName(objectName);
    }

    /// <inheritdoc />
    public override IdentifierRules Rules => PostgresqlIdentifierRules.General;

    public override DbObjectName Parse(string schemaName, string objectName) =>
        new PostgresqlObjectName(schemaName, objectName, ToQualifiedName(schemaName, objectName));

    public override string AddApplicationNameToConnectionString(string connectionString, string applicationName)
    {
        var builder = new NpgsqlConnectionStringBuilder(connectionString);
        builder.ApplicationName = applicationName;
        return builder.ConnectionString;
    }
}
