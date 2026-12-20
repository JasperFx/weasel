#nullable enable

namespace Weasel.Storage;

/// <summary>
///     A small, dialect-neutral vocabulary of logical column types a metadata binder uses when
///     contributing a value to the bulk-load path. A dialect maps each to its own provider parameter
///     type (Postgres: <c>NpgsqlDbType</c>; SQL Server: <c>SqlDbType</c>). This is the seam that lets
///     the fixed metadata binders drop their direct provider-writer dependency so they can be shared.
/// </summary>
/// <remarks>
///     Deliberately covers only the fixed metadata columns' types. User-defined duplicated fields
///     carry an arbitrary, user-overridable provider type that cannot be reduced to this set, so their
///     bulk writing stays on the provider-native path.
/// </remarks>
public enum StorageColumnType
{
    String,
    Guid,
    Long,
    Int,
    Boolean,
    Timestamp,
    Json,

    /// <summary>
    ///     Raw binary payload column (Postgres <c>bytea</c> / SQL Server <c>varbinary</c>). Used by the
    ///     closed-shape event runtime for the serialized event <c>bdata</c> column. A dialect maps this to
    ///     its own provider parameter type in <see cref="IStorageDialect.SetParameterType" />.
    /// </summary>
    Binary,

    /// <summary>
    ///     A calendar date with no time of day, bound from a <see cref="System.DateOnly" /> (weasel#951): a
    ///     DateOnly DCB tag value or document id. Postgres <c>date</c> (<c>NpgsqlDbType.Date</c>), SQL Server
    ///     <c>date</c> (<c>SqlDbType.Date</c>), SQLite <c>TEXT</c> holding <c>yyyy-MM-dd</c> (Microsoft.Data.Sqlite
    ///     binds a DateOnly as that text itself), MySQL and Firebird <c>DATE</c>. Oracle refuses a DateOnly
    ///     parameter (see <c>OracleProvider.DateOnlyAndTimeOnlyRefusal</c>). Where a dialect has to write the
    ///     value as text, use <c>JasperFx.DocumentIdentity.FormatId</c> or <c>JasperFx.Events.Tags.TagValueCodec</c>,
    ///     never the current culture's <c>ToString()</c>.
    /// </summary>
    /// <remarks>
    ///     Appended rather than placed beside <see cref="Timestamp" /> so the existing members keep their values.
    /// </remarks>
    Date
}
