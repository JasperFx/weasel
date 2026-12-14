using System.Data.Common;

namespace Weasel.Core.Migrations;

/// <summary>
///     Wraps a database's migration logger for the length of one apply, and remembers whether any statement
///     in it failed (weasel#939).
/// </summary>
/// <remarks>
///     <para>
///         Every migrator rethrows a failed statement only for a <see cref="DefaultMigrationLogger" />. Any
///         other logger gets <see cref="IMigrationLogger.OnFailure" />, and when that returns the apply carries
///         on to the next statement and finishes without an exception. <see cref="DatabaseBase{TConnection}" />
///         then had no way to tell a clean apply from one that failed, and cached the features it applied as
///         checked. Their next <c>EnsureStorageExistsAsync</c> skipped them, so the application failed later
///         with "relation does not exist" instead of the real DDL error, and never recovered once the cause was
///         gone.
///     </para>
///     <para>
///         This wrapper forwards every call unchanged, so the logger still sees and handles the failure as it
///         did before, and nothing new is thrown. A <see cref="DefaultMigrationLogger" /> is never wrapped: the
///         migrators type-test for it to decide whether to rethrow, and a failure under it never returns.
///     </para>
/// </remarks>
internal sealed class FailureRecordingMigrationLogger: IMigrationLogger
{
    private readonly IMigrationLogger _inner;
    private volatile bool _failureReported;

    private FailureRecordingMigrationLogger(IMigrationLogger inner)
    {
        _inner = inner;
    }

    /// <summary>
    ///     Whether any statement failed and was handed to <see cref="OnFailure" /> during this apply.
    /// </summary>
    public bool FailureReported => _failureReported;

    /// <summary>
    ///     The logger to pass to the migrator for one apply. A <see cref="DefaultMigrationLogger" /> comes back
    ///     unwrapped, with <paramref name="recorder" /> null, because a failure under it always throws.
    /// </summary>
    public static IMigrationLogger For(IMigrationLogger logger, out FailureRecordingMigrationLogger? recorder)
    {
        if (logger is DefaultMigrationLogger)
        {
            recorder = null;
            return logger;
        }

        recorder = new FailureRecordingMigrationLogger(logger);
        return recorder;
    }

    public void SchemaChange(string sql)
    {
        _inner.SchemaChange(sql);
    }

    public void OnFailure(DbCommand command, Exception ex)
    {
        // Before the inner call, which may throw
        _failureReported = true;
        _inner.OnFailure(command, ex);
    }

    public void DestructiveChange(string description)
    {
        _inner.DestructiveChange(description);
    }

    public void WithheldDrop(string description)
    {
        _inner.WithheldDrop(description);
    }
}
