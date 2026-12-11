namespace Weasel.Core.Migrations;

/// <summary>
///     Thrown when Weasel's in-process migration lock is not attained in time: another thread in this
///     process is still applying the schema for a feature, or still creating a database, and did not
///     finish within <see cref="Timeout" /> (weasel#934).
/// </summary>
/// <remarks>
///     <para>
///     Derives from <see cref="TimeoutException" /> deliberately: that is what this lock has always
///     thrown, so an existing <c>catch (TimeoutException)</c> keeps working and gains a type it can
///     narrow to.
///     </para>
///     <para>
///     The failure is usually transient. The thread holding the lock is typically waiting on a slow
///     or paused database, and the same work succeeds once it finishes, so a caller may reasonably
///     retry on this type -- unlike a bare <see cref="TimeoutException" />, which is too broad to
///     retry on. The lasting remedy is to apply migrations eagerly at startup
///     (<c>ApplyAllConfiguredChangesToDatabaseAsync</c> or <c>db-apply</c>), so runtime storage checks
///     find them already applied and never contend for the lock.
///     </para>
///     <para>
///     The lock is in-process only. It has nothing to do with the global, database-side migration
///     lock, whose failure is reported as <see cref="GlobalLockUnavailableException" />.
///     </para>
/// </remarks>
public class MigrationLockTimeoutException: TimeoutException
{
    public MigrationLockTimeoutException(string message, TimeSpan timeout, string? description)
        : base(message)
    {
        Timeout = timeout;
        Description = description;
    }

    /// <summary>
    ///     How long the caller waited for the lock before giving up.
    /// </summary>
    public TimeSpan Timeout { get; }

    /// <summary>
    ///     What the other thread was busy doing, as the caller described it -- for example
    ///     "applying the schema for Documents" or "creating the database 'tenant1'". Null when the
    ///     caller named nothing.
    /// </summary>
    public string? Description { get; }
}
