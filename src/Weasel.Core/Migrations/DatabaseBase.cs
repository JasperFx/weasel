using System.Collections.Concurrent;
using System.Data.Common;
using JasperFx;
using JasperFx.Core;
using JasperFx.Descriptors;

namespace Weasel.Core.Migrations;

public abstract class DatabaseBase<TConnection>: IDatabase<TConnection>, IDatabaseWithMigrationLogger
    where TConnection : DbConnection, new()
{
    private readonly ConcurrentDictionary<Type, bool> _checks = new();
    private readonly Func<TConnection> _connectionSource;
    private IMigrationLogger _logger;
    private readonly TimedLock _migrateLocker = new();
    private readonly List<IDatabaseInitializer<TConnection>> _initializers = new();

    public DatabaseBase(
        IMigrationLogger logger,
        AutoCreate autoCreate,
        Migrator migrator,
        string identifier,
        string connectionString
    ): this(logger, autoCreate, migrator, identifier, () => CreateConnection(connectionString))
    {
        if (DatabaseId.TryParse(identifier, out var id))
        {
            Id = id;
        }
    }

    public DatabaseId Id { get; protected set; }

    /// <summary>
    ///     Where this database's migration DDL is written. Swappable so that tooling applying many
    ///     databases can give each one its own destination -- see <see cref="IDatabaseWithMigrationLogger" />.
    /// </summary>
    public IMigrationLogger MigrationLogger
    {
        get => _logger;
        set => _logger = value ?? throw new ArgumentNullException(nameof(value));
    }

    public abstract DatabaseDescriptor Describe();

    public DatabaseBase(
        IMigrationLogger logger,
        AutoCreate autoCreate,
        Migrator migrator,
        string identifier,
        Func<TConnection>? connectionSource
    )
    {
        _logger = logger;
        _connectionSource = connectionSource ?? CreateConnection;
        AutoCreate = autoCreate;
        Migrator = migrator;
        Identifier = identifier;

        if (DatabaseId.TryParse(identifier, out var id))
        {
            Id = id;
        }
    }

    public void AddInitializer(IDatabaseInitializer<TConnection> initializer)
    {
        _initializers.Add(initializer);
    }

    private static TConnection CreateConnection(string connectionString)
    {
        var conn = new TConnection();
        conn.ConnectionString = connectionString;

        return conn;
    }

    public abstract IFeatureSchema[] BuildFeatureSchemas();

    public AutoCreate AutoCreate { get; set; }
    public Migrator Migrator { get; }

    /// <summary>
    /// #308: governs what happens when <see cref="ApplyAllConfiguredChangesToDatabaseAsync(IGlobalLock{TConnection}, JasperFx.AutoCreate?, ReconnectionOptions?, CancellationToken)"/>
    /// cannot attain the global migration lock. With the default <see cref="ResourceMigrationFailureMode.FailFast"/>
    /// it throws (aborting startup). With <see cref="ResourceMigrationFailureMode.ContinueOnFailures"/> it
    /// returns <see cref="SchemaPatchDifference.None"/> instead — the lock holder is presumably applying the
    /// migration, so the application can start up against the soon-to-be / already current schema rather than
    /// crash-looping. Callers (e.g. the Critter Stack hosts) set this from
    /// <c>JasperFxOptions.ActiveProfile.ResourceMigrationFailureMode</c>.
    /// </summary>
    public ResourceMigrationFailureMode ResourceMigrationFailureMode { get; set; } =
        ResourceMigrationFailureMode.FailFast;

    public string Identifier { get; protected set; }

    // weasel#941: the tenant ids. _tenantIds is the published snapshot, an array that is never
    // mutated once published, so a reader -- Describe() above all -- reads it without a lock and can
    // never see it torn. _legacyTenantIds is the List<string> the obsolete TenantIds property has
    // always handed out; it is kept as a mirror of the snapshot, and it is also the lock every write
    // takes, because it is the object Marten already locks (`lock (database.TenantIds)`) around its
    // own writes, so the two serialize.
    private readonly List<string> _legacyTenantIds = new();
    private string[] _tenantIds = [];

    // Set the first time the obsolete TenantIds list is handed out. Until then nothing outside this
    // class can write the list, so the snapshot is the whole truth and reads are lock-free. After
    // it, a caller may have written the list directly, so a read folds the list back in first.
    private volatile bool _legacyTenantIdsExposed;

    /// <summary>
    /// In the case of multi-tenancy, this would hold one or more tenant ids
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>Obsolete (weasel#941).</b> A plain <see cref="List{T}" /> written at runtime and read by
    /// <see cref="Describe" /> is not thread safe: a write racing a read can throw "Collection was
    /// modified" or an <see cref="ArgumentException" />, or hand back a null, stale or duplicate id
    /// (marten#6291). Write through <see cref="AddTenantId" /> / <see cref="RemoveTenantId" /> and
    /// read <see cref="TenantIdsSnapshot" /> instead.
    /// </para>
    /// <para>
    /// It keeps working until the next major version. It is the same list instance for the life of
    /// the database, it reflects every <see cref="AddTenantId" /> and <see cref="RemoveTenantId" />,
    /// and anything written to it directly is folded into <see cref="TenantIdsSnapshot" /> on the next
    /// read. A caller still writing it should do so inside <c>lock (database.TenantIds)</c>, the lock
    /// the new methods take as well: an unlocked write to a <see cref="List{T}" /> can still corrupt
    /// it, which no shim can prevent.
    /// </para>
    /// </remarks>
    [Obsolete("Not thread safe (weasel#941). Use AddTenantId / RemoveTenantId to write and TenantIdsSnapshot to read. This will be removed in the next major version.")]
    public List<string> TenantIds
    {
        get
        {
            _legacyTenantIdsExposed = true;
            return _legacyTenantIds;
        }
    }

    /// <summary>
    /// The tenant ids assigned to this database, as an immutable snapshot: safe to read and enumerate
    /// while another thread adds or removes tenants (weasel#941). Distinct, in the order they were
    /// added.
    /// </summary>
    public IReadOnlyList<string> TenantIdsSnapshot
    {
        get
        {
            if (!_legacyTenantIdsExposed)
            {
                return Volatile.Read(ref _tenantIds);
            }

            lock (_legacyTenantIds)
            {
                return reconcileTenantIdsLocked();
            }
        }
    }

    /// <summary>
    /// Assign a tenant to this database. Thread safe; returns false, changing nothing, when the tenant
    /// is already assigned (compared ordinally).
    /// </summary>
    public bool AddTenantId(string tenantId)
    {
        ArgumentNullException.ThrowIfNull(tenantId);

        lock (_legacyTenantIds)
        {
            var current = reconcileTenantIdsLocked();
            if (Array.IndexOf(current, tenantId) >= 0)
            {
                return false;
            }

            _legacyTenantIds.Add(tenantId);
            Volatile.Write(ref _tenantIds, [..current, tenantId]);
            return true;
        }
    }

    /// <summary>
    /// Unassign a tenant from this database. Thread safe; returns whether it was assigned.
    /// </summary>
    /// <param name="tenantId">The tenant id to remove.</param>
    /// <param name="comparison">How tenant ids are compared. Ordinal by default.</param>
    public bool RemoveTenantId(string tenantId, StringComparison comparison = StringComparison.Ordinal)
    {
        ArgumentNullException.ThrowIfNull(tenantId);

        lock (_legacyTenantIds)
        {
            var current = reconcileTenantIdsLocked();
            if (!current.Any(x => string.Equals(x, tenantId, comparison)))
            {
                return false;
            }

            _legacyTenantIds.RemoveAll(x => string.Equals(x, tenantId, comparison));
            Volatile.Write(ref _tenantIds, current.Where(x => !string.Equals(x, tenantId, comparison)).ToArray());
            return true;
        }
    }

    // Called under the lock. Once the legacy list has been handed out it is the source of truth --
    // somebody may have written it directly -- so the snapshot is rebuilt from it whenever the two
    // disagree. Every write through AddTenantId / RemoveTenantId updates both, under this lock, so
    // they only disagree after a direct write to the list.
    private string[] reconcileTenantIdsLocked()
    {
        var current = _tenantIds;
        if (!_legacyTenantIdsExposed)
        {
            return current;
        }

        var fromList = copyLegacyTenantIds(current);
        if (fromList.AsSpan().SequenceEqual(current))
        {
            return current;
        }

        Volatile.Write(ref _tenantIds, fromList);
        return fromList;
    }

    // A caller of the obsolete list may write it without taking the lock, so the copy cannot trust it
    // to hold still: index rather than enumerate (no "Collection was modified"), skip the null a torn
    // Add can leave behind, and retry a copy torn badly enough to throw. If it never settles, keep
    // the last snapshot rather than fail a Describe() over it.
    private string[] copyLegacyTenantIds(string[] fallback)
    {
        for (var attempt = 0; attempt < 5; attempt++)
        {
            try
            {
                var seen = new HashSet<string>(StringComparer.Ordinal);
                var copy = new List<string>(_legacyTenantIds.Count);
                for (var i = 0; i < _legacyTenantIds.Count; i++)
                {
                    var tenantId = _legacyTenantIds[i];
                    if (tenantId is not null && seen.Add(tenantId))
                    {
                        copy.Add(tenantId);
                    }
                }

                return copy.ToArray();
            }
            catch (Exception e) when (e is ArgumentOutOfRangeException or IndexOutOfRangeException)
            {
                // Torn by an unlocked writer; go again.
            }
        }

        return fallback;
    }


    /// <summary>
    ///     All referenced schema names by the known objects in this database
    /// </summary>
    /// <returns></returns>
    public string[] AllSchemaNames()
    {
        return AllObjects()
            .Select(x => x.Identifier.Schema)
            .Distinct()
            .ToArray();
    }

    public IEnumerable<ISchemaObject> AllObjects()
    {
        return BuildFeatureSchemas().SelectMany(group => group.Objects);
    }

    public async Task AssertConnectivityAsync(CancellationToken ct = default)
    {
        await using var conn = CreateConnection();
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await conn.CloseAsync().ConfigureAwait(false);
    }

    private async Task initializeSchema(TConnection connection, CancellationToken token)
    {
        foreach (var initializer in _initializers)
        {
            await initializer.InitializeAsync(connection, token).ConfigureAwait(false);
        }
    }

    public async Task<SchemaMigration> CreateMigrationAsync(IFeatureSchema group, CancellationToken ct = default)
    {
        await using var conn = CreateConnection();
        await conn.OpenAsync(ct).ConfigureAwait(false);

        await initializeSchema(conn, ct).ConfigureAwait(false);

        var migration = await SchemaMigration.DetermineAsync(conn, Migrator, ct, group.Objects).ConfigureAwait(false);

        await conn.CloseAsync().ConfigureAwait(false);

        return migration;
    }

    public string ToDatabaseScript()
    {
        var schemaNames = AllObjects()
            .SelectMany(x => x.AllNames())
            .Select(x => x.Schema)
            .Distinct()
            .ToArray();
        var writer = new StringWriter();

        applyPostProcessingIfAny();

        // Into the writer WriteScript hands the step, not the outer one: a migrator that shapes its
        // script -- Firebird puts a COMMIT after every statement -- does it to what the step writes.
        // Every other in-tree migrator passes the outer writer straight through, so their scripts
        // are unchanged.
        Migrator.WriteScript(writer, (m, w) =>
        {
            m.WriteSchemaCreationSql(schemaNames, w);

            // In dependency order, not BuildFeatureSchemas order: a table's referenced table may
            // belong to another feature, and sorting inside a feature cannot reach that (weasel#677)
            foreach (var group in SchemaObjectOrdering.InDependencyOrder(BuildFeatureSchemas()))
                group.WriteFeatureCreation(m, w);
        });

        return writer.ToString();
    }

    private void applyPostProcessingIfAny()
    {
        var objects = AllObjects().ToArray();
        foreach (var postProcessing in objects.OfType<ISchemaObjectWithPostProcessing>().ToArray())
        {
            postProcessing.PostProcess(objects);
        }
    }

    public async Task WriteCreationScriptToFileAsync(string filename, CancellationToken ct = default)
    {
        // Not FileSystem.CreateDirectoryIfNotExists: it skips any path without a separator, so the
        // "out" of "out/dump.sql" was never created
        var directory = Path.GetDirectoryName(filename);
        if (!string.IsNullOrEmpty(directory))
        {
            Directory.CreateDirectory(directory);
        }

        await initializeSchemaWithNewConnection(ct).ConfigureAwait(false);

        var sql = ToDatabaseScript();
        await File.WriteAllTextAsync(filename, sql, ct).ConfigureAwait(false);
    }

    private async Task initializeSchemaWithNewConnection(CancellationToken ct)
    {
        // Don't do this if it's unnecessary
        if (!_initializers.Any()) return;

        await using var conn = CreateConnection();
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await initializeSchema(conn, ct).ConfigureAwait(false);
        await conn.CloseAsync().ConfigureAwait(false);
    }

    /// <summary>
    ///     Write scripts for all the features in this database to a file for
    ///     each feature
    /// </summary>
    /// <param name="directory"></param>
    public async Task WriteScriptsByTypeAsync(string directory, CancellationToken ct = default)
    {
        applyPostProcessingIfAny();

        FileSystem.CleanDirectory(directory);

        // CleanDirectory recreates the folder through FileSystem.CreateDirectoryIfNotExists, which
        // skips a path without a separator, so a bare "scripts" was deleted and never made again
        if (!string.IsNullOrEmpty(directory))
        {
            Directory.CreateDirectory(directory);
        }

        await initializeSchemaWithNewConnection(ct).ConfigureAwait(false);

        var scriptNames = new List<string>();

        var schemaNames = AllObjects()
            .SelectMany(x => x.AllNames())
            .Select(x => x.Schema)
            .Distinct()
            .Where(x => x != Migrator.DefaultSchemaName)
            .ToArray();

        if (schemaNames.Any())
        {
            scriptNames.Add("schemas.sql");
            await Migrator.WriteTemplatedFile(directory.AppendPath("schemas.sql"), (m, w) =>
            {
                m.WriteSchemaCreationSql(schemaNames, w);
            }, ct).ConfigureAwait(false);
        }

        // all.sql executes these in the order they are written here, so the feature order is the
        // script order -- and each feature is its own file, so only this can order across them
        foreach (var feature in SchemaObjectOrdering.InDependencyOrder(BuildFeatureSchemas()))
        {
            var scriptName = $"{feature.Identifier}.sql";
            scriptNames.Add(scriptName);

            await Migrator.WriteTemplatedFile(directory.AppendPath(scriptName), (m, w) =>
            {
                feature.WriteFeatureCreation(m, w);
            }, ct).ConfigureAwait(false);
        }

        var writer = new StringWriter();
        foreach (var scriptName in scriptNames)
            await writer.WriteLineAsync(Migrator.ToExecuteScriptLine(scriptName).AsMemory(), ct).ConfigureAwait(false);

        var filename = directory.AppendPath("all.sql");
        await File.WriteAllTextAsync(filename, writer.ToString(), ct).ConfigureAwait(false);
    }

    public async Task<SchemaMigration> CreateMigrationAsync(CancellationToken ct = default)
    {
        applyPostProcessingIfAny();
        var objects = AllObjects().ToArray();

        objects = possiblyCheckForSchemas(objects);

        await using var conn = CreateConnection();
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await initializeSchema(conn, ct).ConfigureAwait(false);

        var result = await SchemaMigration.DetermineAsync(conn, Migrator, ct, objects).ConfigureAwait(false);
        await conn.CloseAsync().ConfigureAwait(false);
        return result;
    }

    protected virtual ISchemaObject[] possiblyCheckForSchemas(ISchemaObject[] objects)
    {
        return objects;
    }

    public Task<SchemaPatchDifference> ApplyAllConfiguredChangesToDatabaseAsync(
        AutoCreate? @override = null,
        ReconnectionOptions? reconnectionOptions = null,
        CancellationToken ct = default
    ) =>
        ApplyAllConfiguredChangesToDatabaseAsync(
            new NulloGlobalList<TConnection>(),
            @override,
            reconnectionOptions,
            ct
        );

    public async Task AssertDatabaseMatchesConfigurationAsync(CancellationToken ct = default)
    {
        var patch = await CreateMigrationAsync(ct).ConfigureAwait(false);
        if (patch.Difference == SchemaPatchDifference.None)
        {
            return;
        }

        var writer = new StringWriter();

        try
        {
            patch.WriteAllUpdates(writer, Migrator, AutoCreate.CreateOrUpdate);
        }
        catch (SchemaMigrationException e)
        {
            // weasel#601. WriteAllUpdates runs AssertPatchingIsValid(CreateOrUpdate) first, so a
            // delta that is Invalid and cannot rebuild in place used to abort the assert with a
            // SchemaMigrationException instead of a DatabaseValidationException -- meaning
            // db-assert printed the generic "Failed to assert database" headline, and a caller
            // doing catch (DatabaseValidationException) missed the one case where the drift is
            // worst. The assert is a report, not an apply: drift that cannot be applied
            // incrementally is still drift.
            //
            // No describeTotalAbsence here: that note only fires when every delta reported
            // Create, and a migration of nothing but Creates is exactly what CreateOrUpdate
            // permits -- so if this catch ran, the note would be empty anyway.
            throw new DatabaseValidationException(Identifier, describeUnappliableDrift(patch, e), e);
        }

        throw new DatabaseValidationException(Identifier, writer.ToString() + describeTotalAbsence(patch));
    }

    /// <summary>
    ///     The body of the validation failure for drift that no incremental migration can express.
    ///     Shows the DDL it would take under <see cref="AutoCreate.All" /> semantics -- which is
    ///     drop-and-recreate text, and fine to show, because nothing here is going to run it.
    /// </summary>
    private string describeUnappliableDrift(SchemaMigration patch, SchemaMigrationException refusal)
    {
        var body =
            $"Database has changes that cannot be applied incrementally: {refusal.Message}{Environment.NewLine}";

        try
        {
            var all = new StringWriter();
            patch.WriteAllUpdates(all, Migrator, AutoCreate.All);
            return body + Environment.NewLine + all;
        }
        catch (Exception)
        {
            // Best effort. Whatever stops the DDL being written -- a migrator configured to refuse
            // destructive changes, say -- must not replace the drift report with a second failure.
            return body;
        }
    }

    /// <summary>
    ///     Catalog introspection is privilege-filtered on every provider: an object the
    ///     connection's role cannot see is indistinguishable from one that is not there, so a
    ///     restricted role reads back an empty schema and Weasel concludes that every object is
    ///     missing. The resulting validation failure then reads as "the database is empty" when it
    ///     is not (weasel#598). Say so, but only in the shape that can mean it -- every single
    ///     object missing, and more than one of them, which no partially-migrated database
    ///     produces.
    /// </summary>
    private static string describeTotalAbsence(SchemaMigration patch)
    {
        // Deltas that report None are objects that matched, and a migration always carries a few
        // bookkeeping ones (the schema existence check, for instance) that never report anything
        // else. What matters is whether every object that did report something reported "missing".
        var absent = 0;
        foreach (var delta in patch.Deltas)
        {
            switch (delta.Difference)
            {
                case SchemaPatchDifference.None:
                    continue;
                case SchemaPatchDifference.Create:
                    absent++;
                    continue;
                default:
                    return string.Empty;
            }
        }

        // One missing object is an ordinary migration. Every object missing, and more than one of
        // them, is the shape a privilege-filtered read produces.
        if (absent < 2)
        {
            return string.Empty;
        }

        return
            $"{Environment.NewLine}{Environment.NewLine}Note: all {absent} of the configured objects are reported as missing. "
            + "If this database is not actually empty, the connection's role may not have privileges on the objects that are "
            + "already there -- catalog introspection is filtered by privilege, so an object the role cannot see reads back "
            + "exactly like one that does not exist. Check the role's grants before treating this as schema drift.";
    }

    public virtual TConnection CreateConnection()
    {
        return _connectionSource();
    }

    /// <summary>
    ///     Releases this database's pooled connections by delegating to the provider-specific
    ///     <see cref="Migrator" />, which is a no-op for providers with nothing to release. See
    ///     <see cref="IDatabase.ReleaseConnectionPoolAsync" />.
    ///     <para>
    ///     The connection is created but deliberately never opened — the drivers key their pools off the
    ///     connection string, so it serves only to identify which pool to clear. Opening one here would be
    ///     the opposite of the point when the reason we are clearing is a server refusing connections.
    ///     </para>
    /// </summary>
    public virtual async ValueTask ReleaseConnectionPoolAsync(CancellationToken ct = default)
    {
        await using var conn = CreateConnection();
        await Migrator.ReleaseConnectionPoolAsync(conn, ct).ConfigureAwait(false);
    }

    public Task<SchemaMigration> CreateMigrationAsync(Type featureType, CancellationToken ct = default)
    {
        var feature = FindFeature(featureType);
        return CreateMigrationAsync(feature, ct);
    }

    public async Task<SchemaPatchDifference> ApplyAllConfiguredChangesToDatabaseAsync(
        IGlobalLock<TConnection> globalLock,
        AutoCreate? @override = null,
        ReconnectionOptions? reconnectionOptions = null,
        CancellationToken ct = default
    )
    {
        var autoCreate = @override ?? AutoCreate;
        if (autoCreate == AutoCreate.None)
        {
            autoCreate = AutoCreate.CreateOrUpdate;
        }

        // The features as they are now. One that is added while this apply runs, by a document type another thread uses
        // for the first time, is not in these objects and must not be marked as checked with them.
        var features = BuildFeatureSchemas();
        var objects = features.SelectMany(x => x.Objects).ToArray();

        assertValidIdentifiers(objects);

        foreach (var postProcessing in objects.OfType<ISchemaObjectWithPostProcessing>().ToArray())
        {
            postProcessing.PostProcess(objects);
        }

        // Opt-in fingerprint short-circuit (see Migrator.UseSchemaFingerprinting): computed AFTER
        // post-processing so injected objects (e.g. managed partitions) participate in the hash.
        var fingerprint = Migrator.UseSchemaFingerprinting
            ? SchemaFingerprint.ComputeFingerprint(Migrator, objects)
            : null;

        TConnection? conn = null;

        // weasel#659: the global lock is session-scoped, so nothing but an explicit release -- or the
        // connection actually going back to the pool and being reset -- gives it up. Track whether this
        // call is the holder so a failed migration releases it on the way out.
        var holdsGlobalLock = false;

        try
        {
            conn = CreateConnection();
            await conn.OpenAsync(ct).ConfigureAwait(false);

            // Fast path: when the stamped fingerprint already matches the configured schema, skip the
            // whole apply — no global lock, no catalog introspection. The stamp is only ever written
            // after a successful full apply of this exact configuration.
            if (fingerprint != null)
            {
                var stamped = await SchemaFingerprint
                    .HasStampAsync(conn, Migrator, fingerprint, ct).ConfigureAwait(false);
                if (stamped)
                {
                    markAsChecked(features);
                    return SchemaPatchDifference.None;
                }
            }

            AttainLockResult attainLockResult;

            reconnectionOptions ??= ReconnectionOptions.Default;
            var (maxReconnectionCount, delayInMs) = reconnectionOptions;

            var reconnectionCount = 0;
            do
            {
                attainLockResult = await globalLock.TryAttainLock(conn, ct).ConfigureAwait(false);

                if (!attainLockResult.ShouldReconnect || ++reconnectionCount == maxReconnectionCount)
                    continue;

                // weasel#664: hand the outgoing connection back before overwriting the variable that
                // holds it. The finally below only ever sees the last one, so without this every
                // reconnection attempt abandons a connection -- still holding its socket and its slot
                // in the driver's pool -- until a finalizer gets to it, against a server that is
                // already refusing or terminating connections. That is what put us in this loop.
                await disposeQuietlyAsync(conn).ConfigureAwait(false);

                conn = CreateConnection();
                await conn.OpenAsync(ct).ConfigureAwait(false);

                await Task.Delay(reconnectionCount * delayInMs, ct).ConfigureAwait(false);
            } while (attainLockResult.ShouldReconnect && reconnectionCount < maxReconnectionCount);

            if (attainLockResult == AttainLockResult.Success)
            {
                holdsGlobalLock = true;

                // Re-check the fingerprint now that we hold the lock: a concurrent applier (another
                // replica racing this one) may have applied + stamped while we waited.
                if (fingerprint != null)
                {
                    var stamped = await SchemaFingerprint
                        .HasStampAsync(conn, Migrator, fingerprint, ct).ConfigureAwait(false);
                    if (stamped)
                    {
                        markAsChecked(features);
                        await globalLock.ReleaseLock(conn, ct).ConfigureAwait(false);
                        holdsGlobalLock = false;
                        return SchemaPatchDifference.None;
                    }
                }

                await initializeSchema(conn, ct).ConfigureAwait(false);
                var patch = await SchemaMigration.DetermineAsync(conn, Migrator, ct, objects).ConfigureAwait(false);

                var applied = true;
                if (patch.Difference != SchemaPatchDifference.None)
                {
                    var logger = FailureRecordingMigrationLogger.For(_logger, out var recorder);
                    await Migrator.ApplyAllAsync(conn, patch, autoCreate, logger, ct).ConfigureAwait(false);

                    // weasel#939: a logger other than DefaultMigrationLogger may take a failed statement
                    // and return, and the apply then carries on and finishes without throwing. That keeps
                    // its contract -- nothing is thrown here either -- but the schema is not known to be
                    // there, so neither the fingerprint stamp nor the checked cache may say it is.
                    applied = recorder is not { FailureReported: true };
                }

                if (applied)
                {
                    if (fingerprint != null)
                    {
                        // Stamp only after the apply succeeded, still under the global lock.
                        await SchemaFingerprint.RecordAsync(conn, Migrator, fingerprint, ct)
                            .ConfigureAwait(false);
                    }

                    // Every feature, or none: which feature a failed statement belonged to is not known
                    // here. A feature left unchecked costs one catalog read on its first use, which then
                    // applies it on its own and caches it only if that apply is clean.
                    markAsChecked(features);
                }

                await globalLock.ReleaseLock(conn, ct).ConfigureAwait(false);
                holdsGlobalLock = false;

                return patch.Difference;
            }

            await conn.CloseAsync().ConfigureAwait(false);

            // #308: the global migration lock could not be attained in time. On a multi-replica rolling
            // deploy this is expected for the replicas that lose the race — the winner is applying (or has
            // applied) the migration. ContinueOnFailures lets those replicas start up against the
            // current/soon-to-be-current schema instead of crash-looping; FailFast (default) preserves the
            // historical throw-and-abort behavior.
            if (ResourceMigrationFailureMode == ResourceMigrationFailureMode.ContinueOnFailures)
            {
                return SchemaPatchDifference.None;
            }

            throw new InvalidOperationException(
                "Unable to attain the global lock in time to apply database changes. Another replica is usually "
                + "applying them; set ResourceMigrationFailureMode.ContinueOnFailures to let a replica that loses "
                + "this race start against the schema the winner is applying.");
        }
        catch
        {
            if (holdsGlobalLock && conn != null)
            {
                await releaseGlobalLockAfterFailure(globalLock, conn).ConfigureAwait(false);
            }

            throw;
        }
        finally
        {
            if (conn != null)
                await conn.DisposeAsync().ConfigureAwait(false);
        }
    }

    /// <summary>
    ///     Dispose a connection this method is finished with, in the one place where a failure to
    ///     dispose is not worth surfacing (weasel#664). The connection abandoned by a reconnection
    ///     attempt is broken by definition -- a terminated backend or an unreachable server is what
    ///     made <see cref="IGlobalLock{TConnection}.TryAttainLock" /> ask to reconnect -- so a throw
    ///     out of the dispose is the ordinary case here, not the exceptional one, and letting it out
    ///     would abort the very reconnection the dispose exists to make cheap.
    /// </summary>
    private static async Task disposeQuietlyAsync(TConnection connection)
    {
        try
        {
            await connection.DisposeAsync().ConfigureAwait(false);
        }
        catch (Exception)
        {
            // Nothing to fall back on and nothing to report: the connection is being discarded either
            // way, and the reconnection that follows is the caller's actual business.
        }
    }

    /// <summary>
    ///     Give up the global migration lock when the apply fails (weasel#659). Without this, a
    ///     migration that threw anywhere between attaining the lock and finishing left it held for the
    ///     life of that connection, and every other store or replica sharing the database was locked
    ///     out of migrating -- reporting "Unable to attain the global lock in time to apply database
    ///     changes", whose own advice (ContinueOnFailures) would then start them against an unmigrated
    ///     schema. Disposing the connection is not enough on its own: the reset that releases a
    ///     session-scoped lock only happens when the connection is really returned to the pool, and a
    ///     connection observed sitting idle kept the lock for the rest of the run.
    /// </summary>
    private static async Task releaseGlobalLockAfterFailure(IGlobalLock<TConnection> globalLock, TConnection conn)
    {
        try
        {
            // CancellationToken.None deliberately: a cancelled apply is one of the ways to get here,
            // and passing the caller's token would mean never releasing in exactly that case.
            await globalLock.ReleaseLock(conn, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception)
        {
            // The migration failure is the one the caller needs to see, and a release that cannot run
            // has nothing to fall back on -- the connection is disposed either way.
        }
    }

    public async Task WriteMigrationFileAsync(string filename, CancellationToken ct = default)
    {
        var patch = await CreateMigrationAsync(ct).ConfigureAwait(false);
        await Migrator.WriteMigrationFileAsync(filename, patch, ct).ConfigureAwait(false);
    }

    public virtual void ResetSchemaExistenceChecks()
    {
        _checks.Clear();
    }

    [Obsolete("Use async version")]
    public void EnsureStorageExists(Type featureType)
    {
        if (AutoCreate == AutoCreate.None)
        {
            return;
        }

#pragma warning disable VSTHRD002
        ensureStorageExistsAsync(new List<Type>(), featureType, default).AsTask().GetAwaiter().GetResult();
#pragma warning restore VSTHRD002
    }

    public ValueTask EnsureStorageExistsAsync(Type featureType, CancellationToken token = default)
    {
        if (AutoCreate == AutoCreate.None)
        {
            return new ValueTask();
        }

        return ensureStorageExistsWithoutResultAsync(featureType, token);
    }

    private async ValueTask ensureStorageExistsWithoutResultAsync(Type featureType, CancellationToken token)
    {
        // No exception for a failure a logger took and returned from: the logger has been told, and the
        // feature is left unchecked so the next call tries again (weasel#939)
        await ensureStorageExistsAsync(new List<Type>(), featureType, token).ConfigureAwait(false);
    }


    public virtual IFeatureSchema FindFeature(Type featureType)
    {
        return null; // TODO - could get smarter and try to create by type
    }

    public void MarkAllFeaturesAsChecked()
    {
        markAsChecked(BuildFeatureSchemas());
    }

    private void markAsChecked(IFeatureSchema[] features)
    {
        foreach (var feature in features) _checks[feature.StorageType] = true;
    }

    /// <returns>
    ///     Whether the feature and everything it depends on are known to exist: false when a failed statement
    ///     was handed to a migration logger that returned (weasel#939), here or in a dependency.
    /// </returns>
    private async ValueTask<bool> ensureStorageExistsAsync(
        IList<Type> types,
        Type featureType,
        CancellationToken token = default
    )
    {
        if (_checks.ContainsKey(featureType))
        {
            return true;
        }

        var feature = FindFeature(featureType);

        if (feature == null)
        {
            throw new ArgumentOutOfRangeException(nameof(featureType),
                $"Unknown feature type {featureType.FullName}");
        }

        if (_checks.ContainsKey(feature.StorageType))
        {
            _checks[featureType] = true;
            return true;
        }

        // Preventing cyclic dependency problems
        if (types.Contains(featureType))
        {
            return true;
        }

        types.Fill(featureType);

        await initializeSchemaWithNewConnection(token).ConfigureAwait(false);

        // A dependency that failed is not cached, and neither is this feature: once this feature is cached,
        // its next check returns before it reaches the dependencies, so the failed one would never be
        // tried again through it.
        var dependenciesApplied = true;
        foreach (var dependentType in feature.DependentTypes())
        {
            if (!await ensureStorageExistsAsync(types, dependentType, token).ConfigureAwait(false))
            {
                dependenciesApplied = false;
            }
        }

        return await applyFeatureAsync(featureType, feature, token, false, dependenciesApplied)
            .ConfigureAwait(false);
    }

    /// <summary>
    ///     Run every identifier these objects will write into DDL through the provider's
    ///     <see cref="Migrator.AssertValidIdentifier" />: the named objects they create
    ///     (<see cref="ISchemaObject.AllNames" />) and, for those that declare them, the names
    ///     that are not objects of their own — columns, primary key, check constraints
    ///     (<see cref="ISchemaObjectWithLocalIdentifiers" />, weasel#448).
    /// </summary>
    /// <remarks>
    ///     This is the migration path only, and deliberately so. Calling a schema object's
    ///     <c>WriteCreateStatement</c> or <c>ApplyChangesAsync</c> directly bypasses it — those
    ///     callers get correct quoting rather than a rejection, which is what makes a legacy name
    ///     like <c>unit price</c> usable through the direct API while the migration path stays
    ///     strict about what it will create.
    /// </remarks>
    private void assertValidIdentifiers(IEnumerable<ISchemaObject> objects)
    {
        foreach (var schemaObject in objects)
        {
            foreach (var objectName in schemaObject.AllNames())
            {
                Migrator.AssertValidIdentifier(objectName.Name);
            }

            if (schemaObject is ISchemaObjectWithLocalIdentifiers withLocals)
            {
                foreach (var name in withLocals.LocalIdentifiers())
                {
                    Migrator.AssertValidLocalIdentifier(name);
                }
            }
        }
    }

    protected async ValueTask generateOrUpdateFeature(Type featureType, IFeatureSchema feature, CancellationToken token,
        bool skipPostProcessing)
    {
        await applyFeatureAsync(featureType, feature, token, skipPostProcessing, true).ConfigureAwait(false);
    }

    /// <summary>
    ///     Apply one feature and cache it as checked, but only when the apply is clean and
    ///     <paramref name="dependenciesApplied" /> says its dependencies were too (weasel#939).
    /// </summary>
    /// <returns>Whether the feature, and its dependencies, are known to exist.</returns>
    private async ValueTask<bool> applyFeatureAsync(Type featureType, IFeatureSchema feature, CancellationToken token,
        bool skipPostProcessing, bool dependenciesApplied)
    {
        if (_checks.ContainsKey(featureType))
        {
            RegisterCheck(featureType, feature);
            return true;
        }

        var schemaObjects = feature.Objects;

        assertValidIdentifiers(schemaObjects);

        if (!skipPostProcessing)
        {
            var allObjects = AllObjects().ToArray();
            foreach (var processing in schemaObjects.OfType<ISchemaObjectWithPostProcessing>().ToArray())
            {
                processing.PostProcess(allObjects);
            }
        }

        using (await _migrateLocker.Lock(5.Seconds(), $"applying the schema for {featureType.Name}", token).ConfigureAwait(false))
        {
            if (_checks.ContainsKey(featureType))
            {
                RegisterCheck(featureType, feature);
                return true;
            }

            var applied = await executeMigration(schemaObjects, token).ConfigureAwait(false) && dependenciesApplied;

            // Not cached when a statement failed: the next check determines the feature again and retries,
            // which hands the failure to the logger again instead of skipping the feature for good
            if (applied)
            {
                RegisterCheck(featureType, feature);
            }

            return applied;
        }
    }

    /// <returns>
    ///     False when a statement failed and the migration logger took it and returned (weasel#939). A failure
    ///     under <see cref="DefaultMigrationLogger" />, or a logger that throws, still throws out of here.
    /// </returns>
    private async Task<bool> executeMigration(ISchemaObject[] schemaObjects, CancellationToken ct = default)
    {
        await using var conn = _connectionSource();

        await conn.OpenAsync(ct).ConfigureAwait(false);
        await initializeSchema(conn, ct).ConfigureAwait(false);

        var migration = await SchemaMigration.DetermineAsync(conn, Migrator, ct, schemaObjects).ConfigureAwait(false);

        if (migration.Difference == SchemaPatchDifference.None)
        {
            return true;
        }

        migration.AssertPatchingIsValid(AutoCreate);

        var logger = FailureRecordingMigrationLogger.For(_logger, out var recorder);
        await Migrator.ApplyAllAsync(conn, migration, AutoCreate, logger, ct)
            .ConfigureAwait(false);

        return recorder is not { FailureReported: true };
    }

    private void RegisterCheck(Type featureType, IFeatureSchema feature)
    {
        _checks[featureType] = true;
        if (feature.StorageType != featureType)
        {
            _checks[feature.StorageType] = true;
        }
    }
}
