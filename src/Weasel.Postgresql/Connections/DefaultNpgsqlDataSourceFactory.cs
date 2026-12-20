using System.Runtime.CompilerServices;
using JasperFx.Core;
using Npgsql;

namespace Weasel.Postgresql.Connections;

public class DefaultNpgsqlDataSourceFactory: INpgsqlDataSourceFactory, IAsyncDisposable, IDisposable
{
    protected readonly Cache<string, NpgsqlDataSourceBuilder> Builders = new();
    protected readonly Cache<string, NpgsqlDataSource> DataSources = new();

    public DefaultNpgsqlDataSourceFactory(Func<string, NpgsqlDataSourceBuilder> dataSourceBuilderFactory)
    {
        Builders.OnMissing = dataSourceBuilderFactory;
        DataSources.OnMissing = connectionString =>
        {
            var builder = Builders[connectionString];
            var dataSource = builder.Build();
            Cached.AddOrUpdate(dataSource, CachedMarker);
            return dataSource;
        };
    }

    // weasel#947: every data source a factory has cached, so a database built on one never disposes it. The
    // factory hands the same instance to every later Create() for that connection string, and a disposed one
    // stays in the cache: one database disposing it broke every other database holding it, and every database
    // built for that connection string afterwards. Weak, so a data source nothing references any more can go.
    private static readonly ConditionalWeakTable<NpgsqlDataSource, object> Cached = new();
    private static readonly object CachedMarker = new();

    /// <summary>
    ///     Is <paramref name="dataSource" /> one a <see cref="DefaultNpgsqlDataSourceFactory" /> built and caches?
    ///     Such a data source belongs to the factory: it is handed to every database built for its connection
    ///     string, and the factory disposes it when it is disposed itself. A <see cref="PostgresqlDatabase" />
    ///     built on one never disposes it (weasel#947).
    /// </summary>
    internal static bool IsCached(NpgsqlDataSource dataSource) => Cached.TryGetValue(dataSource, out _);

    public DefaultNpgsqlDataSourceFactory(): this(connectionString => new NpgsqlDataSourceBuilder(connectionString))
    {
    }

    public virtual NpgsqlDataSource Create(string connectionString) =>
        DataSources[connectionString];

    /// <summary>
    /// This factory builds and caches the data sources it hands out, so it owns their lifetime: it disposes
    /// them when it is disposed. A <see cref="PostgresqlDatabase" /> built on one of them does not dispose it,
    /// whatever its own <c>ownsDataSource</c> argument says, because the factory hands the same instance to
    /// every database built for that connection string (weasel#947).
    /// </summary>
    public virtual bool OwnsDataSource(NpgsqlDataSource dataSource) => true;

    public virtual void Dispose()
    {
        var dataSources = DataSources.ToList();
        DataSources.ClearAll();

        foreach (var dataSource in dataSources)
        {
            dataSource.Dispose();
        }
    }

    public async ValueTask DisposeAsync()
    {
        var dataSources = DataSources.ToList();
        DataSources.ClearAll();

        foreach (var dataSource in dataSources)
        {
            await dataSource.DisposeAsync().ConfigureAwait(false);
        }
    }
}
