using System.Security;
using Microsoft.Data.SqlClient;
using Shouldly;
using Xunit;

namespace Weasel.SqlServer.Tests;

/// <summary>
///     weasel#936 (from wolverine#6397). <see cref="SqlServerMigrator.EnsureDatabaseExistsAsync" /> opens
///     connections of its own from the caller's connection string, so credentials that live on the
///     connection rather than in the string (<c>AccessTokenCallback</c>, <c>AccessToken</c>,
///     <c>Credential</c>) never reached them. <see cref="SqlServerMigrator.ConfigureConnection" /> is how
///     a caller puts them back. A <see cref="SqlCredential" /> is the stand-in for a token here: like a
///     token it is set on the connection, not in the string, and a local container accepts it.
/// </summary>
public class ensure_database_keeps_connection_credentials
{
    [Fact]
    public async Task creates_the_database_with_credentials_that_only_the_callback_supplies()
    {
        var databaseName = $"weasel_ensure_cred_{Guid.NewGuid():N}";
        var (connectionString, credential) = splitOutCredentials(databaseName);

        var configured = new List<string>();
        var migrator = new SqlServerMigrator
        {
            DatabaseAvailabilityTimeout = TimeSpan.Zero,
            ConfigureConnection = conn =>
            {
                // Has to run before the connection is opened, or it is too late to authenticate it.
                conn.State.ShouldBe(System.Data.ConnectionState.Closed);
                conn.Credential = credential;
                configured.Add(new SqlConnectionStringBuilder(conn.ConnectionString).InitialCatalog);
            }
        };

        try
        {
            await using var conn = new SqlConnection(connectionString) { Credential = credential };
            await migrator.EnsureDatabaseExistsAsync(conn);

            // The admin connection to master, then the wait for the new database.
            configured.Count.ShouldBeGreaterThanOrEqualTo(2);
            configured.ShouldContain("master");
            configured.ShouldContain(databaseName);

            await using var verify = new SqlConnection(connectionString) { Credential = credential };
            await verify.OpenAsync();
        }
        finally
        {
            await dropDatabaseAsync(databaseName);
        }
    }

    [Fact]
    public async Task without_the_callback_the_connections_it_opens_cannot_log_in()
    {
        // Pins why the callback exists: credentials on the caller's connection are not carried over.
        var databaseName = $"weasel_ensure_cred_{Guid.NewGuid():N}";
        var (connectionString, credential) = splitOutCredentials(databaseName);

        var migrator = new SqlServerMigrator { DatabaseAvailabilityTimeout = TimeSpan.Zero };

        try
        {
            await using var conn = new SqlConnection(connectionString) { Credential = credential };
            await Should.ThrowAsync<SqlException>(() => migrator.EnsureDatabaseExistsAsync(conn));
        }
        finally
        {
            await dropDatabaseAsync(databaseName);
        }
    }

    private static (string connectionString, SqlCredential credential) splitOutCredentials(string databaseName)
    {
        var builder = new SqlConnectionStringBuilder(ConnectionSource.ConnectionString)
        {
            InitialCatalog = databaseName
        };

        var userId = builder.UserID;
        var password = new SecureString();
        foreach (var c in builder.Password)
        {
            password.AppendChar(c);
        }

        password.MakeReadOnly();

        builder.Remove("User ID");
        builder.Remove("Password");

        return (builder.ConnectionString, new SqlCredential(userId, password));
    }

    private static async Task dropDatabaseAsync(string databaseName)
    {
        var adminBuilder = new SqlConnectionStringBuilder(ConnectionSource.ConnectionString)
        {
            InitialCatalog = "master"
        };
        await using var adminConn = new SqlConnection(adminBuilder.ConnectionString);
        await adminConn.OpenAsync();

        await using var cmd = adminConn.CreateCommand();
        cmd.CommandText = $@"
            IF DB_ID('{databaseName}') IS NOT NULL
            BEGIN
                ALTER DATABASE [{databaseName}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE;
                DROP DATABASE [{databaseName}];
            END";
        await cmd.ExecuteNonQueryAsync();
    }
}
