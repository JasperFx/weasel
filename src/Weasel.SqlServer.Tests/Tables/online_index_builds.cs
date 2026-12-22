using Shouldly;
using Weasel.Core;
using Weasel.SqlServer.Tables;
using Xunit;

namespace Weasel.SqlServer.Tests.Tables;

/// <summary>
///     <see cref="IndexDefinition.IsOnline" /> builds an index <c>WITH (ONLINE = ON)</c> on the editions that have
///     online index operations and offline on the rest, from the same script (weasel#960).
/// </summary>
/// <remarks>
///     The integration facts assert the same outcome on any edition, so they hold wherever
///     <c>weasel_sqlserver_testing_database</c> points. The docker-compose server (Azure SQL Edge, EngineEdition 9)
///     takes the online branch; pointing the variable at an Express or Standard server runs the offline one.
/// </remarks>
public class online_index_builds: IntegrationContext
{
    public online_index_builds(): base("ixbuild")
    {
    }

    private static Table people(bool withIndex, bool online = true)
    {
        var table = new Table("ixbuild.people");
        table.AddColumn<int>("id").AsPrimaryKey();
        table.AddColumn<string>("name");
        table.AddColumn<int>("age");

        if (withIndex)
        {
            table.Indexes.Add(new IndexDefinition("ix_people_name")
            {
                Columns = ["name"],
                IncludedColumns = ["age"],
                Predicate = "name <> 'nobody'",
                FillFactor = 80,
                IsOnline = online
            });
        }

        return table;
    }

    private static string createStatementFor(IndexDefinition index, Table table)
    {
        var writer = new StringWriter();
        index.WriteCreateStatement(table, writer);
        return writer.ToString();
    }

    private async Task<bool> indexExists(string name)
    {
        await using var cmd = theConnection.CreateCommand();
        cmd.CommandText =
            $"select count(*) from sys.indexes where name = N'{name}' and object_id = object_id(N'ixbuild.people')";
        return (int)(await cmd.ExecuteScalarAsync())! == 1;
    }

    [Fact]
    public void an_online_index_is_built_online_behind_an_edition_check()
    {
        var table = people(true);
        var sql = createStatementFor(table.Indexes.Single(), table);

        sql.ShouldContain("IF CAST(SERVERPROPERTY('EngineEdition') AS int) IN (3, 5, 8, 9)");

        // An edition without online index operations refuses ONLINE = ON when it compiles the batch, so the online
        // build has to be dynamic SQL; the literal in the predicate is doubled inside the EXEC string
        sql.ShouldContain(
            "EXEC(N'CREATE INDEX ix_people_name ON ixbuild.people (name) INCLUDE (age) WHERE (name <> ''nobody'') WITH (fillfactor=80, ONLINE = ON);');");

        // ...and the offline build is the one every other edition runs
        sql.ShouldContain(
            "    ELSE\n        CREATE INDEX ix_people_name ON ixbuild.people (name) INCLUDE (age) WHERE (name <> 'nobody') WITH (fillfactor=80);"
                .ReplaceLineEndings());

        sql.ShouldContain("-- On any other edition the index is built offline");
    }

    [Fact]
    public void the_online_build_keeps_the_existence_guard()
    {
        var table = people(true);
        var sql = createStatementFor(table.Indexes.Single(), table);

        sql.ShouldStartWith(
            "IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'ix_people_name' AND object_id = OBJECT_ID(N'ixbuild.people'))");
        sql.ShouldContain("BEGIN");
        sql.TrimEnd().ShouldEndWith("END");
    }

    [Fact]
    public void an_index_that_is_not_online_is_written_as_before()
    {
        var table = people(true, online: false);
        var sql = createStatementFor(table.Indexes.Single(), table);

        sql.ShouldNotContain("ONLINE");
        sql.ShouldNotContain("EngineEdition");
    }

    [Fact]
    public void online_is_not_part_of_the_index_definition()
    {
        var table = people(true);
        var online = table.Indexes.Single();
        var offline = people(true, online: false).Indexes.Single();

        // ToDDL is the canonical text delta detection compares, so it never says ONLINE
        online.ToDDL(table).ShouldNotContain("ONLINE");
        online.Matches(offline, table).ShouldBeTrue();
        offline.Matches(online, table).ShouldBeTrue();

        ((ITableIndex)online).HasProviderSpecificOptions.ShouldBe(((ITableIndex)offline).HasProviderSpecificOptions);
    }

    [Fact]
    public void a_json_index_refuses_online()
    {
        var table = new Table("ixbuild.docs");
        table.AddColumn<Guid>("id").AsPrimaryKey();
        table.AddColumn("data", "json");
        var index = new JsonIndexDefinition("jidx_docs", "data") { IsOnline = true };

        Should.Throw<InvalidOperationException>(() => index.ToDDL(table)).Message.ShouldContain(nameof(IndexDefinition.IsOnline));
    }

    [Fact]
    public async Task a_table_created_with_an_online_index_has_the_index()
    {
        await ResetSchema();
        var table = people(true);

        await CreateSchemaObjectInDatabase(table);

        (await indexExists("ix_people_name")).ShouldBeTrue();
        (await table.FindDeltaAsync(theConnection)).Difference.ShouldBe(SchemaPatchDifference.None);
    }

    [Fact]
    public async Task a_migration_adds_an_online_index_to_an_existing_table()
    {
        await ResetSchema();
        await CreateSchemaObjectInDatabase(people(false));

        var table = people(true);
        (await table.FindDeltaAsync(theConnection)).Difference.ShouldBe(SchemaPatchDifference.Update);

        await table.ApplyChangesAsync(theConnection);

        (await indexExists("ix_people_name")).ShouldBeTrue();
        (await table.FindDeltaAsync(theConnection)).Difference.ShouldBe(SchemaPatchDifference.None);
    }

    [Fact]
    public async Task an_index_built_offline_satisfies_a_model_that_asks_for_online()
    {
        await ResetSchema();
        await CreateSchemaObjectInDatabase(people(true, online: false));

        (await people(true).FindDeltaAsync(theConnection)).Difference.ShouldBe(SchemaPatchDifference.None);
    }

    [Fact]
    public async Task an_index_built_online_satisfies_a_model_that_does_not_ask_for_it()
    {
        await ResetSchema();
        await CreateSchemaObjectInDatabase(people(true));

        (await people(true, online: false).FindDeltaAsync(theConnection)).Difference.ShouldBe(SchemaPatchDifference.None);
    }
}
