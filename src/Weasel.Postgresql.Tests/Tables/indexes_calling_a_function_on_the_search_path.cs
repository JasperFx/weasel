using JasperFx;
using Npgsql;
using Shouldly;
using Weasel.Core;
using Weasel.Postgresql.Tables;
using Xunit;

namespace Weasel.Postgresql.Tests.Tables;

/// <summary>
///     <c>pg_get_indexdef</c> leaves the schema off a function that the connection finds through its search path. An
///     index declared with <c>app.fold_body(body)</c> then came back as <c>fold_body(body)</c>, read as changed, and
///     was dropped and built again by every migration.
/// </summary>
/// <remarks>
///     The function is in a schema of its own on purpose: <c>public</c> and the schema of the table are left out of the
///     comparison anyway.
/// </remarks>
[Collection("index_search_path")]
public class indexes_calling_a_function_on_the_search_path: IntegrationContext
{
    private const string FunctionsA = "index_search_path_fn_a";
    private const string FunctionsB = "index_search_path_fn_b";
    private const string MixedCase = "IndexSearchPathFn";

    public indexes_calling_a_function_on_the_search_path(): base("index_search_path")
    {
    }

    public override async ValueTask InitializeAsync()
    {
        await ResetSchema();
        foreach (var schema in new[] { FunctionsA, FunctionsB, $"\"{MixedCase}\"" })
        {
            await theConnection.CreateCommand(
                $"""
                 drop schema if exists {schema} cascade;
                 create schema {schema};
                 create function {schema}.fold_body(text) returns text language sql immutable as 'select lower($1)';
                 create function {schema}.is_long(text) returns boolean language sql immutable as 'select length($1) > 5';
                 """).ExecuteNonQueryAsync();
        }
    }

    private async Task<NpgsqlConnection> openAsync(string? searchPath)
    {
        var builder = new NpgsqlConnectionStringBuilder(ConnectionSource.ConnectionString) { Pooling = false };
        if (searchPath != null)
        {
            builder.SearchPath = searchPath;
        }

        var connection = new NpgsqlConnection(builder.ConnectionString);
        await connection.OpenAsync();
        return connection;
    }

    private Table docs(string expression, Action<IndexDefinition>? configure = null)
    {
        var table = new Table(new PostgresqlObjectName(SchemaName, "docs"));
        table.AddColumn<int>("id").AsPrimaryKey();
        table.AddColumn<string>("body");

        var index = new IndexDefinition("idx_docs_body") { Columns = [expression] };
        configure?.Invoke(index);
        table.Indexes.Add(index);

        return table;
    }

    private static async Task applyAsync(NpgsqlConnection connection, Table table)
        => await new PostgresqlMigrator().ApplyAllAsync(connection,
            await SchemaMigration.DetermineAsync(connection, table), AutoCreate.CreateOrUpdate);

    private static async Task<SchemaPatchDifference> differenceAsync(NpgsqlConnection connection, Table table)
        => (await SchemaMigration.DetermineAsync(connection, table)).Difference;

    private async Task<string> printedAsync(NpgsqlConnection connection)
        => (string)(await connection
            .CreateCommand($"select pg_get_indexdef('{SchemaName}.idx_docs_body'::regclass)")
            .ExecuteScalarAsync())!;

    private async Task<uint> oidAsync(NpgsqlConnection connection)
        => (uint)(await connection
            .CreateCommand($"select '{SchemaName}.idx_docs_body'::regclass::oid")
            .ExecuteScalarAsync())!;

    [Theory]
    [InlineData(FunctionsA)]
    [InlineData($"{FunctionsA},public")]
    [InlineData($"public,{FunctionsB},{FunctionsA}", FunctionsB)]
    [InlineData($"index_search_path,{FunctionsA}")]
    public async Task the_index_is_left_alone(string searchPath, string functions = FunctionsA)
    {
        await using var connection = await openAsync(searchPath);
        var table = () => docs($"{functions}.fold_body(body)");
        await applyAsync(connection, table());

        (await printedAsync(connection)).ShouldNotContain(functions, customMessage: "not the case under test");

        (await differenceAsync(connection, table())).ShouldBe(SchemaPatchDifference.None);

        var existing = await table().FetchExistingAsync(connection);
        table().Indexes.Single().AssertMatches(existing!.Indexes.Single(), table());

        var oid = await oidAsync(connection);
        await applyAsync(connection, table());
        (await oidAsync(connection)).ShouldBe(oid);
    }

    [Fact]
    public async Task the_function_may_be_in_the_predicate_or_nested()
    {
        await using var connection = await openAsync(FunctionsA);
        var table = () => docs($"{FunctionsA}.fold_body({FunctionsA}.fold_body(body))",
            x => x.Predicate = $"{FunctionsA}.is_long(body)");
        await applyAsync(connection, table());

        (await differenceAsync(connection, table())).ShouldBe(SchemaPatchDifference.None);
    }

    /// <summary>
    ///     The ngram index of Marten, for a document in another schema than the store
    /// </summary>
    [Theory]
    [InlineData(null)]
    [InlineData(FunctionsA)]
    public async Task a_gin_index_over_a_json_member(string? searchPath)
    {
        await using var connection = await openAsync(searchPath);
        await connection.CreateCommand(
            $"create function {FunctionsA}.grams(text, boolean) returns tsvector language sql immutable as 'select to_tsvector(''english''::regconfig, $1)'")
            .ExecuteNonQueryAsync();

        var table = () =>
        {
            var docs = this.docs($"{FunctionsA}.grams(data ->> 'Title',FALSE)", x => x.Method = IndexMethod.gin);
            docs.AddColumn("data", "jsonb");
            return docs;
        };
        await applyAsync(connection, table());

        (await differenceAsync(connection, table())).ShouldBe(SchemaPatchDifference.None);
    }

    [Fact]
    public async Task the_schema_may_need_quotes()
    {
        await using var connection = await openAsync($"\"{MixedCase}\"");
        var table = () => docs($"\"{MixedCase}\".fold_body(body)");
        await applyAsync(connection, table());

        (await printedAsync(connection)).ShouldNotContain(MixedCase, customMessage: "not the case under test");
        (await differenceAsync(connection, table())).ShouldBe(SchemaPatchDifference.None);
    }

    /// <summary>
    ///     The name without a schema stands for one function only, so an index that calls its namesake in another schema
    ///     is a different index, whatever the search path is.
    /// </summary>
    [Theory]
    [InlineData(null)]
    [InlineData(FunctionsA)]
    [InlineData(FunctionsB)]
    [InlineData($"{FunctionsA},{FunctionsB}")]
    [InlineData($"{FunctionsB},{FunctionsA}")]
    public async Task a_function_of_the_same_name_in_another_schema_is_a_difference(string? searchPath)
    {
        await using var connection = await openAsync(searchPath);
        await applyAsync(connection, docs($"{FunctionsA}.fold_body(body)"));

        (await differenceAsync(connection, docs($"{FunctionsA}.fold_body(body)"))).ShouldBe(SchemaPatchDifference.None);
        (await differenceAsync(connection, docs($"{FunctionsB}.fold_body(body)")))
            .ShouldBe(SchemaPatchDifference.Update);

        // and it can be repaired
        await applyAsync(connection, docs($"{FunctionsB}.fold_body(body)"));
        (await differenceAsync(connection, docs($"{FunctionsB}.fold_body(body)"))).ShouldBe(SchemaPatchDifference.None);
        (await differenceAsync(connection, docs($"{FunctionsA}.fold_body(body)")))
            .ShouldBe(SchemaPatchDifference.Update);
    }

    [Theory]
    [InlineData(null)]
    [InlineData(FunctionsA)]
    public async Task any_other_change_is_still_a_difference(string? searchPath)
    {
        await using var connection = await openAsync(searchPath);
        await applyAsync(connection, docs($"{FunctionsA}.fold_body(body)"));

        (await differenceAsync(connection, docs($"{FunctionsA}.is_long(body)"))).ShouldBe(SchemaPatchDifference.Update);
        (await differenceAsync(connection, docs("body"))).ShouldBe(SchemaPatchDifference.Update);
        (await differenceAsync(connection, docs($"{FunctionsA}.fold_body(body)", x => x.IsUnique = true)))
            .ShouldBe(SchemaPatchDifference.Update);
        (await differenceAsync(connection,
                docs($"{FunctionsA}.fold_body(body)", x => x.Predicate = $"{FunctionsA}.is_long(body)")))
            .ShouldBe(SchemaPatchDifference.Update);
    }

    /// <summary>
    ///     A declaration that leaves the schema off, as one written for this search path may, compared equal before.
    /// </summary>
    [Fact]
    public async Task the_declaration_may_leave_the_schema_off()
    {
        await using var connection = await openAsync(FunctionsA);
        await applyAsync(connection, docs("fold_body(body)"));

        (await differenceAsync(connection, docs("fold_body(body)"))).ShouldBe(SchemaPatchDifference.None);
    }
}
