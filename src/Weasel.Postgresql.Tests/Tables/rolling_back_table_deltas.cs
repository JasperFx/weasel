using JasperFx;
using JasperFx.Core;
using Shouldly;
using Weasel.Core;
using Weasel.Postgresql.Tables;
using Xunit;

namespace Weasel.Postgresql.Tests.Tables;

[Collection("rollbacks")]
public class rolling_back_table_deltas: IntegrationContext
{
    private Table initial;
    private Table configured;

    public rolling_back_table_deltas(): base("rollbacks")
    {
        initial = new Table("rollbacks.people");
        initial.AddColumn<int>("id").AsPrimaryKey();
        initial.AddColumn<string>("first_name");
        initial.AddColumn<string>("last_name");
        initial.AddColumn<string>("user_name");
        initial.AddColumn("data", "jsonb");

        configured = new Table("rollbacks.people");
        configured.AddColumn<int>("id").AsPrimaryKey();
        configured.AddColumn<string>("first_name");
        configured.AddColumn<string>("last_name");
        configured.AddColumn<string>("user_name");
        configured.AddColumn("data", "jsonb");
    }

    private async Task AssertRollbackIsSuccessful(params Table[] otherTables)
    {
        await ResetSchema();

        foreach (var table in otherTables)
        {
            await CreateSchemaObjectInDatabase(table);
        }

        await CreateSchemaObjectInDatabase(initial);

        await Task.Delay(100.Milliseconds());

        var delta = await configured.FindDeltaAsync(theConnection);

        var migration = new SchemaMigration(new ISchemaObjectDelta[] { delta });

        await new PostgresqlMigrator().ApplyAllAsync(theConnection, migration, AutoCreate.CreateOrUpdate);

        await Task.Delay(100.Milliseconds());

        await migration.RollbackAllAsync(theConnection, new PostgresqlMigrator());

        var delta2 = await initial.FindDeltaAsync(theConnection);
        delta2.Difference.ShouldBe(SchemaPatchDifference.None);
    }

    [Fact]
    public async Task columns_forward_and_backwards()
    {
        initial.AddColumn<string>("random");
        configured.AddColumn<string>("other");

        await AssertRollbackIsSuccessful();
    }

    [Fact]
    public async Task indexes_forward_and_backwards()
    {
        initial.ModifyColumn("user_name").AddIndex();
        configured.ModifyColumn("last_name").AddIndex();

        await AssertRollbackIsSuccessful();
    }

    [Fact]
    public async Task changed_index()
    {
        initial.ModifyColumn("user_name").AddIndex();
        configured.ModifyColumn("user_name").AddIndex(i => i.IsUnique = true);

        await AssertRollbackIsSuccessful();
    }

    // weasel#967: the rollback for a dropped index is written from the index read back from the catalog, and
    // PostgreSQL only takes an expression in an index inside parentheses
    [Fact]
    public async Task a_dropped_computed_index_is_put_back()
    {
        initial.Indexes.Add(new IndexDefinition("idx_people_data_name") { Columns = new[] { "(data ->> 'Name')" } });

        await AssertRollbackIsSuccessful();
    }

    // weasel#967, with the expression written the way the catalog prints it and a second, plain column
    [Fact]
    public async Task a_dropped_multi_column_computed_index_is_put_back()
    {
        initial.Indexes.Add(new IndexDefinition("idx_people_data_name_user")
        {
            Columns = new[] { "lower(data ->> 'Name')", "user_name" }
        });

        await AssertRollbackIsSuccessful();
    }

    // weasel#967, a gin index with an operator class over a JSON member
    [Fact]
    public async Task a_dropped_jsonb_path_ops_index_over_a_json_member_is_put_back()
    {
        var index = new IndexDefinition("idx_people_data_roles") { Columns = new[] { "(data -> 'Roles')" } };
        index.ToGinWithJsonbPathOps();
        initial.Indexes.Add(index);

        await AssertRollbackIsSuccessful();
    }

    // marten#6480: the rollback for a dropped CAST index, as Marten configures a computed index, writes the CAST
    // without another pair of parentheses around it, and PostgreSQL still takes it
    [Fact]
    public async Task a_dropped_cast_index_is_put_back()
    {
        initial.Indexes.Add(new IndexDefinition("idx_people_data_color")
        {
            Columns = new[] { "id", "CAST(data ->> 'Color' as integer)" }
        });

        await AssertRollbackIsSuccessful();
    }

    // weasel#967, an index whose expression changes, so the rollback re-creates the catalog's version of it
    [Fact]
    public async Task a_changed_computed_index_is_put_back()
    {
        initial.Indexes.Add(new IndexDefinition("idx_people_data") { Columns = new[] { "(data ->> 'Name')" } });
        configured.Indexes.Add(new IndexDefinition("idx_people_data") { Columns = new[] { "(data ->> 'Other')" } });

        await AssertRollbackIsSuccessful();
    }

    [Fact]
    public async Task changed_ignored_index()
    {
        initial.ModifyColumn("last_name").AddIndex(); // required to have non-empty rollback
        initial.ModifyColumn("user_name").AddIndex(idx => idx.Name = "ignore_me");
        configured.IgnoreIndex("ignore_me");

        await AssertRollbackIsSuccessful();
    }

    [Fact]
    public async Task new_fkey_should_be_dropped_on_rollback()
    {
        var states = new Table("rollbacks.states");
        states.AddColumn<int>("id").AsPrimaryKey();

        configured.AddColumn<int>("state_id")
            .ForeignKeyTo(states, "id");

        await AssertRollbackIsSuccessful(states);
    }

    [Fact]
    public async Task if_an_fkey_is_removed_rollback_should_put_it_back()
    {
        var states = new Table("rollbacks.states");
        states.AddColumn<int>("id").AsPrimaryKey();

        initial.AddColumn<int>("state_id").ForeignKeyTo(states, "id");

        await AssertRollbackIsSuccessful(states);
    }

    [Fact]
    public async Task changed_primary_key()
    {
        configured.AddColumn<string>("tenant_id").AsPrimaryKey().DefaultValueByString("foo");

        await AssertRollbackIsSuccessful();
    }
}
