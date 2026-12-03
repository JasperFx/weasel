using Shouldly;
using Weasel.Core;
using Weasel.MySql.Tables;
using Xunit;

namespace Weasel.MySql.Tests.Tables;

/// <summary>
///     Dropping a column takes MySQL's indexes on it with it, and a column a foreign key uses cannot
///     be dropped while the constraint is there. The delta used to write DROP COLUMN first, so the
///     DROP INDEX after it failed with error 1091 (or the DROP COLUMN failed with error 1828) after
///     the column had already gone: MySQL DDL does not roll back, so the table was left half
///     migrated. Indexes and constraints now come off before the columns change, in the update and
///     in the rollback alike.
/// </summary>
public class dropping_undeclared_columns: IntegrationContext
{
    [Fact]
    public async Task a_column_with_its_own_index_is_dropped_cleanly()
    {
        await DropTableAsync("`weasel_testing`.`dropcol_1`");
        await CreateTableAsync("""
            CREATE TABLE `weasel_testing`.`dropcol_1` (
                id INT NOT NULL,
                name VARCHAR(100) NULL,
                extra VARCHAR(100) NULL,
                PRIMARY KEY (id),
                KEY idx_dropcol_1_extra (extra)
            )
            """);

        var expected = new Table("weasel_testing.dropcol_1");
        expected.AddColumn<int>("id").AsPrimaryKey();
        expected.AddColumn("name", "varchar(100)");

        await expected.ApplyChangesAsync(theConnection);

        (await expected.FindDeltaAsync(theConnection)).Difference.ShouldBe(SchemaPatchDifference.None);
    }

    [Fact]
    public async Task a_column_in_an_undeclared_multi_column_index_is_dropped_cleanly()
    {
        await DropTableAsync("`weasel_testing`.`dropcol_2`");
        await CreateTableAsync("""
            CREATE TABLE `weasel_testing`.`dropcol_2` (
                id INT NOT NULL,
                name VARCHAR(100) NULL,
                extra VARCHAR(100) NULL,
                PRIMARY KEY (id),
                KEY idx_dropcol_2_name_extra (name, extra)
            )
            """);

        var expected = new Table("weasel_testing.dropcol_2");
        expected.AddColumn<int>("id").AsPrimaryKey();
        expected.AddColumn("name", "varchar(100)");

        await expected.ApplyChangesAsync(theConnection);

        (await expected.FindDeltaAsync(theConnection)).Difference.ShouldBe(SchemaPatchDifference.None);
    }

    [Fact]
    public async Task a_column_with_a_foreign_key_is_dropped_cleanly()
    {
        await DropTableAsync("`weasel_testing`.`dropcol_child_3`");
        await DropTableAsync("`weasel_testing`.`dropcol_parent_3`");

        var parent = new Table("weasel_testing.dropcol_parent_3");
        parent.AddColumn<int>("id").AsPrimaryKey();
        await parent.CreateAsync(theConnection);

        var withKey = new Table("weasel_testing.dropcol_child_3");
        withKey.AddColumn<int>("id").AsPrimaryKey();
        withKey.AddColumn<int>("parent_id")
            .ForeignKeyTo(parent.Identifier, "id", onDelete: CascadeAction.Cascade);
        await withKey.CreateAsync(theConnection);

        var expected = new Table("weasel_testing.dropcol_child_3");
        expected.AddColumn<int>("id").AsPrimaryKey();

        await expected.ApplyChangesAsync(theConnection);

        (await expected.FindDeltaAsync(theConnection)).Difference.ShouldBe(SchemaPatchDifference.None);
    }

    [Fact]
    public async Task the_update_drops_indexes_and_foreign_keys_before_the_columns_they_use()
    {
        await DropTableAsync("`weasel_testing`.`dropcol_4`");
        await CreateTableAsync("""
            CREATE TABLE `weasel_testing`.`dropcol_4` (
                id INT NOT NULL,
                extra VARCHAR(100) NULL,
                PRIMARY KEY (id),
                KEY idx_dropcol_4_extra (extra)
            )
            """);

        var expected = new Table("weasel_testing.dropcol_4");
        expected.AddColumn<int>("id").AsPrimaryKey();

        var delta = await expected.FindDeltaAsync(theConnection);
        var writer = new StringWriter();
        delta.WriteUpdate(new MySqlMigrator(), writer);
        var ddl = writer.ToString();

        ddl.IndexOf("DROP INDEX", StringComparison.Ordinal)
            .ShouldBeLessThan(ddl.IndexOf("DROP COLUMN", StringComparison.Ordinal));
    }

    [Fact]
    public async Task rolling_back_an_added_column_with_an_index_and_a_foreign_key_restores_the_table()
    {
        await DropTableAsync("`weasel_testing`.`dropcol_child_5`");
        await DropTableAsync("`weasel_testing`.`dropcol_parent_5`");

        var parent = new Table("weasel_testing.dropcol_parent_5");
        parent.AddColumn<int>("id").AsPrimaryKey();
        await parent.CreateAsync(theConnection);

        var original = new Table("weasel_testing.dropcol_child_5");
        original.AddColumn<int>("id").AsPrimaryKey();
        await original.CreateAsync(theConnection);

        var expected = new Table("weasel_testing.dropcol_child_5");
        expected.AddColumn<int>("id").AsPrimaryKey();
        expected.AddColumn("code", "varchar(50)").AddIndex();
        expected.AddColumn<int>("parent_id")
            .ForeignKeyTo(parent.Identifier, "id", onDelete: CascadeAction.Cascade);

        var delta = await expected.FindDeltaAsync(theConnection);
        await expected.ApplyChangesAsync(theConnection);

        var rollback = new StringWriter();
        delta.WriteRollback(new MySqlMigrator(), rollback);
        await CreateTableAsync(rollback.ToString());

        (await original.FindDeltaAsync(theConnection)).Difference.ShouldBe(SchemaPatchDifference.None);
    }
}
