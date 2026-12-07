using JasperFx;
using Microsoft.Data.Sqlite;
using Shouldly;
using Weasel.Core;
using Weasel.Sqlite.Tables;
using Xunit;

namespace Weasel.Sqlite.Tests.Tables;

/// <summary>
///     weasel#928: adding a column whose default is not a constant to a table that already has rows.
/// </summary>
/// <remarks>
///     <para>
///         SQLite's <c>ALTER TABLE ... ADD COLUMN</c> refuses a default that is an expression in
///         parentheses or one of <c>CURRENT_TIME</c>, <c>CURRENT_DATE</c> and <c>CURRENT_TIMESTAMP</c>,
///         but only once the table holds a row ("Cannot add a column with non-constant default"). The
///         delta wrote exactly that <c>ALTER</c>, so the migration worked on every empty test table and
///         failed at startup on the first real one. Wolverine's 6.x to 7.0 upgrade tests found it on
///         the inbox and outbox <c>timestamp</c> columns (<c>DEFAULT (datetime('now'))</c>).
///     </para>
///     <para>
///         These go through the migrator under <see cref="AutoCreate.CreateOrUpdate" />, the mode an
///         application migrates under at startup.
///     </para>
/// </remarks>
public class adding_a_column_with_an_expression_default
{
    private readonly string _connectionString = $"Data Source={Path.GetTempFileName()};";

    private static CancellationToken ct => TestContext.Current.CancellationToken;

    private async Task<SqliteConnection> openAsync()
    {
        var conn = new SqliteConnection(_connectionString);
        await conn.OpenAsync(ct);
        await conn.ResetSchemaAsync("main", ct);
        return conn;
    }

    private static async Task applyAsync(SqliteConnection conn, params Table[] tables)
    {
        var migration = await SchemaMigration.DetermineAsync(conn, ct, tables);
        await new SqliteMigrator().ApplyAllAsync(conn, migration, AutoCreate.CreateOrUpdate, ct: ct);
    }

    private static async Task executeAsync(SqliteConnection conn, string sql)
    {
        await conn.CreateCommand(sql).ExecuteNonQueryAsync(ct);
    }

    private static async Task<object?> scalarAsync(SqliteConnection conn, string sql)
    {
        return await conn.CreateCommand(sql).ExecuteScalarAsync(ct);
    }

    private static async Task<List<object?>> columnAsync(SqliteConnection conn, string sql)
    {
        var values = new List<object?>();
        await using var reader = await conn.CreateCommand(sql).ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            values.Add(await reader.IsDBNullAsync(0, ct) ? null : reader.GetValue(0));
        }

        return values;
    }

    private static Table Messages(bool addOnly = false)
    {
        var table = new Table("dx_messages") { AddOnlyMigrations = addOnly };
        table.AddColumn<int>("id").AsPrimaryKey();
        table.AddColumn<string>("body");
        table.Indexes.Add(new IndexDefinition("idx_dx_messages_body") { Columns = ["body"] });
        return table;
    }

    /// <summary>
    ///     The shape Wolverine 7.0's SQLite inbox and outbox gained: a timestamp that defaults to now.
    /// </summary>
    private static Table MessagesWithTimestamp(bool addOnly = false)
    {
        var table = Messages(addOnly);
        table.AddColumn("timestamp", "TEXT").DefaultValueByExpression("(datetime('now'))");
        return table;
    }

    private static async Task insertTwoMessagesAsync(SqliteConnection conn)
    {
        await executeAsync(conn, "INSERT INTO dx_messages (id, body) VALUES (1, 'first')");
        await executeAsync(conn, "INSERT INTO dx_messages (id, body) VALUES (2, 'second')");
    }

    private static void shouldBeAboutNow(object? value)
    {
        var text = value.ShouldBeOfType<string>();
        var stamp = DateTime.SpecifyKind(DateTime.Parse(text), DateTimeKind.Utc);
        (DateTime.UtcNow - stamp).Duration().ShouldBeLessThan(TimeSpan.FromMinutes(5));
    }

    [Fact]
    public async Task a_datetime_now_column_can_be_added_to_a_table_with_rows()
    {
        await using var conn = await openAsync();
        await applyAsync(conn, Messages());
        await insertTwoMessagesAsync(conn);

        await applyAsync(conn, MessagesWithTimestamp());

        Convert.ToInt32(await scalarAsync(conn, "SELECT COUNT(*) FROM dx_messages")).ShouldBe(2);
        (await scalarAsync(conn, "SELECT body FROM dx_messages WHERE id = 2")).ShouldBe("second");

        // Every row already there was given the default when the column came in
        var stamps = await columnAsync(conn, "SELECT timestamp FROM dx_messages ORDER BY id");
        stamps.Count.ShouldBe(2);
        foreach (var stamp in stamps) shouldBeAboutNow(stamp);
    }

    [Fact]
    public async Task new_rows_get_the_default_after_the_column_is_added_to_a_table_with_rows()
    {
        await using var conn = await openAsync();
        await applyAsync(conn, Messages());
        await insertTwoMessagesAsync(conn);

        await applyAsync(conn, MessagesWithTimestamp());

        await executeAsync(conn, "INSERT INTO dx_messages (id, body) VALUES (3, 'third')");
        shouldBeAboutNow(await scalarAsync(conn, "SELECT timestamp FROM dx_messages WHERE id = 3"));

        // The column carries the default in the table's own definition, not just in the rows that
        // were copied
        var stored = (string)(await scalarAsync(conn,
            "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'dx_messages'"))!;
        stored.ShouldContain("datetime('now')");
    }

    [Fact]
    public async Task the_migration_converges_and_keeps_the_indexes()
    {
        await using var conn = await openAsync();
        await applyAsync(conn, Messages());
        await insertTwoMessagesAsync(conn);

        await applyAsync(conn, MessagesWithTimestamp());

        var delta = await MessagesWithTimestamp().FindDeltaAsync(conn, ct);
        delta.Difference.ShouldBe(SchemaPatchDifference.None);

        (await scalarAsync(conn,
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = 'idx_dx_messages_body'"))
            .ShouldBe(1L);
    }

    [Fact]
    public async Task a_datetime_now_column_can_be_added_to_an_empty_table()
    {
        await using var conn = await openAsync();
        await applyAsync(conn, Messages());

        await applyAsync(conn, MessagesWithTimestamp());

        Convert.ToInt32(await scalarAsync(conn, "SELECT COUNT(*) FROM dx_messages")).ShouldBe(0);

        await executeAsync(conn, "INSERT INTO dx_messages (id, body) VALUES (1, 'first')");
        shouldBeAboutNow(await scalarAsync(conn, "SELECT timestamp FROM dx_messages WHERE id = 1"));

        (await MessagesWithTimestamp().FindDeltaAsync(conn, ct)).Difference.ShouldBe(SchemaPatchDifference.None);
    }

    /// <summary>
    ///     Not just <c>datetime('now')</c>: any expression default, evaluated once per row, and one
    ///     that is NOT NULL. Each existing row gets its own value.
    /// </summary>
    [Fact]
    public async Task another_expression_default_can_be_added_to_a_table_with_rows()
    {
        await using var conn = await openAsync();
        await applyAsync(conn, Messages());
        await insertTwoMessagesAsync(conn);

        var withToken = Messages();
        withToken.AddColumn("token", "TEXT").NotNull().DefaultValueByExpression("(lower(hex(randomblob(16))))");

        await applyAsync(conn, withToken);

        var tokens = (await columnAsync(conn, "SELECT token FROM dx_messages ORDER BY id"))
            .Cast<string>().ToList();
        tokens.Count.ShouldBe(2);
        tokens.ShouldAllBe(x => x.Length == 32);
        tokens.Distinct().Count().ShouldBe(2, "the default is evaluated per row, not once for the table");

        await executeAsync(conn, "INSERT INTO dx_messages (id, body) VALUES (3, 'third')");
        var newToken = (string)(await scalarAsync(conn, "SELECT token FROM dx_messages WHERE id = 3"))!;
        newToken.Length.ShouldBe(32);
        tokens.ShouldNotContain(newToken);

        (await withToken.FindDeltaAsync(conn, ct)).Difference.ShouldBe(SchemaPatchDifference.None);
    }

    [Theory]
    [InlineData("CURRENT_TIMESTAMP")]
    [InlineData("current_date")]
    [InlineData("(CURRENT_TIME)")]
    [InlineData("(strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))")]
    public async Task a_non_constant_default_can_be_added_to_a_table_with_rows(string expression)
    {
        await using var conn = await openAsync();
        await applyAsync(conn, Messages());
        await insertTwoMessagesAsync(conn);

        var table = Messages();
        table.AddColumn("added", "TEXT").DefaultValueByExpression(expression);

        await applyAsync(conn, table);

        var values = await columnAsync(conn, "SELECT added FROM dx_messages ORDER BY id");
        values.ShouldAllBe(x => x != null);

        await executeAsync(conn, "INSERT INTO dx_messages (id, body) VALUES (3, 'third')");
        (await scalarAsync(conn, "SELECT added FROM dx_messages WHERE id = 3")).ShouldNotBeNull();
    }

    /// <summary>
    ///     Wolverine's message tables are add-only, and the rebuild keeps what they hold that the
    ///     model does not declare (weasel#639).
    /// </summary>
    [Fact]
    public async Task an_add_only_table_keeps_its_undeclared_column_and_rows()
    {
        await using var conn = await openAsync();
        await applyAsync(conn, Messages(addOnly: true));
        await executeAsync(conn, "ALTER TABLE dx_messages ADD COLUMN legacy TEXT");
        await executeAsync(conn, "INSERT INTO dx_messages (id, body, legacy) VALUES (1, 'first', 'kept')");

        await applyAsync(conn, MessagesWithTimestamp(addOnly: true));

        (await scalarAsync(conn, "SELECT legacy FROM dx_messages WHERE id = 1")).ShouldBe("kept");
        shouldBeAboutNow(await scalarAsync(conn, "SELECT timestamp FROM dx_messages WHERE id = 1"));
    }

    /// <summary>
    ///     A constant default is something <c>ALTER TABLE ADD COLUMN</c> handles itself, so it stays an
    ///     incremental change rather than a rebuild.
    /// </summary>
    [Theory]
    [InlineData("0")]
    [InlineData("-1")]
    [InlineData("+2.5")]
    [InlineData("1e3")]
    [InlineData("0x1F")]
    [InlineData("'pending'")]
    [InlineData("'it''s'")]
    [InlineData("('(not an expression)')")]
    [InlineData("(42)")]
    [InlineData("NULL")]
    [InlineData("TRUE")]
    [InlineData("X'00FF'")]
    public async Task a_constant_default_is_still_an_alter(string expression)
    {
        await using var conn = await openAsync();
        await applyAsync(conn, Messages());
        await insertTwoMessagesAsync(conn);

        var table = Messages();
        table.AddColumn("added", "TEXT").DefaultValueByExpression(expression);

        var delta = await table.FindDeltaAsync(conn, ct);
        delta.Difference.ShouldBe(SchemaPatchDifference.Update);
        delta.RequiresTableRecreation.ShouldBeFalse();

        await applyAsync(conn, table);
        (await table.FindDeltaAsync(conn, ct)).Difference.ShouldBe(SchemaPatchDifference.None);
    }

    [Fact]
    public async Task a_non_constant_default_is_reported_as_a_rebuild()
    {
        await using var conn = await openAsync();
        await applyAsync(conn, Messages());

        var delta = await MessagesWithTimestamp().FindDeltaAsync(conn, ct);

        delta.RequiresTableRecreation.ShouldBeTrue();
        delta.CanRebuildInPlace.ShouldBeTrue();
        delta.InvalidReason.ShouldNotBeNull().ShouldContain("timestamp");

        var writer = new StringWriter();
        delta.WriteUpdate(new SqliteMigrator(), writer);
        writer.ToString().ShouldNotContain("ADD COLUMN");
    }
}
