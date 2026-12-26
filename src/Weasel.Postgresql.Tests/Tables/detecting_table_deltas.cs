using Shouldly;
using JasperFx.Core.Reflection;
using Weasel.Core;
using Weasel.Postgresql.Tables;
using Weasel.Postgresql.Tests.Tables.Indexes;
using Xunit;

namespace Weasel.Postgresql.Tests.Tables;

[Collection("deltas")]
public class detecting_table_deltas(): IndexDeltasDetectionContext("deltas", connectionString: ConnectionSource.ConcurrentIndexConnectionString)
{
    [Fact]
    public async Task detect_all_new_table()
    {
        var table = await theTable.FetchExistingAsync(theConnection);
        table.ShouldBeNull();

        var delta = await theTable.FindDeltaAsync(theConnection);
        delta.Difference.ShouldBe(SchemaPatchDifference.Create);
    }

    [Fact]
    public async Task no_delta()
    {
        await CreateSchemaObjectInDatabase(theTable);

        var delta = await theTable.FindDeltaAsync(theConnection);

        delta.HasChanges().ShouldBeFalse();

        await AssertNoDeltasAfterPatching();
    }

    [Fact]
    public async Task missing_column()
    {
        await CreateSchemaObjectInDatabase(theTable);

        theTable.AddColumn<DateTimeOffset>("birth_day");
        var delta = await theTable.FindDeltaAsync(theConnection);
        delta.HasChanges().ShouldBeTrue();

        delta.Columns.Missing.Single().Name.ShouldBe("birth_day");

        delta.Columns.Extras.Any().ShouldBeFalse();
        delta.Columns.Different.Any().ShouldBeFalse();

        delta.Difference.ShouldBe(SchemaPatchDifference.Update);

        await AssertNoDeltasAfterPatching();
    }

    [Fact]
    public async Task using_reserved_keywords_for_columns()
    {
        await CreateSchemaObjectInDatabase(theTable);

        theTable.AddColumn<string>("trim").AddIndex();
        theTable.AddColumn<string>("lower");
        theTable.AddColumn<string>("upper");

        await AssertNoDeltasAfterPatching();
    }

    [Theory]
    [MemberData(nameof(PostgresReservedKeywords))]
    public async Task verify_all_postgres_reserved_keywords_work_as_column_names(string keyword)
    {
        var tableName = $"deltas.keyword_{keyword.ToLowerInvariant()}";
        var table = new Table(tableName);
        table.AddColumn<int>("id").AsPrimaryKey();

        await CreateSchemaObjectInDatabase(table);

        table.AddColumn<string>(keyword.ToLowerInvariant());

        await AssertNoDeltasAfterPatching(table);
    }

    public static TheoryData<string> PostgresReservedKeywords()
    {
        var data = new TheoryData<string>();

        var keywords = new[]
        {
            "ALL", "ANALYSE", "ANALYZE", "AND", "ANY", "ARRAY", "AS", "ASC", "ASYMMETRIC", "BOTH",
            "CASE", "CAST", "CHECK", "COLLATE", "COLUMN", "CONSTRAINT", "CREATE", "CURRENT_CATALOG",
            "CURRENT_DATE", "CURRENT_ROLE", "CURRENT_TIME", "CURRENT_TIMESTAMP", "CURRENT_USER",
            "DEFAULT", "DEFERRABLE", "DESC", "DISTINCT", "DO", "ELSE", "END", "EXCEPT", "FALSE",
            "FETCH", "FOR", "FOREIGN", "FROM", "GRANT", "GROUP", "HAVING", "IN", "INITIALLY",
            "INTERSECT", "INTO", "LATERAL", "LEADING", "LIMIT", "LOCALTIME", "LOCALTIMESTAMP",
            "NOT", "NULL", "OFFSET", "ON", "ONLY", "OR", "ORDER", "PLACING", "PRIMARY",
            "REFERENCES", "RETURNING", "SELECT", "SESSION_USER", "SOME", "SYMMETRIC", "SYSTEM_USER",
            "TABLE", "THEN", "TO", "TRAILING", "TRUE", "UNION", "UNIQUE", "USER", "USING",
            "VARIADIC", "WHEN", "WHERE", "WINDOW", "WITH"
        };

        foreach (var keyword in keywords)
        {
            data.Add(keyword);
        }

        return data;
    }

    [Fact]
    public async Task extra_column()
    {
        theTable.AddColumn<DateTime>("birth_day");
        await CreateSchemaObjectInDatabase(theTable);

        theTable.RemoveColumn("birth_day");

        var delta = await theTable.FindDeltaAsync(theConnection);
        delta.HasChanges().ShouldBeTrue();

        delta.Columns.Extras.Single().Name.ShouldBe("birth_day");

        delta.Columns.Missing.Any().ShouldBeFalse();
        delta.Columns.Different.Any().ShouldBeFalse();

        delta.Difference.ShouldBe(SchemaPatchDifference.Update);

        await AssertNoDeltasAfterPatching();
    }

    [Fact]
    public async Task when_a_table_drops_column_that_was_part_of_the_primary_key()
    {
        theTable.AddColumn<string>("tenant_id").AsPrimaryKey();
        await CreateSchemaObjectInDatabase(theTable);

        theTable.RemoveColumn("tenant_id");

        var delta = await theTable.FindDeltaAsync(theConnection);
        delta.HasChanges().ShouldBeTrue();

        await AssertNoDeltasAfterPatching();
    }

    [PgVersionTargetedFact(MinimumVersion = "15.0")]
    public Task detect_new_index_with_distinct_nulls() =>
        detect_new_index(true);

    [Fact]
    public Task detect_new_index_without_distinct_nulls() =>
        detect_new_index(false);

    [Fact]
    public Task detect_new_index_with_concurrent_creation() =>
        detect_new_index(false, true);

    private async Task detect_new_index(bool withDistinctNulls, bool isConcurrent = false)
    {
        await CreateSchemaObjectInDatabase(theTable);

        theTable.ModifyColumn("user_name").AddIndex(i =>
        {
            i.IsUnique = true;
            i.NullsNotDistinct = withDistinctNulls;
            i.IsConcurrent = isConcurrent;
        });

        var delta = await theTable.FindDeltaAsync(theConnection);
        delta.HasChanges().ShouldBeTrue();

        delta.Indexes.Missing.Single()
            .Name.ShouldBe("idx_people_user_name");

        delta.Difference.ShouldBe(SchemaPatchDifference.Update);

        await AssertNoDeltasAfterPatching();
    }

    [PgVersionTargetedFact(MinimumVersion = "15.0")]
    public Task detect_matched_index_with_distinct_nulls() =>
        detect_matched_index(true);

    [Fact]
    public Task detect_matched_index_without_distinct_nulls() =>
        detect_matched_index(false);

    [Fact]
    public Task detect_matched_index_with_concurrent_creation() =>
        detect_matched_index(false, true);

    private async Task detect_matched_index(bool withDistinctNulls, bool isConcurrent = false)
    {
        theTable.ModifyColumn("user_name").AddIndex(i =>
        {
            i.IsUnique = true;
            i.NullsNotDistinct = withDistinctNulls;
            i.IsConcurrent = isConcurrent;
        });

        await CreateSchemaObjectInDatabase(theTable);

        var delta = await theTable.FindDeltaAsync(theConnection);
        delta.HasChanges().ShouldBeFalse();

        delta.Indexes.Matched.Single()
            .Name.ShouldBe("idx_people_user_name");

        delta.Difference.ShouldBe(SchemaPatchDifference.None);
    }

    [PgVersionTargetedFact(MinimumVersion = "15.0")]
    public Task detect_different_index_with_distinct_nulls() =>
        detect_different_index(true);

    [Fact]
    public Task detect_different_index_without_distinct_nulls() =>
        detect_different_index(false);

    [Fact]
    public Task detect_different_index_with_concurrent_creation() =>
        detect_different_index(false, true);

    private async Task detect_different_index(bool withDistinctNulls, bool isConcurrent = false)
    {
        theTable.ModifyColumn("user_name").AddIndex(i =>
        {
            i.IsUnique = true;
            i.NullsNotDistinct = withDistinctNulls;
            i.IsConcurrent = isConcurrent;
        });

        await CreateSchemaObjectInDatabase(theTable);

        var indexDefinition = theTable.Indexes.Single().As<IndexDefinition>();
        indexDefinition
            .Method = IndexMethod.hash;
        indexDefinition.IsUnique = false;

        var delta = await theTable.FindDeltaAsync(theConnection);
        delta.HasChanges().ShouldBeTrue();

        delta.Indexes.Different.Single()
            .Expected
            .Name.ShouldBe("idx_people_user_name");

        delta.Difference.ShouldBe(SchemaPatchDifference.Update);

        await AssertNoDeltasAfterPatching();
    }


    [PgVersionTargetedFact(MinimumVersion = "15.0")]
    public Task detect_extra_index_with_distinct_nulls() =>
        detect_extra_index(true);

    [Fact]
    public Task detect_extra_index_without_distinct_nulls() =>
        detect_extra_index(false);

    [Fact]
    public Task detect_extra_index_with_concurrent_creation() =>
        detect_extra_index(false, true);

    private async Task detect_extra_index(bool withDistinctNulls, bool isConcurrent = false)
    {
        theTable.ModifyColumn("user_name").AddIndex(i =>
        {
            i.IsUnique = true;
            i.NullsNotDistinct = withDistinctNulls;
            i.IsConcurrent = isConcurrent;
        });
        await CreateSchemaObjectInDatabase(theTable);

        theTable.Indexes.Clear();

        var delta = await theTable.FindDeltaAsync(theConnection);
        delta.HasChanges().ShouldBeTrue();

        delta.Indexes.Extras.Single().Name
            .ShouldBe("idx_people_user_name");

        delta.Difference.ShouldBe(SchemaPatchDifference.Update);

        await AssertNoDeltasAfterPatching();
    }

    [Fact]
    public async Task ignore_new_index_that_is_ignored()
    {
        var existing = new detecting_table_deltas().theTable;
        existing.ModifyColumn("user_name").AddIndex(idx => idx.Name = "ignore_me");

        await CreateSchemaObjectInDatabase(existing);

        theTable.IgnoreIndex("ignore_me");

        var delta = await theTable.FindDeltaAsync(theConnection);
        delta.HasChanges().ShouldBeFalse();

        delta.Difference.ShouldBe(SchemaPatchDifference.None);

        await AssertNoDeltasAfterPatching();
    }

    [PgVersionTargetedTheory(MaximumVersion = "13.0")]
    [MemberData(nameof(ConcurrentIndexTestData))]
    public Task matching_index_ddl_concurrent(string description, Action<Table> configure) =>
        matching_index_ddl(description, configure);

    [PgVersionTargetedTheory(MinimumVersion = "15.0")]
    [MemberData(nameof(UniqueIndexWithNullsNotDistinctTestData))]
    public Task matching_index_ddl_unique_with_null_not_distinct(string description, Action<Table> configure) =>
        matching_index_ddl(description, configure);

    [Theory]
    [MemberData(nameof(IndexTestData))]
    public Task matching_index_ddl_not_concurrent(string description, Action<Table> configure) =>
        matching_index_ddl(description, configure);

    private async Task matching_index_ddl(string description, Action<Table> configure)
    {
        configure(theTable);
        await CreateSchemaObjectInDatabase(theTable);

        var existing = await theTable.FetchExistingAsync(theConnection);

        // The index DDL should match what the database thinks it is in order to match

        var expected = existing!.Indexes.Single();
        var actual = theTable.Indexes.Single();

        expected.AssertMatches(actual, theTable);

        // And no deltas
        var delta = await theTable.FindDeltaAsync(theConnection);
        delta.Indexes.Matched.Count.ShouldBe(1);
    }

    // PostgreSQL prints its own name for each of these types back
    [Theory]
    [InlineData("(data ->> 'number')::int > 10")]
    [InlineData("(data ->> 'number')::INT > 10")]
    [InlineData("(data ->> 'number')::int4 > 10")]
    [InlineData("(data ->> 'number')::int8 > 10")]
    [InlineData("(data ->> 'number')::int2 > 10")]
    [InlineData("(data ->> 'flag')::bool")]
    [InlineData("(data ->> 'flag')::bool = true")]
    [InlineData("(data ->> 'number')::float8 is not null")]
    [InlineData("(data ->> 'number')::float4 is not null")]
    [InlineData("(data ->> 'number')::decimal is not null")]
    [InlineData("(data ->> 'number')::decimal(10) is not null")]
    [InlineData("(data ->> 'number')::decimal(10,2) is not null")]
    [InlineData("greatest((data ->> 'number')::decimal(10), 1.5::decimal(10)) is not null")]
    [InlineData("(data ->> 'number') :: int > 10")]
    [InlineData("(data ->> 'name')::varchar (20) is not null")]
    [InlineData("(data ->> 'name')::varchar is not null")]
    [InlineData("(data ->> 'name')::varchar(20) is not null")]
    [InlineData("created_datetime_offset > 'infinity'::timestamptz")]
    [InlineData("created_datetime_offset::timestamptz(3) is not null")]
    [InlineData("'12:00:00+00'::timetz is not null")]
    [InlineData("'12:00:00+00'::timetz(3) is not null")]
    [InlineData("array_int = '{1,2}'::int[]")]
    [InlineData("'{a}'::varchar(20)[] is not null")]
    public async Task no_delta_for_a_predicate_with_a_type_alias(string predicate)
    {
        theTable.ModifyColumn("user_name").AddIndex(i => i.Predicate = predicate);

        await AssertNoDeltasAfterPatching();
    }

    [Theory]
    [InlineData("CAST(data ->> 'number' as int)")]
    [InlineData("CAST(data ->> 'number' as decimal(10,2))")]
    public async Task no_delta_for_an_index_column_cast_to_a_type_alias(string column)
    {
        theTable.ModifyColumn("data").AddIndex(i => i.Columns = [column]);

        await AssertNoDeltasAfterPatching();
    }

    // marten#6480: an index read back from the database writes the same DDL as the configured one it was made
    // from. Marten's computed indexes are CAST(... as ...) elements, and Marten asserts this DDL exactly.
    [Fact]
    public async Task a_cast_index_read_back_from_the_database_writes_the_configured_ddl()
    {
        theTable.Indexes.Add(new IndexDefinition("idx_people_data_color")
        {
            Columns = ["user_name", "CAST(data ->> 'Color' as integer)"]
        });
        theTable.Indexes.Add(new IndexDefinition("idx_people_data_user_flag")
        {
            Columns = ["CAST(data ->> 'UserId' as uuid)", "CAST(data ->> 'Flag' as boolean)"]
        });

        await CreateSchemaObjectInDatabase(theTable);

        var existing = await theTable.FetchExistingAsync(theConnection);

        foreach (var configured in theTable.Indexes)
        {
            existing!.IndexFor(configured.Name)!.ToDDL(theTable).ShouldBe(configured.ToDDL(theTable));
        }

        var delta = await theTable.FindDeltaAsync(theConnection);
        delta.HasChanges().ShouldBeFalse();
    }

    // marten#6480: an index created from the DDL Weasel 10.5.2 and 10.5.3 wrote, with an extra pair of parentheses
    // around the CAST, matches the configured index, so nothing is re-created
    [Fact]
    public async Task a_cast_index_created_with_extra_parentheses_matches_the_configured_index()
    {
        theTable.Indexes.Add(new IndexDefinition("idx_people_data_color")
        {
            Columns = ["user_name", "CAST(data ->> 'Color' as integer)"]
        });

        await CreateSchemaObjectInDatabase(theTable);

        await theConnection.CreateCommand(
                "DROP INDEX deltas.idx_people_data_color; CREATE INDEX idx_people_data_color ON deltas.people USING btree (user_name, ((CAST(data ->> 'Color' as integer))));")
            .ExecuteNonQueryAsync();

        var delta = await theTable.FindDeltaAsync(theConnection);
        delta.HasChanges().ShouldBeFalse();
    }

    [Fact]
    public async Task changing_the_type_of_a_cast_in_a_predicate_is_an_update()
    {
        IndexDefinition index = null!;
        theTable.ModifyColumn("user_name").AddIndex(i =>
        {
            i.Predicate = "(data ->> 'number')::int > 10";
            index = i;
        });
        await AssertNoDeltasAfterPatching();

        index.Predicate = "(data ->> 'number')::bigint > 10";

        await AssertIndexUpdate(index.Name);
        await AssertNoDeltasAfterPatching();
    }

    public static IEnumerable<object[]> IndexTestData()
    {
        foreach (var (description, action) in IndexConfigs())
        {
            yield return new object[] { description, action };
        }
    }

    public static IEnumerable<object[]> ConcurrentIndexTestData()
    {
        foreach (var (description, action) in ConcurrentIndexConfigs())
        {
            yield return new object[] { description, action };
        }
    }

    public static IEnumerable<object[]> UniqueIndexWithNullsNotDistinctTestData()
    {
        foreach (var (description, action) in IndexConfigs())
        {
            yield return new object[] { description, action };
        }
    }

    private static IEnumerable<(string, Action<Table>)> UniqueIndexConfigsWithNullsNotDistinct()
    {
        yield return ("Simple jsonb property + unique + nulls not distinct", t => t.ModifyColumn("data").AddIndex(i =>
        {
            i.Columns = new[] { "(data ->> 'Name')" };
            i.IsUnique = true;
            i.NullsNotDistinct = true;
        }));

        yield return ("Jsonb property with function + unique + nulls not distinct", t => t.ModifyColumn("data")
            .AddIndex(i =>
            {
                i.Columns = new[] { "lower(data ->> 'Name')" };
                i.IsUnique = true;
                i.NullsNotDistinct = true;
            }));
        yield return ("Jsonb property with function as expression + nulls not distinct", t => t.ModifyColumn("data")
            .AddIndex(i =>
            {
                i.Mask = "lower(?)";
                i.Columns = new[] { "(data ->> 'Name')" };
                i.IsUnique = true;
                i.NullsNotDistinct = true;
            }));

        yield return ("Jsonb property with cast + unique + nulls not distinct", t => t.ModifyColumn("data")
            .AddIndex(i =>
            {
                i.Columns = new[] { "CAST(data ->> 'SomeGuid' as uuid)" };
                i.IsUnique = true;
                i.NullsNotDistinct = true;
            }));

        yield return ("Jsonb property with multiple casts + unique + nulls not distinct", t => t.ModifyColumn("data")
            .AddIndex(i =>
            {
                i.Columns = new[] { "CAST(data ->> 'SomeGuid' as uuid)", "CAST(data ->> 'OtherGuid' as uuid)" };
                i.IsUnique = true;
                i.NullsNotDistinct = true;
            }));
    }

    private static IEnumerable<(string, Action<Table>)> IndexConfigs()
    {
        yield return ("Simple btree", t => t.ModifyColumn("user_name").AddIndex());
        yield return ("Simple btree with non-zero fill factor",
            t => t.ModifyColumn("user_name").AddIndex(i => i.FillFactor = 50));
        yield return ("Simple btree with expression",
            t => t.ModifyColumn("user_name").AddIndex(i => i.Mask = "(lower(?))"));
        yield return ("Simple btree with expression and predicate", t => t.ModifyColumn("user_name").AddIndex(i =>
        {
            i.Mask = "(lower(?))";
            i.Columns = new[] { "user_name" };
            i.Predicate = "id > 5";
        }));

        yield return ("Simple btree with expression and predicate", t => t.ModifyColumn("user_name").AddIndex(i =>
        {
            i.Mask = "(lower(?))";
            i.Columns = new[] { "user_name" };
            i.Predicate = "user_name is not null";
        }));

        yield return ("Simple btree + desc",
            t => t.ModifyColumn("user_name").AddIndex(i => i.SortOrder = SortOrder.Desc));
        yield return ("btree + unique", t => t.ModifyColumn("user_name").AddIndex(i => i.IsUnique = true));

        yield return ("Simple brin", t => t.ModifyColumn("user_name").AddIndex(i => i.Method = IndexMethod.brin));
        yield return ("Simple gin", t => t.ModifyColumn("data").AddIndex(i => i.Method = IndexMethod.gin));
        yield return ("Simple gist",
            t => t.AddColumn("data2", "tsvector").AddIndex(i => i.Method = IndexMethod.gist));
        yield return ("Simple hash", t => t.ModifyColumn("user_name").AddIndex(i => i.Method = IndexMethod.hash));


        yield return ("Simple jsonb property",
            t => t.ModifyColumn("data").AddIndex(i => i.Columns = new[] { "(data ->> 'Name')" }));
        yield return ("Simple jsonb property + unique", t => t.ModifyColumn("data").AddIndex(i =>
        {
            i.Columns = new[] { "(data ->> 'Name')" };
            i.IsUnique = true;
        }));

        yield return ("Jsonb property with function",
            t => t.ModifyColumn("data").AddIndex(i => i.Columns = new[] { "lower(data ->> 'Name')" }));
        yield return ("Jsonb property with function + unique", t => t.ModifyColumn("data").AddIndex(i =>
        {
            i.Columns = new[] { "lower(data ->> 'Name')" };
            i.IsUnique = true;
        }));
        yield return ("Jsonb property with function as expression", t => t.ModifyColumn("data").AddIndex(i =>
        {
            i.Mask = "lower(?)";
            i.Columns = new[] { "(data ->> 'Name')" };
            i.IsUnique = true;
        }));

        yield return ("Jsonb property with cast",
            t => t.ModifyColumn("data").AddIndex(i => i.Columns = new[] { "CAST(data ->> 'SomeGuid' as uuid)" }));
        yield return ("Jsonb property with cast + unique", t => t.ModifyColumn("data").AddIndex(i =>
        {
            i.Columns = new[] { "CAST(data ->> 'SomeGuid' as uuid)" };
            i.IsUnique = true;
        }));

        yield return ("Jsonb property with multiple casts + unique", t => t.ModifyColumn("data").AddIndex(i =>
        {
            i.Columns = new[] { "CAST(data ->> 'SomeGuid' as uuid)", "CAST(data ->> 'OtherGuid' as uuid)" };
            i.IsUnique = true;
        }));

        yield return ("Jsonb property with fulll text search on multiple columns", t => t.ModifyColumn("data")
            .AddIndex(i =>
            {
                i.Columns = new[] { "to_tsvector('english',((data ->> 'FirstName') || ' ' || (data ->> 'LastName')))" };
                i.Method = IndexMethod.gin;
            }));
    }

    private static IEnumerable<(string, Action<Table>)> ConcurrentIndexConfigs()
    {
        yield return ("btree + concurrent", t => t.ModifyColumn("user_name").AddIndex(i =>
        {
            i.IsConcurrent = true;
        }));

        yield return ("btree + concurrent + unique", t => t.ModifyColumn("user_name").AddIndex(i =>
        {
            i.IsUnique = true;
            i.IsConcurrent = true;
        }));
    }

    [Fact]
    public async Task detect_all_new_foreign_key()
    {
        var states = new Table("deltas.states");
        states.AddColumn<int>("id").AsPrimaryKey();

        await CreateSchemaObjectInDatabase(states);

        var table = new Table("deltas.people");
        table.AddColumn<int>("id").AsPrimaryKey();
        table.AddColumn<string>("first_name");
        table.AddColumn<string>("last_name");

        await CreateSchemaObjectInDatabase(table);

        table.AddColumn<int>("state_id").ForeignKeyTo(states, "id");

        var delta = await table.FindDeltaAsync(theConnection);

        delta.HasChanges().ShouldBeTrue();

        delta.ForeignKeys.Missing.Single()
            .ShouldBeSameAs(table.ForeignKeys.Single());

        delta.Difference.ShouldBe(SchemaPatchDifference.Update);

        await AssertNoDeltasAfterPatching(table);
    }

    [Fact]
    public async Task detect_extra_foreign_key()
    {
        var states = new Table("deltas.states");
        states.AddColumn<int>("id").AsPrimaryKey();

        await CreateSchemaObjectInDatabase(states);


        var table = new Table("deltas.people");
        table.AddColumn<int>("id").AsPrimaryKey();
        table.AddColumn<string>("first_name");
        table.AddColumn<string>("last_name");

        table.AddColumn<int>("state_id").ForeignKeyTo(states, "id");

        await CreateSchemaObjectInDatabase(table);

        table.ForeignKeys.Clear();

        var delta = await table.FindDeltaAsync(theConnection);

        delta.HasChanges().ShouldBeTrue();

        delta.ForeignKeys.Extras.Single().Name
            .ShouldBe("fkey_people_state_id");

        delta.Difference.ShouldBe(SchemaPatchDifference.Update);

        await AssertNoDeltasAfterPatching(table);
    }

    [Fact]
    public async Task match_foreign_key()
    {
        var states = new Table("deltas.states");
        states.AddColumn<int>("id").AsPrimaryKey();

        await CreateSchemaObjectInDatabase(states);

        var table = new Table("deltas.people");
        table.AddColumn<int>("id").AsPrimaryKey();
        table.AddColumn<string>("first_name");
        table.AddColumn<string>("last_name");

        table.AddColumn<int>("state_id").ForeignKeyTo(states, "id");


        await CreateSchemaObjectInDatabase(table);


        var delta = await table.FindDeltaAsync(theConnection);

        delta.HasChanges().ShouldBeFalse();

        delta.ForeignKeys.Matched.Single().Name
            .ShouldBe("fkey_people_state_id");

        delta.Difference.ShouldBe(SchemaPatchDifference.None);

        await AssertNoDeltasAfterPatching(table);
    }

    [Fact]
    public async Task match_foreign_key_with_inherited_foreign_key_class()
    {
        var table = new Table("deltas.foreign_key_test");
        table.AddColumn<int>("id").AsPrimaryKey();
        table.AddColumn<string>("name");
        table.AddColumn<int?>("parent_id");

        // Marten uses custom class for foreign keys which is inherited from ForeignKey
        table.ForeignKeys.Add(new ForeignKeyTest("foreign_key_test_parent_id_fkey")
        {
            LinkedTable = table.Identifier, ColumnNames = new[] { "parent_id" }, LinkedNames = new[] { "id" }
        });

        await CreateSchemaObjectInDatabase(table);

        var delta = await table.FindDeltaAsync(theConnection);
        delta.HasChanges().ShouldBeFalse();
        delta.ForeignKeys.Matched.Single().Name.ShouldBe("foreign_key_test_parent_id_fkey");
        delta.Difference.ShouldBe(SchemaPatchDifference.None);
        await AssertNoDeltasAfterPatching(table);
    }

    private class ForeignKeyTest: ForeignKey
    {
        public ForeignKeyTest(string name): base(name)
        {
        }
    }

    [Fact]
    public async Task different_foreign_key()
    {
        var states = new Table("deltas.states");
        states.AddColumn<int>("id").AsPrimaryKey();

        await CreateSchemaObjectInDatabase(states);


        var table = new Table("deltas.people");
        table.AddColumn<int>("id").AsPrimaryKey();
        table.AddColumn<string>("first_name");
        table.AddColumn<string>("last_name");

        table.AddColumn<int>("state_id").ForeignKeyTo(states, "id");

        await CreateSchemaObjectInDatabase(table);

        table.ForeignKeys.Single().OnDelete = CascadeAction.Cascade;

        var delta = await table.FindDeltaAsync(theConnection);

        delta.HasChanges().ShouldBeTrue();

        delta.ForeignKeys.Different.Single().Actual.Name
            .ShouldBe("fkey_people_state_id");

        delta.Difference.ShouldBe(SchemaPatchDifference.Update);

        await AssertNoDeltasAfterPatching(table);
    }

    [Fact]
    public async Task detect_primary_key_change()
    {
        await CreateSchemaObjectInDatabase(theTable);

        theTable.AddColumn<string>("tenant_id").AsPrimaryKey().DefaultValueByString("foo");
        var delta = await theTable.FindDeltaAsync(theConnection);

        delta.PrimaryKeyDifference.ShouldBe(SchemaPatchDifference.Update);
        delta.HasChanges().ShouldBeTrue();

        await AssertNoDeltasAfterPatching(theTable);
    }

    [Fact]
    public async Task detect_new_primary_key_change()
    {
        await CreateSchemaObjectInDatabase(theTable);

        var table = new Table("deltas.states");
        table.AddColumn<string>("abbreviation");

        await CreateSchemaObjectInDatabase(table);

        table.ModifyColumn("abbreviation").AsPrimaryKey();

        var delta = await table.FindDeltaAsync(theConnection);

        // The table had no primary key, so one is created (weasel#707: it used to report the default
        // name for a table without one, and so an Update)
        delta.PrimaryKeyDifference.ShouldBe(SchemaPatchDifference.Create);
        delta.HasChanges().ShouldBeTrue();

        await AssertNoDeltasAfterPatching(theTable);
        await AssertNoDeltasAfterPatching(table);
    }

    /// <summary>
    ///     weasel#707. Removing a table's primary key dropped it and then wrote
    ///     <c>add CONSTRAINT ... PRIMARY KEY ()</c> for the key the table no longer declares.
    /// </summary>
    [Fact]
    public async Task removing_the_primary_key()
    {
        var table = new Table("deltas.states");
        table.AddColumn<string>("abbreviation").AsPrimaryKey();
        await CreateSchemaObjectInDatabase(table);

        var without = new Table("deltas.states");
        without.AddColumn<string>("abbreviation").NotNull();

        var delta = await without.FindDeltaAsync(theConnection);
        delta.PrimaryKeyDifference.ShouldBe(SchemaPatchDifference.Update);

        await AssertNoDeltasAfterPatching(without);
    }

    [Fact]
    public async Task detect_new_primary_key_constraint_name_change()
    {
        await CreateSchemaObjectInDatabase(theTable);

        theTable.PrimaryKeyName = "pk_newchange";

        var delta = await theTable.FindDeltaAsync(theConnection);

        delta.PrimaryKeyDifference.ShouldBe(SchemaPatchDifference.Update);

        delta.HasChanges().ShouldBeTrue();

        await AssertNoDeltasAfterPatching(theTable);
    }

    [Fact]
    public async Task detect_primary_key_constraint_name_change_with_key_beyond_namedatalen_limit()
    {
        theTable.PrimaryKeyName =
            "pk_this_primary_key_exceeds_the_postgres_default_namedatalen_limit_of_sixtythree_chars";
        await CreateSchemaObjectInDatabase(theTable);

        var delta = await theTable.FindDeltaAsync(theConnection);
        delta.HasChanges().ShouldBeFalse();
    }

    [Fact]
    public async Task detect_new_primary_key_constraint_name_change_when_also_used_as_foreign_key()
    {
        var dudeTable = new Table("deltas.dudes");
        dudeTable.AddColumn<int>("id").AsPrimaryKey();
        dudeTable.AddColumn<string>("first_name");

        await CreateSchemaObjectInDatabase(dudeTable);

        var carTable = new Table("deltas.cars");
        carTable.AddColumn<int>("id").AsPrimaryKey();
        carTable.AddColumn<int>("dude_id").ForeignKeyTo(dudeTable, "id");

        await CreateSchemaObjectInDatabase(carTable);

        dudeTable.PrimaryKeyName = "pk_newchange";

        var delta = await dudeTable.FindDeltaAsync(theConnection);

        delta.PrimaryKeyDifference.ShouldBe(SchemaPatchDifference.Update);

        delta.HasChanges().ShouldBeTrue();

        await AssertNoDeltasAfterPatching(dudeTable);
    }

    [Fact]
    public async Task equivalency_with_the_postgres_synonym_issue()
    {
        var table2 = new Table("deltas.people");
        table2.AddColumn<int>("id").AsPrimaryKey();
        table2.AddColumn("first_name", "character varying");
        table2.AddColumn("last_name", "character varying");
        table2.AddColumn("user_name", "character varying");
        table2.AddColumn("created_datetime", "timestamp without time zone");
        table2.AddColumn("created_datetime_offset", "timestamp with time zone");
        table2.AddColumn("data", "jsonb");
        table2.AddColumn("array_uuid", "uuid[]");
        table2.AddColumn("array_short", "smallint[]");
        table2.AddColumn("array_int", "integer[]");
        table2.AddColumn("array_long", "bigint[]");
        table2.AddColumn("array_float", "real[]");
        table2.AddColumn("array_double", "double precision[]");
        table2.AddColumn("array_string", "varchar[]");

        await CreateSchemaObjectInDatabase(theTable);

        var delta = await table2.FindDeltaAsync(theConnection);
        delta.Difference.ShouldBe(SchemaPatchDifference.None);
    }

    [Fact]
    public async Task no_delta_with_guid_array_column()
    {
        var table = new Table("deltas.guid_array_test");
        table.AddColumn<int>("id").AsPrimaryKey();
        table.AddColumn<Guid[]>("guids");

        await CreateSchemaObjectInDatabase(table);

        var delta = await table.FindDeltaAsync(theConnection);
        delta.HasChanges().ShouldBeFalse();

        await AssertNoDeltasAfterPatching(table);
    }

    [Fact]
    public async Task no_delta_with_int_array_column()
    {
        var table = new Table("deltas.int_array_test");
        table.AddColumn<int>("id").AsPrimaryKey();
        table.AddColumn<int[]>("numbers");

        await CreateSchemaObjectInDatabase(table);

        var delta = await table.FindDeltaAsync(theConnection);
        delta.HasChanges().ShouldBeFalse();

        await AssertNoDeltasAfterPatching(table);
    }

    [Fact]
    public async Task no_delta_with_multiple_array_columns_using_generic_addcolumn()
    {
        var table = new Table("deltas.multi_array_test");
        table.AddColumn<int>("id").AsPrimaryKey();
        table.AddColumn<Guid[]>("guids");
        table.AddColumn<int[]>("numbers");
        table.AddColumn<long[]>("big_numbers");
        table.AddColumn<short[]>("small_numbers");
        table.AddColumn<float[]>("floats");
        table.AddColumn<double[]>("doubles");
        table.AddColumn<string[]>("strings");
        table.AddColumn<bool[]>("flags");
        table.AddColumn<decimal[]>("amounts");

        await CreateSchemaObjectInDatabase(table);

        var delta = await table.FindDeltaAsync(theConnection);
        delta.HasChanges().ShouldBeFalse();

        await AssertNoDeltasAfterPatching(table);
    }

    [Fact]
    public async Task no_change_with_jsonb_path_ops()
    {
        var table2 = new Table("deltas.people");
        table2.AddColumn<int>("id").AsPrimaryKey();
        table2.AddColumn("first_name", "character varying");
        table2.AddColumn("last_name", "character varying");
        table2.AddColumn("user_name", "character varying");
        table2.AddColumn("created_datetime", "timestamp without time zone");
        table2.AddColumn("created_datetime_offset", "timestamp with time zone");
        table2.AddColumn("data", "jsonb").AddIndex(i => i.ToGinWithJsonbPathOps());

        await CreateSchemaObjectInDatabase(table2);

        var delta = await table2.FindDeltaAsync(theConnection);
        delta.Difference.ShouldBe(SchemaPatchDifference.None);
    }

    [Fact]
    public async Task patching_and_detecting_deltas_with_computed_indexes()
    {
        // CREATE INDEX idx_blobs_data ON deltas.blobs USING btree (data ->> 'Name');
        // CREATE INDEX mt_doc_testdocument_idx_name ON bugs.mt_doc_testdocument USING btree ( (data ->> 'Name'));

        var table = new Table("deltas.blobs");
        table.AddColumn<string>("key").AsPrimaryKey();
        table.AddColumn("data", "jsonb");

        await CreateSchemaObjectInDatabase(table);

        table.Indexes.Add(new IndexDefinition("idx_blobs_data_name") { Columns = new[] { "(data ->> 'Name')" } });

        await AssertNoDeltasAfterPatching(table);
    }

    // weasel#966: Marten's Bug_2983 shape, a descending index with TableSpace = "pg_default". PostgreSQL does not print
    // the clause back for the default tablespace, so the declared one must not read as a difference.
    [Fact]
    public async Task no_delta_for_a_descending_index_in_the_pg_default_tablespace()
    {
        theTable.ModifyColumn("user_name").AddIndex(i =>
        {
            i.SortOrder = SortOrder.Desc;
            i.TableSpace = "pg_default";
        });

        await AssertNoDeltasAfterPatching();
    }

    // weasel#966, over a computed index on a JSON member as Marten writes it
    [Fact]
    public async Task no_delta_for_a_descending_computed_index_in_the_pg_default_tablespace()
    {
        var table = new Table("deltas.blobs");
        table.AddColumn<string>("key").AsPrimaryKey();
        table.AddColumn("data", "jsonb");

        table.Indexes.Add(new IndexDefinition("idx_blobs_data_name")
        {
            Columns = new[] { "(data ->> 'Name')" }, SortOrder = SortOrder.Desc, TableSpace = "pg_default"
        });

        await AssertNoDeltasAfterPatching(table);
    }

    // weasel#966, the ascending default and a unique index, so the tablespace clause is checked on its own
    [Fact]
    public async Task no_delta_for_an_index_in_the_pg_default_tablespace()
    {
        theTable.ModifyColumn("user_name").AddIndex(i => i.TableSpace = "pg_default");
        theTable.ModifyColumn("last_name").AddIndex(i =>
        {
            i.IsUnique = true;
            i.TableSpace = "pg_default";
        });

        await AssertNoDeltasAfterPatching();
    }

    [Fact]
    public async Task patching_and_detecting_deltas_with_upper_case_chars_in_index_name()
    {
        var table = new Table("deltas.blobs");
        table.AddColumn<string>("key").AsPrimaryKey();
        table.AddColumn("data", "jsonb");

        await CreateSchemaObjectInDatabase(table);

        table.Indexes.Add(new IndexDefinition("IdxBlobsDataName") { Columns = new[] { "(data ->> 'Name')" } });

        await AssertNoDeltasAfterPatching(table);
    }

    [Fact]
    public async Task table_with_reserved_keyword_column_should_generate_properly_quoted_ddl()
    {
        var table = new Table("deltas.test_table");
        table.AddColumn<int>("id").AsPrimaryKey();
        table.AddColumn<int>("select");
        table.AddColumn<int>("from");
        table.AddColumn<int>("where");

        var writer = new StringWriter();
        table.WriteCreateStatement(new PostgresqlMigrator { Formatting = SqlFormatting.Concise }, writer);
        var ddl = writer.ToString();

        ddl.ShouldContain("\"select\" integer");
        ddl.ShouldContain("\"from\" integer");
        ddl.ShouldContain("\"where\" integer");
    }

    [Fact]
    public async Task table_with_reserved_keyword_table_name_should_generate_properly_quoted_ddl()
    {
        var table = new Table("deltas.\"order\"");
        table.AddColumn<int>("id").AsPrimaryKey();

        var writer = new StringWriter();
        table.WriteCreateStatement(new PostgresqlMigrator { Formatting = SqlFormatting.Concise }, writer);
        var ddl = writer.ToString();

        ddl.ShouldContain($"CREATE TABLE IF NOT EXISTS {table.Identifier}");
        ddl.ShouldContain("\"order\"");
    }

    [Fact]
    public async Task table_with_category_c_keyword_column_should_not_quote_for_general_usage()
    {
        var table = new Table("deltas.test_table");
        table.AddColumn<int>("id").AsPrimaryKey();
        table.AddColumn<int>("time");
        table.AddColumn<int>("integer");
        table.AddColumn<string>("varchar");

        var writer = new StringWriter();
        table.WriteCreateStatement(new PostgresqlMigrator { Formatting = SqlFormatting.Concise }, writer);
        var ddl = writer.ToString();

        ddl.ShouldContain("time integer");
        ddl.ShouldContain("integer integer");
        ddl.ShouldContain("varchar varchar");
    }

    [Fact]
    public async Task table_with_category_t_keyword_column_should_be_quoted()
    {
        var table = new Table("deltas.test_table");
        table.AddColumn<int>("id").AsPrimaryKey();
        table.AddColumn<int>("authorization");
        table.AddColumn<int>("join");
        table.AddColumn<int>("like");

        var writer = new StringWriter();
        table.WriteCreateStatement(new PostgresqlMigrator { Formatting = SqlFormatting.Concise }, writer);
        var ddl = writer.ToString();

        ddl.ShouldContain("\"authorization\" integer");
        ddl.ShouldContain("\"join\" integer");
        ddl.ShouldContain("\"like\" integer");
    }

    [Fact]
    public async Task adding_column_with_reserved_keyword_should_detect_delta()
    {
        await CreateSchemaObjectInDatabase(theTable);

        theTable.AddColumn<int>("select");
        var delta = await theTable.FindDeltaAsync(theConnection);

        delta.HasChanges().ShouldBeTrue();
        delta.Columns.Missing.ShouldContain(c => c.Name == "select");

        await AssertNoDeltasAfterPatching();
    }

    [Fact]
    public async Task adding_column_with_category_t_keyword_should_detect_delta()
    {
        await CreateSchemaObjectInDatabase(theTable);

        theTable.AddColumn<int>("authorization");
        var delta = await theTable.FindDeltaAsync(theConnection);

        delta.HasChanges().ShouldBeTrue();
        delta.Columns.Missing.ShouldContain(c => c.Name == "authorization");

        await AssertNoDeltasAfterPatching();
    }

    [Fact]
    public async Task adding_column_with_category_c_keyword_should_not_detect_delta()
    {
        await CreateSchemaObjectInDatabase(theTable);

        theTable.AddColumn<int>("time");
        var delta = await theTable.FindDeltaAsync(theConnection);

        delta.HasChanges().ShouldBeTrue();
        delta.Columns.Missing.ShouldContain(c => c.Name == "time");
        await AssertNoDeltasAfterPatching();
    }
}
