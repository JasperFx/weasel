using Shouldly;
using Weasel.Core;
using Weasel.Postgresql;
using Weasel.Postgresql.Tables;
using Xunit;

namespace Weasel.Postgresql.Tests.Tables;

public class IndexDefinitionTests
{
    private IndexDefinition theIndex = new IndexDefinition("idx_1")
        .AgainstColumns("column1");

    private Table parent = new Table("people");

    [InlineData(IndexMethod.btree, true)]
    [InlineData(IndexMethod.gin, false)]
    [InlineData(IndexMethod.brin, false)]
    [InlineData(IndexMethod.gist, false)]
    [InlineData(IndexMethod.hash, false)]
    [Theory]
    public void sort_order_only_applied_for_btree_index(IndexMethod method, bool shouldUseSort)
    {
        theIndex.Method = method;
        theIndex.SortOrder = SortOrder.Desc;

        var ddl = theIndex.ToDDL(parent);

        if (shouldUseSort)
        {
            ddl.ShouldEndWith(" DESC);");
        }
        else
        {
            ddl.ShouldNotEndWith(" DESC);");
        }
    }

    [Fact]
    public void default_sort_order_is_asc()
    {
        theIndex.SortOrder.ShouldBe(SortOrder.Asc);
    }

    [Fact]
    public void default_method_is_btree()
    {
        theIndex.Method.ShouldBe(IndexMethod.btree);
    }

    [Fact]
    public void is_not_unique_by_default()
    {
        theIndex.IsUnique.ShouldBeFalse();
    }

    [Fact]
    public void is_not_concurrent_by_default()
    {
        theIndex.IsConcurrent.ShouldBeFalse();
    }


    [Fact]
    public void write_basic_index()
    {
        theIndex.ToDDL(parent)
            .ShouldBe($"CREATE INDEX idx_1 ON public.people USING btree (column1);");
    }

    [Fact]
    public void write_unique_index()
    {
        theIndex.IsUnique = true;

        theIndex.ToDDL(parent)
            .ShouldBe($"CREATE UNIQUE INDEX idx_1 ON public.people USING btree (column1);");
    }

    [Fact]
    public void write_concurrent_index()
    {
        theIndex.IsConcurrent = true;

        theIndex.ToDDL(parent)
            .ShouldBe($"--WEASEL_INDEX_CREATION_BEGIN{Environment.NewLine}" +
                      $"CREATE INDEX CONCURRENTLY idx_1 ON public.people USING btree (column1);{Environment.NewLine}" +
                      "--WEASEL_INDEX_CREATION_END");
    }

    [Fact]
    public void write_concurrent_index_when_the_caller_asks_for_it()
    {
        theIndex.IsConcurrent.ShouldBeFalse();

        theIndex.ToCreateSql(parent, concurrently: true)
            .ShouldBe($"--WEASEL_INDEX_CREATION_BEGIN{Environment.NewLine}" +
                      $"CREATE INDEX CONCURRENTLY idx_1 ON public.people USING btree (column1);{Environment.NewLine}" +
                      "--WEASEL_INDEX_CREATION_END");
    }

    [Fact]
    public void the_caller_can_also_ask_for_a_blocking_build_of_a_concurrent_index()
    {
        theIndex.IsConcurrent = true;

        theIndex.ToCreateSql(parent, concurrently: false)
            .ShouldBe("CREATE INDEX idx_1 ON public.people USING btree (column1);");
    }

    [Fact]
    public void write_unique_and_concurrent_index()
    {
        theIndex.IsUnique = true;
        theIndex.IsConcurrent = true;

        theIndex.ToDDL(parent)
            .ShouldBe($"--WEASEL_INDEX_CREATION_BEGIN{Environment.NewLine}" +
                      $"CREATE UNIQUE INDEX CONCURRENTLY idx_1 ON public.people USING btree (column1);{Environment.NewLine}" +
                      "--WEASEL_INDEX_CREATION_END");
    }

    [Fact]
    public void write_unique_and_concurrent_index_with_distinct_nulls()
    {
        theIndex.IsUnique = true;
        theIndex.NullsNotDistinct = true;
        theIndex.IsConcurrent = true;

        theIndex.ToDDL(parent)
            .ShouldBe($"--WEASEL_INDEX_CREATION_BEGIN{Environment.NewLine}" +
                      $"CREATE UNIQUE INDEX CONCURRENTLY idx_1 ON public.people USING btree (column1) NULLS NOT DISTINCT ;{Environment.NewLine}" +
                      "--WEASEL_INDEX_CREATION_END");
    }

    [Fact]
    public void write_desc()
    {
        theIndex.SortOrder = SortOrder.Desc;

        theIndex.ToDDL(parent)
            .ShouldBe($"CREATE INDEX idx_1 ON public.people USING btree (column1 DESC);");
    }

    [Fact]
    public void write_gin()
    {
        theIndex.Method = IndexMethod.gin;

        theIndex.ToDDL(parent)
            .ShouldBe($"CREATE INDEX idx_1 ON public.people USING gin (column1);");
    }

    [Fact]
    public void write_with_namespace()
    {
        theIndex.TableSpace = "green";
        theIndex.Method = IndexMethod.gin;

        theIndex.ToDDL(parent)
            .ShouldBe($"CREATE INDEX idx_1 ON public.people USING gin (column1) TABLESPACE green;");
    }

    [Fact]
    public void with_a_predicate()
    {
        theIndex.TableSpace = "green";
        theIndex.Method = IndexMethod.gin;
        theIndex.Predicate = "foo > 1";

        theIndex.ToDDL(parent)
            .ShouldBe(
                $"CREATE INDEX idx_1 ON public.people USING gin (column1) TABLESPACE green WHERE (foo > 1);");
    }

    [Fact]
    public void with_a_non_default_fill_factor()
    {
        theIndex.TableSpace = "green";
        theIndex.Method = IndexMethod.gin;
        theIndex.Predicate = "foo > 1";
        theIndex.FillFactor = 70;

        theIndex.ToDDL(parent)
            .ShouldBe(
                $"CREATE INDEX idx_1 ON public.people USING gin (column1) TABLESPACE green WHERE (foo > 1) WITH (fillfactor='70');");
    }

    [Fact]
    public void generate_ddl_for_descending_sort_order()
    {
        theIndex.SortOrder = SortOrder.Desc;

        theIndex.ToDDL(parent)
            .ShouldBe($"CREATE INDEX idx_1 ON public.people USING btree (column1 DESC);");
    }


    public static IEnumerable<object[]> Indexes()
    {
        yield return new[] { new IndexDefinition("idx_1").AgainstColumns("name") };
        yield return new[] { new IndexDefinition("idx_1").AgainstColumns("name", "age") };
        yield return new[] { new IndexDefinition("idx_1") { IsUnique = true }.AgainstColumns("name", "age") };
        yield return new[]
        {
            new IndexDefinition("idx_1") { IsUnique = true, NullsNotDistinct = true }.AgainstColumns("name", "age")
        };

        yield return new[] { new IndexDefinition("idx_1") { SortOrder = SortOrder.Desc }.AgainstColumns("name") };
    }

    [Theory]
    [MemberData(nameof(Indexes))]
    public void IndexParsing(IndexDefinition expected)
    {
        var table = new Table("people");
        var ddl = expected.ToDDL(table);

        var actual = IndexDefinition.Parse(ddl);

        expected.AssertMatches(actual, table);
    }

    [Fact]
    public void Can_roundtrip_from_instance_to_ddl_and_back()
    {
        // (data->'RoleIds' jsonb_path_ops)

        var expected = new IndexDefinition("idx_1").AgainstColumns("data->'RoleIds'");
        expected.ToGinWithJsonbPathOps();

        var table = new Table("test");
        var ddl = expected.ToDDL(table);
        var parsed = IndexDefinition.Parse(ddl);

        expected.AssertMatches(parsed, table);

        parsed.Columns.Single().ShouldBe(expected.Columns.Single());
        parsed.Mask.ShouldBe(expected.Mask);
    }

    [Theory]
    [InlineData("column1 <> column2", "column1 != column2")]
    [InlineData("column1 != column2", "column1 <> column2")]
    [InlineData("column1 <> column2", "column1 <> column2")]
    [InlineData("column1 != column2", "column1 != column2")]
    public void canonicalize_not_equals(string actual, string expected)
    {
        actual.CanonicizeSql().ShouldBe(expected.CanonicizeSql());
    }

    [Theory]
    [InlineData("column1", "column1")]
    [InlineData("column1::uuid", "CAST(column1 as uuid)")]
    [InlineData("CAST(data ->> 'SomeGuid' as uuid)", "CAST(data ->> 'SomeGuid' as uuid)")]
    [InlineData("((data ->> 'SomeGuid'))::uuid", "CAST(data ->> 'SomeGuid' as uuid)")]
    [InlineData("((data  ->> 'SomeGuid'))::uuid", "CAST(data ->> 'SomeGuid' as uuid)")]
    [InlineData("(data  ->> 'SomeGuid')::uuid", "CAST(data ->> 'SomeGuid' as uuid)")]
    public void canonicize_cast(string actual, string expected)
    {
        IndexDefinition.CanonicizeCast(actual).ShouldBe(expected);
    }

    [Fact]
    public void Bug30()
    {
        var table = new Table("mt_doc_user");
        var index1 = IndexDefinition.Parse(
            "CREATE INDEX idx_1 ON public.mt_doc_user USING gin ((data->'RoleIds') jsonb_path_ops)");
        var index2 = IndexDefinition.Parse(
            "CREATE INDEX idx_1 ON public.mt_doc_user USING gin ((data -> 'RoleIds') jsonb_path_ops)");

        IndexDefinition.CanonicizeDdl(index1, table).ShouldBe(IndexDefinition.CanonicizeDdl(index2, table));
    }

    [Fact]
    public void test_multicolumn_index_with_fulltextsearch_vs_raw_sql()
    {
        var table = new Table("mt_doc_mydata");
        var rawSql =
            $"CREATE INDEX mt_doc_mydata_idx_fulltext_search ON public.mt_doc_mydata USING gin (tenant_id, type, is_active_and_not_archived, to_tsvector('english'::regconfig, (data ->> 'SearchableValue'::text)));";
        var index2 = IndexDefinition.Parse(rawSql);

        IndexDefinition.CanonicizeDdl(rawSql, "public").ShouldBe(IndexDefinition.CanonicizeDdl(index2, table));
    }

    [Fact]
    public void test_multicolumn_index_with_fulltextsearch_vs_parsed_sql()
    {
        var table = new Table("mt_doc_mydata");
        var index1 = new IndexDefinition("mt_doc_mydata_idx_fulltext_search")
        {
            Columns =
            [
                "tenant_id",
                "type",
                "is_active_and_not_archived",
                "to_tsvector('english', (data ->> 'SearchableValue'::text))"
            ],
            Method = IndexMethod.gin
        };
        var index2 = IndexDefinition.Parse(
            "CREATE INDEX mt_doc_mydata_idx_fulltext_search ON public.mt_doc_mydata USING gin (tenant_id, type, is_active_and_not_archived, to_tsvector('english'::regconfig, (data ->> 'SearchableValue'::text)));");

        IndexDefinition.CanonicizeDdl(index1, table).ShouldBe(IndexDefinition.CanonicizeDdl(index2, table));
    }

    [Fact]
    public void ensure_proper_delta_check_for_full_text_index_definition_between_db_and_instance()
    {
        var table = new Table("mt_doc_user");
        // full text index as fetched from db schema
        // note that the value from db has some differences
        // 1) it has `::regconfig`
        // 2) right number of brackets
        // 3) right spacing between terms
        var index1 =
            IndexDefinition.Parse(
                "CREATE INDEX mt_doc_user_idx_fts ON fulltext.mt_doc_user USING gin (to_tsvector('english'::regconfig, data))");

        // full text index created by our system
        // system generated has the following
        // does not contain ::regconfig
        // has more brackets and additional spacing between terms
        var index2 =
            IndexDefinition.Parse(
                "CREATE INDEX mt_doc_user_idx_fts ON fulltext.mt_doc_user USING gin (( to_tsvector('english', data) ))");

        IndexDefinition.CanonicizeDdl(index1, table).ShouldBe(IndexDefinition.CanonicizeDdl(index2, table));
    }


    [Fact]
    public void ensure_proper_delta_check_for_full_text_index_definition_with_multiple_columns_between_db_and_instance()
    {
        var table = new Table("mt_doc_user");
        // full text index as fetched from db schema
        // note that the value from db has some differences
        // 1) it has `::regconfig`
        // 2) right number of brackets
        // 3) right spacing between terms
        // 4) has casting to text for columns
        var index1 =
            IndexDefinition.Parse(
                "CREATE INDEX mt_doc_user_idx_fts ON full_text_index.mt_doc_user USING gin (to_tsvector('english'::regconfig, (((data ->> 'FirstName'::text) || ' '::text) || (data ->> 'LastName'::text))))");

        // full text index created by our system
        // system generated has the following
        // does not contain ::regconfig
        // has more brackets and additional spacing between terms
        var index2 =
            IndexDefinition.Parse(
                "CREATE INDEX mt_doc_user_idx_fts ON full_text_index.mt_doc_user USING gin (to_tsvector('english',((data ->> 'FirstName') || ' ' || (data ->> 'LastName'))))");

        IndexDefinition.CanonicizeDdl(index1, table).ShouldBe(IndexDefinition.CanonicizeDdl(index2, table));
    }

    [Fact]
    public void Bug36_custom_storage_parameters_and_custom_method()
    {
        var table = new Table("mt_doc_user");

        var ddl =
            "CREATE INDEX idx_1 ON public.mt_doc_user USING pgroonga ((data->'RoleIds') pgroonga_text_full_text_search_ops_v2) WITH (normalizers='NormalizerNFKC100(\"unify_kana\", true)', tokenizer='MeCab', test = 1)";
        var index = IndexDefinition.Parse(ddl);
        var expectedCanonicalizedDdl = IndexDefinition.CanonicizeDdl(index, table);

        index.Method.ShouldBe(IndexMethod.custom);
        index.CustomMethod.ShouldBe("pgroonga");
        index.StorageParameters.Count.ShouldBe(3);
        index.StorageParameters["normalizers"].ShouldBe("NormalizerNFKC100(\"unify_kana\", true)");

        var canonicalizedDdl = IndexDefinition.CanonicizeDdl(index, table);
        canonicalizedDdl.ShouldBe(expectedCanonicalizedDdl);
    }

    [Fact]
    public void ensure_include_columns_are_handled_properly()
    {
        var table = new Table("mt_doc_user");
        var index1 = IndexDefinition.Parse(
            "CREATE INDEX idx_1 ON public.mt_doc_user USING gin ((data->'RoleIds') jsonb_path_ops INCLUDE (column2))");

        var index2 = new IndexDefinition("idx_1");
        index2.Columns = new[] { "data->'RoleIds'" };
        index2.ToGinWithJsonbPathOps();
        index2.IncludeColumns = new[] { "column2" };

        IndexDefinition.CanonicizeDdl(index1, table).ShouldBe(IndexDefinition.CanonicizeDdl(index2, table));
    }

    [Fact]
    public void a_varchar_cast_on_a_string_literal_is_not_a_difference()
    {
        // weasel#968: what PostgreSQL prints for coalesce(<varchar column>, '')
        var table = new Table("mt_doc_user");
        var actual = IndexDefinition.Parse(
            "CREATE INDEX idx_1 ON public.mt_doc_user USING gin (setweight(to_tsvector('english'::regconfig, (COALESCE(name, ''::character varying))::text), 'A'::\"char\"))");

        var expected = new IndexDefinition("idx_1")
        {
            Columns = new[] { "setweight(to_tsvector('english', coalesce(name, '')), 'A')" },
            Method = IndexMethod.gin
        };

        IndexDefinition.CanonicizeDdl(actual, table).ShouldBe(IndexDefinition.CanonicizeDdl(expected, table));
    }

    [Fact]
    public void a_varchar_cast_on_a_column_is_still_a_difference()
    {
        // weasel#968 drops the cast on a quoted literal only: on a column it changes what is indexed
        var table = new Table("mt_doc_user");
        var cast = IndexDefinition.Parse(
            "CREATE INDEX idx_1 ON public.mt_doc_user USING btree (((data ->> 'Name'::text))::character varying)");
        var plain = IndexDefinition.Parse(
            "CREATE INDEX idx_1 ON public.mt_doc_user USING btree ((data ->> 'Name'::text))");

        IndexDefinition.CanonicizeDdl(cast, table).ShouldNotBe(IndexDefinition.CanonicizeDdl(plain, table));
    }

    [Fact]
    public void a_parsed_expression_index_writes_its_expression_in_parentheses()
    {
        // weasel#967: the rollback for a dropped index is written from the parsed index, and PostgreSQL only takes
        // an expression in an index inside parentheses
        var table = new Table("people");
        var index = IndexDefinition.Parse(
            "CREATE INDEX idx_1 ON public.people USING btree ((data ->> 'Name'::text), lower(user_name), user_name)");

        index.ToDDL(table).ShouldBe(
            "CREATE INDEX idx_1 ON public.people USING btree ((data ->> 'Name'), lower(user_name), user_name);");
    }

    [Theory]
    [InlineData("((((data ->> 'StringList'::text))::jsonb))", "(CAST(data ->> 'StringList' as jsonb))")]
    [InlineData("((((data ->> 'UserId'::text))::uuid), (((data ->> 'Flag'::text))::boolean))",
        "(CAST(data ->> 'UserId' as uuid), CAST(data ->> 'Flag' as boolean))")]
    [InlineData("(tenant_id, (((data ->> 'Color'::text))::integer))", "(tenant_id, CAST(data ->> 'Color' as integer))")]
    [InlineData("((((data ->> 'Color'::text))::integer), (data ->> 'Name'::text))",
        "(CAST(data ->> 'Color' as integer), (data ->> 'Name'))")]
    public void a_parsed_cast_index_writes_its_cast_without_another_pair_of_parentheses(string elements, string expected)
    {
        // Marten's computed indexes are configured as CAST(... as ...) and PostgreSQL prints them back as
        // (...)::type inside parentheses. Parse turns that back into the CAST, a function call that PostgreSQL takes
        // as an index element on its own, so weasel#967 must not wrap it in another pair (marten#6480)
        var table = new Table("mt_doc_target");
        var index = IndexDefinition.Parse($"CREATE INDEX idx_1 ON public.mt_doc_target USING btree {elements}");

        index.ToDDL(table).ShouldBe($"CREATE INDEX idx_1 ON public.mt_doc_target USING btree {expected};");
    }

    [Fact]
    public void ensure_tablespace_is_handled_properly()
    {
        var table = new Table("mt_doc_user");
        var index1 =
            IndexDefinition.Parse(
                "CREATE INDEX idx_1 ON public.mt_doc_user USING gin ((data->'RoleIds') jsonb_path_ops) TABLESPACE pg_default;");

        var index2 = new IndexDefinition("idx_1") { Columns = new[] { "data->'RoleIds'" } };
        index2.ToGinWithJsonbPathOps();
        index2.TableSpace = "pg_default";

        IndexDefinition.CanonicizeDdl(index1, table).ShouldBe(IndexDefinition.CanonicizeDdl(index2, table));
    }

    [Fact]
    public void the_pg_default_tablespace_matches_the_catalog_form_without_the_clause()
    {
        // weasel#966: PostgreSQL never prints TABLESPACE for the default tablespace
        var table = new Table("mt_doc_user");
        var actual = IndexDefinition.Parse("CREATE INDEX idx_1 ON public.mt_doc_user USING btree (user_name DESC)");

        var expected = new IndexDefinition("idx_1")
        {
            Columns = new[] { "user_name" }, SortOrder = SortOrder.Desc, TableSpace = "pg_default"
        };

        IndexDefinition.CanonicizeDdl(expected, table).ShouldBe(IndexDefinition.CanonicizeDdl(actual, table));
    }

    [Fact]
    public void ensure_asc_sort_order_nulls_default_is_handled_properly()
    {
        var table = new Table("mt_doc_user");
        // NULLS LAST is explicitly added for test even though it is default for test
        var index1 =
            IndexDefinition.Parse(
                "CREATE INDEX idx_1 ON mt_doc_user USING btree (column1 ASC NULLS LAST);");

        // NULLS LAST not added here
        var index2 = new IndexDefinition("idx_1") { Columns = new[] { "column1" } };
        index2.Method = IndexMethod.btree;

        index1.ToDDL(parent).ShouldNotContain("ASC");
        index2.ToDDL(parent).ShouldNotContain("ASC");
        index1.ToDDL(parent).ShouldNotContain("ASC NULLS LAST");
        index2.ToDDL(parent).ShouldNotContain("ASC NULLS LAST");
        IndexDefinition.CanonicizeDdl(index1, table).ShouldBe(IndexDefinition.CanonicizeDdl(index2, table));
    }

    [Fact]
    public void ensure_desc_sort_order_nulls_default_is_handled_properly()
    {
        var table = new Table("mt_doc_user");
        // NULLS FIRST is explicitly added even though it is default
        var index1 =
            IndexDefinition.Parse(
                "CREATE INDEX idx_1 ON mt_doc_user USING btree (mt_immutable_timestamp(data ->> 'ArrivalDate'::text) DESC NULLS FIRST);");

        // NULLS FIRST not added here
        var index2 = new IndexDefinition("idx_1")
        {
            Columns = new[] { "mt_immutable_timestamp(data ->> 'ArrivalDate'::text)" }
        };
        index2.Method = IndexMethod.btree;
        index2.SortOrder = SortOrder.Desc;

        index1.ToDDL(parent).ShouldContain("DESC");
        index2.ToDDL(parent).ShouldContain("DESC");
        index1.ToDDL(parent).ShouldNotContain("DESC NULLS FIRST");
        index2.ToDDL(parent).ShouldNotContain("DESC NULLS FIRST");
        IndexDefinition.CanonicizeDdl(index1, table).ShouldBe(IndexDefinition.CanonicizeDdl(index2, table));
    }

    [Fact]
    public void ensure_asc_sort_order_nulls_is_handled_properly()
    {
        var table = new Table("mt_doc_user");
        var index1 =
            IndexDefinition.Parse(
                "CREATE INDEX idx_1 ON mt_doc_user USING btree (column1 ASC NULLS FIRST);");

        var index2 = new IndexDefinition("idx_1") { Columns = new[] { "column1" } };
        index2.Method = IndexMethod.btree;
        index2.NullsSortOrder = NullsSortOrder.First;

        index1.ToDDL(parent).ShouldNotContain("ASC");
        index2.ToDDL(parent).ShouldNotContain("ASC");
        index1.ToDDL(parent).ShouldContain("NULLS FIRST");
        index2.ToDDL(parent).ShouldContain("NULLS FIRST");
        IndexDefinition.CanonicizeDdl(index1, table).ShouldBe(IndexDefinition.CanonicizeDdl(index2, table));
    }

    [Fact]
    public void ensure_sort_order_nulls_first_without_asc_is_handled_properly()
    {
        var table = new Table("mt_doc_user");
        var index1 =
            IndexDefinition.Parse(
                "CREATE INDEX idx_1 ON mt_doc_user USING btree (column1 NULLS FIRST);");

        var index2 = new IndexDefinition("idx_1") { Columns = new[] { "column1" } };
        index2.Method = IndexMethod.btree;
        index2.NullsSortOrder = NullsSortOrder.First;

        index1.ToDDL(parent).ShouldNotContain("ASC");
        index2.ToDDL(parent).ShouldNotContain("ASC");
        index1.ToDDL(parent).ShouldContain("NULLS FIRST");
        index2.ToDDL(parent).ShouldContain("NULLS FIRST");
        IndexDefinition.CanonicizeDdl(index1, table).ShouldBe(IndexDefinition.CanonicizeDdl(index2, table));
    }

    [Fact]
    public void ensure_sort_order_nulls_last_without_asc_is_handled_properly()
    {
        var table = new Table("mt_doc_user");
        var index1 =
            IndexDefinition.Parse(
                "CREATE INDEX idx_1 ON mt_doc_user USING btree (column1 NULLS LAST);");

        var index2 = new IndexDefinition("idx_1") { Columns = new[] { "column1" } };
        index2.Method = IndexMethod.btree;
        index2.NullsSortOrder = NullsSortOrder.Last;

        index1.ToDDL(parent).ShouldNotContain("ASC");
        index2.ToDDL(parent).ShouldNotContain("ASC");
        index1.ToDDL(parent).ShouldNotContain("ASC NULLS LAST");
        index2.ToDDL(parent).ShouldNotContain("ASC NULLS LAST");
        IndexDefinition.CanonicizeDdl(index1, table).ShouldBe(IndexDefinition.CanonicizeDdl(index2, table));
    }

    [Fact]
    public void ensure_desc_sort_order_nulls_is_handled_properly()
    {
        var table = new Table("mt_doc_user");
        var index1 =
            IndexDefinition.Parse(
                "CREATE INDEX idx_1 ON mt_doc_user USING btree (column1 DESC NULLS LAST);");

        var index2 = new IndexDefinition("idx_1") { Columns = new[] { "column1" } };
        index2.Method = IndexMethod.btree;
        index2.SortOrder = SortOrder.Desc;
        index2.NullsSortOrder = NullsSortOrder.Last;

        index1.ToDDL(parent).ShouldContain("DESC NULLS LAST");
        index2.ToDDL(parent).ShouldContain("DESC NULLS LAST");
        IndexDefinition.CanonicizeDdl(index1, table).ShouldBe(IndexDefinition.CanonicizeDdl(index2, table));
    }

    [Fact]
    public void gin_index_with_fastupdate_on()
    {
        var table = new Table("mt_doc_user");
        var index1 =
            IndexDefinition.Parse(
                "CREATE INDEX idx_1 ON public.mt_doc_user USING gin (column1) WITH (fastupdate=on);");

        var index2 = new IndexDefinition("idx_1") { Columns = new[] { "column1" } };
        index2.Method = IndexMethod.gin;
        index2.StorageParameters.Add("FASTUPDATE", "ON");

        IndexDefinition.CanonicizeDdl(index1, table).ShouldBe(IndexDefinition.CanonicizeDdl(index2, table));
    }

    [Fact]
    public void ensure_collation_is_handled_properly()
    {
        var table = new Table("mt_doc_user");
        var index1 =
            IndexDefinition.Parse(
                "CREATE INDEX idx_1 ON public.mt_doc_user USING btree (column1 COLLATE \"de_DE\");");

        var index2 = new IndexDefinition("idx_1") { Columns = new[] { "column1" } };
        index2.Method = IndexMethod.btree;
        index2.Collation = "de_DE";

        index1.ToDDL(parent).ShouldContain("COLLATE \"de_DE\"");
        index2.ToDDL(parent).ShouldContain("COLLATE \"de_DE\"");

        IndexDefinition.CanonicizeDdl(index1, table).ShouldBe(IndexDefinition.CanonicizeDdl(index2, table));
    }

    [Fact]
    public void ensure_handling_of_index_def_without_using_clause()
    {
        var table = new Table("mt_doc_user");
        // index does not contain using clause
        var index1 =
            IndexDefinition.Parse(
                "CREATE INDEX idx_1 ON public.mt_doc_user (column1);");

        var index2 = new IndexDefinition("idx_1") { Columns = new[] { "column1" } };
        index2.Method = IndexMethod.btree;

        IndexDefinition.CanonicizeDdl(index1, table).ShouldBe(IndexDefinition.CanonicizeDdl(index2, table));
    }

    [Fact]
    public void ensure_handling_of_index_def_with_column_name_using_pg_keyword()
    {
        var table = new Table("mt_doc_user");
        // index does not contain using clause
        var index1 =
            IndexDefinition.Parse(
                "CREATE INDEX idx_1 ON public.mt_doc_user using btree (\"time\" desc);");

        var index2 = new IndexDefinition("idx_1")
        {
            Columns = new[] { "time" }, Method = IndexMethod.btree, SortOrder = SortOrder.Desc
        };

        IndexDefinition.CanonicizeDdl(index1, table).ShouldBe(IndexDefinition.CanonicizeDdl(index2, table));
    }

    [Theory]
    [InlineData("((  data->'RoleIds') jsonb_path_ops)", "((data->'RoleIds') jsonb_path_ops)")]
    [InlineData("((data->'RoleIds'  ) jsonb_path_ops)", "((data->'RoleIds') jsonb_path_ops)")]
    [InlineData("( (  data->'RoleIds'  ) jsonb_path_ops  )", "((data->'RoleIds') jsonb_path_ops)")]
    public void ensure_proper_delta_check_for_parentheses_with_spaces(string exprParenthesesWithSpaces,
        string exprParenthesesWithoutSpaces)
    {
        var table = new Table("mt_doc_user");
        var index1 = IndexDefinition.Parse(
            $"CREATE INDEX idx_1 ON public.mt_doc_user USING gin {exprParenthesesWithSpaces}");
        var index2 = IndexDefinition.Parse(
            $"CREATE INDEX idx_1 ON public.mt_doc_user USING gin {exprParenthesesWithoutSpaces}");

        IndexDefinition.CanonicizeDdl(index1, table).ShouldBe(IndexDefinition.CanonicizeDdl(index2, table));
    }

    [Fact]
    public void nulls_not_distinct_should_generate_correct_index()
    {
        var index = new IndexDefinition("index")
        {
            Columns = new[] { "column1", "column2" }, IsUnique = true, NullsNotDistinct = true
        };

        var ddl = index.ToDDL(new Table("table"));
        ddl.ShouldBe(
            $"CREATE UNIQUE INDEX index ON public.\"table\" USING btree (column1, column2) NULLS NOT DISTINCT ;");
    }

    [Fact]
    public void should_be_able_to_parse_index_with_nulls_not_distinct()
    {
        var index = IndexDefinition.Parse(
            $"CREATE UNIQUE INDEX index ON public.\"table\" USING btree (column1, column2) NULLS NOT DISTINCT;");
        index.IsUnique.ShouldBeTrue();
        index.NullsNotDistinct.ShouldBeTrue();

        index = IndexDefinition.Parse(
            "CREATE UNIQUE INDEX index ON public.table USING btree (column1, column2) NULLS DISTINCT;");
        index.IsUnique.ShouldBeTrue();
        index.NullsNotDistinct.ShouldBeFalse();
    }

    [Fact]
    public void Marten_bug_3068()
    {
        var table = new Table("app.mt_doc_user");
        var index1 =
            IndexDefinition.Parse(
                "CREATE INDEX mt_doc_user_idx_fts ON app.mt_doc_user USING gin (app.mt_grams_vector(data ->> 'FirstName'))");
        var index2 =
            IndexDefinition.Parse(
                "CREATE INDEX mt_doc_user_idx_fts ON app.mt_doc_user USING gin (mt_grams_vector(data ->> 'FirstName'))");
        IndexDefinition.CanonicizeDdl(index1, table).ShouldBe(IndexDefinition.CanonicizeDdl(index2, table));
    }

    [Fact]
    public void parse_index_with_column_type_character_varying_and_canonicize_as_varchar()
    {
        var table = new Table("mt_doc_abccorp_wallets_sunshine_payments");
        var index1 =
            IndexDefinition.Parse(
                "create index bwsp_idx_tomainaccountid on mt_doc_abccorp_wallets_sunshine_payments using btree (cast(data->>'tomainaccountid' as character varying))");
        IndexDefinition.CanonicizeDdl(index1, table).ShouldContain("varchar");
    }

    [Theory]
    [InlineData("(a)::int", "(a)::bigint")]
    [InlineData("(a)::int", "(a)::interval")]
    [InlineData("(a)::int8", "(a)::int")]
    [InlineData("(a)::int", "(a)::int[]")]
    [InlineData("(a)::varchar(10)", "(a)::varchar(20)")]
    [InlineData("(a)::timestamp", "(a)::timestamptz")]
    [InlineData("a = 'x::int'", "a = 'x::integer'")]
    [InlineData("a = 'character varying'", "a = 'varchar'")]
    [InlineData("\"x::int\" > 1", "\"x::integer\" > 1")]
    public void different_predicates_stay_different_when_canonicized(string first, string second)
    {
        static string canonicize(string predicate) => IndexDefinition.CanonicizeDdl(
            $"CREATE INDEX idx_1 ON public.people USING btree (a) WHERE ({predicate});", "public");

        canonicize(first).ShouldNotBe(canonicize(second));
    }

    [Fact]
    public void Bug191_write_index_with_prediction_and_include_columns_is_ordered_properly()
    {
        var index = new IndexDefinition("idx_1")
        {
            Columns = ["column1"],
            Predicate = "column2 IS NOT NULL",
            IncludeColumns = ["column3", "column4"]
        };

        var ddl = index.ToDDL(new Table("table"));
        ddl.ShouldBe(
            $"CREATE INDEX idx_1 ON public.\"table\" USING btree (column1) INCLUDE (column3, column4) WHERE (column2 IS NOT NULL);");
    }

    [Fact]
    public void Bug191_should_be_able_to_parse_index_with_prediction_and_include_columns()
    {
        var index = IndexDefinition.Parse(
            $"CREATE INDEX idx_1 ON public.\"table\" USING btree (column1) INCLUDE (column3, column4) WHERE (column2 IS NOT NULL);");

        index.Columns.ShouldBe(["column1"]);
        index.IncludeColumns.ShouldBe(["column3", "column4"]);
        index.Predicate.ShouldBe("(column2 IS NOT NULL)");
    }

    [Fact]
    public void parse_an_index_on_only_a_partitioned_table_whose_name_contains_using()
    {
        // weasel#869: pg_get_indexdef prints ON ONLY for an index on a partitioned table
        var index = IndexDefinition.Parse(
            "CREATE UNIQUE INDEX pk_mt_events_stream_and_version ON ONLY using_explicit_code.mt_events USING btree (stream_id, version, is_archived)");

        index.Name.ShouldBe("pk_mt_events_stream_and_version");
        index.IsUnique.ShouldBeTrue();
        index.Method.ShouldBe(IndexMethod.btree);
        index.Columns.ShouldBe(["stream_id", "version", "is_archived"]);
    }

    [Fact]
    public void parse_an_index_on_only_a_partitioned_table()
    {
        var index = IndexDefinition.Parse(
            "CREATE INDEX idx_1 ON ONLY public.mt_events USING gin (data)");

        index.Method.ShouldBe(IndexMethod.gin);
        index.Columns.ShouldBe(["data"]);
    }

    [Fact]
    public void parse_an_index_with_no_using_clause_on_a_table_whose_name_contains_using()
    {
        var index = IndexDefinition.Parse("CREATE INDEX idx_1 ON public.using_things (column1)");

        index.Method.ShouldBe(IndexMethod.btree);
        index.Columns.ShouldBe(["column1"]);
    }
}
