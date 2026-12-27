using Shouldly;
using Weasel.Storage;
using Xunit;

namespace Weasel.Core.Tests.StorageHelpers;

public class foreign_key_ordering
{
    // child -> parent -> grandparent; "loose" references nothing; "orphan" references a table not in the set.
    private static readonly Dictionary<string, string[]> theReferences = new()
    {
        ["child"] = ["parent"],
        ["parent"] = ["grandparent"],
        ["grandparent"] = [],
        ["loose"] = [],
        ["orphan"] = ["elsewhere"]
    };

    private static IEnumerable<string> referencesOf(string table) => theReferences[table];

    [Fact]
    public void referenced_first_is_creation_order()
    {
        ForeignKeyOrdering.ReferencedFirst(["child", "loose", "parent", "grandparent", "orphan"], referencesOf)
            .ShouldBe(["grandparent", "parent", "child", "loose", "orphan"]);
    }

    [Fact]
    public void referencing_first_is_deletion_order()
    {
        ForeignKeyOrdering.ReferencingFirst(["grandparent", "loose", "parent", "child", "orphan"], referencesOf)
            .ShouldBe(["child", "parent", "grandparent", "loose", "orphan"]);
    }

    [Fact]
    public void unrelated_items_keep_their_input_order()
    {
        ForeignKeyOrdering.ReferencedFirst(["orphan", "loose"], referencesOf).ShouldBe(["orphan", "loose"]);
        ForeignKeyOrdering.ReferencingFirst(["orphan", "loose"], referencesOf).ShouldBe(["orphan", "loose"]);
    }

    [Fact]
    public void a_diamond_puts_the_shared_target_on_the_right_side_of_both()
    {
        var references = new Dictionary<string, string[]>
        {
            ["a"] = ["b", "c"], ["b"] = ["d"], ["c"] = ["d"], ["d"] = []
        };

        var created = ForeignKeyOrdering.ReferencedFirst(["a", "b", "c", "d"], x => references[x]);
        created.First().ShouldBe("d");
        created.Last().ShouldBe("a");

        var deleted = ForeignKeyOrdering.ReferencingFirst(["d", "c", "b", "a"], x => references[x]);
        deleted.First().ShouldBe("a");
        deleted.Last().ShouldBe("d");
    }

    [Fact]
    public void a_cycle_terminates_and_keeps_every_item()
    {
        var references = new Dictionary<string, string[]> { ["a"] = ["b"], ["b"] = ["a"], ["c"] = ["c"] };

        ForeignKeyOrdering.ReferencedFirst(["a", "b", "c"], x => references[x]).ShouldBe(["b", "a", "c"]);
        ForeignKeyOrdering.ReferencingFirst(["a", "b", "c"], x => references[x]).ShouldBe(["b", "a", "c"]);
    }

    [Fact]
    public void identity_follows_the_comparer_and_duplicates_collapse()
    {
        ForeignKeyOrdering.ReferencedFirst(["CHILD", "Parent", "parent"],
                x => x.Equals("child", StringComparison.OrdinalIgnoreCase) ? ["PARENT"] : [],
                StringComparer.OrdinalIgnoreCase)
            .ShouldBe(["Parent", "CHILD"]);
    }

    [Fact]
    public void document_types_order_by_their_references()
    {
        var references = new Dictionary<Type, Type[]>
        {
            [typeof(int)] = [typeof(string)], [typeof(string)] = []
        };

        ForeignKeyOrdering.ReferencedFirst([typeof(int), typeof(string)], x => references[x])
            .ShouldBe([typeof(string), typeof(int)]);
    }

    // weasel#972: the order, or the fact that there is a cycle

    [Fact]
    public void try_referenced_first_gives_the_same_order_as_referenced_first_when_there_is_no_cycle()
    {
        string[] items = ["child", "loose", "parent", "grandparent", "orphan"];

        ForeignKeyOrdering.TryReferencedFirst(items, referencesOf, out var ordered).ShouldBeTrue();

        ordered.ShouldBe(ForeignKeyOrdering.ReferencedFirst(items, referencesOf));
    }

    [Fact]
    public void try_referenced_first_says_when_two_items_reference_each_other()
    {
        var references = new Dictionary<string, string[]> { ["a"] = ["b"], ["b"] = ["a"], ["c"] = [] };

        ForeignKeyOrdering.TryReferencedFirst(["a", "b", "c"], x => references[x], out var ordered).ShouldBeFalse();
        ordered.ShouldBeNull();
    }

    [Fact]
    public void try_referenced_first_finds_a_longer_cycle_reached_from_outside_it()
    {
        var references = new Dictionary<string, string[]>
        {
            ["entry"] = ["a"], ["a"] = ["b"], ["b"] = ["c"], ["c"] = ["a"]
        };

        ForeignKeyOrdering.TryReferencedFirst(["entry", "a", "b", "c"], x => references[x], out _).ShouldBeFalse();
    }

    [Fact]
    public void try_referenced_first_does_not_count_a_self_reference_as_a_cycle()
    {
        var references = new Dictionary<string, string[]> { ["tree"] = ["tree", "root"], ["root"] = [] };

        ForeignKeyOrdering.TryReferencedFirst(["tree", "root"], x => references[x], out var ordered).ShouldBeTrue();
        ordered.ShouldBe(["root", "tree"]);
    }

    [Fact]
    public void try_referenced_first_ignores_references_outside_the_items_and_follows_the_comparer()
    {
        ForeignKeyOrdering.TryReferencedFirst(["CHILD", "Parent", "parent"],
                x => x.Equals("child", StringComparison.OrdinalIgnoreCase) ? ["PARENT", "elsewhere"] : [],
                out var ordered, StringComparer.OrdinalIgnoreCase)
            .ShouldBeTrue();

        ordered.ShouldBe(["Parent", "CHILD"]);
    }
}
