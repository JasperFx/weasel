using Shouldly;
using Weasel.Storage;
using Xunit;

namespace Weasel.Core.Tests.StorageHelpers;

/// <summary>
///     weasel#972: <see cref="ForeignKeyWriteOrder" />, the foreign-key-ordered write run Polecat and Fisher share.
///     "order" references "customer"; "line" references "order"; "tree" references itself.
/// </summary>
public class foreign_key_write_order
{
    /// <param name="Name">How the test names the operation.</param>
    /// <param name="Table">The table it touches; null when the store cannot name one.</param>
    /// <param name="Delete">A delete rather than a write.</param>
    /// <param name="Movable">False for a fence, such as a patch or a delete-where.</param>
    /// <param name="Id">The document id, for the conflict key of a store that knows it.</param>
    public sealed record Op(string Name, string? Table, bool Delete = false, bool Movable = true, string? Id = null)
    {
        public override string ToString() => Name;
    }

    private static readonly Dictionary<string, string[]> theReferences = new()
    {
        ["customer"] = [],
        ["order"] = ["customer"],
        ["line"] = ["order"],
        ["audit"] = [],
        ["tree"] = ["tree", "customer"],
        ["chicken"] = ["egg"],
        ["egg"] = ["chicken"],
        ["orphan"] = ["elsewhere"]
    };

    private static Op write(string table, string? id = null) => new($"write {table}{id}", table, Id: id);
    private static Op delete(string table, string? id = null) => new($"delete {table}{id}", table, Delete: true, Id: id);
    private static Op fence(string name) => new(name, null, Movable: false);

    // Polecat's conflict key: the document, in its table. Fisher's is the table alone.
    private static IReadOnlyList<Op> byDocument(params Op[] operations)
        => ForeignKeyWriteOrder.Arrange<Op, string, (string?, string?)>(operations, x => x.Movable, x => x.Table,
            x => theReferences[x], x => x.Delete, x => (x.Table, x.Id ?? x.Name));

    private static IReadOnlyList<Op> byTable(params Op[] operations)
        => ForeignKeyWriteOrder.Arrange<Op, string, string>(operations, x => x.Movable, x => x.Table,
            x => theReferences[x], x => x.Delete, x => x.Table!);

    private static string[] names(IReadOnlyList<Op> operations) => operations.Select(x => x.Name).ToArray();

    [Fact]
    public void a_child_queued_before_its_parent_is_written_after_it()
    {
        names(byDocument(write("order"), write("customer"))).ShouldBe(["write customer", "write order"]);
    }

    [Fact]
    public void a_parent_queued_before_its_child_stays_and_the_same_list_comes_back()
    {
        Op[] operations = [write("customer"), write("order")];

        byDocument(operations).ShouldBeSameAs(operations);
    }

    [Fact]
    public void a_chain_of_three_is_written_referenced_first()
    {
        names(byDocument(write("line"), write("order"), write("customer")))
            .ShouldBe(["write customer", "write order", "write line"]);
    }

    [Fact]
    public void deletes_go_first_and_referencing_tables_before_the_tables_they_reference()
    {
        names(byDocument(delete("customer"), delete("order")))
            .ShouldBe(["delete order", "delete customer"]);

        names(byDocument(write("order", "2"), delete("customer", "1"), write("customer", "3"), delete("order", "4")))
            .ShouldBe(["delete order4", "delete customer1", "write customer3", "write order2"]);
    }

    [Fact]
    public void nothing_moves_across_a_fence()
    {
        Op[] operations = [write("order"), fence("patch"), write("customer")];

        byDocument(operations).ShouldBeSameAs(operations);
    }

    [Fact]
    public void each_run_between_fences_is_ordered_on_its_own()
    {
        names(byDocument(write("order", "1"), write("customer", "1"), fence("delete where"), write("line", "1"),
                write("order", "2")))
            .ShouldBe(["write customer1", "write order1", "delete where", "write order2", "write line1"]);
    }

    [Fact]
    public void a_self_reference_keeps_its_rows_in_queue_order()
    {
        Op[] onlyTheTree = [write("tree", "child"), write("tree", "parent")];
        byDocument(onlyTheTree).ShouldBeSameAs(onlyTheTree);

        names(byDocument(write("tree", "child"), write("tree", "parent"), write("customer")))
            .ShouldBe(["write customer", "write treechild", "write treeparent"]);
    }

    [Fact]
    public void a_cycle_leaves_the_run_as_queued()
    {
        Op[] operations = [write("chicken"), write("egg"), write("order"), write("customer")];

        byDocument(operations).ShouldBeSameAs(operations);
    }

    [Fact]
    public void a_document_written_and_deleted_in_one_run_leaves_it_as_queued_when_the_key_is_the_document()
    {
        Op[] sameDocument = [write("order", "1"), write("customer", "7"), delete("order", "1")];
        byDocument(sameDocument).ShouldBeSameAs(sameDocument);

        names(byDocument(write("order", "1"), write("customer", "7"), delete("order", "2")))
            .ShouldBe(["delete order2", "write customer7", "write order1"]);
    }

    [Fact]
    public void a_table_written_and_deleted_in_one_run_leaves_it_as_queued_when_the_key_is_the_table()
    {
        Op[] sameTable = [write("order", "1"), write("customer", "7"), delete("order", "2")];
        byTable(sameTable).ShouldBeSameAs(sameTable);

        names(byTable(write("order", "1"), write("customer", "7"), delete("line", "2")))
            .ShouldBe(["delete line2", "write customer7", "write order1"]);
    }

    [Fact]
    public void the_sort_is_stable_within_a_table()
    {
        names(byDocument(write("order", "1"), write("customer", "a"), write("order", "2"), write("customer", "b"),
                write("order", "3")))
            .ShouldBe(["write customera", "write customerb", "write order1", "write order2", "write order3"]);
    }

    [Fact]
    public void tables_with_no_foreign_key_between_them_are_left_alone()
    {
        Op[] unrelated = [write("audit"), write("customer"), write("audit"), delete("customer")];
        byDocument(unrelated).ShouldBeSameAs(unrelated);

        Op[] outsideTheRun = [write("orphan"), write("customer")];
        byDocument(outsideTheRun).ShouldBeSameAs(outsideTheRun);
    }

    [Fact]
    public void an_operation_without_a_table_leaves_its_run_as_queued()
    {
        Op[] operations = [write("order"), new Op("unknown", null), write("customer")];

        byDocument(operations).ShouldBeSameAs(operations);
    }

    [Fact]
    public void the_list_passed_in_is_never_changed()
    {
        Op[] operations = [write("order"), write("customer")];

        byDocument(operations);

        names(operations).ShouldBe(["write order", "write customer"]);
    }

    [Fact]
    public void an_empty_or_single_list_comes_back_as_it_is()
    {
        Op[] none = [];
        byDocument(none).ShouldBeSameAs(none);

        Op[] one = [write("order")];
        byDocument(one).ShouldBeSameAs(one);
    }
}
