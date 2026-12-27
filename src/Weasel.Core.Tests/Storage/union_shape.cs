using System.Text.Json;
using System.Text.Json.Serialization;
using Shouldly;
using Weasel.Storage;
using Xunit;

namespace Weasel.Core.Tests.StorageHelpers;

/// <summary>
///     weasel#971: <see cref="UnionShape" />, how each case of a union-typed member is recognised in stored JSON.
///     Each test checks the <see cref="UnionCaseTest" /> against JSON rows of every case, the way the SQL an
///     <see cref="IUnionSqlDialect" /> renders from it would, so no database is needed.
/// </summary>
public class union_shape
{
    public record Deposited(decimal Amount);

    public record Withdrawn(decimal Amount, string Reason);

    public record MaybeWithdrawn(decimal Amount, string? Reason);

    public record Renamed([property: JsonPropertyName("amt")] decimal Amount);

    public record RenamedWithReason(
        [property: JsonPropertyName("amt")] decimal Amount,
        [property: JsonPropertyName("why")] string Reason);

    // Deposited after it gained a property: rows stored before the change have no Note
    public record DepositedWithNote(decimal Amount, string Note);

    public record SameShape(decimal Amount);

    public enum Color
    {
        Red,
        Blue
    }

    [JsonConverter(typeof(MoneyConverter))]
    public record Money(decimal Value);

    public class MoneyConverter: JsonConverter<Money>
    {
        public override Money Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
            => new(decimal.Parse(reader.GetString()!, System.Globalization.CultureInfo.InvariantCulture));

        public override void Write(Utf8JsonWriter writer, Money value, JsonSerializerOptions options)
            => writer.WriteStringValue(value.Value.ToString(System.Globalization.CultureInfo.InvariantCulture));
    }

    public class UnionRefusedException(string message): Exception(message);

    // Stands in for the union type; these tests list the cases themselves
    private struct Payment
    {
    }

    private static JsonSerializerOptions options(JsonIgnoreCondition ignore = JsonIgnoreCondition.Never)
        => new() { DefaultIgnoreCondition = ignore };

    private static UnionShape shapeOf(JsonSerializerOptions options, params Type[] cases)
        => UnionShape.For(typeof(Payment), cases, options, enumsAsStrings: false);

    private static UnionCaseTest testFor(UnionShape shape, Type caseType)
        => shape.TestFor(caseType, message => new UnionRefusedException(message));

    /// <summary>What the rendered SQL predicate decides for one stored value.</summary>
    private static bool matches(UnionCaseTest test, string json)
    {
        using var document = JsonDocument.Parse(json);
        var root = document.RootElement;

        var kind = root.ValueKind switch
        {
            JsonValueKind.Null => UnionCaseJsonKind.Null,
            JsonValueKind.String => UnionCaseJsonKind.String,
            JsonValueKind.Number => UnionCaseJsonKind.Number,
            JsonValueKind.True or JsonValueKind.False => UnionCaseJsonKind.Boolean,
            JsonValueKind.Array => UnionCaseJsonKind.Array,
            _ => UnionCaseJsonKind.Object
        };

        if (kind != test.Kind) return false;
        if (kind != UnionCaseJsonKind.Object) return true;

        return test.RequiredProperties.All(x => root.TryGetProperty(x, out _))
               && test.AbsentProperties.All(x => !root.TryGetProperty(x, out _));
    }

    private static void shouldBeKindAlone(UnionCaseTest test, UnionCaseJsonKind kind)
    {
        test.Kind.ShouldBe(kind);
        test.RequiredProperties.ShouldBeEmpty();
        test.AbsentProperties.ShouldBeEmpty();
        test.Discriminator.ShouldBeNull();
    }

    private static string json(object value, JsonSerializerOptions options)
        => JsonSerializer.Serialize(value, value.GetType(), options);

    [Fact]
    public void overlapping_object_cases_are_told_apart_by_the_property_only_one_writes()
    {
        var opts = options();
        var shape = shapeOf(opts, typeof(Deposited), typeof(Withdrawn));

        var deposited = testFor(shape, typeof(Deposited));
        var withdrawn = testFor(shape, typeof(Withdrawn));

        deposited.AbsentProperties.ShouldBe(["Reason"]);
        deposited.RequiredProperties.ShouldBeEmpty();
        withdrawn.RequiredProperties.ShouldBe(["Reason"]);

        var depositedRow = json(new Deposited(10), opts);
        var withdrawnRow = json(new Withdrawn(10, "rent"), opts);

        matches(deposited, depositedRow).ShouldBeTrue();
        matches(deposited, withdrawnRow).ShouldBeFalse();
        matches(withdrawn, withdrawnRow).ShouldBeTrue();
        matches(withdrawn, depositedRow).ShouldBeFalse();
    }

    [Fact]
    public void object_cases_with_the_same_properties_are_refused_naming_both()
    {
        var shape = shapeOf(options(), typeof(Deposited), typeof(SameShape));

        shape.TryGetTest(typeof(Deposited), out var test, out var refusal).ShouldBeFalse();
        test.ShouldBeNull();
        refusal.ShouldContain("SameShape");
        refusal.ShouldContain("Deposited");

        var ex = Should.Throw<UnionRefusedException>(() => testFor(shape, typeof(SameShape)));
        ex.Message.ShouldContain("Deposited can look exactly like a union_shape.SameShape");
        ex.Message.ShouldContain("Give the case types distinct property names");
    }

    [Theory]
    [InlineData(typeof(int), typeof(long), "Number")]
    [InlineData(typeof(string), typeof(Guid), "String")]
    [InlineData(typeof(List<int>), typeof(int[]), "Array")]
    [InlineData(typeof(Color), typeof(int), "Number")]
    public void primitive_cases_of_one_json_kind_are_refused(Type first, Type second, string kind)
    {
        var shape = shapeOf(options(), first, second);

        shape.TryGetTest(first, out _, out var refusal).ShouldBeFalse();
        refusal.ShouldContain($"are both written as a JSON {kind}");
        shape.TryGetTest(second, out _, out _).ShouldBeFalse();
    }

    [Fact]
    public void primitive_cases_of_different_json_kinds_are_told_apart_by_kind()
    {
        var shape = shapeOf(options(), typeof(int), typeof(string), typeof(bool), typeof(int[]), typeof(Deposited));

        shouldBeKindAlone(testFor(shape, typeof(int)), UnionCaseJsonKind.Number);
        shouldBeKindAlone(testFor(shape, typeof(string)), UnionCaseJsonKind.String);
        shouldBeKindAlone(testFor(shape, typeof(bool)), UnionCaseJsonKind.Boolean);
        shouldBeKindAlone(testFor(shape, typeof(int[])), UnionCaseJsonKind.Array);
        shouldBeKindAlone(testFor(shape, typeof(Deposited)), UnionCaseJsonKind.Object);
        shouldBeKindAlone(testFor(shape, typeof(int?)), UnionCaseJsonKind.Number);
    }

    [Fact]
    public void an_enum_written_as_a_string_is_a_string_case()
    {
        var shape = UnionShape.For(typeof(Payment), [typeof(Color), typeof(int)], options(), enumsAsStrings: true);

        testFor(shape, typeof(Color)).Kind.ShouldBe(UnionCaseJsonKind.String);
        testFor(shape, typeof(int)).Kind.ShouldBe(UnionCaseJsonKind.Number);
    }

    [Fact]
    public void a_nullable_property_under_when_writing_null_cannot_tell_cases_apart()
    {
        var opts = options(JsonIgnoreCondition.WhenWritingNull);
        var shape = shapeOf(opts, typeof(Deposited), typeof(MaybeWithdrawn));

        // A MaybeWithdrawn with a null Reason is stored as {"Amount":10}, exactly a Deposited
        json(new MaybeWithdrawn(10, null), opts).ShouldBe(json(new Deposited(10), opts));

        shape.TryGetTest(typeof(Deposited), out _, out var refusal).ShouldBeFalse();
        refusal.ShouldContain("nullable property can be left out");
        shape.TryGetTest(typeof(MaybeWithdrawn), out _, out _).ShouldBeFalse();
    }

    [Fact]
    public void a_property_declared_not_null_is_always_written_under_when_writing_null()
    {
        var opts = options(JsonIgnoreCondition.WhenWritingNull);
        var shape = shapeOf(opts, typeof(Deposited), typeof(Withdrawn));

        testFor(shape, typeof(Withdrawn)).RequiredProperties.ShouldBe(["Reason"]);
        testFor(shape, typeof(Deposited)).AbsentProperties.ShouldBe(["Reason"]);
    }

    [Fact]
    public void a_nullable_property_is_usable_when_nothing_is_left_out()
    {
        var opts = options();
        var shape = shapeOf(opts, typeof(Deposited), typeof(MaybeWithdrawn));

        var withdrawn = testFor(shape, typeof(MaybeWithdrawn));
        withdrawn.RequiredProperties.ShouldBe(["Reason"]);
        matches(withdrawn, json(new MaybeWithdrawn(10, null), opts)).ShouldBeTrue();
        matches(testFor(shape, typeof(Deposited)), json(new MaybeWithdrawn(10, null), opts)).ShouldBeFalse();
    }

    [Fact]
    public void renamed_properties_are_tested_by_their_serialized_names()
    {
        var opts = options();
        var shape = shapeOf(opts, typeof(Renamed), typeof(RenamedWithReason));

        var renamed = testFor(shape, typeof(Renamed));
        var withReason = testFor(shape, typeof(RenamedWithReason));

        renamed.AbsentProperties.ShouldBe(["why"]);
        withReason.RequiredProperties.ShouldBe(["why"]);
        matches(renamed, json(new Renamed(1), opts)).ShouldBeTrue();
        matches(renamed, json(new RenamedWithReason(1, "x"), opts)).ShouldBeFalse();
        matches(withReason, json(new RenamedWithReason(1, "x"), opts)).ShouldBeTrue();
    }

    [Fact]
    public void a_naming_policy_is_applied_to_the_property_names()
    {
        var opts = new JsonSerializerOptions { PropertyNamingPolicy = JsonNamingPolicy.CamelCase };
        var shape = shapeOf(opts, typeof(Deposited), typeof(Withdrawn));

        testFor(shape, typeof(Withdrawn)).RequiredProperties.ShouldBe(["reason"]);
    }

    [Fact]
    public void a_case_written_by_a_custom_converter_is_refused_with_every_case_beside_it()
    {
        var shape = shapeOf(options(), typeof(Money), typeof(int), typeof(Deposited));

        shape.TryGetTest(typeof(Money), out _, out var refusal).ShouldBeFalse();
        refusal.ShouldContain("written by a converter");

        // Nothing says what the converter writes, so it may look like either of the others
        shape.TryGetTest(typeof(int), out _, out var intRefusal).ShouldBeFalse();
        intRefusal.ShouldContain("Money");
        shape.TryGetTest(typeof(Deposited), out _, out _).ShouldBeFalse();
    }

    [Fact]
    public void a_converter_registered_in_the_options_counts_the_same_as_one_on_the_type()
    {
        var opts = options();
        opts.Converters.Add(new MoneyConverter());

        var shape = UnionShape.For(typeof(Payment), [typeof(Withdrawn), typeof(Money)], opts, false);

        shape.TryGetTest(typeof(Withdrawn), out _, out _).ShouldBeFalse();
    }

    [Fact]
    public void a_dictionary_case_has_no_fixed_properties_so_another_object_case_is_refused()
    {
        var shape = shapeOf(options(), typeof(Deposited), typeof(Dictionary<string, object>));

        shape.TryGetTest(typeof(Deposited), out _, out var refusal).ShouldBeFalse();
        refusal.ShouldContain("no fixed set of property names");
    }

    [Fact]
    public void a_case_that_gained_a_property_still_matches_rows_stored_before()
    {
        var opts = options();
        var shape = shapeOf(opts, typeof(DepositedWithNote), typeof(Withdrawn));

        var deposited = testFor(shape, typeof(DepositedWithNote));

        // Withdrawn always writes Reason, so absence rules it out and nothing more is required: marten#6329
        deposited.RequiredProperties.ShouldBeEmpty();
        deposited.AbsentProperties.ShouldBe(["Reason"]);

        matches(deposited, """{"Amount":10}""").ShouldBeTrue();
        matches(deposited, json(new DepositedWithNote(10, "tip"), opts)).ShouldBeTrue();
        matches(deposited, json(new Withdrawn(10, "rent"), opts)).ShouldBeFalse();

        // ⚠️ The other side of marten#6329: Withdrawn is told from today's Deposited by Note being absent, so it
        // requires nothing either, and a Deposited row stored before Note existed matches both tests. The stored
        // JSON cannot say which case such a row was; requiring Reason would instead hide Withdrawn rows from
        // before a property was added to Withdrawn. Pinned here so a change to the rule is a visible decision.
        var withdrawn = testFor(shape, typeof(Withdrawn));
        withdrawn.RequiredProperties.ShouldBeEmpty();
        withdrawn.AbsentProperties.ShouldBe(["Note"]);
        matches(withdrawn, """{"Amount":10}""").ShouldBeTrue();
        matches(withdrawn, json(new DepositedWithNote(10, "tip"), opts)).ShouldBeFalse();
    }

    [Fact]
    public void the_callers_options_are_never_made_read_only()
    {
        var opts = options();

        shapeOf(opts, typeof(Deposited), typeof(Withdrawn));

        opts.IsReadOnly.ShouldBeFalse();
        opts.WriteIndented = true; // still configurable
    }

    [Fact]
    public void read_only_options_are_used_as_they_are()
    {
        var opts = options();
        opts.MakeReadOnly(populateMissingResolver: true);

        testFor(shapeOf(opts, typeof(Deposited), typeof(Withdrawn)), typeof(Withdrawn))
            .RequiredProperties.ShouldBe(["Reason"]);
    }

    [Fact]
    public void a_type_that_is_not_a_case_is_refused_and_base_types_match_their_cases()
    {
        var shape = shapeOf(options(), typeof(Deposited), typeof(int));

        shape.TryGetTest(typeof(Withdrawn), out _, out var refusal).ShouldBeFalse();
        refusal.ShouldContain("is not one of the cases");
        Should.Throw<UnionRefusedException>(() => testFor(shape, typeof(Withdrawn)))
            .Message.ShouldContain("has to name one of its cases");

        shape.CasesMatching(typeof(object)).ShouldBe([typeof(Deposited), typeof(int)]);
        shape.CasesMatching(typeof(int?)).ShouldBe([typeof(int)]);
        shape.CasesMatching(typeof(string)).ShouldBeEmpty();
    }

    [Fact]
    public void a_single_object_case_is_recognised_by_kind_alone()
    {
        var shape = shapeOf(options(), typeof(Withdrawn), typeof(string));

        shouldBeKindAlone(testFor(shape, typeof(Withdrawn)), UnionCaseJsonKind.Object);
    }

#if NET11_0_OR_GREATER
    [System.Runtime.CompilerServices.Union]
    public struct Transaction: System.Runtime.CompilerServices.IUnion
    {
        public Transaction(Deposited deposited) => Value = deposited;
        public Transaction(Withdrawn withdrawn) => Value = withdrawn;
        public object? Value { get; }
    }

    [System.Runtime.CompilerServices.Union]
    public struct Outer: System.Runtime.CompilerServices.IUnion
    {
        public Outer(Transaction transaction) => Value = transaction;
        public Outer(bool flag) => Value = flag;
        public object? Value { get; }
    }

    [Fact]
    public void the_cases_of_a_union_type_come_from_its_constructors_and_the_shape_is_cached()
    {
        var opts = options();
        var shape = UnionShape.For(typeof(Transaction), opts, enumsAsStrings: false);

        shape.CaseTypes.ShouldBe([typeof(Deposited), typeof(Withdrawn)]);
        testFor(shape, typeof(Withdrawn)).RequiredProperties.ShouldBe(["Reason"]);

        UnionShape.For(typeof(Transaction), opts, enumsAsStrings: false).ShouldBeSameAs(shape);
        UnionShape.For(typeof(Transaction), opts, enumsAsStrings: true).ShouldNotBeSameAs(shape);
        opts.IsReadOnly.ShouldBeFalse();
    }

    [Fact]
    public void a_nested_union_case_is_refused_and_so_is_every_case_beside_it()
    {
        var shape = UnionShape.For(typeof(Outer), options(), enumsAsStrings: false);

        shape.TryGetTest(typeof(Transaction), out _, out var refusal).ShouldBeFalse();
        refusal.ShouldContain("is itself a union");
        shape.TryGetTest(typeof(bool), out _, out _).ShouldBeFalse();
    }
#endif
}
