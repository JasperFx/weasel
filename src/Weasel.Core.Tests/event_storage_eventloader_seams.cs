using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using JasperFx.Core.Exceptions;
using JasperFx.Events;
using JasperFx.Events.Aggregation;
using JasperFx.Events.Daemon;
using JasperFx.Events.Projections;
using JasperFx.Events.Upcasting;
using Microsoft.Data.Sqlite;
using NSubstitute;
using Shouldly;
using Weasel.Storage;
using Xunit;
using SqliteCommandBuilder = Weasel.Sqlite.CommandBuilder;

namespace Weasel.Core.Tests;

/// <summary>
/// weasel#743: the allow list's upcast sources and framework markers, the shared row reader, and the
/// per-event Quick append base with metadata binders.
/// </summary>
public class event_storage_eventloader_seams
{
    public sealed record OrderPlacedV1(string Sku);
    public sealed record OrderPlaced(string Sku, int Quantity);
    public sealed record OrderShipped(string Sku);
    public interface IOrderEvent;
    public abstract record OrderEventBase;
    public sealed record OrderCancelled(string Sku): OrderEventBase, IOrderEvent;
    public sealed record Unrelated(string Name);
    public sealed class OrderAggregate;

    /// <summary>Alias = the CLR type's simple name, snake-free; enough for these tests.</summary>
    private sealed class NameRegistry: EventRegistry
    {
        public override IEventType EventMappingFor(Type eventType)
        {
            var data = (IEventType)Activator.CreateInstance(typeof(EventTypeData<>).MakeGenericType(eventType))!;
            var property = data.GetType();
            property.GetProperty(nameof(IEventType.EventTypeName))!.SetValue(data, AliasOf(eventType));
            property.GetProperty(nameof(IEventType.DotNetTypeName))!.SetValue(data, eventType.AssemblyQualifiedName);
            return data;
        }

        public static string AliasOf(Type type) => type.IsGenericType
            ? type.Name[..type.Name.IndexOf('`')] + "_" + type.GetGenericArguments()[0].Name
            : type.Name;
    }

    private static NameRegistry RegistryWithUpcaster()
    {
        var registry = new NameRegistry();
        registry.Upcasters.Upcast<OrderPlacedV1, OrderPlaced>("order_placed_v1", old => new OrderPlaced(old.Sku, 1));
        return registry;
    }

    // ------------------------------------------------------------------------------------------
    // EventTypeAllowList
    // ------------------------------------------------------------------------------------------

    [Fact]
    public void an_upcast_source_of_an_allowed_type_is_on_the_list()
    {
        var list = EventTypeAllowList.For(RegistryWithUpcaster(), [typeof(OrderPlaced)]);

        list.Aliases.ShouldBe(["OrderPlaced"]);
        list.UpcastSourceAliases.ShouldBe(["order_placed_v1"]);
        list.AliasesIncludingUpcastSources.ShouldBe(["OrderPlaced", "order_placed_v1"]);

        // A source has no CLR type to name, so it never lands in the dotnet_type list.
        list.DotNetTypeNames.ShouldBe([typeof(OrderPlaced).AssemblyQualifiedName!]);
    }

    [Fact]
    public void an_upcast_source_that_is_also_a_declared_alias_stays_on_the_upcast_list()
    {
        // weasel#851: "same event name, new shape". The upcaster reads rows stored under the new type's
        // own alias, written when that alias belonged to an older CLR type. Up to #851 the source was
        // dropped here for already being in Aliases. A type-column dialect did not notice, but a
        // dotnet_type dialect renders `dotnet_type in (DotNetTypeNames) or type in (UpcastSourceAliases)`,
        // and the old rows' dotnet_type is OrderPlacedV1's, so they matched neither disjunct.
        var registry = new NameRegistry();
        registry.Upcasters.Upcast<OrderPlacedV1, OrderPlaced>("OrderPlaced", old => new OrderPlaced(old.Sku, 1));

        var list = EventTypeAllowList.For(registry, [typeof(OrderPlaced), typeof(OrderShipped)]);

        list.Aliases.ShouldBe(["OrderPlaced", "OrderShipped"]);
        list.UpcastSourceAliases.ShouldBe(["OrderPlaced"]);

        // The type-column list still names each alias once, so its IN list is what it always was.
        list.AliasesIncludingUpcastSources.ShouldBe(["OrderPlaced", "OrderShipped"]);

        // The old CLR type is never on the dotnet_type list; the second disjunct is the only way in.
        list.DotNetTypeNames.ShouldNotContain(typeof(OrderPlacedV1).AssemblyQualifiedName!);
    }

    [Fact]
    public void a_shared_source_and_a_renamed_source_are_both_kept_and_listed_once_for_the_type_column()
    {
        var registry = new NameRegistry();
        registry.Upcasters.Upcast<OrderPlacedV1, OrderPlaced>("OrderPlaced", old => new OrderPlaced(old.Sku, 1));
        registry.Upcasters.Upcast<OrderPlacedV1, OrderPlaced>("order_placed_v1", old => new OrderPlaced(old.Sku, 1));

        var list = EventTypeAllowList.For(registry, [typeof(OrderPlaced)]);

        list.UpcastSourceAliases.ShouldBe(["OrderPlaced", "order_placed_v1"], ignoreOrder: true);
        list.AliasesIncludingUpcastSources.ShouldBe(["OrderPlaced", "order_placed_v1"]);
        list.AliasesIncludingUpcastSources.ShouldBeUnique();
    }

    [Fact]
    public void an_upcast_source_of_a_type_the_shard_does_not_read_is_not()
    {
        var list = EventTypeAllowList.For(RegistryWithUpcaster(), [typeof(OrderShipped)]);

        list.UpcastSourceAliases.ShouldBeEmpty();
        list.AliasesIncludingUpcastSources.ShouldBe(["OrderShipped"]);
    }

    [Fact]
    public void no_upcasters_leaves_the_list_as_it_was()
    {
        var list = EventTypeAllowList.For(new NameRegistry(), [typeof(OrderPlaced)]);

        list.UpcastSourceAliases.ShouldBeEmpty();
        list.AliasesIncludingUpcastSources.ShouldBeSameAs(list.Aliases);
    }

    [Fact]
    public void upcast_sources_never_turn_an_unfiltered_shard_into_a_filtered_one()
    {
        var list = EventTypeAllowList.For(RegistryWithUpcaster(), (EventFilterable?)null);

        list.IsEmpty.ShouldBeTrue();
        list.UpcastSourceAliases.ShouldBeEmpty();
    }

    [Fact]
    public void a_single_stream_aggregate_projection_also_reads_archived_and_compacted()
    {
        var projection = Projection(AggregationScope.SingleStream, typeof(OrderPlaced));

        var list = EventTypeAllowList.For(new NameRegistry(), projection);

        list.Aliases.ShouldBe(["OrderPlaced", "Archived", "Compacted_OrderAggregate"]);
        list.DotNetTypeNames.ShouldContain(typeof(Compacted<OrderAggregate>).AssemblyQualifiedName!);
    }

    [Fact]
    public void the_markers_are_not_added_twice_when_upstream_already_declared_them()
    {
        var projection = Projection(AggregationScope.SingleStream, typeof(OrderPlaced), typeof(Archived),
            typeof(Compacted<OrderAggregate>));

        var list = EventTypeAllowList.For(new NameRegistry(), projection);

        list.Aliases.ShouldBe(["OrderPlaced", "Archived", "Compacted_OrderAggregate"]);
    }

    [Fact]
    public void a_multi_stream_projection_gets_no_markers()
    {
        var projection = Projection(AggregationScope.MultiStream, typeof(OrderPlaced));

        EventTypeAllowList.For(new NameRegistry(), projection).Aliases.ShouldBe(["OrderPlaced"]);
    }

    [Fact]
    public void a_plain_filterable_gets_no_markers()
    {
        var filterable = new EventFilterable();
        filterable.IncludeType<OrderPlaced>();

        EventTypeAllowList.FrameworkMarkerTypes(filterable).ShouldBeEmpty();
        EventTypeAllowList.For(new NameRegistry(), filterable).Aliases.ShouldBe(["OrderPlaced"]);
    }

    [Fact]
    public void an_unfiltered_single_stream_projection_stays_unfiltered()
    {
        var projection = Projection(AggregationScope.SingleStream);

        EventTypeAllowList.For(new NameRegistry(), projection).IsEmpty.ShouldBeTrue();
    }

    // weasel#845: a stored row carries its concrete type, so an alias for an interface or abstract
    // type matches nothing, and filtering on it drops every event that implements it.

    [Fact]
    public void a_subscription_including_an_interface_reads_everything()
    {
        var filterable = new EventFilterable();
        filterable.IncludeType<OrderPlaced>();
        filterable.IncludeType<IOrderEvent>();

        var list = EventTypeAllowList.For(new NameRegistry(), filterable);

        list.ShouldBeSameAs(EventTypeAllowList.All);
        list.IsEmpty.ShouldBeTrue();
    }

    [Fact]
    public void a_projection_applying_an_abstract_type_reads_everything()
    {
        // Apply(OrderEventBase e) puts the abstract type in IncludedEventTypes. The markers a
        // single-stream projection adds do not turn it back into a filter.
        var projection = Projection(AggregationScope.SingleStream, typeof(OrderPlaced), typeof(OrderEventBase));

        EventTypeAllowList.For(new NameRegistry(), projection).ShouldBeSameAs(EventTypeAllowList.All);
    }

    [Theory]
    [InlineData(typeof(IOrderEvent))]
    [InlineData(typeof(OrderEventBase))]
    [InlineData(typeof(object))]
    public void an_explicit_list_with_a_type_no_row_can_carry_reads_everything(Type type)
    {
        EventTypeAllowList.CannotBeAStoredType(type).ShouldBeTrue();
        EventTypeAllowList.For(new NameRegistry(), [typeof(OrderPlaced), type]).ShouldBeSameAs(EventTypeAllowList.All);
    }

    [Fact]
    public void concrete_types_still_filter()
    {
        EventTypeAllowList.CannotBeAStoredType(typeof(OrderCancelled)).ShouldBeFalse();

        var list = EventTypeAllowList.For(new NameRegistry(), [typeof(OrderPlaced), typeof(OrderCancelled)]);

        list.Aliases.ShouldBe(["OrderPlaced", "OrderCancelled"]);
    }

    private static EventFilterable Projection(AggregationScope scope, params Type[] eventTypes)
    {
        var projection = Substitute.For<EventFilterable, IAggregateProjection>();
        ((IAggregateProjection)projection).Scope.Returns(scope);
        ((IAggregateProjection)projection).AggregateType.Returns(typeof(OrderAggregate));

        foreach (var type in eventTypes)
        {
            projection.IncludedEventTypes.Add(type);
        }

        return projection;
    }

    // ------------------------------------------------------------------------------------------
    // EventRowReaderBase
    // ------------------------------------------------------------------------------------------

    private static async Task<T> WithRowAsync<T>(string type, string? dotNetType, string json,
        Func<DbDataReader, Task<T>> read)
    {
        await using var conn = new SqliteConnection("Data Source=:memory:");
        await conn.OpenAsync();

        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            select 7 as seq_id, @id as id, @stream as stream_id, 3 as version, @json as data,
                   @type as type, @dotnet as dotnet_type, 'tenant-a' as tenant_id, 1 as is_archived,
                   'corr-1' as correlation_id
            """;
        cmd.Parameters.AddWithValue("@id", EventId.ToString());
        cmd.Parameters.AddWithValue("@stream", StreamId.ToString());
        cmd.Parameters.AddWithValue("@json", json);
        cmd.Parameters.AddWithValue("@type", type);
        cmd.Parameters.AddWithValue("@dotnet", (object?)dotNetType ?? DBNull.Value);

        await using var reader = await cmd.ExecuteReaderAsync();
        (await reader.ReadAsync()).ShouldBeTrue();
        return await read(reader);
    }

    private static readonly Guid EventId = Guid.NewGuid();
    private static readonly Guid StreamId = Guid.NewGuid();

    private sealed class TestRowReader(EventRegistry registry): EventRowReaderBase(registry)
    {
        public EventRow Row(DbDataReader reader) => ReadRow(reader);

        protected override EventRow ReadRow(DbDataReader reader) => new()
        {
            Sequence = reader.GetInt64(0),
            Id = Guid.Parse(reader.GetString(1)),
            StreamId = Guid.Parse(reader.GetString(2)),
            Version = reader.GetInt64(3),
            Json = reader.GetString(4),
            EventTypeName = reader.GetString(5),
            DotNetTypeName = reader.IsDBNull(6) ? null : reader.GetString(6),
            Timestamp = DateTimeOffset.UnixEpoch,
            TenantId = reader.GetString(7),
            IsArchived = reader.GetInt64(8) == 1
        };

        protected override IUpcastPayload CreateUpcastPayload(EventRow row) => new JsonPayload(row.Json!);

        protected override object DeserializeData(Type eventType, EventRow row)
            => JsonSerializer.Deserialize(row.Json!, eventType)!;

        protected override void ReadMetadata(DbDataReader reader, IEvent @event)
            => @event.CorrelationId = reader.GetString(9);
    }

    private sealed class JsonPayload(string json): IUpcastPayload
    {
        public T As<T>() where T : notnull => JsonSerializer.Deserialize<T>(json)!;

        public ValueTask<T> AsAsync<T>(CancellationToken token) where T : notnull => new(As<T>());

        public JsonDocument AsJsonDocument() => JsonDocument.Parse(json);

        public ValueTask<JsonDocument> AsJsonDocumentAsync(CancellationToken token) => new(AsJsonDocument());
    }

    [Fact]
    public async Task the_row_reader_hydrates_and_stamps_the_row()
    {
        var @event = await WithRowAsync("OrderPlaced", typeof(OrderPlaced).AssemblyQualifiedName,
            """{"Sku":"abc","Quantity":2}""",
            r => new TestRowReader(new NameRegistry()).ReadAsync(r, CancellationToken.None).AsTask());

        @event.ShouldNotBeNull();
        @event.Data.ShouldBe(new OrderPlaced("abc", 2));
        @event.Id.ShouldBe(EventId);
        @event.StreamId.ShouldBe(StreamId);
        @event.Sequence.ShouldBe(7);
        @event.Version.ShouldBe(3);
        @event.TenantId.ShouldBe("tenant-a");
        @event.EventTypeName.ShouldBe("OrderPlaced");
        @event.IsArchived.ShouldBeTrue();
        @event.CorrelationId.ShouldBe("corr-1");
    }

    [Fact]
    public async Task the_row_reader_upcasts_before_it_trusts_the_stored_dotnet_type()
    {
        // The legacy row's old CLR type still resolves. Upcast-first is what keeps that hint from
        // shadowing the registered transformation (marten#4680).
        var registry = RegistryWithUpcaster();

        var asyncEvent = await WithRowAsync("order_placed_v1", typeof(OrderPlacedV1).AssemblyQualifiedName,
            """{"Sku":"old"}""", r => new TestRowReader(registry).ReadAsync(r, CancellationToken.None).AsTask());
        var syncEvent = await WithRowAsync("order_placed_v1", typeof(OrderPlacedV1).AssemblyQualifiedName,
            """{"Sku":"old"}""", r => Task.FromResult(new TestRowReader(registry).Read(r)));

        asyncEvent!.Data.ShouldBe(new OrderPlaced("old", 1));
        syncEvent!.Data.ShouldBe(new OrderPlaced("old", 1));

        // Both stored names are preserved as stored, as Polecat's loader does: the alias and the
        // dotnet_type describe the ROW, while Data is the upcast target.
        asyncEvent.EventTypeName.ShouldBe("order_placed_v1");
        asyncEvent.DotNetTypeName.ShouldBe(typeof(OrderPlacedV1).AssemblyQualifiedName);
    }

    [Fact]
    public async Task an_unresolvable_type_reads_as_null_and_leaves_the_policy_to_the_caller()
    {
        var @event = await WithRowAsync("ghost", "Nowhere.Ghost, Nowhere", "{}",
            r => new TestRowReader(new NameRegistry()).ReadAsync(r, CancellationToken.None).AsTask());

        @event.ShouldBeNull();
    }

    [Fact]
    public async Task an_unreadable_body_is_classified_as_a_serialization_failure()
    {
        var ex = await Should.ThrowAsync<EventDeserializationFailureException>(() => WithRowAsync(
            "OrderPlaced", typeof(OrderPlaced).AssemblyQualifiedName, "not json",
            r => new TestRowReader(new NameRegistry()).ReadAsync(r, CancellationToken.None).AsTask()));

        ex.Sequence.ShouldBe(7);
        EventLoaderBase.Classify(ex).ShouldBe(ShardFailureCategory.EventSerialization);
    }

    [Fact]
    public async Task an_upcast_that_throws_is_a_serialization_failure_too()
    {
        var registry = new NameRegistry();
        registry.Upcasters.Upcast<OrderPlacedV1, OrderPlaced>("order_placed_v1",
            _ => throw new InvalidOperationException("bad shape"));

        var ex = await Should.ThrowAsync<EventDeserializationFailureException>(() => WithRowAsync(
            "order_placed_v1", null, """{"Sku":"old"}""",
            r => new TestRowReader(registry).ReadAsync(r, CancellationToken.None).AsTask()));

        EventLoaderBase.Classify(ex).ShouldBe(ShardFailureCategory.EventSerialization);
    }

    /// <summary>
    /// Resolves by the stored alias first, as Marten and Polecat do: a type moved to another namespace
    /// keeps its alias, and its old CLR type, still loaded, would otherwise win through dotnet_type.
    /// </summary>
    private sealed class AliasFirstRowReader(EventRegistry registry): EventRowReaderBase(registry)
    {
        private readonly TestRowReader _inner = new(registry);

        protected override EventRow ReadRow(DbDataReader reader) => _inner.Row(reader);
        protected override IUpcastPayload CreateUpcastPayload(EventRow row) => new JsonPayload(row.Json!);
        protected override object DeserializeData(Type eventType, EventRow row)
            => JsonSerializer.Deserialize(row.Json!, eventType)!;

        protected override IEventType? ResolveEventMapping(in EventRow row)
            => row.EventTypeName == nameof(OrderPlaced) ? Registry.EventMappingFor(typeof(OrderPlaced)) : base.ResolveEventMapping(row);
    }

    /// <summary>
    /// Leaves the body on the reader and reads it in the reader overload, as a store reading binary
    /// bodies into a pooled buffer does. The "body" here is the JSON column, read off the reader.
    /// </summary>
    private sealed class BodyOnReaderRowReader(EventRegistry registry, bool overridesReaderOverload)
        : EventRowReaderBase(registry)
    {
        private readonly TestRowReader _inner = new(registry);

        public int ReaderOverloadCalls { get; private set; }

        protected override EventRow ReadRow(DbDataReader reader)
            => _inner.Row(reader) with { BinaryDataOnReader = true };

        protected override IUpcastPayload CreateUpcastPayload(EventRow row) => new JsonPayload(row.Json!);

        protected override object DeserializeData(Type eventType, EventRow row)
            => throw new InvalidOperationException("The reader overload should have been called.");

        protected override object DeserializeData(Type eventType, EventRow row, DbDataReader reader)
        {
            if (!overridesReaderOverload) return base.DeserializeData(eventType, row, reader);

            ReaderOverloadCalls++;
            row.BinaryData.ShouldBeNull();
            return JsonSerializer.Deserialize(reader.GetString(4), eventType)!;
        }
    }

    private sealed class ThrowingRowReader(EventRegistry registry, Exception failure): EventRowReaderBase(registry)
    {
        protected override EventRow ReadRow(DbDataReader reader) => throw failure;
        protected override IUpcastPayload CreateUpcastPayload(EventRow row) => throw new NotSupportedException();
        protected override object DeserializeData(Type eventType, EventRow row) => throw new NotSupportedException();
    }

    [Fact]
    public async Task a_store_can_resolve_by_the_stored_alias_before_the_dotnet_type()
    {
        // The row's dotnet_type still resolves, to the old type; the alias names the current one.
        const string json = """{"Sku":"abc","Quantity":2}""";
        var oldType = typeof(OrderPlacedV1).AssemblyQualifiedName;

        var byDefault = await WithRowAsync(nameof(OrderPlaced), oldType, json,
            r => new TestRowReader(new NameRegistry()).ReadAsync(r, CancellationToken.None).AsTask());
        var byAlias = await WithRowAsync(nameof(OrderPlaced), oldType, json,
            r => new AliasFirstRowReader(new NameRegistry()).ReadAsync(r, CancellationToken.None).AsTask());
        var byAliasSync = await WithRowAsync(nameof(OrderPlaced), oldType, json,
            r => Task.FromResult(new AliasFirstRowReader(new NameRegistry()).Read(r)));

        // The default is unchanged: the stored .NET type name alone.
        byDefault!.Data.ShouldBe(new OrderPlacedV1("abc"));

        byAlias!.Data.ShouldBe(new OrderPlaced("abc", 2));
        byAliasSync!.Data.ShouldBe(new OrderPlaced("abc", 2));
    }

    [Fact]
    public async Task a_row_can_leave_its_binary_body_on_the_reader()
    {
        var reader = new BodyOnReaderRowReader(new NameRegistry(), overridesReaderOverload: true);

        var asyncEvent = await WithRowAsync(nameof(OrderPlaced), typeof(OrderPlaced).AssemblyQualifiedName,
            """{"Sku":"abc","Quantity":2}""", r => reader.ReadAsync(r, CancellationToken.None).AsTask());
        var syncEvent = await WithRowAsync(nameof(OrderPlaced), typeof(OrderPlaced).AssemblyQualifiedName,
            """{"Sku":"abc","Quantity":2}""", r => Task.FromResult(reader.Read(r)));

        asyncEvent!.Data.ShouldBe(new OrderPlaced("abc", 2));
        syncEvent!.Data.ShouldBe(new OrderPlaced("abc", 2));
        reader.ReaderOverloadCalls.ShouldBe(2);
    }

    [Fact]
    public async Task a_binary_body_left_on_the_reader_is_not_upcast()
    {
        // Only a JSON body can be upcast, whether or not a binary one was copied out of the reader.
        var reader = new BodyOnReaderRowReader(RegistryWithUpcaster(), overridesReaderOverload: true);

        var @event = await WithRowAsync("order_placed_v1", typeof(OrderPlacedV1).AssemblyQualifiedName,
            """{"Sku":"old"}""", r => reader.ReadAsync(r, CancellationToken.None).AsTask());

        @event!.Data.ShouldBe(new OrderPlacedV1("old"));
        reader.ReaderOverloadCalls.ShouldBe(1);
    }

    [Fact]
    public async Task a_body_left_on_the_reader_with_nothing_to_read_it_is_a_store_mistake_not_an_unreadable_event()
    {
        // Reported as EventDeserializationFailureException, a shard configured to skip serialization
        // errors would skip every binary event without a word.
        var reader = new BodyOnReaderRowReader(new NameRegistry(), overridesReaderOverload: false);

        var asyncFailure = await Should.ThrowAsync<InvalidOperationException>(() => WithRowAsync(nameof(OrderPlaced),
            typeof(OrderPlaced).AssemblyQualifiedName, "{}", r => reader.ReadAsync(r, CancellationToken.None).AsTask()));
        var syncFailure = await Should.ThrowAsync<InvalidOperationException>(() => WithRowAsync(nameof(OrderPlaced),
            typeof(OrderPlaced).AssemblyQualifiedName, "{}", r => Task.FromResult(reader.Read(r))));

        asyncFailure.ShouldNotBeOfType<EventDeserializationFailureException>();
        asyncFailure.Message.ShouldContain(nameof(EventRow.BinaryDataOnReader));
        syncFailure.ShouldNotBeOfType<EventDeserializationFailureException>();
    }

    // CA2012: these two inspect the ValueTask's state, then consume it exactly once.
#pragma warning disable CA2012
    [Fact]
    public async Task a_row_with_no_upcast_completes_without_awaiting()
    {
        var pending = await WithRowAsync(nameof(OrderPlaced), typeof(OrderPlaced).AssemblyQualifiedName,
            """{"Sku":"abc","Quantity":2}""",
            r => Task.FromResult(new TestRowReader(new NameRegistry()).ReadAsync(r, CancellationToken.None)));

        pending.IsCompletedSuccessfully.ShouldBeTrue();
        (await pending)!.Data.ShouldBe(new OrderPlaced("abc", 2));
    }

    [Fact]
    public async Task a_failure_reading_the_row_surfaces_through_the_task_not_the_call()
    {
        var faulted = await WithRowAsync(nameof(OrderPlaced), null, "{}",
            r => Task.FromResult(new ThrowingRowReader(new NameRegistry(), new FormatException("bad row"))
                .ReadAsync(r, CancellationToken.None)));
        faulted.IsFaulted.ShouldBeTrue();
        await Should.ThrowAsync<FormatException>(() => faulted.AsTask());

        // An OperationCanceledException cancels the task rather than faulting it, as an async method's does.
        var canceled = await WithRowAsync(nameof(OrderPlaced), null, "{}",
            r => Task.FromResult(new ThrowingRowReader(new NameRegistry(), new OperationCanceledException())
                .ReadAsync(r, CancellationToken.None)));
        canceled.IsCanceled.ShouldBeTrue();
    }

#pragma warning restore CA2012

    // ------------------------------------------------------------------------------------------
    // PerEventQuickAppendOperationBase
    // ------------------------------------------------------------------------------------------

    private sealed class LiteralBinder(string column, string valueSql): IEventMetadataBinder
    {
        public string ColumnName => column;
        public string ValueSql => valueSql;

        public void Bind(IGroupedParameterBuilder pb, StreamAction stream, IEvent @event, IStorageSession session)
            => throw new InvalidOperationException("A server-side literal binds nothing.");
    }

    private sealed class CorrelationBinder: IEventMetadataBinder
    {
        public string ColumnName => "correlation_id";
        public string ValueSql => "?";

        public void Bind(IGroupedParameterBuilder pb, StreamAction stream, IEvent @event, IStorageSession session)
            => pb.AppendParameter(@event.CorrelationId);
    }

    /// <summary>A SQLite-shaped store: re-selects the rows it wrote, as Fisher does.</summary>
    private sealed class SqliteQuickAppend(StreamAction stream, IEventMetadataBinder[] binders)
        : PerEventQuickAppendOperationBase(stream, binders)
    {
        private const string CoreColumns = "stream_id, version, type";

        protected override void WriteInsertStream(ICommandBuilder builder, IStorageSession session)
        {
            builder.Append("insert into streams (id, version) values (");
            builder.AppendParameter(Stream.Id.ToString());
            builder.Append(", ");
            builder.AppendParameter(Stream.Events[^1].Version);
            builder.Append(");");
        }

        protected override void WriteUpdateStreamVersion(ICommandBuilder builder, IStorageSession session)
        {
            builder.Append("update streams set version = ");
            builder.AppendParameter(Stream.Events[^1].Version);
            builder.Append(" where id = ");
            builder.AppendParameter(Stream.Id.ToString());
            builder.Append(";");
        }

        protected override void WriteEventInsertPrefix(ICommandBuilder builder, IEvent @event, int ordinal)
        {
            builder.Append("insert into events (");
            builder.Append(ComposeColumnList(CoreColumns, MetadataBinders));
            builder.Append(") values (");
        }

        protected override void WriteCoreValues(ICommandBuilder builder, IEvent @event, IStorageSession session)
        {
            builder.AppendParameter(Stream.Id.ToString());
            builder.Append(", ");
            builder.AppendParameter(@event.Version);
            builder.Append(", ");
            builder.AppendParameter(@event.EventTypeName);
        }

        protected override void WriteSequenceReadback(ICommandBuilder builder, IStorageSession session)
        {
            builder.Append("select seq_id from events where stream_id = ");
            builder.AppendParameter(Stream.Id.ToString());
            builder.Append(" order by version;");
        }

        protected override Exception? TransformInsertStreamException(Exception original)
            => original is SqliteException { SqliteExtendedErrorCode: 1555 }
                ? new ExistingStreamIdCollisionException(Stream.Id, null)
                : null;
    }

    private static StreamAction StreamOf(Guid id, long firstVersion, params string[] types)
    {
        var events = types.Select((type, i) => (IEvent)new Event<OrderShipped>(new OrderShipped(type))
        {
            Version = firstVersion + i, EventTypeName = type, CorrelationId = $"corr-{type}"
        }).ToArray();

        return StreamAction.Start(id, events);
    }

    private static async Task<SqliteConnection> EventsDatabaseAsync()
    {
        var conn = new SqliteConnection("Data Source=:memory:");
        await conn.OpenAsync();

        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            create table streams (id text primary key, version integer);
            create table events (seq_id integer primary key autoincrement, stream_id text, version integer,
                                 type text, correlation_id text, source text);
            insert into events (stream_id, version, type) values ('someone-else', 1, 'noise');
            """;
        await cmd.ExecuteNonQueryAsync();
        return conn;
    }

    private static async Task ExecuteAsync(SqliteConnection conn, PerEventQuickAppendOperationBase operation)
    {
        var builder = new SqliteCommandBuilder();
        operation.ConfigureCommand(builder, Substitute.For<IStorageSession>());

        await using var cmd = builder.Compile();
        cmd.Connection = conn;

        await using var reader = await cmd.ExecuteReaderAsync();
        await operation.PostprocessAsync(reader, new List<Exception>(), CancellationToken.None);
    }

    [Fact]
    public async Task the_binders_fill_their_columns_in_order_and_the_sequences_come_back()
    {
        await using var conn = await EventsDatabaseAsync();
        var stream = StreamOf(Guid.NewGuid(), 1, "a", "b", "c");
        var operation = new SqliteQuickAppend(stream,
            [new CorrelationBinder(), new LiteralBinder("source", "'server'")]);

        await ExecuteAsync(conn, operation);

        stream.Events.Select(x => x.Sequence).ShouldBe([2L, 3L, 4L]);

        await using var cmd = conn.CreateCommand();
        cmd.CommandText = "select type, correlation_id, source from events where seq_id > 1 order by seq_id";
        await using var reader = await cmd.ExecuteReaderAsync();

        var rows = new List<string>();
        while (await reader.ReadAsync())
        {
            rows.Add($"{reader.GetString(0)}|{reader.GetString(1)}|{reader.GetString(2)}");
        }

        rows.ShouldBe(["a|corr-a|server", "b|corr-b|server", "c|corr-c|server"]);
    }

    [Fact]
    public async Task the_update_mode_bumps_the_existing_stream_row()
    {
        await using var conn = await EventsDatabaseAsync();
        var id = Guid.NewGuid();

        await ExecuteAsync(conn, new SqliteQuickAppend(StreamOf(id, 1, "a"), []));
        await ExecuteAsync(conn, new SqliteQuickAppend(StreamOf(id, 2, "b", "c"), []) { Mode = StreamRowWrite.Update });

        await using var cmd = conn.CreateCommand();
        cmd.CommandText = "select version from streams";
        (await cmd.ExecuteScalarAsync()).ShouldBe(3L);
    }

    [Fact]
    public void the_column_list_follows_the_binder_order()
    {
        PerEventQuickAppendOperationBase.ComposeColumnList("id, version",
                [new CorrelationBinder(), new LiteralBinder("source", "'x'")])
            .ShouldBe("id, version, correlation_id, source");
    }

    [Fact]
    public async Task only_a_stream_insert_is_offered_to_the_collision_transform()
    {
        await using var conn = await EventsDatabaseAsync();
        var id = Guid.NewGuid();
        await ExecuteAsync(conn, new SqliteQuickAppend(StreamOf(id, 1, "a"), []));

        var duplicate = new SqliteQuickAppend(StreamOf(id, 1, "a"), []);
        var ex = await Should.ThrowAsync<SqliteException>(() => ExecuteAsync(conn, duplicate));

        duplicate.ShouldBeAssignableTo<IExceptionTransform>();
        duplicate.TryTransform(ex, out var transformed).ShouldBeTrue();
        transformed.ShouldBeOfType<ExistingStreamIdCollisionException>();

        duplicate.Mode = StreamRowWrite.Update;
        duplicate.TryTransform(ex, out _).ShouldBeFalse();
    }
}
