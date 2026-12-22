using System;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;
using JasperFx;
using Shouldly;
using Xunit;

namespace Weasel.Core.Tests;

/// <summary>
///     weasel#956: <see cref="BinaryDocumentTypeInfoResolver" />, lifted from the identical copies in Marten
///     (marten#6351), Polecat (polecat#1244) and Fisher (fisher#784), and <see cref="SystemTextJsonSerializer" />
///     wrapping its resolver in it, so <see cref="IBinaryDocument.BinaryData" /> never reaches the JSON.
/// </summary>
public class binary_document_type_info_resolver
{
    private static BinaryFile file() => new() { Id = Guid.NewGuid(), Name = "report.pdf", BinaryData = [1, 2, 3] };

    // ------------------------------------------------------------------------------------------
    // The resolver on its own
    // ------------------------------------------------------------------------------------------

    [Fact]
    public void wrap_is_idempotent()
    {
        var wrapped = BinaryDocumentTypeInfoResolver.Wrap(new DefaultJsonTypeInfoResolver());

        BinaryDocumentTypeInfoResolver.Wrap(wrapped).ShouldBeSameAs(wrapped);
    }

    [Fact]
    public void wrap_keeps_the_resolver_it_was_given_as_the_inner_one()
    {
        var inner = new DefaultJsonTypeInfoResolver();

        BinaryDocumentTypeInfoResolver.Wrap(inner)
            .ShouldBeOfType<BinaryDocumentTypeInfoResolver>()
            .Inner.ShouldBeSameAs(inner);
    }

    [Fact]
    public void wrap_turns_no_resolver_into_a_wrapped_reflection_resolver_where_reflection_is_on()
    {
        // Test hosts run with reflection on, as System.Text.Json's own fallback would
        JsonSerializer.IsReflectionEnabledByDefault.ShouldBeTrue();

        BinaryDocumentTypeInfoResolver.Wrap(null)
            .ShouldBeOfType<BinaryDocumentTypeInfoResolver>()
            .Inner.ShouldBeOfType<DefaultJsonTypeInfoResolver>();
    }

    [Theory]
    [InlineData(null)]
    [InlineData("camel")]
    [InlineData("snake")]
    public void the_payload_is_left_out_whatever_the_naming_policy(string? policy)
    {
        var options = new JsonSerializerOptions
        {
            PropertyNamingPolicy = policy switch
            {
                "camel" => JsonNamingPolicy.CamelCase,
                "snake" => JsonNamingPolicy.SnakeCaseLower,
                _ => null
            }
        };
        BinaryDocumentTypeInfoResolver.ExcludeFrom(options);

        var json = JsonSerializer.Serialize(file(), options);

        json.ShouldNotContain("BinaryData", Case.Insensitive);
        json.ShouldNotContain("binary_data");
        json.ShouldContain("report.pdf");
    }

    [Fact]
    public void the_payload_in_json_is_ignored_on_the_way_in()
    {
        var options = new JsonSerializerOptions();
        BinaryDocumentTypeInfoResolver.ExcludeFrom(options);

        var read = JsonSerializer.Deserialize<BinaryFile>("""{"Name":"x","BinaryData":"AQID"}""", options)!;

        read.Name.ShouldBe("x");
        read.BinaryData.ShouldBeNull();
    }

    [Fact]
    public void another_byte_array_member_stays_in_the_json()
    {
        var options = new JsonSerializerOptions();
        BinaryDocumentTypeInfoResolver.ExcludeFrom(options);

        var json = JsonSerializer.Serialize(new BinaryFileWithThumbnail { Thumbnail = [9], BinaryData = [1] }, options);

        json.ShouldContain("Thumbnail");
        json.ShouldNotContain("BinaryData");
    }

    [Fact]
    public void a_type_that_is_not_a_binary_document_keeps_a_member_named_binary_data()
    {
        var options = new JsonSerializerOptions();
        BinaryDocumentTypeInfoResolver.ExcludeFrom(options);

        JsonSerializer.Serialize(new NotBinary { BinaryData = [1] }, options).ShouldContain("BinaryData");
    }

    [Fact]
    public void the_payload_is_left_out_over_a_source_generated_context()
    {
        var options = new JsonSerializerOptions { TypeInfoResolver = BinaryFileJsonContext.Default };
        BinaryDocumentTypeInfoResolver.ExcludeFrom(options);

        var json = JsonSerializer.Serialize(file(), options);

        json.ShouldNotContain("BinaryData");
        json.ShouldContain("report.pdf");
    }

    [Fact]
    public void exclude_from_leaves_read_only_options_alone()
    {
        var options = new JsonSerializerOptions { TypeInfoResolver = new DefaultJsonTypeInfoResolver() };
        options.MakeReadOnly();

        Should.NotThrow(() => BinaryDocumentTypeInfoResolver.ExcludeFrom(options));
        options.TypeInfoResolver.ShouldBeOfType<DefaultJsonTypeInfoResolver>();
    }

    [Fact]
    public void exclude_from_does_not_reassign_options_already_wrapped()
    {
        var options = new JsonSerializerOptions();
        BinaryDocumentTypeInfoResolver.ExcludeFrom(options);
        var wrapped = options.TypeInfoResolver;

        // Used options are read-only; a second call must not throw by assigning the same resolver
        JsonSerializer.Serialize(file(), options);
        BinaryDocumentTypeInfoResolver.ExcludeFrom(options);

        options.TypeInfoResolver.ShouldBeSameAs(wrapped);
    }

    // ------------------------------------------------------------------------------------------
    // SystemTextJsonSerializer wraps it itself
    // ------------------------------------------------------------------------------------------

    [Fact]
    public void the_default_serializer_leaves_the_payload_out()
    {
        var serializer = new SystemTextJsonSerializer();

        serializer.Options.TypeInfoResolver.ShouldBeOfType<BinaryDocumentTypeInfoResolver>();
        serializer.ToJson(file()).ShouldNotContain("binaryData");
    }

    [Fact]
    public void a_serializer_over_caller_options_leaves_the_payload_out()
    {
        var serializer = new SystemTextJsonSerializer(new JsonSerializerOptions
        {
            TypeInfoResolver = BinaryFileJsonContext.Default
        });

        serializer.Options.TypeInfoResolver.ShouldBeOfType<BinaryDocumentTypeInfoResolver>()
            .Inner.ShouldBeSameAs(BinaryFileJsonContext.Default);
        serializer.ToJson(file()).ShouldNotContain("BinaryData");
    }

    [Fact]
    public void configure_that_replaces_the_resolver_keeps_the_payload_out()
    {
        var serializer = new SystemTextJsonSerializer();

        serializer.Configure(o => o.TypeInfoResolver = BinaryFileJsonContext.Default);

        serializer.Options.TypeInfoResolver.ShouldBeOfType<BinaryDocumentTypeInfoResolver>()
            .Inner.ShouldBeSameAs(BinaryFileJsonContext.Default);
        serializer.ToJson(file()).ShouldNotContain("BinaryData");
    }

    [Theory]
    [InlineData(NonPublicMembersStorage.NonPublicSetters)]
    [InlineData(NonPublicMembersStorage.NonPublicDefaultConstructor)]
    public void non_public_members_storage_keeps_the_payload_out(NonPublicMembersStorage storage)
    {
        var serializer = new SystemTextJsonSerializer { NonPublicMembersStorage = storage };

        serializer.Options.TypeInfoResolver.ShouldBeOfType<BinaryDocumentTypeInfoResolver>();
        serializer.ToJson(file()).ShouldNotContain("binaryData");
    }

    [Fact]
    public void non_public_setters_still_work_through_the_wrapper()
    {
        var serializer = new SystemTextJsonSerializer
        {
            NonPublicMembersStorage = NonPublicMembersStorage.NonPublicSetters
        };

        var read = serializer.FromJson<PrivatelySetFile>("""{"name":"kept","binaryData":"AQID"}""");

        read.Name.ShouldBe("kept");
        read.BinaryData.ShouldBeNull();
    }

    [Fact]
    public void the_payload_round_trips_nowhere_but_the_rest_of_the_document_does()
    {
        var serializer = new SystemTextJsonSerializer();
        var original = file();

        var read = serializer.FromJson<BinaryFile>(serializer.ToJson(original));

        read.Id.ShouldBe(original.Id);
        read.Name.ShouldBe(original.Name);
        read.BinaryData.ShouldBeNull();
    }
}

public class BinaryFile: IBinaryDocument
{
    public Guid Id { get; set; }
    public string? Name { get; set; }
    public byte[]? BinaryData { get; set; }
}

public class BinaryFileWithThumbnail: BinaryFile
{
    public byte[]? Thumbnail { get; set; }
}

public class NotBinary
{
    public byte[]? BinaryData { get; set; }
}

public class PrivatelySetFile: IBinaryDocument
{
    public string? Name { get; private set; }
    public byte[]? BinaryData { get; set; }
}

[JsonSerializable(typeof(BinaryFile))]
internal partial class BinaryFileJsonContext: JsonSerializerContext;
