using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using Shouldly;
using Xunit;

namespace Weasel.Core.Tests;

/// <summary>
///     Whatever method a builder maps <see cref="ICommandBuilder.AddParameters(object)" /> to has to carry
///     the interface's <see cref="RequiresUnreferencedCodeAttribute" />.
/// </summary>
/// <remarks>
///     weasel#944. <see cref="CommandBuilderBase{TCommand,TParameter,TParameterType}" /> implements
///     <c>AddParameters(object)</c> without implementing <see cref="ICommandBuilder" />, so a provider builder
///     that declares the interface gets a compiler-generated stub forwarding to the base method. That stub has
///     no attribute, so ILLink and ILC report IL2026 against the provider builder in every trimmed or Native
///     AOT application. The Roslyn analyzer never sees the stub, so this is the only build-time check: each
///     provider builder implements the member explicitly, with the attribute.
/// </remarks>
public class reflective_add_parameters_keeps_its_trim_annotation
{
    private static readonly Assembly[] ProviderAssemblies =
    [
        typeof(Postgresql.CommandBuilder).Assembly,
        typeof(SqlServer.CommandBuilder).Assembly,
        typeof(MySql.CommandBuilder).Assembly,
        typeof(Sqlite.CommandBuilder).Assembly,
        typeof(Oracle.CommandBuilder).Assembly,
        typeof(Firebird.CommandBuilder).Assembly
    ];

    public static TheoryData<string> Builders()
    {
        var data = new TheoryData<string>();
        foreach (var type in builderTypes())
        {
            data.Add(type.FullName!);
        }

        return data;
    }

    [Fact]
    public void every_provider_builder_is_covered()
    {
        // The six provider CommandBuilders and the two BatchBuilders, at least.
        builderTypes().Count().ShouldBeGreaterThanOrEqualTo(8);
    }

    [Theory]
    [MemberData(nameof(Builders))]
    public void the_implementation_is_annotated(string builderName)
    {
        var type = builderTypes().Single(x => x.FullName == builderName);
        var interfaceMethod = typeof(ICommandBuilder).GetMethod(nameof(ICommandBuilder.AddParameters), [typeof(object)])!;

        var map = type.GetInterfaceMap(typeof(ICommandBuilder));
        var implementation = map.TargetMethods[Array.IndexOf(map.InterfaceMethods, interfaceMethod)];

        implementation.GetCustomAttribute<RequiresUnreferencedCodeAttribute>().ShouldNotBeNull(
            $"{builderName} maps ICommandBuilder.AddParameters(object) to {implementation.DeclaringType!.Name}.{implementation.Name}, which has no RequiresUnreferencedCode");
    }

    private static IEnumerable<Type> builderTypes()
        => ProviderAssemblies
            .SelectMany(x => x.GetExportedTypes())
            .Where(x => x is { IsClass: true, IsAbstract: false } && typeof(ICommandBuilder).IsAssignableFrom(x));
}
