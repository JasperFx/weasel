#nullable enable
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;
using JasperFx.Core.Reflection;
using JasperFx.Events;

namespace Weasel.Storage;

/// <summary>
///     How each case of a C# union-typed document member is recognised in the stored JSON (weasel#971): the
///     <see cref="UnionCaseTest" /> an <see cref="IUnionSqlDialect" /> renders, derived from the
///     System.Text.Json metadata of the union's case types. Marten, Polecat and Fisher each carried a copy of
///     this analysis; this is the one they share.
/// </summary>
/// <remarks>
///     <para>
///         System.Text.Json writes a union as its bare active case: no wrapper and no discriminator
///         (jasperfx#1037). So a case is recognised only by what its JSON looks like. A primitive case by its JSON
///         kind, which no other case may share; an object case by the properties only the other object cases write
///         and, where those are not enough to rule a case out, the properties it always writes that the other case
///         never does (marten#6329).
///     </para>
///     <para>
///         ⚠️ <b>Only properties that are always written can be required.</b> A serializer configured with
///         <see cref="JsonIgnoreCondition.WhenWritingNull" /> leaves a null property out, so a nullable property can
///         be missing from a row of its own case. A property counts as always written when it is a non-nullable value
///         type (and the options do not skip defaults), or a reference type annotated as not null. A case that cannot
///         be told from another one this way is refused, naming both, rather than translated into a test that
///         matches rows of the other case.
///     </para>
///     <para>
///         A case the analysis cannot describe — a nested union, a type written by a custom converter, a type the
///         serializer refuses — is refused, and so is every other case of the same JSON kind or of unknown kind
///         beside it, because nothing can say the unknown case does not look like them.
///     </para>
///     <para>
///         The analysis never changes the caller's <see cref="JsonSerializerOptions" />. Describing a type needs
///         read-only options, so options that are not read-only yet are copied and the copy is made read-only: a
///         store's live options may still be changed by a later configuration call.
///     </para>
/// </remarks>
[UnconditionalSuppressMessage("Trimming", "IL2072:DynamicallyAccessedMembers",
    Justification = "Case types come from the union's own public constructors, which event and document registration preserve.")]
public sealed class UnionShape
{
    private static readonly ConditionalWeakTable<JsonSerializerOptions, ConcurrentDictionary<(Type, bool), UnionShape>>
        Shapes = new();

    private readonly Dictionary<Type, UnionCaseTest> _tests = new();
    private readonly Dictionary<Type, string> _refusals = new();

    private UnionShape(Type unionType, IReadOnlyList<Type> caseTypes)
    {
        UnionType = unionType;
        CaseTypes = caseTypes;
    }

    /// <summary>The union type that was described.</summary>
    public Type UnionType { get; }

    /// <summary>The union's case types, each without a <see cref="Nullable{T}" /> wrapper.</summary>
    public IReadOnlyList<Type> CaseTypes { get; }

    /// <summary>
    ///     The shape of <paramref name="unionType" />, whose cases are read from its public constructors
    ///     (<see cref="UnionTypes.CaseTypes" />). Cached per options instance, union type and enum setting.
    /// </summary>
    /// <param name="unionType">The union type of the document member.</param>
    /// <param name="options">The store's serializer options. They are never changed.</param>
    /// <param name="enumsAsStrings">Whether the store writes enums as strings rather than numbers.</param>
    public static UnionShape For(Type unionType, JsonSerializerOptions options, bool enumsAsStrings)
    {
        ArgumentNullException.ThrowIfNull(unionType);
        ArgumentNullException.ThrowIfNull(options);

        var shapes = Shapes.GetValue(options, static _ => new ConcurrentDictionary<(Type, bool), UnionShape>());
        return shapes.GetOrAdd((unionType, enumsAsStrings),
            static (key, o) => build(key.Item1, key.Item1.CaseTypes(), o, key.Item2), options);
    }

    /// <summary>
    ///     The shape of a union whose cases the caller lists, for instance from
    ///     <see cref="UnionTypes.UnionCasesFor" />. Not cached.
    /// </summary>
    /// <param name="unionType">The union type of the document member; used for naming in refusals.</param>
    /// <param name="caseTypes">The union's case types.</param>
    /// <param name="options">The store's serializer options. They are never changed.</param>
    /// <param name="enumsAsStrings">Whether the store writes enums as strings rather than numbers.</param>
    public static UnionShape For(Type unionType, IReadOnlyList<Type> caseTypes, JsonSerializerOptions options,
        bool enumsAsStrings)
    {
        ArgumentNullException.ThrowIfNull(unionType);
        ArgumentNullException.ThrowIfNull(caseTypes);
        ArgumentNullException.ThrowIfNull(options);

        var normalized = caseTypes.Select(x => Nullable.GetUnderlyingType(x) ?? x).Distinct().ToArray();
        return build(unionType, normalized, options, enumsAsStrings);
    }

    /// <summary>
    ///     The test for <paramref name="caseType" />, or why the case cannot be recognised in the stored JSON.
    /// </summary>
    /// <param name="caseType">One of <see cref="CaseTypes" />; a <see cref="Nullable{T}" /> is unwrapped.</param>
    /// <param name="test">The test, when the case can be recognised.</param>
    /// <param name="refusal">
    ///     Otherwise one sentence saying why, naming the cases involved, e.g. "the cases Int32 and Int64 are both
    ///     written as a JSON Number."
    /// </param>
    public bool TryGetTest(Type caseType, [NotNullWhen(true)] out UnionCaseTest? test,
        [NotNullWhen(false)] out string? refusal)
    {
        ArgumentNullException.ThrowIfNull(caseType);
        var underlying = Nullable.GetUnderlyingType(caseType) ?? caseType;

        if (_tests.TryGetValue(underlying, out test))
        {
            refusal = null;
            return true;
        }

        refusal = _refusals.TryGetValue(underlying, out var known)
            ? known
            : $"{underlying.ShortNameInCode()} is not one of the cases of {UnionType.ShortNameInCode()} ({string.Join(", ", CaseTypes.Select(x => x.ShortNameInCode()))}).";
        return false;
    }

    /// <summary>
    ///     The test for <paramref name="caseType" />, which must be one of the cases.
    /// </summary>
    /// <param name="caseType">One of <see cref="CaseTypes" />; a <see cref="Nullable{T}" /> is unwrapped.</param>
    /// <param name="exceptionFactory">
    ///     Builds the store's own exception when the case cannot be recognised. It receives a complete explanation
    ///     — the refusal and what to do about it — that a store prefixes with its own context, e.g.
    ///     <c>$"Marten cannot translate '{expression}' to SQL: {message}"</c>.
    /// </param>
    public UnionCaseTest TestFor(Type caseType, Func<string, Exception> exceptionFactory)
    {
        ArgumentNullException.ThrowIfNull(exceptionFactory);

        if (TryGetTest(caseType, out var test, out var refusal)) return test;

        var underlying = Nullable.GetUnderlyingType(caseType) ?? caseType;
        if (!CaseTypes.Contains(underlying))
        {
            throw exceptionFactory(refusal + " A type test or a cast against a union's Value has to name one of its "
                                   + "cases exactly, or a base type or interface that the cases matching it can stand for.");
        }

        throw exceptionFactory(refusal + " System.Text.Json writes a union as its bare case with no discriminator, so "
                               + $"the stored JSON is all there is to tell {UnionType.ShortNameInCode()}'s cases apart. "
                               + "Give the case types distinct property names (or a discriminator property of their "
                               + "own), or materialize the query and test the case in memory.");
    }

    /// <summary>
    ///     The cases a type test against <paramref name="tested" /> stands for: the case itself, or every case
    ///     assignable to it (a base type or an interface).
    /// </summary>
    public IReadOnlyList<Type> CasesMatching(Type tested)
    {
        ArgumentNullException.ThrowIfNull(tested);
        var underlying = Nullable.GetUnderlyingType(tested) ?? tested;
        return CaseTypes.Where(x => x == underlying || underlying.IsAssignableFrom(x)).ToArray();
    }

    [UnconditionalSuppressMessage("AOT", "IL3050:RequiresDynamicCode",
        Justification = "Reads JsonTypeInfo for union case types from the store's own serializer options; document types and their members are preserved at registration per the AOT publishing guide.")]
    [UnconditionalSuppressMessage("Trimming", "IL2026:RequiresUnreferencedCode",
        Justification = "Reads JsonTypeInfo for union case types from the store's own serializer options; document types and their members are preserved at registration per the AOT publishing guide.")]
    private static UnionShape build(Type unionType, IReadOnlyList<Type> caseTypes, JsonSerializerOptions options,
        bool enumsAsStrings)
    {
        // GetTypeInfo needs the options read-only. These may be a store's live write options, which a later
        // configuration call may still change, so describe the cases through a read-only copy instead.
        if (!options.IsReadOnly)
        {
            options = new JsonSerializerOptions(options);
            options.MakeReadOnly(populateMissingResolver: true);
        }

        var shape = new UnionShape(unionType, caseTypes);
        var described = caseTypes.Select(x => describe(x, options, enumsAsStrings)).ToArray();

        foreach (var current in described)
        {
            if (current.Refusal != null)
            {
                shape._refusals[current.CaseType] = current.Refusal;
                continue;
            }

            var kind = current.Kind!.Value;
            var others = described.Where(x => x != current).ToArray();

            if (kind != UnionCaseJsonKind.Object)
            {
                var clash = others.FirstOrDefault(x => x.Kind == kind || x.Refusal != null);
                if (clash != null)
                {
                    shape._refusals[current.CaseType] = clash.Kind == kind
                        ? $"the cases {current.CaseType.ShortNameInCode()} and {clash.CaseType.ShortNameInCode()} are both written as a JSON {kind}."
                        : $"the case {clash.CaseType.ShortNameInCode()} is written in a shape that cannot be recognised, so {current.CaseType.ShortNameInCode()} cannot be told from it.";
                    continue;
                }

                shape._tests[current.CaseType] = UnionCaseTest.OfKind(kind);
                continue;
            }

            var objects = others.Where(x => x.Kind == UnionCaseJsonKind.Object || x.Refusal != null).ToArray();
            if (objects.Length == 0)
            {
                shape._tests[current.CaseType] = UnionCaseTest.OfKind(UnionCaseJsonKind.Object);
                continue;
            }

            string? refusal = null;
            foreach (var other in objects)
            {
                if (current.IsDictionary || other.IsDictionary || other.Refusal != null)
                {
                    refusal = $"the cases {current.CaseType.ShortNameInCode()} and {other.CaseType.ShortNameInCode()} are both written as JSON objects, and one of them has no fixed set of property names.";
                    break;
                }

                // A row of `other` fails this case's test when it always writes a property this case never
                // writes (absent), or when this case always writes one `other` never writes (required).
                var distinguishable = other.AlwaysWritten.Any(x => !current.AllProperties.Contains(x))
                                      || current.AlwaysWritten.Any(x => !other.AllProperties.Contains(x));
                if (!distinguishable)
                {
                    refusal = $"a stored {other.CaseType.ShortNameInCode()} can look exactly like a {current.CaseType.ShortNameInCode()}: neither case always writes a property the other never writes (a nullable property can be left out when it is null).";
                    break;
                }
            }

            if (refusal != null)
            {
                shape._refusals[current.CaseType] = refusal;
                continue;
            }

            var absent = objects.SelectMany(x => x.AllProperties).Where(x => !current.AllProperties.Contains(x))
                .Distinct(StringComparer.Ordinal).ToArray();

            shape._tests[current.CaseType] = UnionCaseTest.ObjectWith(requiredToTellApart(current, objects), absent);
        }

        return shape;
    }

    /// <summary>
    ///     marten#6329: the properties a row must have to be a <paramref name="current" />, which are only the ones
    ///     needed to tell it from another case.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         Requiring every property the case always writes made the test depend on the case's whole current
    ///         shape. Adding a property to a case then hid every row stored before the change from LINQ, with no
    ///         error, while the same rows still loaded as that case.
    ///     </para>
    ///     <para>
    ///         A row of another case that always writes a property this case does not have already fails the
    ///         absent-property test, so nothing needs to be required to rule it out. Only another case that the
    ///         absent properties cannot rule out needs a required property, and only one this case always writes and
    ///         that case never does: a property both write tells nothing apart. When the absent properties rule out
    ///         every other case, nothing is required.
    ///     </para>
    /// </remarks>
    private static string[] requiredToTellApart(CaseDescription current, IReadOnlyList<CaseDescription> others)
    {
        var required = new List<string>();
        foreach (var other in others)
        {
            var ruledOutByAbsence = other.AlwaysWritten.Any(x => !current.AllProperties.Contains(x));
            if (ruledOutByAbsence) continue;

            foreach (var property in current.AlwaysWritten)
            {
                if (!other.AllProperties.Contains(property) && !required.Contains(property, StringComparer.Ordinal))
                {
                    required.Add(property);
                }
            }
        }

        return required.ToArray();
    }

    [UnconditionalSuppressMessage("AOT", "IL3050:RequiresDynamicCode",
        Justification = "Reads JsonTypeInfo for union case types from the store's own serializer options; document types and their members are preserved at registration per the AOT publishing guide.")]
    [UnconditionalSuppressMessage("Trimming", "IL2026:RequiresUnreferencedCode",
        Justification = "Reads JsonTypeInfo for union case types from the store's own serializer options; document types and their members are preserved at registration per the AOT publishing guide.")]
    private static CaseDescription describe(Type caseType, JsonSerializerOptions options, bool enumsAsStrings)
    {
        if (caseType.IsUnion())
        {
            return CaseDescription.Refused(caseType,
                $"the case {caseType.ShortNameInCode()} is itself a union, and a nested union case is not translated.");
        }

        var underlying = Nullable.GetUnderlyingType(caseType) ?? caseType;
        JsonTypeInfo info;
        try
        {
            info = options.GetTypeInfo(underlying);
        }
        catch (Exception e) when (e is NotSupportedException or InvalidOperationException)
        {
            return CaseDescription.Refused(caseType,
                $"the serializer cannot describe the case {caseType.ShortNameInCode()} ({e.Message}).");
        }

        switch (info.Kind)
        {
            case JsonTypeInfoKind.Enumerable:
                return CaseDescription.OfKind(caseType, UnionCaseJsonKind.Array);
            case JsonTypeInfoKind.Dictionary:
                return new CaseDescription(caseType, UnionCaseJsonKind.Object, null, new HashSet<string>(),
                    new HashSet<string>(), IsDictionary: true);
            case JsonTypeInfoKind.Object:
                return describeObject(caseType, info, options);
        }

        var kind = primitiveKind(underlying, enumsAsStrings);
        return kind == null
            ? CaseDescription.Refused(caseType,
                $"the case {caseType.ShortNameInCode()} is written by a converter, so there is no telling what JSON kind it takes.")
            : CaseDescription.OfKind(caseType, kind.Value);
    }

    private static CaseDescription describeObject(Type caseType, JsonTypeInfo info, JsonSerializerOptions options)
    {
        var all = new HashSet<string>(StringComparer.Ordinal);
        var always = new HashSet<string>(StringComparer.Ordinal);
        var nullability = new NullabilityInfoContext();

        foreach (var property in info.Properties)
        {
            if (property.Get == null) continue;
            all.Add(property.Name);

            if (isAlwaysWritten(property, options, nullability)) always.Add(property.Name);
        }

        return new CaseDescription(caseType, UnionCaseJsonKind.Object, null, all, always, IsDictionary: false);
    }

    private static bool isAlwaysWritten(JsonPropertyInfo property, JsonSerializerOptions options,
        NullabilityInfoContext nullability)
    {
        if (property.ShouldSerialize != null) return false;

        var ignore = property.AttributeProvider is MemberInfo member
            ? member.GetCustomAttribute<JsonIgnoreAttribute>()?.Condition ?? options.DefaultIgnoreCondition
            : options.DefaultIgnoreCondition;

        switch (ignore)
        {
            case JsonIgnoreCondition.Never:
                return true;
            case JsonIgnoreCondition.WhenWritingNull:
            case JsonIgnoreCondition.WhenWritingDefault:
                break;
            default:
                // Always, WhenWriting, WhenReading: never written, or not worth guessing about.
                return ignore == JsonIgnoreCondition.WhenReading;
        }

        var type = property.PropertyType;
        if (type.IsValueType && Nullable.GetUnderlyingType(type) == null)
        {
            // A value type is never null, but WhenWritingDefault leaves out a 0 or a false.
            return ignore == JsonIgnoreCondition.WhenWritingNull;
        }

        // A null reference is left out, so the property can only be required when it is declared not null.
        var state = property.AttributeProvider switch
        {
            PropertyInfo p => nullability.Create(p).ReadState,
            FieldInfo f => nullability.Create(f).ReadState,
            _ => NullabilityState.Unknown
        };

        return state == NullabilityState.NotNull;
    }

    private static UnionCaseJsonKind? primitiveKind(Type type, bool enumsAsStrings)
    {
        if (type == typeof(bool)) return UnionCaseJsonKind.Boolean;
        if (type.IsEnum) return enumsAsStrings ? UnionCaseJsonKind.String : UnionCaseJsonKind.Number;

        if (type == typeof(string) || type == typeof(char) || type == typeof(Guid) || type == typeof(DateTime)
            || type == typeof(DateTimeOffset) || type == typeof(DateOnly) || type == typeof(TimeOnly)
            || type == typeof(TimeSpan) || type == typeof(Uri) || type == typeof(byte[]))
        {
            return UnionCaseJsonKind.String;
        }

        if (type == typeof(decimal) || type == typeof(Half) || type == typeof(Int128) || type == typeof(UInt128)
            || (type.IsPrimitive && type != typeof(IntPtr) && type != typeof(UIntPtr)))
        {
            return UnionCaseJsonKind.Number;
        }

        return null;
    }

    private sealed record CaseDescription(
        Type CaseType,
        UnionCaseJsonKind? Kind,
        string? Refusal,
        IReadOnlySet<string> AllProperties,
        IReadOnlySet<string> AlwaysWritten,
        bool IsDictionary)
    {
        public static CaseDescription OfKind(Type caseType, UnionCaseJsonKind kind)
            => new(caseType, kind, null, new HashSet<string>(), new HashSet<string>(), false);

        public static CaseDescription Refused(Type caseType, string why)
            => new(caseType, null, why, new HashSet<string>(), new HashSet<string>(), false);
    }
}
