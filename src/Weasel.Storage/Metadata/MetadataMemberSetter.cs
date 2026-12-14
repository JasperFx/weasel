#nullable enable
using System;
using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using JasperFx.Core.Reflection;

namespace Weasel.Storage.Metadata;

/// <summary>
///     Builds the setter a <c>Document*Binder</c> uses to project a metadata column (version,
///     tenant id, last modified, headers and so on) back onto the document member that the
///     mapping attached to it.
/// </summary>
/// <remarks>
///     <para>
///     The one place Weasel.Storage calls <see cref="LambdaBuilder.Setter{TTarget, TMember}" />,
///     which is <see cref="RequiresUnreferencedCodeAttribute" />. Calling it from each binder
///     constructor gave a Native AOT application twelve IL2026 warnings it could do nothing about
///     (weasel#944). They are justified here once, for every binder.
///     </para>
///     <para>
///     The trim hazard <see cref="LambdaBuilder" /> declares is about members reached only by
///     name or through the compiled delegate. Neither applies to a binder: the caller passes in
///     the <see cref="MemberInfo" /> itself, which it already found on the document type, so the
///     member is preserved by whatever let the caller find it, and that is where a document
///     type's trimming annotations belong. The setter touches that one member and nothing else.
///     Under Native AOT, <see cref="LambdaBuilder" /> does not compile an expression at all
///     (<see cref="System.Runtime.CompilerServices.RuntimeFeature.IsDynamicCodeSupported" /> is
///     false), and falls back to <see cref="PropertyInfo.SetValue(object, object)" /> or
///     <see cref="FieldInfo.SetValue(object, object)" /> on that same member.
///     </para>
/// </remarks>
internal static class MetadataMemberSetter
{
    [UnconditionalSuppressMessage("Trimming", "IL2026:RequiresUnreferencedCode",
        Justification = "The caller supplies the MemberInfo it already found on the document type, so the member is preserved; the setter reaches nothing else. Under Native AOT LambdaBuilder sets it by reflection on that member. weasel#944.")]
    internal static Action<TDoc, TValue>? For<TDoc, TValue>(MemberInfo member)
        => LambdaBuilder.Setter<TDoc, TValue>(member);
}
