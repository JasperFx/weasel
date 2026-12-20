using System;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using JasperFx;
using JasperFx.Core.Reflection;
using Weasel.Core.Sequences;

namespace Weasel.Core.Identity;

/// <summary>
///     <see cref="IIdentification{TDoc,TId}" /> for documents keyed by a <see cref="DateOnly" /> (weasel#951) --
///     one document per day, say. A DateOnly id is always assigned: nothing generates one, and
///     <c>default(DateOnly)</c> (0001-01-01) is refused as "not assigned", the way
///     <see cref="StringIdentification{TDoc}" /> refuses an empty string.
/// </summary>
/// <remarks>
///     The id binds as the <see cref="DateOnly" /> itself, so a dialect types the parameter from
///     <see cref="IIdentification.RawSqlType" /> as it does every other id. It reads back from a <c>date</c>
///     column, from a provider that hands a date out as a <see cref="DateTime" />, and from SQLite's
///     <c>yyyy-MM-dd</c> text alike.
/// </remarks>
public sealed class DateOnlyIdentification<TDoc> : IIdentification<TDoc, DateOnly>
    where TDoc : notnull
{
    private readonly Func<TDoc, DateOnly> _getter;

    [RequiresUnreferencedCode("Builds an FEC-compiled accessor delegate over the id member via LambdaBuilder.")]
    public DateOnlyIdentification(MemberInfo idMember)
    {
        _getter = LambdaBuilder.Getter<TDoc, DateOnly>(idMember);
    }

    public DateOnly Identity(TDoc document) => _getter(document);

    public DateOnly AssignIfMissing(TDoc document, ISequenceSource sequences)
    {
        var current = _getter(document);
        if (current != default)
        {
            return current;
        }

        throw new InvalidOperationException(DateOnlyIds.NotAssigned(typeof(TDoc)));
    }

    public DateOnly ReadIdFromReader(DbDataReader reader, int columnOrdinal)
        => DateOnlyIds.Read(reader, columnOrdinal);
}

/// <summary>
///     What every DateOnly id path shares: the refusal of an unassigned id, and reading one back whatever
///     CLR type the provider hands the column out as.
/// </summary>
internal static class DateOnlyIds
{
    public static string NotAssigned(Type documentType) =>
        $"{documentType.Name} uses assigned DateOnly ids, but the document's id is default(DateOnly) (0001-01-01). "
        + "Nothing generates a DateOnly id: set it before storing the document.";

    public static DateOnly Read(DbDataReader reader, int columnOrdinal)
        => From(reader.GetValue(columnOrdinal));

    /// <summary>
    ///     A DateOnly from the value a provider read: Npgsql and SqlClient hand a <c>date</c> column out as a
    ///     <see cref="DateTime" /> through <see cref="DbDataReader.GetValue" />, Microsoft.Data.Sqlite as the
    ///     <c>yyyy-MM-dd</c> text it stored. Text is read with JasperFx's invariant id parser, never the current
    ///     culture's.
    /// </summary>
    public static DateOnly From(object value) => value switch
    {
        DateOnly date => date,
        DateTime dateTime => DateOnly.FromDateTime(dateTime),
        DateTimeOffset offset => DateOnly.FromDateTime(offset.DateTime),
        string text => (DateOnly)DocumentIdentity.ParseId(text, typeof(DateOnly)),
        _ => throw new InvalidCastException(
            $"Cannot read a DateOnly id from a {value.GetType().FullName} column value.")
    };
}
