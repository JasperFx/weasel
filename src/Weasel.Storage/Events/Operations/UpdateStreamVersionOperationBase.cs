#nullable enable
using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;
using JasperFx.Events;
using Weasel.Core;

namespace Weasel.Storage;

/// <summary>
/// Dialect-neutral base for the closed-shape <c>mt_streams</c>
/// update-version operation (expected-version guard). Relocated from Marten's
/// <c>Marten.Events.Operations.UpdateStreamVersion</c> as part of the
/// marten#4821 event-storage move (event E3).
/// </summary>
/// <remarks>
/// The command shape lives on a dialect-installed descriptor closure
/// (<c>ConfigureUpdateStreamVersionCommand</c>). SQL shape:
/// <c>update {schema}.mt_streams set version = $1 where id = $2 and version = $3 [and tenant_id = $4] returning version</c>.
/// <see cref="PostprocessAsync"/> raises
/// <see cref="EventStreamUnexpectedMaxEventIdException"/> when no row was
/// updated (expected-version mismatch) — the concurrency exception lives in
/// JasperFx.Events, so this Postprocess semantic ports neutrally.
/// </remarks>
public abstract class UpdateStreamVersionOperationBase: IStorageOperation, IServerDecidedOperation,
    JasperFx.Core.Exceptions.IExceptionTransform
{
    // marten#6564: the expected-version check can be raised by the database instead of read from RecordsAffected
    private long _refusalToken;

    /// <summary>
    ///     The dialect that raises the expected-version check in SQL, or <see langword="null" /> (the default) when
    ///     this operation can only check it in <c>PostprocessAsync</c>.
    /// </summary>
    protected virtual IServerDecisionDialect? ServerDecision => null;

    public bool CanDecideOnServer(bool raiseRefusals) => raiseRefusals && ServerDecision != null;

    public void DecideOnServer()
    {
        if (ServerDecision != null && _refusalToken == 0) _refusalToken = ServerRefusalTokens.Next();
    }

    /// <summary>Write what goes before the statement when the database raises the expected-version check.</summary>
    protected void WriteRefusalGuardStart(ICommandBuilder builder)
    {
        if (_refusalToken != 0) ServerDecision!.WriteRefusalGuardStart(builder);
    }

    /// <summary>Write what goes after the statement, which must end with <c>returning</c>.</summary>
    protected void WriteRefusalGuardEnd(ICommandBuilder builder)
    {
        if (_refusalToken != 0) ServerDecision!.WriteRefusalGuardEnd(builder, _refusalToken);
    }

    public bool TryTransform(Exception original, out Exception? transformed)
    {
        if (_refusalToken != 0 && ServerDecision!.TryReadRefusal(original, out var token) && token == _refusalToken)
        {
            transformed = createUnexpectedVersion();
            return true;
        }

        transformed = null;
        return false;
    }

    private EventStreamUnexpectedMaxEventIdException createUnexpectedVersion()
        => new(Stream.Key ?? (object)Stream.Id, Stream.AggregateType, Stream.ExpectedVersionOnServer!.Value, -1);

    protected UpdateStreamVersionOperationBase(StreamAction stream)
    {
        Stream = stream;
    }

    public StreamAction Stream { get; }

    public abstract void ConfigureCommand(ICommandBuilder builder, IStorageSession session);

    public Type DocumentType => typeof(IEvent);

    public Task PostprocessAsync(DbDataReader reader, IList<Exception> exceptions, CancellationToken token)
    {
        // When the database decides, a statement that changed no row has already raised
        if (_refusalToken == 0 && reader.RecordsAffected == 0)
        {
            exceptions.Add(createUnexpectedVersion());
        }

        return Task.CompletedTask;
    }

    public OperationRole Role()
    {
        return OperationRole.Events;
    }
}
