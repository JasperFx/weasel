#nullable enable
using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;
using JasperFx;
using Weasel.Core;


namespace Weasel.Storage;

/// <summary>
/// <c>ConcurrencyMode.Numeric</c> closed-shape Upsert. Two/three/four
/// revision slots in the INSERT VALUES CASE block (depending on
/// <see cref="DocumentStorageDescriptor{TDoc,TId}.UseVersionFromMatchingStream"/>
/// + <see cref="DocumentStorageDescriptor{TDoc,TId}.IsConjoined"/>) plus
/// four more in the ON CONFLICT DO UPDATE SET/WHERE block. Missing
/// RETURNING row → revision-guard failure →
/// <see cref="ConcurrencyException"/>. #4659 leaf.
/// </summary>
public sealed class NumericClosedShapeUpsertOperation<TDoc, TId>: ClosedShapeUpsertOperation<TDoc, TId>
    where TDoc : notnull
    where TId : notnull
{
    private readonly Dictionary<TId, long>? _revisions;

    public NumericClosedShapeUpsertOperation(
        TDoc document,
        TId id,
        string tenantId,
        DocumentStorageDescriptor<TDoc, TId> descriptor,
        OperationRole role,
        Dictionary<TId, long>? revisions)
        : base(document, id, tenantId, descriptor, role)
    {
        _revisions = revisions;
    }

    protected override bool RefusesWithoutARow => !IgnoreConcurrencyViolation && Revision != 0;

    protected override System.Exception CreateRefusal()
        => NumericRevisionConcurrency.ExceptionFor(typeof(TDoc), _id);

    public override void ConfigureCommand(ICommandBuilder builder, IStorageSession session)
    {
        WriteRefusalGuardStart(builder);
        var parameters = builder.AppendWithDbParameters(_descriptor.UpsertSql, '?');
        var slot = BindPreOnConflictParameters(parameters, session);

        // ON CONFLICT trailing:
        //   DO UPDATE SET mt_version = CASE WHEN ? = 0 THEN current+1 ELSE ? END
        //   WHERE ? = 0 OR table.mt_version < ?
        // weasel#948: under BindsStreamVersionTenant the stream-version subquery in the SET
        // CASE and in the guard each take a bound tenant between the two revision slots:
        //   rev, tenant, rev, rev, tenant, rev
        slot = bindRevision(parameters, slot);
        slot = _descriptor.BindStreamVersionTenant(parameters, slot, _tenantId);
        slot = bindRevision(parameters, slot);
        slot = bindRevision(parameters, slot);
        slot = _descriptor.BindStreamVersionTenant(parameters, slot, _tenantId);
        bindRevision(parameters, slot);
        WriteRefusalGuardEnd(builder);
    }

    private int bindRevision(DbParameter[] parameters, int slot)
    {
        parameters[slot].Value = Revision;
        _descriptor.Dialect.SetParameterType(parameters[slot], StorageColumnType.Long);
        return slot + 1;
    }

    public override async Task PostprocessAsync(DbDataReader reader, IList<Exception> exceptions, CancellationToken token)
    {
        if (!await reader.ReadAsync(token).ConfigureAwait(false))
        {
            if (!IgnoreConcurrencyViolation)
            {
                exceptions.Add(NumericRevisionConcurrency.ExceptionFor(typeof(TDoc), _id));
            }
            return;
        }

        var newRevision = await reader.GetFieldValueAsync<long>(0, token).ConfigureAwait(false);
        // #4667 — null tracker (the UpsertProjected path) skips the tracker
        // write. RevisionBinder still applies so the document's revision
        // field is fresh.
        if (_revisions is not null)
        {
            _revisions[_id] = newRevision;
        }
        _descriptor.RevisionBinder!.ApplyRevisionTo(_document, newRevision);
    }

    protected override int BindClientSideBinder(DbParameter[] parameters, int slot, IDocumentMetadataBinder<TDoc> binder, IStorageSession session)
    {
        if (ReferenceEquals(binder, _descriptor.RevisionBinder))
        {
            // INSERT VALUES CASE block — see NumericClosedShapeInsertOperation
            // for the slot-count rationale.
            var revisionColumnType = _descriptor.RevisionBinder!.RevisionColumnType;
            var revisionValue = revisionColumnType == StorageColumnType.Int
                ? (object)checked((int)Revision)
                : Revision;
            parameters[slot].Value = revisionValue;
            _descriptor.Dialect.SetParameterType(parameters[slot], revisionColumnType);
            slot++;

            if (_descriptor.UseVersionFromMatchingStream)
            {
                slot = BindUseVersionFromMatchingStreamSubquery(parameters, slot);
            }

            parameters[slot].Value = revisionValue;
            _descriptor.Dialect.SetParameterType(parameters[slot], revisionColumnType);
            return slot + 1;
        }

        binder.BindParameter(parameters[slot], _document, session);
        return slot + 1;
    }
}
