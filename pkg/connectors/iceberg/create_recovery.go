package iceberg

import (
	"context"
	"fmt"
	"log"

	icerest "github.com/apache/iceberg-go/catalog/rest"
	icetable "github.com/apache/iceberg-go/table"
	"github.com/google/uuid"

	"github.com/gerinsp/rivus/pkg/connector"
	"github.com/gerinsp/rivus/pkg/meta"
)

func (s *Sink) archiveSupersededCreate(ctx context.Context, intent meta.IcebergCommitIntent, tbl *icetable.Table, offset *meta.Offset, snapshot *meta.SnapshotState, progress *meta.SnapshotProgress) (bool, error) {
	store, canArchive := s.offsetSto.(meta.IcebergCreateRecoveryStore)
	// REST CreateTable is create-only: a delayed request cannot replace the
	// registered table. Apply this only to preflight while resuming saved CDC.
	_, createOnly := s.catalog.(*icerest.Catalog)
	if !canArchive || !createOnly || s.recoverySource == nil || !intent.IsInternalCreate() ||
		intent.JobID != s.jobID || intent.StateKey != s.checkpointKey() ||
		offset == nil || offset.BinlogFile == "" || offset.BinlogPos == 0 ||
		((snapshot != nil || progress != nil) && !snapshot.CompletionConfirmed()) || tbl == nil {
		return false, nil
	}
	props := tbl.Properties()
	if _, markerPresent := props["rivus.commit."+intent.OperationID]; markerPresent || props["rivus.operation_id"] == intent.OperationID {
		return false, nil
	}
	targetUUID := tbl.Metadata().TableUUID()
	if targetUUID == uuid.Nil || tbl.MetadataLocation() == "" {
		return false, fmt.Errorf("existing Iceberg target has no durable identity")
	}

	var source connector.TableRef
	for _, ref := range s.recoverySourceTables {
		ns, table := s.ResolveTarget(ref.Schema, ref.Table)
		if ns != intent.TargetNamespace || table != intent.TargetTable {
			continue
		}
		if source != (connector.TableRef{}) {
			return false, fmt.Errorf("multiple source tables map to the existing Iceberg target")
		}
		source = ref
	}
	sourceKey := tableKey(source.Schema, source.Table)
	if source == (connector.TableRef{}) || (intent.SourceTable != "" && intent.SourceTable != sourceKey) {
		return false, fmt.Errorf("no matching source table for the existing Iceberg target")
	}

	schema, err := s.recoverySource.FetchSchema(ctx, source.Schema, source.Table)
	if err != nil {
		return false, fmt.Errorf("read schema of %s for Iceberg create recovery: %w", sourceKey, err)
	}
	if schema == nil || len(schema.Columns) == 0 {
		return false, fmt.Errorf("source schema is empty for %s", sourceKey)
	}
	pkCols, err := s.primaryKeysFor(sourceKey, schema)
	if err != nil {
		return false, err
	}
	expected, err := buildIcebergSchema(s.augmentSchemaForMetadata(schema), pkCols)
	if err != nil {
		return false, err
	}
	current := tbl.Schema()
	for _, field := range expected.Fields() {
		actual, ok := current.FindFieldByName(field.Name)
		if !ok || (actual.Required && !field.Required) ||
			(!actual.Type.Equals(field.Type) && !icebergTypeCanRepresent(actual.Type, field.Type)) {
			return false, fmt.Errorf("existing Iceberg target is incompatible with source column %q", field.Name)
		}
	}
	for _, field := range current.Fields() {
		if _, ok := expected.FindFieldByName(field.Name); !ok && field.Required {
			return false, fmt.Errorf("existing Iceberg target requires column %q absent from source", field.Name)
		}
	}

	// Re-read after checking the source schema so the evidence still refers
	// to the catalog's current table generation and schema.
	latest, err := s.catalog.LoadTable(ctx, namespaceIdentifier(intent.TargetNamespace, intent.TargetTable))
	if err != nil {
		return false, fmt.Errorf("recheck existing Iceberg target: %w", err)
	}
	if latest.Metadata().TableUUID() != targetUUID || latest.MetadataLocation() != tbl.MetadataLocation() {
		return false, fmt.Errorf("existing Iceberg target changed during create recovery")
	}

	target := meta.ExistingIcebergTarget{TableUUID: targetUUID.String(), MetadataLocation: tbl.MetadataLocation()}
	if err := store.ArchiveSupersededIcebergCreate(ctx, intent, *offset, target); err != nil {
		return false, fmt.Errorf("archive superseded Iceberg create: %w", err)
	}
	log.Printf("[iceberg][job %s] archived superseded create operation_id=%s target=%s.%s table_uuid=%s",
		s.jobID, intent.OperationID, intent.TargetNamespace, intent.TargetTable, target.TableUUID)
	return true, nil
}
