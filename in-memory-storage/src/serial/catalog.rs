use std::sync::Arc;

use async_trait::async_trait;
use local_engine::storage::{
    StorageError, StorageManager,
    catalog::{CatalogObjectId, CatalogRead, RelationId},
    schema::{
        ColumnDefinition, ColumnSpec, IndexDefinition, TableDefinition, ViewDefinition,
        constraints::ConstraintDefinition,
    },
};

use crate::serial::{SerialStorageManager, SerialTransaction};

#[async_trait]
impl CatalogRead<SerialStorageManager> for SerialTransaction {
    async fn resolve_relation(
        &self,
        name: &str,
    ) -> Result<Option<RelationId<SerialStorageManager>>, StorageError> {
        Ok(self.head.resolve_table(name).map(RelationId::Table))
    }

    async fn get_table(
        &self,
        id: <SerialStorageManager as StorageManager>::TableId,
    ) -> Result<Option<TableDefinition<SerialStorageManager>>, StorageError> {
        let Some(name) = self.head.get_table_name(id) else {
            return Ok(None);
        };
        let Some(cols) = self.head.get_table_columns(id) else {
            return Ok(None);
        };
        let Some(constraints) = self.head.get_table_constraints(id) else {
            return Ok(None);
        };

        let columns: Arc<[ColumnDefinition<SerialStorageManager>]> = cols
            .into_iter()
            .map(|col| ColumnDefinition {
                id: col.id,
                spec: ColumnSpec {
                    name: col.name,
                    data_type: col.data_type,
                    is_nullable: !col.not_null,
                },
            })
            .collect::<Vec<_>>()
            .into();

        let constraints: Arc<[ConstraintDefinition<SerialStorageManager>]> = constraints
            .into_iter()
            .map(|c| ConstraintDefinition {
                id: c.id,
                name: c.name,
                kind: c.constraint.kind(),
            })
            .collect::<Vec<_>>()
            .into();

        Ok(Some(TableDefinition {
            id,
            name,
            columns,
            indexes: Arc::new([]),
            constraints,
        }))
    }

    async fn get_index(
        &self,
        _id: <SerialStorageManager as StorageManager>::IndexId,
    ) -> Result<Option<IndexDefinition<SerialStorageManager>>, StorageError> {
        Ok(None)
    }

    async fn get_column(
        &self,
        table_id: <SerialStorageManager as StorageManager>::TableId,
        id: <SerialStorageManager as StorageManager>::ColumnId,
    ) -> Result<Option<ColumnDefinition<SerialStorageManager>>, StorageError> {
        let Some(cols) = self.head.get_table_columns(table_id) else {
            return Ok(None);
        };
        Ok(cols.into_iter().find(|c| c.id == id).map(|col| ColumnDefinition {
            id: col.id,
            spec: ColumnSpec {
                name: col.name,
                data_type: col.data_type,
                is_nullable: !col.not_null,
            },
        }))
    }

    async fn get_view(
        &self,
        _id: <SerialStorageManager as StorageManager>::ViewId,
    ) -> Result<Option<ViewDefinition<SerialStorageManager>>, StorageError> {
        Ok(None)
    }

    async fn get_dependents(
        &self,
        _id: CatalogObjectId<SerialStorageManager>,
    ) -> Result<Vec<CatalogObjectId<SerialStorageManager>>, StorageError> {
        Ok(Vec::new())
    }
}
