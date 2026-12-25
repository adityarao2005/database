use crate::storage::{
    StorageError, StorageManager,
    catalog::{CatalogRead, RelationId},
    schema::{TableDefinition, ViewDefinition},
};

// TODO implement this catalog module for the local engine. This will involve implementing the catalog interface and providing methods for managing metadata about tables, indexes, and other database objects.

/// Metadata read through the active transaction, including uncommitted DDL.
pub enum RelationDefinition<SM: StorageManager> {
    Table(TableDefinition<SM>),
    View(ViewDefinition<SM>),
}

/// Names must already follow the query layer's identifier normalization rules.
pub async fn resolve_relation<SM: StorageManager>(
    transaction: &SM::Tx,
    relation_name: &str,
) -> Result<RelationDefinition<SM>, StorageError> {
    let missing = || StorageError::NotFound(format!("relation: {relation_name}"));
    match transaction
        .resolve_relation(relation_name)
        .await?
        .ok_or_else(missing)?
    {
        RelationId::Table(id) => transaction
            .get_table(id)
            .await?
            .map(RelationDefinition::Table)
            .ok_or_else(missing),
        RelationId::View(id) => transaction
            .get_view(id)
            .await?
            .map(RelationDefinition::View)
            .ok_or_else(missing),
    }
}

pub fn create_table<SM: StorageManager>(transaction: &SM::Tx, table_name: &str) {}

pub fn alter_table<SM: StorageManager>(transaction: &SM::Tx, table_name: &str) {}

pub fn drop_table<SM: StorageManager>(transaction: &SM::Tx, table_name: &str) {}

pub fn create_index<SM: StorageManager>(transaction: &SM::Tx, index_name: &str) {}

pub fn drop_index<SM: StorageManager>(transaction: &SM::Tx, index_name: &str) {}

pub fn create_view<SM: StorageManager>(transaction: &SM::Tx, view_name: &str) {}

pub fn replace_view<SM: StorageManager>(transaction: &SM::Tx, view_name: &str) {}

pub fn drop_view<SM: StorageManager>(transaction: &SM::Tx, view_name: &str) {}
