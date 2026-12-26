//! Exercise the embedded SQL and index contracts through both server backends.

mod common;
#[path = "../../engine/tests/common/sql.rs"]
mod sql;

use std::time::Duration;

use common::Server;
use engine::{Client, engine::Engine, helpers::Value};
use futures_util::StreamExt;
use in_memory_storage::serial::SerialStorageManager;
use local_engine::LocalEngine;
use tokio::time::timeout;

async fn contracts<E: Engine>(client: Client<E>) -> (Vec<Vec<Value>>, Vec<Vec<Value>>) {
    let users = sql::sql_contract(&client).await;
    sql::key_index_contract(&client).await;
    let mut conn = client.connect().await.unwrap();
    let indexed = sql::rows(
        &mut conn,
        "SELECT id, label FROM persistent WHERE label = ?",
        &[Value::Int(10)],
    )
    .await;
    (users, indexed)
}

#[tokio::test]
async fn memory_and_file_servers_match_the_embedded_sql_and_index_contracts() {
    timeout(Duration::from_secs(60), async {
        let embedded = Client::new(LocalEngine::new(SerialStorageManager::new()));
        let expected = contracts(embedded).await;

        let memory = Server::start(Server::command().args(["--memory", "--page-rows", "1"])).await;
        assert_eq!(contracts(memory.client().await).await, expected);
        memory.stop().await;

        let dir = tempfile::tempdir().unwrap();
        let file = Server::start(
            Server::command()
                .arg("--file")
                .arg(dir.path().join("compatibility.db"))
                .args(["--create-new", "--page-rows", "1"]),
        )
        .await;
        assert_eq!(contracts(file.client().await).await, expected);
        file.stop().await;
    })
    .await
    .expect("SQL and index compatibility tests timed out");
}
