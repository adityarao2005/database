use engine::{
    Client,
    connection::Executable,
    helpers::{ResultSet, Value},
};
use file_storage::{FileStorageManager, FileStorageOptions};
use futures::{StreamExt, executor::block_on};
use local_engine::LocalEngine;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    block_on(run())
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let path = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "example.db".into());
    {
        let storage =
            FileStorageManager::create_with_options(&path, FileStorageOptions { buffer_pages: 8 })?;
        let client = Client::new(LocalEngine::new(storage.clone()));
        let mut connection = client.connect().await?;
        connection
            .execute(
                "CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(80) UNIQUE)",
                &[],
            )
            .await?;
        connection
            .execute("CREATE INDEX users_id ON users(id)", &[])
            .await?;
        connection
            .execute(
                "INSERT INTO users VALUES (?, ?), (?, ?)",
                &[
                    Value::Int(1),
                    Value::String("Ada".into()),
                    Value::Int(2),
                    Value::String("Grace".into()),
                ],
            )
            .await?;
        connection
            .execute(
                "UPDATE users SET name = ? WHERE id = ?",
                &[Value::String("Ada Lovelace".into()), Value::Int(1)],
            )
            .await?;
        let ResultSet::Rows(mut selected) = connection
            .execute("SELECT * FROM users ORDER BY id", &[])
            .await?
        else {
            return Err("expected rows".into());
        };
        while let Some(row) = selected.next().await {
            println!("{:?}", row?);
        }
        connection
            .execute("DELETE FROM users WHERE id = 2", &[])
            .await?;
        let mut tx = connection.begin_transaction().await?;
        tx.execute("INSERT INTO users VALUES (99, 'rolled back')", &[])
            .await?;
        tx.rollback().await?;
        println!("page cache: {:?}", storage.buffer_pool_stats()?);
    }
    // All database handles above have dropped, releasing the OS file lock.
    let client = Client::new(LocalEngine::new(FileStorageManager::open(&path)?));
    let mut connection = client.connect().await?;
    let ResultSet::Rows(mut rows) = connection
        .execute("SELECT id, name FROM users WHERE id = 1 ORDER BY id", &[])
        .await?
    else {
        return Err("expected rows".into());
    };
    println!("columns: {:?}", rows.columns());
    let mut found = Vec::new();
    while let Some(row) = rows.next().await {
        let row = row?;
        println!("{row:?}");
        found.push(row);
    }
    assert_eq!(
        found,
        vec![vec![Value::Int(1), Value::String("Ada Lovelace".into())]]
    );
    Ok(())
}
