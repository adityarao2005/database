//! A remote transaction with bound values and a result that outlives its guard.

use std::{env, fs};

use database_grpc::GrpcConnector;
use engine::{
    Client,
    connection::Executable,
    helpers::{ResultSet, Value},
};
use futures_util::TryStreamExt;
use remote_engine::RemoteEngine;
use tonic::transport::{Certificate, ClientTlsConfig, Endpoint};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = env::args().skip(1);
    let url = args
        .next()
        .unwrap_or_else(|| "http://127.0.0.1:50051".into());
    let mut endpoint = Endpoint::from_shared(url)?;
    if let Some(ca) = args.next() {
        if endpoint.uri().scheme_str() != Some("https") {
            return Err("use an https:// endpoint with a CA certificate".into());
        }
        let tls = ClientTlsConfig::new().ca_certificate(Certificate::from_pem(fs::read(ca)?));
        endpoint = endpoint.tls_config(tls)?;
    }
    let channel = endpoint.connect().await?;
    let connector = if let Some(path) = args.next() {
        let token = fs::read_to_string(path)?;
        GrpcConnector::with_bearer_token(channel, token.trim_end())?
    } else {
        GrpcConnector::new(channel)
    };
    let client = Client::new(RemoteEngine::new(connector));
    let mut connection = client.connect().await?;
    let mut tx = connection.begin_transaction().await?;
    tx.execute("CREATE TABLE grpc_example (id INT, name VARCHAR(40))", &[])
        .await?;
    tx.execute(
        "INSERT INTO grpc_example VALUES (?, ?)",
        &[Value::Int(42), Value::String("O'Reilly".into())],
    )
    .await?;
    let ResultSet::Rows(mut rows) = tx
        .execute(
            "SELECT name FROM grpc_example WHERE id = ?",
            &[Value::Int(42)],
        )
        .await?
    else {
        return Err("expected rows".into());
    };
    tx.rollback().await?;
    while let Some(row) = rows.try_next().await? {
        println!("{row:?}");
    }
    Ok(())
}
