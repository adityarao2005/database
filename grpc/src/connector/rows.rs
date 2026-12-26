use std::{sync::Arc, vec::IntoIter};

use database_protocol::{
    Codec,
    v1::{self, fetch_rows_reply::Outcome},
};
use engine::helpers::{
    Column, ResultSet, RowSet,
    errors::{ExecutionError, RowStreamError},
};
use futures_util::stream;
use tokio::{sync::oneshot, time::sleep};

use super::{CallError, Transport, rpc, values, worker::renewal_delay};
use crate::{codec::with_limits, database_client::DatabaseClient};

struct Cursor<T> {
    client: DatabaseClient<T>,
    codec: Codec,
    opened: v1::RowsOpened,
    columns: Arc<[Column]>,
    lease: oneshot::Sender<()>,
    sequence: u64,
    buffered: IntoIter<v1::Row>,
    eof: bool,
}

pub(super) fn open<T: Transport>(
    client: DatabaseClient<T>,
    codec: Codec,
    opened: v1::RowsOpened,
) -> Result<ResultSet, CallError> {
    let columns = values::columns(&opened.columns).map_err(|_| CallError::Lost)?;
    let (lease, dropped) = oneshot::channel();
    tokio::spawn(maintain(
        client.clone(),
        codec.clone(),
        opened.result_id.clone(),
        dropped,
    ));
    let cursor = Cursor {
        client,
        codec,
        opened,
        columns: columns.clone(),
        lease,
        sequence: 0,
        buffered: Vec::new().into_iter(),
        eof: false,
    };
    // try_unfold owns the pending fetch across cancelled next() calls. It
    // drops the lease on EOF, a terminal error, or early RowSet::close.
    let source = stream::try_unfold(cursor, |mut cursor| async move {
        if cursor.buffered.len() == 0 && !cursor.eof {
            cursor.fetch().await?;
        }
        let Some(row) = cursor.buffered.next() else {
            return Ok(None);
        };
        let values = values::row(row, &cursor.columns)?;
        Ok(Some((values, cursor)))
    });
    Ok(ResultSet::Rows(RowSet::new(columns, source)))
}

fn lost() -> RowStreamError {
    ExecutionError::ConnectionLost("remote result unavailable".into()).into()
}

impl<T: Transport> Cursor<T> {
    async fn fetch(&mut self) -> Result<(), RowStreamError> {
        if self.lease.is_closed() || tokio::runtime::Handle::try_current().is_err() {
            return Err(lost());
        }
        let request = v1::FetchRowsRequest {
            result_id: self.opened.result_id.clone(),
            sequence: self.sequence,
        };
        self.codec.validate(&request).map_err(|_| lost())?;
        let reply = with_limits(&self.codec, rpc(self.client.fetch_rows(request.clone())))
            .await
            .map_err(|_| lost())?;
        reply
            .check_request(&request, &self.opened)
            .map_err(|_| lost())?;
        match reply.outcome.ok_or_else(lost)? {
            Outcome::Page(page) => {
                self.eof = page.eof;
                if !self.eof {
                    self.sequence = self.sequence.checked_add(1).ok_or_else(lost)?;
                }
                self.buffered = page.rows.into_iter();
                Ok(())
            }
            Outcome::Failure(error) => Err(CallError::Peer(error).execution().into()),
        }
    }
}

// Results have their own leases, including after session close. Keep the
// cleanup task on the opening runtime even if a different thread drops rows.
async fn maintain<T: Transport>(
    mut client: DatabaseClient<T>,
    codec: Codec,
    id: Vec<u8>,
    mut dropped: oneshot::Receiver<()>,
) {
    let delay = renewal_delay(codec.limits().result_idle_ms);
    let renew = v1::RenewRequest {
        session_id: None,
        result_ids: vec![id.clone()],
    };
    loop {
        tokio::select! {
            _ = &mut dropped => break,
            _ = sleep(delay) => {}
        }
        if codec.validate(&renew).is_err() {
            break;
        }
        let result = tokio::select! {
            _ = &mut dropped => break,
            result = with_limits(&codec, rpc(client.renew(renew.clone()))) => result,
        };
        let Ok(reply) = result else { break };
        if reply.check_request(&renew).is_err() || reply.live_result_ids != renew.result_ids {
            break;
        }
    }
    dropped.close();
    let release = v1::ResultRequest { result_id: id };
    if codec.validate(&release).is_ok() {
        let _ = rpc(client.release_result(release)).await;
    }
}
