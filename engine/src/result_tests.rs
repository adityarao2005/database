use super::errors::ExecutionError;
use super::*;
use std::{
    collections::VecDeque,
    future::{Future, poll_fn},
    sync::atomic::{AtomicUsize, Ordering},
    task::Waker,
};

struct Source {
    values: VecDeque<Result<Vec<Value>, RowStreamError>>,
    polls: Arc<AtomicUsize>,
    drops: Arc<AtomicUsize>,
    pending: bool,
}
impl Drop for Source {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}
impl Stream for Source {
    type Item = Result<Vec<Value>, RowStreamError>;
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        this.polls.fetch_add(1, Ordering::SeqCst);
        if this.pending {
            this.pending = false;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        Poll::Ready(this.values.pop_front())
    }
}
fn metadata() -> Arc<[Column]> {
    vec![Column {
        name: "key".into(),
        data_type: DataType::Int,
    }]
    .into()
}
fn source(values: Vec<Result<Vec<Value>, RowStreamError>>) -> Source {
    Source {
        values: values.into(),
        polls: Arc::default(),
        drops: Arc::default(),
        pending: false,
    }
}
fn next(rows: &mut RowSet) -> Poll<Option<Result<Vec<Value>, RowStreamError>>> {
    Pin::new(rows).poll_next(&mut Context::from_waker(Waker::noop()))
}

#[test]
fn test_metadata_exists_before_poll_and_survives_eof() {
    let source = source(vec![]);
    let drops = source.drops.clone();
    let mut rows = RowSet::new(metadata(), source);
    assert_eq!(rows.columns(), metadata().as_ref());
    assert!(matches!(next(&mut rows), Poll::Ready(None)));
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    assert_eq!(rows.columns()[0].name, "key");
}

#[test]
fn test_width_and_source_errors_are_terminal_and_release_source() {
    for error in [
        Ok(vec![]),
        Err(ExecutionError::Backend("injected delivery failure".into()).into()),
    ] {
        let source = source(vec![error, Ok(vec![Value::Int(2)])]);
        let (polls, drops) = (source.polls.clone(), source.drops.clone());
        let failures = Arc::new(AtomicUsize::new(0));
        let flag = failures.clone();
        let mut rows = RowSet::new(metadata(), source);
        rows.add_error_handler(move || {
            flag.fetch_add(1, Ordering::SeqCst);
        });
        assert!(matches!(next(&mut rows), Poll::Ready(Some(Err(_)))));
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        assert!(matches!(next(&mut rows), Poll::Ready(None)));
        assert_eq!(polls.load(Ordering::SeqCst), 1);
        assert_eq!(failures.load(Ordering::SeqCst), 1);
    }
}

#[test]
fn test_cancelled_row_wait_keeps_cursor_and_close_cancels_source() {
    let mut source = source(vec![Ok(vec![Value::Int(7)])]);
    source.pending = true;
    let drops = source.drops.clone();
    let mut rows = RowSet::new(metadata(), source);
    {
        let mut wait = std::pin::pin!(poll_fn(|cx| Pin::new(&mut rows).poll_next(cx)));
        assert!(
            wait.as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
    }
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    assert!(matches!(next(&mut rows), Poll::Ready(Some(Ok(row))) if row == vec![Value::Int(7)]));
    rows.close();
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    assert!(matches!(next(&mut rows), Poll::Ready(None)));
    assert_eq!(rows.columns().len(), 1);
}

#[test]
fn test_abandoned_cursor_drops_unpolled_source_without_producing_rows() {
    let source = source(vec![Ok(vec![Value::Int(1)])]);
    let (polls, drops) = (source.polls.clone(), source.drops.clone());
    drop(RowSet::new(metadata(), source));
    assert_eq!(polls.load(Ordering::SeqCst), 0);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}
