//! Private, temporary result files. Files close before their path is removed.
use std::{
    fs::{File, OpenOptions},
    io::{self, BufReader, BufWriter, Read, Seek, Write},
    path::PathBuf,
    pin::Pin,
    sync::atomic::{AtomicU64, Ordering},
    task::{Context, Poll},
};

use super::limits::Reservation;
use chrono::{NaiveTime, Timelike};
use engine::helpers::{
    Value,
    errors::{ExecutionError, RowStreamError},
};
use futures_core::Stream;

static NEXT_FILE: AtomicU64 = AtomicU64::new(0);

#[cfg(test)]
thread_local! {
    static FAULT: std::cell::Cell<u8> = const { std::cell::Cell::new(0) };
    static CREATED: std::cell::RefCell<Vec<PathBuf>> = const { std::cell::RefCell::new(Vec::new()) };
}
#[cfg(test)]
pub(crate) fn fail_next_write() {
    FAULT.set(1);
}
#[cfg(test)]
pub(crate) fn corrupt_next_result() {
    FAULT.set(2);
}
#[cfg(test)]
pub(crate) fn created_paths() -> Vec<PathBuf> {
    CREATED.with(|p| std::mem::take(&mut *p.borrow_mut()))
}

struct TempPath(PathBuf);
impl Drop for TempPath {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

pub(super) struct Writer {
    file: BufWriter<File>,
    path: TempPath,
    reservation: Option<Reservation>,
    count: u64,
    width: usize,
    max_text: u64,
}

pub(super) struct Reader {
    file: BufReader<File>,
    _path: TempPath,
    _reservation: Option<Reservation>,
    remaining: u64,
    width: usize,
    max_text: u64,
}

pub(super) fn error(error: io::Error) -> ExecutionError {
    match error.kind() {
        io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded => {
            ExecutionError::ResourceExhausted(error.to_string())
        }
        _ => ExecutionError::Backend(format!("temporary result I/O: {error}")),
    }
}

impl Write for Writer {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        // Reserve before buffering so every tag, length prefix and payload
        // counts even when the file has not reached its first flush.
        if let Some(reservation) = &mut self.reservation {
            reservation.grow(data.len() as u64)?;
        }
        self.file.write_all(data)?;
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

impl Writer {
    pub fn new(width: usize, reservation: Option<Reservation>) -> io::Result<Self> {
        for _ in 0..100 {
            let id = NEXT_FILE.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir()
                .join(format!("database-result-{}-{id}.tmp", std::process::id()));
            let mut options = OpenOptions::new();
            options.read(true).write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            match options.open(&path) {
                Ok(file) => {
                    #[cfg(test)]
                    CREATED.with(|p| p.borrow_mut().push(path.clone()));
                    return Ok(Self {
                        file: BufWriter::new(file),
                        path: TempPath(path),
                        reservation,
                        count: 0,
                        width,
                        max_text: 0,
                    });
                }
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(e),
            }
        }
        Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "cannot allocate temporary result file",
        ))
    }

    pub fn append(&mut self, row: &[Value]) -> io::Result<()> {
        #[cfg(test)]
        if FAULT.get() == 1 {
            FAULT.set(0);
            return Err(io::Error::other("injected spool write failure"));
        }
        if row.len() != self.width {
            return Err(corrupt("invalid spool row width"));
        }
        for value in row {
            let length = match value {
                Value::String(s) => s.len(),
                Value::Date(d) => d.to_string().len(),
                _ => 0,
            };
            self.max_text = self.max_text.max(length as u64);
            write_value(self, value)?;
        }
        self.count += 1;
        Ok(())
    }

    pub fn finish(mut self) -> io::Result<Reader> {
        self.file.flush()?;
        let mut file = self.file.into_inner().map_err(|e| e.into_error())?;
        file.rewind()?;
        #[cfg(test)]
        if FAULT.get() == 2 {
            FAULT.set(0);
            file.set_len(0)?;
        }
        Ok(Reader {
            file: BufReader::new(file),
            _path: self.path,
            _reservation: self.reservation,
            remaining: self.count,
            width: self.width,
            max_text: self.max_text,
        })
    }
}

impl Reader {
    pub fn next_record(&mut self) -> io::Result<Option<Vec<Value>>> {
        if self.remaining == 0 {
            return Ok(None);
        }
        let mut row = Vec::with_capacity(self.width);
        for _ in 0..self.width {
            row.push(read_value(&mut self.file, self.max_text)?);
        }
        self.remaining -= 1;
        Ok(Some(row))
    }
}

impl Stream for Reader {
    type Item = Result<Vec<Value>, RowStreamError>;
    fn poll_next(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.get_mut().next_record() {
            Ok(row) => Poll::Ready(row.map(Ok)),
            Err(e) => Poll::Ready(Some(Err(error(e).into()))),
        }
    }
}

fn corrupt(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
fn write_text(writer: &mut impl Write, value: &str) -> io::Result<()> {
    writer.write_all(&(value.len() as u64).to_le_bytes())?;
    writer.write_all(value.as_bytes())
}
fn write_value(writer: &mut impl Write, value: &Value) -> io::Result<()> {
    match value {
        Value::Null => writer.write_all(&[0]),
        Value::Int(n) => {
            writer.write_all(&[1])?;
            writer.write_all(&n.to_le_bytes())
        }
        Value::Float(n) if n.is_finite() => {
            writer.write_all(&[2])?;
            writer.write_all(&n.to_le_bytes())
        }
        Value::Boolean(b) => writer.write_all(&[3, u8::from(*b)]),
        Value::String(s) => {
            writer.write_all(&[4])?;
            write_text(writer, s)
        }
        Value::Date(d) => {
            writer.write_all(&[5])?;
            write_text(writer, &d.to_string())
        }
        Value::Time(t) => {
            writer.write_all(&[6])?;
            writer.write_all(&t.num_seconds_from_midnight().to_le_bytes())?;
            writer.write_all(&t.nanosecond().to_le_bytes())
        }
        _ => Err(corrupt("unsupported spool value")),
    }
}
fn bytes<const N: usize>(reader: &mut impl Read) -> io::Result<[u8; N]> {
    let mut bytes = [0; N];
    reader.read_exact(&mut bytes)?;
    Ok(bytes)
}
fn read_text(reader: &mut impl Read, max_text: u64) -> io::Result<String> {
    let size = u64::from_le_bytes(bytes(reader)?);
    if size > max_text {
        return Err(corrupt("invalid spool text length"));
    }
    let size = usize::try_from(size).map_err(|_| corrupt("spool text too large"))?;
    let mut text = vec![0; size];
    reader.read_exact(&mut text)?;
    String::from_utf8(text).map_err(|_| corrupt("invalid spool text"))
}
fn read_value(reader: &mut impl Read, max_text: u64) -> io::Result<Value> {
    Ok(match bytes::<1>(reader)?[0] {
        0 => Value::Null,
        1 => Value::Int(i64::from_le_bytes(bytes(reader)?)),
        2 => {
            let value = f64::from_le_bytes(bytes(reader)?);
            if !value.is_finite() {
                return Err(corrupt("non-finite spool float"));
            }
            Value::Float(value)
        }
        3 => match bytes::<1>(reader)?[0] {
            0 => Value::Boolean(false),
            1 => Value::Boolean(true),
            _ => return Err(corrupt("invalid spool Boolean")),
        },
        4 => Value::String(read_text(reader, max_text)?),
        5 => Value::Date(
            read_text(reader, max_text)?
                .parse()
                .map_err(|_| corrupt("invalid spool date"))?,
        ),
        6 => {
            let seconds = u32::from_le_bytes(bytes(reader)?);
            let nanos = u32::from_le_bytes(bytes(reader)?);
            Value::Time(
                NaiveTime::from_num_seconds_from_midnight_opt(seconds, 0)
                    .and_then(|t| t.with_nanosecond(nanos))
                    .ok_or_else(|| corrupt("invalid spool time"))?,
            )
        }
        _ => return Err(corrupt("invalid spool value tag")),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn test_spool_round_trip_and_cleanup() {
        let values = vec![
            Value::Null,
            Value::Int(i64::MIN),
            Value::Float(1.5),
            Value::Boolean(true),
            Value::String("é日\0".into()),
            Value::Date("2026-12-25".parse().unwrap()),
            Value::Time("12:30:00.123".parse().unwrap()),
            Value::Time(NaiveTime::MIN.with_nanosecond(1_999_999_999).unwrap()),
        ];
        let mut writer = Writer::new(values.len(), None).unwrap();
        let path = writer.path.0.clone();
        writer.append(&values).unwrap();
        let mut reader = writer.finish().unwrap();
        assert!(path.exists());
        assert_eq!(reader.next_record().unwrap(), Some(values));
        assert!(reader.next_record().unwrap().is_none());
        drop(reader);
        assert!(!path.exists());
    }
    #[test]
    fn test_failed_production_and_truncated_delivery_cleanup() {
        let mut writer = Writer::new(1, None).unwrap();
        let path = writer.path.0.clone();
        assert!(writer.append(&[Value::Float(f64::NAN)]).is_err());
        drop(writer);
        assert!(!path.exists());
        let mut writer = Writer::new(1, None).unwrap();
        writer.append(&[Value::Int(4)]).unwrap();
        let path = writer.path.0.clone();
        let mut reader = writer.finish().unwrap();
        reader.file.get_mut().set_len(0).unwrap();
        assert!(reader.next_record().is_err());
        drop(reader);
        assert!(!path.exists());
    }
}
