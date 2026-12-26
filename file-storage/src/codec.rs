//! Version-1 encoding, independent of SQL parser syntax trees.
use crate::buffer::{Blob, MAX_BLOB, corrupt};
use chrono::{NaiveTime, Timelike};
use engine::helpers::{DataType, Value};
use std::{
    collections::{BTreeMap, HashSet},
    io,
};

#[derive(Clone, Default)]
pub(crate) struct Catalog {
    pub last_table: u64,
    pub tables: BTreeMap<u64, Table>,
    pub last_index: u64,
    pub indexes: BTreeMap<u64, local_engine::storage::index::OrderedIndex>,
}
#[derive(Clone)]
pub(crate) struct Table {
    pub id: u64,
    pub name: String,
    pub columns: Vec<Column>,
    pub keys: Vec<Key>,
    pub last_row: u64,
    pub last_constraint: u64,
    pub rows: BTreeMap<u64, Blob>,
}
#[derive(Clone)]
pub(crate) struct Column {
    pub id: u64,
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
}
#[derive(Clone)]
pub(crate) struct Key {
    pub id: u64,
    pub name: String,
    pub primary: bool,
    pub columns: Vec<u64>,
}

#[derive(Default)]
struct Encoder(Vec<u8>);
impl Encoder {
    fn byte(&mut self, n: u8) {
        self.0.push(n);
    }
    fn number(&mut self, n: u64) {
        self.0.extend(n.to_le_bytes());
    }
    fn text(&mut self, s: &str) {
        self.number(s.len() as u64);
        self.0.extend(s.as_bytes());
    }
    fn finish(self) -> io::Result<Vec<u8>> {
        if self.0.len() > MAX_BLOB {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "encoded record exceeds 64 MiB",
            ));
        }
        Ok(self.0)
    }
    fn data_type(&mut self, t: &DataType) -> io::Result<()> {
        match t {
            DataType::Int => self.byte(1),
            DataType::Float => self.byte(2),
            DataType::Boolean => self.byte(3),
            DataType::Date => self.byte(4),
            DataType::Time => self.byte(5),
            DataType::Char { length } if *length > 0 => {
                self.byte(6);
                self.number(*length as u64);
            }
            DataType::Varchar { max_length } if *max_length > 0 => {
                self.byte(7);
                self.number(*max_length as u64);
            }
            _ => return Err(corrupt("unsupported stored column type")),
        }
        Ok(())
    }
    fn value(&mut self, value: &Value) -> io::Result<()> {
        match value {
            Value::Null => self.byte(0),
            Value::Int(n) => {
                self.byte(1);
                self.number(*n as u64);
            }
            Value::Float(n) if n.is_finite() => {
                self.byte(2);
                self.number(n.to_bits());
            }
            Value::Boolean(n) => {
                self.byte(3);
                self.byte(u8::from(*n));
            }
            Value::String(s) => {
                self.byte(4);
                self.text(s);
            }
            Value::Date(d) => {
                self.byte(5);
                self.text(&d.to_string());
            }
            // V1 text can represent a leap second only after second 59.
            // Retain the existing encoding for every time it can round-trip.
            Value::Time(t) if t.nanosecond() >= 1_000_000_000 && t.second() != 59 => {
                self.byte(7);
                self.0.extend(t.num_seconds_from_midnight().to_le_bytes());
                self.0.extend(t.nanosecond().to_le_bytes());
            }
            Value::Time(t) => {
                self.byte(6);
                self.text(&t.to_string());
            }
            _ => return Err(corrupt("unsupported or non-finite value")),
        }
        Ok(())
    }
}

struct Decoder<'a> {
    bytes: &'a [u8],
    position: usize,
}
impl<'a> Decoder<'a> {
    fn take(&mut self, len: usize) -> io::Result<&'a [u8]> {
        let end = self
            .position
            .checked_add(len)
            .filter(|end| *end <= self.bytes.len())
            .ok_or_else(|| corrupt("truncated record"))?;
        let result = &self.bytes[self.position..end];
        self.position = end;
        Ok(result)
    }
    fn byte(&mut self) -> io::Result<u8> {
        Ok(self.take(1)?[0])
    }
    fn number(&mut self) -> io::Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
    fn count(&mut self, minimum_bytes: usize) -> io::Result<usize> {
        let count =
            usize::try_from(self.number()?).map_err(|_| corrupt("record count overflow"))?;
        if count > (self.bytes.len() - self.position) / minimum_bytes {
            return Err(corrupt("invalid record count"));
        }
        Ok(count)
    }
    fn text(&mut self) -> io::Result<String> {
        let len = self.count(1)?;
        String::from_utf8(self.take(len)?.to_vec()).map_err(|_| corrupt("invalid UTF-8"))
    }
    fn boolean(&mut self) -> io::Result<bool> {
        match self.byte()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(corrupt("invalid Boolean")),
        }
    }
    fn finish(self) -> io::Result<()> {
        if self.position == self.bytes.len() {
            Ok(())
        } else {
            Err(corrupt("trailing record bytes"))
        }
    }
    fn data_type(&mut self) -> io::Result<DataType> {
        Ok(match self.byte()? {
            1 => DataType::Int,
            2 => DataType::Float,
            3 => DataType::Boolean,
            4 => DataType::Date,
            5 => DataType::Time,
            tag @ (6 | 7) => {
                let length = usize::try_from(self.number()?)
                    .map_err(|_| corrupt("column length overflow"))?;
                if length == 0 {
                    return Err(corrupt("zero column length"));
                }
                if tag == 6 {
                    DataType::Char { length }
                } else {
                    DataType::Varchar { max_length: length }
                }
            }
            _ => return Err(corrupt("unknown column type")),
        })
    }
    fn value(&mut self) -> io::Result<Value> {
        Ok(match self.byte()? {
            0 => Value::Null,
            1 => Value::Int(self.number()? as i64),
            2 => {
                let f = f64::from_bits(self.number()?);
                if !f.is_finite() {
                    return Err(corrupt("non-finite stored float"));
                }
                Value::Float(f)
            }
            3 => Value::Boolean(self.boolean()?),
            4 => Value::String(self.text()?),
            5 => Value::Date(
                self.text()?
                    .parse()
                    .map_err(|_| corrupt("invalid stored date"))?,
            ),
            6 => Value::Time(
                self.text()?
                    .parse()
                    .map_err(|_| corrupt("invalid stored time"))?,
            ),
            7 => {
                let seconds = u32::from_le_bytes(self.take(4)?.try_into().unwrap());
                let nanos = u32::from_le_bytes(self.take(4)?.try_into().unwrap());
                if seconds % 60 == 59 || nanos < 1_000_000_000 {
                    return Err(corrupt("noncanonical stored leap second"));
                }
                Value::Time(
                    NaiveTime::from_num_seconds_from_midnight_opt(seconds, 0)
                        .and_then(|time| time.with_nanosecond(nanos))
                        .ok_or_else(|| corrupt("invalid stored leap second"))?,
                )
            }
            _ => return Err(corrupt("unknown value tag")),
        })
    }
}

pub(crate) fn encode_row(values: &[Value]) -> io::Result<Vec<u8>> {
    if values.len() > 4096 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "row exceeds 4096 columns",
        ));
    }
    let mut e = Encoder::default();
    e.number(values.len() as u64);
    for value in values {
        e.value(value)?;
    }
    e.finish()
}
pub(crate) fn decode_row(bytes: &[u8]) -> io::Result<Vec<Value>> {
    let mut d = Decoder { bytes, position: 0 };
    let len = d.count(1)?;
    if len > 4096 {
        return Err(corrupt("row exceeds 4096 columns"));
    }
    let mut result = Vec::with_capacity(len);
    for _ in 0..len {
        result.push(d.value()?);
    }
    d.finish()?;
    Ok(result)
}
pub(crate) fn encode_catalog(catalog: &Catalog) -> io::Result<Vec<u8>> {
    let mut e = Encoder::default();
    e.number(catalog.last_table);
    e.number(catalog.tables.len() as u64);
    for table in catalog.tables.values() {
        e.number(table.id);
        e.text(&table.name);
        e.number(table.last_row);
        e.number(table.last_constraint);
        e.number(table.columns.len() as u64);
        for c in &table.columns {
            e.number(c.id);
            e.text(&c.name);
            e.data_type(&c.data_type)?;
            e.byte(u8::from(c.nullable));
        }
        e.number(table.keys.len() as u64);
        for key in &table.keys {
            e.number(key.id);
            e.text(&key.name);
            e.byte(u8::from(key.primary));
            e.number(key.columns.len() as u64);
            for c in &key.columns {
                e.number(*c);
            }
        }
        e.number(table.rows.len() as u64);
        for (id, blob) in &table.rows {
            e.number(*id);
            e.number(blob.head);
            e.number(blob.len);
        }
    }
    // Optional version-1 catalog extension. Old catalogs have no indexes.
    e.number(0x494e444558303031);
    e.number(catalog.last_index);
    e.number(catalog.indexes.len() as u64);
    for index in catalog.indexes.values() {
        e.number(index.id);
        e.number(index.table_id);
        e.text(&index.name);
        e.byte(u8::from(index.is_unique));
        e.byte(match index.access {
            local_engine::storage::schema::IndexAccess::Exact => 0,
            local_engine::storage::schema::IndexAccess::Ordered => 1,
        });
        e.number(index.columns.len() as u64);
        for id in &index.columns {
            e.number(*id);
        }
    }
    e.finish()
}
pub(crate) fn decode_catalog(bytes: &[u8]) -> io::Result<Catalog> {
    let mut d = Decoder { bytes, position: 0 };
    let last_table = d.number()?;
    let tables = d.count(48)?;
    let mut catalog = Catalog {
        last_table,
        tables: BTreeMap::new(),
        ..Catalog::default()
    };
    let mut names = HashSet::new();
    for _ in 0..tables {
        let id = d.number()?;
        let name = d.text()?;
        let last_row = d.number()?;
        let last_constraint = d.number()?;
        if id == 0 || id > last_table || name.is_empty() || !names.insert(name.clone()) {
            return Err(corrupt("invalid table identity"));
        }
        let count = d.count(18)?;
        if count == 0 || count > 4096 {
            return Err(corrupt("invalid column count"));
        }
        let mut columns = Vec::with_capacity(count);
        let mut ids = HashSet::new();
        let mut column_names = HashSet::new();
        for _ in 0..count {
            let id = d.number()?;
            let name = d.text()?;
            let data_type = d.data_type()?;
            let nullable = d.boolean()?;
            if id == 0 || name.is_empty() || !ids.insert(id) || !column_names.insert(name.clone()) {
                return Err(corrupt("invalid column identity"));
            }
            columns.push(Column {
                id,
                name,
                data_type,
                nullable,
            });
        }
        let count = d.count(26)?;
        let mut keys = Vec::with_capacity(count);
        let mut key_ids = HashSet::new();
        let mut key_names = HashSet::new();
        let mut primary_seen = false;
        for _ in 0..count {
            let key_id = d.number()?;
            let key_name = d.text()?;
            let primary = d.boolean()?;
            let count = d.count(8)?;
            if key_id == 0
                || key_id > last_constraint
                || key_name.is_empty()
                || !key_ids.insert(key_id)
                || !key_names.insert(key_name.clone())
                || count == 0
                || (primary && primary_seen)
            {
                return Err(corrupt("invalid key definition"));
            }
            primary_seen |= primary;
            let mut key_columns = Vec::with_capacity(count);
            let mut seen = HashSet::new();
            for _ in 0..count {
                let id = d.number()?;
                let column = columns
                    .iter()
                    .find(|c| c.id == id)
                    .ok_or_else(|| corrupt("unknown key column"))?;
                if !seen.insert(id) || (primary && column.nullable) {
                    return Err(corrupt("invalid key column"));
                }
                key_columns.push(id);
            }
            keys.push(Key {
                id: key_id,
                name: key_name,
                primary,
                columns: key_columns,
            });
        }
        let count = d.count(24)?;
        let mut rows = BTreeMap::new();
        for _ in 0..count {
            let id = d.number()?;
            let blob = Blob {
                head: d.number()?,
                len: d.number()?,
            };
            if id == 0
                || id > last_row
                || blob.head < 2
                || blob.len == 0
                || blob.len > MAX_BLOB as u64
                || rows.insert(id, blob).is_some()
            {
                return Err(corrupt("invalid row directory"));
            }
        }
        if catalog
            .tables
            .insert(
                id,
                Table {
                    id,
                    name,
                    columns,
                    keys,
                    last_row,
                    last_constraint,
                    rows,
                },
            )
            .is_some()
        {
            return Err(corrupt("duplicate table ID"));
        }
    }
    if d.position < bytes.len() {
        use local_engine::storage::{
            index::OrderedIndex,
            schema::{CreateIndex, IndexAccess},
        };
        if d.number()? != 0x494e444558303031 {
            return Err(corrupt("unknown catalog extension"));
        }
        catalog.last_index = d.number()?;
        let count = d.count(35)?;
        let mut names = HashSet::new();
        for _ in 0..count {
            let id = d.number()?;
            let table_id = d.number()?;
            let name = d.text()?;
            let is_unique = d.boolean()?;
            let access = match d.byte()? {
                0 => IndexAccess::Exact,
                1 => IndexAccess::Ordered,
                _ => return Err(corrupt("invalid index access")),
            };
            if id == 0
                || id > catalog.last_index
                || !names.insert(name.clone())
                || catalog.indexes.contains_key(&id)
            {
                return Err(corrupt("invalid index identity"));
            }
            let count = d.count(8)?;
            let mut columns = Vec::with_capacity(count);
            for _ in 0..count {
                columns.push(d.number()?);
            }
            let table = catalog
                .tables
                .get(&table_id)
                .ok_or_else(|| corrupt("missing index table"))?;
            let index = OrderedIndex::new::<crate::FileStorageManager>(
                id,
                CreateIndex {
                    table_id,
                    name,
                    columns,
                    is_unique,
                    access,
                },
                &table
                    .columns
                    .iter()
                    .map(|c| (c.id, c.data_type.clone()))
                    .collect::<Vec<_>>(),
            )
            .map_err(|e| corrupt(e.to_string()))?;
            catalog.indexes.insert(id, index);
        }
    }
    d.finish()?;
    Ok(catalog)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn time_values_keep_v1_text_except_for_unrepresentable_leap_positions() {
        for text in ["12:00:01.123", "23:59:60.500"] {
            let value = Value::Time(text.parse().unwrap());
            let mut v1 = 1u64.to_le_bytes().to_vec();
            v1.push(6);
            v1.extend((text.len() as u64).to_le_bytes());
            v1.extend(text.as_bytes());
            assert_eq!(encode_row(std::slice::from_ref(&value)).unwrap(), v1);
            assert_eq!(decode_row(&v1).unwrap(), [value]);
        }
        let leap = NaiveTime::from_hms_opt(12, 0, 0)
            .unwrap()
            .with_nanosecond(1_123_000_000)
            .unwrap();
        let bytes = encode_row(&[Value::Time(leap)]).unwrap();
        assert_eq!(bytes[8], 7);
        assert_eq!(decode_row(&bytes).unwrap(), [Value::Time(leap)]);
    }

    #[test]
    fn malformed_and_noncanonical_raw_times_are_rejected() {
        for (seconds, nanos) in [
            (86_400u32, 1_000_000_000u32),
            (59, 1_000_000_000),
            (3, 999_999_999),
            (3, 2_000_000_000),
        ] {
            let mut bytes = 1u64.to_le_bytes().to_vec();
            bytes.push(7);
            bytes.extend(seconds.to_le_bytes());
            bytes.extend(nanos.to_le_bytes());
            assert!(decode_row(&bytes).is_err());
        }
    }
}
