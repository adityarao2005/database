//! Optional ordered-index implementation shared by the local storage providers.
//! Entries are derived state: providers publish a rebuilt index with their row
//! snapshot, and persist definitions rather than this implementation's layout.
use super::{
    StorageError, StorageManager,
    rows::IndexSearch,
    schema::{IndexAccess, IndexDefinition},
};
use engine::helpers::{DataType, Value};
use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet, HashSet},
    ops::Bound,
};

#[derive(Clone, Debug)]
enum Part {
    Min,
    Value(Value),
    Max,
}
impl Part {
    fn rank(&self) -> u8 {
        match self {
            Self::Min => 0,
            Self::Value(Value::Null) => 1,
            Self::Value(Value::Boolean(_)) => 2,
            Self::Value(Value::Int(_)) => 3,
            Self::Value(Value::Float(_)) => 4,
            Self::Value(Value::String(_)) => 5,
            Self::Value(Value::Date(_)) => 6,
            Self::Value(Value::Time(_)) => 7,
            Self::Max => 8,
            Self::Value(_) => unreachable!("unsupported index value"),
        }
    }
}
impl Ord for Part {
    fn cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Value(a), Self::Value(b)) => match (a, b) {
                (Value::Boolean(a), Value::Boolean(b)) => a.cmp(b),
                (Value::Int(a), Value::Int(b)) => a.cmp(b),
                // Finite values only; SQL considers negative and positive zero equal.
                (Value::Float(a), Value::Float(b)) => a.partial_cmp(b).expect("finite index key"),
                (Value::String(a), Value::String(b)) => a.cmp(b),
                (Value::Date(a), Value::Date(b)) => a.cmp(b),
                (Value::Time(a), Value::Time(b)) => a.cmp(b),
                _ => self.rank().cmp(&other.rank()),
            },
            _ => self.rank().cmp(&other.rank()),
        }
    }
}
impl PartialOrd for Part {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for Part {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for Part {}

/// Checks whether a lookup can preserve SQL comparison semantics without a cast.
/// Text lengths do not affect comparison compatibility.
pub fn matches_type(value: &Value, ty: &DataType) -> bool {
    matches!(
        (value, ty),
        (Value::Int(_), DataType::Int)
            | (Value::Boolean(_), DataType::Boolean)
            | (Value::Date(_), DataType::Date)
            | (Value::Time(_), DataType::Time)
            | (
                Value::String(_),
                DataType::Char { .. } | DataType::Varchar { .. }
            )
    ) || matches!((value,ty), (Value::Float(f), DataType::Float) if f.is_finite())
}
fn invalid(message: &str) -> StorageError {
    StorageError::InvalidInput(message.into())
}

#[derive(Clone, Debug, PartialEq)]
pub struct OrderedIndex {
    pub id: u64,
    pub table_id: u64,
    pub name: String,
    pub columns: Vec<u64>,
    pub is_unique: bool,
    pub access: IndexAccess,
    positions: Vec<usize>,
    types: Vec<DataType>,
    entries: BTreeMap<Vec<Part>, BTreeSet<u64>>,
}
impl OrderedIndex {
    pub fn new<SM: StorageManager<TableId = u64, ColumnId = u64, IndexId = u64>>(
        id: u64,
        request: super::schema::CreateIndex<SM>,
        columns: &[(u64, DataType)],
    ) -> Result<Self, StorageError> {
        if id == 0 || request.name.is_empty() || request.columns.is_empty() {
            return Err(invalid("index requires an ID, name and columns"));
        }
        let mut seen = HashSet::new();
        let mut positions = Vec::new();
        let mut types = Vec::new();
        for id in &request.columns {
            if !seen.insert(id) {
                return Err(invalid("repeated index column"));
            }
            let pos = columns
                .iter()
                .position(|(c, _)| c == id)
                .ok_or_else(|| invalid("unknown index column"))?;
            positions.push(pos);
            types.push(columns[pos].1.clone());
        }
        Ok(Self {
            id,
            table_id: request.table_id,
            name: request.name,
            columns: request.columns,
            is_unique: request.is_unique,
            access: request.access,
            positions,
            types,
            entries: BTreeMap::new(),
        })
    }
    pub fn definition<SM: StorageManager<TableId = u64, ColumnId = u64, IndexId = u64>>(
        &self,
    ) -> IndexDefinition<SM> {
        IndexDefinition {
            id: self.id,
            table_id: self.table_id,
            name: self.name.clone(),
            columns: self.columns.clone().into(),
            is_unique: self.is_unique,
            access: self.access,
        }
    }
    /// Construct privately, then replace only after all rows and uniqueness pass.
    pub fn rebuild(
        &mut self,
        rows: impl IntoIterator<Item = Result<(u64, Vec<Value>), StorageError>>,
    ) -> Result<(), StorageError> {
        let mut entries: BTreeMap<Vec<Part>, BTreeSet<u64>> = BTreeMap::new();
        for row in rows {
            let (id, values) = row?;
            let mut key = Vec::new();
            let mut null = false;
            for (&pos, ty) in self.positions.iter().zip(&self.types) {
                let value = values
                    .get(pos)
                    .ok_or_else(|| invalid("invalid indexed row width"))?;
                if matches!(value, Value::Null) {
                    null = true;
                } else if !matches_type(value, ty) {
                    return Err(invalid("invalid indexed value type"));
                }
                key.push(Part::Value(value.clone()));
            }
            key.push(Part::Value(Value::Null));
            let ids = entries.entry(key).or_default();
            if self.is_unique && !null && !ids.is_empty() {
                return Err(StorageError::ConstraintViolation(format!(
                    "duplicate index key: {}",
                    self.name
                )));
            }
            ids.insert(id);
        }
        self.entries = entries;
        Ok(())
    }
    fn parts(&self, values: &[Value]) -> Result<Vec<Part>, StorageError> {
        for (value, ty) in values.iter().zip(&self.types) {
            if !matches_type(value, ty) {
                return Err(invalid("index search type mismatch"));
            }
        }
        Ok(values.iter().cloned().map(Part::Value).collect())
    }
    pub fn lookup(&self, search: IndexSearch) -> Result<Vec<u64>, StorageError> {
        search.validate(self.access, self.columns.len())?;
        match search {
            IndexSearch::Exact { key } => {
                let mut key = self.parts(&key)?;
                key.push(Part::Value(Value::Null));
                Ok(self
                    .entries
                    .get(&key)
                    .into_iter()
                    .flatten()
                    .copied()
                    .collect())
            }
            IndexSearch::PrefixRange {
                prefix,
                lower,
                upper,
            } => {
                let prefix = self.parts(&prefix)?;
                let bound = |value: Bound<Value>, low: bool| -> Result<Vec<Part>, StorageError> {
                    let mut key = prefix.clone();
                    let fill = match value {
                        Bound::Included(v) | Bound::Excluded(v) => {
                            if !matches_type(&v, &self.types[key.len()]) {
                                return Err(invalid("index bound type mismatch"));
                            }
                            let included =
                                matches!(if low { &lower } else { &upper }, Bound::Included(_));
                            key.push(Part::Value(v));
                            if low == included {
                                Part::Min
                            } else {
                                Part::Max
                            }
                        }
                        Bound::Unbounded => {
                            if low {
                                Part::Min
                            } else {
                                Part::Max
                            }
                        }
                    };
                    key.resize(self.columns.len() + 1, fill);
                    Ok(key)
                };
                // An extra sentinel makes inclusive/exclusive full-key bounds precise.
                let lo = bound(lower.clone(), true)?;
                let hi = bound(upper.clone(), false)?;
                if let (
                    Bound::Included(a) | Bound::Excluded(a),
                    Bound::Included(b) | Bound::Excluded(b),
                ) = (&lower, &upper)
                    && Part::Value(a.clone()) > Part::Value(b.clone())
                {
                    return Err(invalid("reversed index bounds"));
                }
                if lo >= hi {
                    return Ok(vec![]);
                }
                Ok(self
                    .entries
                    .range(lo..hi)
                    .flat_map(|(_, ids)| ids.iter().copied())
                    .collect())
            }
        }
    }
}
