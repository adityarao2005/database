use chrono::{Datelike, NaiveDate, NaiveTime, Timelike};

use crate::{ProtocolError, Result, WireMessage, bounded, required, v1::*};

impl From<NaiveDate> for Date {
    fn from(date: NaiveDate) -> Self {
        Self {
            year: date.year(),
            month: date.month(),
            day: date.day(),
        }
    }
}

impl TryFrom<Date> for NaiveDate {
    type Error = ProtocolError;

    fn try_from(date: Date) -> Result<Self> {
        Self::from_ymd_opt(date.year, date.month, date.day).ok_or(ProtocolError::Invalid("date"))
    }
}

impl From<NaiveTime> for Time {
    fn from(time: NaiveTime) -> Self {
        Self {
            seconds_from_midnight: time.num_seconds_from_midnight(),
            nanoseconds: time.nanosecond(),
        }
    }
}

impl TryFrom<Time> for NaiveTime {
    type Error = ProtocolError;

    fn try_from(time: Time) -> Result<Self> {
        // The direct constructor restricts leap seconds to second 59.
        // with_nanosecond preserves every representation Chrono can produce.
        Self::from_num_seconds_from_midnight_opt(time.seconds_from_midnight, 0)
            .and_then(|t| t.with_nanosecond(time.nanoseconds))
            .ok_or(ProtocolError::Invalid("time"))
    }
}

impl WireMessage for Date {
    fn check(&self, _: &Limits) -> Result<()> {
        NaiveDate::try_from(*self).map(drop)
    }
}

impl WireMessage for Time {
    fn check(&self, _: &Limits) -> Result<()> {
        NaiveTime::try_from(*self).map(drop)
    }
}

impl WireMessage for Value {
    fn check(&self, limits: &Limits) -> Result<()> {
        use value::Kind;
        match required("value kind", &self.kind)? {
            Kind::Floating(n) if !n.is_finite() => Err(ProtocolError::Invalid("float")),
            Kind::Text(text) => bounded("text bytes", text.len(), limits.max_text_bytes),
            Kind::Date(date) => date.check(limits),
            Kind::Time(time) => time.check(limits),
            Kind::Null(_) | Kind::Boolean(_) | Kind::Integer(_) | Kind::Floating(_) => Ok(()),
        }
    }
}

impl WireMessage for SqlType {
    fn check(&self, _: &Limits) -> Result<()> {
        use SqlTypeKind::*;
        match self.kind() {
            // Prost's enum getter also maps unknown numbers to the sentinel.
            SqlTypeUnspecified => return Err(ProtocolError::Invalid("SQL type")),
            SqlTypeChar if self.length == 0 => return Err(ProtocolError::Invalid("CHAR length")),
            SqlTypeChar | SqlTypeVarchar => {
                usize::try_from(self.length).map_err(|_| ProtocolError::Invalid("text length"))?;
            }
            _ if self.length != 0 => return Err(ProtocolError::Invalid("non-text length")),
            _ => {}
        }
        Ok(())
    }
}

impl WireMessage for Column {
    fn check(&self, limits: &Limits) -> Result<()> {
        bounded("column name bytes", self.name.len(), limits.max_text_bytes)?;
        required("column type", &self.r#type)?.check(limits)
    }
}
