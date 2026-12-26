//! A few MiB of empty repeated messages can expand into millions of values
//! before ordinary validation. Use Prost's field reader to count them in place.
//! Field paths below follow database_v1.proto. Prost still decodes all values.

use prost::encoding::{DecodeContext, WireType, decode_key, decode_varint, skip_field};

use crate::{ProtocolError, Result, bounded, v1::Limits};

/// Visit length-delimited fields and unpacked enums along a fixed path. Count across
/// split occurrences of a parent field, which Protobuf can merge on decode.
fn visit(mut input: &[u8], path: &[u32], f: &mut impl FnMut(&[u8]) -> Result<()>) -> Result<()> {
    let Some((&field, rest)) = path.split_first() else {
        return f(input);
    };
    while !input.is_empty() {
        let (tag, wire) = decode_key(&mut input).map_err(ProtocolError::Malformed)?;
        if tag == field && wire == WireType::LengthDelimited {
            let size =
                prost::decode_length_delimiter(&mut input).map_err(ProtocolError::Malformed)?;
            let (value, tail) = input
                .split_at_checked(size)
                .ok_or(ProtocolError::Invalid("field length"))?;
            visit(value, rest, f)?;
            input = tail;
        } else {
            let before = input;
            skip_field(wire, tag, &mut input, DecodeContext::default())
                .map_err(ProtocolError::Malformed)?;
            if tag == field && rest.is_empty() && wire == WireType::Varint {
                f(&before[..before.len() - input.len()])?;
            }
        }
    }
    Ok(())
}

pub fn features(input: &[u8], path: &[u32]) -> Result<()> {
    let mut count = 0;
    visit(input, path, &mut |mut values| {
        while !values.is_empty() {
            decode_varint(&mut values).map_err(ProtocolError::Malformed)?;
            count += 1;
            bounded("feature count", count, crate::FEATURES.len() as u64)?;
        }
        Ok(())
    })
}

pub fn count(input: &[u8], path: &[u32], field: &'static str, limit: u32) -> Result<()> {
    let mut count = 0;
    visit(input, path, &mut |_| {
        count += 1;
        bounded(field, count, limit.into())
    })
}

pub fn rows(input: &[u8], path: &[u32], limits: &Limits) -> Result<()> {
    let mut rows = 0;
    visit(input, path, &mut |row| {
        rows += 1;
        bounded("page rows", rows, limits.max_page_rows.into())?;
        bounded("row bytes", row.len(), limits.max_encoded_row_bytes)?;
        count(row, &[1], "values", limits.max_columns)
    })
}
