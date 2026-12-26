use prost::Message;

use crate::{
    MAX_METADATA_BYTES, ProtocolError, Result, WireMessage, bounded, handle, preflight, required,
    v1::*,
};

impl WireMessage for Command {
    fn check(&self, _: &Limits) -> Result<()> {
        required("command kind", &self.kind).map(|_| ())
    }
}

impl WireMessage for Dml {
    fn check(&self, _: &Limits) -> Result<()> {
        // Any u64 count is valid. Absence carries its own meaning.
        Ok(())
    }
}

impl WireMessage for RowsOpened {
    fn preflight(bytes: &[u8], limits: &Limits) -> Result<()> {
        preflight::count(bytes, &[2], "columns", limits.max_columns)
    }

    fn max_bytes(_: &Limits) -> u64 {
        MAX_METADATA_BYTES
    }

    fn check(&self, limits: &Limits) -> Result<()> {
        handle(&self.result_id)?;
        bounded("columns", self.columns.len(), limits.max_columns.into())?;
        for column in &self.columns {
            column.check(limits)?;
        }
        Ok(())
    }
}

impl WireMessage for Row {
    fn preflight(bytes: &[u8], limits: &Limits) -> Result<()> {
        preflight::count(bytes, &[1], "values", limits.max_columns)
    }

    fn max_bytes(limits: &Limits) -> u64 {
        limits.max_encoded_row_bytes
    }

    fn check(&self, limits: &Limits) -> Result<()> {
        bounded("values", self.values.len(), limits.max_columns.into())?;
        for value in &self.values {
            value.check(limits)?;
        }
        Ok(())
    }
}

impl WireMessage for RowPage {
    fn preflight(bytes: &[u8], limits: &Limits) -> Result<()> {
        preflight::rows(bytes, &[1], limits)
    }

    fn max_bytes(limits: &Limits) -> u64 {
        limits.max_encoded_page_bytes
    }

    fn check(&self, limits: &Limits) -> Result<()> {
        bounded("page rows", self.rows.len(), limits.max_page_rows.into())?;
        let Some(first) = self.rows.first() else {
            return if self.eof {
                Ok(())
            } else {
                Err(ProtocolError::Invalid("empty nonterminal page"))
            };
        };
        for row in &self.rows {
            if row.values.len() != first.values.len() {
                return Err(ProtocolError::RowWidth {
                    expected: first.values.len(),
                    actual: row.values.len(),
                });
            }
            row.check(limits)?;
            bounded("row bytes", row.encoded_len(), limits.max_encoded_row_bytes)?;
        }
        Ok(())
    }
}

impl WireMessage for FetchRowsRequest {
    fn max_bytes(limits: &Limits) -> u64 {
        limits.max_request_bytes
    }

    fn check(&self, _: &Limits) -> Result<()> {
        handle(&self.result_id)
    }
}

impl WireMessage for FetchRowsReply {
    fn preflight(bytes: &[u8], limits: &Limits) -> Result<()> {
        preflight::rows(bytes, &[2, 1], limits)
    }

    fn max_bytes(limits: &Limits) -> u64 {
        limits.max_encoded_page_bytes
    }

    fn check(&self, limits: &Limits) -> Result<()> {
        use fetch_rows_reply::Outcome;
        match required("fetch outcome", &self.outcome)? {
            Outcome::Page(page) => page.check(limits),
            Outcome::Failure(failure) => failure.check(limits),
        }
    }
}

impl FetchRowsReply {
    /// Match a validated page to the fetch and the metadata retained at execute
    /// time. Even a uniformly shaped page can have the wrong width.
    pub fn check_request(&self, request: &FetchRowsRequest, result: &RowsOpened) -> Result<()> {
        if request.result_id != result.result_id || self.sequence != request.sequence {
            return Err(ProtocolError::Invalid("fetch result or sequence"));
        }
        if let fetch_rows_reply::Outcome::Page(page) = required("fetch outcome", &self.outcome)? {
            for row in &page.rows {
                if row.values.len() != result.columns.len() {
                    return Err(ProtocolError::RowWidth {
                        expected: result.columns.len(),
                        actual: row.values.len(),
                    });
                }
            }
        }
        Ok(())
    }
}

impl WireMessage for ResultRequest {
    fn max_bytes(limits: &Limits) -> u64 {
        limits.max_request_bytes
    }

    fn check(&self, _: &Limits) -> Result<()> {
        handle(&self.result_id)
    }
}
