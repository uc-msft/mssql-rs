// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

use crate::core::TdsResult;
use crate::datatypes::sqldatatypes::TdsDataType;
use crate::error::Error;
use crate::io::packet_reader::TdsPacketReader;

pub(crate) fn metadata_vec<T, R: TdsPacketReader>(
    reader: &mut R,
    count: usize,
    initial: usize,
) -> TdsResult<Vec<T>> {
    if reader.has_decode_limits() {
        reader.claim_metadata_bytes(count.saturating_mul(size_of::<T>()))?;
        Ok(Vec::with_capacity(count))
    } else {
        Ok(Vec::with_capacity(initial))
    }
}

pub(crate) fn claim_decryption<R: TdsPacketReader>(
    reader: &mut R,
    base_type: TdsDataType,
    cipher_len: usize,
) -> TdsResult<()> {
    // Cipher length bounds plaintext length. Reserve the authentication and
    // decryption scratch before calling the platform crypto implementation.
    reader.claim_metadata_bytes(cipher_len.saturating_mul(2).saturating_add(32))?;
    reader.begin_decode_value(base_type);
    reader.claim_value_bytes(cipher_len)
}

/// Opt-in bounds for decoding a server response.
///
/// The response budget includes wire bytes, value reservations and metadata
/// reservations. It is deliberately conservative, not a serialized-output size.
/// A value reservation includes an allowance for UTF-8 or vector expansion.
/// Zero is a real bound, not an unlimited sentinel. A limit error retires the connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DecodeLimits {
    /// Cumulative budget across every result and drain of one request.
    pub max_response_bytes: usize,
    /// Maximum reservation for one column or output parameter.
    pub max_column_bytes: usize,
}

/// The configured budget that rejected a response.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DecodeLimitKind {
    /// The cumulative request-response budget.
    Response,
    /// The budget for one column value.
    Column,
}

#[derive(Debug)]
pub(crate) struct DecodeBudget {
    limits: DecodeLimits,
    response: usize,
    column: usize,
    column_input: usize,
    numerator: usize,
    denominator: usize,
    failed: Option<(DecodeLimitKind, usize, usize)>,
}

impl DecodeBudget {
    pub(crate) fn new(limits: DecodeLimits) -> Self {
        Self {
            limits,
            response: 0,
            column: 0,
            column_input: 0,
            numerator: 1,
            denominator: 1,
            failed: None,
        }
    }

    pub(crate) fn reset(&mut self) {
        if self.failed.is_none() {
            self.response = 0;
            self.column = 0;
            self.column_input = 0;
        }
    }

    pub(crate) fn failure(&self) -> Option<Error> {
        self.failed
            .map(|(kind, limit, attempted)| Error::DecodeLimitExceeded {
                kind,
                limit,
                attempted,
            })
    }

    pub(crate) fn begin_value(&mut self, data_type: TdsDataType) {
        self.column = 0;
        self.column_input = 0;
        (self.numerator, self.denominator) = match data_type {
            TdsDataType::NChar | TdsDataType::NVarChar | TdsDataType::NText | TdsDataType::Xml => {
                (3, 2)
            }
            TdsDataType::Char
            | TdsDataType::VarChar
            | TdsDataType::BigChar
            | TdsDataType::BigVarChar
            | TdsDataType::Text => (3, 1),
            TdsDataType::Vector => (2, 1),
            _ => (1, 1),
        };
    }

    fn reject(&mut self, kind: DecodeLimitKind, limit: usize, attempted: usize) -> Error {
        let (kind, limit, attempted) = *self.failed.get_or_insert((kind, limit, attempted));
        Error::DecodeLimitExceeded {
            kind,
            limit,
            attempted,
        }
    }

    pub(crate) fn charge(&mut self, bytes: usize) -> TdsResult<()> {
        if let Some((kind, limit, attempted)) = self.failed {
            return Err(Error::DecodeLimitExceeded {
                kind,
                limit,
                attempted,
            });
        }
        let attempted = self.response.checked_add(bytes);
        if attempted.is_none_or(|value| value > self.limits.max_response_bytes) {
            return Err(self.reject(
                DecodeLimitKind::Response,
                self.limits.max_response_bytes,
                attempted.unwrap_or(usize::MAX),
            ));
        }
        self.response = attempted.unwrap();
        Ok(())
    }

    pub(crate) fn value(&mut self, bytes: usize) -> TdsResult<()> {
        // A trailing odd UTF-16 byte becomes a three-byte replacement character.
        // Round total input to whole code units, not each individual PLP chunk.
        let input = self.column_input.checked_add(bytes);
        let attempted =
            input.and_then(|n| n.div_ceil(self.denominator).checked_mul(self.numerator));
        if attempted.is_none_or(|n| n > self.limits.max_column_bytes) {
            return Err(self.reject(
                DecodeLimitKind::Column,
                self.limits.max_column_bytes,
                attempted.unwrap_or(usize::MAX),
            ));
        }
        self.charge(attempted.unwrap() - self.column)?;
        self.column = attempted.unwrap();
        self.column_input = input.unwrap();
        Ok(())
    }
}

#[cfg(test)]
mod tests;
