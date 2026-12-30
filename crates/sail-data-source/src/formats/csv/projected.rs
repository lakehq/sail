// SPDX-License-Identifier: Apache-2.0

//! Projected CSV decoding with Spark field conversion after tokenization.
//!
//! Before projection, arrow-csv's `RecordDecoder` copies every field through `csv_core` and stores
//! every field-end offset. For wide `inferSchema=false` files, this decoder instead uses `memchr`
//! to find record ends without a quote byte, then a SWAR (SIMD Within A Register) byte-equality
//! scan (one 64-bit mask per 64-byte block) to visit delimiters through the largest projected col.
//! Records containing quotes are delegated from their start to `csv_core`, arrow-csv's parser.
//! Field-count validation, header skipping, truncated-row padding, and null handling follow arrow.
//!
//! It preserves Spark's comment handling in two departures from arrow-csv caused by `csv_core` DFA quirks:
//! - Comments end at the record terminator: at a bare `\r` in the default mode, and at the
//!   `lineSep` byte when one is set. `csv_core` only ever exits a comment at `\n`.
//! - An unterminated EOF comment produces no empty record
//!
//! Input must be valid UTF-8. Both Sail read paths first apply lossy UTF-8 decoding, and
//! `StringArray::try_from_binary` revalidates projected values (one pass over the projected bytes).

use std::io::BufRead;
use std::sync::Arc;

use csv_core::{ReadRecordResult, Reader, ReaderBuilder, Terminator};
use datafusion::arrow::array::{
    Array, ArrayRef, BinaryBuilder, BooleanArray, RecordBatch, RecordBatchOptions, StringArray,
};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::error::ArrowError;
use datafusion_datasource::decoder::Decoder;
use regex::Regex;
use sail_function::scalar::json::from_json::FromJsonOptions;

use super::parse::parse_column;
use crate::options::ParseMode;

const UTF8_BOM: &[u8] = b"\xef\xbb\xbf";

const LOW_7_BITS: u64 = 0x7f7f_7f7f_7f7f_7f7f;

#[derive(Clone)]
pub struct ProjectedCsvOptions {
    pub schema: SchemaRef,
    pub projection: Vec<usize>,
    pub delimiter: u8,
    pub quote: u8,
    pub escape: Option<u8>,
    pub comment: Option<u8>,
    pub terminator: Option<u8>,
    pub has_header: bool,
    pub mode: ParseMode,
    pub temporal: Option<Arc<FromJsonOptions>>,
    pub truncated_rows: bool,
    pub ignore_extra_fields: bool,
    pub null_regex: Option<Regex>,
    pub batch_size: usize,
    /// Optional conjunctive equality predicates `(file_column_index, expected_utf8_bytes)`
    /// pushed down from `FilterExec` to skip building non-matching rows.
    pub eq_filters: Vec<(usize, Vec<u8>)>,
}

#[derive(Debug)]
pub struct ProjectedCsvDecoder {
    schema: SchemaRef,
    // The delimiter splatted into every byte, for `eq_mask`
    delimiter_pattern: u64,
    // The quote byte splatted into every byte, for `eq_mask`
    quote_pattern: u64,
    delimiter: u8,
    quote: u8,
    escape: Option<u8>,
    comment: Option<u8>,
    terminator: Option<u8>,
    num_columns: usize,
    mode: ParseMode,
    temporal: Option<Arc<FromJsonOptions>>,
    truncated_rows: bool,
    ignore_extra_fields: bool,
    null_regex: Option<Regex>,
    batch_size: usize,
    // `(file column, output column)` sorted by file column
    wanted: Vec<(usize, usize)>,
    // `(file column, expected bytes)` sorted by file column
    eq_filters: Vec<(usize, Vec<u8>)>,
    // Largest file column index needed across `wanted` and `eq_filters` (plus 1)
    needed_ends: usize,
    builders: Vec<BinaryBuilder>,
    scanned: usize,
    rows: usize,
    to_skip: usize,
    // Arrow `RecordDecoder::line_number`: one plus the number of records decoded, header included
    line_number: usize,
    has_read: bool,
    in_comment: bool,
    // Bytes of an unterminated quote-free record carried across `decode` calls.
    pending: Vec<u8>,
    // End offsets of the delimiters of current fast-path record up to the largest projected col
    ends: Vec<usize>,
    // `slow` is set while it owns the current record.
    // It's never cloned: `csv_core::Reader::clone` drops part of the DFA (reader.rs:1307-1313).
    slow: bool,
    slow_reader: Reader,
    slow_out: Vec<u8>,
    slow_out_len: usize,
    slow_ends: Vec<usize>,
    slow_ends_len: usize,
}

impl ProjectedCsvDecoder {
    pub fn try_new(options: ProjectedCsvOptions) -> Result<Self, ArrowError> {
        let ProjectedCsvOptions {
            schema,
            projection,
            delimiter,
            quote,
            escape,
            comment,
            terminator,
            has_header,
            mode,
            temporal,
            truncated_rows,
            ignore_extra_fields,
            null_regex,
            batch_size,
            mut eq_filters,
        } = options;
        let projected = Arc::new(schema.project(&projection)?);
        let mut wanted: Vec<(usize, usize)> = projection
            .iter()
            .enumerate()
            .map(|(output, file)| (*file, output))
            .collect();
        wanted.sort_unstable();
        eq_filters.sort_unstable_by_key(|(col, _)| *col);
        let needed_ends = wanted
            .last()
            .map_or(0, |&(column, _)| column + 1)
            .max(eq_filters.last().map_or(0, |&(column, _)| column + 1));

        // same parser configuration as arrow `Format::build_parser` (reader/mod.rs:426-441)
        let mut builder = ReaderBuilder::new();
        builder.escape(escape);
        builder.comment(comment);
        builder.delimiter(delimiter);
        builder.quote(quote);
        if let Some(t) = terminator {
            builder.terminator(Terminator::Any(t));
        }
        let mut slow_reader = builder.build();
        // Disarm csv_core's one-time BOM strip (reader.rs:607-619): the BOM at the start
        // of the file is handled in `decode`, and the fallback parser may first be used
        // in the middle of the file.
        let _ = slow_reader.read_record(&[], &mut [], &mut []);

        Ok(Self {
            schema: projected,
            delimiter_pattern: u64::from(delimiter) * 0x0101_0101_0101_0101,
            quote_pattern: u64::from(quote) * 0x0101_0101_0101_0101,
            delimiter,
            quote,
            escape,
            comment,
            terminator,
            num_columns: schema.fields().len(),
            mode,
            temporal,
            truncated_rows,
            ignore_extra_fields,
            null_regex,
            batch_size,
            builders: projection
                .iter()
                .map(|_| BinaryBuilder::with_capacity(batch_size, batch_size * 16))
                .collect(),
            ends: Vec::with_capacity(needed_ends),
            wanted,
            eq_filters,
            needed_ends,
            scanned: 0,
            rows: 0,
            to_skip: usize::from(has_header),
            line_number: 1,
            has_read: false,
            in_comment: false,
            pending: Vec::new(),
            slow: false,
            slow_reader,
            slow_out: vec![0; 4096],
            slow_out_len: 0,
            slow_ends: vec![0; schema.fields().len() + 1],
            slow_ends_len: 0,
        })
    }

    #[inline]
    fn is_terminator(&self, byte: u8) -> bool {
        match self.terminator {
            Some(t) => byte == t,
            None => byte == b'\n' || byte == b'\r',
        }
    }

    #[inline]
    fn find_terminator(&self, haystack: &[u8]) -> Option<usize> {
        match self.terminator {
            Some(t) => memchr::memchr(t, haystack),
            None => memchr::memchr2(b'\n', b'\r', haystack),
        }
    }

    #[inline]
    fn find_terminator_or_quote(&self, haystack: &[u8]) -> Option<usize> {
        match self.terminator {
            Some(t) => memchr::memchr2(t, self.quote, haystack),
            None => memchr::memchr3(b'\n', b'\r', self.quote, haystack),
        }
    }

    // Feeds bytes to the `csv_core` parser and returns the number of bytes consumed.
    // Leaves the slow path once the record is complete.
    fn slow_feed(&mut self, input: &[u8]) -> Result<usize, ArrowError> {
        let mut consumed = 0;
        loop {
            let (result, read, written, ends) = self.slow_reader.read_record(
                &input[consumed..],
                &mut self.slow_out[self.slow_out_len..],
                &mut self.slow_ends[self.slow_ends_len..],
            );
            consumed += read;
            self.slow_out_len += written;
            self.slow_ends_len += ends;
            match result {
                ReadRecordResult::InputEmpty => return Ok(consumed),
                ReadRecordResult::OutputFull => {
                    let n = self.slow_out.len();
                    self.slow_out.resize(n * 2, 0);
                }
                ReadRecordResult::OutputEndsFull => {
                    let n = self.slow_ends.len();
                    self.slow_ends.resize(n * 2, 0);
                }
                ReadRecordResult::Record => {
                    self.slow = false;
                    let out = std::mem::take(&mut self.slow_out);
                    let ends = std::mem::take(&mut self.slow_ends);
                    let num_fields = self.slow_ends_len;
                    let result = self.emit_record(num_fields, |_, field| {
                        let start = if field == 0 { 0 } else { ends[field - 1] };
                        &out[start..ends[field]]
                    });
                    self.slow_out = out;
                    self.slow_ends = ends;
                    result?;
                    return Ok(consumed);
                }
                ReadRecordResult::End => {
                    self.slow = false;
                    return Ok(consumed);
                }
            }
        }
    }

    // Fast path: `line` contains neither a terminator nor the quote byte.
    #[inline]
    fn process_line(&mut self, line: &[u8]) -> Result<(), ArrowError> {
        let pattern = self.delimiter_pattern;
        let needed = self.needed_ends;
        let mut ends = std::mem::take(&mut self.ends);
        ends.clear();
        let mut num_fields = 1;
        // one pass over the line: a 64-bit delimiter mask per 64-byte block counts all
        // delimiters, and its set bits are walked only until `needed` ends are known
        let (blocks, tail) = line.as_chunks::<64>();
        let tail_mask = (!tail.is_empty()).then(|| delimiter_mask(tail, pattern));
        let masks = blocks
            .iter()
            .map(|block| delimiter_mask(block, pattern))
            .chain(tail_mask);
        for (i, mut mask) in masks.enumerate() {
            let count = mask.count_ones() as usize;
            num_fields += count;
            for _ in 0..count.min(needed - ends.len()) {
                ends.push(i * 64 + mask.trailing_zeros() as usize);
                mask &= mask - 1;
            }
        }
        // a missing (truncated) field is not requested: `emit_record` pads it
        let result = self.emit_record(num_fields, |_, column| {
            let start = if column == 0 { 0 } else { ends[column - 1] + 1 };
            &line[start..ends.get(column).copied().unwrap_or(line.len())]
        });
        self.ends = ends;
        result
    }

    // Fast path for a single-line record containing simple quoted fields (`"..."` at field
    // boundaries, no embedded escapes or doubled quotes, and balanced quotes on this line).
    // Returns `Ok(true)` if handled, or `Ok(false)` to delegate the line to `csv_core`.
    #[inline]
    fn try_process_quoted_line(&mut self, line: &[u8]) -> Result<bool, ArrowError> {
        if self.delimiter == self.quote {
            return Ok(false);
        }
        if let Some(escape) = self.escape
            && memchr::memchr(escape, line).is_some()
        {
            return Ok(false);
        }
        let delim_pattern = self.delimiter_pattern;
        let quote_pattern = self.quote_pattern;
        let delimiter = self.delimiter;
        let quote = self.quote;
        let needed = self.needed_ends;
        let mut ends = std::mem::take(&mut self.ends);
        ends.clear();
        let mut num_fields = 1usize;
        let mut in_quote = false;

        let (blocks, tail) = line.as_chunks::<64>();
        for (i, block) in blocks.iter().enumerate() {
            let dmask = delimiter_mask(block, delim_pattern);
            let qmask = delimiter_mask(block, quote_pattern);
            let mut active = if qmask == 0 {
                if in_quote { 0 } else { dmask }
            } else {
                let inside = prefix_xor(qmask) ^ if in_quote { !0u64 } else { 0 };
                let mut qm = qmask;
                while qm != 0 {
                    let q_pos = i * 64 + qm.trailing_zeros() as usize;
                    if !in_quote {
                        if q_pos != 0 && line[q_pos - 1] != delimiter {
                            self.ends = ends;
                            return Ok(false);
                        }
                    } else if q_pos + 1 != line.len() && line[q_pos + 1] != delimiter {
                        self.ends = ends;
                        return Ok(false);
                    }
                    in_quote.toggle();
                    qm &= qm - 1;
                }
                dmask & !inside
            };
            let count = active.count_ones() as usize;
            num_fields += count;
            for _ in 0..count.min(needed - ends.len()) {
                ends.push(i * 64 + active.trailing_zeros() as usize);
                active &= active - 1;
            }
        }
        if !tail.is_empty() {
            let base = blocks.len() * 64;
            let dmask = delimiter_mask(tail, delim_pattern);
            let qmask = delimiter_mask(tail, quote_pattern);
            let mut active = if qmask == 0 {
                if in_quote { 0 } else { dmask }
            } else {
                let inside = prefix_xor(qmask) ^ if in_quote { !0u64 } else { 0 };
                let mut qm = qmask;
                while qm != 0 {
                    let q_pos = base + qm.trailing_zeros() as usize;
                    if !in_quote {
                        if q_pos != 0 && line[q_pos - 1] != delimiter {
                            self.ends = ends;
                            return Ok(false);
                        }
                    } else if q_pos + 1 != line.len() && line[q_pos + 1] != delimiter {
                        self.ends = ends;
                        return Ok(false);
                    }
                    in_quote.toggle();
                    qm &= qm - 1;
                }
                dmask & !inside
            };
            let count = active.count_ones() as usize;
            num_fields += count;
            for _ in 0..count.min(needed - ends.len()) {
                ends.push(base + active.trailing_zeros() as usize);
                active &= active - 1;
            }
        }
        if in_quote {
            self.ends = ends;
            return Ok(false);
        }
        let result = self.emit_record(num_fields, |_, column| {
            let start = if column == 0 { 0 } else { ends[column - 1] + 1 };
            let slice = &line[start..ends.get(column).copied().unwrap_or(line.len())];
            if slice.len() >= 2 && slice[0] == quote && slice[slice.len() - 1] == quote {
                &slice[1..slice.len() - 1]
            } else {
                slice
            }
        });
        self.ends = ends;
        result.map(|()| true)
    }

    // Validates the field count like arrow `RecordDecoder` and appends the projected fields.
    // `field(w, column)` returns the bytes of file `column` (`w`-th projected col in file order).
    #[inline]
    fn emit_record<'a, F>(&mut self, num_fields: usize, field: F) -> Result<(), ArrowError>
    where
        F: Fn(usize, usize) -> &'a [u8],
    {
        if (num_fields < self.num_columns && !self.truncated_rows)
            || (num_fields > self.num_columns && !self.ignore_extra_fields)
        {
            if self.mode == ParseMode::DropMalformed && self.to_skip == 0 {
                self.line_number += 1;
                self.scanned += 1;
                return Ok(());
            }
            return Err(ArrowError::CsvError(format!(
                "incorrect number of fields for line {}, expected {} got {}",
                self.line_number, self.num_columns, num_fields
            )));
        }
        self.line_number += 1;
        if self.to_skip != 0 {
            self.to_skip -= 1;
            return Ok(());
        }
        // Preserve input batch boundaries so LIMIT can stop before the next
        // batch is parsed even when few records pass the filter.
        self.scanned += 1;
        for &(column, ref expected) in &self.eq_filters {
            if column >= num_fields || field(0, column) != expected.as_slice() {
                return Ok(());
            }
        }
        for (w, &(column, output)) in self.wanted.iter().enumerate() {
            if column < num_fields {
                let value = field(w, column);
                let is_null = match &self.null_regex {
                    Some(regex) => std::str::from_utf8(value).is_ok_and(|s| regex.is_match(s)),
                    None => value.is_empty(),
                };
                if is_null {
                    self.builders[output].append_null();
                } else {
                    self.builders[output].append_value(value);
                }
            } else {
                self.builders[output].append_null();
            }
        }
        self.rows += 1;
        Ok(())
    }
}

#[inline]
fn prefix_xor(mut x: u64) -> u64 {
    x ^= x << 1;
    x ^= x << 2;
    x ^= x << 4;
    x ^= x << 8;
    x ^= x << 16;
    x ^= x << 32;
    x
}

// Bit `i` of the result is set iff byte `i` (little-endian) of `word` equals the byte splatted
// in `pattern`. SWAR zero-byte test on `word ^ pattern`: adding `0x7f` to the low 7 bits of a
// byte sets bit 7 iff they are not all zero (no carry between bytes), so bit 7 of `z` is set
// exactly where the byte is zero. The multiply by the "magic" constant gathers the flags at
// bits 0, 8, ..., 56 into the top byte (bit `i` = byte `i`).
#[inline]
fn eq_mask(word: u64, pattern: u64) -> u8 {
    let x = word ^ pattern;
    let y = (x & LOW_7_BITS).wrapping_add(LOW_7_BITS);
    let z = !(y | x | LOW_7_BITS);
    ((z >> 7).wrapping_mul(0x0102_0408_1020_4080) >> 56) as u8
}

// Bit `i` of the result is set iff `bytes[i]` is the delimiter splatted in `pattern`.
// `bytes` holds at most 64 bytes.
#[inline]
fn delimiter_mask(bytes: &[u8], pattern: u64) -> u64 {
    let (words, rest) = bytes.as_chunks::<8>();
    let mut mask = words.iter().enumerate().fold(0, |mask, (i, word)| {
        mask | (u64::from(eq_mask(u64::from_le_bytes(*word), pattern)) << (8 * i))
    });
    if !rest.is_empty() {
        // the last partial word is zero-padded; its pad bytes are masked off below since
        // the delimiter may be any byte, including 0x00
        let word = rest
            .iter()
            .enumerate()
            .fold(0, |word, (i, &b)| word | (u64::from(b) << (8 * i)));
        mask |= u64::from(eq_mask(word, pattern)) << (8 * words.len());
        mask &= (1 << bytes.len()) - 1;
    }
    mask
}

impl Decoder for ProjectedCsvDecoder {
    fn decode(&mut self, buf: &[u8]) -> Result<usize, ArrowError> {
        let mut pos = 0;
        if !self.has_read {
            // csv_core strips the BOM only on its first read and only when at least
            // three bytes are buffered (reader.rs:607-619)
            if buf.starts_with(UTF8_BOM) {
                pos = UTF8_BOM.len();
            }
            self.has_read = true;
        }
        if buf.is_empty() {
            if self.slow {
                self.slow_feed(&[])?;
            } else if !self.pending.is_empty() {
                let line = std::mem::take(&mut self.pending);
                self.process_line(&line)?;
            }
            self.in_comment = false;
            return Ok(0);
        }
        while pos < buf.len() {
            if self.can_flush_early() {
                break;
            }
            if self.slow {
                pos += self.slow_feed(&buf[pos..])?;
                continue;
            }
            if self.in_comment {
                let end = match self.terminator {
                    Some(t) => memchr::memchr(t, &buf[pos..]),
                    None => memchr::memchr2(b'\n', b'\r', &buf[pos..]),
                };
                match end {
                    Some(i) => {
                        pos += i + 1;
                        self.in_comment = false;
                        continue;
                    }
                    None => return Ok(buf.len()),
                }
            }
            if self.pending.is_empty() {
                // record start (csv_core `StartRecord`): terminator bytes are discarded
                // and the comment byte starts a comment line
                while pos < buf.len() && self.is_terminator(buf[pos]) {
                    pos += 1;
                }
                if pos == buf.len() {
                    break;
                }
                if self.comment == Some(buf[pos]) {
                    self.in_comment = true;
                    pos += 1;
                    continue;
                }
            }
            match self.find_terminator_or_quote(&buf[pos..]) {
                None => {
                    self.pending.extend_from_slice(&buf[pos..]);
                    pos = buf.len();
                }
                Some(i) if buf[pos + i] == self.quote => {
                    if self.pending.is_empty()
                        && let Some(j) = self.find_terminator(&buf[pos + i + 1..])
                    {
                        let line_end = pos + i + 1 + j;
                        if self.try_process_quoted_line(&buf[pos..line_end])? {
                            pos = line_end + 1;
                            continue;
                        }
                    }
                    // the record contains quotes that need csv_core (e.g. multiline,
                    // escaped, or doubled quotes), continuing with `buf[pos..]` next
                    self.slow = true;
                    self.slow_out_len = 0;
                    self.slow_ends_len = 0;
                    if !self.pending.is_empty() {
                        let pending = std::mem::take(&mut self.pending);
                        self.slow_feed(&pending)?;
                    }
                }
                Some(i) => {
                    if self.pending.is_empty() {
                        self.process_line(&buf[pos..pos + i])?;
                    } else {
                        self.pending.extend_from_slice(&buf[pos..pos + i]);
                        let line = std::mem::take(&mut self.pending);
                        self.process_line(&line)?;
                        self.pending = line;
                        self.pending.clear();
                    }
                    pos += i + 1;
                }
            }
        }
        Ok(pos)
    }

    fn flush(&mut self) -> Result<Option<RecordBatch>, ArrowError> {
        let scanned = std::mem::take(&mut self.scanned);
        if self.rows == 0 {
            // Yield control between fully rejected batches so a synchronous
            // file reader can be cancelled without scanning the rest of the file.
            return Ok((scanned == self.batch_size)
                .then(|| RecordBatch::new_empty(Arc::clone(&self.schema))));
        }
        let rows = std::mem::take(&mut self.rows);
        let mut keep: Option<Vec<bool>> = None;
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(self.builders.len());
        for (field, builder) in self.schema.fields().iter().zip(&mut self.builders) {
            let values = StringArray::try_from_binary(builder.finish())?;
            if field.data_type() == &arrow::datatypes::DataType::Utf8 {
                columns.push(Arc::new(values));
                continue;
            }
            let typed = parse_column(&values, field, self.temporal.as_deref())?;
            if self.mode != ParseMode::Permissive && typed.null_count() > values.null_count() {
                for row in 0..rows {
                    if values.is_valid(row) && typed.is_null(row) {
                        if self.mode == ParseMode::FailFast {
                            return Err(ArrowError::CsvError(format!(
                                "Malformed CSV record in FAILFAST mode: cannot parse column {} as {}",
                                field.name(),
                                field.data_type()
                            )));
                        }
                        keep.get_or_insert_with(|| vec![true; rows])[row] = false;
                    }
                }
            }
            columns.push(typed);
        }
        let batch = RecordBatch::try_new_with_options(
            Arc::clone(&self.schema),
            columns,
            &RecordBatchOptions::new()
                .with_match_field_names(true)
                .with_row_count(Some(rows)),
        )?;
        match keep {
            Some(mask) => {
                arrow::compute::filter_record_batch(&batch, &BooleanArray::from(mask)).map(Some)
            }
            None => Ok(Some(batch)),
        }
    }

    fn can_flush_early(&self) -> bool {
        self.scanned == self.batch_size
    }
}

pub struct DecoderBatchReader<R, D> {
    reader: R,
    decoder: D,
}

impl<R: BufRead, D: Decoder> DecoderBatchReader<R, D> {
    pub fn new(reader: R, decoder: D) -> Self {
        Self { reader, decoder }
    }

    fn read(&mut self) -> Result<Option<RecordBatch>, ArrowError> {
        loop {
            let buf = self.reader.fill_buf()?;
            let decoded = self.decoder.decode(buf)?;
            self.reader.consume(decoded);
            if decoded == 0 || self.decoder.can_flush_early() {
                break;
            }
        }
        self.decoder.flush()
    }
}

impl<R: BufRead, D: Decoder> Iterator for DecoderBatchReader<R, D> {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.read().transpose()
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::csv::ReaderBuilder as ArrowReaderBuilder;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};

    use super::*;

    fn options(num_columns: usize, projection: &[usize]) -> ProjectedCsvOptions {
        let fields = (0..num_columns)
            .map(|i| Field::new(format!("c{i}"), DataType::Utf8, true))
            .collect::<Vec<_>>();
        ProjectedCsvOptions {
            schema: Arc::new(Schema::new(fields)),
            projection: projection.to_vec(),
            delimiter: b',',
            quote: b'"',
            escape: None,
            comment: None,
            terminator: None,
            has_header: true,
            mode: ParseMode::FailFast,
            temporal: None,
            truncated_rows: false,
            ignore_extra_fields: false,
            null_regex: None,
            batch_size: 8192,
            eq_filters: Vec::new(),
        }
    }

    fn arrow_decoder(o: &ProjectedCsvOptions) -> datafusion::arrow::csv::reader::Decoder {
        let mut builder = ArrowReaderBuilder::new(Arc::clone(&o.schema))
            .with_delimiter(o.delimiter)
            .with_batch_size(o.batch_size)
            .with_header(o.has_header)
            .with_quote(o.quote)
            .with_truncated_rows(o.truncated_rows)
            .with_projection(o.projection.clone());
        if let Some(t) = o.terminator {
            builder = builder.with_terminator(t);
        }
        if let Some(e) = o.escape {
            builder = builder.with_escape(e);
        }
        if let Some(c) = o.comment {
            builder = builder.with_comment(c);
        }
        if let Some(regex) = &o.null_regex {
            builder = builder.with_null_regex(regex.clone());
        }
        builder.build_decoder()
    }

    fn run<D: Decoder>(
        mut decoder: D,
        input: &[u8],
        chunk: usize,
    ) -> Result<Vec<RecordBatch>, String> {
        let mut batches = vec![];
        for chunk in input.chunks(chunk) {
            let mut buf = chunk;
            while !buf.is_empty() {
                let decoded = decoder.decode(buf).map_err(|e| e.to_string())?;
                buf = &buf[decoded..];
                if decoded == 0 || decoder.can_flush_early() {
                    batches.extend(decoder.flush().map_err(|e| e.to_string())?);
                }
                assert!(decoded != 0 || buf.is_empty(), "no progress");
            }
        }
        assert_eq!(decoder.decode(&[]).map_err(|e| e.to_string())?, 0);
        batches.extend(decoder.flush().map_err(|e| e.to_string())?);
        Ok(batches)
    }

    // Arrow reports a record with too many fields as "got more than N" or "got N" depending on
    // where the input chunks end. The projected decoder always reports the exact count.
    fn normalize(result: Result<Vec<RecordBatch>, String>) -> Result<Vec<RecordBatch>, String> {
        result.map_err(|e| e.split(" got ").next().unwrap_or_default().to_string())
    }

    #[derive(Debug)]
    struct ArrowDecoder(datafusion::arrow::csv::reader::Decoder);

    impl Decoder for ArrowDecoder {
        fn decode(&mut self, buf: &[u8]) -> Result<usize, ArrowError> {
            self.0.decode(buf)
        }

        fn flush(&mut self) -> Result<Option<RecordBatch>, ArrowError> {
            self.0.flush()
        }

        fn can_flush_early(&self) -> bool {
            self.0.capacity() == 0
        }
    }

    fn rows(
        num_columns: usize,
        num_rows: usize,
        delimiter: u8,
        field: impl Fn(usize, usize) -> Vec<u8>,
    ) -> Vec<u8> {
        let mut out = Vec::new();
        for r in 0..=num_rows {
            for i in 0..num_columns {
                if i != 0 {
                    out.push(delimiter);
                }
                if r == 0 {
                    out.extend_from_slice(format!("c{i}").as_bytes());
                } else {
                    out.extend_from_slice(&field(r - 1, i));
                }
            }
            out.push(b'\n');
        }
        out
    }

    fn assert_matches_arrow(input: &[u8], options: ProjectedCsvOptions) {
        for chunk in [1, 2, 3, 5, 7, 64] {
            for batch_size in [1, 2, 8192] {
                let o = ProjectedCsvOptions {
                    batch_size,
                    ..options.clone()
                };
                let expected = normalize(run(ArrowDecoder(arrow_decoder(&o)), input, chunk));
                let actual = normalize(
                    ProjectedCsvDecoder::try_new(o)
                        .map_err(|e| e.to_string())
                        .and_then(|d| run(d, input, chunk)),
                );
                assert_eq!(actual, expected, "chunk {chunk} batch size {batch_size}");
            }
        }
    }

    #[test]
    #[ignore = "slow test"]
    fn test_projected_decoder_matches_arrow() -> Result<(), regex::Error> {
        let p = [2, 0, 1];
        for input in [
            &b"a,b,c\n1,2,3\n4,5,6\n"[..],
            b"a,b,c\r\n1,2,3\r\n4,5,6\r\n",
            b"a,b,c\r1,2,3\r4,5,6\r",
            b"a,b,c\n\n1,2,3\n\r\n\n4,5,6\n\n\n",
            b"a,b,c\n1,2,3\n4,5,6",
            b"a,b,c\n\"x,y\",\"he said \"\"hi\"\"\",3\n4,5,6\n",
            b"a,b,c\n\"line1\nline2\",2,3\n\"l1\r\nl2\",5,6\n",
            b"a,b,c\nab\"c,2,3\n4,5,6\n",
            b"a,b,c\n1,2,\"x\"",
            b"a,b,c\n1,2,\"x\ny",
            b"\xef\xbb\xbfa,b,c\n1,2,3\n",
            b"a,b,c\n\xef\xbb\xbfx,\"q\",3\n4,5,6\n",
            b"a,b,c\n,,\n1,,3\n,2,\n",
            b"a,b,c\n1,2,3,4,5,6,7\n",
            b"a,b,c\n\"1\",2,3,4,5,6,7\n",
            b"a,b,c\n1,2\n",
            b"a,b\n1,2,3\n",
            "a,b,c\ncaf\u{e9},\u{1F980},3\n".as_bytes(),
            b"",
            b"a,b,c\n",
            b"a,b,c",
        ] {
            assert_matches_arrow(input, options(3, &p));
        }
        assert_matches_arrow(b"a,b,c\n1,2,3\n", options(3, &[1]));
        assert_matches_arrow(
            b"a,b,c\nNA,BANANA,\"NA\"\n,ok,NA\n",
            ProjectedCsvOptions {
                null_regex: Some(Regex::new("^NA$")?),
                ..options(3, &p)
            },
        );
        assert_matches_arrow(b"a,b,c\n1,2,3\n", options(3, &[]));
        assert_matches_arrow(b"a,b,c\n1,2,3\n", options(3, &[0, 1, 2]));
        assert_matches_arrow(b"a\n1\n\n2\n", options(1, &[0]));
        assert_matches_arrow(
            b"a,b,c\n1\n1,2\n,\n\"q\"\n",
            ProjectedCsvOptions {
                truncated_rows: true,
                ..options(3, &p)
            },
        );
        assert_matches_arrow(
            b"a,b,c\n1,2,3,4\n",
            ProjectedCsvOptions {
                truncated_rows: true,
                ..options(3, &p)
            },
        );
        assert_matches_arrow(
            b"#c\na,b,c\n#x\n1,2,3\n#tail\n",
            ProjectedCsvOptions {
                comment: Some(b'#'),
                ..options(3, &p)
            },
        );
        assert_matches_arrow(
            b"a,b,c;1,2,3;4,5\n6;",
            ProjectedCsvOptions {
                terminator: Some(b';'),
                ..options(3, &p)
            },
        );
        assert_matches_arrow(
            b"a,b,c\n\"x\\\"y\",2,3\n",
            ProjectedCsvOptions {
                escape: Some(b'\\'),
                ..options(3, &p)
            },
        );
        assert_matches_arrow(
            b"1,2,3\n4,5,6\n",
            ProjectedCsvOptions {
                has_header: false,
                ..options(3, &p)
            },
        );
        // lines of exactly 63/64/65/127/128/129 bytes with delimiters at block positions
        // 0, 63 and 64 and at the end of the line, two rows so that batch boundaries fall
        // inside a block, also truncated (the last column missing on the first row)
        for len in [63, 64, 65, 127, 128, 129] {
            for positions in [
                vec![0],
                vec![63],
                vec![64],
                vec![0, 63, 64],
                vec![len - 1],
                vec![len - 2, len - 1],
                vec![0, len - 1],
            ] {
                let positions = positions
                    .into_iter()
                    .filter(|&p| p < len)
                    .collect::<Vec<_>>();
                let num_columns = positions.len() + 1;
                let mut line = vec![b'x'; len];
                for &p in &positions {
                    line[p] = b',';
                }
                let mut input = rows(num_columns, 0, b',', |_, _| vec![]);
                input.extend_from_slice(&line);
                input.push(b'\n');
                input.extend_from_slice(&line);
                input.push(b'\n');
                let all = (0..num_columns).collect::<Vec<_>>();
                assert_matches_arrow(&input, options(num_columns, &all));
                assert_matches_arrow(&input, options(num_columns, &[num_columns - 1]));
                assert_matches_arrow(&input, options(num_columns, &[0]));
                let mut truncated = rows(num_columns + 1, 0, b',', |_, _| vec![]);
                truncated.extend_from_slice(&line);
                truncated.push(b'\n');
                truncated.extend_from_slice(&line);
                truncated.extend_from_slice(b",tail\n");
                let all = (0..=num_columns).collect::<Vec<_>>();
                for projection in [&all[..], &[num_columns]] {
                    assert_matches_arrow(
                        &truncated,
                        ProjectedCsvOptions {
                            truncated_rows: true,
                            ..options(num_columns + 1, projection)
                        },
                    );
                }
            }
        }
        // 200 columns with every field empty (one delimiter per byte) or one byte long
        for width in [0, 1] {
            let input = rows(200, 5, b',', |r, i| {
                vec![b'0' + ((r + i) % 10) as u8; width]
            });
            let all = (0..200).collect::<Vec<_>>();
            for projection in [&all[..], &[199], &[199, 0, 100, 63, 64], &[]] {
                assert_matches_arrow(&input, options(200, projection));
            }
        }
        // 187 short columns like the Backblaze files, some empty, a few quoted rows; `-`
        // is `,` ^ 1, which a borrow-propagating zero-byte test would flag after a `,`
        let input = rows(187, 40, b',', |r, i| match (r + i) % 5 {
            0 => vec![],
            1 => format!("-{}", (r * 31 + i) % 1000).into_bytes(),
            2 if r % 13 == 0 => b"\"q,x\"".to_vec(),
            _ => b"ab".to_vec(),
        });
        let all = (0..187).collect::<Vec<_>>();
        for projection in [&all[..], &[186], &[0, 2, 4], &[186, 5, 100]] {
            assert_matches_arrow(&input, options(187, projection));
        }
        // multi-byte UTF-8 (lead and continuation bytes 0x80..0xf4) adjacent to delimiters
        let high = (0x80..=0x7ff)
            .filter_map(char::from_u32)
            .collect::<String>();
        let input = format!(
            "a,b,c,d\n\u{e9},\u{1F980}\u{7ff},\u{800}\u{ffff},\u{10ffff}\n\u{80}\u{bf},\u{c0}x,\u{10000},\u{fffd}\n{high},{high},{high},{high}\n"
        );
        for projection in [&[0, 1, 2, 3][..], &[3]] {
            assert_matches_arrow(input.as_bytes(), options(4, projection));
        }
        // delimiters other than the comma, including 0x00, the pad value of a partial word
        for delimiter in [b'|', 0x7f, 0x01, 0x00, b';'] {
            let input = rows(5, 70, delimiter, |r, i| {
                if (r + i) % 3 == 0 {
                    vec![]
                } else {
                    vec![b'a'; (r * 7 + i * 13) % 40]
                }
            });
            for projection in [&[4, 0, 2][..], &[0, 1, 2, 3, 4]] {
                assert_matches_arrow(
                    &input,
                    ProjectedCsvOptions {
                        delimiter,
                        terminator: (delimiter == b';').then_some(b'\n'),
                        ..options(5, projection)
                    },
                );
            }
        }
        // the quote byte right after the terminator of a record carried in `pending`, and
        // an extra delimiter in the second block of a record
        let mut long = vec![b'y'; 130];
        long[40] = b',';
        long[100] = b',';
        let mut input = b"a,b,c\n".to_vec();
        input.extend_from_slice(&long);
        input.extend_from_slice(b"\n\"q\",2,3\n");
        input.extend_from_slice(&long);
        input.extend_from_slice(b"\n\"\n");
        assert_matches_arrow(&input, options(3, &p));
        let mut input = b"a,b,c\n".to_vec();
        input.extend_from_slice(&long);
        input.extend_from_slice(b",\n");
        assert_matches_arrow(&input, options(3, &p));
        Ok(())
    }

    #[test]
    fn test_eq_mask() {
        fn naive(word: u64, delimiter: u8) -> u8 {
            word.to_le_bytes()
                .iter()
                .enumerate()
                .filter(|&(_, &b)| b == delimiter)
                .fold(0, |mask, (i, _)| mask | (1 << i))
        }
        // xorshift64
        let mut state = 0x2545_f491_4f6c_dd1du64;
        let mut random = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for delimiter in 0..=u8::MAX {
            let pattern = u64::from(delimiter) * 0x0101_0101_0101_0101;
            // every byte value in every position, the other bytes random
            for position in 0..8 {
                for value in 0..=u8::MAX {
                    let mut bytes = random().to_le_bytes();
                    bytes[position] = value;
                    let word = u64::from_le_bytes(bytes);
                    assert_eq!(eq_mask(word, pattern), naive(word, delimiter), "{word:#x}");
                }
            }
            for _ in 0..1000 {
                let word = random();
                assert_eq!(eq_mask(word, pattern), naive(word, delimiter), "{word:#x}");
            }
            let mut block = [0; 64];
            for _ in 0..64 {
                for chunk in block.as_chunks_mut::<8>().0 {
                    *chunk = random().to_le_bytes();
                }
                let expected = block
                    .iter()
                    .enumerate()
                    .filter(|&(_, &b)| b == delimiter)
                    .fold(0u64, |mask, (i, _)| mask | (1 << i));
                assert_eq!(delimiter_mask(&block, pattern), expected);
                // a partial block (the tail of a line) with pad bytes masked off
                let len = 1 + (random() % 63) as usize;
                assert_eq!(
                    delimiter_mask(&block[..len], pattern),
                    expected & ((1 << len) - 1)
                );
            }
        }
    }

    #[test]
    fn test_projected_decoder_ignores_comment_lines_like_spark() -> Result<(), ArrowError> {
        // csv_core emits a bogus record for a comment at the end of the file without a
        // trailing newline, and never ends a comment when the terminator is not '\n'
        for (input, terminator) in [
            (&b"#c\na,b,c\n#x\n1,2,3\n#tail"[..], None),
            (&b"#c\ra,b,c\r#x\r1,2,3\r#tail"[..], None),
            (&b"#c\r\na,b,c\r\n#x\r\n1,2,3\r\n#tail"[..], None),
            (&b"#x;a,b,c;1,2,3;"[..], Some(b';')),
        ] {
            let decoder = ProjectedCsvDecoder::try_new(ProjectedCsvOptions {
                comment: Some(b'#'),
                terminator,
                ..options(3, &[0, 1, 2])
            })?;
            let batches = run(decoder, input, 4096).map_err(ArrowError::CsvError)?;
            let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
            assert_eq!(rows, 1);
        }
        Ok(())
    }

    #[test]
    fn filtered_batches_stop_at_input_boundaries() -> Result<(), ArrowError> {
        let input = b"k,v\nA,0\nA,1\nX,2\nA,3\nB,4,extra\n";
        for capacity in [1, 8, input.len()] {
            let decoder = ProjectedCsvDecoder::try_new(ProjectedCsvOptions {
                batch_size: 2,
                eq_filters: vec![(0, b"X".to_vec())],
                ..options(2, &[1])
            })?;
            let reader = std::io::BufReader::with_capacity(capacity, &input[..]);
            let mut batches = DecoderBatchReader::new(reader, decoder);
            let empty = batches
                .next()
                .transpose()?
                .ok_or_else(|| ArrowError::CsvError("missing empty batch".to_string()))?;
            assert_eq!(empty.num_rows(), 0);
            let batch = batches
                .next()
                .transpose()?
                .ok_or_else(|| ArrowError::CsvError("missing matching batch".to_string()))?;
            assert_eq!(empty.schema(), batch.schema());
            assert_eq!(batch.num_rows(), 1);
            assert_eq!(batch.column(0).as_ref(), &StringArray::from(vec!["2"]));
            assert!(matches!(batches.next(), Some(Err(ArrowError::CsvError(_)))));
        }
        Ok(())
    }

    #[test]
    fn test_projected_decoder_quoted_fast_path_and_eq_filters() -> Result<(), ArrowError> {
        use datafusion::arrow::array::Array;
        let input = concat!(
            "D,DUNIT,,3,\"2026/11/28 04:05:00\",10.5\n",
            "D,DISPATCH,,1,\"2026/11/28 04:05:00\",20.0\n",
            "D,DUNIT,,3,\"2026/11/28 04:10:00\",\"a,b\"\n",
            "D,DUNIT,,3,\"2026/11/28 04:15:00\",\"x\"\"y\"\n",
            "C,HEADER\n",
        );
        // Without filters: must match arrow-csv across chunk & batch sizes
        assert_matches_arrow(
            input.as_bytes(),
            ProjectedCsvOptions {
                has_header: false,
                truncated_rows: true,
                ..options(6, &[1, 4, 5])
            },
        );
        // With eq_filters: keeps only I='D', UNIT='DUNIT', VERSION='3' (3 of 5 rows)
        for chunk in [1, 7, 64, 4096] {
            let decoder = ProjectedCsvDecoder::try_new(ProjectedCsvOptions {
                has_header: false,
                truncated_rows: true,
                eq_filters: vec![
                    (0, b"D".to_vec()),
                    (1, b"DUNIT".to_vec()),
                    (3, b"3".to_vec()),
                ],
                ..options(6, &[4, 5])
            })?;
            let batches = run(decoder, input.as_bytes(), chunk).map_err(ArrowError::CsvError)?;
            let mut values = Vec::new();
            for b in &batches {
                let c0 = b
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| ArrowError::CsvError("expected utf8".to_string()))?;
                let c1 = b
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| ArrowError::CsvError("expected utf8".to_string()))?;
                for i in 0..b.num_rows() {
                    values.push((
                        c0.is_valid(i).then(|| c0.value(i).to_string()),
                        c1.is_valid(i).then(|| c1.value(i).to_string()),
                    ));
                }
            }
            assert_eq!(
                values,
                vec![
                    (
                        Some("2026/11/28 04:05:00".to_string()),
                        Some("10.5".to_string())
                    ),
                    (
                        Some("2026/11/28 04:10:00".to_string()),
                        Some("a,b".to_string())
                    ),
                    (
                        Some("2026/11/28 04:15:00".to_string()),
                        Some("x\"y".to_string())
                    ),
                ]
            );
        }
        Ok(())
    }
}
