//! Kafka record batches (format v2, "magic 2"), and the pieces around them: CRC32C, gzip and
//! zstd, and the Java client's murmur2 partitioner.
//!
//! A batch is a 61-byte header (offsets, length, leader epoch, magic, CRC32C, attributes,
//! timestamps, producer id/epoch/sequence, record count) and the records, each varint-encoded:
//! attributes, timestamp and offset deltas, key, value, headers. The CRC32C covers everything
//! from the attributes on. With compression, the records (not the header) are compressed.
//!
//! Fetched data is a run of batches whose last one may be cut short (a broker fills a fetch up to
//! a byte limit); [`decode_fetched`] stops there. Control batches (transaction markers) take up
//! offsets but aren't messages.

use std::io::{Read as _, Write as _};

use pub_core::{Result, bail_kind};

use crate::wire::{Reader, Writer};

/// Size of the batch header, up to and including the record count.
pub const HEADER_SIZE: usize = 61;
const MAGIC: i8 = 2;
const COMPRESSION_MASK: i16 = 0x07;
const CONTROL_BATCH: i16 = 0x20;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compression {
    None = 0,
    Gzip = 1,
    Zstd = 4,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Record {
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
    pub headers: Vec<(String, Option<Vec<u8>>)>,
    /// Milliseconds since the epoch (CreateTime).
    pub timestamp: i64,
}

/// One batch of `records` (all with the same timestamp base), ready to put in a Produce request.
pub fn encode_batch(records: &[Record], compression: Compression) -> Result<Vec<u8>> {
    let base_ts = records.iter().map(|r| r.timestamp).min().unwrap_or(0);
    let max_ts = records.iter().map(|r| r.timestamp).max().unwrap_or(0);

    let mut body = Writer::default();
    for (i, r) in records.iter().enumerate() {
        let mut rec = Writer::default();
        rec.i8(0) // attributes (unused)
            .varint(r.timestamp - base_ts)
            .varint(i as i64);
        match &r.key {
            Some(k) => rec.varint(k.len() as i64).raw(k),
            None => rec.varint(-1),
        };
        match &r.value {
            Some(v) => rec.varint(v.len() as i64).raw(v),
            None => rec.varint(-1),
        };
        rec.varint(r.headers.len() as i64);
        for (k, v) in &r.headers {
            rec.varint(k.len() as i64).raw(k.as_bytes());
            match v {
                Some(v) => rec.varint(v.len() as i64).raw(v),
                None => rec.varint(-1),
            };
        }
        body.varint(rec.buf.len() as i64).raw(&rec.buf);
    }
    let records_bytes = match compression {
        Compression::None => body.buf,
        Compression::Gzip => gzip(&body.buf),
        Compression::Zstd => ruzstd::encoding::compress_to_vec(
            body.buf.as_slice(),
            ruzstd::encoding::CompressionLevel::Fastest,
        ),
    };

    // From attributes to the end: what the CRC covers.
    let mut tail = Writer::default();
    tail.i16(compression as i16) // attributes: compression, CreateTime, not transactional
        .i32(records.len().saturating_sub(1) as i32) // last offset delta
        .i64(base_ts)
        .i64(max_ts)
        .i64(-1) // producer id: none (not idempotent)
        .i16(-1) // producer epoch
        .i32(-1) // base sequence
        .i32(records.len() as i32)
        .raw(&records_bytes);

    let mut out = Writer::default();
    out.i64(0) // base offset: the broker assigns it
        .i32((4 + 1 + 4 + tail.buf.len()) as i32) // batch length: from the leader epoch on
        .i32(-1) // partition leader epoch
        .i8(MAGIC)
        .raw(&crc32c(&tail.buf).to_be_bytes())
        .raw(&tail.buf);
    Ok(out.buf)
}

/// The records of every batch in `data` (as a broker would read a Produce request), checking
/// each batch's CRC.
pub fn decode_batches(data: &[u8]) -> Result<Vec<Record>> {
    let mut out = Vec::new();
    let mut rest = data;
    while !rest.is_empty() {
        let Some((batch, next)) = split_batch(rest)? else {
            bail_kind!(Protocol, "truncated Kafka record batch");
        };
        rest = next;
        out.extend(decode_batch(batch)?.records.into_iter().map(|(_, r)| r));
    }
    Ok(out)
}

/// Records as a Fetch returns them: from offset `from` on, with their offsets.
#[derive(Debug, Default, PartialEq)]
pub struct Fetched {
    pub records: Vec<(i64, Record)>,
    /// The offset after the last complete batch (`None`: no complete batch), where the next
    /// fetch starts. Can be past the last record's offset (control batches, compaction).
    pub next_offset: Option<i64>,
}

/// The records of fetched `data` at offset `from` or later. A cut-short last batch is ignored.
pub fn decode_fetched(data: &[u8], from: i64) -> Result<Fetched> {
    let mut out = Fetched::default();
    let mut rest = data;
    while let Some((batch, next)) = split_batch(rest)? {
        rest = next;
        let b = decode_batch(batch)?;
        out.next_offset = Some(b.last_offset + 1);
        if !b.control {
            out.records
                .extend(b.records.into_iter().filter(|(o, _)| *o >= from));
        }
    }
    Ok(out)
}

/// The first batch of `data` (base offset through its end) and what follows, or `None` when
/// `data` holds less than a whole batch.
fn split_batch(data: &[u8]) -> Result<Option<(&[u8], &[u8])>> {
    if data.len() < 12 {
        return Ok(None);
    }
    let length = i32::from_be_bytes(data[8..12].try_into().unwrap());
    if length < 9 + 40 {
        bail_kind!(Protocol, "bad Kafka record batch length {length}");
    }
    let end = 12 + length as usize;
    if data.len() < end {
        return Ok(None);
    }
    Ok(Some(data.split_at(end)))
}

struct Batch {
    records: Vec<(i64, Record)>,
    last_offset: i64,
    control: bool,
}

fn decode_batch(batch: &[u8]) -> Result<Batch> {
    let mut b = Reader::new(batch, "record batch");
    let base_offset = b.i64()?;
    let _length = b.i32()?;
    let _leader_epoch = b.i32()?;
    if b.i8()? != MAGIC {
        bail_kind!(Protocol, "Kafka record batch isn't format v2 (magic 2)");
    }
    let crc = u32::from_be_bytes(b.raw(4)?.try_into().unwrap());
    if crc32c(&batch[21..]) != crc {
        bail_kind!(Protocol, "Kafka record batch CRC mismatch");
    }
    let attributes = b.i16()?;
    let last_offset_delta = b.i32()?;
    let base_ts = b.i64()?;
    let _max_ts = b.i64()?;
    b.raw(8 + 2 + 4)?; // producer id, epoch, base sequence
    let count = b.i32()?;
    let rest = b.raw(b.remaining())?;
    let control = attributes & CONTROL_BATCH != 0;
    let last_offset = base_offset + last_offset_delta as i64;
    if control {
        return Ok(Batch {
            records: Vec::new(),
            last_offset,
            control,
        });
    }
    let records = match attributes & COMPRESSION_MASK {
        0 => rest.to_vec(),
        1 => gunzip(rest)?,
        4 => unzstd(rest)?,
        2 => bail_kind!(
            Unsupported,
            "these records are Snappy-compressed, which pub can't read (it reads none, gzip and zstd)"
        ),
        3 => bail_kind!(
            Unsupported,
            "these records are LZ4-compressed, which pub can't read (it reads none, gzip and zstd)"
        ),
        other => bail_kind!(Protocol, "unknown Kafka compression type {other}"),
    };
    let mut out = Vec::with_capacity(count.clamp(0, 1024) as usize);
    let mut rr = Reader::new(&records, "record");
    for _ in 0..count.max(0) {
        let len = rr.varint()?;
        if len < 0 {
            bail_kind!(Protocol, "bad Kafka record length");
        }
        let mut rec = Reader::new(rr.raw(len as usize)?, "record");
        let _attrs = rec.i8()?;
        let ts_delta = rec.varint()?;
        let offset_delta = rec.varint()?;
        let bytes = |rec: &mut Reader<'_>| -> Result<Option<Vec<u8>>> {
            match rec.varint()? {
                -1 => Ok(None),
                n if n < 0 => bail_kind!(Protocol, "bad Kafka record field length"),
                n => Ok(Some(rec.raw(n as usize)?.to_vec())),
            }
        };
        let key = bytes(&mut rec)?;
        let value = bytes(&mut rec)?;
        let n = rec.varint()?;
        let mut headers = Vec::new();
        for _ in 0..n.max(0) {
            let k = bytes(&mut rec)?.unwrap_or_default();
            headers.push((String::from_utf8_lossy(&k).into_owned(), bytes(&mut rec)?));
        }
        out.push((
            base_offset + offset_delta,
            Record {
                key,
                value,
                headers,
                timestamp: base_ts + ts_delta,
            },
        ));
    }
    Ok(Batch {
        records: out,
        last_offset,
        control,
    })
}

/// The partition Java's default partitioner picks for a key: murmur2, made positive, modulo.
pub fn partition_for_key(key: &[u8], partitions: usize) -> usize {
    ((murmur2(key) as u32 & 0x7fff_ffff) as usize) % partitions.max(1)
}

/// Kafka's `Utils.murmur2`: MurmurHash2, 32-bit, seed 0x9747b28c.
pub fn murmur2(data: &[u8]) -> i32 {
    const M: u32 = 0x5bd1_e995;
    const R: u32 = 24;
    let len = data.len();
    let mut h: u32 = 0x9747_b28c ^ len as u32;
    let (chunks, tail) = data.as_chunks::<4>();
    for c in chunks {
        let mut k = u32::from_le_bytes(*c);
        k = k.wrapping_mul(M);
        k ^= k >> R;
        k = k.wrapping_mul(M);
        h = h.wrapping_mul(M);
        h ^= k;
    }
    if tail.len() >= 3 {
        h ^= (tail[2] as u32) << 16;
    }
    if tail.len() >= 2 {
        h ^= (tail[1] as u32) << 8;
    }
    if !tail.is_empty() {
        h ^= tail[0] as u32;
        h = h.wrapping_mul(M);
    }
    h ^= h >> 13;
    h = h.wrapping_mul(M);
    h ^= h >> 15;
    h as i32
}

/// CRC-32C (Castagnoli), as record batches use.
pub fn crc32c(data: &[u8]) -> u32 {
    crc32_with(data, 0x82f6_3b78)
}

/// CRC-32 (IEEE), as gzip uses.
fn crc32(data: &[u8]) -> u32 {
    crc32_with(data, 0xedb8_8320)
}

fn crc32_with(data: &[u8], poly: u32) -> u32 {
    let mut crc = !0u32;
    for &b in data {
        crc ^= b as u32;
        for _ in 0..8 {
            crc = if crc & 1 != 0 {
                (crc >> 1) ^ poly
            } else {
                crc >> 1
            };
        }
    }
    !crc
}

/// A gzip stream (RFC 1952): header, raw deflate, CRC-32 and size.
fn gzip(data: &[u8]) -> Vec<u8> {
    let mut out = vec![0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 0xff];
    out.extend_from_slice(&miniz_oxide::deflate::compress_to_vec(data, 6));
    let _ = out.write_all(&crc32(data).to_le_bytes());
    let _ = out.write_all(&(data.len() as u32).to_le_bytes());
    out
}

/// Decompress a gzip stream (single member, no optional header fields beyond the name).
fn gunzip(data: &[u8]) -> Result<Vec<u8>> {
    if data.len() < 18 || data[0] != 0x1f || data[1] != 0x8b || data[2] != 8 {
        bail_kind!(Protocol, "not a gzip stream");
    }
    let flags = data[3];
    let mut i = 10;
    if flags & 0x04 != 0 {
        let n = u16::from_le_bytes([data[i], data[i + 1]]) as usize;
        i += 2 + n;
    }
    for bit in [0x08, 0x10] {
        if flags & bit != 0 {
            i += data[i..].iter().position(|&b| b == 0).unwrap_or(data.len()) + 1;
        }
    }
    if flags & 0x02 != 0 {
        i += 2;
    }
    let end = data.len().saturating_sub(8);
    if i > end {
        bail_kind!(Protocol, "truncated gzip stream");
    }
    let out = miniz_oxide::inflate::decompress_to_vec_with_limit(
        &data[i..end],
        pub_core::limits::DEFAULT_MAX_FRAME_SIZE,
    )
    .map_err(|_| pub_core::err!(Protocol, "corrupt gzip stream"))?;
    if crc32(&out).to_le_bytes() != data[end..end + 4] {
        bail_kind!(Protocol, "gzip CRC mismatch");
    }
    Ok(out)
}

/// Decompress zstd frames (Kafka's producers write one; concatenated ones are allowed).
fn unzstd(mut data: &[u8]) -> Result<Vec<u8>> {
    let limit = pub_core::limits::DEFAULT_MAX_FRAME_SIZE as u64;
    let mut out = Vec::new();
    while !data.is_empty() {
        let mut d = ruzstd::decoding::StreamingDecoder::new(&mut data)
            .map_err(|e| pub_core::err!(Protocol, "corrupt zstd data: {e}"))?;
        let room = limit.saturating_sub(out.len() as u64);
        (&mut d)
            .take(room + 1)
            .read_to_end(&mut out)
            .map_err(|e| pub_core::err!(Protocol, "corrupt zstd data: {e}"))?;
        if out.len() as u64 > limit {
            bail_kind!(
                Protocol,
                "zstd records decompress to more than {limit} bytes"
            );
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checksums() {
        assert_eq!(crc32c(b"123456789"), 0xe306_9283);
        assert_eq!(crc32(b"123456789"), 0xcbf4_3926);
    }

    #[test]
    fn murmur2_matches_java() {
        // Kafka's UtilsTest.testMurmur2.
        for (s, h) in [
            ("21", -973_932_308),
            ("foobar", -790_332_482),
            ("a-little-bit-long-string", -985_981_536),
            ("a-little-bit-longer-string", -1_486_304_829),
            (
                "lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8",
                -58_897_971,
            ),
            ("abc", 479_470_107),
        ] {
            assert_eq!(murmur2(s.as_bytes()), h, "{s}");
        }
        assert!(partition_for_key(b"21", 3) < 3);
    }

    #[test]
    fn batches_round_trip() {
        let records = vec![
            Record {
                key: Some(b"customer-42".to_vec()),
                value: Some(b"hello".to_vec()),
                headers: vec![
                    ("content-type".into(), Some(b"text/plain".to_vec())),
                    ("empty".into(), None),
                ],
                timestamp: 1_700_000_000_000,
            },
            Record {
                key: None,
                value: None,
                headers: Vec::new(),
                timestamp: 1_700_000_000_005,
            },
        ];
        for c in [Compression::None, Compression::Gzip, Compression::Zstd] {
            let batch = encode_batch(&records, c).unwrap();
            assert_eq!(batch[16], 2, "magic");
            assert_eq!(decode_batches(&batch).unwrap(), records, "{c:?}");
        }
        // A flipped byte fails the CRC.
        let mut batch = encode_batch(&records, Compression::None).unwrap();
        let last = batch.len() - 1;
        batch[last] ^= 0xff;
        assert!(decode_batches(&batch).is_err());
    }

    /// A batch as a broker stores it: `encode_batch`, then the broker's base offset (which the
    /// CRC doesn't cover).
    fn at_offset(mut batch: Vec<u8>, base: i64) -> Vec<u8> {
        batch[..8].copy_from_slice(&base.to_be_bytes());
        batch
    }

    #[test]
    fn fetched_offsets_partial_and_control_batches() {
        let rec = |v: &str| Record {
            value: Some(v.as_bytes().to_vec()),
            timestamp: 5,
            ..Default::default()
        };
        let mut data = at_offset(
            encode_batch(&[rec("a"), rec("b"), rec("c")], Compression::Zstd).unwrap(),
            10,
        );
        // A control batch (a transaction marker) at offset 13.
        let mut control = at_offset(encode_batch(&[rec("x")], Compression::None).unwrap(), 13);
        control[21..23].copy_from_slice(&CONTROL_BATCH.to_be_bytes());
        let crc = crc32c(&control[21..]);
        control[17..21].copy_from_slice(&crc.to_be_bytes());
        data.extend_from_slice(&control);
        // And the first half of another batch.
        let next = at_offset(encode_batch(&[rec("d")], Compression::None).unwrap(), 14);
        data.extend_from_slice(&next[..next.len() / 2]);

        let f = decode_fetched(&data, 11).unwrap();
        let got: Vec<(i64, &[u8])> = f
            .records
            .iter()
            .map(|(o, r)| (*o, r.value.as_deref().unwrap()))
            .collect();
        assert_eq!(got, [(11, &b"b"[..]), (12, &b"c"[..])]);
        assert_eq!(f.next_offset, Some(14));
        assert_eq!(decode_fetched(&next[..20], 0).unwrap(), Fetched::default());
    }

    #[test]
    fn unreadable_compression_is_named() {
        let mut batch = encode_batch(&[Record::default()], Compression::None).unwrap();
        batch[22] |= 3; // LZ4
        let crc = crc32c(&batch[21..]);
        batch[17..21].copy_from_slice(&crc.to_be_bytes());
        let e = decode_fetched(&batch, 0).unwrap_err().to_string();
        assert!(e.contains("LZ4"), "{e}");
    }

    #[test]
    fn header_size() {
        let batch = encode_batch(
            &[Record {
                timestamp: 1,
                ..Default::default()
            }],
            Compression::None,
        )
        .unwrap();
        // 61-byte header, then one record: length varint + 7 bytes (attrs, 2 deltas, null key,
        // null value, 0 headers).
        assert_eq!(batch.len(), HEADER_SIZE + 1 + 6);
    }
}
