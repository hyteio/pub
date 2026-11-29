//! Kafka's binary primitives: big-endian integers, (zigzag) varints, and the classic and
//! "flexible" (compact) encodings of strings, bytes and arrays, plus tagged fields.
//!
//! Flexible versions write lengths as unsigned varints of length + 1 (0 = null) and end each
//! structure with a tagged-field section (a count, then tag/size/data); pub writes none and skips
//! any it reads.

use pub_core::{Result, bail_kind};

#[derive(Default)]
pub struct Writer {
    pub buf: Vec<u8>,
}

impl Writer {
    pub fn i8(&mut self, v: i8) -> &mut Self {
        self.buf.push(v as u8);
        self
    }
    pub fn i16(&mut self, v: i16) -> &mut Self {
        self.buf.extend_from_slice(&v.to_be_bytes());
        self
    }
    pub fn i32(&mut self, v: i32) -> &mut Self {
        self.buf.extend_from_slice(&v.to_be_bytes());
        self
    }
    pub fn i64(&mut self, v: i64) -> &mut Self {
        self.buf.extend_from_slice(&v.to_be_bytes());
        self
    }
    pub fn bool(&mut self, v: bool) -> &mut Self {
        self.buf.push(v as u8);
        self
    }
    pub fn uvarint(&mut self, mut v: u64) -> &mut Self {
        while v >= 0x80 {
            self.buf.push((v as u8) | 0x80);
            v >>= 7;
        }
        self.buf.push(v as u8);
        self
    }
    /// Zigzag varint (record fields).
    pub fn varint(&mut self, v: i64) -> &mut Self {
        self.uvarint(((v << 1) ^ (v >> 63)) as u64)
    }
    pub fn raw(&mut self, b: &[u8]) -> &mut Self {
        self.buf.extend_from_slice(b);
        self
    }
    /// int16 length + UTF-8; -1 = null.
    pub fn string(&mut self, s: Option<&str>) -> &mut Self {
        match s {
            Some(s) => self.i16(s.len() as i16).raw(s.as_bytes()),
            None => self.i16(-1),
        }
    }
    /// unsigned varint length + 1, then UTF-8; 0 = null.
    pub fn compact_string(&mut self, s: Option<&str>) -> &mut Self {
        self.compact_bytes(s.map(str::as_bytes))
    }
    pub fn compact_bytes(&mut self, b: Option<&[u8]>) -> &mut Self {
        match b {
            Some(b) => self.uvarint(b.len() as u64 + 1).raw(b),
            None => self.uvarint(0),
        }
    }
    /// Compact array header: unsigned varint count + 1; 0 = null.
    pub fn compact_len(&mut self, n: Option<usize>) -> &mut Self {
        self.uvarint(n.map_or(0, |n| n as u64 + 1))
    }
    /// An empty tagged-field section.
    pub fn no_tags(&mut self) -> &mut Self {
        self.uvarint(0)
    }
}

pub struct Reader<'a> {
    buf: &'a [u8],
    what: &'static str,
}

impl<'a> Reader<'a> {
    pub fn new(buf: &'a [u8], what: &'static str) -> Self {
        Reader { buf, what }
    }

    pub fn remaining(&self) -> usize {
        self.buf.len()
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        if self.buf.len() < n {
            bail_kind!(Protocol, "truncated Kafka {}", self.what);
        }
        let (head, rest) = self.buf.split_at(n);
        self.buf = rest;
        Ok(head)
    }

    pub fn i8(&mut self) -> Result<i8> {
        Ok(self.take(1)?[0] as i8)
    }
    pub fn i16(&mut self) -> Result<i16> {
        Ok(i16::from_be_bytes(self.take(2)?.try_into().unwrap()))
    }
    pub fn i32(&mut self) -> Result<i32> {
        Ok(i32::from_be_bytes(self.take(4)?.try_into().unwrap()))
    }
    pub fn i64(&mut self) -> Result<i64> {
        Ok(i64::from_be_bytes(self.take(8)?.try_into().unwrap()))
    }
    pub fn bool(&mut self) -> Result<bool> {
        Ok(self.take(1)?[0] != 0)
    }
    pub fn uuid(&mut self) -> Result<[u8; 16]> {
        Ok(self.take(16)?.try_into().unwrap())
    }
    pub fn uvarint(&mut self) -> Result<u64> {
        let mut v = 0u64;
        for shift in (0..64).step_by(7) {
            let b = self.take(1)?[0];
            v |= ((b & 0x7f) as u64) << shift;
            if b & 0x80 == 0 {
                return Ok(v);
            }
        }
        bail_kind!(Protocol, "Kafka varint too long in {}", self.what)
    }
    pub fn varint(&mut self) -> Result<i64> {
        let u = self.uvarint()?;
        Ok(((u >> 1) as i64) ^ -((u & 1) as i64))
    }
    pub fn raw(&mut self, n: usize) -> Result<&'a [u8]> {
        self.take(n)
    }

    pub fn string(&mut self) -> Result<Option<String>> {
        match self.i16()? {
            -1 => Ok(None),
            n if n < 0 => bail_kind!(Protocol, "bad string length in Kafka {}", self.what),
            n => Ok(Some(
                String::from_utf8_lossy(self.take(n as usize)?).into_owned(),
            )),
        }
    }
    pub fn compact_bytes(&mut self) -> Result<Option<&'a [u8]>> {
        match self.uvarint()? {
            0 => Ok(None),
            n => {
                let n = usize::try_from(n - 1).unwrap_or(usize::MAX);
                Ok(Some(self.take(n)?))
            }
        }
    }
    pub fn compact_string(&mut self) -> Result<Option<String>> {
        Ok(self
            .compact_bytes()?
            .map(|b| String::from_utf8_lossy(b).into_owned()))
    }
    /// A compact array's length; `None` for null.
    pub fn compact_len(&mut self) -> Result<Option<usize>> {
        match self.uvarint()? {
            0 => Ok(None),
            n => {
                let n = usize::try_from(n - 1).unwrap_or(usize::MAX);
                // Each element takes at least a byte: a bigger count is corrupt, not a reason
                // to allocate.
                if n > self.buf.len() {
                    bail_kind!(Protocol, "bad array length in Kafka {}", self.what);
                }
                Ok(Some(n))
            }
        }
    }
    /// A classic array's length (int32; -1 = null).
    pub fn array_len(&mut self) -> Result<Option<usize>> {
        match self.i32()? {
            -1 => Ok(None),
            n if n < 0 || n as usize > self.buf.len() => {
                bail_kind!(Protocol, "bad array length in Kafka {}", self.what)
            }
            n => Ok(Some(n as usize)),
        }
    }
    /// Skip a tagged-field section.
    pub fn skip_tags(&mut self) -> Result<()> {
        let n = self.uvarint()?;
        for _ in 0..n {
            self.uvarint()?;
            let size = usize::try_from(self.uvarint()?).unwrap_or(usize::MAX);
            self.take(size)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn varints_round_trip() {
        for v in [
            0i64,
            1,
            -1,
            63,
            -64,
            64,
            300,
            -300,
            i32::MAX as i64,
            i64::MIN,
            i64::MAX,
        ] {
            let mut w = Writer::default();
            w.varint(v);
            assert_eq!(Reader::new(&w.buf, "t").varint().unwrap(), v, "{v}");
        }
        // Kafka's documented examples: zigzag 1 -> 0x02, -1 -> 0x01, 300 -> 0xD8 0x04.
        let mut w = Writer::default();
        w.varint(1).varint(-1).varint(300);
        assert_eq!(w.buf, [0x02, 0x01, 0xd8, 0x04]);
    }

    #[test]
    fn strings_and_arrays() {
        let mut w = Writer::default();
        w.string(Some("ab"))
            .string(None)
            .compact_string(Some("xyz"))
            .compact_string(None)
            .compact_len(Some(2))
            .no_tags();
        assert_eq!(
            w.buf,
            [0, 2, b'a', b'b', 0xff, 0xff, 4, b'x', b'y', b'z', 0, 3, 0]
        );
        let mut r = Reader::new(&w.buf, "t");
        assert_eq!(r.string().unwrap().as_deref(), Some("ab"));
        assert_eq!(r.string().unwrap(), None);
        assert_eq!(r.compact_string().unwrap().as_deref(), Some("xyz"));
        assert_eq!(r.compact_string().unwrap(), None);
        assert!(r.compact_len().is_err(), "count 2 but only 1 byte left");
    }

    #[test]
    fn tags_are_skipped_and_truncation_fails() {
        // Two tagged fields: tag 0 (2 bytes), tag 5 (0 bytes), then an int16.
        let buf = [2, 0, 2, 0xaa, 0xbb, 5, 0, 0, 7];
        let mut r = Reader::new(&buf, "t");
        r.skip_tags().unwrap();
        assert_eq!(r.i16().unwrap(), 7);
        assert!(Reader::new(&[0, 1], "t").i32().is_err());
    }
}
