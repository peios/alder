//! Ordered compound keys: the [`Key`] builder and the checked [`KeyReader`] decoder.

use std::error::Error;
use std::fmt;

const ESCAPE: u8 = 0x00;
const ESCAPED_ZERO: u8 = 0xFF;
const TERMINATOR: u8 = 0x00;
const ID_LEN: usize = 16;

/// An ordered compound key built from typed components.
///
/// A key is a tuple of components encoded so that comparing the encoded bytes
/// lexicographically gives the same order as comparing the tuples component by component.
/// [`KeyReader`] decodes the components again, checking that the input is well formed.
///
/// ```
/// use alderec::{Key, KeyReader};
///
/// let user = [7; 16];
/// let early = Key::new().id(user).text("alpha").u64(9);
/// let late = Key::new().id(user).text("alpha").u64(10);
/// assert!(early < late);
///
/// let mut reader = KeyReader::new(late.as_slice());
/// assert_eq!(reader.id()?, user);
/// assert_eq!(reader.text()?, "alpha");
/// assert_eq!(reader.u64()?, 10);
/// reader.finish()?;
/// # Ok::<(), alderec::KeyError>(())
/// ```
///
/// # Format
///
/// Components carry no type tags or lengths beyond what is described here:
///
/// - `id`: the 16 bytes unchanged.
/// - `u32`, `u64`: big-endian.
/// - `i32`, `i64`: big-endian with the sign bit inverted.
/// - `boolean`: one byte, `00` for false and `01` for true.
/// - `f64`: the IEEE 754 bits, big-endian, with every bit inverted for a negative sign and only
///   the sign bit inverted otherwise.
/// - `bytes`, `text`: each `00` byte is written as `00 FF`, other bytes unchanged, followed by
///   the terminator `00 00`. Text is encoded as its UTF-8 bytes.
/// - [`Key::descending`]: the components written by the closure, with every byte inverted.
///
/// Each encoding is prefix-free, so a tuple's encoding is the concatenation of its
/// components' encodings, and a tuple with more components starts with the encoding of any
/// tuple it extends. Every byte string accepted by a decoder is the unique encoding of the
/// value returned.
///
/// # Order and limitations
///
/// - Order and decoding are only meaningful between keys whose components have the same
///   types in the same positions and directions. The bytes do not record the types, and
///   reading a key with a different schema can succeed with meaningless values.
/// - A tuple sorts before its extensions, whatever the direction of the extra
///   components, so `("a")` sorts before `("a", x)` for every `x`.
/// - Byte strings sort by unsigned binary comparison, with a shorter prefix first.
/// - Text sorts by Unicode code point. There is no normalisation, case folding or collation,
///   so canonically equivalent strings with different code points are different keys.
/// - `f64` sorts by [`f64::total_cmp`]: negative NaNs first, then negative infinity, the
///   finite values with `-0.0` before `+0.0`, positive infinity and positive NaNs. NaN payloads
///   and the sign of zero are preserved, so equal-comparing floats can be different keys.
/// - Each `00` in a variable-length component takes two bytes.
#[derive(Clone, Debug, Default, Eq, PartialEq, Ord, PartialOrd, Hash)]
#[must_use = "builder methods return the extended key"]
pub struct Key(Vec<u8>);

impl Key {
    /// Returns an empty key, the encoding of the empty tuple.
    pub fn new() -> Self {
        Self(Vec::new())
    }

    /// Appends a byte string. Any bytes are allowed, including an empty string.
    pub fn bytes(mut self, value: impl AsRef<[u8]>) -> Self {
        let value = value.as_ref();
        self.0.reserve(value.len() + 2);
        for &byte in value {
            self.0.push(byte);
            if byte == ESCAPE {
                self.0.push(ESCAPED_ZERO);
            }
        }
        self.0.extend_from_slice(&[ESCAPE, TERMINATOR]);
        self
    }

    /// Appends text, ordered by Unicode code point.
    pub fn text(self, value: &str) -> Self {
        self.bytes(value)
    }

    /// Appends a 16-byte identifier.
    pub fn id(mut self, value: [u8; ID_LEN]) -> Self {
        self.0.extend_from_slice(&value);
        self
    }

    /// Appends an unsigned 32-bit integer.
    pub fn u32(mut self, value: u32) -> Self {
        self.0.extend_from_slice(&value.to_be_bytes());
        self
    }

    /// Appends an unsigned 64-bit integer.
    pub fn u64(mut self, value: u64) -> Self {
        self.0.extend_from_slice(&value.to_be_bytes());
        self
    }

    /// Appends a signed 32-bit integer.
    pub fn i32(self, value: i32) -> Self {
        self.u32(value.cast_unsigned() ^ (1 << 31))
    }

    /// Appends a signed 64-bit integer.
    pub fn i64(self, value: i64) -> Self {
        self.u64(value.cast_unsigned() ^ (1 << 63))
    }

    /// Appends a boolean, with `false` before `true`.
    pub fn boolean(mut self, value: bool) -> Self {
        self.0.push(u8::from(value));
        self
    }

    /// Appends a float, ordered by [`f64::total_cmp`] and preserving its exact bits.
    pub fn f64(self, value: f64) -> Self {
        let bits = value.to_bits();
        let mask = if bits >> 63 == 1 { u64::MAX } else { 1 << 63 };
        self.u64(bits ^ mask)
    }

    /// Appends the components written by `components` in descending order.
    ///
    /// `components` receives an empty key and returns it with the section's components
    /// appended. Read them with [`KeyReader::descending`]. Descending sections can be nested,
    /// which restores ascending order inside the inner section.
    ///
    /// ```
    /// use alderec::Key;
    ///
    /// let newer = Key::new().text("log").descending(|key| key.u64(20));
    /// let older = Key::new().text("log").descending(|key| key.u64(10));
    /// assert!(newer < older);
    /// ```
    pub fn descending(mut self, components: impl FnOnce(Self) -> Self) -> Self {
        let section = components(Self::new());
        self.0.extend(section.0.iter().map(|byte| !byte));
        self
    }

    /// Returns the encoded bytes.
    pub fn as_slice(&self) -> &[u8] {
        &self.0
    }

    /// Returns the encoded bytes, consuming the key.
    pub fn into_bytes(self) -> Vec<u8> {
        self.0
    }
}

impl AsRef<[u8]> for Key {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

impl From<Key> for Vec<u8> {
    fn from(key: Key) -> Self {
        key.0
    }
}

/// Decodes the components of an encoded [`Key`] in order.
///
/// Call the method for each component's type, in the order the key was built, then
/// [`finish`](Self::finish) to check that nothing remains. A failed read returns an error and
/// leaves the reader where it was. Decoding never allocates more than the input's length.
#[derive(Clone, Debug)]
pub struct KeyReader<'a> {
    input: &'a [u8],
    offset: usize,
    mask: u8,
}

impl<'a> KeyReader<'a> {
    /// Returns a reader positioned at the start of `input`.
    pub fn new(input: &'a [u8]) -> Self {
        Self {
            input,
            offset: 0,
            mask: 0,
        }
    }

    /// Reads a byte string written by [`Key::bytes`].
    pub fn bytes(&mut self) -> Result<Vec<u8>, KeyError> {
        let start = self.offset;
        let mut length = 0;
        let mut index = start;
        loop {
            let byte = self.byte_at(index)?;
            if byte == ESCAPE {
                match self.byte_at(index + 1)? {
                    TERMINATOR => break,
                    ESCAPED_ZERO => index += 2,
                    found => {
                        return Err(KeyError::InvalidEscape {
                            offset: index + 1,
                            found,
                        });
                    }
                }
            } else {
                index += 1;
            }
            length += 1;
        }

        let mut value = Vec::with_capacity(length);
        let mut index = start;
        while value.len() < length {
            let byte = self.input[index] ^ self.mask;
            value.push(byte);
            index += if byte == ESCAPE { 2 } else { 1 };
        }
        self.offset = index + 2;
        Ok(value)
    }

    /// Reads text written by [`Key::text`], checking that it is valid UTF-8.
    pub fn text(&mut self) -> Result<String, KeyError> {
        let offset = self.offset;
        let mut copy = self.clone();
        let text =
            String::from_utf8(copy.bytes()?).map_err(|_| KeyError::InvalidUtf8 { offset })?;
        *self = copy;
        Ok(text)
    }

    /// Reads a 16-byte identifier written by [`Key::id`].
    pub fn id(&mut self) -> Result<[u8; ID_LEN], KeyError> {
        self.fixed()
    }

    /// Reads an unsigned 32-bit integer written by [`Key::u32`].
    pub fn u32(&mut self) -> Result<u32, KeyError> {
        self.fixed().map(u32::from_be_bytes)
    }

    /// Reads an unsigned 64-bit integer written by [`Key::u64`].
    pub fn u64(&mut self) -> Result<u64, KeyError> {
        self.fixed().map(u64::from_be_bytes)
    }

    /// Reads a signed 32-bit integer written by [`Key::i32`].
    pub fn i32(&mut self) -> Result<i32, KeyError> {
        self.u32().map(|value| (value ^ (1 << 31)).cast_signed())
    }

    /// Reads a signed 64-bit integer written by [`Key::i64`].
    pub fn i64(&mut self) -> Result<i64, KeyError> {
        self.u64().map(|value| (value ^ (1 << 63)).cast_signed())
    }

    /// Reads a boolean written by [`Key::boolean`].
    pub fn boolean(&mut self) -> Result<bool, KeyError> {
        let offset = self.offset;
        let value = match self.byte_at(offset)? {
            0 => false,
            1 => true,
            found => return Err(KeyError::InvalidBoolean { offset, found }),
        };
        self.offset += 1;
        Ok(value)
    }

    /// Reads a float written by [`Key::f64`], with its exact bits.
    pub fn f64(&mut self) -> Result<f64, KeyError> {
        let bits = self.u64()?;
        let mask = if bits >> 63 == 1 { 1 << 63 } else { u64::MAX };
        Ok(f64::from_bits(bits ^ mask))
    }

    /// Reads components written by [`Key::descending`].
    ///
    /// `components` reads the same components, in the same order, as the closure that wrote
    /// them. If it fails, the reader is left where it was before this call.
    pub fn descending<T>(
        &mut self,
        components: impl FnOnce(&mut Self) -> Result<T, KeyError>,
    ) -> Result<T, KeyError> {
        let mut copy = self.clone();
        copy.mask = !copy.mask;
        let value = components(&mut copy)?;
        copy.mask = self.mask;
        *self = copy;
        Ok(value)
    }

    /// Returns whether every byte of the input has been read.
    pub fn is_at_end(&self) -> bool {
        self.offset == self.input.len()
    }

    /// Checks that every byte of the input has been read.
    pub fn finish(self) -> Result<(), KeyError> {
        if self.is_at_end() {
            Ok(())
        } else {
            Err(KeyError::TrailingBytes {
                offset: self.offset,
                count: self.input.len() - self.offset,
            })
        }
    }

    fn byte_at(&self, index: usize) -> Result<u8, KeyError> {
        match self.input.get(index) {
            Some(byte) => Ok(byte ^ self.mask),
            None => Err(KeyError::Truncated {
                offset: self.offset,
            }),
        }
    }

    fn fixed<const N: usize>(&mut self) -> Result<[u8; N], KeyError> {
        let Some(bytes) = self
            .input
            .get(self.offset..)
            .and_then(|rest| rest.first_chunk())
        else {
            return Err(KeyError::Truncated {
                offset: self.offset,
            });
        };
        let value = bytes.map(|byte| byte ^ self.mask);
        self.offset += N;
        Ok(value)
    }
}

/// An encoded key could not be decoded as the requested components.
///
/// Offsets count bytes from the start of the reader's input.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
#[non_exhaustive]
pub enum KeyError {
    /// The input ended inside the component starting at `offset`.
    Truncated {
        /// Offset of the component being read.
        offset: usize,
    },
    /// A `00` byte in a byte string was followed by a byte other than `FF` or `00`.
    InvalidEscape {
        /// Offset of the byte after the `00`.
        offset: usize,
        /// The byte found there, in ascending form.
        found: u8,
    },
    /// A boolean was neither `00` nor `01`.
    InvalidBoolean {
        /// Offset of the boolean.
        offset: usize,
        /// The byte found there, in ascending form.
        found: u8,
    },
    /// A text component was not valid UTF-8.
    InvalidUtf8 {
        /// Offset of the text component.
        offset: usize,
    },
    /// Input remained after the last component.
    TrailingBytes {
        /// Offset of the first unread byte.
        offset: usize,
        /// Number of unread bytes.
        count: usize,
    },
}

impl fmt::Display for KeyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Truncated { offset } => {
                write!(f, "key ends inside the component at offset {offset}")
            }
            Self::InvalidEscape { offset, found } => {
                write!(
                    f,
                    "invalid byte string escape {found:#04x} at offset {offset}"
                )
            }
            Self::InvalidBoolean { offset, found } => {
                write!(f, "invalid boolean {found:#04x} at offset {offset}")
            }
            Self::InvalidUtf8 { offset } => {
                write!(f, "text at offset {offset} is not valid UTF-8")
            }
            Self::TrailingBytes { offset, count } => {
                write!(f, "{count} unread key bytes at offset {offset}")
            }
        }
    }
}

impl Error for KeyError {}

#[cfg(test)]
mod tests;
