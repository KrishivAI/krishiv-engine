// SPDX-License-Identifier: Apache-2.0
//! `Secret`: an opaque string that never prints.

use std::fmt;

/// A resolved secret value. No `Display`, `Debug` prints `Secret(..)`, the bytes are overwritten on drop (best
/// effort: safe Rust cannot stop the allocator copying), and the only read is [`Secret::expose`].
#[non_exhaustive]
pub struct Secret(String);

impl Secret {
    /// Wrap a value (the engine adapter calls this after resolving a secret reference).
    #[must_use]
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    /// The value, for use in a connection call. Never log it or put it in an error message.
    #[must_use]
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(..)")
    }
}

impl Clone for Secret {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl Drop for Secret {
    fn drop(&mut self) {
        let mut bytes = std::mem::take(&mut self.0).into_bytes();
        bytes.fill(0);
        std::hint::black_box(&bytes);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_hides_the_value() {
        let s = Secret::new("hunter2");
        assert_eq!(format!("{s:?}"), "Secret(..)");
        assert_eq!(format!("{:?}", Some(&s)), "Some(Secret(..))");
        assert_eq!(s.expose(), "hunter2");
        let c = s.clone();
        assert_eq!(c.expose(), s.expose());
    }
}
