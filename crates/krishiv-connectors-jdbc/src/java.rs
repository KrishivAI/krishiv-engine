// SPDX-License-Identifier: Apache-2.0
//! Java parsing rules that Spark and pgjdbc apply to text.

/// First code point of each run of ten decimal digits in the scripts `Character.digit` knows, below
/// U+10000.
const ZEROS: [u32; 37] = [
    0x0030, 0x0660, 0x06F0, 0x07C0, 0x0966, 0x09E6, 0x0A66, 0x0AE6, 0x0B66, 0x0BE6, 0x0C66, 0x0CE6,
    0x0D66, 0x0DE6, 0x0E50, 0x0ED0, 0x0F20, 0x1040, 0x1090, 0x17E0, 0x1810, 0x1946, 0x19D0, 0x1A80,
    0x1A90, 0x1B50, 0x1BB0, 0x1C40, 0x1C50, 0xA620, 0xA8D0, 0xA900, 0xA9D0, 0xA9F0, 0xAA50, 0xABF0,
    0xFF10,
];

/// `Character.digit(c, 10)` for one UTF-16 unit; `parseInt` reads nothing above U+FFFF.
pub(crate) fn digit(c: char) -> Option<u32> {
    let c = u32::from(c);
    ZEROS
        .iter()
        .find_map(|zero| c.checked_sub(*zero).filter(|value| *value < 10))
}
