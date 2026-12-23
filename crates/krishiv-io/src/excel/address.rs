// SPDX-License-Identifier: Apache-2.0
//! `dataAddress`: a sheet, a cell range, or a range of a sheet, in Excel's
//! A1 notation.
//!
//! Forms: `Sheet1!B3:F200`, `B3:F200` (the first sheet, or `sheetIndex`'s)
//! and `Sheet1`. Text without `!` is a range only when it has the
//! `<cell>:<cell>` shape, so a sheet named like a cell (`Q1`) still reads
//! as a sheet. A sheet name is quoted with `'` when it holds `!` or `'`;
//! a quote inside the name is doubled (`'It''s'!A1:B2`), as Excel writes it.

use super::options::{MAX_COLUMNS, MAX_ROWS};

/// A rectangle of cells, 0-based, both ends included.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Region {
    pub first_row: u32,
    pub first_col: u32,
    pub last_row: u32,
    pub last_col: u32,
}

impl Region {
    /// Whether the cell at `row`, `col` lies inside.
    pub(crate) fn contains(&self, row: u32, col: u32) -> bool {
        (self.first_row..=self.last_row).contains(&row)
            && (self.first_col..=self.last_col).contains(&col)
    }

    /// The columns it spans.
    pub(crate) fn width(&self) -> u32 {
        self.last_col - self.first_col + 1
    }
}

/// A parsed `dataAddress`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct DataAddress {
    pub sheet: Option<String>,
    pub region: Option<Region>,
}

impl DataAddress {
    /// Parses `text` (see the module docs).
    ///
    /// # Errors
    /// Why `text` is not an address.
    pub(crate) fn parse(text: &str) -> Result<Self, String> {
        if text.trim().is_empty() {
            return Err("the address is empty".to_owned());
        }
        if let Some(quoted) = text.strip_prefix('\'') {
            let (name, rest) = unquote(quoted)?;
            return match rest {
                "" => Ok(Self {
                    sheet: Some(name),
                    region: None,
                }),
                _ => match rest.strip_prefix('!') {
                    Some(range) => Ok(Self {
                        sheet: Some(name),
                        region: Some(parse_range(range)?),
                    }),
                    None => Err("a quoted sheet name is followed by `!` and a range".to_owned()),
                },
            };
        }
        match text.rsplit_once('!') {
            Some((sheet, range)) => {
                if sheet.is_empty() {
                    return Err("the sheet name before `!` is empty".to_owned());
                }
                if sheet.contains(['!', '\'']) {
                    return Err("a sheet name with `!` or `'` is quoted: 'name'!A1:B2".to_owned());
                }
                Ok(Self {
                    sheet: Some(sheet.to_owned()),
                    region: Some(parse_range(range)?),
                })
            }
            None => match parse_range(text) {
                Ok(region) => Ok(Self {
                    sheet: None,
                    region: Some(region),
                }),
                Err(_) if !text.contains(':') => Ok(Self {
                    sheet: Some(text.to_owned()),
                    region: None,
                }),
                Err(why) => Err(why),
            },
        }
    }
}

/// The name of a quoted sheet (`quoted` is after the opening quote) and the
/// text after its closing quote.
fn unquote(quoted: &str) -> Result<(String, &str), String> {
    let mut name = String::new();
    let mut chars = quoted.char_indices();
    while let Some((i, c)) = chars.next() {
        if c != '\'' {
            name.push(c);
            continue;
        }
        if quoted[i + 1..].starts_with('\'') {
            name.push('\'');
            chars.next();
            continue;
        }
        if name.is_empty() {
            return Err("the quoted sheet name is empty".to_owned());
        }
        return Ok((name, &quoted[i + 1..]));
    }
    Err("the sheet name has no closing quote".to_owned())
}

/// `A1:B2` (either corner first) as a region.
fn parse_range(text: &str) -> Result<Region, String> {
    let Some((a, b)) = text.split_once(':') else {
        return Err(format!("`{text}` is not a cell range such as B3:F200"));
    };
    let (r1, c1) = parse_cell(a)?;
    let (r2, c2) = parse_cell(b)?;
    Ok(Region {
        first_row: r1.min(r2),
        first_col: c1.min(c2),
        last_row: r1.max(r2),
        last_col: c1.max(c2),
    })
}

/// `B3` (`$B$3` too) as a 0-based row and column.
fn parse_cell(text: &str) -> Result<(u32, u32), String> {
    let bad = || format!("`{text}` is not a cell such as B3");
    let s = text.trim().strip_prefix('$').unwrap_or(text.trim());
    let letters = s.find(|c: char| !c.is_ascii_alphabetic()).ok_or_else(bad)?;
    if letters == 0 || letters > 3 {
        return Err(bad());
    }
    let mut col = 0_u32;
    for c in s[..letters].chars() {
        col = col * 26 + (u32::from(c.to_ascii_uppercase()) - u32::from('A') + 1);
    }
    let digits = s[letters..].strip_prefix('$').unwrap_or(&s[letters..]);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) || digits.starts_with('0') {
        return Err(bad());
    }
    let row: u32 = digits.parse().map_err(|_| bad())?;
    if col > MAX_COLUMNS || row > MAX_ROWS {
        return Err(format!(
            "`{text}` is outside a sheet (XFD{MAX_ROWS} is the last cell)"
        ));
    }
    Ok((row - 1, col - 1))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn region(a: (u32, u32), b: (u32, u32)) -> Option<Region> {
        Some(Region {
            first_row: a.0,
            first_col: a.1,
            last_row: b.0,
            last_col: b.1,
        })
    }

    #[test]
    fn forms() {
        assert_eq!(
            DataAddress::parse("Sheet1!B3:F200").unwrap(),
            DataAddress {
                sheet: Some("Sheet1".into()),
                region: region((2, 1), (199, 5)),
            }
        );
        assert_eq!(
            DataAddress::parse("b3:$F$200").unwrap(),
            DataAddress {
                sheet: None,
                region: region((2, 1), (199, 5)),
            }
        );
        assert_eq!(
            DataAddress::parse("F200:B3").unwrap().region,
            region((2, 1), (199, 5))
        );
        // A sheet named like a cell is a sheet.
        assert_eq!(
            DataAddress::parse("Q1").unwrap(),
            DataAddress {
                sheet: Some("Q1".into()),
                region: None,
            }
        );
        assert_eq!(
            DataAddress::parse("'It''s!'!A1:XFD1048576").unwrap(),
            DataAddress {
                sheet: Some("It's!".into()),
                region: region((0, 0), (1_048_575, 16_383)),
            }
        );
        assert_eq!(
            DataAddress::parse("'My Sheet'").unwrap().sheet.as_deref(),
            Some("My Sheet")
        );
    }

    #[test]
    fn refusals() {
        for bad in [
            "",
            " ",
            "!A1:B2",
            "Sheet1!",
            "Sheet1!A1",
            "A0:B2",
            "A1:XFE1",
            "A1:A1048577",
            "AAAA1:B2",
            "1A:B2",
            "'unclosed",
            "''!A1:B2",
            "'S'x",
            "a'b!A1:B2",
            "A1:B",
        ] {
            assert!(DataAddress::parse(bad).is_err(), "{bad:?}");
        }
    }
}
