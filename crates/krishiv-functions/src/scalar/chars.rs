// SPDX-License-Identifier: Apache-2.0
//! The character-level string functions (`ascii`, `chr`, `left`, `right`,
//! `repeat`, `space`, `reverse`, `initcap`, `translate`, `locate` and its
//! aliases, `substring_index`, `split_part`, `find_in_set`, `overlay`,
//! `levenshtein`, `soundex`, `luhn_check`, `quote`, `elt`,
//! `concat_ws` and the lengths in bits and bytes) on the kernels of
//! `krishiv_kernels::string`.

use std::sync::Arc;

use arrow_array::types::Int64Type;
use arrow_array::{Array, ArrayRef, Int32Array, StringArray};
use arrow_schema::DataType;
use krishiv_kernels::KernelError;
use krishiv_kernels::Operand;
use krishiv_kernels::string;

use krishiv_common::error::KrishivError;

use super::args::{Bin, Inputs, Prim, Str, to_utf8};
use super::array_edit::{list_of, span, too_long};
use super::string::{shape, utf8};
use super::{BindArg, BindOptions, Binding, FamilyResult, bad_types, listed};

/// Every name this family binds.
pub(super) const NAMES: &[&str] = &[
    "ascii",
    "bit_length",
    "octet_length",
    "chr",
    "char",
    "left",
    "right",
    "repeat",
    "space",
    "reverse",
    "initcap",
    "soundex",
    "quote",
    "translate",
    "instr",
    "find_in_set",
    "locate",
    "__locate_lcase",
    "__find_in_set_lcase",
    "__trim_collated",
    "__icu_case",
    "__like_fold",
    "__like_fold_pattern",
    "__replace_lcase",
    "__translate_lcase",
    "__replace_icu",
    "__translate_icu",
    "__split_part_lcase",
    "__substring_index_lcase",
    "position",
    "substring_index",
    "split_part",
    "overlay",
    "levenshtein",
    "luhn_check",
    "elt",
    "concat_ws",
];

/// Binds the character function `name`.
pub(super) fn bind(name: &str, args: &[BindArg], opts: &BindOptions) -> FamilyResult {
    let listed = listed(NAMES, name)?;
    if listed == "reverse"
        && let Some(binding) = args
            .first()
            .and_then(|a| super::array_shape::reverse_binding(&a.data_type()))
    {
        return Some((listed, Ok(binding)));
    }
    let shape = shape(args);
    let ansi = opts.ansi;
    let ctx = opts.kernel;
    let int = DataType::Int32;
    let one = Operand::Scalar(Some(1));
    let binding = match (listed, shape.as_str()) {
        ("ascii", "S") => Binding::new(int, |x| {
            Ok(Arc::new(string::ascii(&x.strings(0)?)) as ArrayRef)
        }),
        ("octet_length", "S") => Binding::new(int, |x| {
            Ok(Arc::new(string::byte_length(&x.strings(0)?)) as ArrayRef)
        }),
        ("octet_length", "B") => Binding::new(int, |x| {
            Ok(Arc::new(string::byte_length(&x.binaries(0)?)) as ArrayRef)
        }),
        ("bit_length", "S") => Binding::new(int, |x| {
            Ok(Arc::new(string::bit_length(&x.strings(0)?)) as ArrayRef)
        }),
        ("bit_length", "B") => Binding::new(int, |x| {
            Ok(Arc::new(string::bit_length(&x.binaries(0)?)) as ArrayRef)
        }),
        ("chr" | "char", "L") => Binding::new(DataType::Utf8, |x| {
            Ok(utf8(string::chr(&x.array::<Int64Type>(0)?)?))
        }),
        ("left", "SI") => Binding::new(DataType::Utf8, move |x| {
            let (s, n) = (x.str(0)?, x.int(1)?);
            Ok(utf8(string::substring(
                s.operand(),
                one,
                Some(n.operand()),
            )?))
        }),
        ("left", "BI") => Binding::new(DataType::Binary, move |x| {
            let (s, n) = (x.bin(0)?, x.int(1)?);
            let out = string::substring_binary(s.operand(), one, Some(n.operand()))?;
            Ok(Arc::new(out) as ArrayRef)
        }),
        ("right", "SI") => Binding::new(DataType::Utf8, |x| {
            let (s, n) = (x.str(0)?, x.int(1)?);
            Ok(utf8(string::right(s.operand(), n.operand())?))
        }),
        ("repeat", "SI") => Binding::new(DataType::Utf8, |x| {
            let (s, n) = (x.str(0)?, x.int(1)?);
            Ok(utf8(string::repeat(s.operand(), n.operand())?))
        }),
        ("space", "I") => Binding::new(DataType::Utf8, |x| {
            Ok(utf8(string::space(x.int(0)?.operand())?))
        }),
        ("reverse", "B") => Binding::new(DataType::Binary, |x| {
            Ok(Arc::new(string::reverse_binary(&x.binaries(0)?)?) as ArrayRef)
        }),
        ("reverse" | "initcap" | "soundex" | "quote", "S") => {
            let kernel: fn(&StringArray) -> Result<StringArray, KernelError> = match listed {
                "reverse" => string::reverse,
                "initcap" => string::initcap,
                "soundex" => string::soundex,
                _ => string::quote,
            };
            Binding::new(DataType::Utf8, move |x| Ok(utf8(kernel(&x.strings(0)?)?)))
        }
        ("translate", "SSS") => Binding::new(DataType::Utf8, |x| {
            let (s, from, to) = (x.str(0)?, x.str(1)?, x.str(2)?);
            Ok(utf8(string::translate(
                s.operand(),
                from.operand(),
                to.operand(),
            )?))
        }),
        // `instr(str, substr)` is `locate(substr, str)`.
        ("instr", "SS") => Binding::new(int, move |x| {
            let (s, sub) = (x.str(0)?, x.str(1)?);
            let out = string::locate(sub.operand(), s.operand(), one)?;
            Ok(Arc::new(out) as ArrayRef)
        }),
        // `instr(str, substr, pos[, occurrence])` (Spark 4.3).
        ("instr", "SSI" | "SSII") => {
            let with_occurrence = shape.len() == 4;
            Binding::new(int, move |x| {
                let (s, sub, pos) = (x.str(0)?, x.str(1)?, x.int(2)?);
                let occurrence = with_occurrence.then(|| x.int(3)).transpose()?;
                let occurrence = occurrence.as_ref().map_or(one, Prim::operand);
                let out = string::instr_nth(s.operand(), sub.operand(), pos.operand(), occurrence)?;
                Ok(Arc::new(out) as ArrayRef)
            })
        }
        ("__find_in_set_lcase", "SS") => Binding::new(int, |x| {
            let (w, s) = (x.str(0)?, x.str(1)?);
            Ok(Arc::new(string::find_in_set_lcase(w.operand(), s.operand())?) as ArrayRef)
        }),
        ("__locate_lcase", "SSI") => Binding::new(int, move |x| {
            let (sub, s, start) = (x.str(0)?, x.str(1)?, x.int(2)?);
            let out = string::locate_lcase(
                sub.operand(),
                s.operand(),
                start.operand(),
                ctx.spark_version(),
            )?;
            Ok(Arc::new(out) as ArrayRef)
        }),
        ("locate" | "position", "SS" | "SSI") => {
            let with_start = shape.len() == 3;
            Binding::new(int, move |x| {
                let (sub, s) = (x.str(0)?, x.str(1)?);
                let start = with_start.then(|| x.int(2)).transpose()?;
                let start = start.as_ref().map_or(one, Prim::operand);
                let out = string::locate(sub.operand(), s.operand(), start)?;
                Ok(Arc::new(out) as ArrayRef)
            })
        }
        ("substring_index", "SSI") => Binding::new(DataType::Utf8, |x| {
            let (s, d, n) = (x.str(0)?, x.str(1)?, x.int(2)?);
            Ok(utf8(string::substring_index(
                s.operand(),
                d.operand(),
                n.operand(),
            )?))
        }),
        ("split_part", "SSI") => Binding::new(DataType::Utf8, |x| {
            let (s, d, n) = (x.str(0)?, x.str(1)?, x.int(2)?);
            Ok(utf8(string::split_part(
                s.operand(),
                d.operand(),
                n.operand(),
            )?))
        }),
        ("__trim_collated", "ISS") => Binding::new(DataType::Utf8, |x| {
            let (mode, s, chars) = (x.int(0)?, x.str(1)?, x.str(2)?);
            Ok(utf8(string::trim_collated(
                mode.operand(),
                s.operand(),
                chars.operand(),
            )?))
        }),
        ("__icu_case", "IIS") => Binding::new(DataType::Utf8, |x| {
            let (upper, id, s) = (x.int(0)?, x.int(1)?, x.str(2)?);
            Ok(utf8(string::icu_case(
                upper.operand(),
                id.operand(),
                s.operand(),
            )?))
        }),
        ("__like_fold", "IS") => Binding::new(DataType::Utf8, |x| {
            let (ilike, s) = (x.int(0)?, x.str(1)?);
            Ok(utf8(string::like_fold(ilike.operand(), s.operand())?))
        }),
        ("__like_fold_pattern", "ISS") => Binding::new(DataType::Utf8, |x| {
            let (ilike, s, esc) = (x.int(0)?, x.str(1)?, x.str(2)?);
            Ok(utf8(string::like_fold_pattern(
                ilike.operand(),
                s.operand(),
                esc.operand(),
            )?))
        }),
        ("__replace_lcase", "SSS") => Binding::new(DataType::Utf8, |x| {
            let (s, a, b) = (x.str(0)?, x.str(1)?, x.str(2)?);
            Ok(utf8(string::replace_lcase(
                s.operand(),
                a.operand(),
                b.operand(),
            )?))
        }),
        ("__translate_lcase", "SSS") => Binding::new(DataType::Utf8, |x| {
            let (s, a, b) = (x.str(0)?, x.str(1)?, x.str(2)?);
            Ok(utf8(string::translate_lcase(
                s.operand(),
                a.operand(),
                b.operand(),
            )?))
        }),
        ("__replace_icu", "ISSS") => Binding::new(DataType::Utf8, |x| {
            let (id, s, a, b) = (x.int(0)?, x.str(1)?, x.str(2)?, x.str(3)?);
            Ok(utf8(string::replace_icu(
                id.operand(),
                s.operand(),
                a.operand(),
                b.operand(),
            )?))
        }),
        ("__translate_icu", "ISSS") => Binding::new(DataType::Utf8, |x| {
            let (id, s, a, b) = (x.int(0)?, x.str(1)?, x.str(2)?, x.str(3)?);
            Ok(utf8(string::translate_icu(
                id.operand(),
                s.operand(),
                a.operand(),
                b.operand(),
            )?))
        }),
        ("__split_part_lcase", "SSI") => Binding::new(DataType::Utf8, |x| {
            let (s, d, n) = (x.str(0)?, x.str(1)?, x.int(2)?);
            Ok(utf8(string::split_part_lcase(
                s.operand(),
                d.operand(),
                n.operand(),
            )?))
        }),
        ("__substring_index_lcase", "SSI") => Binding::new(DataType::Utf8, |x| {
            let (s, d, n) = (x.str(0)?, x.str(1)?, x.int(2)?);
            Ok(utf8(string::substring_index_lcase(
                s.operand(),
                d.operand(),
                n.operand(),
            )?))
        }),
        ("find_in_set", "SS") => Binding::new(int, |x| {
            let (w, s) = (x.str(0)?, x.str(1)?);
            Ok(Arc::new(string::find_in_set(w.operand(), s.operand())?) as ArrayRef)
        }),
        ("overlay", "SSI" | "SSII") => {
            let with_len = shape.len() == 4;
            Binding::new(DataType::Utf8, move |x| {
                let (s, r, pos) = (x.str(0)?, x.str(1)?, x.int(2)?);
                let len = with_len.then(|| x.int(3)).transpose()?;
                let len = len.as_ref().map(Prim::operand);
                let out = string::overlay(s.operand(), r.operand(), pos.operand(), len)?;
                Ok(utf8(out))
            })
        }
        ("overlay", "BBI" | "BBII") => {
            let with_len = shape.len() == 4;
            Binding::new(DataType::Binary, move |x| {
                let (s, r, pos) = (x.bin(0)?, x.bin(1)?, x.int(2)?);
                let len = with_len.then(|| x.int(3)).transpose()?;
                let len = len.as_ref().map(Prim::operand);
                let out = string::overlay_binary(s.operand(), r.operand(), pos.operand(), len)?;
                Ok(Arc::new(out) as ArrayRef)
            })
        }
        ("levenshtein", "SS" | "SSI") => {
            let with_limit = shape.len() == 3;
            // A NULL literal threshold makes the call NULL (Spark's optimizer
            // propagates it); a NULL read from a column counts as 0.
            let null_limit = matches!(args.get(2), Some(BindArg::Literal(a)) if a.is_null(0));
            Binding::new(int, move |x| {
                if null_limit {
                    return Ok(Arc::new(Int32Array::new_null(x.rows())) as ArrayRef);
                }
                let (l, r) = (x.str(0)?, x.str(1)?);
                let limit = with_limit.then(|| x.int(2)).transpose()?;
                let limit = limit.as_ref().map(Prim::operand);
                let out = string::levenshtein(l.operand(), r.operand(), limit)?;
                Ok(Arc::new(out) as ArrayRef)
            })
        }
        ("luhn_check", "S") => Binding::new(DataType::Boolean, |x| {
            Ok(Arc::new(string::luhn_check(&x.strings(0)?)) as ArrayRef)
        }),
        ("elt", s) if s.len() > 1 && s.starts_with('I') && s[1..].chars().all(|c| c == 'S') => {
            let count = shape.len();
            Binding::new(DataType::Utf8, move |x| {
                let index = x.int(0)?;
                let parts: Vec<Str> = (1..count).map(|i| x.str(i)).collect::<Result<_, _>>()?;
                let operands: Vec<_> = parts.iter().map(Str::operand).collect();
                Ok(utf8(string::elt(index.operand(), &operands, ansi)?))
            })
        }
        ("elt", s) if s.len() > 1 && s.starts_with('I') && s[1..].chars().all(|c| c == 'B') => {
            let count = shape.len();
            Binding::new(DataType::Binary, move |x| {
                let index = x.int(0)?;
                let parts: Vec<Bin> = (1..count).map(|i| x.bin(i)).collect::<Result<_, _>>()?;
                let operands: Vec<_> = parts.iter().map(Bin::operand).collect();
                let out = string::elt_binary(index.operand(), &operands, ansi)?;
                Ok(Arc::new(out) as ArrayRef)
            })
        }
        ("concat_ws", s) if !s.is_empty() && s.chars().all(|c| c == 'S') => {
            let count = shape.len();
            Binding::new(DataType::Utf8, move |x| {
                let sep = x.str(0)?;
                let parts: Vec<Str> = (1..count).map(|i| x.str(i)).collect::<Result<_, _>>()?;
                let operands: Vec<_> = parts.iter().map(Str::operand).collect();
                Ok(utf8(string::concat_ws(sep.operand(), &operands)?))
            })
        }
        ("concat_ws", s) if s.starts_with('S') && s.chars().all(|c| c == 'S' || c == 'A') => {
            let count = shape.len();
            Binding::new(DataType::Utf8, move |x| concat_ws_arrays(x, count))
        }
        _ => return Some((listed, Err(bad_types(listed, args)))),
    };
    Some((listed, Ok(binding)))
}

/// `concat_ws(sep, str | array<str>, ...)` with at least one array argument:
/// the non-NULL strings and the non-NULL elements of the non-NULL arrays,
/// joined by `sep`; NULL only when `sep` is.
fn concat_ws_arrays(x: &Inputs<'_>, count: usize) -> Result<ArrayRef, KrishivError> {
    enum Part {
        Text(StringArray),
        List(arrow_array::ListArray, StringArray),
    }
    let seps = x.strings(0)?;
    let mut parts = Vec::with_capacity(count);
    for i in 1..count {
        let c = x.column(i)?;
        parts.push(if matches!(c.data_type(), DataType::List(_)) {
            let list = list_of(&c, "concat_ws")?.clone();
            let values = to_utf8(list.values().as_ref())?;
            Part::List(list, values)
        } else {
            Part::Text(to_utf8(c.as_ref())?)
        });
    }
    let mut out = arrow_array::builder::StringBuilder::with_capacity(x.rows(), 0);
    let mut text = String::new();
    let mut total = 0usize;
    for row in 0..x.rows() {
        if seps.is_null(row) {
            out.append_null();
            continue;
        }
        let sep = seps.value(row);
        text.clear();
        let mut first = true;
        let mut push = |piece: &str| {
            if !first {
                text.push_str(sep);
            }
            first = false;
            text.push_str(piece);
        };
        for part in &parts {
            match part {
                Part::Text(a) => {
                    if a.is_valid(row) {
                        push(a.value(row));
                    }
                }
                Part::List(list, values) => {
                    if list.is_valid(row) {
                        let (start, len) = span(list, row);
                        for at in start..start + len {
                            if values.is_valid(at) {
                                push(values.value(at));
                            }
                        }
                    }
                }
            }
        }
        total = total.saturating_add(text.len());
        if i32::try_from(total).is_err() {
            return Err(too_long("concat_ws", total));
        }
        out.append_value(&text);
    }
    Ok(Arc::new(out.finish()))
}
