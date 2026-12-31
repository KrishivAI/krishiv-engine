// SPDX-License-Identifier: Apache-2.0
//! The `char`/`varchar` type a top-level column declares, as text in its metadata, kept in step
//! with a `RENAME COLUMN` or `DROP COLUMN` of a field nested in it.

use delta_kernel::schema::MetadataValue;
use krishiv_plan::analyzer::DeclaredType;

use super::tree::{CHAR_VARCHAR, Fld, Hop};

/// Renames (`Some`) or removes (`None`) the field at `hops` in the declared type of the column
/// that holds it. A declaration with no `char`/`varchar` left is removed.
pub(super) fn edit_nested(fields: &mut [Fld], hops: &[Hop], rename: Option<&str>) {
    let [Hop::Field(top), path @ ..] = hops else {
        return;
    };
    let Some(field) = fields.get_mut(*top) else {
        return;
    };
    let Some(MetadataValue::String(declared)) = field.metadata.get(CHAR_VARCHAR) else {
        return;
    };
    let Some(edited) = rewrite(declared, path, rename) else {
        return;
    };
    if DeclaredType::parse(&edited).is_limited() {
        field
            .metadata
            .insert(CHAR_VARCHAR.to_owned(), MetadataValue::String(edited));
    } else {
        field.metadata.remove(CHAR_VARCHAR);
    }
}

/// `text`, a `struct<..>`, `array<..>` or `map<..>`, with the field at `path` edited. `None` when
/// `text` does not have that shape.
fn rewrite(text: &str, path: &[Hop], rename: Option<&str>) -> Option<String> {
    let (hop, rest) = path.split_first()?;
    let (head, body) = text.split_once('<')?;
    let (body, tail) = body.rsplit_once('>')?;
    let mut parts: Vec<String> = split(body, ',').into_iter().map(str::to_owned).collect();
    let at = match hop {
        Hop::Field(at) => *at,
        Hop::Element | Hop::Key => 0,
        Hop::Value => 1,
    };
    let part = parts.get(at)?;
    if matches!(hop, Hop::Field(_)) {
        let pieces = split(part, ':');
        let name = *pieces.first()?;
        let ty = part.get(name.len() + 1..)?;
        if !rest.is_empty() {
            parts[at] = format!("{name}:{}", rewrite(ty, rest, rename)?);
        } else if let Some(to) = rename {
            // A plain name stays plain; `,`, `:` or `<` in a bare one would change the shape.
            let plain = to.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
                && to.starts_with(|c: char| !c.is_ascii_digit());
            let to = if name.trim().starts_with('`') || !plain {
                format!("`{}`", to.replace('`', "``"))
            } else {
                to.to_owned()
            };
            parts[at] = format!("{to}:{ty}");
        } else {
            parts.remove(at);
        }
    } else {
        parts[at] = rewrite(part, rest, rename)?;
    }
    Some(format!("{head}<{}>{tail}", parts.join(",")))
}

/// `text` cut at each `separator` that is not inside brackets or quotes.
fn split(text: &str, separator: char) -> Vec<&str> {
    let mut parts = Vec::new();
    let (mut depth, mut quote, mut start) = (0_usize, None, 0);
    for (i, c) in text.char_indices() {
        match (quote, c) {
            (Some(q), _) => quote = quote.filter(|_| c != q),
            (None, '`' | '\'') => quote = Some(c),
            (None, '<' | '(') => depth += 1,
            (None, '>' | ')') => depth = depth.saturating_sub(1),
            (None, _) if c == separator && depth == 0 => {
                parts.push(&text[start..i]);
                start = i + c.len_utf8();
            }
            (None, _) => {}
        }
    }
    parts.push(&text[start..]);
    parts
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_nested_field_is_renamed_and_removed_in_the_declared_type() {
        let text = "array<map<string,struct<`a`:varchar(3),b:decimal(10,2),`c:,d`:char(1)>>>";
        let path = |at| [Hop::Element, Hop::Value, Hop::Field(at)];
        assert_eq!(
            rewrite(text, &path(1), None).as_deref(),
            Some("array<map<string,struct<`a`:varchar(3),`c:,d`:char(1)>>>")
        );
        assert_eq!(
            rewrite(text, &path(0), Some("x`y")).as_deref(),
            Some("array<map<string,struct<`x``y`:varchar(3),b:decimal(10,2),`c:,d`:char(1)>>>")
        );
        assert_eq!(
            rewrite("struct<a:char(1),b:int>", &[Hop::Field(0)], Some("c:,d")).as_deref(),
            Some("struct<`c:,d`:char(1),b:int>")
        );
        for name in ["1a", ""] {
            assert_eq!(
                rewrite("struct<a:char(1)>", &[Hop::Field(0)], Some(name)),
                Some(format!("struct<`{name}`:char(1)>"))
            );
        }
        // `b` was bare and the new name is not.
        assert_eq!(
            rewrite(text, &path(1), Some("x,y")).as_deref(),
            Some("array<map<string,struct<`a`:varchar(3),`x,y`:decimal(10,2),`c:,d`:char(1)>>>")
        );
    }
}
