// SPDX-License-Identifier: Apache-2.0
//! Whether files that were staged under an older schema or spec may still be committed (commit
//! protocol §7.2, "Metadata changed while a group waits").
//!
//! Fields are matched by id, so a rename to a new name, a move and a changed comment are no change
//! here. A name that now belongs to another field is one: the query writes its columns by name, so the
//! files' values would not be where the query's next rows go. Whatever is not known to be safe is
//! refused.

use iceberg::spec::{NestedFieldRef, PrimitiveType, TableMetadata, Type};

/// Why files written with `schema_id` and `spec_id` cannot be committed to `metadata`; `None` when
/// they can.
pub(super) fn incompatible(
    metadata: &TableMetadata,
    schema_id: i32,
    spec_id: i32,
) -> Option<String> {
    if metadata.partition_spec_by_id(spec_id).is_none() {
        return Some(format!("the partition spec {spec_id} was removed"));
    }
    let Some(written) = metadata.schema_by_id(schema_id) else {
        return Some(format!("the schema {schema_id} was removed"));
    };
    let current = metadata.current_schema();
    if written.schema_id() == current.schema_id() {
        return None;
    }
    fields(written.as_struct().fields(), current.as_struct().fields())
}

/// The first change from `written` to `current` that the files do not survive.
fn fields(written: &[NestedFieldRef], current: &[NestedFieldRef]) -> Option<String> {
    current.iter().find_map(|now| {
        let same_name = |f: &NestedFieldRef| f.name.eq_ignore_ascii_case(&now.name);
        // A field that keeps its name is the same one, also beside a name in another case.
        let kept = |f: &NestedFieldRef, others: &[NestedFieldRef]| {
            others.iter().any(|o| o.id == f.id && o.name == f.name)
        };
        let replaced = |f: &NestedFieldRef| f.id != now.id && same_name(f) && !kept(f, current);
        if !kept(now, written) && written.iter().any(replaced) {
            return Some(format!(
                "the column {} is another one than when the files were written",
                now.name
            ));
        }
        let Some(then) = written.iter().find(|f| f.id == now.id) else {
            // The files read as the initial default, or as NULL without one.
            return (now.required && now.initial_default.is_none())
                .then(|| format!("the required column {} was added", now.name));
        };
        if now.required && !then.required {
            return Some(format!("the column {} was made required", now.name));
        }
        types(&then.field_type, &now.field_type, &now.name)
    })
}

fn types(then: &Type, now: &Type, name: &str) -> Option<String> {
    let one = std::slice::from_ref::<NestedFieldRef>;
    match (then, now) {
        (Type::Struct(a), Type::Struct(b)) => fields(a.fields(), b.fields()),
        (Type::List(a), Type::List(b)) if a.element_field.id == b.element_field.id => {
            fields(one(&a.element_field), one(&b.element_field))
        }
        (Type::Map(a), Type::Map(b))
            if a.key_field.id == b.key_field.id && a.value_field.id == b.value_field.id =>
        {
            fields(one(&a.key_field), one(&b.key_field))
                .or_else(|| fields(one(&a.value_field), one(&b.value_field)))
        }
        (Type::Primitive(a), Type::Primitive(b)) if a == b || widened(a, b) => None,
        _ => Some(format!(
            "the type of the column {name} was changed from {then} to {now}"
        )),
    }
}

/// Iceberg's type promotions that need no rewrite of the files.
fn widened(then: &PrimitiveType, now: &PrimitiveType) -> bool {
    use PrimitiveType::{Decimal, Double, Float, Int, Long};
    match (then, now) {
        (Int, Long) | (Float, Double) => true,
        (
            Decimal {
                precision: p,
                scale: s,
            },
            Decimal {
                precision: q,
                scale: t,
            },
        ) => s == t && q >= p,
        _ => false,
    }
}
