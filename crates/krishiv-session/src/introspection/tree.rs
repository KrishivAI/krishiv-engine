// SPDX-License-Identifier: Apache-2.0
//! `StructType.treeString`: a schema as `printSchema` and the `Schema` row of `SHOW TABLE EXTENDED` print it.

use krishiv_types::DataType;

/// `StructType.treeString` of `fields` (name, type, nullable), as `printSchema` prints it.
pub(crate) fn tree_string(fields: &[(&str, &DataType, bool)]) -> String {
    let mut out = String::from("root\n");
    for (name, ty, nullable) in fields {
        tree_field(
            &mut out,
            " |",
            name,
            ty,
            &format!("(nullable = {nullable})"),
        );
    }
    out
}

fn tree_field(out: &mut String, prefix: &str, name: &str, ty: &DataType, note: &str) {
    out.push_str(&format!("{prefix}-- {name}: {} {note}\n", ty.type_name()));
    tree_children(out, &format!("{prefix}    |"), ty);
}

/// `buildFormattedString` of a nested type: its element, key and value, or fields.
fn tree_children(out: &mut String, prefix: &str, ty: &DataType) {
    match ty {
        DataType::Array(a) => tree_field(
            out,
            prefix,
            "element",
            a.element_type(),
            &format!("(containsNull = {})", a.contains_null()),
        ),
        DataType::Map(m) => {
            out.push_str(&format!("{prefix}-- key: {}\n", m.key_type().type_name()));
            tree_children(out, &format!("{prefix}    |"), m.key_type());
            tree_field(
                out,
                prefix,
                "value",
                m.value_type(),
                &format!("(valueContainsNull = {})", m.value_contains_null()),
            );
        }
        DataType::Struct(st) => {
            for f in st.fields() {
                tree_field(
                    out,
                    prefix,
                    f.name(),
                    f.data_type(),
                    &format!("(nullable = {})", f.nullable()),
                );
            }
        }
        _ => {}
    }
}
