// SPDX-License-Identifier: Apache-2.0
//! The rescued data of an XML record: what the table schema has no place for,
//! as one JSON object of raw texts.
//!
//! Elements and attributes the schema does not name, and values that do not
//! convert, are kept here instead of making the record malformed. Only a
//! document that does not parse stays malformed.

use super::*;
use crate::json::push_json_string;
use crate::rescued::{RescuedData, RescuedObject};

/// The columns with nothing to rescue, by name.
pub(crate) struct Unrescued {
    /// Never unknown and never read from the record: the partition columns,
    /// the corrupt-record column and columns of a type the reader lacks.
    pub(crate) known: Vec<String>,
    /// Read in part, as the reader lacks the type of another part.
    pub(crate) unreadable: Vec<String>,
}

/// How a reader rescues data.
pub(super) struct Rescue {
    settings: RescuedData,
    /// Whether names match by case.
    exact: bool,
    unrescued: Unrescued,
    /// Where the rescued data goes, when it is read.
    slot: Option<usize>,
}

/// Where a name of the record belongs.
enum Place {
    Field(usize),
    Known,
    Unknown,
}

/// The names of one level of the schema.
struct Names<'a> {
    fields: HashMap<std::borrow::Cow<'a, str>, usize>,
    known: Vec<std::borrow::Cow<'a, str>>,
    exact: bool,
}

/// One element read as a field.
struct Item {
    value: V,
    /// What to rescue of it.
    lost: Option<String>,
    /// Whether the value itself did not convert.
    failed: bool,
}

/// Whether a field takes attributes and the value tag's text.
fn is_scalar(field: &Field) -> bool {
    !matches!(
        field.data_type(),
        DataType::Struct(_) | DataType::Map(..) | DataType::List(_) | DataType::LargeList(_)
    )
}

fn key(name: &str, exact: bool) -> std::borrow::Cow<'_, str> {
    if exact {
        std::borrow::Cow::Borrowed(name)
    } else {
        lower(name)
    }
}

impl<'a> Names<'a> {
    fn new(fields: &'a Fields, exact: bool, slot: Option<usize>, known: &'a [String]) -> Self {
        let mut by_name = HashMap::with_capacity(fields.len());
        for (i, f) in fields.iter().enumerate() {
            if Some(i) != slot {
                // The first field of a name takes its values.
                by_name.entry(key(f.name(), exact)).or_insert(i);
            }
        }
        Self {
            fields: by_name,
            known: known.iter().map(|k| key(k, exact)).collect(),
            exact,
        }
    }

    fn place(&self, name: &str) -> Place {
        let name = key(name, self.exact);
        if self.known.contains(&name) {
            return Place::Known;
        }
        self.fields
            .get(&name)
            .map_or(Place::Unknown, |i| Place::Field(*i))
    }
}

/// `texts` as a JSON array, or `None` when all of them are null.
fn array(texts: Vec<Option<String>>) -> Option<String> {
    if texts.iter().all(Option::is_none) {
        return None;
    }
    let texts: Vec<String> = texts
        .into_iter()
        .map(|t| t.unwrap_or_else(|| "null".to_owned()))
        .collect();
    Some(format!("[{}]", texts.join(",")))
}

impl Rescue {
    pub(super) fn new(
        settings: RescuedData,
        exact: bool,
        unrescued: Unrescued,
        fields: &Fields,
    ) -> Self {
        let slot = fields.iter().position(|f| f.name() == settings.column());
        Self {
            settings,
            exact,
            unrescued,
            slot,
        }
    }

    /// The row of a parsed document, with its rescued data.
    pub(super) fn record(
        &self,
        reading: &Reading<'_>,
        doc: &str,
        fields: &Fields,
        root: &Elem,
    ) -> Result<V, KrishivError> {
        let names = Names::new(fields, self.exact, self.slot, &self.unrescued.known);
        let (mut values, mut lost) = self.row(reading, doc, fields, &names, root)?;
        for name in &self.unrescued.unreadable {
            lost.remove(name);
        }
        if let Some(slot) = self.slot.and_then(|i| values.get_mut(i)) {
            *slot = lost
                .finish_record(self.settings.path())
                .map_or(V::Null, |text| V::Leaf(Val::Text(text)));
        }
        Ok(V::Struct(values))
    }

    fn row(
        &self,
        reading: &Reading<'_>,
        doc: &str,
        fields: &Fields,
        names: &Names<'_>,
        e: &Elem,
    ) -> Result<(Vec<V>, RescuedObject), KrishivError> {
        let o = reading.o;
        let mut values = vec![V::Null; fields.len()];
        // Per field, so that the last of a repeated element decides.
        let mut lost: Vec<Option<String>> = vec![None; fields.len()];
        let mut object = RescuedObject::default();

        let tag_text = (!e.text.trim().is_empty()).then_some((o.value_tag.clone(), &e.text));
        let texts = (reading.attributes(e).iter())
            .map(|(k, v)| (attribute(o, k), v))
            .chain(tag_text);
        for (name, raw) in texts {
            match names.place(&name) {
                Place::Known => {}
                Place::Field(i) if fields.get(i).is_some_and(|f| is_scalar(f)) => {
                    let mut bad = false;
                    let value = match fields.get(i) {
                        Some(f) => reading.leaf(f, raw, &mut bad)?,
                        None => V::Null,
                    };
                    set(&mut values, i, if bad { V::Null } else { value });
                    set(&mut lost, i, if bad { text(o, raw) } else { None });
                }
                Place::Field(_) | Place::Unknown => {
                    if let Some(text) = text(o, raw) {
                        object.add(&name, text);
                    }
                }
            }
        }

        let mut lists: Vec<Vec<&Elem>> = vec![Vec::new(); fields.len()];
        let mut unknown: Vec<(&str, Vec<&Elem>)> = Vec::new();
        let mut unknown_at: HashMap<&str, usize> = HashMap::new();
        for c in &e.children {
            let name = bare(o, &c.name);
            match names.place(name) {
                Place::Known => {}
                Place::Field(i) => match fields.get(i).map(|f| (f, f.data_type())) {
                    Some((_, DataType::List(_) | DataType::LargeList(_))) => {
                        if let Some(list) = lists.get_mut(i) {
                            list.push(c);
                        }
                    }
                    Some((f, _)) => {
                        let item = self.item(reading, doc, f, c)?;
                        set(&mut values, i, item.value);
                        set(&mut lost, i, item.lost);
                    }
                    None => {}
                },
                Place::Unknown => {
                    let at = *unknown_at.entry(name).or_insert_with(|| {
                        unknown.push((name, Vec::new()));
                        unknown.len() - 1
                    });
                    if let Some((_, list)) = unknown.get_mut(at) {
                        list.push(c);
                    }
                }
            }
        }

        for (i, elements) in lists.iter().enumerate() {
            let Some(DataType::List(f) | DataType::LargeList(f)) =
                fields.get(i).map(|f| f.data_type())
            else {
                continue;
            };
            if elements.is_empty() {
                continue;
            }
            let mut items = Vec::with_capacity(elements.len());
            let (mut failed, mut any) = (false, false);
            for c in elements {
                let item = self.item(reading, doc, f, c)?;
                failed |= item.failed;
                any |= item.failed || item.lost.is_some();
                items.push(item.value);
            }
            // An array has no place for a part of an item: it is rescued whole.
            if any {
                set(
                    &mut lost,
                    i,
                    array(elements.iter().map(|c| whole(o, c)).collect()),
                );
            }
            set(
                &mut values,
                i,
                if failed { V::Null } else { V::List(items) },
            );
        }

        for (field, text) in fields.iter().zip(lost) {
            if let Some(text) = text {
                object.add(field.name(), text);
            }
        }
        for (name, elements) in unknown {
            if let Some(text) = group(o, &elements) {
                object.add(name, text);
            }
        }
        Ok((values, object))
    }

    /// An element as a value of `field`, which is not a list.
    fn item(
        &self,
        reading: &Reading<'_>,
        doc: &str,
        field: &Field,
        e: &Elem,
    ) -> Result<Item, KrishivError> {
        if let DataType::Struct(fields) = field.data_type() {
            let names = Names::new(fields, self.exact, None, &[]);
            let (values, lost) = self.row(reading, doc, fields, &names, e)?;
            return Ok(Item {
                value: V::Struct(values),
                lost: lost.finish(),
                failed: false,
            });
        }
        let mut failed = false;
        let value = reading.value(doc, field, e, &mut failed)?;
        if failed {
            return Ok(Item {
                value: V::Null,
                lost: whole(reading.o, e),
                failed,
            });
        }
        // A scalar has no place for the attributes of its element; a map has.
        let mut attributes = RescuedObject::default();
        if is_scalar(field) {
            for (k, v) in reading.attributes(e) {
                if let Some(text) = text(reading.o, v) {
                    attributes.add(&attribute(reading.o, k), text);
                }
            }
        }
        Ok(Item {
            value,
            lost: attributes.finish(),
            failed,
        })
    }
}

fn set<T>(slots: &mut [T], i: usize, value: T) {
    if let Some(slot) = slots.get_mut(i) {
        *slot = value;
    }
}

/// An element's or attribute's name as the reader matches it.
fn bare<'n>(o: &Opts, name: &'n str) -> &'n str {
    if o.ignore_namespace {
        local_name(name)
    } else {
        name
    }
}

/// The column name of an attribute.
fn attribute(o: &Opts, name: &str) -> String {
    format!("{}{}", o.attribute_prefix, bare(o, name))
}

/// A text as a JSON string, or `None` when the reader takes it as null.
fn text(o: &Opts, raw: &str) -> Option<String> {
    let raw = if o.ignore_surrounding_spaces {
        raw.trim()
    } else {
        raw
    };
    if raw.is_empty() || o.null_value.as_deref() == Some(raw) {
        return None;
    }
    let mut out = String::with_capacity(raw.len() + 2);
    push_json_string(raw, &mut out);
    Some(out)
}

/// The elements of one name: a repeated one is an array.
fn group(o: &Opts, elements: &[&Elem]) -> Option<String> {
    match elements {
        [one] => whole(o, one),
        many => array(many.iter().map(|e| whole(o, e)).collect()),
    }
}

/// An element with everything in it: its text, or an object of its
/// attributes, text and children.
fn whole(o: &Opts, e: &Elem) -> Option<String> {
    let attrs: &[_] = if o.exclude_attribute { &[] } else { &e.attrs };
    if attrs.is_empty() && e.children.is_empty() {
        return text(o, &e.text);
    }
    let null = || "null".to_owned();
    let mut object = RescuedObject::default();
    for (k, v) in attrs {
        object.add(&attribute(o, k), text(o, v).unwrap_or_else(null));
    }
    if !e.text.trim().is_empty() {
        object.add(&o.value_tag, text(o, &e.text).unwrap_or_else(null));
    }
    let mut groups: Vec<(&str, Vec<&Elem>)> = Vec::new();
    let mut at: HashMap<&str, usize> = HashMap::new();
    for c in &e.children {
        let name = bare(o, &c.name);
        let i = *at.entry(name).or_insert_with(|| {
            groups.push((name, Vec::new()));
            groups.len() - 1
        });
        if let Some((_, group)) = groups.get_mut(i) {
            group.push(c);
        }
    }
    for (name, elements) in groups {
        object.add(name, group(o, &elements).unwrap_or_else(null));
    }
    object.finish()
}
