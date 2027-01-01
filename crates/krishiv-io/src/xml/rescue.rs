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

/// What a reader checks for rescued data, and the columns with nothing to
/// rescue, by name.
pub(crate) struct Unrescued {
    /// The columns the reader gives, each with all of its members, then the
    /// ones that are only checked.
    pub(crate) checked: Fields,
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
    /// Per column the reader gives, what it keeps of the checked value.
    cuts: Vec<Cut>,
}

/// What is kept of a checked value. No array is built of the rest, so its
/// type, its nullability and its values cannot fail the read.
enum Cut {
    All,
    /// The members at these positions, in this order.
    Members(Vec<(usize, Cut)>),
    Items(Box<Cut>),
}

impl Cut {
    fn new(checked: &DataType, read: &DataType) -> Self {
        if checked == read {
            return Self::All;
        }
        match (checked, read) {
            (DataType::Struct(from), DataType::Struct(to)) => Self::Members(
                (to.iter())
                    .filter_map(|f| {
                        let (i, whole) = from.find(f.name())?;
                        Some((i, Self::new(whole.data_type(), f.data_type())))
                    })
                    .collect(),
            ),
            (
                DataType::List(from) | DataType::LargeList(from),
                DataType::List(to) | DataType::LargeList(to),
            ) => Self::Items(Box::new(Self::new(from.data_type(), to.data_type()))),
            _ => Self::All,
        }
    }

    fn apply(&self, value: V) -> V {
        match (self, value) {
            (Self::Members(members), V::Struct(mut values)) => V::Struct(
                (members.iter())
                    .map(|(i, cut)| {
                        (values.get_mut(*i))
                            .map_or(V::Null, |v| cut.apply(std::mem::replace(v, V::Null)))
                    })
                    .collect(),
            ),
            (Self::Items(cut), V::List(items)) => {
                V::List(items.into_iter().map(|v| cut.apply(v)).collect())
            }
            (_, value) => value,
        }
    }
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

/// The rescued texts of one element, by name. An attribute, the element's own
/// text and a child can have one name: then all of them stay, as an array.
#[derive(Default)]
struct Members(Vec<(String, Vec<Option<String>>)>);

impl Members {
    fn add(&mut self, name: &str, texts: impl IntoIterator<Item = Option<String>>) {
        match self.0.iter_mut().find(|(n, _)| n == name) {
            Some((_, all)) => all.extend(texts),
            None => self.0.push((name.to_owned(), texts.into_iter().collect())),
        }
    }

    /// The object of the members; `null` stands for one that has only null
    /// texts, which is left out without it.
    fn object(self, null: Option<&str>) -> RescuedObject {
        let mut object = RescuedObject::default();
        for (name, mut texts) in self.0 {
            let text = if texts.len() == 1 {
                texts.pop().flatten()
            } else {
                array(texts)
            };
            if let Some(text) = text.or_else(|| null.map(str::to_owned)) {
                object.add(&name, text);
            }
        }
        object
    }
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
        let cuts = (fields.iter().zip(&unrescued.checked))
            .map(|(read, checked)| Cut::new(checked.data_type(), read.data_type()))
            .collect();
        Self {
            settings,
            exact,
            unrescued,
            slot,
            cuts,
        }
    }

    /// The row of a parsed document, with its rescued data.
    pub(super) fn record(
        &self,
        reading: &Reading<'_>,
        doc: &str,
        root: &Elem,
    ) -> Result<V, KrishivError> {
        let fields = &self.unrescued.checked;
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
        let kept = (self.cuts.iter().zip(values)).map(|(cut, v)| cut.apply(v));
        Ok(V::Struct(kept.collect()))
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
        let mut members = Members::default();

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
                        members.add(&name, [Some(text)]);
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
                    array(
                        (elements.iter())
                            .map(|c| self.whole(o, c, Some(f.data_type())))
                            .collect(),
                    ),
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
                members.add(field.name(), [Some(text)]);
            }
        }
        for (name, elements) in unknown {
            let texts = self.texts(o, &elements, None);
            if texts.iter().any(Option::is_some) {
                members.add(name, texts);
            }
        }
        Ok((values, members.object(None)))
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
                lost: self.whole(reading.o, e, Some(field.data_type())),
                failed,
            });
        }
        // A scalar has no place for the attributes of its element; a map has.
        let mut attributes = Members::default();
        if is_scalar(field) {
            for (k, v) in reading.attributes(e) {
                if let Some(text) = text(reading.o, v) {
                    attributes.add(&attribute(reading.o, k), [Some(text)]);
                }
            }
        }
        Ok(Item {
            value,
            lost: attributes.object(None).finish(),
            failed,
        })
    }

    /// The texts of the elements of one name. `dt` is the type they are read
    /// as, if any.
    fn texts(&self, o: &Opts, elements: &[&Elem], dt: Option<&DataType>) -> Vec<Option<String>> {
        let dt = match dt {
            Some(DataType::List(f) | DataType::LargeList(f)) => Some(f.data_type()),
            other => other,
        };
        elements.iter().map(|e| self.whole(o, e, dt)).collect()
    }

    /// An element with everything the reader looks at in it: its text, or an
    /// object of its attributes, text and children. `excludeAttribute` drops
    /// the attributes, but not those of an element read as a map (`dt`), which
    /// are entries of it.
    fn whole(&self, o: &Opts, e: &Elem, dt: Option<&DataType>) -> Option<String> {
        let attrs: &[_] = if o.exclude_attribute && !matches!(dt, Some(DataType::Map(..))) {
            &[]
        } else {
            &e.attrs
        };
        if attrs.is_empty() && e.children.is_empty() {
            return text(o, &e.text);
        }
        let mut found = Members::default();
        for (k, v) in attrs {
            found.add(&attribute(o, k), [text(o, v)]);
        }
        if !e.text.trim().is_empty() {
            found.add(&o.value_tag, [text(o, &e.text)]);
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
        // The types of the members tell which of them are maps.
        let members = match dt {
            Some(DataType::Struct(fields)) if o.exclude_attribute => {
                Some((fields, Names::new(fields, self.exact, None, &[])))
            }
            _ => None,
        };
        for (name, elements) in groups {
            let dt = members.as_ref().and_then(|(fields, names)| {
                let Place::Field(i) = names.place(name) else {
                    return None;
                };
                fields.get(i).map(|f| f.data_type())
            });
            found.add(name, self.texts(o, &elements, dt));
        }
        found.object(Some("null")).finish()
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
