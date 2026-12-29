// SPDX-License-Identifier: Apache-2.0
//! The pipeline specification file, `spark-pipeline.yml`: finding it, reading it and listing the
//! definition files its `libraries` name (Spark's `pyspark/pipelines/cli.py`, v4.2.1).
//!
//! Every surface that starts from a file reads it here. This module registers the SQL files; a Python
//! file has to be imported by Python, so [`PipelineSpec::files`] hands it to the caller.
//!
//! The error classes and texts are PySpark's client-side ones, which are in no Spark error file of the
//! engine; [`SpecError`] carries them.

use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::rc::Rc;

use krishiv_common::error::KrishivError;
use krishiv_sql::ParserOptions;
use saphyr_parser::{Event, Parser, ScalarStyle, Tag};

use super::{NameScope, PipelineGraphBuilder, register_sql};

/// The names a specification file can have, as Spark's `PIPELINE_SPEC_FILE_NAMES`.
pub const SPEC_FILE_NAMES: [&str; 2] = ["spark-pipeline.yaml", "spark-pipeline.yml"];

/// The deepest nesting read. A valid specification needs four levels.
const MAX_DEPTH: usize = 64;

const FIELDS: [&str; 7] = [
    "name",
    "storage",
    "catalog",
    "database",
    "schema",
    "configuration",
    "libraries",
];

/// Why a specification, or a file it names, cannot be used.
#[derive(Debug)]
pub enum SpecError {
    /// A refusal of PySpark's pipeline client.
    Refused {
        /// PySpark's error class.
        class: &'static str,
        /// The class's message parameters.
        parameters: BTreeMap<&'static str, String>,
        /// The class's text with the parameters filled in.
        message: String,
    },
    /// The file is no YAML, or its shape is not a specification's.
    Malformed {
        /// The file.
        path: PathBuf,
        /// What is wrong with it.
        reason: String,
    },
    /// A file or folder cannot be read.
    Io {
        /// The file or folder.
        path: PathBuf,
        /// Why not.
        source: std::io::Error,
    },
    /// A definition file holds something a pipeline does not take.
    Definition(KrishivError),
}

impl fmt::Display for SpecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Refused { class, message, .. } => write!(f, "[{class}] {message}"),
            Self::Malformed { path, reason } => {
                write!(
                    f,
                    "The pipeline spec file `{}` cannot be read: {reason}",
                    path.display()
                )
            }
            Self::Io { path, source } => write!(f, "Cannot read `{}`: {source}", path.display()),
            Self::Definition(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for SpecError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io { source, .. } => Some(source),
            Self::Definition(error) => Some(error),
            Self::Refused { .. } | Self::Malformed { .. } => None,
        }
    }
}

impl From<KrishivError> for SpecError {
    fn from(error: KrishivError) -> Self {
        Self::Definition(error)
    }
}

/// `class` with `text`, whose `<name>` places are filled from `parameters`.
fn refused(
    class: &'static str,
    text: &str,
    parameters: impl IntoIterator<Item = (&'static str, String)>,
) -> SpecError {
    let parameters: BTreeMap<_, _> = parameters.into_iter().collect();
    let mut message = String::new();
    let mut rest = text;
    while let Some((before, (name, after))) = rest
        .split_once('<')
        .and_then(|(before, tail)| Some((before, tail.split_once('>')?)))
    {
        message.push_str(before);
        message.push_str(parameters.get(name).map_or("", String::as_str));
        rest = after;
    }
    message.push_str(rest);
    SpecError::Refused {
        class,
        parameters,
        message,
    }
}

fn io(path: &Path) -> impl FnOnce(std::io::Error) -> SpecError {
    let path = path.to_owned();
    |source| SpecError::Io { path, source }
}

/// The language of a definition file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DefinitionLanguage {
    /// `.sql`
    Sql,
    /// `.py`
    Python,
}

/// A file the specification's `libraries` name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DefinitionFile {
    /// Where it is.
    pub path: PathBuf,
    /// Its path under the specification's folder, as error messages name it.
    pub name: String,
    /// What it is written in.
    pub language: DefinitionLanguage,
}

/// A pipeline specification.
///
/// `Debug` shows the names of the configuration, not its values.
#[derive(Clone, PartialEq, Eq)]
pub struct PipelineSpec {
    /// The pipeline's name.
    pub name: String,
    /// Where the pipeline keeps its data and checkpoints.
    pub storage: String,
    /// The catalog unqualified names default to; the session's current one without it.
    pub catalog: Option<String>,
    /// The schema unqualified names default to; the session's current one without it.
    pub database: Option<String>,
    /// The configuration the pipeline's queries run with.
    pub configuration: BTreeMap<String, String>,
    /// The files and folders (ending in `/**`) that hold the definitions, under [`root`](Self::root).
    pub libraries: Vec<String>,
    /// The folder of the specification file.
    pub root: PathBuf,
}

impl fmt::Debug for PipelineSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PipelineSpec")
            .field("name", &self.name)
            .field("catalog", &self.catalog)
            .field("database", &self.database)
            .field("configuration", &self.configuration.keys())
            .field("libraries", &self.libraries)
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

impl PipelineSpec {
    /// The specification file of `folder`, or of the nearest folder above it that has one.
    ///
    /// # Errors
    /// `PIPELINE_SPEC_FILE_NOT_FOUND`, and `MULTIPLE_PIPELINE_SPEC_FILES_FOUND` for a folder with both
    /// spellings of the name.
    pub fn find(folder: &Path) -> Result<PathBuf, SpecError> {
        let folder = std::path::absolute(folder).map_err(io(folder))?;
        let mut last = folder.as_path();
        for folder in folder.ancestors() {
            last = folder;
            let mut found = SPEC_FILE_NAMES
                .iter()
                .map(|name| folder.join(name))
                .filter(|path| path.is_file());
            match (found.next(), found.next()) {
                (Some(path), None) => return Ok(path),
                (Some(_), Some(_)) => {
                    return Err(refused(
                        "MULTIPLE_PIPELINE_SPEC_FILES_FOUND",
                        "Multiple pipeline spec files found in the directory `<dir_path>`. Please remove one or choose a particular one with the --spec argument.",
                        [("dir_path", folder.display().to_string())],
                    ));
                }
                (None, _) => {}
            }
        }
        Err(refused(
            "PIPELINE_SPEC_FILE_NOT_FOUND",
            "No spark-pipeline.yaml or spark-pipeline.yml file provided in arguments or found in directory `<dir_path>` or readable ancestor directories.",
            [("dir_path", last.display().to_string())],
        ))
    }

    /// Reads the specification file `path`.
    ///
    /// # Errors
    /// `PIPELINE_SPEC_FILE_DOES_NOT_EXIST`, a `PIPELINE_SPEC_*` class for a field that is unknown,
    /// missing or of the wrong type, [`SpecError::Malformed`] for a file that is no YAML mapping.
    pub fn load(path: &Path) -> Result<Self, SpecError> {
        let path = std::path::absolute(path).map_err(io(path))?;
        if !path.is_file() {
            return Err(refused(
                "PIPELINE_SPEC_FILE_DOES_NOT_EXIST",
                "The pipeline spec file `<spec_path>` does not exist.",
                [("spec_path", path.display().to_string())],
            ));
        }
        let text = std::fs::read_to_string(&path).map_err(io(&path))?;
        let root = path.parent().unwrap_or(&path).to_owned();
        read(&path, root, &text)
    }

    /// An empty graph with this specification's names and configuration; `current` fills in the
    /// catalog and the schema it does not name.
    pub fn graph(&self, current: NameScope) -> PipelineGraphBuilder {
        let scope = NameScope {
            catalog: self.catalog.clone().unwrap_or(current.catalog),
            database: self.database.clone().unwrap_or(current.database),
        };
        PipelineGraphBuilder::new(scope, self.configuration.clone())
    }

    /// The definition files, in the order of `libraries` and by path within a folder. As in Spark a
    /// name that matches nothing is no error, and a file named twice is listed twice.
    ///
    /// # Errors
    /// `PIPELINE_UNSUPPORTED_DEFINITIONS_FILE_EXTENSION` for a file that is neither `.py` nor `.sql`;
    /// [`SpecError::Io`] for a folder that cannot be read.
    pub fn files(&self) -> Result<Vec<DefinitionFile>, SpecError> {
        let mut files = Vec::new();
        for library in &self.libraries {
            let mut paths = Vec::new();
            if let Some(folder) = library.strip_suffix("/**") {
                walk(&self.root.join(folder), &mut paths)?;
                paths.sort();
            } else {
                paths.push(self.root.join(library));
            }
            for path in paths {
                if !path.is_file() || path.components().any(|c| c.as_os_str() == "__pycache__") {
                    continue;
                }
                files.push(self.file(path)?);
            }
        }
        Ok(files)
    }

    fn file(&self, path: PathBuf) -> Result<DefinitionFile, SpecError> {
        let language = match path.extension().and_then(|e| e.to_str()) {
            Some("sql") => DefinitionLanguage::Sql,
            Some("py") => DefinitionLanguage::Python,
            _ => {
                return Err(refused(
                    "PIPELINE_UNSUPPORTED_DEFINITIONS_FILE_EXTENSION",
                    "Pipeline definitions file `<file_path>` has an unsupported extension. Supported extensions are `.py` and `.sql`.",
                    [("file_path", path.display().to_string())],
                ));
            }
        };
        let name = path.strip_prefix(&self.root).unwrap_or(&path);
        Ok(DefinitionFile {
            name: name.display().to_string(),
            language,
            path,
        })
    }
}

impl DefinitionFile {
    /// Registers the definitions of a SQL file into `graph`.
    ///
    /// # Errors
    /// [`SpecError::Io`] for a file that cannot be read, and the errors of [`register_sql`].
    pub fn register(
        &self,
        graph: &mut PipelineGraphBuilder,
        parser: &ParserOptions,
    ) -> Result<(), SpecError> {
        let text = std::fs::read_to_string(&self.path).map_err(io(&self.path))?;
        Ok(register_sql(graph, &self.name, &text, parser)?)
    }
}

/// Every file under `folder`. A link to a folder is not followed, as in Python's `Path.glob`, so a
/// loop of links ends.
fn walk(folder: &Path, files: &mut Vec<PathBuf>) -> Result<(), SpecError> {
    let mut folders = vec![folder.to_owned()];
    while let Some(folder) = folders.pop() {
        if !folder.is_dir() {
            continue;
        }
        for entry in std::fs::read_dir(&folder).map_err(io(&folder))? {
            let entry = entry.map_err(io(&folder))?;
            let path = entry.path();
            if entry.file_type().map_err(io(&path))?.is_dir() {
                folders.push(path);
            } else {
                files.push(path);
            }
        }
    }
    Ok(())
}

/// A YAML value. An alias shares its anchor's value.
enum Node {
    /// The text and what PyYAML's `safe_load` makes of it.
    Scalar(String, &'static str),
    Seq(Vec<Rc<Node>>),
    Map(Vec<(Rc<Node>, Rc<Node>)>),
}

impl Node {
    /// Python's name for the type, as PySpark's messages give it.
    fn type_name(&self) -> &'static str {
        match self {
            Self::Scalar(_, name) => name,
            Self::Seq(_) => "list",
            Self::Map(_) => "dict",
        }
    }

    fn is_null(&self) -> bool {
        self.type_name() == "NoneType"
    }

    /// The value of `key`; the last one wins, as in Python.
    fn get(&self, key: &str) -> Option<&Node> {
        let Self::Map(entries) = self else {
            return None;
        };
        let hit = |k: &Node| matches!(k, Self::Scalar(text, "str") if text == key);
        entries
            .iter()
            .rev()
            .find(|(k, _)| hit(k))
            .map(|(_, v)| v.as_ref())
    }
}

/// The type PyYAML's `safe_load` (YAML 1.1) gives a scalar: `yes` and `off` are booleans there.
fn scalar_type(text: &str, style: ScalarStyle, tag: Option<&Tag>) -> &'static str {
    if let Some(tag) = tag.filter(|t| t.is_yaml_core_schema()) {
        return match tag.suffix.as_str() {
            "null" => "NoneType",
            "int" => "int",
            "float" => "float",
            "bool" => "bool",
            _ => "str",
        };
    }
    if style != ScalarStyle::Plain {
        return "str";
    }
    let cased = |word: &str| {
        let mut capital = word.to_owned();
        capital[..1].make_ascii_uppercase();
        text == word || text == capital || text == word.to_ascii_uppercase()
    };
    if text.is_empty() || text == "~" || cased("null") {
        "NoneType"
    } else if ["yes", "no", "true", "false", "on", "off"]
        .into_iter()
        .any(cased)
    {
        "bool"
    } else {
        number_type(text)
    }
}

fn number_type(text: &str) -> &'static str {
    let digits = text.strip_prefix(['+', '-']).unwrap_or(text);
    let all = |s: &str, ok: fn(char) -> bool| !s.is_empty() && s.chars().all(|c| ok(c) || c == '_');
    let decimal = |s: &str| s.starts_with(|c: char| c.is_ascii_digit());
    let int = match digits.get(..2) {
        Some("0x") => all(&digits[2..], |c| c.is_ascii_hexdigit()),
        Some("0b") => all(&digits[2..], |c| matches!(c, '0' | '1')),
        _ if digits.starts_with('0') => all(digits, |c| c.is_digit(8)),
        _ => decimal(digits) && all(digits, |c| c.is_ascii_digit()),
    };
    if int {
        return "int";
    }
    if matches!(digits, ".inf" | ".Inf" | ".INF") || matches!(text, ".nan" | ".NaN" | ".NAN") {
        return "float";
    }
    // PyYAML wants a point, and a sign in the exponent.
    let (mantissa, exponent) = match digits.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => (mantissa, exponent.strip_prefix(['+', '-'])),
        None => (digits, Some("0")),
    };
    let float = mantissa.split_once('.').is_some_and(|(whole, fraction)| {
        let part = |s: &str| s.is_empty() || all(s, |c| c.is_ascii_digit());
        part(whole) && part(fraction) && (decimal(whole) || (whole.is_empty() && decimal(fraction)))
    }) && exponent.is_some_and(|e| all(e, |c| c.is_ascii_digit()));
    if float { "float" } else { "str" }
}

/// An open sequence or mapping while the events are read.
struct Open {
    anchor: usize,
    map: bool,
    items: Vec<Rc<Node>>,
}

impl Open {
    fn close(self) -> Node {
        if !self.map {
            return Node::Seq(self.items);
        }
        let mut entries = Vec::with_capacity(self.items.len() / 2);
        let mut items = self.items.into_iter();
        while let (Some(key), Some(value)) = (items.next(), items.next()) {
            entries.push((key, value));
        }
        Node::Map(entries)
    }
}

/// The one document of `text`.
fn compose(text: &str) -> Result<Node, String> {
    let null = || Node::Scalar(String::new(), "NoneType");
    let mut anchors: BTreeMap<usize, Rc<Node>> = BTreeMap::new();
    let mut open: Vec<Open> = Vec::new();
    let mut root: Option<Rc<Node>> = None;
    for event in Parser::new_from_str(text) {
        let (event, _) = event.map_err(|e| {
            let at = e.marker();
            format!(
                "{} at line {}, column {}",
                e.info(),
                at.line(),
                at.col().saturating_add(1)
            )
        })?;
        let (anchor, node) = match event {
            Event::DocumentStart(_) if root.is_some() => {
                return Err("it holds more than one YAML document".to_owned());
            }
            Event::Nothing
            | Event::StreamStart
            | Event::StreamEnd
            | Event::DocumentStart(_)
            | Event::DocumentEnd => continue,
            Event::SequenceStart(anchor, _) | Event::MappingStart(anchor, _) => {
                if open.len() >= MAX_DEPTH {
                    return Err(format!("it is nested more than {MAX_DEPTH} levels deep"));
                }
                open.push(Open {
                    anchor,
                    map: matches!(event, Event::MappingStart(..)),
                    items: Vec::new(),
                });
                continue;
            }
            Event::SequenceEnd | Event::MappingEnd => {
                let Some(done) = open.pop() else { continue };
                (done.anchor, Rc::new(done.close()))
            }
            Event::Alias(id) => {
                let node = anchors
                    .get(&id)
                    .cloned()
                    .ok_or("an alias stands inside its own anchor")?;
                (0, node)
            }
            Event::Scalar(value, style, anchor, tag) => {
                let name = scalar_type(&value, style, tag.as_deref());
                (anchor, Rc::new(Node::Scalar(value.into_owned(), name)))
            }
        };
        if anchor != 0 {
            anchors.insert(anchor, Rc::clone(&node));
        }
        match open.last_mut() {
            Some(parent) => parent.items.push(node),
            None => root = Some(node),
        }
    }
    drop(anchors);
    Ok(root.and_then(Rc::into_inner).unwrap_or_else(null))
}

fn read(path: &Path, root: PathBuf, text: &str) -> Result<PipelineSpec, SpecError> {
    let malformed = |reason: String| SpecError::Malformed {
        path: path.to_owned(),
        reason,
    };
    let document = compose(text).map_err(malformed)?;
    let Node::Map(entries) = &document else {
        return Err(malformed(format!(
            "it should hold a mapping of fields, got {}",
            document.type_name()
        )));
    };
    for (key, _) in entries {
        let known =
            matches!(key.as_ref(), Node::Scalar(name, "str") if FIELDS.contains(&name.as_str()));
        if !known {
            let name = match key.as_ref() {
                Node::Scalar(name, _) => name.clone(),
                other => other.type_name().to_owned(),
            };
            return Err(refused(
                "PIPELINE_SPEC_UNEXPECTED_FIELD",
                "Pipeline spec field `<field_name>` is unexpected.",
                [("field_name", name)],
            ));
        }
    }
    let missing = |field: &str| {
        refused(
            "PIPELINE_SPEC_MISSING_REQUIRED_FIELD",
            "Pipeline spec missing required field `<field_name>`.",
            [("field_name", field.to_owned())],
        )
    };
    let optional = |field: &str| match document.get(field) {
        None => Ok(None),
        Some(node) if node.is_null() => Ok(None),
        Some(Node::Scalar(text, _)) => Ok(Some(text.clone())),
        Some(node) => Err(malformed(format!(
            "the field `{field}` should be a string, got {}",
            node.type_name()
        ))),
    };
    let required = |field: &str| optional(field)?.ok_or_else(|| missing(field));
    // Both are looked for before either is read.
    for field in ["name", "storage"] {
        document.get(field).ok_or_else(|| missing(field))?;
    }
    let database = if document.get("database").is_some() {
        "database"
    } else {
        "schema"
    };
    let mut libraries = Vec::new();
    match document.get("libraries") {
        None => {}
        Some(Node::Seq(entries)) => {
            for entry in entries {
                let include = entry.get("glob").and_then(|glob| glob.get("include"));
                let Some(Node::Scalar(pattern, _)) = include else {
                    return Err(missing("libraries.glob.include"));
                };
                libraries.push(library(pattern)?);
            }
        }
        Some(node) => {
            return Err(malformed(format!(
                "the field `libraries` should be a list, got {}",
                node.type_name()
            )));
        }
    }
    Ok(PipelineSpec {
        name: required("name")?,
        storage: required("storage")?,
        catalog: optional("catalog")?,
        database: optional(database)?,
        configuration: configuration(document.get("configuration"))?,
        libraries,
        root,
    })
}

fn configuration(field: Option<&Node>) -> Result<BTreeMap<String, String>, SpecError> {
    const FIELD: (&str, &str) = ("field_name", "configuration");
    let named = |(name, value): (&'static str, &str)| (name, value.to_owned());
    let entries = match field {
        None => return Ok(BTreeMap::new()),
        Some(Node::Map(entries)) => entries,
        Some(node) => {
            return Err(refused(
                "PIPELINE_SPEC_FIELD_NOT_DICT",
                "Pipeline spec field `<field_name>` should be a dict, got <field_type>.",
                [named(FIELD), named(("field_type", node.type_name()))],
            ));
        }
    };
    let mut configuration = BTreeMap::new();
    for (key, value) in entries {
        let Node::Scalar(key, "str") = key.as_ref() else {
            return Err(refused(
                "PIPELINE_SPEC_DICT_KEY_NOT_STRING",
                "For pipeline spec field `<field_name>`, key should be a string, got <key_type>.",
                [named(FIELD), named(("key_type", key.type_name()))],
            ));
        };
        let Node::Scalar(value, "str") = value.as_ref() else {
            return Err(refused(
                "PIPELINE_SPEC_DICT_VALUE_NOT_STRING",
                "For pipeline spec field `<field_name>`, value for key `<key_name>` should be a string, got <value_type>.",
                [
                    named(FIELD),
                    named(("key_name", key)),
                    named(("value_type", value.type_name())),
                ],
            ));
        };
        configuration.insert(key.clone(), value.clone());
    }
    Ok(configuration)
}

/// Checks one `include`: a file, or a folder ending in `/**`, under the specification's folder.
fn library(pattern: &str) -> Result<String, SpecError> {
    let path = pattern.strip_suffix("/**").unwrap_or(pattern);
    if path.is_empty() || path.contains(['*', '?', '[']) || Path::new(path).is_absolute() {
        return Err(refused(
            "PIPELINE_SPEC_INVALID_GLOB_PATTERN",
            "Invalid glob pattern `<glob_pattern>` in libraries. Only file paths, or folder paths ending with /** are allowed.",
            [("glob_pattern", pattern.to_owned())],
        ));
    }
    Ok(pattern.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(text: &str) -> Result<PipelineSpec, SpecError> {
        read(
            Path::new("/p/spark-pipeline.yml"),
            PathBuf::from("/p"),
            text,
        )
    }

    fn message(text: &str) -> String {
        spec(text).unwrap_err().to_string()
    }

    #[test]
    fn a_full_specification_is_read() {
        let spec = spec(
            "name: sales\nstorage: file:///data/sales\ncatalog: main\nschema: silver\n\
             configuration:\n  spark.sql.shuffle.partitions: \"8\"\n\
             libraries:\n  - glob:\n      include: a.sql\n  - glob: {include: transformations/**}\n",
        )
        .unwrap();
        assert_eq!(spec.name, "sales");
        assert_eq!(spec.storage, "file:///data/sales");
        assert_eq!(spec.catalog.as_deref(), Some("main"));
        assert_eq!(spec.database.as_deref(), Some("silver"));
        assert_eq!(spec.configuration["spark.sql.shuffle.partitions"], "8");
        assert_eq!(spec.libraries, ["a.sql", "transformations/**"]);
    }

    #[test]
    fn database_wins_over_schema() {
        let spec = spec("{name: a, storage: b, schema: s, database: d}").unwrap();
        assert_eq!(spec.database.as_deref(), Some("d"));
    }

    #[test]
    fn a_wrong_field_is_named_with_pysparks_class() {
        for (text, want) in [
            (
                "{name: a, storage: b, owner: c}",
                "[PIPELINE_SPEC_UNEXPECTED_FIELD] Pipeline spec field `owner` is unexpected.",
            ),
            (
                "name: a",
                "[PIPELINE_SPEC_MISSING_REQUIRED_FIELD] Pipeline spec missing required field `storage`.",
            ),
            (
                "{name: a, storage: b, configuration: [x]}",
                "[PIPELINE_SPEC_FIELD_NOT_DICT] Pipeline spec field `configuration` should be a dict, got list.",
            ),
            (
                "{name: a, storage: b, configuration: {1: x}}",
                "[PIPELINE_SPEC_DICT_KEY_NOT_STRING] For pipeline spec field `configuration`, key should be a string, got int.",
            ),
            (
                "{name: a, storage: b, configuration: {k: on}}",
                "[PIPELINE_SPEC_DICT_VALUE_NOT_STRING] For pipeline spec field `configuration`, value for key `k` should be a string, got bool.",
            ),
            (
                "{name: a, storage: b, libraries: [{glob: {include: t/**/*.py}}]}",
                "[PIPELINE_SPEC_INVALID_GLOB_PATTERN] Invalid glob pattern `t/**/*.py` in libraries. Only file paths, or folder paths ending with /** are allowed.",
            ),
        ] {
            assert_eq!(message(text), want);
        }
    }

    #[test]
    fn a_file_that_is_no_mapping_is_malformed() {
        for text in [
            "",
            "- a",
            "name: [",
            "a: &x [*x]",
            "{name: a}\n---\n{name: b}",
        ] {
            assert!(
                matches!(spec(text), Err(SpecError::Malformed { .. })),
                "{text}"
            );
        }
        let deep = format!("name: {}", "[".repeat(100_000));
        assert!(matches!(spec(&deep), Err(SpecError::Malformed { .. })));
    }

    #[test]
    fn scalars_have_the_types_of_pyyaml() {
        for (text, want) in [
            ("", "NoneType"),
            ("~", "NoneType"),
            ("NULL", "NoneType"),
            ("nULL", "str"),
            ("Yes", "bool"),
            ("off", "bool"),
            ("oFF", "str"),
            ("10", "int"),
            ("-1_000", "int"),
            ("0x1F", "int"),
            ("08", "str"),
            ("1.5", "float"),
            (".5", "float"),
            ("1.", "float"),
            (".", "str"),
            ("1e3", "str"),
            ("1.0e+3", "float"),
            ("1.0e3", "str"),
            (".inf", "float"),
            ("64m", "str"),
            ("é", "str"),
        ] {
            assert_eq!(
                scalar_type(text, ScalarStyle::Plain, None),
                want,
                "{text:?}"
            );
        }
        assert_eq!(scalar_type("10", ScalarStyle::DoubleQuoted, None), "str");
    }

    #[test]
    fn an_anchor_can_be_used_again() {
        let spec = spec("{name: &n sales, storage: b, catalog: *n}").unwrap();
        assert_eq!(spec.catalog.as_deref(), Some("sales"));
    }

    #[test]
    fn the_file_is_found_in_the_nearest_folder_above() {
        let dir = tempfile::tempdir().unwrap();
        let below = dir.path().join("a/b");
        std::fs::create_dir_all(&below).unwrap();
        std::fs::write(dir.path().join("spark-pipeline.yml"), "").unwrap();
        let found = PipelineSpec::find(&below).unwrap();
        assert_eq!(found, dir.path().join("spark-pipeline.yml"));
        std::fs::write(dir.path().join("spark-pipeline.yaml"), "").unwrap();
        let error = PipelineSpec::find(&below).unwrap_err().to_string();
        assert!(
            error.starts_with("[MULTIPLE_PIPELINE_SPEC_FILES_FOUND]"),
            "{error}"
        );
        let error = PipelineSpec::load(&below.join("x.yml")).unwrap_err();
        assert!(
            error
                .to_string()
                .starts_with("[PIPELINE_SPEC_FILE_DOES_NOT_EXIST]")
        );
    }

    #[test]
    fn files_are_listed_in_order_and_registered() {
        let dir = tempfile::tempdir().unwrap();
        let write = |name: &str, text: &str| {
            let path = dir.path().join(name);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, text).unwrap();
        };
        write("t/b.sql", "CREATE MATERIALIZED VIEW b AS SELECT 1");
        write("t/a/c.py", "");
        write("t/__pycache__/c.pyc", "");
        write("z.sql", "CREATE MATERIALIZED VIEW z AS SELECT 1");
        write(
            "spark-pipeline.yml",
            "name: p\nstorage: file:///s\nlibraries:\n- glob: {include: z.sql}\n\
             - glob: {include: t/**}\n- glob: {include: none.sql}\n",
        );
        let spec = PipelineSpec::load(&dir.path().join("spark-pipeline.yml")).unwrap();
        let files = spec.files().unwrap();
        let names: Vec<&str> = files.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(names, ["z.sql", "t/a/c.py", "t/b.sql"]);

        let mut graph = spec.graph(NameScope {
            catalog: "spark_catalog".to_owned(),
            database: "default".to_owned(),
        });
        for file in files
            .iter()
            .filter(|f| f.language == DefinitionLanguage::Sql)
        {
            file.register(&mut graph, &ParserOptions::default())
                .unwrap();
        }
        assert_eq!(graph.finish().unwrap().tables.len(), 2);

        write("t/notes.txt", "");
        let error = spec.files().unwrap_err().to_string();
        assert!(
            error.starts_with("[PIPELINE_UNSUPPORTED_DEFINITIONS_FILE_EXTENSION]"),
            "{error}"
        );
    }
}
