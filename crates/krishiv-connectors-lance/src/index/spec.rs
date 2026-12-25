// SPDX-License-Identifier: Apache-2.0
//! What a `CREATE INDEX` asks for: the method, the column and the options, checked before
//! anything is read or written.
//!
//! `btree`, `fts` and `zonemap` are lance-spark's methods. It has none for vectors, so the vector
//! methods are ours: Lance's own names of its index types in lower case. An option that a method
//! does not have is refused (lance-spark ignores it).

use std::collections::BTreeMap;

use arrow_schema_59::DataType;
use krishiv_common::error::KrishivError;
use krishiv_common::names::quote_parts;
use lance_core::datatypes::{Field, Schema};

use crate::alter::{field_at, refused, resolve};
use crate::optimize::flag;
use crate::table::{invalid, positive};

/// A `CREATE INDEX` statement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexRequest {
    /// The table, as an error names it.
    pub table: String,
    /// The index's name. An index of that name is replaced.
    pub name: String,
    /// The word after `USING`.
    pub method: String,
    /// The path of each column.
    pub columns: Vec<Vec<String>>,
    /// The options of `WITH`.
    pub options: BTreeMap<String, String>,
    /// `spark.sql.caseSensitive`.
    pub case_sensitive: bool,
}

/// A checked `CREATE INDEX`: what to build.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum IndexSpec {
    /// `btree`: the values in order, in pages.
    BTree {
        /// `zone_size`: rows of a page.
        zone_size: u64,
    },
    /// `zonemap`: the least and greatest value of each zone.
    ZoneMap {
        /// `rows_per_zone`: rows of a zone.
        rows_per_zone: u64,
    },
    /// `fts`: the words of a text column.
    FullText(FullTextSpec),
    /// `ivf_*`: a vector column's nearest neighbours.
    Vector(VectorSpec),
}

/// The options of an `fts` index. The defaults are Lance's.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct FullTextSpec {
    /// `base_tokenizer`: how text is cut into words.
    pub tokenizer: Tokenizer,
    /// `language`: of the stems and the stop words, by Lance's name.
    pub language: &'static str,
    /// `with_position`: keep where a word is, which a phrase search needs.
    pub with_position: bool,
    /// `max_token_length`: longer words are left out.
    pub max_token_length: u32,
    /// `lower_case`.
    pub lower_case: bool,
    /// `stem`: index the stem of a word.
    pub stem: bool,
    /// `remove_stop_words`.
    pub remove_stop_words: bool,
    /// `ascii_folding`: write accented letters without the accent.
    pub ascii_folding: bool,
    /// `block_size`: documents of a posting block, 128 or 256.
    pub block_size: u32,
}

/// How an `fts` index cuts text into words.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Tokenizer {
    /// `simple`: at white space and punctuation.
    Simple,
    /// `whitespace`: at white space.
    Whitespace,
    /// `raw`: the whole text is one word.
    Raw,
    /// `ngram`: every run of letters of some lengths.
    Ngram {
        /// `min_ngram_length`.
        min: u32,
        /// `max_ngram_length`.
        max: u32,
        /// `prefix_only`: only the runs a word starts with.
        prefix_only: bool,
    },
}

/// The options of a vector index. The defaults are Lance's.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct VectorSpec {
    /// Numbers in a vector.
    pub dimension: u32,
    /// `distance_type`.
    pub distance: Distance,
    /// `num_partitions`; `None` lets the number of rows decide.
    pub num_partitions: Option<u32>,
    /// `target_partition_size`: rows of a partition, when the number of rows decides.
    pub target_partition_size: Option<u32>,
    /// `max_iters`: of the training.
    pub max_iters: u32,
    /// `sample_rate`: training vectors for each centroid.
    pub sample_rate: u32,
    /// The graph of an `ivf_hnsw_*` index.
    pub graph: Option<Graph>,
    /// How the vectors are stored.
    pub codes: Codes,
}

/// The distance a vector index is built for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Distance {
    /// `l2`
    L2,
    /// `cosine`
    Cosine,
    /// `dot`
    Dot,
}

/// The graph in each partition of an `ivf_hnsw_*` index.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Graph {
    /// `max_level`: levels.
    pub max_level: u16,
    /// `m`: neighbours of a vector.
    pub m: u32,
    /// `ef_construction`: candidates looked at for each vector.
    pub ef_construction: u32,
}

/// How a vector index stores the vectors.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Codes {
    /// `_flat`: as they are.
    Flat,
    /// `_sq`: each number in 8 bits.
    Scalar,
    /// `_pq`: each part of a vector as the number of its nearest centroid.
    Product {
        /// `num_sub_vectors`: parts of a vector.
        sub_vectors: u32,
        /// `num_bits`: of a centroid's number, 4 or 8.
        bits: u8,
    },
    /// `_rq` (`RaBitQ`): a few bits for each number of a rotated vector.
    Rabit {
        /// `num_bits`, 1 to 9.
        bits: u8,
    },
}

const LANGUAGES: [&str; 18] = [
    "Arabic",
    "Danish",
    "Dutch",
    "English",
    "Finnish",
    "French",
    "German",
    "Greek",
    "Hungarian",
    "Italian",
    "Norwegian",
    "Portuguese",
    "Romanian",
    "Russian",
    "Spanish",
    "Swedish",
    "Tamil",
    "Turkish",
];

impl IndexSpec {
    /// Checks `request` against the columns of its table.
    ///
    /// # Errors
    /// `UNSUPPORTED_FEATURE.TABLE_OPERATION` for a method we do not have and a column it cannot
    /// index, `UNRESOLVED_COLUMN` for a column the table does not have, and
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` for an option.
    pub(crate) fn parse(request: &IndexRequest, schema: &Schema) -> Result<Self, KrishivError> {
        let method = request.method.to_ascii_lowercase();
        let refuse = |why: &str| Err(refused(&request.table, &format!("CREATE INDEX {why}")));
        // Lance takes an index with such a name for one of its own.
        if request.name.starts_with("__lance") {
            return refuse("with a name that starts with __lance");
        }
        let vector = vector_method(&method);
        if vector.is_none() && !["btree", "fts", "zonemap"].contains(&method.as_str()) {
            return refuse(&format!("USING {}", request.method));
        }
        let [path] = request.columns.as_slice() else {
            return refuse("over more than one column");
        };
        let steps = resolve(schema, path, request.case_sensitive)?;
        let column = |why: &str| {
            Err(refused(
                &request.table,
                &format!(
                    "CREATE INDEX USING {method} over {} ({why})",
                    quote_parts(path)
                ),
            ))
        };
        let Some(field) = field_at(&schema.fields, &steps) else {
            return column("it is not a column");
        };
        let nested = (1..steps.len()).any(|n| {
            field_at(&schema.fields, steps.get(..n).unwrap_or_default())
                .is_none_or(|parent| !parent.logical_type.is_struct())
        });
        if nested {
            return column("it is inside an array or a map");
        }
        let mut options = Options::new(&request.options);
        let spec = if let Some((graph, codes)) = vector {
            let Some(dimension) = dimension(field) else {
                return column("a vector index needs an array of float or double of fixed length");
            };
            Self::Vector(VectorSpec::parse(dimension, graph, codes, &mut options)?)
        } else if method == "fts" {
            if steps.len() > 1 || !is_text(field) {
                return column("a full-text index needs a top-level string column");
            }
            Self::FullText(FullTextSpec::parse(&mut options)?)
        } else if !is_ordered(field) {
            return column("its type has no order the index can use");
        } else if method == "btree" {
            Self::BTree {
                zone_size: options.number("zone_size", 4096)?,
            }
        } else {
            Self::ZoneMap {
                rows_per_zone: options.number("rows_per_zone", 8192)?,
            }
        };
        options.finish(&method)?;
        Ok(spec)
    }
}

/// Whether the method builds graphs, and its codes with their name.
fn vector_method(method: &str) -> Option<(bool, &str)> {
    let codes = method.strip_prefix("ivf_")?;
    let (graph, codes) = match codes.strip_prefix("hnsw_") {
        Some(codes) => (true, codes),
        None => (false, codes),
    };
    let known = matches!(codes, "flat" | "sq" | "pq") || (codes == "rq" && !graph);
    known.then_some((graph, codes))
}

impl FullTextSpec {
    fn parse(options: &mut Options) -> Result<Self, KrishivError> {
        let base = options.take("base_tokenizer");
        let with_position = options.flag("with_position", false)?;
        let tokenizer = match base.as_deref().map(str::trim) {
            None | Some("simple") => Tokenizer::Simple,
            Some("whitespace") => Tokenizer::Whitespace,
            Some("raw") => Tokenizer::Raw,
            Some("ngram") => {
                let min = options.number("min_ngram_length", 3)?;
                let max = options.number("max_ngram_length", min.max(3))?;
                if min > max {
                    return Err(invalid(
                        "max_ngram_length",
                        &max.to_string(),
                        "expected at least min_ngram_length",
                    ));
                }
                if with_position {
                    return Err(invalid(
                        "with_position",
                        "true",
                        "the ngram tokenizer has no positions",
                    ));
                }
                Tokenizer::Ngram {
                    min,
                    max,
                    prefix_only: options.flag("prefix_only", false)?,
                }
            }
            Some(other) => {
                return Err(invalid(
                    "base_tokenizer",
                    other,
                    "expected simple, whitespace, raw or ngram",
                ));
            }
        };
        let language = match options.take("language") {
            None => "English",
            Some(text) => *LANGUAGES
                .iter()
                .find(|l| l.eq_ignore_ascii_case(text.trim()))
                .ok_or_else(|| {
                    let names = format!("expected one of {}", LANGUAGES.join(", "));
                    invalid("language", &text, &names)
                })?,
        };
        let block_size = options.number("block_size", 128)?;
        if ![128, 256].contains(&block_size) {
            return Err(invalid(
                "block_size",
                &block_size.to_string(),
                "expected 128 or 256",
            ));
        }
        Ok(Self {
            tokenizer,
            language,
            with_position,
            max_token_length: options.number("max_token_length", 40)?,
            lower_case: options.flag("lower_case", true)?,
            stem: options.flag("stem", true)?,
            remove_stop_words: options.flag("remove_stop_words", true)?,
            ascii_folding: options.flag("ascii_folding", true)?,
            block_size,
        })
    }
}

impl VectorSpec {
    fn parse(
        dimension: u32,
        graph: bool,
        codes: &str,
        options: &mut Options,
    ) -> Result<Self, KrishivError> {
        let distance = match options.take("distance_type") {
            None => Distance::L2,
            Some(text) => match text.trim().to_ascii_lowercase().as_str() {
                "l2" => Distance::L2,
                "cosine" => Distance::Cosine,
                "dot" => Distance::Dot,
                _ => {
                    return Err(invalid(
                        "distance_type",
                        &text,
                        "expected l2, cosine or dot",
                    ));
                }
            },
        };
        let num_partitions = options.optional("num_partitions")?;
        let target_partition_size = options.optional("target_partition_size")?;
        if let (Some(_), Some(size)) = (num_partitions, target_partition_size) {
            return Err(invalid(
                "target_partition_size",
                &u32::to_string(&size),
                "num_partitions already sets the partitions",
            ));
        }
        let codes = match codes {
            "sq" => Codes::Scalar,
            "pq" => Codes::Product {
                sub_vectors: sub_vectors(dimension, options)?,
                bits: options.bits(8, |b| b == 4 || b == 8, "expected 4 or 8")?,
            },
            "rq" => Codes::Rabit {
                bits: options.bits(5, |b| b <= 9, "expected 1 to 9")?,
            },
            _ => Codes::Flat,
        };
        let graph = if graph {
            Some(Graph {
                max_level: options.number("max_level", 7)?,
                m: options.number("m", 20)?,
                ef_construction: options.number("ef_construction", 150)?,
            })
        } else {
            None
        };
        Ok(Self {
            dimension,
            distance,
            num_partitions,
            target_partition_size,
            max_iters: options.number("max_iters", 50)?,
            sample_rate: options.number("sample_rate", 256)?,
            graph,
            codes,
        })
    }
}

/// The parts of a vector, all of one length. Without the option: 16 numbers a part, or 8 when 16
/// does not divide the vector (Lance has a fixed 16 parts, which fails on many lengths).
fn sub_vectors(dimension: u32, options: &mut Options) -> Result<u32, KrishivError> {
    const KEY: &str = "num_sub_vectors";
    let given = options.optional(KEY)?;
    let parts = given.or_else(|| {
        [16, 8]
            .into_iter()
            .find(|numbers| dimension.is_multiple_of(*numbers))
            .map(|numbers| dimension / numbers)
    });
    match parts {
        Some(parts) if parts > 0 && dimension.is_multiple_of(parts) => Ok(parts),
        _ => Err(invalid(
            KEY,
            &given.map(|n: u32| n.to_string()).unwrap_or_default(),
            &format!("expected a divisor of the vector's length, {dimension}"),
        )),
    }
}

/// The length of a vector column's vectors.
fn dimension(field: &Field) -> Option<u32> {
    match field.data_type() {
        DataType::FixedSizeList(element, length)
            if matches!(element.data_type(), DataType::Float32 | DataType::Float64) =>
        {
            u32::try_from(length).ok().filter(|n| *n > 0)
        }
        _ => None,
    }
}

/// JSON, blobs and the like: their Arrow type does not say what the values are.
fn is_extension(field: &Field) -> bool {
    field.is_blob() || field.is_blob_v2() || field.metadata.contains_key("ARROW:extension:name")
}

fn is_text(field: &Field) -> bool {
    !is_extension(field) && matches!(field.data_type(), DataType::Utf8 | DataType::LargeUtf8)
}

fn is_ordered(field: &Field) -> bool {
    let ty = field.data_type();
    is_text(field)
        || (!is_extension(field)
            && (ty == DataType::Boolean || ty.is_numeric() || ty.is_temporal()))
}

/// The options that no check has taken yet, by their name in lower case.
struct Options(BTreeMap<String, String>);

impl Options {
    fn new(options: &BTreeMap<String, String>) -> Self {
        let lower = |(k, v): (&String, &String)| (k.to_ascii_lowercase(), v.clone());
        Self(options.iter().map(lower).collect())
    }

    fn take(&mut self, key: &str) -> Option<String> {
        self.0.remove(key)
    }

    fn optional<N>(&mut self, key: &str) -> Result<Option<N>, KrishivError>
    where
        N: std::str::FromStr + Default + PartialEq,
    {
        self.take(key).map(|text| positive(key, &text)).transpose()
    }

    fn number<N>(&mut self, key: &str, default: N) -> Result<N, KrishivError>
    where
        N: std::str::FromStr + Default + PartialEq,
    {
        Ok(self.optional(key)?.unwrap_or(default))
    }

    fn flag(&mut self, key: &str, default: bool) -> Result<bool, KrishivError> {
        self.take(key).map_or(Ok(default), |text| flag(key, &text))
    }

    fn bits(
        &mut self,
        default: u8,
        valid: impl Fn(u8) -> bool,
        expected: &str,
    ) -> Result<u8, KrishivError> {
        let bits = self.number("num_bits", default)?;
        if valid(bits) {
            Ok(bits)
        } else {
            Err(invalid("num_bits", &bits.to_string(), expected))
        }
    }

    fn finish(self, method: &str) -> Result<(), KrishivError> {
        match self.0.first_key_value() {
            None => Ok(()),
            Some((key, value)) => Err(invalid(
                key,
                value,
                &format!("an index of method {method} has no such option"),
            )),
        }
    }
}

#[cfg(test)]
mod tests;
