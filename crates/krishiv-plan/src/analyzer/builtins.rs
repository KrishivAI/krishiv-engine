// SPDX-License-Identifier: Apache-2.0
//! The production [`FunctionRegistry`]: Spark's built-in functions from
//! `krishiv-functions`.

use std::sync::Arc;

use krishiv_functions::registry::{self, Lookup, Registry};

use super::{FunctionEntry, FunctionLookup, FunctionRegistry, SparkProfile};
use crate::{FunctionId, FunctionKind};

/// The built-in functions (`krishiv_functions::registry::builtins`).
#[derive(Debug, Clone, Copy)]
pub struct BuiltinFunctions(&'static Registry);

impl BuiltinFunctions {
    /// The process-wide built-ins.
    #[must_use]
    pub fn new() -> Self {
        Self(registry::builtins())
    }

    /// Whether `name` is a built-in aggregate function (in the default
    /// profile), for the front ends that must know before analysis whether
    /// a select list aggregates.
    #[must_use]
    pub fn is_aggregate(name: &str) -> bool {
        matches!(
            registry::builtins().lookup(name, SparkProfile::default()),
            Lookup::Found(def) if def.kind == FunctionKind::Aggregate
        )
    }
}

impl Default for BuiltinFunctions {
    fn default() -> Self {
        Self::new()
    }
}

impl FunctionRegistry for BuiltinFunctions {
    fn lookup(&self, name: &[String], profile: SparkProfile) -> FunctionLookup {
        // Built-ins are unqualified (`builtin.f` / `system.builtin.f` come
        // with catalog functions).
        let [name] = name else {
            return FunctionLookup::NotFound;
        };
        // Spark 4.3's `LOCALTIME[(p)]` is `current_time` (`SqlBaseParser.g4` `currentLike`), and
        // so named.
        let name = if profile >= SparkProfile::V4_3 && name.eq_ignore_ascii_case("localtime") {
            "current_time"
        } else {
            name.as_str()
        };
        // Spark 3.5 builds `percentile_cont` / `percentile_disc` only from its grammar
        // (`percentile_cont(p) WITHIN GROUP (ORDER BY x)`, `SqlBaseParser.g4` rule `percentile`),
        // so its catalog lists them from 4.0; Bind refuses every other call of them on 3.5
        // (`bind::check_function`).
        let profile = if is_grammar_percentile(name, profile) {
            SparkProfile::V4_0
        } else {
            profile
        };
        match self.0.lookup(name, profile) {
            Lookup::Found(def) => FunctionLookup::Found(FunctionEntry {
                id: FunctionId::Registry {
                    name: def.name.to_owned(),
                    id: def.id,
                },
                kind: def.kind,
                arity: def.arity.clone(),
                inputs: def.inputs.clone(),
                result: Arc::clone(&def.result),
                deterministic: def.deterministic,
            }),
            Lookup::KnownUnsupported => FunctionLookup::KnownUnsupported,
            _ => FunctionLookup::NotFound,
        }
    }

    fn spark_deterministic(&self, name: &str) -> Option<bool> {
        self.0
            .spark_function(&name.to_ascii_lowercase())?
            .deterministic
    }

    fn version(&self) -> u64 {
        self.0.version()
    }
}

/// Whether `name` is `percentile_cont` or `percentile_disc` (any case) in a profile whose
/// catalog lacks them: Spark 3.5, where only the `WITHIN GROUP` grammar builds them.
pub(super) fn is_grammar_percentile(name: &str, profile: SparkProfile) -> bool {
    profile < SparkProfile::V4_0
        && (name.eq_ignore_ascii_case("percentile_cont")
            || name.eq_ignore_ascii_case("percentile_disc"))
}

/// One named parameter of a function Spark documents with named
/// parameters: its name and default.
pub(super) struct NamedParam {
    /// The parameter name, as Spark spells it.
    pub name: &'static str,
    /// The default, filled in when the call omits the parameter.
    pub default: NamedDefault,
}

/// The default of a named parameter.
#[derive(Clone, Copy)]
pub(super) enum NamedDefault {
    /// No default: the call must supply the parameter.
    Required,
    /// `NULL`, retaining the input (as `mask`'s `otherChar` does).
    Null,
    /// A string literal default (as `mask`'s replacements do).
    Text(&'static str),
    /// A boolean literal default (as `variant_set`'s `create_if_missing` does).
    Bool(bool),
    /// An `INT` literal default (as the Tuple sketches' `lgNomEntries` does).
    Int(i32),
}

/// The named-parameter signature of the functions Spark 4.2 documents with
/// named parameters that the engine accepts named arguments for, such as `mask`
/// and `count_min_sketch`. Any other function rejects
/// named arguments with `NAMED_PARAMETERS_NOT_SUPPORTED`.
pub(super) fn named_signature(name: &str) -> Option<&'static [NamedParam]> {
    use NamedDefault::{Bool, Int, Null, Required, Text};
    const MASK: &[NamedParam] = &[
        NamedParam {
            name: "str",
            default: Required,
        },
        NamedParam {
            name: "upperChar",
            default: Text("X"),
        },
        NamedParam {
            name: "lowerChar",
            default: Text("x"),
        },
        NamedParam {
            name: "digitChar",
            default: Text("n"),
        },
        NamedParam {
            name: "otherChar",
            default: Null,
        },
    ];
    const COUNT_MIN_SKETCH: &[NamedParam] = &[
        NamedParam {
            name: "column",
            default: Required,
        },
        NamedParam {
            name: "epsilon",
            default: Required,
        },
        NamedParam {
            name: "confidence",
            default: Required,
        },
        NamedParam {
            name: "seed",
            default: Required,
        },
    ];
    // Spark 4.3's `CounterDiffExpressionBuilder`: `value`, then an optional `start_time`.
    const COUNTER_DIFF: &[NamedParam] = &[
        NamedParam {
            name: "value",
            default: Required,
        },
        NamedParam {
            name: "start_time",
            default: Null,
        },
    ];
    // Spark 4.3's `VariantSet` / `TryVariantSet` and `VariantStripNulls` builders declare `functionSignature`.
    const VARIANT_SET: &[NamedParam] = &[
        NamedParam {
            name: "v",
            default: Required,
        },
        NamedParam {
            name: "path",
            default: Required,
        },
        NamedParam {
            name: "val",
            default: Required,
        },
        NamedParam {
            name: "create_if_missing",
            default: Bool(true),
        },
    ];
    const VARIANT_STRIP_NULLS: &[NamedParam] = &[
        NamedParam {
            name: "v",
            default: Required,
        },
        NamedParam {
            name: "include_arrays",
            default: Bool(true),
        },
    ];
    const TUPLE_SKETCH_AGG: &[NamedParam] = &[
        NamedParam {
            name: "key",
            default: Required,
        },
        NamedParam {
            name: "summary",
            default: Required,
        },
        NamedParam {
            name: "lgNomEntries",
            default: Int(12),
        },
        NamedParam {
            name: "mode",
            default: Text("sum"),
        },
    ];
    const TUPLE_UNION_AGG: &[NamedParam] = &[
        NamedParam {
            name: "child",
            default: Required,
        },
        NamedParam {
            name: "lgNomEntries",
            default: Int(12),
        },
        NamedParam {
            name: "mode",
            default: Text("sum"),
        },
    ];
    const TUPLE_BINARY: &[NamedParam] = &[
        NamedParam {
            name: "first",
            default: Required,
        },
        NamedParam {
            name: "second",
            default: Required,
        },
        NamedParam {
            name: "lgNomEntries",
            default: Int(12),
        },
        NamedParam {
            name: "mode",
            default: Text("sum"),
        },
    ];
    // Spark's generator builders declare their one parameter, in a select list as in `FROM`.
    const COLLECTION: &[NamedParam] = &[NamedParam {
        name: "collection",
        default: Required,
    }];
    const INPUT: &[NamedParam] = &[NamedParam {
        name: "input",
        default: Required,
    }];
    const fn optional(name: &'static str) -> NamedParam {
        NamedParam {
            name,
            default: Null,
        }
    }
    const AI_INPUT: NamedParam = NamedParam {
        name: "input",
        default: Required,
    };
    const AI_COMPLETE: &[NamedParam] = &[
        AI_INPUT,
        optional("model"),
        optional("response_format"),
        optional("options"),
    ];
    const AI_WITH_MODEL: &[NamedParam] = &[AI_INPUT, optional("model")];
    const fn required(name: &'static str) -> NamedParam {
        NamedParam {
            name,
            default: Required,
        }
    }
    const AI_CLASSIFY: &[NamedParam] = &[
        AI_INPUT,
        required("labels"),
        optional("model"),
        optional("options"),
    ];
    const AI_AGG: &[NamedParam] = &[
        AI_INPUT,
        required("instruction"),
        optional("model"),
        optional("options"),
    ];
    const AI_EXTRACT: &[NamedParam] = &[
        AI_INPUT,
        required("fields"),
        optional("model"),
        optional("options"),
    ];
    const AI_SUMMARIZE: &[NamedParam] = &[
        AI_INPUT,
        optional("max_words"),
        optional("model"),
        optional("options"),
    ];
    const AI_TRANSLATE: &[NamedParam] = &[
        AI_INPUT,
        required("to_lang"),
        optional("from_lang"),
        optional("model"),
        optional("options"),
    ];
    const AI_SENTIMENT: &[NamedParam] = &[AI_INPUT, optional("model"), optional("options")];
    const AI_REDACT: &[NamedParam] = &[
        AI_INPUT,
        optional("categories"),
        optional("model"),
        optional("options"),
    ];
    const AI_FILTER: &[NamedParam] = &[required("predicate_prompt"), optional("input")];
    const AI_SIMILARITY: &[NamedParam] = &[required("a"), required("b"), optional("model")];
    match name.to_ascii_lowercase().as_str() {
        "explode" | "explode_outer" | "posexplode" | "posexplode_outer" => Some(COLLECTION),
        "inline" | "inline_outer" => Some(INPUT),
        "variant_set" | "try_variant_set" => Some(VARIANT_SET),
        "variant_strip_nulls" => Some(VARIANT_STRIP_NULLS),
        "mask" => Some(MASK),
        "ai_complete" | "try_ai_complete" => Some(AI_COMPLETE),
        "ai_embed" | "ai_count_tokens" => Some(AI_WITH_MODEL),
        "ai_agg" | "try_ai_agg" => Some(AI_AGG),
        "ai_classify" | "try_ai_classify" => Some(AI_CLASSIFY),
        "ai_extract" | "try_ai_extract" => Some(AI_EXTRACT),
        "ai_summarize" | "try_ai_summarize" => Some(AI_SUMMARIZE),
        "ai_translate" | "try_ai_translate" => Some(AI_TRANSLATE),
        "ai_sentiment" | "try_ai_sentiment" | "ai_summarize_agg" | "try_ai_summarize_agg" => {
            Some(AI_SENTIMENT)
        }
        "ai_redact" | "try_ai_redact" => Some(AI_REDACT),
        "ai_filter" | "try_ai_filter" => Some(AI_FILTER),
        "ai_similarity" => Some(AI_SIMILARITY),
        "counter_diff" => Some(COUNTER_DIFF),
        "count_min_sketch" => Some(COUNT_MIN_SKETCH),
        "tuple_sketch_agg_double" | "tuple_sketch_agg_integer" => Some(TUPLE_SKETCH_AGG),
        "tuple_union_agg_double" | "tuple_union_agg_integer" => Some(TUPLE_UNION_AGG),
        "tuple_union_double"
        | "tuple_union_integer"
        | "tuple_union_theta_double"
        | "tuple_union_theta_integer" => Some(TUPLE_BINARY),
        _ => None,
    }
}
