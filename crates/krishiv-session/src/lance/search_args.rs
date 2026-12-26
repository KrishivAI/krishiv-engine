// SPDX-License-Identifier: Apache-2.0
//! The arguments of lance-spark's search functions (`VECTOR_SEARCH`, `SEARCH`, `HYBRID_SEARCH`).
//! They are constants, read before Bind; what a function does not know is refused by name.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_common::error::{
    DuplicateRoutineParameterAssignmentBothPositionalAndNamed,
    DuplicateRoutineParameterAssignmentDoubleNamedArgumentReference, InvalidParameterValueBoolean,
    InvalidParameterValueDouble, InvalidParameterValueNull, InvalidParameterValueOccurrence,
    InvalidParameterValueString, KrishivError, KrishivUnsupportedFeature,
    RequiredParameterNotFound, UnexpectedPositionalArgument, UnrecognizedParameterName,
    WrongNumArgsWithoutSuggestion,
};
use krishiv_plan::{Builtin, Expr, ExprNode, Literal};
use krishiv_sql::ParserOptions;
use krishiv_types::DataType;

/// The arguments of a call by parameter name.
pub(super) type Args<'e> = BTreeMap<&'static str, &'e Arc<Expr>>;

/// A search function's name and parameters.
pub(super) struct Routine {
    /// The name, in upper case.
    pub(super) name: &'static str,
    /// The parameters that may be given by position; none means that every argument is named.
    pub(super) positional: &'static [&'static str],
    /// How many arguments may be positional, for the error.
    pub(super) positional_count: &'static str,
    /// The other parameters.
    pub(super) named: &'static [&'static str],
    /// Parameters that steer an index search, refused by an exact one.
    pub(super) index_options: &'static [&'static str],
}

impl Routine {
    /// The name in an error message.
    fn quoted(&self) -> String {
        quoted(&self.name.to_ascii_lowercase())
    }

    /// The arguments by parameter name. Names match whatever their case, as lance-spark's do.
    pub(super) fn by_name<'e>(&self, args: &'e [Arc<Expr>]) -> Result<Args<'e>, KrishivError> {
        let routine_name = || self.quoted();
        let mut out: Args<'_> = BTreeMap::new();
        let mut last_named: Option<&str> = None;
        let mut positional = 0;
        for arg in args {
            let ExprNode::Alias { expr, name } = &arg.node else {
                if let Some(previous) = last_named {
                    return Err(UnexpectedPositionalArgument {
                        routine_name: routine_name(),
                        parameter_name: quoted(previous),
                    }
                    .into());
                }
                if self.positional.is_empty() {
                    return Err(unsupported(format!(
                        "a {} argument without a name (write `table => 'name'`)",
                        self.name
                    )));
                }
                let Some(parameter) = self.positional.get(positional) else {
                    return Err(WrongNumArgsWithoutSuggestion {
                        function_name: routine_name(),
                        expected_num: self.positional_count.to_owned(),
                        actual_num: args.len().to_string(),
                        docroot: crate::call::DOC_ROOT.to_owned(),
                    }
                    .into());
                };
                positional += 1;
                out.insert(parameter, arg);
                continue;
            };
            last_named = Some(name);
            if let Some(option) = self
                .index_options
                .iter()
                .find(|o| o.eq_ignore_ascii_case(name))
            {
                return Err(unsupported(format!(
                    "the {} argument `{option}` (it steers an index search; this search is exact)",
                    self.name
                )));
            }
            let Some(parameter) = self
                .positional
                .iter()
                .chain(self.named)
                .find(|p| p.eq_ignore_ascii_case(name))
            else {
                let known: Vec<String> = self
                    .positional
                    .iter()
                    .chain(self.named)
                    .map(|p| quoted(p))
                    .collect();
                return Err(UnrecognizedParameterName {
                    routine_name: routine_name(),
                    argument_name: quoted(name),
                    proposal: known.join(", "),
                }
                .into());
            };
            if out.insert(parameter, expr).is_some() {
                let by_position = self
                    .positional
                    .iter()
                    .take(positional)
                    .any(|p| p == parameter);
                let (routine_name, parameter_name) = (routine_name(), quoted(parameter));
                return Err(if by_position {
                    DuplicateRoutineParameterAssignmentBothPositionalAndNamed {
                        routine_name,
                        parameter_name,
                    }
                    .into()
                } else {
                    DuplicateRoutineParameterAssignmentDoubleNamedArgumentReference {
                        routine_name,
                        parameter_name,
                    }
                    .into()
                });
            }
        }
        Ok(out)
    }

    /// A string constant.
    pub(super) fn string(&self, parameter: &str, e: &Expr) -> Result<String, KrishivError> {
        self.not_null(parameter, e)?;
        text(e).ok_or_else(|| {
            InvalidParameterValueString {
                parameter: quoted(parameter),
                function_name: self.quoted(),
                invalid_value: shown(e),
            }
            .into()
        })
    }

    /// A table or column name written as a string.
    pub(super) fn identifier(
        &self,
        parameter: &str,
        e: &Expr,
        parser: &ParserOptions,
    ) -> Result<Vec<String>, KrishivError> {
        Ok(
            krishiv_sql::parse_multipart_identifier(&self.string(parameter, e)?, parser)
                .map_err(|e| e.error)?
                .parts
                .into_iter()
                .map(|p| p.value)
                .collect(),
        )
    }

    /// The argument `name`, which the call must have; `index` is its place in the signature.
    pub(super) fn required<'e>(
        &self,
        args: &Args<'e>,
        name: &str,
        index: usize,
    ) -> Result<&'e Expr, KrishivError> {
        args.get(name).copied().map(Arc::as_ref).ok_or_else(|| {
            RequiredParameterNotFound {
                routine_name: self.quoted(),
                parameter_name: quoted(name),
                index: index.to_string(),
            }
            .into()
        })
    }

    pub(super) fn num_results(&self, e: &Expr) -> Result<i32, KrishivError> {
        self.not_null("num_results", e)?;
        let value = integer(e);
        value
            .and_then(|v| i32::try_from(v).ok())
            .filter(|v| *v > 0)
            .ok_or_else(|| {
                InvalidParameterValueOccurrence {
                    parameter: quoted("num_results"),
                    function_name: self.quoted(),
                    actual: value.map_or_else(|| shown(e), |v| v.to_string()),
                }
                .into()
            })
    }

    pub(super) fn query_vector(&self, e: &Expr) -> Result<Vec<f32>, KrishivError> {
        self.not_null("query_vector", e)?;
        let elements = match &e.node {
            ExprNode::Function(f)
                if f.unqualified()
                    .is_some_and(|n| n.eq_ignore_ascii_case("array"))
                    && !f.args.is_empty() =>
            {
                &f.args
            }
            _ => {
                return Err(unsupported(format!(
                    "a {} query_vector that is not array(...) with at least one number",
                    self.name
                )));
            }
        };
        elements
            .iter()
            .map(|e| {
                self.not_null("query_vector", e)?;
                number(e).and_then(Number::to_f32).ok_or_else(|| {
                    InvalidParameterValueDouble {
                        parameter: quoted("query_vector"),
                        function_name: self.quoted(),
                        invalid_value: shown(e),
                    }
                    .into()
                })
            })
            .collect()
    }

    pub(super) fn boolean(&self, parameter: &str, e: &Expr) -> Result<bool, KrishivError> {
        self.not_null(parameter, e)?;
        match &e.node {
            ExprNode::Literal(Literal::Boolean(b)) => Ok(*b),
            _ => Err(InvalidParameterValueBoolean {
                parameter: quoted(parameter),
                function_name: self.quoted(),
                invalid_value: shown(e),
            }
            .into()),
        }
    }

    /// Refuses `NULL`, bare or cast.
    pub(super) fn not_null(&self, parameter: &str, e: &Expr) -> Result<(), KrishivError> {
        let mut inner = e;
        while let ExprNode::Cast { expr, .. } = &inner.node {
            inner = expr;
        }
        if matches!(&inner.node, ExprNode::Literal(Literal::Null(_))) {
            return Err(InvalidParameterValueNull {
                parameter: quoted(parameter),
                function_name: self.quoted(),
            }
            .into());
        }
        Ok(())
    }
}

/// The value of a string constant: a literal, or `concat` or `||` over such constants.
pub(super) fn text(e: &Expr) -> Option<String> {
    match &e.node {
        ExprNode::Literal(Literal::String(s)) => Some(s.as_str().to_owned()),
        ExprNode::Function(f)
            if f.unqualified().is_some_and(|n| {
                n.eq_ignore_ascii_case("concat") || n == Builtin::Concat.name()
            }) =>
        {
            f.args.iter().map(|a| text(a.as_ref())).collect()
        }
        _ => None,
    }
}

/// A number written in the call.
#[derive(Clone, Copy)]
pub(super) enum Number {
    Integer(i64),
    Float(f32),
    Double(f64),
}

impl Number {
    /// The value as a double; `None` for infinity and NaN.
    pub(super) fn to_f64(self) -> Option<f64> {
        let v = match self {
            Self::Integer(v) => v.to_string().parse().ok()?,
            // Through text, so that `1.1F` is 1.1.
            Self::Float(v) => v.to_string().parse().ok()?,
            Self::Double(v) => v,
        };
        v.is_finite().then_some(v)
    }

    /// The value as the nearest float; `None` outside its range.
    pub(super) fn to_f32(self) -> Option<f32> {
        let v = match self {
            // Through text, which rounds once, to the nearest float.
            Self::Integer(v) => v.to_string().parse().ok()?,
            Self::Float(v) => v,
            // Directly: a detour through decimal text would round twice.
            #[expect(
                clippy::cast_possible_truncation,
                reason = "rounds to the nearest float, as SQL's CAST to FLOAT does"
            )]
            Self::Double(v) => v as f32,
        };
        v.is_finite().then_some(v)
    }
}

/// The value of a numeric literal, or of a negated or cast one; `None` for anything else.
pub(super) fn number(e: &Expr) -> Option<Number> {
    match &e.node {
        ExprNode::Literal(literal) => Some(match literal {
            Literal::Byte(v) => Number::Integer(i64::from(*v)),
            Literal::Short(v) => Number::Integer(i64::from(*v)),
            Literal::Integer(v) => Number::Integer(i64::from(*v)),
            Literal::Long(v) => Number::Integer(*v),
            Literal::Float(v) => Number::Float(*v),
            Literal::Double(v) => Number::Double(*v),
            Literal::Decimal {
                unscaled,
                data_type,
            } => Number::Double(format!("{unscaled}e-{}", data_type.scale()).parse().ok()?),
            _ => return None,
        }),
        ExprNode::Function(f) if f.unqualified() == Some(Builtin::Negative.name()) => {
            let [value] = f.args.as_slice() else {
                return None;
            };
            Some(match number(value)? {
                Number::Integer(v) => Number::Integer(v.checked_neg()?),
                Number::Float(v) => Number::Float(-v),
                Number::Double(v) => Number::Double(-v),
            })
        }
        ExprNode::Cast { expr, to, .. } => {
            let value = number(expr)?;
            match to {
                DataType::Float => value.to_f32().map(Number::Float),
                DataType::Double => Some(match value {
                    Number::Integer(v) => Number::Double(v.to_string().parse().ok()?),
                    Number::Float(v) => Number::Double(f64::from(v)),
                    Number::Double(_) => value,
                }),
                // An integer that fits keeps its value; a fraction would be cut.
                DataType::Integer => match value {
                    Number::Integer(v) if i32::try_from(v).is_ok() => Some(value),
                    _ => None,
                },
                DataType::Long => matches!(value, Number::Integer(_)).then_some(value),
                _ => None,
            }
        }
        _ => None,
    }
}

/// The value of an integer constant: a literal, or `+`, `-` and `*` over such constants.
/// A step that overflows its SQL integer type is not a constant.
pub(super) fn integer(e: &Expr) -> Option<i64> {
    sized_integer(e).map(|(value, _)| value)
}

/// [`integer`] with the bit width of the SQL type of `e`.
fn sized_integer(e: &Expr) -> Option<(i64, u32)> {
    if let ExprNode::Function(f) = &e.node
        && let [a, b] = f.args.as_slice()
    {
        let name = f.unqualified()?;
        let ((a, left), (b, right)) = (sized_integer(a)?, sized_integer(b)?);
        let value = if name == Builtin::Add.name() {
            a.checked_add(b)
        } else if name == Builtin::Subtract.name() {
            a.checked_sub(b)
        } else if name == Builtin::Multiply.name() {
            a.checked_mul(b)
        } else {
            None
        }?;
        let width = left.max(right);
        return fits(value, width).then_some((value, width));
    }
    match number(e)? {
        Number::Integer(v) => {
            let width = width(e);
            fits(v, width).then_some((v, width))
        }
        Number::Float(_) | Number::Double(_) => None,
    }
}

/// The bit width of the type of an integer literal, or of a negated or cast one.
fn width(e: &Expr) -> u32 {
    match &e.node {
        ExprNode::Literal(Literal::Byte(_)) => i8::BITS,
        ExprNode::Literal(Literal::Short(_)) => i16::BITS,
        ExprNode::Literal(Literal::Integer(_))
        | ExprNode::Cast {
            to: DataType::Integer,
            ..
        } => i32::BITS,
        ExprNode::Function(f) => f.args.first().map_or(i64::BITS, |a| width(a)),
        _ => i64::BITS,
    }
}

/// Whether `value` is in the range of a signed integer of `width` bits.
fn fits(value: i64, width: u32) -> bool {
    let unused = i64::BITS - width;
    (value << unused) >> unused == value
}

/// `e` in an error message.
pub(super) fn shown(e: &Expr) -> String {
    match &e.node {
        ExprNode::Literal(Literal::String(s)) => format!("'{s}'"),
        ExprNode::Literal(Literal::Boolean(b)) => b.to_string(),
        _ => match number(e) {
            Some(Number::Integer(v)) => v.to_string(),
            Some(Number::Float(v)) => v.to_string(),
            Some(Number::Double(v)) => v.to_string(),
            None => "an expression that is not such a literal".to_owned(),
        },
    }
}

pub(super) fn quoted(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

pub(super) fn unsupported(feature: String) -> KrishivError {
    KrishivUnsupportedFeature { feature }.into()
}
