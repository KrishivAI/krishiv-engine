// SPDX-License-Identifier: Apache-2.0
//! The arguments of a function or table function call, and `spark.sql.allowNamedFunctionArguments`:
//! with it off, a named argument (`f(a => 1)`) is `NAMED_PARAMETER_SUPPORT_DISABLED`.

use krishiv_common::error::NamedParameterSupportDisabled;

use super::*;
use crate::ast::{DynamicName, FunctionArg};

impl Checker<'_> {
    /// Checks each argument in source order. With named arguments off, a named one is refused
    /// before its value is looked at, and after everything in the arguments before it (Spark
    /// 4.2.0 runs). A `CALL`'s arguments do not come here: Spark's switch does not cover them.
    pub(super) fn arguments(
        &self,
        function: &ObjectName,
        dynamic: Option<&DynamicName>,
        args: &[FunctionArg],
    ) -> R {
        args.iter().try_for_each(|arg| match &arg.name {
            Some(name) if !self.opts.named_function_arguments => Err(at(
                NamedParameterSupportDisabled {
                    function_name: self.called_name(function, dynamic),
                    argument: quote(&name.value),
                },
                arg.span,
            )),
            _ => self.expr(&arg.expr),
        })
    }

    /// The function's name as Spark shows it: each part in backquotes, or the text of an
    /// `IDENTIFIER(...)` clause in one pair.
    fn called_name(&self, function: &ObjectName, dynamic: Option<&DynamicName>) -> String {
        dynamic
            .and_then(|d| self.sql.get(d.span.range()))
            .map_or_else(|| relation::quoted_name(function), quote)
    }
}

#[cfg(test)]
mod tests {
    use krishiv_common::error::KrishivError;

    use crate::{ParserOptions, parse_statement};

    fn error(sql: &str) -> Option<KrishivError> {
        let options = ParserOptions::from_conf(|key| match key {
            "spark.sql.allowNamedFunctionArguments" | "spark.sql.operatorPipeSyntaxEnabled" => {
                Some("false")
            }
            _ => None,
        });
        parse_statement(sql, &options).err().map(|e| e.error)
    }

    #[track_caller]
    fn refused(sql: &str, function: &str, argument: &str) {
        let error = error(sql).unwrap();
        assert_eq!(
            error.error_class().name().to_owned(),
            "NAMED_PARAMETER_SUPPORT_DISABLED",
            "{sql}"
        );
        assert_eq!(
            error.message_parameters(),
            [
                ("functionName", function.to_owned()),
                ("argument", argument.to_owned())
            ],
            "{sql}"
        );
    }

    #[test]
    fn a_named_argument_is_refused_when_off() {
        refused(
            "SELECT mask('a', lowerChar => 'q')",
            "`mask`",
            "`lowerChar`",
        );
        refused(
            "SELECT * FROM explode(collection => array(1))",
            "`explode`",
            "`collection`",
        );
        refused("SELECT a.b.f(x => 1)", "`a`.`b`.`f`", "`x`");
        refused(
            "SELECT IDENTIFIER('upper')(str => 'a')",
            "`IDENTIFIER('upper')`",
            "`str`",
        );
        // The outer named argument wins over the one inside it; an earlier argument's wins.
        refused("SELECT f(x => g(y => 1))", "`f`", "`x`");
        refused("SELECT f(g(y => 1), x => 2)", "`g`", "`y`");
    }

    #[test]
    fn what_the_switches_leave_alone() {
        assert!(error("SELECT mask('a', 'X', 'q')").is_none());
        assert!(error("CALL foo(a => 1)").is_none());
        assert!(error("SELECT a | b FROM t").is_none());
    }

    #[test]
    fn a_pipe_is_refused_when_off() {
        for sql in [
            "FROM t |> SELECT a",
            "SELECT * FROM (FROM t |> WHERE a > 1)",
            "CREATE VIEW v AS FROM t |> SELECT a",
            "FROM t |> SELECT f(x => 1)",
        ] {
            let error = error(sql).unwrap().to_string();
            assert!(
                error.contains("Operation not allowed: Operator pipe SQL syntax using |>."),
                "{sql}: {error}"
            );
        }
    }
}
