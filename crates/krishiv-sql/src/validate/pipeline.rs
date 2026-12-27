// SPDX-License-Identifier: Apache-2.0
//! The checks Spark's `AstBuilder` makes on pipeline datasets (`CREATE MATERIALIZED VIEW`, `CREATE STREAMING
//! TABLE`, `CREATE FLOW`) and on `INSERT OVERWRITE DIRECTORY`.

use krishiv_common::error::{
    DuplicateClauses, KrishivUnsupportedFeature, LegacyErrorTemp0035, LegacyErrorTemp0049,
    LocalMustWithSchemaFile,
};
use krishiv_common::names::check_column_name_duplication;
use krishiv_types::interval_parse::parse_string;

use super::{Checker, R, at};
use crate::ast::{
    CreateFlow, CreatePipelineDataset, DirectoryFormat, FlowBody, InsertDirectory,
    PipelineDatasetKind, RefreshSchedule, TableElement, ViewMaintenance,
};

impl Checker<'_> {
    /// A pipeline dataset: the table clauses, then (for a materialized view) the query it needs.
    pub(super) fn pipeline_dataset(&self, c: &CreatePipelineDataset) -> R {
        let t = &c.table;
        self.ddl_name(&t.name)?;
        // Spark refuses these first (`visitCreatePipelineDataset`), before any other clause check. The
        // `PRIMARY KEY (...)` maintenance clause is outside the column list and is not affected (ADR 0018).
        let constrained = t.elements.iter().any(|e| match e {
            TableElement::Column(column) => !column.constraints.is_empty(),
            TableElement::Constraint(_) => true,
        });
        if constrained {
            return Err(at(
                LegacyErrorTemp0035 {
                    message: "Pipeline datasets do not currently support column constraints. \
                              Please remove any CHECK, UNIQUE, PK, and FK constraints specified \
                              on the pipeline dataset."
                        .to_owned(),
                },
                c.span,
            ));
        }
        for element in &t.elements {
            if let TableElement::Column(column) = element {
                self.column_def(column, t.span)?;
            }
        }
        if let Some(clause) = t.duplicate_clause {
            return Err(at(
                DuplicateClauses {
                    clause_name: clause.to_owned(),
                },
                t.span,
            ));
        }
        self.property_list(&t.tblproperties, true, t.span)?;
        self.option_values(&t.tblproperties)?;
        if let Some(view) = &c.maintenance {
            view_maintenance(c, view, self.opts.case_sensitive)?;
        }
        if let Some(cdc) = &c.auto_cdc {
            if c.kind == PipelineDatasetKind::MaterializedView {
                return Err(at(
                    LegacyErrorTemp0035 {
                        message:
                            "AUTO CDC is only supported for STREAMING TABLE, not MATERIALIZED VIEW."
                                .to_owned(),
                    },
                    c.span,
                ));
            }
            return self.auto_cdc(cdc);
        }
        match &t.as_query {
            Some(q) => self.query(q),
            None if c.kind == PipelineDatasetKind::MaterializedView => Err(at(
                LegacyErrorTemp0035 {
                    message: "Unable to find query for CREATE MATERIALIZED VIEW statement."
                        .to_owned(),
                },
                c.span,
            )),
            None => Ok(()),
        }
    }

    /// A flow: its name, then its insert.
    pub(super) fn create_flow(&self, f: &CreateFlow) -> R {
        self.ddl_name(&f.name)?;
        match &f.body {
            FlowBody::Insert(insert) => self.insert(insert),
            FlowBody::AutoCdc(cdc) => {
                self.ddl_name(&cdc.target)?;
                self.auto_cdc(&cdc.params)
            }
        }
    }

    /// `INSERT OVERWRITE DIRECTORY`: the query, then the one-path rule.
    pub(super) fn insert_directory(&self, d: &InsertDirectory) -> R {
        self.query(&d.query)?;
        if let DirectoryFormat::Provider { options, .. } = &d.format {
            self.option_values(options)?;
        }
        if d.has_path() == d.has_path_option() {
            return Err(at(LegacyErrorTemp0049 {}, d.header_span));
        }
        // Spark checks the scheme in `visitInsertOverwriteDir` (the USING form), not in the Hive form.
        if d.local && matches!(d.format, DirectoryFormat::Provider { .. }) {
            let path = d
                .option_path()
                .filter(|p| !p.is_empty())
                .or(d.path.as_deref());
            if let Some(scheme) = path.and_then(uri_scheme).filter(|s| *s != "file") {
                return Err(at(
                    LocalMustWithSchemaFile {
                        actual_schema: scheme.to_owned(),
                    },
                    d.header_span,
                ));
            }
        }
        Ok(())
    }
}

/// The checks on a materialized view's maintenance clauses (ADR 0018). A view that has any of them is stored as
/// a lake table, so it takes no other `USING` format.
fn view_maintenance(c: &CreatePipelineDataset, view: &ViewMaintenance, case_sensitive: bool) -> R {
    if let Some(clause) = view.duplicate_clause {
        return Err(at(
            DuplicateClauses {
                clause_name: clause.to_owned(),
            },
            c.span,
        ));
    }
    match &view.refresh {
        Some(RefreshSchedule::Continuous) => {
            return Err(at(
                KrishivUnsupportedFeature {
                    feature: "REFRESH CONTINUOUS (not yet supported; planned for phase P6)"
                        .to_owned(),
                },
                c.span,
            ));
        }
        Some(RefreshSchedule::Every(text)) => {
            let (every, _) = parse_string(text).map_err(|e| at(e, c.span))?;
            let parts = [i64::from(every.months), i64::from(every.days), every.micros];
            if parts.iter().any(|p| *p < 0) || parts.iter().all(|p| *p == 0) {
                return Err(at(
                    LegacyErrorTemp0035 {
                        message: "REFRESH EVERY needs a positive interval".to_owned(),
                    },
                    c.span,
                ));
            }
        }
        _ => {}
    }
    check_column_name_duplication(
        view.primary_key.iter().map(|k| k.value.as_str()),
        case_sensitive,
    )
    .map_err(|e| at(e, c.span))?;
    if let Some(provider) = &c.table.using {
        let lake = matches!(
            provider.parts.as_slice(),
            [p] if p.value.eq_ignore_ascii_case("delta") || p.value.eq_ignore_ascii_case("iceberg")
        );
        if !lake {
            return Err(at(
                KrishivUnsupportedFeature {
                    feature:
                        "a materialized view with maintenance clauses stored in a format other \
                              than delta or iceberg"
                            .to_owned(),
                },
                c.span,
            ));
        }
    }
    Ok(())
}

/// The scheme of a path as Hadoop's `new Path(s).toUri` reads it (`CatalogUtils.stringToURI`): the text before a
/// colon, when it is a valid scheme (`s3` of `s3://bucket/p`); none for a plain path.
fn uri_scheme(path: &str) -> Option<&str> {
    let (scheme, rest) = path.split_once(':')?;
    // On Windows Hadoop's `Path` reads `C:` or `C:/x` as a drive, not a scheme.
    if cfg!(windows)
        && scheme.len() == 1
        && scheme.as_bytes()[0].is_ascii_alphabetic()
        && (rest.is_empty() || rest.starts_with(['/', '\\']))
    {
        return None;
    }
    let mut chars = scheme.chars();
    let first = chars.next()?;
    (first.is_ascii_alphabetic()
        && chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.')))
    .then_some(scheme)
}
