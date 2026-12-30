// SPDX-License-Identifier: Apache-2.0
//! What a stream asks of the target and of the mark table before its first epoch.
//!
//! A name the user wrote goes to the server as a parameter. The names in SQL text come from the
//! catalog, or from the server's own split of the user's name, and are quoted.

use super::group::{Limits, Transactions};
use super::mark;
use super::statement::{Column, KeyForm, Statements};
use super::types::{Fitting, TargetType, fit};
use crate::dialect::{ColumnType, Dialect, PostgreSql};
use crate::write::columns::{ColumnError, Field, Names, insert_names};
use crate::write::session::{CommitError, ServerError};

/// Why the stream does not start.
#[derive(Debug, thiserror::Error)]
pub enum CheckError {
    /// The server refused a request.
    #[error(transparent)]
    Server(#[from] ServerError),
    /// The server's answer is not of the form asked for.
    #[error("the server's catalog gave an answer that cannot be read")]
    Answer,
    /// No such table.
    #[error(
        "the table {0} does not exist, and a stream does not create its target; create it first"
    )]
    NoTable(String),
    /// A view, a foreign table or the like.
    #[error("{0} is not a table; a stream writes only to a table or a partitioned table")]
    NotATable(String),
    /// A column of the query has no place in the target.
    #[error(transparent)]
    Column(#[from] ColumnError),
    /// Two columns of the query are one of the target.
    #[error("two columns of the query go into the column {0}; rename or drop one")]
    Twice(String),
    /// The query gives no value for a column that needs one.
    #[error(
        "the column {0} of the target is NOT NULL and has no default, and the query does not \
         write it; add it to the query or give it a default"
    )]
    Required(String),
    /// The server computes the column.
    #[error("the server computes the column {0} of the target; drop it from the query")]
    Computed(String),
    /// No rule takes the query's type into the target's.
    #[error("the column {column} of the query does not go into {target}; cast it in the query")]
    Type {
        /// The column.
        column: String,
        /// The type of the target's column.
        target: String,
    },
    /// The user may not do what the sink does.
    #[error("the user has no {right} right on {on}; grant it")]
    Right {
        /// `INSERT`, `UPDATE`, `SELECT` or `DELETE`.
        right: &'static str,
        /// The table or column.
        on: String,
    },
    /// `deleteColumn` names no column of the query, or not a boolean one.
    #[error("deleteColumn names {0}, which is not a boolean column of the query")]
    DeleteColumn(String),
    /// `upsertKey` names a column the query does not write.
    #[error("upsertKey names {0}, which the query does not write")]
    KeyMissing(String),
    /// Two values of the query may be one value of the target.
    #[error(
        "the column {column} cannot be in upsertKey: as {target}, two different values of the \
         query may become the same key; cast it in the query or choose another key"
    )]
    KeyType {
        /// The column.
        column: String,
        /// The type of the target's column.
        target: String,
    },
    /// No usable unique index on the key.
    #[error(
        "the table {table} has no unique index on exactly the columns of upsertKey (a partial, \
         deferrable or invalid index, or one on an expression, does not count); create one: {sql}"
    )]
    KeyNotUnique {
        /// The table.
        table: String,
        /// The statement that creates the index.
        sql: String,
    },
    /// A deferrable constraint covers the key.
    #[error(
        "the table {table} has a deferrable unique constraint on the columns of upsertKey, and \
         the server refuses ON CONFLICT on such a key; drop that constraint or choose another key"
    )]
    KeyDeferrable {
        /// The table.
        table: String,
    },
    /// An index on the key takes different texts for one.
    #[error(
        "the table {table} has a unique index on the columns of upsertKey with a \
         nondeterministic collation, which takes two different keys for one, so that one epoch \
         could write a row twice; drop that index or choose another key"
    )]
    KeyCollation {
        /// The table.
        table: String,
    },
    /// The index takes two rows with a null key for different ones.
    #[error(
        "the column {column} of upsertKey may be null, and the unique index holds any number of \
         rows with a null; make the column NOT NULL, filter the nulls out, or on PostgreSQL 15 or \
         later create the index with NULLS NOT DISTINCT: {sql}"
    )]
    KeyNullable {
        /// The column.
        column: String,
        /// The statement that creates the index.
        sql: String,
    },
    /// The plan does not show that an epoch has one row per key.
    #[error(
        "the query does not show that upsertKey is unique in its result{hint}; choose a key it \
         is unique by, or set allowUnprovenKey to true if you know that it is"
    )]
    KeyUnproven {
        /// What the plan does show.
        hint: String,
    },
    /// The mark table cannot be used.
    #[error("the mark table {table} {reason}; an administrator can run: {sql}")]
    MarkTable {
        /// The table.
        table: String,
        /// What is wrong with it.
        reason: String,
        /// The statements that create it and grant the rights.
        sql: String,
    },
    /// `markTable` names the target.
    #[error("markTable names the target itself; name another table")]
    MarkIsTarget,
}

/// What the stream wants to write.
#[derive(Debug, Clone, Copy)]
pub struct Wanted<'a> {
    /// The target as the user names it.
    pub table: &'a str,
    /// The columns of the query.
    pub fields: &'a [Field],
    /// `upsertKey`.
    pub key: &'a [String],
    /// `deleteColumn`.
    pub delete_column: Option<&'a str>,
    /// How names are compared.
    pub names: Names,
    /// `batchsize`.
    pub batch_size: usize,
}

/// A table of the catalog.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Relation {
    /// Its oid.
    pub oid: u32,
    /// Its schema.
    pub schema: String,
    /// Its name.
    pub name: String,
    kind: String,
    persistence: String,
}

impl Relation {
    /// The quoted name for SQL text.
    #[must_use]
    pub fn quoted(&self) -> String {
        quoted(&[&self.schema, &self.name])
    }

    fn is_table(&self) -> bool {
        matches!(self.kind.as_str(), "r" | "p")
    }
}

/// One column that is written, with the checks of its values.
#[derive(Debug, Clone)]
pub struct Written {
    /// Its position in the query's result.
    pub field: usize,
    /// Its name in the target.
    pub name: String,
    /// The check of its values.
    pub fitting: Fitting,
    /// Whether the target refuses a null.
    pub not_null: bool,
    /// Whether it is in the key. The key of a deleted row is checked too.
    pub in_key: bool,
}

/// A target that passed.
#[derive(Debug)]
pub struct Target {
    /// The table.
    pub relation: Relation,
    /// Its columns the query writes, in the order of the staged ones.
    pub written: Vec<Written>,
    /// The position of `deleteColumn` in the query's result.
    pub delete: Option<usize>,
    /// The statements that write the rows.
    pub statements: Statements,
}

impl Target {
    /// The positions of the key columns in the query's result.
    #[must_use]
    pub fn key_fields(&self) -> Vec<usize> {
        self.written
            .iter()
            .filter(|column| column.in_key)
            .map(|column| column.field)
            .collect()
    }
}

#[derive(Debug)]
struct CatalogColumn {
    name: String,
    target: TargetType,
    not_null: bool,
    /// Its collation takes two texts for equal only if their bytes are.
    deterministic: bool,
    computed: bool,
    has_default: bool,
    insert: bool,
    update: bool,
    select: bool,
}

#[derive(Debug, PartialEq, Eq)]
struct UniqueIndex {
    columns: Vec<String>,
    nulls_not_distinct: bool,
    /// Whether every collation of the index takes only equal texts for one.
    deterministic: bool,
    /// Whether it is checked at once; `ON CONFLICT` refuses one that may wait.
    immediate: bool,
}

const RELATION: &str = "SELECT c.oid::text, n.nspname::text, c.relname::text, c.relkind::text, \
     c.relpersistence::text FROM pg_catalog.pg_class c \
     JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
     WHERE c.oid = pg_catalog.to_regclass($1::text)";

const COLUMNS: &str = "SELECT a.attname::text, \
     CASE WHEN t.typnamespace = 'pg_catalog'::regnamespace THEN t.typname::text END, \
     a.atttypmod::text, pg_catalog.format_type(a.atttypid, a.atttypmod)::text, \
     a.attnotnull::text, coalesce(l.collisdeterministic, true)::text, \
     (a.attgenerated <> '' OR a.attidentity = 'a')::text, \
     (a.atthasdef OR a.attidentity <> '')::text, \
     pg_catalog.has_column_privilege(a.attrelid, a.attnum, 'INSERT')::text, \
     pg_catalog.has_column_privilege(a.attrelid, a.attnum, 'UPDATE')::text, \
     pg_catalog.has_column_privilege(a.attrelid, a.attnum, 'SELECT')::text \
     FROM pg_catalog.pg_attribute a \
     JOIN pg_catalog.pg_type t ON t.oid = a.atttypid \
     LEFT JOIN pg_catalog.pg_collation l ON l.oid = a.attcollation \
     WHERE a.attrelid = $1::text::oid AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum";

// One row per column of an index. `indnullsnotdistinct` came with PostgreSQL 15.
const INDEXES: &str = "SELECT i.indexrelid::text, a.attname::text, \
     coalesce(pg_catalog.to_jsonb(i) ->> 'indnullsnotdistinct', 'false'), \
     coalesce(l.collisdeterministic, true)::text, i.indimmediate::text \
     FROM pg_catalog.pg_index i \
     CROSS JOIN LATERAL unnest(i.indkey::int2[], i.indcollation::oid[]) WITH ORDINALITY \
     AS k(attnum, coll, place) \
     JOIN pg_catalog.pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum \
     LEFT JOIN pg_catalog.pg_collation l ON l.oid = k.coll \
     WHERE i.indrelid = $1::text::oid AND i.indisunique AND i.indisvalid \
     AND i.indpred IS NULL AND i.indexprs IS NULL AND k.place <= i.indnkeyatts \
     ORDER BY i.indexrelid, k.place";

const TABLE_RIGHT: &str = "SELECT pg_catalog.has_table_privilege($1::text::oid, $2::text)::text";

const NAME_PARTS: &str = "SELECT p.part FROM unnest(pg_catalog.parse_ident($1::text)) \
     WITH ORDINALITY AS p(part, place) ORDER BY p.place";

/// Checks the target. The session is inside a transaction, before and after.
///
/// # Errors
/// [`CheckError`]; each says what to do.
pub async fn target(
    session: &mut dyn Transactions,
    wanted: &Wanted<'_>,
) -> Result<Target, CheckError> {
    let relation = relation(session, wanted.table)
        .await?
        .ok_or_else(|| CheckError::NoTable(wanted.table.to_owned()))?;
    if !relation.is_table() {
        return Err(CheckError::NotATable(relation.quoted()));
    }
    let oid = relation.oid.to_string();
    let catalog = columns(session, &oid).await?;
    let delete = delete_position(wanted)?;
    let mut pairs = pair(wanted, delete, &catalog)?;
    let key = key(wanted, &catalog, &mut pairs)?;
    if !key.is_empty() {
        let indexes = unique_indexes(session, &oid).await?;
        check_index(&relation, wanted.fields, &pairs, &indexes)?;
    }
    check_rights(&relation, &pairs, !key.is_empty())?;
    if delete.is_some() {
        table_right(session, &oid, &relation, "DELETE").await?;
    }
    let statement_columns = pairs
        .iter()
        .map(|pair| Column {
            name: pair.column.name.clone(),
            column_type: pair.source.clone(),
            declared: pair.fitting.declared.clone(),
            sql_type: pair.column.target.text.clone(),
        })
        .collect();
    let statements = Statements::new(relation.quoted(), statement_columns, key, wanted.batch_size);
    let written = pairs
        .into_iter()
        .map(|pair| Written {
            field: pair.field,
            name: pair.column.name.clone(),
            fitting: pair.fitting,
            not_null: pair.column.not_null,
            in_key: pair.in_key,
        })
        .collect();
    Ok(Target {
        relation,
        written,
        delete,
        statements,
    })
}

/// A column of the query beside its column of the target.
struct Pair<'a> {
    field: usize,
    source: ColumnType,
    column: &'a CatalogColumn,
    fitting: Fitting,
    in_key: bool,
}

fn delete_position(wanted: &Wanted<'_>) -> Result<Option<usize>, CheckError> {
    let Some(name) = wanted.delete_column else {
        return Ok(None);
    };
    wanted
        .fields
        .iter()
        .position(|field| wanted.names.same(&field.name, name))
        .filter(|position| wanted.fields[*position].column_type == Some(ColumnType::Boolean))
        .map(Some)
        .ok_or_else(|| CheckError::DeleteColumn(name.to_owned()))
}

fn pair<'a>(
    wanted: &Wanted<'_>,
    delete: Option<usize>,
    catalog: &'a [CatalogColumn],
) -> Result<Vec<Pair<'a>>, CheckError> {
    let table: Vec<String> = catalog.iter().map(|column| column.name.clone()).collect();
    let mut pairs: Vec<Pair<'a>> = Vec::with_capacity(wanted.fields.len());
    for (position, field) in wanted.fields.iter().enumerate() {
        if delete == Some(position) {
            continue;
        }
        let names = insert_names(std::slice::from_ref(field), Some(&table), wanted.names)?;
        let column = names
            .first()
            .and_then(|name| catalog.iter().find(|column| column.name == *name))
            .ok_or(CheckError::Answer)?;
        if pairs.iter().any(|pair| pair.column.name == column.name) {
            return Err(CheckError::Twice(column.name.clone()));
        }
        if column.computed {
            return Err(CheckError::Computed(column.name.clone()));
        }
        let refused = || CheckError::Type {
            column: field.name.clone(),
            target: column.target.text.clone(),
        };
        let source = field.column_type.clone().ok_or_else(refused)?;
        let fitting = fit(&source, &column.target).ok_or_else(refused)?;
        pairs.push(Pair {
            field: position,
            source,
            column,
            fitting,
            in_key: false,
        });
    }
    let missing = catalog.iter().find(|column| {
        column.not_null
            && !column.has_default
            && !column.computed
            && !pairs.iter().any(|pair| pair.column.name == column.name)
    });
    match missing {
        Some(column) => Err(CheckError::Required(column.name.clone())),
        None => Ok(pairs),
    }
}

/// Marks the key columns among the pairs, and gives their positions there.
fn key(
    wanted: &Wanted<'_>,
    catalog: &[CatalogColumn],
    pairs: &mut [Pair<'_>],
) -> Result<Vec<(usize, KeyForm)>, CheckError> {
    let mut key = Vec::with_capacity(wanted.key.len());
    for name in wanted.key {
        // An exact name wins: the target may have "Id" beside "id".
        let named = catalog
            .iter()
            .find(|column| column.name == *name)
            .or_else(|| {
                catalog
                    .iter()
                    .find(|column| wanted.names.same(&column.name, name))
            });
        let position = named
            .and_then(|column| {
                pairs
                    .iter()
                    .position(|pair| pair.column.name == column.name)
            })
            .ok_or_else(|| CheckError::KeyMissing(name.clone()))?;
        let pair = &mut pairs[position];
        let form = pair
            .fitting
            .key
            .filter(|_| pair.column.deterministic)
            .ok_or_else(|| CheckError::KeyType {
                column: name.clone(),
                target: pair.column.target.text.clone(),
            })?;
        if !pair.in_key {
            pair.in_key = true;
            key.push((position, form));
        }
    }
    Ok(key)
}

fn check_index(
    relation: &Relation,
    fields: &[Field],
    pairs: &[Pair<'_>],
    indexes: &[UniqueIndex],
) -> Result<(), CheckError> {
    let mut key: Vec<&str> = pairs
        .iter()
        .filter(|pair| pair.in_key)
        .map(|pair| pair.column.name.as_str())
        .collect();
    let list: Vec<String> = key.iter().map(|name| PostgreSql.quote(name)).collect();
    let sql = format!(
        "CREATE UNIQUE INDEX ON {} ({})",
        relation.quoted(),
        list.join(", ")
    );
    key.sort_unstable();
    let mut found = indexes
        .iter()
        .filter(|index| {
            let mut columns: Vec<&str> = index.columns.iter().map(String::as_str).collect();
            columns.sort_unstable();
            columns == key
        })
        .peekable();
    if !found.clone().any(|index| index.immediate) {
        return Err(CheckError::KeyNotUnique {
            table: relation.quoted(),
            sql,
        });
    }
    // The server takes every matching index for the conflict, so none may be deferrable.
    if found.clone().any(|index| !index.immediate) {
        return Err(CheckError::KeyDeferrable {
            table: relation.quoted(),
        });
    }
    // And none may join two keys.
    if found.clone().any(|index| !index.deterministic) {
        return Err(CheckError::KeyCollation {
            table: relation.quoted(),
        });
    }
    let nullable = pairs
        .iter()
        .find(|pair| pair.in_key && !pair.column.not_null && fields[pair.field].nullable);
    match nullable {
        // The server uses every matching index to find the row, so one of this kind is enough.
        Some(pair) if !found.any(|index| index.nulls_not_distinct) => {
            Err(CheckError::KeyNullable {
                column: pair.column.name.clone(),
                sql: format!("{sql} NULLS NOT DISTINCT"),
            })
        }
        _ => Ok(()),
    }
}

fn check_rights(relation: &Relation, pairs: &[Pair<'_>], keyed: bool) -> Result<(), CheckError> {
    for pair in pairs {
        let column = pair.column;
        let right = if !column.insert {
            "INSERT"
        } else if keyed && !pair.in_key && !column.update {
            "UPDATE"
        } else if keyed && !column.select {
            // The update reads `EXCLUDED.column`, for which the server asks `SELECT`.
            "SELECT"
        } else {
            continue;
        };
        return Err(CheckError::Right {
            right,
            on: format!(
                "the column {} of {}",
                PostgreSql.quote(&column.name),
                relation.quoted()
            ),
        });
    }
    Ok(())
}

async fn table_right(
    session: &mut dyn Transactions,
    oid: &str,
    relation: &Relation,
    right: &'static str,
) -> Result<(), CheckError> {
    let rows = session.ask(TABLE_RIGHT, &[Some(oid), Some(right)]).await?;
    let row = rows.first().ok_or(CheckError::Answer)?;
    if flag(row, 0)? {
        Ok(())
    } else {
        Err(CheckError::Right {
            right,
            on: relation.quoted(),
        })
    }
}

/// Whether the plan shows one row per key.
///
/// `unique` are the sets of result columns no two rows agree in. In update mode the key must be
/// such a set itself: with a wider one, a changed row would be a new row of the target and the old
/// one would stay.
///
/// # Errors
/// [`CheckError::KeyUnproven`] unless `allow_unproven` is set.
pub fn prove_key(
    unique: &[Vec<usize>],
    key: &[usize],
    fields: &[Field],
    update: bool,
    allow_unproven: bool,
) -> Result<bool, CheckError> {
    let proven = unique.iter().any(|set| {
        set.iter().all(|column| key.contains(column))
            && (!update || key.iter().all(|column| set.contains(column)))
    });
    if proven || allow_unproven {
        return Ok(proven);
    }
    let sets: Vec<String> = unique
        .iter()
        .filter(|set| !set.is_empty())
        .map(|set| {
            let names: Vec<&str> = set
                .iter()
                .filter_map(|column| fields.get(*column))
                .map(|field| field.name.as_str())
                .collect();
            format!("({})", names.join(", "))
        })
        .collect();
    let hint = if sets.is_empty() {
        String::new()
    } else {
        format!(" (it is unique by {})", sets.join(" or "))
    };
    Err(CheckError::KeyUnproven { hint })
}

/// Finds the mark table, creates it if there is none, and checks it. Gives its quoted name.
///
/// The session is outside a transaction, before and after.
///
/// # Errors
/// [`CheckError`].
pub async fn mark_table(
    session: &mut dyn Transactions,
    limits: &Limits,
    target: &Relation,
    given: Option<&str>,
) -> Result<String, CheckError> {
    session.begin(limits).await?;
    let name = match given {
        None => quoted(&[&target.schema, mark::DEFAULT_TABLE]),
        Some(given) => {
            let rows = session.ask(NAME_PARTS, &[Some(given)]).await?;
            let parts: Vec<String> = rows
                .iter()
                .map(|row| text(row, 0).map(str::to_owned))
                .collect::<Result<_, _>>()?;
            if !(1..=2).contains(&parts.len()) {
                return Err(CheckError::NoTable(given.to_owned()));
            }
            quoted(&parts.iter().map(String::as_str).collect::<Vec<_>>())
        }
    };
    let mut found = relation(session, &name).await?;
    if found.is_none() {
        if let Err(error) = session.apply(&mark::create_text(&name), &[], &[]).await {
            match error.state() {
                // Another stream created it at the same time. Its transaction is over by now: the
                // server waited for it before it raised the error.
                Some("23505" | "42P07") => {
                    session.rollback().await?;
                    session.begin(limits).await?;
                }
                Some("42501") => {
                    session.rollback().await?;
                    session.begin(limits).await?;
                    let reason = "does not exist, and the user may not create it";
                    return Err(refused_mark(session, &name, reason).await?);
                }
                _ => return Err(error.into()),
            }
        }
        found = relation(session, &name).await?;
    }
    let found = found.ok_or_else(|| CheckError::NoTable(name.clone()))?;
    if found.oid == target.oid {
        return Err(CheckError::MarkIsTarget);
    }
    if let Some(reason) = mark_fault(session, &found).await? {
        return Err(refused_mark(session, &found.quoted(), &reason).await?);
    }
    session.commit().await.map_err(|error| match error {
        // Unknown is as good as failed here: the next start looks again.
        CommitError::RolledBack(error) | CommitError::Unknown(error) => error,
    })?;
    Ok(found.quoted())
}

/// What is wrong with a mark table, if anything is.
async fn mark_fault(
    session: &mut dyn Transactions,
    found: &Relation,
) -> Result<Option<String>, CheckError> {
    if found.kind != "r" {
        return Ok(Some("is not an ordinary table".to_owned()));
    }
    if found.persistence != "p" {
        // The server empties an unlogged table after a crash, and keeps the target's rows.
        return Ok(Some("is unlogged or temporary".to_owned()));
    }
    let oid = found.oid.to_string();
    let catalog = columns(session, &oid).await?;
    for (name, sql_type) in mark::COLUMNS {
        let Some(column) = catalog.iter().find(|column| column.name == name) else {
            return Ok(Some(format!("has no column {name}")));
        };
        if column.target.text != sql_type {
            return Ok(Some(format!(
                "has the column {name} of another type than {sql_type}"
            )));
        }
        let right = [
            (column.select, "SELECT"),
            (column.insert, "INSERT"),
            (column.update, "UPDATE"),
        ];
        if let Some((_, right)) = right.iter().find(|(has, _)| !has) {
            return Ok(Some(format!("does not give the user the {right} right")));
        }
    }
    if catalog.len() != mark::COLUMNS.len() {
        return Ok(Some(
            "has columns that a mark table does not have".to_owned(),
        ));
    }
    let indexes = unique_indexes(session, &oid).await?;
    let on_key: Vec<&UniqueIndex> = indexes
        .iter()
        .filter(|index| {
            let mut columns: Vec<&str> = index.columns.iter().map(String::as_str).collect();
            columns.sort_unstable();
            columns == ["scope", "sink_id"]
        })
        .collect();
    let keyed = on_key.iter().any(|index| index.immediate);
    if keyed && on_key.iter().any(|index| !index.immediate) {
        return Ok(Some("has a deferrable constraint on its key".to_owned()));
    }
    let not_null = catalog
        .iter()
        .filter(|column| matches!(column.name.as_str(), "scope" | "sink_id"))
        .all(|column| column.not_null);
    Ok((!keyed || !not_null).then(|| "has no primary key on (scope, sink_id)".to_owned()))
}

async fn refused_mark(
    session: &mut dyn Transactions,
    table: &str,
    reason: &str,
) -> Result<CheckError, CheckError> {
    let rows = session.ask("SELECT current_user::text", &[]).await?;
    let user = text(rows.first().ok_or(CheckError::Answer)?, 0)?;
    Ok(CheckError::MarkTable {
        table: table.to_owned(),
        reason: reason.to_owned(),
        sql: format!(
            "{}; {}",
            mark::create_text(table),
            mark::grant_text(table, &PostgreSql.quote(user))
        ),
    })
}

fn quoted(parts: &[&str]) -> String {
    let parts: Vec<String> = parts.iter().map(|part| PostgreSql.quote(part)).collect();
    parts.join(".")
}

async fn relation(
    session: &mut dyn Transactions,
    name: &str,
) -> Result<Option<Relation>, CheckError> {
    let rows = session.ask(RELATION, &[Some(name)]).await?;
    let Some(row) = rows.first() else {
        return Ok(None);
    };
    Ok(Some(Relation {
        oid: text(row, 0)?.parse().map_err(|_| CheckError::Answer)?,
        schema: text(row, 1)?.to_owned(),
        name: text(row, 2)?.to_owned(),
        kind: text(row, 3)?.to_owned(),
        persistence: text(row, 4)?.to_owned(),
    }))
}

async fn columns(
    session: &mut dyn Transactions,
    oid: &str,
) -> Result<Vec<CatalogColumn>, CheckError> {
    let rows = session.ask(COLUMNS, &[Some(oid)]).await?;
    rows.iter()
        .map(|row| {
            Ok(CatalogColumn {
                name: text(row, 0)?.to_owned(),
                target: TargetType {
                    name: row.get(1).ok_or(CheckError::Answer)?.clone(),
                    modifier: text(row, 2)?.parse().map_err(|_| CheckError::Answer)?,
                    text: text(row, 3)?.to_owned(),
                },
                not_null: flag(row, 4)?,
                deterministic: flag(row, 5)?,
                computed: flag(row, 6)?,
                has_default: flag(row, 7)?,
                insert: flag(row, 8)?,
                update: flag(row, 9)?,
                select: flag(row, 10)?,
            })
        })
        .collect()
}

async fn unique_indexes(
    session: &mut dyn Transactions,
    oid: &str,
) -> Result<Vec<UniqueIndex>, CheckError> {
    let rows = session.ask(INDEXES, &[Some(oid)]).await?;
    let mut indexes: Vec<(&str, UniqueIndex)> = Vec::new();
    for row in &rows {
        let index = text(row, 0)?;
        let column = text(row, 1)?.to_owned();
        match indexes.last_mut() {
            Some((last, found)) if *last == index => {
                found.columns.push(column);
                found.deterministic &= flag(row, 3)?;
            }
            _ => indexes.push((
                index,
                UniqueIndex {
                    columns: vec![column],
                    nulls_not_distinct: flag(row, 2)?,
                    deterministic: flag(row, 3)?,
                    immediate: flag(row, 4)?,
                },
            )),
        }
    }
    Ok(indexes.into_iter().map(|(_, index)| index).collect())
}

fn text(row: &[Option<String>], position: usize) -> Result<&str, CheckError> {
    row.get(position)
        .and_then(Option::as_deref)
        .ok_or(CheckError::Answer)
}

fn flag(row: &[Option<String>], position: usize) -> Result<bool, CheckError> {
    match text(row, position)? {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(CheckError::Answer),
    }
}

#[cfg(test)]
#[path = "checks_tests.rs"]
pub(super) mod tests;
