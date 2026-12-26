// SPDX-License-Identifier: Apache-2.0
//! The statements of extension packages (ADR 0064; a Krishiv extension, open Spark has no such grammar):
//!
//! ```text
//! [FORCE] INSTALL <name> [FROM { CORE | COMMUNITY | '<path or URL>' }] [VERSION '<version>']
//! LOAD [EXTENSION] { <name> | '<path>' }
//! SHOW EXTENSIONS
//! ```
//!
//! No Spark statement starts with `INSTALL` or `FORCE`, and `SHOW EXTENSIONS` is taken only when nothing
//! follows, so nothing Spark parses changes. `LOAD DATA` stays Spark's: an extension named `data` is loaded with
//! `LOAD EXTENSION data`. Which sources work is the session's question.

use super::{PR, Parser};
use crate::ast::{
    ExtensionSource, InstallExtension, LoadExtension, LoadTarget, ShowExtensions, Statement,
};
use crate::lexer::Sym;

impl Parser<'_> {
    /// Whether the statement at the cursor is `[FORCE] INSTALL <name> ..`, `LOAD ..` (but not `LOAD DATA`)
    /// or `SHOW EXTENSIONS`.
    pub(super) fn at_extensions(&self) -> bool {
        // `install: BEGIN ..` is a label.
        (self.kw_at(0, "INSTALL") && !self.sym_at(1, Sym::Colon))
            || (self.kw_at(0, "FORCE") && self.kw_at(1, "INSTALL"))
            || (self.kw_at(0, "LOAD")
                && !self.kw_at(1, "DATA")
                && self.tok(1).is_some()
                && !self.sym_at(1, Sym::Colon)
                && !self.sym_at(1, Sym::Semi))
            || (self.kw_at(0, "SHOW")
                && self.kw_at(1, "EXTENSIONS")
                && (self.tok(2).is_none() || self.sym_at(2, Sym::Semi)))
    }

    /// An `INSTALL`, `LOAD` or `SHOW EXTENSIONS` statement (see the module docs).
    pub(super) fn extensions_command(&mut self) -> PR<Statement> {
        self.nested(|p| {
            let start = p.start();
            if p.eat_kw("SHOW") {
                p.expect_kw("EXTENSIONS")?;
                let span = p.span_from(start);
                p.command_end()?;
                return Ok(Statement::ShowExtensions(ShowExtensions { span }));
            }
            if p.eat_kw("LOAD") {
                p.eat_kw("EXTENSION");
                let target = match p.string_lit() {
                    Some(path) => LoadTarget::Path(path),
                    None => LoadTarget::Name(p.any_ident()?.value),
                };
                let span = p.span_from(start);
                p.command_end()?;
                return Ok(Statement::LoadExtension(LoadExtension { target, span }));
            }
            let force = p.eat_kw("FORCE");
            p.expect_kw("INSTALL")?;
            let name = p.any_ident()?.value;
            let source = if !p.eat_kw("FROM") {
                None
            } else if p.eat_kw("CORE") {
                Some(ExtensionSource::Core)
            } else if p.eat_kw("COMMUNITY") {
                Some(ExtensionSource::Community)
            } else {
                match p.string_lit() {
                    Some(location) => Some(ExtensionSource::Location(location)),
                    None => return p.fail(),
                }
            };
            let version = if p.eat_kw("VERSION") {
                match p.string_lit() {
                    Some(version) => Some(version),
                    None => return p.fail(),
                }
            } else {
                None
            };
            let span = p.span_from(start);
            p.command_end()?;
            Ok(Statement::InstallExtension(InstallExtension {
                name,
                source,
                version,
                force,
                span,
            }))
        })
    }
}
