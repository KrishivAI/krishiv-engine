// SPDX-License-Identifier: Apache-2.0
//! Session methods on its temporary views and its relation cache.

use super::*;

impl Session {
    /// The temporary tables and views, by name as registered.
    ///
    /// ```
    /// # let session = krishiv_session::Session::new()?;
    /// assert!(session.temp_table_names().is_empty());
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn temp_table_names(&self) -> Vec<String> {
        self.state.catalog.names()
    }

    /// Drops the temporary table or view `name`; whether it existed
    /// (Spark's `spark.catalog.dropTempView`). Dropping a view also
    /// removes the snapshot pins it owned that no other live view still
    /// owns. Hidden snapshot names never exist for this call.
    ///
    /// ```
    /// # let session = krishiv_session::Session::new()?;
    /// assert!(!session.drop_temp_view("t"));
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use = "whether the view existed"]
    pub fn drop_temp_view(&self, name: &str) -> bool {
        // ON-E1: a read-only session drops nothing. There is no error to give, so the refusal is
        // audited and the answer is `false` (servers refuse the call before it reaches here).
        if self.state.mode.restricted() {
            let _refused = self.refuse_read_only(krishiv_sql::StatementClass::Ddl);
            return false;
        }
        if is_global_key(name) || crate::python_sources::is_python_source_name(name) {
            return false;
        }
        let case_sensitive = self.query_env().analysis.conf.case_sensitive;
        let dropped = self.state.catalog.drop_table(name, case_sensitive);
        self.state.cache.forget_view(name, case_sensitive);
        dropped
    }

    /// Drops every cached relation (Spark's `CLEAR CACHE` and
    /// `spark.catalog.clearCache`): later actions run uncached, and the
    /// `relation_cache` pool returns to baseline.
    ///
    /// ```
    /// # let session = krishiv_session::Session::new()?;
    /// session.clear_cache();
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn clear_cache(&self) {
        self.state.cache.clear();
        // The key counts' answers (design P2b A5 (d)) are counted again.
        self.state.io.key_facts().clear();
    }

    /// Drops the cached relations reading the table `name` (Spark's
    /// `UNCACHE TABLE`): later actions over it run uncached.
    ///
    /// ```
    /// # let session = krishiv_session::Session::new()?;
    /// session.uncache_table("t");
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn uncache_table(&self, name: &str) {
        self.forget_cached_relation(name);
    }

    /// Drops the cached relations reading the table `name` (Spark's
    /// `REFRESH TABLE`): the next action reads the table again. Unlike
    /// `CLEAR CACHE`, other tables' entries survive.
    ///
    /// ```
    /// # let session = krishiv_session::Session::new()?;
    /// session.refresh_table("t");
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn refresh_table(&self, name: &str) {
        self.state.cache.invalidate_table(name);
        // The key facts are keyed by file version, not by table: every one
        // is counted again (a file rewritten in place within the store's
        // modification-time resolution keeps its version).
        self.state.io.key_facts().clear();
    }

    /// Drops the cached relations reading files by path (Spark's
    /// `REFRESH path`): the next action lists the files again. The engine
    /// also calls this after its own file writes (`df.write ...`), whose
    /// target may be a cached path; an external change to a cached path is
    /// deliberately invisible and drops nothing.
    ///
    /// ```
    /// # let session = krishiv_session::Session::new()?;
    /// session.refresh_files();
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn refresh_files(&self) {
        self.state.cache.invalidate_files();
    }

    /// Bytes the relation cache holds now (the `relation_cache` pool's
    /// reservation): what `unpersist` and the invalidation calls above
    /// return to baseline.
    ///
    /// ```
    /// # let session = krishiv_session::Session::new()?;
    /// assert_eq!(session.cache_reserved(), 0);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn cache_reserved(&self) -> usize {
        self.state.cache.reserved()
    }
}
