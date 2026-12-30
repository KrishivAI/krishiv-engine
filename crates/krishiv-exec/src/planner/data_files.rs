// SPDX-License-Identifier: Apache-2.0
//! The data files of one table version with the deletes that apply to each: what an index over a
//! table compares to tell the files it covers from the ones it does not.

use krishiv_io::FileRef;

/// The data files a scan of an opened table reads, from metadata the table already holds.
#[derive(Debug, Clone)]
pub struct DataFiles {
    /// The table version the files belong to: an Iceberg snapshot id or a Delta version.
    pub version: String,
    /// The files, in the table's own order.
    pub files: Vec<DataFileIdentity>,
    /// Each top-level column's name and the table format's own id of it, which a rename keeps and
    /// a new column of an old name does not get. A table without such ids gives the name.
    pub columns: Vec<(String, String)>,
}

/// One data file and its deletes.
#[derive(Debug, Clone)]
pub struct DataFileIdentity {
    /// The file's name in its table, for what is stored about the file. A table format that names
    /// files relative to the table gives that name, which stays when the table moves.
    pub name: String,
    /// The file.
    pub file: FileRef,
    /// The bytes a scan's [`ROW_FILE_COLUMN`](crate::ROW_FILE_COLUMN) holds for the file's rows:
    /// an encoded [`RowFile`](krishiv_io::RowFile). The scan of a row-level statement names a
    /// Delta file by its path in the log instead.
    pub row_file: Vec<u8>,
    /// Text naming every delete applied to the file; empty when none is. Two versions of a table
    /// with the same text for a file return the same rows of it. The reverse does not hold: a
    /// text may change while the rows stay, so a difference only means "read the file again".
    pub deletes: String,
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use crate::ScanPushdown;
    use crate::planner::TableProvider;

    #[derive(Debug)]
    struct Plain;

    impl TableProvider for Plain {
        fn scan(&self) -> crate::Result<Arc<dyn ScanPushdown>> {
            unreachable!("the files are asked of the metadata, not of a scan")
        }
    }

    #[test]
    fn a_provider_without_versioned_files_names_none() {
        assert!(Plain.data_files().unwrap().is_none());
    }
}
