// SPDX-License-Identifier: Apache-2.0
//! What the marker at a pipeline's storage says (design 0.4-M4 §5, "The marker").
//!
//! It names the catalog and the pipeline: a caller that chooses the pipeline's id may choose the same one in two
//! catalogs, and only one of them may own the location.

use serde::{Deserialize, Serialize};

const FORMAT: &str = "krishiv.pipeline-marker";
const VERSION: u32 = 1;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Marker {
    format: String,
    version: u32,
    catalog_id: String,
    pipeline_id: String,
}

/// The marker of `pipeline_id` in the catalog `catalog_id`. The same bytes each time: a run compares them.
pub(super) fn content(catalog_id: &str, pipeline_id: &str) -> Vec<u8> {
    let marker = Marker {
        format: FORMAT.to_owned(),
        version: VERSION,
        catalog_id: catalog_id.to_owned(),
        pipeline_id: pipeline_id.to_owned(),
    };
    // Four plain fields always serialize; an empty marker would only be refused later.
    serde_json::to_vec(&marker).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_marker_names_its_catalog_and_its_pipeline() {
        assert_eq!(
            String::from_utf8(content("c1", "p1")).unwrap(),
            r#"{"format":"krishiv.pipeline-marker","version":1,"catalog_id":"c1","pipeline_id":"p1"}"#
        );
        assert_ne!(content("c1", "p1"), content("c2", "p1"));
    }
}
