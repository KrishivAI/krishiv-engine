// SPDX-License-Identifier: Apache-2.0
//! What the marker at a pipeline's storage says (design 0.4-M4 §5, "The marker").
//!
//! With a durable pipeline catalog it names the catalog and the pipeline, so that a catalog knows its own markers after
//! a restart. A catalog in memory has no lasting id: its marker is the bare pipeline id, and another one says nothing.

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

/// The marker of `pipeline_id` in the durable catalog `catalog_id`, `None` for a catalog in memory. The same bytes each
/// time: a run compares them.
pub(super) fn content(catalog_id: Option<&str>, pipeline_id: &str) -> Vec<u8> {
    let Some(catalog_id) = catalog_id else {
        return pipeline_id.as_bytes().to_vec();
    };
    let marker = Marker {
        format: FORMAT.to_owned(),
        version: VERSION,
        catalog_id: catalog_id.to_owned(),
        pipeline_id: pipeline_id.to_owned(),
    };
    // Four plain fields always serialize; an empty marker would only be refused later.
    serde_json::to_vec(&marker).unwrap_or_default()
}

/// The pipeline that `content` names, when the durable catalog `catalog_id` wrote it. `None` for every other marker.
pub(super) fn pipeline_of(content: &[u8], catalog_id: Option<&str>) -> Option<String> {
    let marker: Marker = serde_json::from_slice(content).ok()?;
    let own = marker.format == FORMAT
        && marker.version == VERSION
        && Some(marker.catalog_id.as_str()) == catalog_id;
    own.then_some(marker.pipeline_id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_marker_names_its_pipeline_only_to_its_own_catalog() {
        let durable = content(Some("c1"), "p1");
        assert_eq!(
            String::from_utf8(durable.clone()).unwrap(),
            r#"{"format":"krishiv.pipeline-marker","version":1,"catalog_id":"c1","pipeline_id":"p1"}"#
        );
        assert_eq!(pipeline_of(&durable, Some("c1")).as_deref(), Some("p1"));
        assert_eq!(pipeline_of(&durable, Some("c2")), None);
        assert_eq!(pipeline_of(&durable, None), None);

        let memory = content(None, "p1");
        assert_eq!(memory, b"p1");
        for catalog in [None, Some("c1")] {
            assert_eq!(pipeline_of(&memory, catalog), None);
        }
        let newer = String::from_utf8(durable).unwrap();
        let newer = newer.replace(r#""version":1"#, r#""version":2"#);
        assert_eq!(pipeline_of(newer.as_bytes(), Some("c1")), None);
    }
}
