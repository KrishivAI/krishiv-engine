// SPDX-License-Identifier: Apache-2.0
//! The messages of `proto/krishiv/ingest/v1/ingest.proto` (push ingest over `DoPut`), written by
//! hand: the crate has no build script. A test compares them with the file.

/// The type URL of [`OpenStream`] in the descriptor's `Any`.
pub(crate) const OPEN_STREAM_TYPE_URL: &str = "type.googleapis.com/krishiv.ingest.v1.OpenStream";

/// The command that opens a push stream.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub(crate) struct OpenStream {
    #[prost(string, optional, tag = "1")]
    pub(crate) catalog: Option<String>,
    #[prost(string, optional, tag = "2")]
    pub(crate) schema: Option<String>,
    #[prost(string, tag = "3")]
    pub(crate) table: String,
    #[prost(string, tag = "4")]
    pub(crate) stream_id: String,
    #[prost(enumeration = "Start", tag = "5")]
    pub(crate) start: i32,
    #[prost(uint32, optional, tag = "6")]
    pub(crate) linger_ms: Option<u32>,
}

/// Whether the client has sent rows of the stream before.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub(crate) enum Start {
    Unspecified = 0,
    New = 1,
    Resume = 2,
}

/// The offsets a record batch covers: `(prev, last]`.
#[derive(Clone, Copy, PartialEq, Eq, prost::Message)]
pub(crate) struct BatchOffsets {
    #[prost(int64, optional, tag = "1")]
    pub(crate) prev: Option<i64>,
    #[prost(int64, tag = "2")]
    pub(crate) last: i64,
}

/// One answer of the server.
#[derive(Clone, Copy, PartialEq, Eq, prost::Message)]
pub(crate) struct StreamAnswer {
    #[prost(oneof = "Answer", tags = "1, 2")]
    pub(crate) answer: Option<Answer>,
}

/// What a [`StreamAnswer`] says.
#[derive(Clone, Copy, PartialEq, Eq, prost::Oneof)]
pub(crate) enum Answer {
    #[prost(message, tag = "1")]
    Opened(Opened),
    #[prost(message, tag = "2")]
    Committed(Committed),
}

/// The stream is open.
#[derive(Clone, Copy, PartialEq, Eq, prost::Message)]
pub(crate) struct Opened {
    #[prost(int64, optional, tag = "1")]
    pub(crate) committed: Option<i64>,
    #[prost(uint32, tag = "2")]
    pub(crate) linger_ms: u32,
    #[prost(uint64, tag = "3")]
    pub(crate) max_staged_bytes: u64,
    #[prost(uint32, tag = "4")]
    pub(crate) idle_timeout_ms: u32,
}

/// One table commit.
#[derive(Clone, Copy, PartialEq, Eq, prost::Message)]
pub(crate) struct Committed {
    #[prost(int64, tag = "1")]
    pub(crate) offset: i64,
    #[prost(uint64, tag = "2")]
    pub(crate) rows: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    const PROTO: &str = include_str!("../../../proto/krishiv/ingest/v1/ingest.proto");

    /// `(block, declaration, number)` of every field and enum value of the file.
    fn declared() -> Vec<(String, String, u32)> {
        let mut blocks: Vec<String> = Vec::new();
        let mut found = Vec::new();
        for line in PROTO.lines().map(str::trim) {
            if line.starts_with("//") {
                continue;
            }
            if let Some(head) = line.strip_suffix('{') {
                blocks.push(head.trim().to_owned());
            } else if line == "}" {
                blocks.pop();
            } else if let (Some(block), Some((name, number))) = (
                blocks.last(),
                line.strip_suffix(';').and_then(|l| l.split_once(" = ")),
            ) {
                found.push((block.clone(), name.to_owned(), number.parse().unwrap()));
            }
        }
        found
    }

    /// The first field number and wire type `message` encodes: it has exactly one field set.
    fn key(message: &impl prost::Message) -> (u32, u8) {
        let bytes = message.encode_to_vec();
        (u32::from(bytes[0] >> 3), bytes[0] & 7)
    }

    #[test]
    fn the_messages_are_those_of_the_proto_file() {
        const VARINT: u8 = 0;
        const LEN: u8 = 2;
        let one = || Some("x".to_owned());
        let answer = |answer| StreamAnswer {
            answer: Some(answer),
        };
        let open = OpenStream::default;
        let opened = Opened::default;
        let fields = [
            (
                "message OpenStream",
                "optional string catalog",
                key(&OpenStream {
                    catalog: one(),
                    ..open()
                }),
                (1, LEN),
            ),
            (
                "message OpenStream",
                "optional string schema",
                key(&OpenStream {
                    schema: one(),
                    ..open()
                }),
                (2, LEN),
            ),
            (
                "message OpenStream",
                "string table",
                key(&OpenStream {
                    table: "x".to_owned(),
                    ..open()
                }),
                (3, LEN),
            ),
            (
                "message OpenStream",
                "string stream_id",
                key(&OpenStream {
                    stream_id: "x".to_owned(),
                    ..open()
                }),
                (4, LEN),
            ),
            (
                "message OpenStream",
                "Start start",
                key(&OpenStream { start: 1, ..open() }),
                (5, VARINT),
            ),
            (
                "message OpenStream",
                "optional uint32 linger_ms",
                key(&OpenStream {
                    linger_ms: Some(0),
                    ..open()
                }),
                (6, VARINT),
            ),
            (
                "enum Start",
                "START_UNSPECIFIED",
                (Start::Unspecified as u32, VARINT),
                (0, VARINT),
            ),
            (
                "enum Start",
                "START_NEW",
                (Start::New as u32, VARINT),
                (1, VARINT),
            ),
            (
                "enum Start",
                "START_RESUME",
                (Start::Resume as u32, VARINT),
                (2, VARINT),
            ),
            (
                "message BatchOffsets",
                "optional int64 prev",
                key(&BatchOffsets {
                    prev: Some(0),
                    last: 0,
                }),
                (1, VARINT),
            ),
            (
                "message BatchOffsets",
                "int64 last",
                key(&BatchOffsets {
                    prev: None,
                    last: 1,
                }),
                (2, VARINT),
            ),
            (
                "oneof answer",
                "Opened opened",
                key(&answer(Answer::Opened(opened()))),
                (1, LEN),
            ),
            (
                "oneof answer",
                "Committed committed",
                key(&answer(Answer::Committed(Committed::default()))),
                (2, LEN),
            ),
            (
                "message Opened",
                "optional int64 committed",
                key(&Opened {
                    committed: Some(0),
                    ..opened()
                }),
                (1, VARINT),
            ),
            (
                "message Opened",
                "uint32 linger_ms",
                key(&Opened {
                    linger_ms: 1,
                    ..opened()
                }),
                (2, VARINT),
            ),
            (
                "message Opened",
                "uint64 max_staged_bytes",
                key(&Opened {
                    max_staged_bytes: 1,
                    ..opened()
                }),
                (3, VARINT),
            ),
            (
                "message Opened",
                "uint32 idle_timeout_ms",
                key(&Opened {
                    idle_timeout_ms: 1,
                    ..opened()
                }),
                (4, VARINT),
            ),
            (
                "message Committed",
                "int64 offset",
                key(&Committed { offset: 1, rows: 0 }),
                (1, VARINT),
            ),
            (
                "message Committed",
                "uint64 rows",
                key(&Committed { offset: 0, rows: 1 }),
                (2, VARINT),
            ),
        ];
        let mut expected = Vec::new();
        for (block, name, encoded, (number, wire)) in fields {
            assert_eq!(encoded, (number, wire), "{block}: {name}");
            expected.push((block.to_owned(), name.to_owned(), number));
        }
        assert_eq!(declared(), expected);
        assert!(PROTO.contains("\npackage krishiv.ingest.v1;\n"));
        assert!(OPEN_STREAM_TYPE_URL.ends_with("/krishiv.ingest.v1.OpenStream"));
    }
}
