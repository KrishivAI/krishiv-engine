// SPDX-License-Identifier: Apache-2.0
//! Compressed plans: Spark's bounded ZSTD decompression of a request's plan or command.

use std::io::Read;

use krishiv_common::error::{
    ConnectInvalidPlanInvalidEnum, ConnectInvalidPlanPlanSizeLargerThanMax, KrishivError,
};
use krishiv_connect::proto::v4_3 as pb;
use krishiv_connect::proto::v4_3::plan::OpType;
use krishiv_connect::wire;

use crate::operation::ExecuteLimits;

/// A compressed operation's bytes, decompressed off the async workers
/// (bounded by `maxPlanSize`); `None` for any other plan.
pub(super) async fn decompressed(
    plan: &pb::Plan,
    limits: &ExecuteLimits,
) -> Result<Option<Vec<u8>>, KrishivError> {
    Ok(match &plan.op_type {
        Some(OpType::CompressedOperation(c)) => {
            let c = (**c).clone();
            let max = limits.max_plan_size;
            Some(
                tokio::task::spawn_blocking(move || decompress(&c, max))
                    .await
                    .map_err(|e| -> KrishivError {
                        krishiv_common::error::InternalError {
                            message: format!("decompressing a plan: {e}"),
                        }
                        .into()
                    })??,
            )
        }
        _ => None,
    })
}

/// A decompressed `Command`, decoded through the bounded decoder as the `command` field (2) of a
/// `Plan`, which `wire` can start from.
pub(super) fn decode_command(bytes: &[u8]) -> Result<wire::Decoded<pb::Plan>, KrishivError> {
    let mut wrapped = Vec::with_capacity(bytes.len() + 11);
    prost::encoding::encode_key(2, prost::encoding::WireType::LengthDelimited, &mut wrapped);
    prost::encoding::encode_varint(bytes.len() as u64, &mut wrapped);
    wrapped.extend_from_slice(bytes);
    wire::decode_plan(&wrapped)
}

/// Spark's `PlanCompressionUtils.decompressBytesWithZstd`: the frame's
/// declared size is checked first, then the output is read through a bound,
/// so a small input that expands past `max` fails before `max` bytes are
/// held.
pub(super) fn decompress(
    c: &pb::plan::CompressedOperation,
    max: usize,
) -> Result<Vec<u8>, KrishivError> {
    if pb::CompressionCodec::try_from(c.compression_codec) != Ok(pb::CompressionCodec::Zstd) {
        let name = pb::CompressionCodec::try_from(c.compression_codec)
            .map_or("UNRECOGNIZED", |codec| codec.as_str_name());
        return Err(ConnectInvalidPlanInvalidEnum {
            full_name: "spark.connect.CompressionCodec".to_owned(),
            name: name.to_owned(),
            number: c.compression_codec.to_string(),
        }
        .into());
    }
    let too_large = |size: String| -> KrishivError {
        ConnectInvalidPlanPlanSizeLargerThanMax {
            plan_size: size,
            max_plan_size: max.to_string(),
        }
        .into()
    };
    if let Some(declared) = zstd::zstd_safe::get_frame_content_size(&c.data)
        .ok()
        .flatten()
        .filter(|d| *d > max as u64)
    {
        return Err(too_large(declared.to_string()));
    }
    let cannot_parse = |e: std::io::Error| -> KrishivError {
        krishiv_common::error::ConnectInvalidPlanCannotParse {
            error_msg: e.to_string(),
        }
        .into()
    };
    let decoder =
        zstd::stream::read::Decoder::with_buffer(c.data.as_slice()).map_err(cannot_parse)?;
    let mut out = Vec::new();
    // Spark's `BoundedInputStream` fires once `max` bytes were read and the
    // parser asks for more, so a plan of exactly `max` bytes is refused too.
    decoder
        .take(max as u64)
        .read_to_end(&mut out)
        .map_err(cannot_parse)?;
    if out.len() >= max {
        return Err(too_large("unknown".to_owned()));
    }
    Ok(out)
}
