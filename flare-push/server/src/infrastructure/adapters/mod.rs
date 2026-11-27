//! 出站 wire 的转换。

mod push_payload_codec;

pub use push_payload_codec::GatewayPushPayloadCodec;
#[cfg(test)]
pub use push_payload_codec::fixtures;
