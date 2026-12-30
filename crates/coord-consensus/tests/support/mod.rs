//! What more than one test binary uses.
use coord_consensus::ProtocolMessage;

/// Every kind of TIP-0003's messages, from their frozen bytes.
pub fn frame_messages() -> Vec<ProtocolMessage> {
    let kept: std::collections::BTreeMap<String, String> =
        serde_json::from_str(include_str!("../../fixtures/frame_formats.json")).unwrap();
    kept.iter()
        .filter(|(name, _)| name.starts_with("message/"))
        .map(|(_, hex)| {
            let bytes: Vec<u8> = (0..hex.len() / 2)
                .map(|i| u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).unwrap())
                .collect();
            ProtocolMessage::decode(&bytes).unwrap()
        })
        .collect()
}
