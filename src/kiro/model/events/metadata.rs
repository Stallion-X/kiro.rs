use serde::Deserialize;

use crate::kiro::parser::error::ParseResult;
use crate::kiro::parser::frame::Frame;

use super::base::EventPayload;

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MetadataEvent {
    #[serde(default)]
    pub stop_reason: Option<String>,
    #[serde(default)]
    pub stop_details: Option<MetadataStopDetails>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MetadataStopDetails {
    pub refusal: Option<MetadataRefusal>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MetadataRefusal {
    pub category: Option<String>,
    pub explanation: Option<String>,
}

impl MetadataEvent {
    pub fn refusal_error(&self) -> Option<String> {
        if self.stop_reason.as_deref() != Some("CONTENT_FILTERED") {
            return None;
        }
        let refusal = self
            .stop_details
            .as_ref()
            .and_then(|details| details.refusal.as_ref());
        let category = refusal
            .and_then(|refusal| refusal.category.as_deref())
            .unwrap_or("UNKNOWN");
        let explanation = refusal
            .and_then(|refusal| refusal.explanation.as_deref())
            .unwrap_or("The selected model cannot continue this conversation.");
        Some(format!(
            "Kiro request refused (CONTENT_FILTERED/{category}): {explanation}"
        ))
    }
}

impl EventPayload for MetadataEvent {
    fn from_frame(frame: &Frame) -> ParseResult<Self> {
        frame.payload_as_json()
    }
}
