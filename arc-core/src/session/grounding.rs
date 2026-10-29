use serde_json::Value;

#[derive(Default)]
pub(super) struct TurnGrounding {
    chars: u64,
    bytes: u64,
    metadata: Option<Value>,
}

impl TurnGrounding {
    pub(super) fn append(&mut self, text: &str, grounding: Option<&str>) {
        if let Some(Value::Object(mut incoming)) =
            grounding.and_then(|json| serde_json::from_str(json).ok())
        {
            if let Some(annotations) = incoming
                .get_mut("annotations")
                .and_then(Value::as_array_mut)
            {
                for annotation in annotations {
                    shift(annotation, &["start_index", "end_index"], self.chars);
                }
            }
            let chunk_offset = self
                .metadata
                .as_ref()
                .and_then(|value| value["groundingChunks"].as_array())
                .map_or(0, |chunks| chunks.len() as u64);
            if let Some(supports) = incoming
                .get_mut("groundingSupports")
                .and_then(Value::as_array_mut)
            {
                for support in supports {
                    if let Some(segment) = support.get_mut("segment") {
                        shift(segment, &["startIndex", "endIndex"], self.bytes);
                    }
                    if let Some(indices) = support
                        .get_mut("groundingChunkIndices")
                        .and_then(Value::as_array_mut)
                    {
                        for index in indices {
                            if let Some(number) = index.as_u64() {
                                *index = number
                                    .checked_add(chunk_offset)
                                    .map_or(Value::Null, Value::from);
                            }
                        }
                    }
                }
            }
            let combined = self
                .metadata
                .get_or_insert_with(|| Value::Object(serde_json::Map::default()))
                .as_object_mut()
                .expect("grounding is an object");
            for (key, value) in incoming {
                if matches!(
                    key.as_str(),
                    "annotations" | "groundingChunks" | "groundingSupports" | "webSearchQueries"
                ) {
                    if let Some(Value::Array(previous)) = combined.get_mut(&key) {
                        if let Value::Array(next) = value {
                            previous.extend(next);
                        }
                        continue;
                    }
                }
                combined.insert(key, value);
            }
        }
        self.chars += text.chars().count() as u64;
        self.bytes += text.len() as u64;
    }

    pub(super) fn json(&self) -> String {
        self.metadata
            .as_ref()
            .map_or_else(String::new, Value::to_string)
    }

    pub(super) fn is_grounded(&self) -> bool {
        self.metadata.is_some()
    }
}

fn shift(value: &mut Value, keys: &[&str], offset: u64) {
    for key in keys {
        if let Some(position) = value.get_mut(*key) {
            if let Some(number) = position.as_u64() {
                if let Some(shifted) = number.checked_add(offset) {
                    *position = shifted.into();
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn codex_spans_cover_all_text_but_keep_distinct_references() {
        let mut turn = TurnGrounding::default();
        turn.append("α🙂", None);
        let annotation = json!({
            "annotations": [{
                "type": "url_citation", "url": "https://example.test/",
                "start_index": 0, "end_index": 1
            }]
        })
        .to_string();
        turn.append("A", Some(&annotation));
        turn.append("B", Some(&annotation));
        let combined: Value = serde_json::from_str(&turn.json()).unwrap();
        assert_eq!(combined["annotations"].as_array().unwrap().len(), 2);
        assert_eq!(combined["annotations"][0]["start_index"], 2);
        assert_eq!(combined["annotations"][0]["end_index"], 3);
        assert_eq!(combined["annotations"][1]["start_index"], 3);
        assert_eq!(combined["annotations"][1]["end_index"], 4);
        assert_eq!(
            serde_json::from_str::<Value>(&annotation).unwrap()["annotations"][0]["start_index"],
            0
        );
    }

    #[test]
    fn gemini_supports_shift_by_bytes_and_keep_their_own_chunk_indices() {
        let mut turn = TurnGrounding::default();
        turn.append("α🙂", None);
        let metadata = json!({
            "groundingChunks": [{"web": {"uri": "https://example.test/", "title": "A"}}],
            "groundingSupports": [{
                "segment": {"startIndex": 0, "endIndex": 1, "text": "A"},
                "groundingChunkIndices": [0]
            }],
            "webSearchQueries": ["example"]
        })
        .to_string();
        turn.append("A", Some(&metadata));
        turn.append("A", Some(&metadata));
        let combined: Value = serde_json::from_str(&turn.json()).unwrap();
        assert_eq!(combined["groundingSupports"][0]["segment"]["startIndex"], 6);
        assert_eq!(combined["groundingSupports"][0]["segment"]["endIndex"], 7);
        assert_eq!(combined["groundingSupports"][1]["segment"]["startIndex"], 7);
        assert_eq!(combined["groundingSupports"][1]["segment"]["endIndex"], 8);
        assert_eq!(
            combined["groundingSupports"][0]["groundingChunkIndices"],
            json!([0])
        );
        assert_eq!(
            combined["groundingSupports"][1]["groundingChunkIndices"],
            json!([1])
        );
    }

    #[test]
    fn absent_or_malformed_grounding_does_not_claim_sources() {
        let mut turn = TurnGrounding::default();
        turn.append("A", None);
        turn.append("B", Some("not json"));
        turn.append("C", Some("[]"));
        assert!(turn.json().is_empty());
    }
}
