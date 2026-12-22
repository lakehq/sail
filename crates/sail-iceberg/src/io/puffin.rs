// SPDX-License-Identifier: Apache-2.0

use datafusion_common::{DataFusionError, Result};

pub(crate) const PUFFIN_MAGIC: &[u8; 4] = b"PFA1";
pub(crate) const MAX_PUFFIN_STATS_BYTES: u64 = 32 * 1024 * 1024;

/// A replace preserves the parent's rows. Its parent ID remains authoritative
/// after expiration, but a missing intermediate snapshot breaks the proof.
pub(crate) fn is_replace_ancestor<'a>(
    file_id: i64,
    source_id: i64,
    snapshot: impl Fn(i64) -> Option<&'a crate::spec::Snapshot>,
) -> bool {
    let mut current = file_id;
    let mut visited = std::collections::HashSet::new();
    while current != source_id {
        if !visited.insert(current) {
            return false;
        }
        let Some(step) = snapshot(current) else {
            return false;
        };
        if step.summary().operation != crate::spec::snapshots::Operation::Replace {
            return false;
        }
        let Some(parent) = step.parent_snapshot_id() else {
            return false;
        };
        current = parent;
    }
    true
}

pub(crate) fn append_puffin_footer(
    bytes: &mut Vec<u8>,
    blobs: Vec<serde_json::Value>,
) -> Result<i64> {
    append_puffin_footer_with_properties(bytes, blobs, None)
}

pub(crate) fn append_puffin_footer_with_properties(
    bytes: &mut Vec<u8>,
    blobs: Vec<serde_json::Value>,
    properties: Option<serde_json::Map<String, serde_json::Value>>,
) -> Result<i64> {
    let mut footer_obj = serde_json::Map::new();
    footer_obj.insert("blobs".to_string(), serde_json::Value::Array(blobs));
    if let Some(props) = properties
        && !props.is_empty()
    {
        footer_obj.insert("properties".to_string(), serde_json::Value::Object(props));
    }
    let footer = serde_json::to_vec(&serde_json::Value::Object(footer_obj))
        .map_err(|error| DataFusionError::External(Box::new(error)))?;
    let footer_size = i32::try_from(footer.len()).map_err(|_| {
        datafusion_common::exec_datafusion_err!("Iceberg Puffin footer is too large")
    })?;
    bytes.extend_from_slice(PUFFIN_MAGIC);
    bytes.extend_from_slice(&footer);
    bytes.extend_from_slice(&footer_size.to_le_bytes());
    bytes.extend_from_slice(&[0; 4]);
    bytes.extend_from_slice(PUFFIN_MAGIC);
    Ok(i64::from(footer_size) + 16)
}

/// A blob descriptor from a Puffin footer together with its stored (still compressed) bytes.
pub(crate) type StoredPuffinBlob = (serde_json::Value, Vec<u8>);

/// Parsed Puffin file blobs and optional top-level footer properties without decoding blob payloads.
pub(crate) struct StoredPuffinFile {
    pub(crate) blobs: Vec<StoredPuffinBlob>,
    pub(crate) properties: Option<serde_json::Map<String, serde_json::Value>>,
}

/// Reads every blob and optional top-level footer properties of a Puffin file without decoding payloads.
pub(crate) fn read_puffin_file(bytes: &[u8]) -> Result<StoredPuffinFile> {
    let invalid =
        |reason: &str| datafusion_common::exec_datafusion_err!("Invalid Puffin file: {reason}");
    let trailer = bytes
        .len()
        .checked_sub(12)
        .filter(|_| bytes.starts_with(PUFFIN_MAGIC) && bytes.ends_with(PUFFIN_MAGIC))
        .ok_or_else(|| invalid("missing magic"))?;
    let (size, flags) = (
        &bytes[trailer..trailer + 4],
        &bytes[trailer + 4..trailer + 8],
    );
    if flags != [0; 4] {
        return Err(invalid("compressed footers are not supported"));
    }
    let size = i32::from_le_bytes([size[0], size[1], size[2], size[3]]);
    let start = usize::try_from(size)
        .ok()
        .and_then(|size| trailer.checked_sub(size))
        .filter(|start| bytes[..*start].ends_with(PUFFIN_MAGIC))
        .ok_or_else(|| invalid("bad footer size"))?;
    // Blobs sit between the magic of the file and the magic of the footer.
    let magic = PUFFIN_MAGIC.len();
    let body = bytes
        .get(magic..start - magic)
        .ok_or_else(|| invalid("bad footer size"))?;
    let mut footer: serde_json::Value = serde_json::from_slice(&bytes[start..trailer])
        .map_err(|error| DataFusionError::External(Box::new(error)))?;
    let properties = footer
        .get_mut("properties")
        .and_then(serde_json::Value::as_object_mut)
        .map(std::mem::take)
        .filter(|props| !props.is_empty());
    let Some(serde_json::Value::Array(blobs)) =
        footer.get_mut("blobs").map(serde_json::Value::take)
    else {
        return Err(invalid("missing blobs"));
    };
    let blobs = blobs
        .into_iter()
        .map(|blob| {
            let position = |key: &str| blob[key].as_u64().and_then(|v| usize::try_from(v).ok());
            let payload = position("offset")
                .zip(position("length"))
                .and_then(|(offset, length)| {
                    let offset = offset.checked_sub(magic)?;
                    body.get(offset..offset.checked_add(length)?)
                })
                .ok_or_else(|| invalid("blob out of bounds"))?
                .to_vec();
            Ok((blob, payload))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(StoredPuffinFile { blobs, properties })
}

/// Reads every blob of a Puffin file without decoding the payloads.
pub(crate) fn read_puffin_blobs(bytes: &[u8]) -> Result<Vec<StoredPuffinBlob>> {
    Ok(read_puffin_file(bytes)?.blobs)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_back_blobs_and_rejects_corrupt_files() -> Result<()> {
        let mut bytes = PUFFIN_MAGIC.to_vec();
        bytes.extend_from_slice(b"payload");
        let blob = serde_json::json!({"type": "custom-v1", "offset": 4, "length": 7});
        append_puffin_footer(&mut bytes, vec![blob.clone()])?;
        assert_eq!(
            read_puffin_blobs(&bytes)?,
            vec![(blob.clone(), b"payload".to_vec())]
        );

        let mut props = serde_json::Map::new();
        props.insert("created-by".into(), "Apache Iceberg 1.12.0".into());
        let mut with_props = PUFFIN_MAGIC.to_vec();
        with_props.extend_from_slice(b"payload");
        append_puffin_footer_with_properties(
            &mut with_props,
            vec![blob.clone()],
            Some(props.clone()),
        )?;
        let parsed = read_puffin_file(&with_props)?;
        assert_eq!(parsed.blobs, vec![(blob, b"payload".to_vec())]);
        assert_eq!(parsed.properties, Some(props));

        assert!(read_puffin_blobs(&bytes[1..]).is_err());
        assert!(read_puffin_blobs(b"PFA1").is_err());
        // Past the end, over the leading magic, over the footer magic, and inside the footer.
        for (offset, length) in [(4, 7000), (0, 4), (4, 8), (15, 2)] {
            let mut bytes = PUFFIN_MAGIC.to_vec();
            bytes.extend_from_slice(b"payload");
            let blob = serde_json::json!({"type": "custom-v1", "offset": offset, "length": length});
            append_puffin_footer(&mut bytes, vec![blob])?;
            assert!(read_puffin_blobs(&bytes).is_err());
        }
        Ok(())
    }
}
