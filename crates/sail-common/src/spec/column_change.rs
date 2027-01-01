// SPDX-License-Identifier: Apache-2.0

use super::DataType;
pub use crate::table::ColumnPosition;

pub type ColumnChange<T = DataType> = crate::table::ColumnChange<T>;

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    #[test]
    fn add_metadata_round_trips_and_maps_types() -> Result<(), Box<dyn std::error::Error>> {
        let change = ColumnChange::Add {
            path: vec!["u".into()],
            data_type: 16_u8,
            metadata: BTreeMap::from([("ARROW:extension:name".into(), "arrow.uuid".into())]),
            nullable: true,
            comment: Some("UUID column".into()),
            default: None,
            position: Some(ColumnPosition::First),
        };
        let json = serde_json::to_string(&change)?;
        assert_eq!(serde_json::from_str::<ColumnChange<u8>>(&json)?, change);
        let mapped = change
            .clone()
            .try_map_type(|ty| Ok::<_, !>(u16::from(ty)))?;
        assert_eq!(serde_json::to_value(mapped)?, serde_json::to_value(change)?);
        Ok(())
    }

    #[test]
    fn add_without_metadata_remains_serde_compatible() -> serde_json::Result<()> {
        let legacy = serde_json::json!({"Add": {
            "path": ["x"], "data_type": 16, "nullable": true,
            "comment": null, "default": null, "position": null
        }});
        let change: ColumnChange<u8> = serde_json::from_value(legacy.clone())?;
        assert_eq!(
            change,
            ColumnChange::Add {
                path: vec!["x".into()],
                data_type: 16,
                metadata: BTreeMap::new(),
                nullable: true,
                comment: None,
                default: None,
                position: None,
            }
        );
        assert_eq!(serde_json::to_value(change)?, legacy);
        Ok(())
    }
}
