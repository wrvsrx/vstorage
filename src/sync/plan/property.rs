// Copyright 2023-2026 Hugo Osvaldo Barrera
//
// SPDX-License-Identifier: EUPL-1.2

//! Property operation planning.

use std::{collections::HashMap, sync::Arc};

use crate::{
    ErrorKind,
    property::Property,
    sync::{
        declare::StoragePair,
        mapping::ResolvedMapping,
        mode::Mode,
        operation::PropertyOp,
        ordering::DeletionBarrier,
        plan::PlanError,
        status::{MappingUid, StatusDatabase},
    },
};

/// Load properties and create property operations using mode-based approach.
pub(crate) async fn load_and_create_property_operations(
    mapping: &Arc<ResolvedMapping>,
    mapping_uid: Option<MappingUid>,
    pair: &StoragePair,
    status: Option<&StatusDatabase>,
    deletion_completion: Option<&DeletionBarrier>,
    mode: &dyn Mode,
) -> Result<Vec<PropertyOp>, PlanError> {
    let (props_a, props_b) = match tokio::try_join!(
        pair.storage_a().list_properties(mapping.a().href()),
        pair.storage_b().list_properties(mapping.b().href()),
    ) {
        Ok((a, b)) => (a, b),
        Err(error) => {
            // If storage doesn't support properties or doesn't exist, return empty.
            if let ErrorKind::DoesNotExist | ErrorKind::Unsupported = error.kind {
                return Ok(Vec::new());
            }
            return Err(error.into());
        }
    };

    let props_status = match (status, mapping_uid) {
        (Some(s), Some(u)) => s.list_properties_for_collection(u)?,
        _ => Vec::new(),
    };

    // FIXME: properties require mapping_uid. Should require MappingUidSource.
    let Some(mapping_uid) = mapping_uid else {
        return Ok(Vec::new());
    };

    let mut all_props =
        HashMap::<Property, (Option<String>, Option<String>, Option<String>)>::new();
    for p in props_a {
        all_props.entry(p.property).or_default().0 = Some(p.value);
    }
    for p in props_b {
        all_props.entry(p.property).or_default().1 = Some(p.value);
    }
    for p in props_status {
        all_props.entry(p.property).or_default().2 = Some(p.value);
    }

    let mut operations = Vec::new();
    for (property, values) in all_props {
        if let Some(op) = mode.decide_property_action(
            property,
            values.0,
            values.1,
            values.2,
            mapping,
            mapping_uid,
            deletion_completion,
        ) {
            operations.push(op);
        }
    }

    Ok(operations)
}
