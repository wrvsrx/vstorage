// Copyright 2023-2026 Hugo Osvaldo Barrera
//
// SPDX-License-Identifier: EUPL-1.2

//! Property operation planning.

use std::{collections::HashSet, sync::Arc};

use crate::{
    ErrorKind,
    base::Property,
    sync::{
        declare::StoragePair,
        operation::PropertyOp,
        ordering::DeletionBarrier,
        status::{MappingUid, Side, StatusDatabase},
    },
};

use super::{PlanError, mapping::ResolvedMapping};

/// Load properties and directly create property operations.
#[allow(clippy::too_many_lines)]
pub(crate) async fn load_and_create_property_operations(
    mapping: &Arc<ResolvedMapping>,
    mapping_uid: Option<MappingUid>,
    pair: &StoragePair,
    status: Option<&StatusDatabase>,
    deletion_completion: Option<&DeletionBarrier>,
) -> Result<Vec<PropertyOp>, PlanError> {
    let (props_a, props_b) = match tokio::try_join!(
        pair.storage_a().list_properties(mapping.a().href()),
        pair.storage_b().list_properties(mapping.b().href()),
    ) {
        Ok((a, b)) => (a, b),
        Err(error) => {
            // If storage doesn't support properties or doesn't exist, return empty
            return if let ErrorKind::DoesNotExist | ErrorKind::Unsupported = error.kind {
                Ok(Vec::new())
            } else {
                Err(error.into())
            };
        }
    };

    let props_status = match (status, mapping_uid) {
        (Some(s), Some(u)) => s.list_properties_for_collection(u)?,
        _ => Vec::with_capacity(0),
    };

    let all_props: HashSet<Property> = props_a
        .iter()
        .chain(props_b.iter())
        .map(|p| p.property)
        .collect();

    // Properties require a mapping_uid. For new collections (CreateInBoth, SaveToStatus),
    // we don't have one yet, so we skip properties until the collection is created.
    let Some(mapping_uid) = mapping_uid else {
        return Ok(Vec::new());
    };
    let deletion_completion_handle = deletion_completion.map(DeletionBarrier::completion_handle);

    let mut operations = Vec::new();
    for property in all_props {
        let a = props_a.iter().find(|p| p.property == property);
        let b = props_b.iter().find(|p| p.property == property);
        let state_prop = props_status.iter().find(|p| p.property == property.name());

        let operation = match (a, b, state_prop) {
            (None, None, None) => None,
            (None, None, Some(_)) => Some(PropertyOp::ClearStatus {
                property,
                mapping: mapping.clone(),
                mapping_uid,
                deletion_completion: deletion_completion_handle.clone(),
            }),
            (None, Some(b), None) => Some(PropertyOp::Write {
                property,
                value: b.value.clone(),
                side: Side::A,
                mapping: mapping.clone(),
                mapping_uid,
                deletion_completion: deletion_completion_handle.clone(),
            }),
            (None, Some(_), Some(_)) => Some(PropertyOp::Delete {
                property,
                side: Side::B,
                mapping: mapping.clone(),
                mapping_uid,
                deletion_completion: deletion_completion_handle.clone(),
            }),
            (Some(a), None, None) => Some(PropertyOp::Write {
                property,
                value: a.value.clone(),
                side: Side::B,
                mapping: mapping.clone(),
                mapping_uid,
                deletion_completion: deletion_completion_handle.clone(),
            }),
            (Some(_), None, Some(_)) => Some(PropertyOp::Delete {
                property,
                side: Side::A,
                mapping: mapping.clone(),
                mapping_uid,
                deletion_completion: deletion_completion_handle.clone(),
            }),
            (Some(a), Some(b), None) => {
                if a.value == b.value {
                    Some(PropertyOp::UpdateStatus {
                        property,
                        value: a.value.clone(),
                        mapping: mapping.clone(),
                        mapping_uid,
                        deletion_completion: deletion_completion_handle.clone(),
                    })
                } else {
                    Some(PropertyOp::PropertyConflict {
                        property,
                        value_a: a.value.clone(),
                        value_b: b.value.clone(),
                        mapping: mapping.clone(),
                        mapping_uid,
                        deletion_completion: deletion_completion_handle.clone(),
                    })
                }
            }
            (Some(a), Some(b), Some(s)) => {
                if a.value == b.value {
                    if s.value == a.value {
                        None
                    } else {
                        Some(PropertyOp::UpdateStatus {
                            property,
                            value: a.value.clone(),
                            mapping: mapping.clone(),
                            mapping_uid,
                            deletion_completion: deletion_completion_handle.clone(),
                        })
                    }
                } else if a.value == s.value {
                    Some(PropertyOp::Write {
                        property,
                        value: b.value.clone(),
                        side: Side::A,
                        mapping: mapping.clone(),
                        mapping_uid,
                        deletion_completion: deletion_completion_handle.clone(),
                    })
                } else if b.value == s.value {
                    Some(PropertyOp::Write {
                        property,
                        value: a.value.clone(),
                        side: Side::B,
                        mapping: mapping.clone(),
                        mapping_uid,
                        deletion_completion: deletion_completion_handle.clone(),
                    })
                } else {
                    Some(PropertyOp::PropertyConflict {
                        property,
                        value_a: a.value.clone(),
                        value_b: b.value.clone(),
                        mapping: mapping.clone(),
                        mapping_uid,
                        deletion_completion: deletion_completion_handle.clone(),
                    })
                }
            }
        };

        if let Some(op) = operation {
            operations.push(op);
        }
    }

    Ok(operations)
}
