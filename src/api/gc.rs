//! `POST /v1/shadowforks/gc`: select and delete stale instances.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::SystemTime;

use axum::extract::State;
use axum::http::StatusCode;
use axum::Json;
use tracing::info;
use uuid::Uuid;

use crate::api::types::{
    GcFailedInstance, GcInstanceSummary, GcInstancesRequest, GcInstancesResponse, GcSkippedInstance,
};
use crate::api::ErrorResponse;
use crate::instance::lifecycle::{delete_instance_inner, DeleteOutcome};
use crate::instance::state::AppState;
use crate::instance::{instance_age_secs, InstanceStatus, ShadowInstance};

#[derive(Debug, Default)]
struct GcExclude {
    ids: HashMap<Uuid, Vec<String>>,
    names: HashMap<String, Vec<String>>,
}

fn parse_gc_exclude(values: &[String]) -> GcExclude {
    let mut exclude = GcExclude::default();
    for value in values {
        if let Ok(id) = Uuid::parse_str(value) {
            exclude.ids.entry(id).or_default().push(value.clone());
        } else {
            exclude
                .names
                .entry(value.to_ascii_lowercase())
                .or_default()
                .push(value.clone());
        }
    }
    exclude
}

fn gc_matching_excludes(inst: &ShadowInstance, exclude: &GcExclude) -> Vec<String> {
    let mut matches = Vec::new();
    if let Some(values) = exclude.ids.get(&inst.id) {
        matches.extend(values.iter().cloned());
    }
    if let Some(values) = exclude.names.get(&inst.name.to_ascii_lowercase()) {
        for value in values {
            if !matches.contains(value) {
                matches.push(value.clone());
            }
        }
    }
    matches
}

fn instance_created_at_secs(inst: &ShadowInstance) -> u64 {
    inst.created_at
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn gc_collects_status(status: InstanceStatus) -> bool {
    matches!(
        status,
        InstanceStatus::Running | InstanceStatus::Stopped | InstanceStatus::Failed
    )
}

/// Delete old user-visible instances in bulk. Dry-run is the default.
pub(crate) async fn gc_instances(
    State(state): State<Arc<AppState>>,
    Json(req): Json<GcInstancesRequest>,
) -> Result<(StatusCode, Json<GcInstancesResponse>), (StatusCode, Json<ErrorResponse>)> {
    let older_than_secs = req
        .older_than_secs
        .unwrap_or(state.config.maintenance.gc_default_min_age_secs);
    if older_than_secs == 0 {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ErrorResponse {
                error: "older_than_secs must be greater than zero".to_string(),
                code: "INVALID_GC_AGE".to_string(),
            }),
        ));
    }

    let limit = req
        .limit
        .unwrap_or(state.config.maintenance.gc_default_limit);
    if limit == 0 {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ErrorResponse {
                error: "limit must be greater than zero".to_string(),
                code: "INVALID_GC_LIMIT".to_string(),
            }),
        ));
    }

    let exclude_values: Vec<String> = req
        .exclude
        .iter()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .collect();
    let exclude = parse_gc_exclude(&exclude_values);
    let now = SystemTime::now();
    info!(
        "Shadowfork GC requested: dry_run={} older_than_secs={} limit={} excludes={}",
        req.dry_run,
        older_than_secs,
        limit,
        exclude_values.len()
    );
    let (candidates, skipped, matched_excludes): (
        Vec<GcInstanceSummary>,
        Vec<GcSkippedInstance>,
        HashSet<String>,
    ) = {
        let instances = state.instances.read().await;
        let mut candidates = Vec::new();
        let mut skipped = Vec::new();
        let mut matched_excludes = HashSet::new();
        let mut eligible: Vec<&ShadowInstance> = Vec::new();
        for inst in instances.values() {
            let matches = gc_matching_excludes(inst, &exclude);
            for value in &matches {
                matched_excludes.insert(value.clone());
            }
            let age_secs = instance_age_secs(inst, now);
            if age_secs < older_than_secs {
                continue;
            }
            eligible.push(inst);
        }
        eligible.sort_by_key(|inst| (instance_created_at_secs(inst), inst.id));

        for inst in eligible {
            let summary = GcInstanceSummary::from_instance(inst, now);
            let matches = gc_matching_excludes(inst, &exclude);
            if !matches.is_empty() {
                skipped.push(GcSkippedInstance {
                    instance: summary,
                    reason: "excluded".to_string(),
                });
            } else if !gc_collects_status(inst.status) {
                skipped.push(GcSkippedInstance {
                    instance: summary,
                    reason: format!("status_{:?}_not_collectable", inst.status).to_lowercase(),
                });
            } else if candidates.len() >= limit {
                skipped.push(GcSkippedInstance {
                    instance: summary,
                    reason: "limit_reached".to_string(),
                });
            } else {
                candidates.push(summary);
            }
        }
        (candidates, skipped, matched_excludes)
    };
    let unmatched_excludes: Vec<String> = exclude_values
        .iter()
        .filter(|value| !matched_excludes.contains(*value))
        .cloned()
        .collect();

    if !req.dry_run {
        if req.confirm.as_deref() != Some("apply") {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    error: "GC apply requires confirm=\"apply\" with dry_run=false".to_string(),
                    code: "GC_CONFIRM_REQUIRED".to_string(),
                }),
            ));
        }
        if req.strict_exclude && !unmatched_excludes.is_empty() {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    error: format!(
                        "GC apply refused because exclude entries did not match live candidates: {}",
                        unmatched_excludes.join(", ")
                    ),
                    code: "UNMATCHED_GC_EXCLUDE".to_string(),
                }),
            ));
        }
    }

    let mut deleted = Vec::new();
    let mut failed = Vec::new();
    if !req.dry_run {
        for candidate in &candidates {
            match delete_instance_inner(&state, candidate.id).await {
                Ok(DeleteOutcome::Deleted) => deleted.push(candidate.clone()),
                // Raced with a create/start (or a delete) that now owns the
                // instance and finishes its cleanup: not confirmed deleted.
                Ok(DeleteOutcome::Accepted) => failed.push(GcFailedInstance {
                    instance: candidate.clone(),
                    error: "Another operation owns the instance and finishes its cleanup"
                        .to_string(),
                    code: "DELETE_IN_PROGRESS".to_string(),
                    tracked: true,
                    retryable: true,
                }),
                Err((_status, err)) => {
                    let tracked = state.instances.read().await.contains_key(&candidate.id);
                    failed.push(GcFailedInstance {
                        instance: candidate.clone(),
                        error: err.error,
                        code: err.code,
                        tracked,
                        retryable: tracked,
                    });
                }
            }
        }
    }

    info!(
        "Shadowfork GC completed: dry_run={} older_than_secs={} limit={} candidates={} deleted={} failed={} skipped={}",
        req.dry_run,
        older_than_secs,
        limit,
        candidates.len(),
        deleted.len(),
        failed.len(),
        skipped.len()
    );

    let status = if failed.is_empty() {
        StatusCode::OK
    } else {
        StatusCode::MULTI_STATUS
    };

    Ok((
        status,
        Json(GcInstancesResponse {
            dry_run: req.dry_run,
            partial: !failed.is_empty(),
            older_than_secs,
            limit,
            exclude: exclude_values,
            unmatched_excludes,
            candidates,
            deleted,
            skipped,
            failed,
        }),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::time::{Duration, SystemTime};

    use axum::extract::State;
    use axum::http::StatusCode;
    use axum::Json;
    use uuid::Uuid;

    use crate::api::types::GcInstancesRequest;
    use crate::config::InstanceBackend;
    use crate::instance::state::AppState;
    use crate::instance::{InstanceStatus, PreparedVolumeInstanceState};
    use crate::test_support::{test_config, test_instance};

    #[tokio::test]
    async fn gc_dry_run_reports_old_candidates_and_exclusions() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state = Arc::new(AppState::new(test_config(tempdir.path().join("instances"))));
        let old_id = Uuid::new_v4();
        let keep_id = Uuid::new_v4();
        let young_id = Uuid::new_v4();
        let now = SystemTime::now();
        {
            let mut instances = state.instances.write().await;
            instances.insert(
                old_id,
                test_instance(
                    old_id,
                    "delete-me",
                    tempdir.path().join("delete-me"),
                    now - Duration::from_secs(300),
                ),
            );
            instances.insert(
                keep_id,
                test_instance(
                    keep_id,
                    "keep-me",
                    tempdir.path().join("keep-me"),
                    now - Duration::from_secs(300),
                ),
            );
            instances.insert(
                young_id,
                test_instance(
                    young_id,
                    "young",
                    tempdir.path().join("young"),
                    now - Duration::from_secs(30),
                ),
            );
        }

        let response = gc_instances(
            State(state.clone()),
            Json(GcInstancesRequest {
                older_than_secs: Some(120),
                limit: None,
                exclude: vec!["keep-me".to_string()],
                dry_run: true,
                confirm: None,
                strict_exclude: true,
            }),
        )
        .await
        .expect("gc dry run")
        .1
         .0;

        assert!(response.dry_run);
        assert_eq!(response.candidates.len(), 1);
        assert_eq!(response.candidates[0].id, old_id);
        assert_eq!(response.skipped.len(), 1);
        assert_eq!(response.skipped[0].instance.id, keep_id);
        assert!(response.deleted.is_empty());
        assert_eq!(state.instances.read().await.len(), 3);
    }

    #[tokio::test]
    async fn gc_delete_removes_old_candidate_and_keeps_excluded() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state = Arc::new(AppState::new(test_config(tempdir.path().join("instances"))));
        let delete_id = Uuid::new_v4();
        let keep_id = Uuid::new_v4();
        let delete_dir = tempdir.path().join("delete-me");
        let keep_dir = tempdir.path().join("keep-me");
        fs::create_dir_all(&delete_dir).expect("delete dir");
        fs::create_dir_all(&keep_dir).expect("keep dir");
        let now = SystemTime::now();
        {
            let mut instances = state.instances.write().await;
            instances.insert(
                delete_id,
                test_instance(
                    delete_id,
                    "delete-me",
                    delete_dir.clone(),
                    now - Duration::from_secs(300),
                ),
            );
            instances.insert(
                keep_id,
                test_instance(
                    keep_id,
                    "keep-me",
                    keep_dir.clone(),
                    now - Duration::from_secs(300),
                ),
            );
        }

        let response = gc_instances(
            State(state.clone()),
            Json(GcInstancesRequest {
                older_than_secs: Some(120),
                limit: None,
                exclude: vec![keep_id.to_string()],
                dry_run: false,
                confirm: Some("apply".to_string()),
                strict_exclude: true,
            }),
        )
        .await
        .expect("gc delete")
        .1
         .0;

        assert!(!response.dry_run);
        assert_eq!(response.deleted.len(), 1);
        assert_eq!(response.deleted[0].id, delete_id);
        assert!(response.failed.is_empty());
        let instances = state.instances.read().await;
        assert!(!instances.contains_key(&delete_id));
        assert!(instances.contains_key(&keep_id));
        drop(instances);
        assert!(!delete_dir.exists());
        assert!(keep_dir.exists());
    }

    #[tokio::test]
    async fn gc_rejects_zero_age_and_zero_limit() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state = Arc::new(AppState::new(test_config(tempdir.path().join("instances"))));

        let zero_age = gc_instances(
            State(state.clone()),
            Json(GcInstancesRequest {
                older_than_secs: Some(0),
                limit: None,
                exclude: vec![],
                dry_run: true,
                confirm: None,
                strict_exclude: true,
            }),
        )
        .await
        .expect_err("zero age should be rejected");
        assert_eq!((zero_age.1).0.code, "INVALID_GC_AGE");

        let zero_limit = gc_instances(
            State(state),
            Json(GcInstancesRequest {
                older_than_secs: Some(120),
                limit: Some(0),
                exclude: vec![],
                dry_run: true,
                confirm: None,
                strict_exclude: true,
            }),
        )
        .await
        .expect_err("zero limit should be rejected");
        assert_eq!((zero_limit.1).0.code, "INVALID_GC_LIMIT");
    }

    #[tokio::test]
    async fn gc_apply_requires_confirm_and_rejects_unmatched_excludes() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state = Arc::new(AppState::new(test_config(tempdir.path().join("instances"))));
        let id = Uuid::new_v4();
        state.instances.write().await.insert(
            id,
            test_instance(
                id,
                "delete-me",
                tempdir.path().join("delete-me"),
                SystemTime::now() - Duration::from_secs(300),
            ),
        );

        let missing_confirm = gc_instances(
            State(state.clone()),
            Json(GcInstancesRequest {
                older_than_secs: Some(120),
                limit: None,
                exclude: vec![],
                dry_run: false,
                confirm: None,
                strict_exclude: true,
            }),
        )
        .await
        .expect_err("apply without confirm should be rejected");
        assert_eq!((missing_confirm.1).0.code, "GC_CONFIRM_REQUIRED");

        for bad_confirm in ["APPLY", "apply ", ""] {
            let bad = gc_instances(
                State(state.clone()),
                Json(GcInstancesRequest {
                    older_than_secs: Some(120),
                    limit: None,
                    exclude: vec![],
                    dry_run: false,
                    confirm: Some(bad_confirm.to_string()),
                    strict_exclude: true,
                }),
            )
            .await
            .expect_err("bad confirm should be rejected");
            assert_eq!((bad.1).0.code, "GC_CONFIRM_REQUIRED");
        }

        let unmatched_exclude = gc_instances(
            State(state.clone()),
            Json(GcInstancesRequest {
                older_than_secs: Some(120),
                limit: None,
                exclude: vec!["typo".to_string()],
                dry_run: false,
                confirm: Some("apply".to_string()),
                strict_exclude: true,
            }),
        )
        .await
        .expect_err("unmatched exclude should be rejected in apply mode");
        assert_eq!((unmatched_exclude.1).0.code, "UNMATCHED_GC_EXCLUDE");
        assert!(state.instances.read().await.contains_key(&id));
    }

    #[tokio::test]
    async fn gc_excludes_case_insensitive_uuid_and_skips_starting_instances() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state = Arc::new(AppState::new(test_config(tempdir.path().join("instances"))));
        let excluded_id = Uuid::new_v4();
        let starting_id = Uuid::new_v4();
        let now = SystemTime::now();
        let mut starting = test_instance(
            starting_id,
            "starting",
            tempdir.path().join("starting"),
            now - Duration::from_secs(300),
        );
        starting.status = InstanceStatus::Starting;
        {
            let mut instances = state.instances.write().await;
            instances.insert(
                excluded_id,
                test_instance(
                    excluded_id,
                    "excluded",
                    tempdir.path().join("excluded"),
                    now - Duration::from_secs(300),
                ),
            );
            instances.insert(starting_id, starting);
        }

        let response = gc_instances(
            State(state.clone()),
            Json(GcInstancesRequest {
                older_than_secs: Some(120),
                limit: Some(10),
                exclude: vec![excluded_id.to_string().to_uppercase()],
                dry_run: false,
                confirm: Some("apply".to_string()),
                strict_exclude: true,
            }),
        )
        .await
        .expect("gc")
        .1
         .0;

        assert!(response.candidates.is_empty());
        assert!(response.deleted.is_empty());
        assert_eq!(response.skipped.len(), 2);
        assert!(response
            .skipped
            .iter()
            .any(|skip| skip.instance.id == excluded_id && skip.reason == "excluded"));
        assert!(response
            .skipped
            .iter()
            .any(|skip| skip.instance.id == starting_id
                && skip.reason == "status_starting_not_collectable"));
        let instances = state.instances.read().await;
        assert!(instances.contains_key(&excluded_id));
        assert!(instances.contains_key(&starting_id));
    }

    #[tokio::test]
    async fn gc_name_excludes_are_case_insensitive_and_report_unmatched() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state = Arc::new(AppState::new(test_config(tempdir.path().join("instances"))));
        let keep_id = Uuid::new_v4();
        state.instances.write().await.insert(
            keep_id,
            test_instance(
                keep_id,
                "Keep-Me",
                tempdir.path().join("keep-me"),
                SystemTime::now() - Duration::from_secs(300),
            ),
        );

        let response = gc_instances(
            State(state),
            Json(GcInstancesRequest {
                older_than_secs: Some(120),
                limit: None,
                exclude: vec!["keep-me".to_string(), "missing".to_string()],
                dry_run: true,
                confirm: None,
                strict_exclude: true,
            }),
        )
        .await
        .expect("gc")
        .1
         .0;

        assert!(response.candidates.is_empty());
        assert_eq!(response.skipped.len(), 1);
        assert_eq!(response.unmatched_excludes, vec!["missing".to_string()]);

        let duplicate_state = Arc::new(AppState::new(test_config(
            tempdir.path().join("other-instances"),
        )));
        let duplicate_id = Uuid::new_v4();
        duplicate_state.instances.write().await.insert(
            duplicate_id,
            test_instance(
                duplicate_id,
                "Foo",
                tempdir.path().join("foo"),
                SystemTime::now() - Duration::from_secs(300),
            ),
        );
        let duplicate_response = gc_instances(
            State(duplicate_state),
            Json(GcInstancesRequest {
                older_than_secs: Some(120),
                limit: None,
                exclude: vec!["Foo".to_string(), "foo".to_string()],
                dry_run: true,
                confirm: None,
                strict_exclude: true,
            }),
        )
        .await
        .expect("empty dry run")
        .1
         .0;
        assert!(duplicate_response.unmatched_excludes.is_empty());
        assert_eq!(duplicate_response.skipped.len(), 1);
    }

    #[tokio::test]
    async fn gc_limit_caps_candidates_and_marks_overflow_skipped() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state = Arc::new(AppState::new(test_config(tempdir.path().join("instances"))));
        let now = SystemTime::now();
        {
            let mut instances = state.instances.write().await;
            for idx in 0..3 {
                let id = Uuid::new_v4();
                instances.insert(
                    id,
                    test_instance(
                        id,
                        &format!("old-{idx}"),
                        tempdir.path().join(format!("old-{idx}")),
                        now - Duration::from_secs(300),
                    ),
                );
            }
        }

        let response = gc_instances(
            State(state),
            Json(GcInstancesRequest {
                older_than_secs: Some(120),
                limit: Some(2),
                exclude: vec![],
                dry_run: true,
                confirm: None,
                strict_exclude: true,
            }),
        )
        .await
        .expect("gc")
        .1
         .0;

        assert_eq!(response.limit, 2);
        assert_eq!(response.candidates.len(), 2);
        assert_eq!(response.skipped.len(), 1);
        assert_eq!(response.skipped[0].reason, "limit_reached");
    }

    #[tokio::test]
    async fn gc_apply_reports_mixed_partial_failure() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let mut config = test_config(tempdir.path().join("instances"));
        config.prepared_volume.provisioner = PathBuf::from("/bin/false");
        let state = Arc::new(AppState::new(config));
        let local_id = Uuid::new_v4();
        let prepared_id = Uuid::new_v4();
        let local_dir = tempdir.path().join("local");
        fs::create_dir_all(&local_dir).expect("local dir");
        let now = SystemTime::now() - Duration::from_secs(300);
        let mut prepared = test_instance(
            prepared_id,
            "prepared",
            tempdir.path().join("prepared"),
            now,
        );
        prepared.backend = InstanceBackend::PreparedVolume;
        prepared.prepared_volume = Some(PreparedVolumeInstanceState {
            namespace: "default".to_string(),
            service_name: "svc".to_string(),
            pod_name: "pod".to_string(),
            pvc_name: "pvc".to_string(),
            pv_name: Some("pv".to_string()),
            volume_id: Some("vol-123".to_string()),
            availability_zone: Some("us-east-1f".to_string()),
            resource_scope: Some("scope-a".to_string()),
            base_height: Some(123),
        });
        {
            let mut instances = state.instances.write().await;
            instances.insert(
                local_id,
                test_instance(local_id, "local", local_dir.clone(), now),
            );
            instances.insert(prepared_id, prepared);
        }

        let dry_run = gc_instances(
            State(state.clone()),
            Json(GcInstancesRequest {
                older_than_secs: Some(120),
                limit: None,
                exclude: vec![],
                dry_run: true,
                confirm: None,
                strict_exclude: true,
            }),
        )
        .await
        .expect("dry run")
        .1
         .0;
        assert_eq!(dry_run.candidates.len(), 2);

        let (status, Json(apply)) = gc_instances(
            State(state.clone()),
            Json(GcInstancesRequest {
                older_than_secs: Some(120),
                limit: None,
                exclude: vec![],
                dry_run: false,
                confirm: Some("apply".to_string()),
                strict_exclude: true,
            }),
        )
        .await
        .expect("apply");

        assert_eq!(status, StatusCode::MULTI_STATUS);
        assert!(apply.partial);
        assert_eq!(apply.deleted.len(), 1);
        assert_eq!(apply.failed.len(), 1);
        assert!(apply.failed[0].tracked);
        assert_eq!(apply.deleted[0].id, local_id);
        assert_eq!(apply.failed[0].instance.id, prepared_id);
        let instances = state.instances.read().await;
        assert!(!instances.contains_key(&local_id));
        assert!(instances.contains_key(&prepared_id));
    }
}
