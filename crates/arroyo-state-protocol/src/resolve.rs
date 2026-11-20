use crate::state::{CheckpointState, derive_checkpoint_state};
use crate::types::{
    CheckpointRef, CommittedMarker, EpochRecord, GenerationManifest, ProtocolError,
    checkpoint_parent_checkpoint_ref,
};
use arroyo_rpc::grpc::rpc::CheckpointManifest;

/// State of a candidate checkpoint's parent when resolving recovery safety.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParentCheckpointStatus {
    NoParent,
    ReadyCanonical,
    NotReadyCanonical,
}

/// Pure decision returned when resolving a generation manifest candidate.
///
/// Storage-facing callers usually use `workflow::resolve_generation_manifest`;
/// this enum is useful for tests and for code that has already read all inputs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResolveDecision {
    /// The candidate is canonical and ready for normal recovery.
    Ready { checkpoint_ref: CheckpointRef },
    /// The candidate is canonical but must replay external commit before recovery continues.
    ReplayCommit {
        checkpoint_ref: CheckpointRef,
        epoch_record: EpochRecord,
    },
    /// The candidate exists but has not claimed its epoch; the current generation may claim it.
    ClaimUnclaimed { checkpoint_ref: CheckpointRef },
    /// The latest candidate is unclaimed in a stale generation; try its parent checkpoint instead.
    FallbackToParent { checkpoint_ref: CheckpointRef },
    /// The latest candidate is unusable; try the generation's base checkpoint instead.
    FallbackToBase,
    /// The candidate lost epoch ownership to another checkpoint and this generation must stop.
    StopOrphaned { canonical_ref: CheckpointRef },
    /// No safe recovery path could be derived from the candidate.
    Failed(ResolveFailure),
}

/// Reason a candidate could not be resolved into a recoverable checkpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResolveFailure {
    NoCandidate,
    InvisibleBase,
    UnclaimedBase,
    ParentNotReadyCanonical,
}

/// Result of interpreting an epoch-record conditional-create outcome.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EpochClaimOutcome {
    Owned { record: EpochRecord },
    Orphaned { canonical_ref: CheckpointRef },
}

/// Resolves a generation manifest candidate from already-read protocol objects.
///
/// The generation manifest's latest/base pointer is only a candidate. This
/// function checks the epoch record and commit marker to decide whether the
/// checkpoint is ready, needs commit replay, should be claimed by the current
/// generation, should fall back to its parent or the base checkpoint, or is orphaned.
pub fn resolve_candidate(
    manifest: &GenerationManifest,
    candidate_ref: &CheckpointRef,
    checkpoint: Option<&CheckpointManifest>,
    epoch_record: Option<EpochRecord>,
    committed_marker: Option<&CommittedMarker>,
    parent_status: ParentCheckpointStatus,
    is_current_generation: bool,
) -> Result<ResolveDecision, ProtocolError> {
    let Some(checkpoint) = checkpoint else {
        if manifest.base_checkpoint_ref.as_ref() == Some(candidate_ref) {
            return Ok(ResolveDecision::Failed(ResolveFailure::InvisibleBase));
        }

        return Ok(ResolveDecision::FallbackToBase);
    };

    let parent_ref = checkpoint_parent_checkpoint_ref(checkpoint)?;
    if parent_ref.is_some() && parent_status != ParentCheckpointStatus::ReadyCanonical {
        return Ok(ResolveDecision::Failed(
            ResolveFailure::ParentNotReadyCanonical,
        ));
    }

    let state = derive_checkpoint_state(
        candidate_ref,
        Some(checkpoint),
        epoch_record,
        committed_marker,
    )?;

    Ok(match state {
        CheckpointState::Invisible => unreachable!("handled above"),
        CheckpointState::Ready => ResolveDecision::Ready {
            checkpoint_ref: candidate_ref.clone(),
        },
        CheckpointState::Committing { epoch_record } => ResolveDecision::ReplayCommit {
            checkpoint_ref: candidate_ref.clone(),
            epoch_record,
        },
        CheckpointState::Orphaned { canonical_ref } => {
            ResolveDecision::StopOrphaned { canonical_ref }
        }
        CheckpointState::Unclaimed if is_current_generation => ResolveDecision::ClaimUnclaimed {
            checkpoint_ref: candidate_ref.clone(),
        },
        CheckpointState::Unclaimed => {
            if manifest.base_checkpoint_ref.as_ref() == Some(candidate_ref) {
                ResolveDecision::Failed(ResolveFailure::UnclaimedBase)
            } else if let Some(checkpoint_ref) = parent_ref {
                ResolveDecision::FallbackToParent { checkpoint_ref }
            } else {
                ResolveDecision::FallbackToBase
            }
        }
    })
}
