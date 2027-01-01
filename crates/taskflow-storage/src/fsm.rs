//! Centralized state machine transition guards for `TaskItemStatus`.
//!
//! All storage mutations on `task_items.status` consult these predicates so terminal states,
//! `SESSION_IDLE` turns, and delayed async reports/commits obey a single invariant set.

use taskflow_proto::TaskItemStatus;

/// Origin of a `TaskItemStatus` transition request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ItemTransitionSource {
    /// Agent fast status report (`CONTROL_WORKSPACES_REPORT`).
    RuntimeReport,
    /// Agent authoritative git/context commit (`CONTROL_WORKSPACES_STATE_COMMIT`).
    StateCommit,
    /// Control-plane synchronous dispatch/pre-mark helpers.
    ControlDispatch,
    /// Explicit control-plane operator/system action (`apply_task_item_action`, handover, close).
    ControlAction,
}

/// Returns `true` when transitioning `current -> next` is valid for `source`.
pub fn can_transition_task_item_status(
    current: TaskItemStatus,
    next: TaskItemStatus,
    source: ItemTransitionSource,
) -> bool {
    match source {
        ItemTransitionSource::RuntimeReport => match current {
            TaskItemStatus::Skipped => next == TaskItemStatus::Skipped,
            TaskItemStatus::Completed => next == TaskItemStatus::Completed,
            TaskItemStatus::Failed => next == TaskItemStatus::Failed,
            TaskItemStatus::Paused => next == TaskItemStatus::Paused,
            TaskItemStatus::SessionIdle => matches!(
                next,
                TaskItemStatus::SessionIdle
                    | TaskItemStatus::Running
                    | TaskItemStatus::AwaitingInput
                    | TaskItemStatus::Completed
                    | TaskItemStatus::Failed
                    | TaskItemStatus::Skipped
            ),
            TaskItemStatus::Pending
            | TaskItemStatus::Ready
            | TaskItemStatus::Running
            | TaskItemStatus::AwaitingInput => matches!(
                next,
                TaskItemStatus::Running
                    | TaskItemStatus::AwaitingInput
                    | TaskItemStatus::SessionIdle
                    | TaskItemStatus::Completed
                    | TaskItemStatus::Failed
                    | TaskItemStatus::Skipped
                    | TaskItemStatus::Paused
            ),
        },
        ItemTransitionSource::StateCommit => match current {
            TaskItemStatus::Skipped => next == TaskItemStatus::Skipped,
            TaskItemStatus::Completed => next == TaskItemStatus::Completed,
            TaskItemStatus::Failed => next == TaskItemStatus::Failed,
            TaskItemStatus::Paused => next == TaskItemStatus::Paused,
            TaskItemStatus::SessionIdle => matches!(
                next,
                TaskItemStatus::SessionIdle
                    | TaskItemStatus::Completed
                    | TaskItemStatus::Failed
                    | TaskItemStatus::Skipped
            ),
            TaskItemStatus::Pending
            | TaskItemStatus::Ready
            | TaskItemStatus::Running
            | TaskItemStatus::AwaitingInput => matches!(
                next,
                TaskItemStatus::Running
                    | TaskItemStatus::AwaitingInput
                    | TaskItemStatus::SessionIdle
                    | TaskItemStatus::Completed
                    | TaskItemStatus::Failed
                    | TaskItemStatus::Skipped
                    | TaskItemStatus::Paused
            ),
        },
        ItemTransitionSource::ControlDispatch => matches!(
            (current, next),
            (
                TaskItemStatus::Pending | TaskItemStatus::Ready,
                TaskItemStatus::Running | TaskItemStatus::Failed
            ) | (TaskItemStatus::SessionIdle, TaskItemStatus::Running)
                | (TaskItemStatus::Running, TaskItemStatus::SessionIdle)
        ),
        ItemTransitionSource::ControlAction => match current {
            TaskItemStatus::Skipped => next == TaskItemStatus::Skipped,
            TaskItemStatus::Completed => matches!(
                next,
                TaskItemStatus::Completed | TaskItemStatus::Ready | TaskItemStatus::Skipped
            ),
            TaskItemStatus::Failed => matches!(
                next,
                TaskItemStatus::Failed | TaskItemStatus::Ready | TaskItemStatus::Skipped
            ),
            TaskItemStatus::Pending | TaskItemStatus::Ready | TaskItemStatus::Paused => matches!(
                next,
                TaskItemStatus::Pending
                    | TaskItemStatus::Ready
                    | TaskItemStatus::Paused
                    | TaskItemStatus::AwaitingInput
                    | TaskItemStatus::Skipped
            ),
            TaskItemStatus::Running
            | TaskItemStatus::AwaitingInput
            | TaskItemStatus::SessionIdle => matches!(
                next,
                TaskItemStatus::Ready
                    | TaskItemStatus::Running
                    | TaskItemStatus::AwaitingInput
                    | TaskItemStatus::SessionIdle
                    | TaskItemStatus::Paused
                    | TaskItemStatus::Completed
                    | TaskItemStatus::Failed
                    | TaskItemStatus::Skipped
            ),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runtime_report_and_state_commit_protect_terminal_and_session_idle_states() {
        for source in [
            ItemTransitionSource::RuntimeReport,
            ItemTransitionSource::StateCommit,
        ] {
            assert!(can_transition_task_item_status(
                TaskItemStatus::Completed,
                TaskItemStatus::Completed,
                source
            ));
            for forbidden in [
                TaskItemStatus::Pending,
                TaskItemStatus::Ready,
                TaskItemStatus::Running,
                TaskItemStatus::AwaitingInput,
                TaskItemStatus::SessionIdle,
                TaskItemStatus::Paused,
                TaskItemStatus::Failed,
                TaskItemStatus::Skipped,
            ] {
                assert!(
                    !can_transition_task_item_status(TaskItemStatus::Completed, forbidden, source),
                    "COMPLETED -> {forbidden:?} must be rejected for {source:?}"
                );
            }

            assert!(can_transition_task_item_status(
                TaskItemStatus::Skipped,
                TaskItemStatus::Skipped,
                source
            ));
            assert!(!can_transition_task_item_status(
                TaskItemStatus::Skipped,
                TaskItemStatus::Completed,
                source
            ));

            assert!(can_transition_task_item_status(
                TaskItemStatus::Failed,
                TaskItemStatus::Failed,
                source
            ));
            assert!(!can_transition_task_item_status(
                TaskItemStatus::Failed,
                TaskItemStatus::SessionIdle,
                source
            ));
            assert!(!can_transition_task_item_status(
                TaskItemStatus::Failed,
                TaskItemStatus::Running,
                source
            ));

            assert!(can_transition_task_item_status(
                TaskItemStatus::Running,
                TaskItemStatus::SessionIdle,
                source
            ));
            assert!(can_transition_task_item_status(
                TaskItemStatus::SessionIdle,
                TaskItemStatus::Completed,
                source
            ));
            assert!(!can_transition_task_item_status(
                TaskItemStatus::Running,
                TaskItemStatus::Ready,
                source
            ));
        }

        // Delayed StateCommit with Running cannot overwrite SessionIdle,
        // while RuntimeReport for a newly launched turn on SessionIdle is permitted.
        assert!(!can_transition_task_item_status(
            TaskItemStatus::SessionIdle,
            TaskItemStatus::Running,
            ItemTransitionSource::StateCommit
        ));
        assert!(can_transition_task_item_status(
            TaskItemStatus::SessionIdle,
            TaskItemStatus::Running,
            ItemTransitionSource::RuntimeReport
        ));
    }

    #[test]
    fn runtime_report_and_state_commit_protect_paused_state() {
        for source in [
            ItemTransitionSource::RuntimeReport,
            ItemTransitionSource::StateCommit,
        ] {
            assert!(can_transition_task_item_status(
                TaskItemStatus::Paused,
                TaskItemStatus::Paused,
                source
            ));
            for forbidden in [
                TaskItemStatus::Pending,
                TaskItemStatus::Ready,
                TaskItemStatus::Running,
                TaskItemStatus::AwaitingInput,
                TaskItemStatus::SessionIdle,
                TaskItemStatus::Completed,
                TaskItemStatus::Failed,
                TaskItemStatus::Skipped,
            ] {
                assert!(
                    !can_transition_task_item_status(TaskItemStatus::Paused, forbidden, source),
                    "PAUSED -> {forbidden:?} must be rejected for {source:?}"
                );
            }
        }
        assert!(can_transition_task_item_status(
            TaskItemStatus::Paused,
            TaskItemStatus::Ready,
            ItemTransitionSource::ControlAction
        ));
        assert!(can_transition_task_item_status(
            TaskItemStatus::Paused,
            TaskItemStatus::Skipped,
            ItemTransitionSource::ControlAction
        ));
    }

    #[test]
    fn control_dispatch_only_allows_explicit_execution_edges() {
        assert!(can_transition_task_item_status(
            TaskItemStatus::Pending,
            TaskItemStatus::Running,
            ItemTransitionSource::ControlDispatch
        ));
        assert!(can_transition_task_item_status(
            TaskItemStatus::Ready,
            TaskItemStatus::Running,
            ItemTransitionSource::ControlDispatch
        ));
        assert!(can_transition_task_item_status(
            TaskItemStatus::SessionIdle,
            TaskItemStatus::Running,
            ItemTransitionSource::ControlDispatch
        ));
        assert!(can_transition_task_item_status(
            TaskItemStatus::Running,
            TaskItemStatus::SessionIdle,
            ItemTransitionSource::ControlDispatch
        ));
        assert!(can_transition_task_item_status(
            TaskItemStatus::Pending,
            TaskItemStatus::Failed,
            ItemTransitionSource::ControlDispatch
        ));
        assert!(can_transition_task_item_status(
            TaskItemStatus::Ready,
            TaskItemStatus::Failed,
            ItemTransitionSource::ControlDispatch
        ));
        assert!(!can_transition_task_item_status(
            TaskItemStatus::Completed,
            TaskItemStatus::Failed,
            ItemTransitionSource::ControlDispatch
        ));
        assert!(!can_transition_task_item_status(
            TaskItemStatus::SessionIdle,
            TaskItemStatus::Failed,
            ItemTransitionSource::ControlDispatch
        ));
        assert!(!can_transition_task_item_status(
            TaskItemStatus::Completed,
            TaskItemStatus::Running,
            ItemTransitionSource::ControlDispatch
        ));
        assert!(!can_transition_task_item_status(
            TaskItemStatus::SessionIdle,
            TaskItemStatus::Ready,
            ItemTransitionSource::ControlDispatch
        ));
    }
}
