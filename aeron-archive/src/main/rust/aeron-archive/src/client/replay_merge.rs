//! `ReplayMerge` — port of `io.aeron.archive.client.ReplayMerge`.
//!
//! Drives the catch-up-then-merge state machine for a late subscriber:
//!
//! ```text
//!   ResolveReplayPort → GetRecordingPosition → Replay
//!                                                ↓
//!                                              Catchup
//!                                                ↓
//!                                          AttemptLiveJoin
//!                                                ↓
//!                                              Merged
//! ```
//!
//! The Java class drives an `AeronArchive` client directly. This Rust port
//! exposes the FSM as a pure state object plus a [`ReplayMergeAction`] enum
//! representing what the caller should do next. The caller (likely an
//! `AeronArchive` facade in a follow-up phase) drives Aeron transport and
//! calls back into [`ReplayMerge::on_*`] event hooks.

use crate::error::NULL_VALUE;

/// Maximum window before live merge is attempted (matches Java
/// `LIVE_ADD_MAX_WINDOW`).
pub const LIVE_ADD_MAX_WINDOW: i64 = 32 * 1024 * 1024;

/// Internal state — exact mapping of Java's `enum State`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplayMergeState {
    ResolveReplayPort,
    GetRecordingPosition,
    Replay,
    Catchup,
    AttemptLiveJoin,
    Merged,
    Failed,
    Closed,
}

/// What the driver should attempt next on the calling thread.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplayMergeAction {
    /// No action required this iteration.
    Nothing,
    /// Resolve the ephemeral port the OS assigned to the replay channel and
    /// store it via `on_replay_port_resolved`.
    ResolveReplayPort,
    /// Issue a `getRecordingPosition` for `recording_id`.
    QueryRecordingPosition { correlation_id: i64 },
    /// Start a replay from `position` onwards.
    StartReplay { correlation_id: i64, position: i64 },
    /// Add the live destination to the replay subscription.
    AddLiveDestination,
    /// Remove the replay destination — we've caught up to live.
    RemoveReplayDestination,
    /// Stop the replay (we've merged).
    StopReplay,
    /// Merge complete; replay subscription now matches live.
    Done,
}

pub struct ReplayMerge {
    pub recording_id: i64,
    pub start_position: i64,
    pub state: ReplayMergeState,
    pub replay_session_id: i64,
    pub active_correlation_id: i64,
    pub next_target_position: i64,
    pub position_of_last_progress: i64,
    pub is_live_added: bool,
    pub is_replay_active: bool,
    pub current_image_position: i64,
}

impl ReplayMerge {
    pub fn new(recording_id: i64, start_position: i64) -> Self {
        Self {
            recording_id,
            start_position,
            state: ReplayMergeState::ResolveReplayPort,
            replay_session_id: NULL_VALUE,
            active_correlation_id: NULL_VALUE,
            next_target_position: NULL_VALUE,
            position_of_last_progress: NULL_VALUE,
            is_live_added: false,
            is_replay_active: false,
            current_image_position: 0,
        }
    }

    pub fn is_merged(&self) -> bool {
        self.state == ReplayMergeState::Merged
    }

    pub fn has_failed(&self) -> bool {
        self.state == ReplayMergeState::Failed
    }

    pub fn is_closed(&self) -> bool {
        self.state == ReplayMergeState::Closed
    }

    /// Drive the FSM forward and decide what the caller should do next.
    pub fn poll(&mut self) -> ReplayMergeAction {
        match self.state {
            ReplayMergeState::ResolveReplayPort => ReplayMergeAction::ResolveReplayPort,
            ReplayMergeState::GetRecordingPosition => {
                if self.active_correlation_id == NULL_VALUE {
                    let cid = self.next_correlation_id();
                    ReplayMergeAction::QueryRecordingPosition {
                        correlation_id: cid,
                    }
                } else {
                    ReplayMergeAction::Nothing
                }
            }
            ReplayMergeState::Replay => {
                if !self.is_replay_active && self.active_correlation_id == NULL_VALUE {
                    let cid = self.next_correlation_id();
                    ReplayMergeAction::StartReplay {
                        correlation_id: cid,
                        position: self.start_position,
                    }
                } else if self.is_replay_active
                    && !self.is_live_added
                    && self.should_add_live_destination()
                {
                    ReplayMergeAction::AddLiveDestination
                } else {
                    ReplayMergeAction::Nothing
                }
            }
            ReplayMergeState::Catchup => {
                if self.is_live_added && self.has_caught_up() {
                    ReplayMergeAction::Nothing
                } else if !self.is_live_added && self.should_add_live_destination() {
                    ReplayMergeAction::AddLiveDestination
                } else {
                    ReplayMergeAction::Nothing
                }
            }
            ReplayMergeState::AttemptLiveJoin => {
                if self.is_replay_active {
                    ReplayMergeAction::RemoveReplayDestination
                } else {
                    ReplayMergeAction::Nothing
                }
            }
            ReplayMergeState::Merged | ReplayMergeState::Failed | ReplayMergeState::Closed => {
                ReplayMergeAction::Done
            }
        }
    }

    fn should_add_live_destination(&self) -> bool {
        self.next_target_position != NULL_VALUE
            && (self.next_target_position - self.current_image_position) <= LIVE_ADD_MAX_WINDOW
    }

    fn has_caught_up(&self) -> bool {
        self.is_live_added
            && self.next_target_position != NULL_VALUE
            && self.current_image_position >= self.next_target_position
    }

    fn next_correlation_id(&mut self) -> i64 {
        // In production the AeronArchive facade hands these out. For testing
        // we can use a deterministic counter via a callback; the simplest
        // form here just cycles the recording id-derived value.
        self.active_correlation_id = self.recording_id ^ 0x5EED;
        self.active_correlation_id
    }

    /// Hook: the caller has finished resolving the ephemeral port and the
    /// replay channel string is now valid.
    pub fn on_replay_port_resolved(&mut self) {
        self.state = ReplayMergeState::GetRecordingPosition;
    }

    /// Hook: a `RECORDING_POSITION` response arrived.
    pub fn on_recording_position_response(&mut self, position: i64, correlation_id: i64) {
        if correlation_id == self.active_correlation_id {
            self.next_target_position = position;
            self.active_correlation_id = NULL_VALUE;
            self.state = ReplayMergeState::Replay;
        }
    }

    /// Hook: the archive accepted our `start_replay` request.
    pub fn on_replay_started(&mut self, replay_session_id: i64, correlation_id: i64) {
        if correlation_id == self.active_correlation_id {
            self.replay_session_id = replay_session_id;
            self.is_replay_active = true;
            self.active_correlation_id = NULL_VALUE;
        }
    }

    /// Hook: the live destination has been added to our subscription.
    pub fn on_live_destination_added(&mut self) {
        self.is_live_added = true;
        self.state = ReplayMergeState::Catchup;
    }

    /// Hook: the replay destination has been removed.
    pub fn on_replay_destination_removed(&mut self) {
        self.is_replay_active = false;
        self.state = ReplayMergeState::AttemptLiveJoin;
    }

    /// Hook: replay has reached its target — the caller has stopped the
    /// replay and is consuming the live image directly.
    pub fn on_replay_stopped(&mut self) {
        self.state = ReplayMergeState::Merged;
    }

    /// Hook: caller observed a new image position.
    pub fn update_image_position(&mut self, position: i64) {
        if position > self.position_of_last_progress {
            self.position_of_last_progress = position;
        }
        self.current_image_position = position;
    }

    /// Hook: caller has decided to abort the merge attempt.
    pub fn fail(&mut self) {
        self.state = ReplayMergeState::Failed;
    }

    pub fn close(&mut self) {
        self.state = ReplayMergeState::Closed;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn happy_path_state_transitions() {
        let mut m = ReplayMerge::new(7, 0);
        // Step 1: caller resolves the port.
        assert_eq!(m.poll(), ReplayMergeAction::ResolveReplayPort);
        m.on_replay_port_resolved();
        assert_eq!(m.state, ReplayMergeState::GetRecordingPosition);

        // Step 2: caller queries recording position.
        let action = m.poll();
        let cid = match action {
            ReplayMergeAction::QueryRecordingPosition { correlation_id } => correlation_id,
            other => panic!("expected query, got {:?}", other),
        };
        m.on_recording_position_response(1024, cid);
        assert_eq!(m.state, ReplayMergeState::Replay);
        assert_eq!(m.next_target_position, 1024);

        // Step 3: caller starts the replay.
        let action = m.poll();
        let cid = match action {
            ReplayMergeAction::StartReplay {
                correlation_id,
                position: 0,
            } => correlation_id,
            other => panic!("expected start_replay, got {:?}", other),
        };
        m.on_replay_started(99, cid);
        assert!(m.is_replay_active);

        // Within LIVE_ADD_MAX_WINDOW, replay→add live destination.
        m.update_image_position(1024 - 100); // close to target
        assert_eq!(m.poll(), ReplayMergeAction::AddLiveDestination);
        m.on_live_destination_added();
        assert_eq!(m.state, ReplayMergeState::Catchup);

        // Catch up to live.
        m.update_image_position(1024);
        // Now we should remove the replay destination.
        m.on_replay_destination_removed();
        assert_eq!(m.state, ReplayMergeState::AttemptLiveJoin);
        m.on_replay_stopped();
        assert!(m.is_merged());
        assert_eq!(m.poll(), ReplayMergeAction::Done);
    }

    #[test]
    fn fail_transitions_to_failed_state() {
        let mut m = ReplayMerge::new(1, 0);
        m.fail();
        assert!(m.has_failed());
        assert_eq!(m.poll(), ReplayMergeAction::Done);
    }

    #[test]
    fn close_transitions_to_closed_state() {
        let mut m = ReplayMerge::new(1, 0);
        m.close();
        assert!(m.is_closed());
    }

    #[test]
    fn ignores_responses_for_wrong_correlation_id() {
        let mut m = ReplayMerge::new(1, 0);
        m.on_replay_port_resolved();
        let _ = m.poll();
        m.on_recording_position_response(1024, 0xBAD);
        // State unchanged because correlation id didn't match
        assert_eq!(m.state, ReplayMergeState::GetRecordingPosition);
    }
}
