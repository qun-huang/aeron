//! `ReplicationSession` — port of `io.aeron.archive.ReplicationSession`
//! state machine.
//!
//! Drives a recording replication from a source archive into the local
//! archive. Like `ReplayMerge` (client side), the FSM here is pure state +
//! actions; the conductor is responsible for executing the actions through
//! its `AeronArchive` source and target connections.

use crate::error::NULL_VALUE;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplicationSessionState {
    Init,
    Connecting,
    SrcRecordingPosition,
    Replicate,
    Replicating,
    /// Replication caught up; waiting for live merge if requested.
    Caughtup,
    Stopped,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplicationAction {
    Nothing,
    /// Connect to source archive (caller knows the endpoint from
    /// `ReplicateRequest2`).
    ConnectSourceArchive,
    /// Query the source archive for `recording_id`'s stop position.
    QuerySourceStopPosition,
    /// Start a replay from the source.
    StartSourceReplay {
        position: i64,
        length: i64,
    },
    /// Stop the source replay.
    StopSourceReplay {
        replay_session_id: i64,
    },
    /// Notify caller the replication has caught up to the target stop
    /// position.
    Caughtup,
    /// Replication is fully done.
    Done,
}

pub struct ReplicationSession {
    pub session_id: i64,
    pub src_recording_id: i64,
    pub dst_recording_id: i64,
    pub stop_position: i64,
    pub channel_tag_id: i64,
    pub subscription_tag_id: i64,
    pub current_position: i64,
    pub replay_session_id: i64,
    state: ReplicationSessionState,
    pub failure_reason: Option<String>,
}

impl ReplicationSession {
    pub fn new(
        session_id: i64,
        src_recording_id: i64,
        dst_recording_id: i64,
        stop_position: i64,
    ) -> Self {
        Self {
            session_id,
            src_recording_id,
            dst_recording_id,
            stop_position,
            channel_tag_id: NULL_VALUE,
            subscription_tag_id: NULL_VALUE,
            current_position: NULL_VALUE,
            replay_session_id: NULL_VALUE,
            state: ReplicationSessionState::Init,
            failure_reason: None,
        }
    }

    pub fn state(&self) -> ReplicationSessionState {
        self.state
    }

    pub fn is_done(&self) -> bool {
        matches!(
            self.state,
            ReplicationSessionState::Stopped | ReplicationSessionState::Failed
        )
    }

    pub fn poll(&mut self) -> ReplicationAction {
        match self.state {
            ReplicationSessionState::Init => {
                self.state = ReplicationSessionState::Connecting;
                ReplicationAction::ConnectSourceArchive
            }
            ReplicationSessionState::Connecting => ReplicationAction::Nothing,
            ReplicationSessionState::SrcRecordingPosition => {
                ReplicationAction::QuerySourceStopPosition
            }
            ReplicationSessionState::Replicate => {
                let length = if self.stop_position == NULL_VALUE {
                    -1
                } else {
                    self.stop_position - self.current_position.max(0)
                };
                self.state = ReplicationSessionState::Replicating;
                ReplicationAction::StartSourceReplay {
                    position: self.current_position.max(0),
                    length,
                }
            }
            ReplicationSessionState::Replicating => {
                if self.stop_position != NULL_VALUE && self.current_position >= self.stop_position {
                    self.state = ReplicationSessionState::Caughtup;
                    ReplicationAction::StopSourceReplay {
                        replay_session_id: self.replay_session_id,
                    }
                } else {
                    ReplicationAction::Nothing
                }
            }
            ReplicationSessionState::Caughtup => ReplicationAction::Caughtup,
            ReplicationSessionState::Stopped | ReplicationSessionState::Failed => {
                ReplicationAction::Done
            }
        }
    }

    pub fn on_connected(&mut self) {
        self.state = ReplicationSessionState::SrcRecordingPosition;
    }

    pub fn on_source_stop_position(&mut self, position: i64) {
        if self.stop_position == NULL_VALUE {
            self.stop_position = position;
        }
        self.state = ReplicationSessionState::Replicate;
    }

    pub fn on_replay_started(&mut self, replay_session_id: i64) {
        self.replay_session_id = replay_session_id;
    }

    pub fn on_progress(&mut self, current_position: i64) {
        self.current_position = current_position;
    }

    pub fn on_replay_stopped(&mut self) {
        self.state = ReplicationSessionState::Stopped;
    }

    pub fn on_failure<S: Into<String>>(&mut self, reason: S) {
        self.failure_reason = Some(reason.into());
        self.state = ReplicationSessionState::Failed;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn happy_path_replication() {
        let mut s = ReplicationSession::new(1, 7, NULL_VALUE, 1024);
        // Init → Connecting
        assert_eq!(s.poll(), ReplicationAction::ConnectSourceArchive);
        s.on_connected();
        // SrcRecordingPosition
        assert_eq!(s.poll(), ReplicationAction::QuerySourceStopPosition);
        s.on_source_stop_position(2048);
        // Replicate
        let action = s.poll();
        match action {
            ReplicationAction::StartSourceReplay {
                position: 0,
                length: 1024,
            } => {}
            other => panic!("unexpected: {:?}", other),
        }
        s.on_replay_started(99);
        s.on_progress(512);
        // Still replicating
        assert_eq!(s.poll(), ReplicationAction::Nothing);
        s.on_progress(1024);
        let action = s.poll();
        assert!(matches!(action, ReplicationAction::StopSourceReplay { .. }));
        // Caughtup state
        assert_eq!(s.poll(), ReplicationAction::Caughtup);
        s.on_replay_stopped();
        assert!(s.is_done());
    }

    #[test]
    fn failure_path() {
        let mut s = ReplicationSession::new(1, 7, NULL_VALUE, 1024);
        s.poll();
        s.on_failure("source unreachable");
        assert!(s.is_done());
        assert_eq!(s.failure_reason.as_deref(), Some("source unreachable"));
    }
}
