//! `ReplayParams` — fluent options for `AeronArchive::start_replay`.
//! Direct port of `io.aeron.archive.client.ReplayParams`.

use crate::client::constants::{NULL_POSITION, REPLAY_ALL_AND_FOLLOW};
use crate::error::NULL_VALUE;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplayParams {
    pub bounding_limit_counter_id: i32,
    pub file_io_max_length: i32,
    pub position: i64,
    pub length: i64,
    pub replay_token: i64,
    pub subscription_registration_id: i64,
}

impl Default for ReplayParams {
    fn default() -> Self {
        Self::new()
    }
}

impl ReplayParams {
    pub fn new() -> Self {
        Self {
            bounding_limit_counter_id: NULL_VALUE as i32,
            file_io_max_length: NULL_VALUE as i32,
            position: NULL_POSITION,
            length: REPLAY_ALL_AND_FOLLOW,
            replay_token: NULL_VALUE,
            subscription_registration_id: NULL_VALUE,
        }
    }

    pub fn reset(&mut self) -> &mut Self {
        *self = Self::new();
        self
    }

    pub fn position(&mut self, position: i64) -> &mut Self {
        self.position = position;
        self
    }

    pub fn length(&mut self, length: i64) -> &mut Self {
        self.length = length;
        self
    }

    pub fn bounding_limit_counter_id(&mut self, id: i32) -> &mut Self {
        self.bounding_limit_counter_id = id;
        self
    }

    pub fn file_io_max_length(&mut self, max: i32) -> &mut Self {
        self.file_io_max_length = max;
        self
    }

    pub fn replay_token(&mut self, token: i64) -> &mut Self {
        self.replay_token = token;
        self
    }

    pub fn subscription_registration_id(&mut self, id: i64) {
        self.subscription_registration_id = id;
    }

    /// `true` if a bounding-limit counter is set, which selects the
    /// `BoundedReplayRequest` path on the wire.
    pub fn is_bounded(&self) -> bool {
        self.bounding_limit_counter_id != NULL_VALUE as i32
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_java() {
        let p = ReplayParams::new();
        assert_eq!(p.position, NULL_POSITION);
        assert_eq!(p.length, REPLAY_ALL_AND_FOLLOW);
        assert_eq!(p.bounding_limit_counter_id, NULL_VALUE as i32);
        assert!(!p.is_bounded());
    }

    #[test]
    fn fluent_setters() {
        let mut p = ReplayParams::new();
        p.position(100).length(200).bounding_limit_counter_id(7);
        assert_eq!(p.position, 100);
        assert_eq!(p.length, 200);
        assert!(p.is_bounded());
    }

    #[test]
    fn reset_returns_to_defaults() {
        let mut p = ReplayParams::new();
        p.position(100).length(200);
        p.reset();
        assert_eq!(p, ReplayParams::new());
    }
}
