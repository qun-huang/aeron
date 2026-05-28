//! `AeronArchive` — port of `io.aeron.archive.client.AeronArchive`.
//!
//! High-level synchronous facade composing `ArchiveProxy` + the various
//! pollers. The transport plumbing is supplied by the caller via the
//! `ControlPublication` and `FragmentSource` traits (see `transport.rs`),
//! so this struct stays decoupled from rusteron-client / direct FFI.

use crate::client::archive_proxy::ArchiveProxy;
use crate::client::control_response_poller::{ControlResponseEvent, ControlResponsePoller};
use crate::client::credentials_supplier::CredentialsSupplier;
use crate::client::recording_descriptor_poller::RecordingDescriptorPoller;
use crate::client::transport::{ControlPublication, FragmentSource};
use crate::client::{ReplayParams, ReplicationParams};
use crate::error::{ArchiveError, ArchiveResult, ErrorCode};
use aeron_archive_codecs::messages::types::SourceLocation;
use aeron_archive_codecs::messages::ControlResponseCode;
use aeron_archive_codecs::messages::RecordingDescriptor;
use std::time::{Duration, Instant};

/// Configuration knobs that shape how the facade interacts with the
/// transport. Mirrors a slice of `AeronArchive.Context`.
#[derive(Debug, Clone)]
pub struct AeronArchiveContext {
    pub control_session_id: i64,
    pub message_timeout_ns: u64,
    pub max_retry_attempts: usize,
}

impl Default for AeronArchiveContext {
    fn default() -> Self {
        Self {
            control_session_id: 0,
            message_timeout_ns: 5_000_000_000,
            max_retry_attempts: 3,
        }
    }
}

/// `AeronArchive` synchronous facade. Generic over `P` (the request publication)
/// and `S` (the response fragment source).
pub struct AeronArchive<'a, P: ControlPublication + ?Sized, S: FragmentSource> {
    proxy: ArchiveProxy<'a, P>,
    response_source: &'a S,
    poller: ControlResponsePoller,
    context: AeronArchiveContext,
    next_correlation_id: i64,
}

impl<'a, P: ControlPublication + ?Sized, S: FragmentSource> AeronArchive<'a, P, S> {
    pub fn new(publication: &'a P, response_source: &'a S, context: AeronArchiveContext) -> Self {
        Self {
            proxy: ArchiveProxy::with_retries(publication, context.max_retry_attempts),
            response_source,
            poller: ControlResponsePoller::new(),
            context,
            next_correlation_id: 1,
        }
    }

    /// Drive the full client-side auth handshake against the
    /// connected archive control session. Sends `AuthConnectRequest`
    /// using the supplier's credentials; if the server replies with a
    /// `Challenge`, sends `ChallengeResponse` using the supplier's
    /// response. Returns the server-allocated `controlSessionId` on
    /// success and stores it in `self.context.control_session_id`.
    ///
    /// `response_channel` / `response_stream_id` must match the
    /// subscription that backs `response_source`.
    ///
    /// Mirrors the Java client logic in
    /// `AeronArchive.AsyncConnect.poll()` (steps SEND_CONNECT_REQUEST
    /// → AWAIT_CONNECT_RESPONSE → SEND_CHALLENGE_RESPONSE →
    /// AWAIT_CHALLENGE_RESPONSE).
    pub fn connect<C: CredentialsSupplier>(
        &mut self,
        response_channel: &str,
        response_stream_id: i32,
        version: i32,
        client_info: &str,
        mut supplier: C,
    ) -> ArchiveResult<i64> {
        let timeout = Duration::from_nanos(self.context.message_timeout_ns);
        let cor_id = self.next_correlation_id();
        let initial_creds = supplier.encoded_credentials();
        let proxy = &mut self.proxy;
        if !proxy.auth_connect(
            response_channel,
            response_stream_id,
            cor_id,
            version,
            &initial_creds,
            client_info,
        )? {
            return Err(ArchiveError::generic(
                "publication backpressured sending AuthConnectRequest",
            ));
        }
        let started = Instant::now();
        loop {
            if started.elapsed() > timeout {
                return Err(ArchiveError::generic(
                    "timed out waiting for AuthConnect response",
                ));
            }
            self.poller.poll(self.response_source, 16);
            while let Some(ev) = self.poller.take_next_event() {
                match ev {
                    ControlResponseEvent::Response(r) if r.correlation_id == cor_id => {
                        if matches!(r.code, ControlResponseCode::Ok) {
                            self.context.control_session_id = r.relevant_id;
                            return Ok(r.relevant_id);
                        }
                        return Err(ArchiveError::coded(
                            r.error_message.clone(),
                            ErrorCode::from_int(r.relevant_id as i32),
                        ));
                    }
                    ControlResponseEvent::Challenge(c) if c.correlation_id == cor_id => {
                        let cs_id = c.control_session_id;
                        let reply = supplier.on_challenge(&c.encoded_challenge);
                        if !self.proxy.challenge_response(cs_id, cor_id, &reply)? {
                            return Err(ArchiveError::generic(
                                "publication backpressured sending ChallengeResponse",
                            ));
                        }
                    }
                    _ => {}
                }
            }
        }
    }

    pub fn next_correlation_id(&mut self) -> i64 {
        let id = self.next_correlation_id;
        self.next_correlation_id += 1;
        id
    }

    pub fn control_session_id(&self) -> i64 {
        self.context.control_session_id
    }

    /// Internal: send + await `ControlResponse` matching `correlation_id`.
    /// Returns `relevantId` on OK; converts non-OK responses into errors.
    fn await_ok(&mut self, correlation_id: i64, attempts: usize) -> ArchiveResult<i64> {
        let resp = self
            .poller
            .await_response(self.response_source, correlation_id, attempts)
            .ok_or_else(|| ArchiveError::generic("timed out waiting for response"))?;
        match resp.code {
            ControlResponseCode::Ok => Ok(resp.relevant_id),
            ControlResponseCode::RecordingUnknown => Err(ArchiveError::coded(
                resp.error_message.clone(),
                ErrorCode::UnknownRecording,
            )),
            ControlResponseCode::SubscriptionUnknown => Err(ArchiveError::coded(
                resp.error_message.clone(),
                ErrorCode::UnknownSubscription,
            )),
            ControlResponseCode::Error | ControlResponseCode::Unknown(_) => {
                Err(ArchiveError::coded(
                    resp.error_message.clone(),
                    ErrorCode::from_int(resp.relevant_id as i32),
                ))
            }
        }
    }

    /// Start a recording, returning the subscription id.
    pub fn start_recording(
        &mut self,
        channel: &str,
        stream_id: i32,
        source_location: SourceLocation,
    ) -> ArchiveResult<i64> {
        let cid = self.next_correlation_id();
        if !self.proxy.start_recording(
            channel,
            stream_id,
            source_location,
            self.context.control_session_id,
            cid,
        )? {
            return Err(ArchiveError::generic("publication backpressured"));
        }
        self.await_ok(cid, 50_000)
    }

    /// Stop a recording by subscription id.
    pub fn stop_recording_subscription(&mut self, subscription_id: i64) -> ArchiveResult<()> {
        let cid = self.next_correlation_id();
        if !self.proxy.stop_recording_subscription(
            subscription_id,
            self.context.control_session_id,
            cid,
        )? {
            return Err(ArchiveError::generic("publication backpressured"));
        }
        self.await_ok(cid, 50_000).map(|_| ())
    }

    /// Truncate a stopped recording.
    pub fn truncate_recording(&mut self, recording_id: i64, position: i64) -> ArchiveResult<()> {
        let cid = self.next_correlation_id();
        if !self.proxy.truncate_recording(
            recording_id,
            position,
            self.context.control_session_id,
            cid,
        )? {
            return Err(ArchiveError::generic("publication backpressured"));
        }
        self.await_ok(cid, 50_000).map(|_| ())
    }

    /// Start a replay; returns the replay-session id.
    pub fn start_replay(
        &mut self,
        recording_id: i64,
        replay_channel: &str,
        replay_stream_id: i32,
        params: &ReplayParams,
    ) -> ArchiveResult<i64> {
        let cid = self.next_correlation_id();
        if !self.proxy.replay(
            recording_id,
            replay_channel,
            replay_stream_id,
            params,
            self.context.control_session_id,
            cid,
        )? {
            return Err(ArchiveError::generic("publication backpressured"));
        }
        self.await_ok(cid, 50_000)
    }

    /// Stop a replay by replay-session id.
    pub fn stop_replay(&mut self, replay_session_id: i64) -> ArchiveResult<()> {
        let cid = self.next_correlation_id();
        if !self
            .proxy
            .stop_replay(replay_session_id, self.context.control_session_id, cid)?
        {
            return Err(ArchiveError::generic("publication backpressured"));
        }
        self.await_ok(cid, 50_000).map(|_| ())
    }

    /// Issue a `replicate` and return the replication-session id.
    pub fn replicate(
        &mut self,
        src_recording_id: i64,
        src_control_stream_id: i32,
        src_control_channel: &str,
        params: &ReplicationParams,
    ) -> ArchiveResult<i64> {
        let cid = self.next_correlation_id();
        if !self.proxy.replicate(
            src_recording_id,
            src_control_stream_id,
            src_control_channel,
            params,
            self.context.control_session_id,
            cid,
        )? {
            return Err(ArchiveError::generic("publication backpressured"));
        }
        self.await_ok(cid, 50_000)
    }

    /// Stop a replication.
    pub fn stop_replication(&mut self, replication_id: i64) -> ArchiveResult<()> {
        let cid = self.next_correlation_id();
        if !self
            .proxy
            .stop_replication(replication_id, self.context.control_session_id, cid)?
        {
            return Err(ArchiveError::generic("publication backpressured"));
        }
        self.await_ok(cid, 50_000).map(|_| ())
    }

    /// `recordingPosition` query.
    pub fn recording_position(&mut self, recording_id: i64) -> ArchiveResult<i64> {
        let cid = self.next_correlation_id();
        if !self
            .proxy
            .recording_position(recording_id, self.context.control_session_id, cid)?
        {
            return Err(ArchiveError::generic("publication backpressured"));
        }
        self.await_ok(cid, 50_000)
    }

    /// `stopPosition` query.
    pub fn stop_position(&mut self, recording_id: i64) -> ArchiveResult<i64> {
        let cid = self.next_correlation_id();
        if !self
            .proxy
            .stop_position(recording_id, self.context.control_session_id, cid)?
        {
            return Err(ArchiveError::generic("publication backpressured"));
        }
        self.await_ok(cid, 50_000)
    }

    /// `findLastMatchingRecording` query.
    pub fn find_last_matching_recording(
        &mut self,
        min_recording_id: i64,
        channel: &str,
        stream_id: i32,
        session_id: i32,
    ) -> ArchiveResult<i64> {
        let cid = self.next_correlation_id();
        if !self.proxy.find_last_matching_recording(
            min_recording_id,
            channel,
            stream_id,
            session_id,
            self.context.control_session_id,
            cid,
        )? {
            return Err(ArchiveError::generic("publication backpressured"));
        }
        self.await_ok(cid, 50_000)
    }

    /// `listRecordings` query — drains descriptors into the result vector.
    pub fn list_recordings(
        &mut self,
        from_recording_id: i64,
        record_count: i32,
    ) -> ArchiveResult<Vec<RecordingDescriptor>> {
        let cid = self.next_correlation_id();
        if !self.proxy.list_recordings(
            from_recording_id,
            record_count,
            self.context.control_session_id,
            cid,
        )? {
            return Err(ArchiveError::generic("publication backpressured"));
        }
        let mut p = RecordingDescriptorPoller::new(self.context.control_session_id);
        p.reset(cid, record_count as usize);
        for i in 0..50_000 {
            let n = p.poll(self.response_source, 16);
            if p.is_dispatch_complete() {
                break;
            }
            if n == 0 && i > 0 {
                std::thread::sleep(std::time::Duration::from_micros(100));
            }
        }
        Ok(p.descriptors().to_vec())
    }

    /// `listRecording` (single id) query.
    pub fn list_recording(
        &mut self,
        recording_id: i64,
    ) -> ArchiveResult<Option<RecordingDescriptor>> {
        let cid = self.next_correlation_id();
        if !self
            .proxy
            .list_recording(recording_id, self.context.control_session_id, cid)?
        {
            return Err(ArchiveError::generic("publication backpressured"));
        }
        // Drain frames until we see either a matching descriptor or a
        // ControlResponse for our correlation id.
        for i in 0..50_000 {
            let n = self.poller.poll(self.response_source, 16);
            if n == 0 && i > 0 {
                std::thread::sleep(std::time::Duration::from_micros(100));
            }
            match self.poller.last_event() {
                Some(ControlResponseEvent::RecordingDescriptor(d))
                    if d.control_session_id == self.context.control_session_id
                        && d.correlation_id == cid =>
                {
                    return Ok(Some(d.clone()));
                }
                Some(ControlResponseEvent::Response(r))
                    if r.control_session_id == self.context.control_session_id
                        && r.correlation_id == cid =>
                {
                    if matches!(r.code, ControlResponseCode::RecordingUnknown) {
                        return Ok(None);
                    }
                }
                _ => {}
            }
        }
        Err(ArchiveError::generic(
            "timed out waiting for list_recording",
        ))
    }

    /// Close the control session.
    pub fn close(&mut self) -> ArchiveResult<()> {
        self.proxy.close_session(self.context.control_session_id)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::transport::{CapturePublication, ReplayFragmentSource};
    use aeron_archive_codecs::messages::ControlResponse;

    fn ok_response(correlation_id: i64, relevant_id: i64) -> Vec<u8> {
        let r = ControlResponse {
            control_session_id: 0,
            correlation_id,
            relevant_id,
            code: ControlResponseCode::Ok,
            ..Default::default()
        };
        let mut b = vec![0u8; r.encoded_length()];
        r.encode(&mut b).unwrap();
        b
    }

    fn err_response(correlation_id: i64, code: ControlResponseCode, msg: &str) -> Vec<u8> {
        let r = ControlResponse {
            control_session_id: 0,
            correlation_id,
            relevant_id: 0,
            code,
            error_message: msg.to_string(),
            ..Default::default()
        };
        let mut b = vec![0u8; r.encoded_length()];
        r.encode(&mut b).unwrap();
        b
    }

    #[test]
    fn start_recording_returns_relevant_id() {
        let pub_ = CapturePublication::new();
        let src = ReplayFragmentSource::new();
        // We need to push the response BEFORE calling start_recording,
        // because await_response polls the source.
        src.push(ok_response(1, 42)); // correlation_id starts at 1, relevantId=subscriptionId
        let mut a = AeronArchive::new(&pub_, &src, AeronArchiveContext::default());
        let sub_id = a
            .start_recording("aeron:udp", 7, SourceLocation::Local)
            .unwrap();
        assert_eq!(sub_id, 42);
    }

    #[test]
    fn unknown_recording_returns_typed_error() {
        let pub_ = CapturePublication::new();
        let src = ReplayFragmentSource::new();
        src.push(err_response(
            1,
            ControlResponseCode::RecordingUnknown,
            "no such recording",
        ));
        let mut a = AeronArchive::new(&pub_, &src, AeronArchiveContext::default());
        let err = a.recording_position(99).unwrap_err();
        match err {
            ArchiveError::Archive { code, .. } => assert_eq!(code, ErrorCode::UnknownRecording),
            other => panic!("unexpected: {:?}", other),
        }
    }

    #[test]
    fn list_recordings_collects_descriptors() {
        let pub_ = CapturePublication::new();
        let src = ReplayFragmentSource::new();
        for i in 0..3 {
            let d = RecordingDescriptor {
                control_session_id: 0,
                correlation_id: 1,
                recording_id: i,
                stripped_channel: "ch".into(),
                original_channel: "orig".into(),
                source_identity: "src".into(),
                ..Default::default()
            };
            let mut b = vec![0u8; d.encoded_length()];
            d.encode(&mut b).unwrap();
            src.push(b);
        }
        let mut a = AeronArchive::new(&pub_, &src, AeronArchiveContext::default());
        let recs = a.list_recordings(0, 3).unwrap();
        assert_eq!(recs.len(), 3);
        assert_eq!(recs[0].recording_id, 0);
        assert_eq!(recs[2].recording_id, 2);
    }

    #[test]
    fn list_recording_returns_none_for_unknown() {
        let pub_ = CapturePublication::new();
        let src = ReplayFragmentSource::new();
        src.push(err_response(
            1,
            ControlResponseCode::RecordingUnknown,
            "no such",
        ));
        let mut a = AeronArchive::new(&pub_, &src, AeronArchiveContext::default());
        let res = a.list_recording(99).unwrap();
        assert!(res.is_none());
    }
}
