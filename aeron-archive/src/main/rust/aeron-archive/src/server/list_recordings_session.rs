//! `ListRecordingsSession`, `ListRecordingsForUriSession`,
//! `ListRecordingByIdSession`. Direct ports of the corresponding Java
//! sessions, all of which pull descriptors from the catalog and stream
//! them back through `ControlResponseProxy`.

use crate::catalog::Catalog;
use crate::error::ArchiveResult;
use crate::server::control_response_proxy::ControlResponseProxy;
use crate::server::publication::RecordingEventsPublication;
use crate::server::session::Session;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ListState {
    Init,
    Sending,
    Done,
}

/// `ListRecordingsSession` — paginate descriptors by recording id range.
pub struct ListRecordingsSession<'a, P: RecordingEventsPublication + 'static> {
    correlation_id: i64,
    control_session_id: i64,
    from_recording_id: i64,
    record_count: i32,
    sent: i32,
    catalog: &'a Catalog,
    proxy: &'a mut ControlResponseProxy<P>,
    state: ListState,
}

impl<'a, P: RecordingEventsPublication + 'static> ListRecordingsSession<'a, P> {
    pub fn new(
        control_session_id: i64,
        correlation_id: i64,
        from_recording_id: i64,
        record_count: i32,
        catalog: &'a Catalog,
        proxy: &'a mut ControlResponseProxy<P>,
    ) -> Self {
        Self {
            correlation_id,
            control_session_id,
            from_recording_id,
            record_count,
            sent: 0,
            catalog,
            proxy,
            state: ListState::Init,
        }
    }

    /// Drive the session forward. Returns `true` while there is still work
    /// (matches the Java `Session.doWork() > 0` semantics).
    pub fn run(&mut self) -> ArchiveResult<()> {
        loop {
            match self.state {
                ListState::Init => self.state = ListState::Sending,
                ListState::Sending => {
                    if self.sent >= self.record_count {
                        self.state = ListState::Done;
                        continue;
                    }
                    let recording_id = self.from_recording_id + self.sent as i64;
                    if recording_id >= self.catalog.next_recording_id() {
                        // Past the end: send RECORDING_UNKNOWN if nothing was
                        // ever sent, else just terminate.
                        if self.sent == 0 {
                            self.proxy.send_recording_unknown(
                                self.control_session_id,
                                self.correlation_id,
                                recording_id,
                            )?;
                        } else {
                            self.proxy.send_ok(
                                self.control_session_id,
                                self.correlation_id,
                                self.sent as i64,
                                0,
                            )?;
                        }
                        self.state = ListState::Done;
                        continue;
                    }
                    let mut sent_this_iter = false;
                    let _found =
                        self.catalog
                            .for_entry(recording_id, |_, header, descriptor| {
                                if header.state
                                    == aeron_archive_codecs::messages::types::RecordingState::Valid
                                {
                                    // Re-stamp the descriptor with the request's session/correlation
                                    let mut d = descriptor.clone();
                                    d.control_session_id = self.control_session_id;
                                    d.correlation_id = self.correlation_id;
                                    // Send and ignore failure here; pollers will retry.
                                    let _ = self.proxy.send_descriptor(&d);
                                    sent_this_iter = true;
                                }
                            })?;
                    if sent_this_iter {
                        self.sent += 1;
                    } else {
                        // Skip non-VALID entries by advancing.
                        self.sent += 1;
                    }
                }
                ListState::Done => break,
            }
        }
        Ok(())
    }
}

/// `ListRecordingsForUriSession` — same shape but filters by stream id +
/// channel substring fragment.
pub struct ListRecordingsForUriSession<'a, P: RecordingEventsPublication + 'static> {
    correlation_id: i64,
    control_session_id: i64,
    from_recording_id: i64,
    record_count: i32,
    stream_id: i32,
    channel_fragment: Vec<u8>,
    sent: i32,
    matched: i32,
    catalog: &'a Catalog,
    proxy: &'a mut ControlResponseProxy<P>,
    state: ListState,
}

impl<'a, P: RecordingEventsPublication + 'static> ListRecordingsForUriSession<'a, P> {
    pub fn new(
        control_session_id: i64,
        correlation_id: i64,
        from_recording_id: i64,
        record_count: i32,
        stream_id: i32,
        channel_fragment: Vec<u8>,
        catalog: &'a Catalog,
        proxy: &'a mut ControlResponseProxy<P>,
    ) -> Self {
        Self {
            correlation_id,
            control_session_id,
            from_recording_id,
            record_count,
            stream_id,
            channel_fragment,
            sent: 0,
            matched: 0,
            catalog,
            proxy,
            state: ListState::Init,
        }
    }

    pub fn run(&mut self) -> ArchiveResult<()> {
        loop {
            match self.state {
                ListState::Init => self.state = ListState::Sending,
                ListState::Sending => {
                    if self.matched >= self.record_count {
                        self.state = ListState::Done;
                        continue;
                    }
                    let candidate = self.from_recording_id + self.sent as i64;
                    if candidate >= self.catalog.next_recording_id() {
                        // End of catalog reached: send tally as OK relevantId
                        self.proxy.send_ok(
                            self.control_session_id,
                            self.correlation_id,
                            self.matched as i64,
                            0,
                        )?;
                        self.state = ListState::Done;
                        continue;
                    }
                    let mut should_send: Option<
                        aeron_archive_codecs::messages::RecordingDescriptor,
                    > = None;
                    let _ = self.catalog.for_entry(candidate, |_, header, descriptor| {
                        if header.state
                            == aeron_archive_codecs::messages::types::RecordingState::Valid
                            && descriptor.stream_id == self.stream_id
                            && crate::catalog::original_channel_contains(
                                descriptor,
                                &self.channel_fragment,
                            )
                        {
                            let mut d = descriptor.clone();
                            d.control_session_id = self.control_session_id;
                            d.correlation_id = self.correlation_id;
                            should_send = Some(d);
                        }
                    })?;
                    if let Some(d) = should_send {
                        self.proxy.send_descriptor(&d)?;
                        self.matched += 1;
                    }
                    self.sent += 1;
                }
                ListState::Done => break,
            }
        }
        Ok(())
    }
}

/// `ListRecordingByIdSession` — fetch one descriptor by id.
pub struct ListRecordingByIdSession<'a, P: RecordingEventsPublication + 'static> {
    correlation_id: i64,
    control_session_id: i64,
    recording_id: i64,
    catalog: &'a Catalog,
    proxy: &'a mut ControlResponseProxy<P>,
    done: bool,
}

impl<'a, P: RecordingEventsPublication + 'static> ListRecordingByIdSession<'a, P> {
    pub fn new(
        control_session_id: i64,
        correlation_id: i64,
        recording_id: i64,
        catalog: &'a Catalog,
        proxy: &'a mut ControlResponseProxy<P>,
    ) -> Self {
        Self {
            correlation_id,
            control_session_id,
            recording_id,
            catalog,
            proxy,
            done: false,
        }
    }

    pub fn run(&mut self) -> ArchiveResult<()> {
        if self.done {
            return Ok(());
        }
        let mut to_send: Option<aeron_archive_codecs::messages::RecordingDescriptor> = None;
        let _found = self
            .catalog
            .for_entry(self.recording_id, |_, header, descriptor| {
                if header.state == aeron_archive_codecs::messages::types::RecordingState::Valid {
                    let mut d = descriptor.clone();
                    d.control_session_id = self.control_session_id;
                    d.correlation_id = self.correlation_id;
                    to_send = Some(d);
                }
            })?;
        if let Some(d) = to_send {
            self.proxy.send_descriptor(&d)?;
            self.proxy
                .send_ok(self.control_session_id, self.correlation_id, 1, 0)?;
        } else {
            self.proxy.send_recording_unknown(
                self.control_session_id,
                self.correlation_id,
                self.recording_id,
            )?;
        }
        self.done = true;
        Ok(())
    }
}

/// Adapter to make these `run()`-style sessions usable from a
/// `SessionWorker`. The runner calls `run()` once on first `do_work` and
/// then transitions to `done`.
pub struct OneShotRunner<F: FnMut() -> ArchiveResult<()> + Send> {
    session_id: i64,
    work: Option<F>,
}

impl<F: FnMut() -> ArchiveResult<()> + Send> OneShotRunner<F> {
    pub fn new(session_id: i64, work: F) -> Self {
        Self {
            session_id,
            work: Some(work),
        }
    }
}

impl<F: FnMut() -> ArchiveResult<()> + Send> Session for OneShotRunner<F> {
    fn session_id(&self) -> i64 {
        self.session_id
    }
    fn is_done(&self) -> bool {
        self.work.is_none()
    }
    fn do_work(&mut self) -> usize {
        if let Some(mut w) = self.work.take() {
            let _ = w();
            1
        } else {
            0
        }
    }
    fn abort(&mut self, _reason: &str) {
        self.work = None;
    }
    fn close(&mut self) {}
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::SystemEpochClock;
    use crate::server::publication::MockPublication;
    use aeron_archive_codecs::buffer::Slice;
    use aeron_archive_codecs::header::MessageHeaderDecoder;
    use std::sync::Arc;
    use tempfile::tempdir;

    struct ArcPub(Arc<MockPublication>);
    impl RecordingEventsPublication for ArcPub {
        fn offer(&self, b: &[u8]) -> bool {
            self.0.offer(b)
        }
    }

    fn fresh_catalog(dir: &std::path::Path) -> Catalog {
        Catalog::open(
            dir,
            crate::catalog::DEFAULT_CAPACITY,
            Box::new(SystemEpochClock),
            None,
            0,
        )
        .unwrap()
    }

    #[test]
    fn list_recordings_paginates() {
        let dir = tempdir().unwrap();
        let mut c = fresh_catalog(dir.path());
        for i in 0..5 {
            c.add_new_active_recording(
                0,
                100 + i,
                0,
                64 * 1024 * 1024,
                64 * 1024,
                1408,
                10 + i as i32,
                20 + i as i32,
                "ch",
                "orig",
                "src",
            )
            .unwrap();
        }
        let pub_ = Arc::new(MockPublication::new());
        let mut proxy = ControlResponseProxy::new(ArcPub(pub_.clone()));
        let mut sess = ListRecordingsSession::new(1, 99, 1, 3, &c, &mut proxy);
        sess.run().unwrap();
        let frames = pub_.frames();
        // 3 descriptors expected.
        let descriptor_id = aeron_archive_codecs::messages::RecordingDescriptor::TEMPLATE_ID;
        let count = frames
            .iter()
            .filter(|f| MessageHeaderDecoder::wrap(Slice::new(f), 0).template_id() == descriptor_id)
            .count();
        assert_eq!(count, 3);
    }

    #[test]
    fn list_by_id_returns_recording_unknown_for_missing() {
        let dir = tempdir().unwrap();
        let c = fresh_catalog(dir.path());
        let pub_ = Arc::new(MockPublication::new());
        let mut proxy = ControlResponseProxy::new(ArcPub(pub_.clone()));
        let mut sess = ListRecordingByIdSession::new(1, 99, 7, &c, &mut proxy);
        sess.run().unwrap();
        let frames = pub_.frames();
        assert_eq!(frames.len(), 1);
        let resp = aeron_archive_codecs::messages::ControlResponse::decode(Slice::new(&frames[0]))
            .unwrap();
        assert_eq!(
            resp.code,
            aeron_archive_codecs::messages::ControlResponseCode::RecordingUnknown
        );
    }

    #[test]
    fn list_recordings_for_uri_filters_by_stream_id() {
        let dir = tempdir().unwrap();
        let mut c = fresh_catalog(dir.path());
        // 3 recordings, 2 stream_id=7, 1 stream_id=99
        c.add_new_active_recording(
            0,
            100,
            0,
            64 * 1024 * 1024,
            64 * 1024,
            1408,
            1,
            7,
            "ch",
            "aeron:udp?endpoint=h:1",
            "src",
        )
        .unwrap();
        c.add_new_active_recording(
            0,
            100,
            0,
            64 * 1024 * 1024,
            64 * 1024,
            1408,
            1,
            99,
            "ch",
            "aeron:udp?endpoint=h:2",
            "src",
        )
        .unwrap();
        c.add_new_active_recording(
            0,
            100,
            0,
            64 * 1024 * 1024,
            64 * 1024,
            1408,
            1,
            7,
            "ch",
            "aeron:udp?endpoint=h:3",
            "src",
        )
        .unwrap();
        let pub_ = Arc::new(MockPublication::new());
        let mut proxy = ControlResponseProxy::new(ArcPub(pub_.clone()));
        let mut sess =
            ListRecordingsForUriSession::new(1, 99, 0, 10, 7, b"endpoint".to_vec(), &c, &mut proxy);
        sess.run().unwrap();
        let frames = pub_.frames();
        let descriptor_id = aeron_archive_codecs::messages::RecordingDescriptor::TEMPLATE_ID;
        let count = frames
            .iter()
            .filter(|f| MessageHeaderDecoder::wrap(Slice::new(f), 0).template_id() == descriptor_id)
            .count();
        assert_eq!(count, 2);
    }
}
