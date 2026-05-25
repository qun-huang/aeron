// Connects to a Java archive via AeronArchive client, lists every
// recording in the catalog, and verifies properties for the
// expected recording (id 0 by default).
//
// Used by `system_java_reads_rust_dir.rs` — the test points a Java
// archive at a Rust-produced archive directory and confirms the
// Java reader can enumerate and re-open the recordings written by
// the Rust archive-server.
//
// Required -D properties:
//   aeron.dir
//   aeron.archive.control.channel
//   aeron.archive.control.stream.id (default 10)
//   aeron.archive.control.response.channel
//   aeron.archive.control.response.stream.id (default 99)
//   reader.expected.recording.id (default 0)
//   reader.expected.stream.id           — fail if mismatch
//   reader.expected.start.position      — long, fail if mismatch
//   reader.expected.stop.position.min   — long, fail if recorded < expected
//   reader.expected.original.channel    — string, must equal exactly
//
// Exit code 0 means every assertion held.

import io.aeron.Aeron;
import io.aeron.archive.client.AeronArchive;
import io.aeron.archive.client.RecordingDescriptorConsumer;

public class JavaArchiveReader {

    public static void main(String[] args) throws Exception {
        final String aeronDir = sysReq("aeron.dir");
        final String controlChannel = sysReq("aeron.archive.control.channel");
        final int controlStreamId = sysInt("aeron.archive.control.stream.id", 10);
        final String controlResponseChannel = sysReq("aeron.archive.control.response.channel");
        final int controlResponseStreamId = sysInt("aeron.archive.control.response.stream.id", 99);
        final long expectedRecordingId = Long.parseLong(System.getProperty("reader.expected.recording.id", "0"));
        final int expectedStreamId = sysInt("reader.expected.stream.id", -1);
        final long expectedStartPosition = Long.parseLong(System.getProperty("reader.expected.start.position", "0"));
        final long expectedStopPositionMin = Long.parseLong(System.getProperty("reader.expected.stop.position.min", "0"));
        final String expectedOriginalChannel = System.getProperty("reader.expected.original.channel", "");

        final Aeron.Context aeronCtx = new Aeron.Context().aeronDirectoryName(aeronDir);
        try (Aeron aeron = Aeron.connect(aeronCtx)) {
            final AeronArchive.Context archiveCtx = new AeronArchive.Context()
                    .aeron(aeron)
                    .controlRequestChannel(controlChannel)
                    .controlRequestStreamId(controlStreamId)
                    .controlResponseChannel(controlResponseChannel)
                    .controlResponseStreamId(controlResponseStreamId)
                    .ownsAeronClient(false);

            try (AeronArchive archive = AeronArchive.connect(archiveCtx)) {
                System.out.println("READER connected control_session_id=" + archive.controlSessionId());

                // listRecordings returns the total count it observed; we
                // capture per-descriptor data in the consumer.
                final boolean[] foundExpected = { false };
                final long[] matched = new long[8]; // tiny scratch for the verification block

                RecordingDescriptorConsumer consumer = new RecordingDescriptorConsumer() {
                    @Override
                    public void onRecordingDescriptor(
                            long controlSessionId, long correlationId, long recordingId,
                            long startTimestamp, long stopTimestamp,
                            long startPosition, long stopPosition,
                            int initialTermId, int segmentFileLength, int termBufferLength,
                            int mtuLength, int sessionId, int streamId,
                            String strippedChannel, String originalChannel, String sourceIdentity) {

                        System.out.println("READER descriptor rec=" + recordingId
                                + " stream=" + streamId
                                + " start=" + startPosition + " stop=" + stopPosition
                                + " termBuf=" + termBufferLength + " segment=" + segmentFileLength
                                + " stripped='" + strippedChannel + "'"
                                + " original='" + originalChannel + "'");

                        if (recordingId == expectedRecordingId) {
                            foundExpected[0] = true;
                            // Verify mandatory fields. Use System.exit
                            // so the consumer can signal failure.
                            if (expectedStreamId >= 0 && streamId != expectedStreamId) {
                                fail("stream_id mismatch: got " + streamId + " expected " + expectedStreamId);
                            }
                            if (startPosition != expectedStartPosition) {
                                fail("start_position mismatch: got " + startPosition
                                        + " expected " + expectedStartPosition);
                            }
                            if (stopPosition < expectedStopPositionMin) {
                                fail("stop_position too small: got " + stopPosition
                                        + " expected_min " + expectedStopPositionMin);
                            }
                            if (!expectedOriginalChannel.isEmpty()
                                    && !originalChannel.equals(expectedOriginalChannel)) {
                                fail("original_channel mismatch: got '" + originalChannel
                                        + "' expected '" + expectedOriginalChannel + "'");
                            }
                            // Sanity: segment file length and term
                            // buffer length must be plausible (powers
                            // of two, non-zero) — guards against junk
                            // descriptor bytes.
                            if (segmentFileLength <= 0
                                    || (segmentFileLength & (segmentFileLength - 1)) != 0) {
                                fail("segment_file_length not power-of-two: " + segmentFileLength);
                            }
                            if (termBufferLength <= 0
                                    || (termBufferLength & (termBufferLength - 1)) != 0) {
                                fail("term_buffer_length not power-of-two: " + termBufferLength);
                            }
                            matched[0] = stopPosition;
                        }
                    }
                };

                final long fromId = 0L;
                final int recordCount = 64;
                final int returned = archive.listRecordings(fromId, recordCount, consumer);
                System.out.println("READER listRecordings returned=" + returned);

                if (!foundExpected[0]) {
                    fail("expected recording_id=" + expectedRecordingId + " not present in catalog");
                }
                System.out.println("READER OK recording=" + expectedRecordingId
                        + " stop_position=" + matched[0]);
            }
        }
    }

    private static String sysReq(String key) {
        String v = System.getProperty(key);
        if (v == null) {
            throw new RuntimeException("required -D" + key);
        }
        return v;
    }

    private static int sysInt(String key, int def) {
        String v = System.getProperty(key);
        return v == null ? def : Integer.parseInt(v);
    }

    private static void fail(String msg) {
        System.err.println("READER FAIL: " + msg);
        System.exit(2);
    }
}
