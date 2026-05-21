// Java client → Rust archive-server interop test.
//
// Drives the Java AeronArchive client through a full record + replay
// round-trip against a Rust `archive-server` instance. The Rust test
// harness spawns this program with -cp pointing at aeron-all.jar plus
// `aeron.dir` / control-channel / data-channel as system properties,
// asserts a clean exit code, and parses stdout for the byte-count
// summary.
//
// Pass the following -D properties:
//   aeron.dir                       (driver dir)
//   aeron.archive.control.channel
//   aeron.archive.control.stream.id (default 10)
//   aeron.archive.control.response.channel
//   aeron.archive.control.response.stream.id (default 99)
//   interop.data.channel            (aeron:ipc or aeron:udp?...)
//   interop.data.stream.id          (default 1900)
//   interop.message.count           (default 256)
//   interop.message.size            (default 1024)

import io.aeron.Aeron;
import io.aeron.ExclusivePublication;
import io.aeron.FragmentAssembler;
import io.aeron.Subscription;
import io.aeron.archive.client.AeronArchive;
import io.aeron.archive.client.RecordingDescriptorConsumer;
import io.aeron.archive.codecs.SourceLocation;
import io.aeron.logbuffer.FragmentHandler;
import org.agrona.concurrent.UnsafeBuffer;
import org.agrona.concurrent.YieldingIdleStrategy;

import java.nio.ByteBuffer;

public class JavaClientInterop {

    public static void main(String[] args) throws Exception {
        final String aeronDir = sysReq("aeron.dir");
        final String controlChannel = sysReq("aeron.archive.control.channel");
        final int controlStreamId = sysInt("aeron.archive.control.stream.id", 10);
        final String controlResponseChannel = sysReq("aeron.archive.control.response.channel");
        final int controlResponseStreamId = sysInt("aeron.archive.control.response.stream.id", 99);
        final String dataChannel = sysReq("interop.data.channel");
        final int dataStreamId = sysInt("interop.data.stream.id", 1900);
        final int messageCount = sysInt("interop.message.count", 256);
        final int messageSize = sysInt("interop.message.size", 1024);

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
                System.out.println("STATUS connected control_session_id=" + archive.controlSessionId());

                // Subscribe FIRST, then offer to that channel; that makes
                // the archive's source-local subscription connect to our
                // publication promptly.
                long subscriptionId =
                        archive.startRecording(dataChannel, dataStreamId, SourceLocation.LOCAL);
                System.out.println("STATUS start_recording subscription_id=" + subscriptionId);

                try (ExclusivePublication pub =
                             aeron.addExclusivePublication(dataChannel, dataStreamId)) {

                    final UnsafeBuffer payload =
                            new UnsafeBuffer(ByteBuffer.allocateDirect(messageSize));
                    for (int i = 0; i < messageSize; i++) payload.putByte(i, (byte) 0xAB);

                    long awaitConn = System.currentTimeMillis();
                    while (!pub.isConnected()) {
                        if (System.currentTimeMillis() - awaitConn > 5000) {
                            throw new RuntimeException("data publication never connected");
                        }
                        Thread.sleep(5);
                    }

                    for (int i = 0; i < messageCount; i++) {
                        long r;
                        long sentStart = System.currentTimeMillis();
                        while ((r = pub.offer(payload)) < 0) {
                            if (System.currentTimeMillis() - sentStart > 2000) {
                                throw new RuntimeException("offer timed out msg=" + i);
                            }
                            Thread.yield();
                        }
                    }

                    final long publishedPos = pub.position();
                    System.out.println("STATUS published bytes=" + publishedPos);

                    // Discover recording_id via listRecordings. Retry
                    // briefly while the archive's recorder thread binds
                    // the image and allocates a catalog entry.
                    final long[] recordingId = {-1};
                    RecordingDescriptorConsumer consumer = (
                            controlSessionId,
                            correlationId,
                            recId,
                            startTimestamp,
                            stopTimestamp,
                            startPosition,
                            stopPosition,
                            initialTermId,
                            segmentFileLength,
                            termBufferLength,
                            mtuLength,
                            sessionId,
                            streamId,
                            strippedChannel,
                            originalChannel,
                            sourceIdentity) -> {
                        if (streamId == dataStreamId) {
                            recordingId[0] = recId;
                        }
                    };
                    long listDeadline = System.currentTimeMillis() + 10_000;
                    int found = 0;
                    while (System.currentTimeMillis() < listDeadline) {
                        found = archive.listRecordings(0, 100, consumer);
                        if (found > 0 && recordingId[0] >= 0) {
                            break;
                        }
                        Thread.sleep(10);
                    }
                    if (found < 1 || recordingId[0] < 0) {
                        throw new RuntimeException("recording not found in catalog: found=" + found);
                    }
                    System.out.println("STATUS recording_id=" + recordingId[0] + " found=" + found);

                    // Wait until archive's RecordingPosition catches up.
                    long catchUpDeadline = System.currentTimeMillis() + 10_000;
                    long recordedPos;
                    while (true) {
                        recordedPos = archive.getRecordingPosition(recordingId[0]);
                        if (recordedPos >= publishedPos) break;
                        if (System.currentTimeMillis() > catchUpDeadline) {
                            throw new RuntimeException(
                                    "archive did not catch up rec=" + recordedPos
                                            + " pub=" + publishedPos);
                        }
                        Thread.sleep(5);
                    }
                    System.out.println("STATUS caught_up recorded=" + recordedPos);

                    archive.stopRecording(subscriptionId);
                    System.out.println("STATUS stopped_recording");

                    // Replay back into a subscription and count bytes.
                    final String replayChannel = "aeron:ipc?alias=java-interop-replay";
                    final int replayStreamId = 2900;
                    long replaySessionId =
                            archive.startReplay(
                                    recordingId[0], 0L, Long.MAX_VALUE,
                                    replayChannel, replayStreamId);
                    System.out.println("STATUS start_replay session=" + replaySessionId);

                    // Drain the replay end-to-end and verify message
                    // count matches what was published.
                    try (Subscription replaySub = aeron.addSubscription(replayChannel, replayStreamId)) {
                        // FragmentHandler.length is PAYLOAD only, so we
                        // compare message counts. messageCount messages
                        // were published; expect that many back.
                        long expectedMsgs = messageCount;
                        long deadline = System.currentTimeMillis() + 15_000;
                        final long[] counters = {0L, 0L};
                        final FragmentHandler counting = (buffer, offset, length, header) -> {
                            counters[0] += length;
                            counters[1] += 1;
                        };
                        final FragmentAssembler fa = new FragmentAssembler(counting);
                        final YieldingIdleStrategy idle = new YieldingIdleStrategy();
                        while (System.currentTimeMillis() < deadline) {
                            int frags = replaySub.poll(fa, 64);
                            idle.idle(frags);
                            if (counters[1] >= expectedMsgs) {
                                break;
                            }
                        }
                        long bytesReceived = counters[0];
                        long messagesReceived = counters[1];
                        System.out.println(
                                "STATUS replay_drained bytes=" + bytesReceived
                                        + " messages=" + messagesReceived
                                        + " expected_msgs=" + expectedMsgs);
                        if (messagesReceived < expectedMsgs) {
                            throw new RuntimeException(
                                    "replay short: messages=" + messagesReceived
                                            + " expected=" + expectedMsgs);
                        }
                    }
                }
                System.out.println("STATUS OK");
            }
        }
    }

    private static String sysReq(String key) {
        String v = System.getProperty(key);
        if (v == null) throw new RuntimeException("required -D" + key);
        return v;
    }

    private static int sysInt(String key, int def) {
        String v = System.getProperty(key);
        return v == null ? def : Integer.parseInt(v);
    }
}
