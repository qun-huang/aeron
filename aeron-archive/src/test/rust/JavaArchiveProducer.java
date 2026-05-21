// Spawns a Java AeronArchive, records N messages, stops. Leaves the
// archive directory populated so a subsequent Rust archive-server
// can open it and replay.
//
// Required -D properties:
//   aeron.dir
//   aeron.archive.dir
//   aeron.archive.control.channel
//   aeron.archive.control.stream.id (default 10)
//   aeron.archive.control.response.channel
//   aeron.archive.control.response.stream.id (default 99)
//   producer.data.channel
//   producer.data.stream.id (default 1900)
//   producer.message.count (default 1024)
//   producer.message.size (default 1024)

import io.aeron.Aeron;
import io.aeron.ExclusivePublication;
import io.aeron.archive.client.AeronArchive;
import io.aeron.archive.codecs.SourceLocation;
import org.agrona.concurrent.UnsafeBuffer;

import java.nio.ByteBuffer;

public class JavaArchiveProducer {

    public static void main(String[] args) throws Exception {
        final String aeronDir = sysReq("aeron.dir");
        final String controlChannel = sysReq("aeron.archive.control.channel");
        final int controlStreamId = sysInt("aeron.archive.control.stream.id", 10);
        final String controlResponseChannel = sysReq("aeron.archive.control.response.channel");
        final int controlResponseStreamId = sysInt("aeron.archive.control.response.stream.id", 99);
        final String dataChannel = sysReq("producer.data.channel");
        final int dataStreamId = sysInt("producer.data.stream.id", 1900);
        final int messageCount = sysInt("producer.message.count", 1024);
        final int messageSize = sysInt("producer.message.size", 1024);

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
                System.out.println("PRODUCER connected control_session_id=" + archive.controlSessionId());

                long subId = archive.startRecording(dataChannel, dataStreamId, SourceLocation.LOCAL);
                System.out.println("PRODUCER start_recording subscription_id=" + subId);

                try (ExclusivePublication pub =
                             aeron.addExclusivePublication(dataChannel, dataStreamId)) {

                    UnsafeBuffer payload =
                            new UnsafeBuffer(ByteBuffer.allocateDirect(messageSize));
                    for (int i = 0; i < messageSize; i++) payload.putByte(i, (byte) 0xA5);

                    long awaitConn = System.currentTimeMillis();
                    while (!pub.isConnected()) {
                        if (System.currentTimeMillis() - awaitConn > 5000) {
                            throw new RuntimeException("data pub never connected");
                        }
                        Thread.sleep(5);
                    }

                    for (int i = 0; i < messageCount; i++) {
                        long sentStart = System.currentTimeMillis();
                        while (pub.offer(payload) < 0) {
                            if (System.currentTimeMillis() - sentStart > 2000) {
                                throw new RuntimeException("offer timed out msg=" + i);
                            }
                            Thread.yield();
                        }
                    }

                    final long publishedPos = pub.position();
                    System.out.println("PRODUCER published bytes=" + publishedPos);

                    // Wait for archive to catch up.
                    final long recordingId = 0L;
                    long deadline = System.currentTimeMillis() + 10_000;
                    long recordedPos = 0;
                    while (true) {
                        recordedPos = archive.getRecordingPosition(recordingId);
                        if (recordedPos >= publishedPos) break;
                        if (System.currentTimeMillis() > deadline) {
                            throw new RuntimeException("archive didn't catch up rec=" + recordedPos
                                    + " pub=" + publishedPos);
                        }
                        Thread.sleep(5);
                    }
                    System.out.println("PRODUCER caught_up recorded=" + recordedPos);

                    archive.stopRecording(subId);
                    System.out.println("PRODUCER stopped_recording");
                    System.out.println("PRODUCER OK published=" + publishedPos);
                }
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
