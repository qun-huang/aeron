// P1 #13 helper: launches a single-node aeron-cluster + ClusteredServiceContainer
// against an EXTERNAL Rust archive (already running on the supplied IPC control
// channels), sends a few echo messages through the cluster, then triggers a
// snapshot, SHUTS THE CLUSTER DOWN, RE-LAUNCHES IT FROM THE CLUSTER DIR (no
// clean start), and verifies the snapshot is loaded back so the service's
// in-memory state restores correctly.
//
// Stdout convention (read by `system_cluster_with_rust_archive.rs`):
//   CLUSTER ready
//   CLUSTER message echoed id=<n>
//   CLUSTER snapshot completed snapshot_count=<n>
//   CLUSTER first phase done count_after_snapshot=<n>
//   CLUSTER recovered service messageCount=<n>
//   CLUSTER post-recovery echo received id=<n>
//   CLUSTER ok
//
// Any uncaught exception → non-zero exit + stack trace on stderr.

import io.aeron.Aeron;
import io.aeron.ExclusivePublication;
import io.aeron.Image;
import io.aeron.logbuffer.Header;
import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.ClusterControl;
import io.aeron.cluster.ConsensusModule;
import io.aeron.cluster.client.AeronCluster;
import io.aeron.cluster.client.EgressListener;
import io.aeron.cluster.codecs.CloseReason;
import io.aeron.cluster.service.ClientSession;
import io.aeron.cluster.service.Cluster;
import io.aeron.cluster.service.ClusteredService;
import io.aeron.cluster.service.ClusteredServiceContainer;
import org.agrona.CloseHelper;
import org.agrona.DirectBuffer;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.YieldingIdleStrategy;
import org.agrona.concurrent.status.AtomicCounter;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public final class JavaClusterWithRustArchive {

    static class EchoService implements ClusteredService {
        Cluster cluster;
        int messageCount = 0;
        boolean restoredFromSnapshot = false;
        final ExpandableArrayBuffer snapshotBuf = new ExpandableArrayBuffer();

        @Override
        public void onStart(final Cluster cluster, final Image snapshotImage) {
            this.cluster = cluster;
            if (snapshotImage != null) {
                final org.agrona.MutableDirectBuffer recvHolder = new ExpandableArrayBuffer();
                final io.aeron.logbuffer.FragmentHandler h = (buffer, offset, length, header) -> {
                    messageCount = buffer.getInt(offset);
                    recvHolder.putInt(0, messageCount);
                };
                while (snapshotImage.poll(h, 1) <= 0) {
                    cluster.idleStrategy().idle();
                }
                restoredFromSnapshot = true;
                System.out.println("CLUSTER recovered service messageCount=" + messageCount);
                System.out.flush();
            }
        }

        @Override public void onSessionOpen(ClientSession session, long ts) {}
        @Override public void onSessionClose(ClientSession s, long ts, CloseReason r) {}
        @Override public void onTimerEvent(long correlationId, long ts) {}
        @Override public void onRoleChange(Cluster.Role newRole) {}
        @Override public void onTerminate(Cluster cluster) {}
        @Override public void onNewLeadershipTermEvent(
                long leadershipTermId, long logPosition, long timestamp,
                long termBaseLogPosition, int leaderMemberId, int logSessionId,
                TimeUnit timeUnit, int appVersion) {}

        @Override
        public void onSessionMessage(
                final ClientSession session, final long timestamp,
                final DirectBuffer buffer, final int offset, final int length,
                final Header header) {
            messageCount++;
            // Echo back unchanged.
            while (session.offer(buffer, offset, length) < 0) {
                cluster.idleStrategy().idle();
            }
        }

        @Override
        public void onTakeSnapshot(final ExclusivePublication snapshotPublication) {
            snapshotBuf.putInt(0, messageCount);
            while (snapshotPublication.offer(snapshotBuf, 0, Integer.BYTES) < 0) {
                cluster.idleStrategy().idle();
            }
        }
    }

    static String sysReq(String k) {
        final String v = System.getProperty(k);
        if (v == null || v.isEmpty()) throw new IllegalArgumentException("Missing -D" + k);
        return v;
    }
    static int sysInt(String k, int dflt) {
        final String v = System.getProperty(k);
        return v == null ? dflt : Integer.parseInt(v);
    }

    /** Result returned from `runOnce`: the egress messageCount inside the
     *  service after this phase's messages were processed. */
    static class PhaseResult {
        int finalMessageCount;
        boolean restoredFromSnapshot;
    }

    static PhaseResult runOnce(
            final String aeronDir,
            final String clusterDir,
            final String archiveControl,
            final int archiveControlStreamId,
            final String archiveResponse,
            final int archiveResponseStreamId,
            final String replicationChannel,
            final String ingressEndpoint,
            final String memberEndpoints,
            final boolean cleanStart,
            final int messageCount,
            final boolean takeSnapshot) throws Exception {

        final Aeron aeron = Aeron.connect(new Aeron.Context()
                .aeronDirectoryName(aeronDir)
                .errorHandler(t -> t.printStackTrace(System.err)));

        final String cmResponseChannel = archiveResponse + "-cm";
        final String cscResponseChannel = archiveResponse + "-csc";
        final AeronArchive.Context cmArchiveCtx = new AeronArchive.Context()
                .aeron(aeron)
                .ownsAeronClient(false)
                .controlRequestChannel(archiveControl)
                .controlRequestStreamId(archiveControlStreamId)
                .controlResponseChannel(cmResponseChannel)
                .controlResponseStreamId(archiveResponseStreamId);
        final AeronArchive.Context cscArchiveCtx = new AeronArchive.Context()
                .aeron(aeron)
                .ownsAeronClient(false)
                .controlRequestChannel(archiveControl)
                .controlRequestStreamId(archiveControlStreamId)
                .controlResponseChannel(cscResponseChannel)
                .controlResponseStreamId(archiveResponseStreamId + 1);

        final ConsensusModule.Context cmCtx = new ConsensusModule.Context()
                .clusterDir(new java.io.File(clusterDir))
                .deleteDirOnStart(cleanStart)
                .aeronDirectoryName(aeronDir)
                .archiveContext(cmArchiveCtx)
                .replicationChannel(replicationChannel)
                .clusterMembers(memberEndpoints)
                .ingressChannel("aeron:udp?endpoint=" + ingressEndpoint)
                .errorHandler(t -> t.printStackTrace(System.err));

        final EchoService service = new EchoService();
        final ClusteredServiceContainer.Context cscCtx = new ClusteredServiceContainer.Context()
                .clusterDir(new java.io.File(clusterDir))
                .aeronDirectoryName(aeronDir)
                .archiveContext(cscArchiveCtx)
                .clusteredService(service)
                .errorHandler(t -> t.printStackTrace(System.err));

        final PhaseResult result = new PhaseResult();

        try (ConsensusModule cm = ConsensusModule.launch(cmCtx);
             ClusteredServiceContainer container = ClusteredServiceContainer.launch(cscCtx)) {

            System.out.println("CLUSTER ready");
            System.out.flush();

            final AtomicInteger egressReceived = new AtomicInteger();
            final EgressListener egress = new EgressListener() {
                @Override public void onMessage(long sid, long ts, DirectBuffer b, int off, int len, Header h) {
                    egressReceived.incrementAndGet();
                }
                @Override public void onNewLeader(long sid, long ltid, int leaderId, String endpoints) {}
            };

            try (AeronCluster client = AeronCluster.connect(new AeronCluster.Context()
                    .aeronDirectoryName(aeronDir)
                    .egressListener(egress)
                    .ingressChannel("aeron:udp?endpoint=" + ingressEndpoint)
                    .egressChannel("aeron:udp?endpoint=localhost:0")
                    .errorHandler(t -> t.printStackTrace(System.err)))) {

                final ExpandableArrayBuffer msg = new ExpandableArrayBuffer();
                final IdleStrategy idle = YieldingIdleStrategy.INSTANCE;
                for (int i = 0; i < messageCount; i++) {
                    msg.putInt(0, i);
                    while (client.offer(msg, 0, Integer.BYTES) < 0) {
                        idle.idle();
                    }
                    final long startNs = System.nanoTime();
                    while (egressReceived.get() <= i) {
                        client.pollEgress();
                        idle.idle();
                        if (System.nanoTime() - startNs > 10_000_000_000L) {
                            throw new IllegalStateException(
                                "echo timeout at i=" + i + " received=" + egressReceived.get());
                        }
                    }
                    if (cleanStart) {
                        System.out.println("CLUSTER message echoed id=" + i);
                    } else {
                        System.out.println("CLUSTER post-recovery echo received id=" + i);
                    }
                    System.out.flush();
                }

                if (takeSnapshot) {
                    final AtomicCounter snapshotCounter = cm.context().snapshotCounter();
                    final long startSnapshots = snapshotCounter.get();
                    final AtomicCounter toggle = ClusterControl.findControlToggle(
                            cm.context().aeron().countersReader(),
                            cm.context().clusterId());
                    if (toggle == null) {
                        throw new IllegalStateException("no control toggle counter");
                    }
                    ClusterControl.ToggleState.SNAPSHOT.toggle(toggle);
                    final long deadline = System.nanoTime() + 15_000_000_000L;
                    while (snapshotCounter.get() <= startSnapshots) {
                        if (System.nanoTime() > deadline) {
                            throw new IllegalStateException("snapshot did not complete");
                        }
                        idle.idle();
                    }
                    System.out.println("CLUSTER snapshot completed snapshot_count=" + snapshotCounter.get());
                    System.out.flush();
                }
            }

            // Capture state for the orchestrator.
            result.finalMessageCount = service.messageCount;
            result.restoredFromSnapshot = service.restoredFromSnapshot;
        } finally {
            CloseHelper.close(aeron);
        }
        return result;
    }

    public static void main(String[] args) throws Exception {
        final String aeronDir = sysReq("aeron.dir");
        final String clusterDir = sysReq("cluster.dir");
        final String archiveControl = sysReq("aeron.archive.control.channel");
        final int archiveControlStreamId = sysInt("aeron.archive.control.stream.id", 10);
        final String archiveResponse = sysReq("aeron.archive.control.response.channel");
        final int archiveResponseStreamId = sysInt("aeron.archive.control.response.stream.id", 19999);
        final String replicationChannel = sysReq("cluster.replication.channel");
        final String ingressEndpoint = sysReq("cluster.ingress.endpoint");
        final String memberEndpoints = sysReq("cluster.member.endpoints");
        final int initialMessages = sysInt("cluster.message.count", 5);
        final int recoveryMessages = sysInt("cluster.recovery.message.count", 3);

        // ---- Phase 1: fresh cluster, send messages, take snapshot, shut down.
        final PhaseResult firstRun = runOnce(
                aeronDir, clusterDir, archiveControl, archiveControlStreamId,
                archiveResponse, archiveResponseStreamId,
                replicationChannel, ingressEndpoint, memberEndpoints,
                /* cleanStart */ true,
                initialMessages,
                /* takeSnapshot */ true);
        System.out.println(
                "CLUSTER first phase done count_after_snapshot=" + firstRun.finalMessageCount);
        System.out.flush();
        if (firstRun.finalMessageCount != initialMessages) {
            throw new IllegalStateException(
                "phase-1 expected messageCount=" + initialMessages + " got " + firstRun.finalMessageCount);
        }

        // Let phase 1's ConsensusModule release its mark-file lock.
        // Without this sleep the second launch races and trips
        // `existing consensus module detected for clusterId=0`.
        Thread.sleep(2000);

        // ---- Phase 2: re-launch from existing cluster dir, verify recovery.
        final PhaseResult secondRun = runOnce(
                aeronDir, clusterDir, archiveControl, archiveControlStreamId,
                archiveResponse, archiveResponseStreamId,
                replicationChannel, ingressEndpoint, memberEndpoints,
                /* cleanStart */ false,
                recoveryMessages,
                /* takeSnapshot */ false);
        if (!secondRun.restoredFromSnapshot) {
            throw new IllegalStateException(
                "phase-2 expected snapshot restore but onStart received no snapshotImage");
        }
        // The service should restore messageCount=initialMessages from the
        // snapshot, then increment per recoveryMessages echo, ending at
        // initialMessages + recoveryMessages.
        final int expected = initialMessages + recoveryMessages;
        if (secondRun.finalMessageCount != expected) {
            throw new IllegalStateException(
                "phase-2 expected messageCount=" + expected + " got " + secondRun.finalMessageCount);
        }

        System.out.println("CLUSTER ok");
    }
}
