package io.kapture.tap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.EOFException;
import java.io.IOException;
import java.net.StandardProtocolFamily;
import java.net.UnixDomainSocketAddress;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

final class TapPublisherTest {

    private static final int HEADER_SIZE = 1 + 8 + 8 + 4 + 4;
    private static final int FRAME_COUNT = 512;
    private static final int PAYLOAD_SIZE = 8 * 1024;

    @Test
    @Timeout(value = 15, unit = TimeUnit.SECONDS)
    void shutdownDrainsEveryQueuedFrame() throws Exception {
        Path directory = Files.createTempDirectory("kapture-publisher-test-");
        Path socketPath = directory.resolve("tap.sock");
        System.setProperty("kapture.tap.socket", socketPath.toString());

        ExecutorService executor = Executors.newFixedThreadPool(2);
        CountDownLatch allowReads = new CountDownLatch(1);
        try (ServerSocketChannel server = ServerSocketChannel.open(StandardProtocolFamily.UNIX)) {
            server.bind(UnixDomainSocketAddress.of(socketPath));
            Future<List<Integer>> received = executor.submit(() -> receiveFrames(server, allowReads));

            TapPublisher.start();
            awaitConnection();
            Object owner = new Object();
            for (int index = 0; index < FRAME_COUNT; index++) {
                assertTrue(TapPublisher.tryReserve(PAYLOAD_SIZE));
                byte[] payload = new byte[PAYLOAD_SIZE];
                ByteBuffer.wrap(payload).order(ByteOrder.LITTLE_ENDIAN).putInt(index);
                TapPublisher.publishReserved(owner, (byte) 0, payload);
            }

            Future<Boolean> shutdown = executor.submit(TapPublisher::shutdownAndDrain);
            awaitShutdownRequest();
            allowReads.countDown();
            assertTrue(
                    shutdown.get(5, TimeUnit.SECONDS),
                    "writer did not stop within its drain bound");
            List<Integer> frameIds = received.get(5, TimeUnit.SECONDS);
            assertEquals(FRAME_COUNT, frameIds.size());
            for (int index = 0; index < FRAME_COUNT; index++) {
                assertEquals(index, frameIds.get(index));
            }
        } finally {
            allowReads.countDown();
            TapPublisher.shutdownAndDrain();
            executor.shutdownNow();
            Files.deleteIfExists(socketPath);
            Files.deleteIfExists(directory);
        }
    }

    // -- Who may receive the tap stream --------------------------------
    // These go through TapPublisher.SocketOwner only. Touching TapPublisher
    // itself would freeze its socket path before the test above sets it.

    @Test
    void socketOwnedByTheCurrentUserMayReceive() {
        assertTrue(TapPublisher.SocketOwner.mayReceive(501, 501));
        assertTrue(TapPublisher.SocketOwner.mayReceive(0, 0));
    }

    @Test
    void socketOwnedByAnotherUserMayNotReceive() {
        assertFalse(TapPublisher.SocketOwner.mayReceive(502, 501));
        assertFalse(TapPublisher.SocketOwner.mayReceive(0, 501));
    }

    @Test
    void unknownOwnerOrUnknownCurrentUserMayNotReceive() {
        assertFalse(TapPublisher.SocketOwner.mayReceive(-1, 501));
        assertFalse(TapPublisher.SocketOwner.mayReceive(501, -1));
        assertFalse(TapPublisher.SocketOwner.mayReceive(-1, -1));
    }

    @Test
    void fileCreatedByThisJvmBelongsToTheCurrentUser() throws IOException {
        Path file = Files.createTempFile("kapture-owner-test-", ".sock");
        try {
            int currentUid = TapPublisher.SocketOwner.currentUid();
            assertTrue(currentUid >= 0, "current uid could not be determined");
            assertEquals(currentUid, TapPublisher.SocketOwner.uidOf(file));
        } finally {
            Files.deleteIfExists(file);
        }
    }

    @Test
    void fileOwnedByRootDoesNotBelongToAnUnprivilegedUser() {
        int currentUid = TapPublisher.SocketOwner.currentUid();
        assumeTrue(currentUid > 0, "needs an unprivileged user; uid is " + currentUid);
        int rootOwned = TapPublisher.SocketOwner.uidOf(Path.of("/"));
        assertEquals(0, rootOwned);
        assertFalse(TapPublisher.SocketOwner.mayReceive(rootOwned, currentUid));
    }

    @Test
    void missingPathHasNoOwner() {
        assertEquals(-1, TapPublisher.SocketOwner.uidOf(Path.of("/nonexistent-kapture/tap.sock")));
    }

    // The current uid is read off a file this JVM creates; where it can write
    // nothing, off the owner of its own /proc entry. The stand-ins below are a
    // directory made read-only and a link, which is what /proc/self is.

    private static Path readOnlyDirectory() throws IOException {
        Path directory = Files.createTempDirectory("kapture-owner-test-ro-");
        Files.setPosixFilePermissions(directory, PosixFilePermissions.fromString("r-xr-xr-x"));
        return directory;
    }

    private static Path linkTo(Path target) throws IOException {
        Path holder = Files.createTempDirectory("kapture-owner-test-link-");
        return Files.createSymbolicLink(holder.resolve("self"), target);
    }

    @Test
    void currentUidComesFromAFileThisJvmCreatesWhenItCanWrite() throws IOException {
        int currentUid = TapPublisher.SocketOwner.currentUid();
        assumeTrue(currentUid > 0, "needs an unprivileged user; uid is " + currentUid);
        Path writable = Files.createTempDirectory("kapture-owner-test-");
        try {
            // "/" belongs to root: had it been asked first, the answer would be 0.
            assertEquals(
                    currentUid, TapPublisher.SocketOwner.probeCurrentUid(writable, Path.of("/")));
        } finally {
            Files.deleteIfExists(writable);
        }
    }

    @Test
    void currentUidFallsBackToTheProcessDirectoryWhenNothingCanBeWritten() throws IOException {
        int currentUid = TapPublisher.SocketOwner.currentUid();
        assumeTrue(currentUid > 0, "a privileged user writes to a read-only directory");
        Path ownedByUs = Files.createTempDirectory("kapture-owner-test-");
        Path link = linkTo(ownedByUs);
        Path readOnly = readOnlyDirectory();
        try {
            assertEquals(currentUid, TapPublisher.SocketOwner.probeCurrentUid(readOnly, link));
        } finally {
            Files.deleteIfExists(link);
            Files.deleteIfExists(link.getParent());
            Files.deleteIfExists(ownedByUs);
            Files.deleteIfExists(readOnly);
        }
    }

    /** /proc/self is a link owned by root to a directory owned by the process: the link is followed. */
    @Test
    void processDirectoryOwnerIsReadThroughTheLink() throws IOException {
        int currentUid = TapPublisher.SocketOwner.currentUid();
        assumeTrue(currentUid > 0, "a privileged user writes to a read-only directory");
        Path link = linkTo(Path.of("/"));
        Path readOnly = readOnlyDirectory();
        try {
            assertEquals(0, TapPublisher.SocketOwner.probeCurrentUid(readOnly, link));
        } finally {
            Files.deleteIfExists(link);
            Files.deleteIfExists(link.getParent());
            Files.deleteIfExists(readOnly);
        }
    }

    @Test
    void currentUidIsUnknownWhenNeitherSourceIsThere() throws IOException {
        int currentUid = TapPublisher.SocketOwner.currentUid();
        assumeTrue(currentUid > 0, "a privileged user writes to a read-only directory");
        Path readOnly = readOnlyDirectory();
        try {
            assertEquals(
                    -1,
                    TapPublisher.SocketOwner.probeCurrentUid(
                            readOnly, Path.of("/nonexistent-kapture/self")));
        } finally {
            Files.deleteIfExists(readOnly);
        }
    }

    /** Linux only: the real /proc/self agrees with the file probe. Skipped elsewhere. */
    @Test
    void procSelfBelongsToTheCurrentUserOnLinux() throws IOException {
        assumeTrue(Files.isDirectory(Path.of("/proc/self")), "no /proc/self on this system");
        Path readOnly = readOnlyDirectory();
        try {
            assertEquals(
                    TapPublisher.SocketOwner.currentUid(),
                    TapPublisher.SocketOwner.probeCurrentUid(readOnly, Path.of("/proc/self")));
        } finally {
            Files.deleteIfExists(readOnly);
        }
    }

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    void connectsToASocketOwnedByTheCurrentUser() throws IOException {
        Path directory = Files.createTempDirectory("kapture-owner-test-");
        Path socketPath = directory.resolve("tap.sock");
        try (ServerSocketChannel server = ServerSocketChannel.open(StandardProtocolFamily.UNIX)) {
            server.bind(UnixDomainSocketAddress.of(socketPath));
            try (SocketChannel client =
                            TapPublisher.SocketOwner.connect(
                                    socketPath, TapPublisher.SocketOwner.currentUid());
                    SocketChannel accepted = server.accept()) {
                assertNotNull(client);
                assertNotNull(accepted);
            }
        } finally {
            Files.deleteIfExists(socketPath);
            Files.deleteIfExists(directory);
        }
    }

    /**
     * A second account is not available to a unit test, so the listener is ours and the agent is
     * told it runs as someone else: from where it stands, the socket belongs to another user.
     */
    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    void doesNotConnectToASocketOwnedByAnotherUser() throws IOException {
        Path directory = Files.createTempDirectory("kapture-owner-test-");
        Path socketPath = directory.resolve("tap.sock");
        try (ServerSocketChannel server = ServerSocketChannel.open(StandardProtocolFamily.UNIX)) {
            server.bind(UnixDomainSocketAddress.of(socketPath));
            server.configureBlocking(false);
            int someoneElse = TapPublisher.SocketOwner.currentUid() + 1;

            assertNull(TapPublisher.SocketOwner.connect(socketPath, someoneElse));
            assertNull(server.accept(), "a connection reached the listener");
        } finally {
            Files.deleteIfExists(socketPath);
            Files.deleteIfExists(directory);
        }
    }

    // -- An owner named explicitly --------------------------------------

    @Test
    void expectedOwnerIsTheCurrentUserUnlessOneIsNamed() {
        assertEquals(501, TapPublisher.SocketOwner.expectedOwner(null, 501));
        assertEquals(501, TapPublisher.SocketOwner.expectedOwner("", 501));
        assertEquals(501, TapPublisher.SocketOwner.expectedOwner("  ", 501));
        assertEquals(1000, TapPublisher.SocketOwner.expectedOwner("1000", 0));
        assertEquals(1000, TapPublisher.SocketOwner.expectedOwner(" 1000 ", 0));
        assertEquals(0, TapPublisher.SocketOwner.expectedOwner("0", 501));
    }

    /** A mistyped acceptance accepts nobody: it does not fall back to the current user. */
    @Test
    void ownerNamedWithSomethingThatIsNotAUidMatchesNoSocket() {
        for (String named : new String[] {"alice", "-1", "1000,1001", "4294967296", "0x1f"}) {
            int expected = TapPublisher.SocketOwner.expectedOwner(named, 501);
            assertEquals(-1, expected, named);
            assertFalse(TapPublisher.SocketOwner.mayReceive(501, expected), named);
        }
    }

    /** Root in a container, the developer's socket mounted: refused by default, accepted when named. */
    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    void socketOfAnotherUserIsAcceptedOnlyWhenThatUserIsNamed() throws IOException {
        int ourUid = TapPublisher.SocketOwner.currentUid();
        assumeTrue(ourUid >= 0, "current uid could not be determined");
        int jvmUser = ourUid + 1;
        Path directory = Files.createTempDirectory("kapture-owner-test-");
        Path socketPath = directory.resolve("tap.sock");
        try (ServerSocketChannel server = ServerSocketChannel.open(StandardProtocolFamily.UNIX)) {
            server.bind(UnixDomainSocketAddress.of(socketPath));
            server.configureBlocking(false);

            assertNull(TapPublisher.SocketOwner.connect(socketPath, jvmUser, null));
            assertNull(server.accept(), "a connection reached the listener");
            assertNull(
                    TapPublisher.SocketOwner.connect(
                            socketPath, jvmUser, Integer.toString(ourUid + 2)));
            assertNull(server.accept(), "a connection reached the listener");

            try (SocketChannel client =
                    TapPublisher.SocketOwner.connect(
                            socketPath, jvmUser, Integer.toString(ourUid))) {
                assertNotNull(client, "the owner was named and its socket refused");
            }
        } finally {
            Files.deleteIfExists(socketPath);
            Files.deleteIfExists(directory);
        }
    }

    /** Naming an owner replaces the default: the JVM's own user is no longer expected. */
    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    void namingAnOwnerNoLongerAcceptsTheCurrentUsersSocket() throws IOException {
        int ourUid = TapPublisher.SocketOwner.currentUid();
        assumeTrue(ourUid >= 0, "current uid could not be determined");
        Path directory = Files.createTempDirectory("kapture-owner-test-");
        Path socketPath = directory.resolve("tap.sock");
        try (ServerSocketChannel server = ServerSocketChannel.open(StandardProtocolFamily.UNIX)) {
            server.bind(UnixDomainSocketAddress.of(socketPath));
            server.configureBlocking(false);

            assertNull(
                    TapPublisher.SocketOwner.connect(
                            socketPath, ourUid, Integer.toString(ourUid + 1)));
            assertNull(server.accept(), "a connection reached the listener");
        } finally {
            Files.deleteIfExists(socketPath);
            Files.deleteIfExists(directory);
        }
    }

    @Test
    void refusalSaysHowToAcceptTheOwnerItFound() {
        Path socket = Path.of("/tmp/kapture-tap.sock");

        String byDefault = TapPublisher.SocketOwner.refusal(socket, 1000, 0, null);
        assertTrue(byDefault.contains("owned by uid 1000"), byDefault);
        assertTrue(byDefault.contains("this JVM runs as uid 0"), byDefault);
        assertTrue(byDefault.contains("-Dkapture.tap.socket.owner=1000"), byDefault);
        assertTrue(byDefault.contains("agent argument"), byDefault);
        assertTrue(byDefault.contains("credentials"), byDefault);

        String namedAnother = TapPublisher.SocketOwner.refusal(socket, 1000, 0, "1001");
        assertTrue(namedAnother.contains("kapture.tap.socket.owner names uid 1001"), namedAnother);
        assertTrue(namedAnother.contains("set it to 1000"), namedAnother);

        String notAUid = TapPublisher.SocketOwner.refusal(socket, 1000, 0, "alice");
        assertTrue(notAUid.contains("kapture.tap.socket.owner=alice is not a uid"), notAUid);
        assertTrue(notAUid.contains("set it to 1000"), notAUid);
    }

    // -- Which uid this JVM runs as: three sources, in order --------------

    /** The operating system is asked first: the file probe here would have answered our uid. */
    @Test
    void currentUidIsAskedOfTheOperatingSystemFirst() throws IOException {
        Path writable = Files.createTempDirectory("kapture-owner-test-");
        try {
            assertEquals(
                    4242,
                    TapPublisher.SocketOwner.resolveCurrentUid(() -> 4242, writable, Path.of("/")));
        } finally {
            Files.deleteIfExists(writable);
        }
    }

    @Test
    void currentUidFallsBackToTheFileProbeWhenTheOperatingSystemCannotBeAsked()
            throws IOException {
        int currentUid = TapPublisher.SocketOwner.currentUid();
        assumeTrue(currentUid > 0, "needs an unprivileged user; uid is " + currentUid);
        Path writable = Files.createTempDirectory("kapture-owner-test-");
        try {
            assertEquals(
                    currentUid,
                    TapPublisher.SocketOwner.resolveCurrentUid(() -> -1, writable, Path.of("/")));
        } finally {
            Files.deleteIfExists(writable);
        }
    }

    /** A runtime image without jdk.security.auth: the class is not there, and that is not an error. */
    @Test
    void uidSourceThatIsNotInThisRuntimeIsUnknownNotAnError() {
        assertEquals(-1, TapPublisher.SocketOwner.uidFrom("no.such.module.UnixSystem"));
        // There, but with no getUid() to call.
        assertEquals(-1, TapPublisher.SocketOwner.uidFrom("java.lang.Object"));
    }

    /**
     * Where the JDK has the module, the reflective call goes through and agrees with the owner
     * of a new file. Whether the module is there is asked of the runtime, not of the call: a
     * call that stopped working must fail this test, not skip it.
     */
    @Test
    void operatingSystemUidAgreesWithTheOwnerOfANewFile() throws IOException {
        assumeTrue(
                ModuleLayer.boot().findModule("jdk.security.auth").isPresent(),
                "jdk.security.auth is not in this runtime");
        assumeTrue(
                FileSystems.getDefault().supportedFileAttributeViews().contains("unix"),
                "not a Unix: no UnixSystem in jdk.security.auth");
        Path file = Files.createTempFile("kapture-owner-test-", ".probe");
        try {
            int fromOs = TapPublisher.SocketOwner.uidFromOperatingSystem();
            assertTrue(fromOs >= 0, "getuid could not be read through jdk.security.auth");
            assertEquals(TapPublisher.SocketOwner.uidOf(file), fromOs);
        } finally {
            Files.deleteIfExists(file);
        }
    }

    /**
     * A directory others can write to and that is not sticky: whoever replaces the probe file
     * before its owner is read hands this JVM their own uid. Not asked there.
     */
    @Test
    void fileProbeIsNotTrustedWhereOthersCanReplaceItsFile() throws IOException {
        Path shared = Files.createTempDirectory("kapture-owner-test-");
        try {
            Files.setAttribute(shared, "unix:mode", 0777);
            assertTrue(TapPublisher.SocketOwner.entriesCanBeReplacedByOthers(shared));
            assertEquals(
                    -1,
                    TapPublisher.SocketOwner.probeCurrentUid(
                            shared, Path.of("/nonexistent-kapture/self")));

            // Sticky, as /tmp is: only the owner of an entry replaces it.
            Files.setAttribute(shared, "unix:mode", 01777);
            assertFalse(TapPublisher.SocketOwner.entriesCanBeReplacedByOthers(shared));
            int currentUid = TapPublisher.SocketOwner.currentUid();
            assumeTrue(currentUid > 0, "needs an unprivileged user; uid is " + currentUid);
            assertEquals(
                    currentUid,
                    TapPublisher.SocketOwner.probeCurrentUid(
                            shared, Path.of("/nonexistent-kapture/self")));
        } finally {
            Files.deleteIfExists(shared);
        }
    }

    // -- The check as the publisher itself applies it -------------------
    // TapPublisher reads its socket path and the owner it expects once, when the
    // class loads, and runs once per JVM. The tests above stop at SocketOwner;
    // these start the real publisher in a JVM of its own and watch what it does
    // with a listener of ours, which is where a tryConnect() that connects
    // without asking would show.

    /** The publisher, alone in a JVM, until that JVM is killed. */
    static final class PublisherProcess {
        private PublisherProcess() {}

        public static void main(String[] args) throws InterruptedException {
            TapPublisher.start();
            Thread.sleep(Long.MAX_VALUE);
        }
    }

    /** A JVM running the publisher against {@code socketPath}, told to expect {@code owner}. */
    private static Process startPublisher(Path socketPath, String owner) throws IOException {
        List<String> command = new ArrayList<>();
        command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
        command.add("-cp");
        command.add(
                System.getProperty(
                        "surefire.test.class.path", System.getProperty("java.class.path")));
        command.add("-Dkapture.tap.socket=" + socketPath);
        if (owner != null) command.add("-Dkapture.tap.socket.owner=" + owner);
        command.add(PublisherProcess.class.getName());
        return new ProcessBuilder(command).redirectOutput(ProcessBuilder.Redirect.DISCARD).start();
    }

    /** Collects what the process writes on stderr, line by line, as it comes. */
    private static ConcurrentLinkedQueue<String> stderrOf(Process process) {
        ConcurrentLinkedQueue<String> lines = new ConcurrentLinkedQueue<>();
        Thread reader =
                new Thread(
                        () -> {
                            try (BufferedReader err =
                                    new BufferedReader(
                                            new InputStreamReader(
                                                    process.getErrorStream(),
                                                    StandardCharsets.UTF_8))) {
                                String line;
                                while ((line = err.readLine()) != null) lines.add(line);
                            } catch (IOException ignored) {
                                // The process was killed: nothing more to read.
                            }
                        },
                        "publisher-stderr");
        reader.setDaemon(true);
        reader.start();
        return lines;
    }

    private static String refusalIn(ConcurrentLinkedQueue<String> stderr) {
        for (String line : stderr) {
            if (line.contains("refusing tap socket")) return line;
        }
        return null;
    }

    /**
     * A second account is not available to a unit test, so the listener is ours and the
     * publisher is told to expect another owner: from where it stands, the socket at its
     * path is someone else's. It must say so and send nothing.
     */
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void publisherDoesNotConnectToASocketOwnedByAnotherUserThanTheOneExpected() throws Exception {
        int ourUid = TapPublisher.SocketOwner.currentUid();
        assumeTrue(ourUid >= 0, "current uid could not be determined");
        Path directory = Files.createTempDirectory("kapture-owner-test-");
        Path socketPath = directory.resolve("tap.sock");
        Process publisher = null;
        try (ServerSocketChannel server = ServerSocketChannel.open(StandardProtocolFamily.UNIX)) {
            server.bind(UnixDomainSocketAddress.of(socketPath));
            server.configureBlocking(false);
            publisher = startPublisher(socketPath, Integer.toString(ourUid + 1));
            ConcurrentLinkedQueue<String> stderr = stderrOf(publisher);

            String refusal = null;
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (refusal == null && System.nanoTime() < deadline) {
                assertNull(server.accept(), "the publisher connected to a socket it does not expect");
                assertTrue(publisher.isAlive(), "the publisher exited: " + stderr);
                refusal = refusalIn(stderr);
                Thread.sleep(10);
            }
            assertNotNull(refusal, "the publisher neither connected nor said why: " + stderr);
            assertNull(server.accept(), "the publisher connected after refusing");
            assertTrue(refusal.contains("owned by uid " + ourUid), refusal);
            assertTrue(refusal.contains("kapture.tap.socket.owner"), refusal);
        } finally {
            if (publisher != null) publisher.destroyForcibly();
            Files.deleteIfExists(socketPath);
            Files.deleteIfExists(directory);
        }
    }

    /** The other half: told to expect the owner the socket has, the publisher connects. */
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void publisherConnectsToASocketOwnedByTheUserItIsToldToExpect() throws Exception {
        int ourUid = TapPublisher.SocketOwner.currentUid();
        assumeTrue(ourUid >= 0, "current uid could not be determined");
        Path directory = Files.createTempDirectory("kapture-owner-test-");
        Path socketPath = directory.resolve("tap.sock");
        Process publisher = null;
        try (ServerSocketChannel server = ServerSocketChannel.open(StandardProtocolFamily.UNIX)) {
            server.bind(UnixDomainSocketAddress.of(socketPath));
            server.configureBlocking(false);
            publisher = startPublisher(socketPath, Integer.toString(ourUid));
            ConcurrentLinkedQueue<String> stderr = stderrOf(publisher);

            SocketChannel accepted = null;
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (accepted == null && System.nanoTime() < deadline) {
                assertTrue(publisher.isAlive(), "the publisher exited: " + stderr);
                accepted = server.accept();
                Thread.sleep(10);
            }
            assertNotNull(accepted, "the publisher did not connect: " + stderr);
            accepted.close();
            assertNull(refusalIn(stderr), "the publisher refused its own user's socket");
        } finally {
            if (publisher != null) publisher.destroyForcibly();
            Files.deleteIfExists(socketPath);
            Files.deleteIfExists(directory);
        }
    }

    private static void awaitShutdownRequest() throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
        while (System.nanoTime() < deadline) {
            if (!TapPublisher.tryReserve(1)) return;
            TapPublisher.releaseReservation(1);
            Thread.sleep(1);
        }
        throw new AssertionError("publisher did not begin shutdown");
    }

    private static void awaitConnection() throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            if (TapPublisher.tryReserve(1)) {
                TapPublisher.releaseReservation(1);
                return;
            }
            Thread.sleep(10);
        }
        throw new AssertionError("publisher did not connect to the test socket");
    }

    private static List<Integer> receiveFrames(ServerSocketChannel server, CountDownLatch allowReads)
            throws IOException, InterruptedException {
        List<Integer> frameIds = new ArrayList<>();
        try (SocketChannel channel = server.accept()) {
            allowReads.await();
            ByteBuffer header = ByteBuffer.allocate(HEADER_SIZE).order(ByteOrder.LITTLE_ENDIAN);
            while (readHeader(channel, header)) {
                byte direction = header.get();
                header.getLong();
                header.getLong();
                header.getInt();
                int payloadLength = header.getInt();
                ByteBuffer payload =
                        ByteBuffer.allocate(payloadLength).order(ByteOrder.LITTLE_ENDIAN);
                readFully(channel, payload);
                payload.flip();
                if (direction == 0) frameIds.add(payload.getInt());
            }
        }
        return frameIds;
    }

    private static boolean readHeader(SocketChannel channel, ByteBuffer header) throws IOException {
        header.clear();
        while (header.hasRemaining()) {
            int read = channel.read(header);
            if (read < 0) {
                if (header.position() == 0) return false;
                throw new EOFException("partial tap frame header");
            }
        }
        header.flip();
        return true;
    }

    private static void readFully(SocketChannel channel, ByteBuffer buffer) throws IOException {
        while (buffer.hasRemaining()) {
            if (channel.read(buffer) < 0) throw new EOFException("partial tap frame payload");
        }
    }
}
