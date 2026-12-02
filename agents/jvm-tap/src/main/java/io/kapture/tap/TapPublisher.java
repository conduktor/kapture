package io.kapture.tap;

import java.io.IOException;
import java.net.StandardProtocolFamily;
import java.net.UnixDomainSocketAddress;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.SocketChannel;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.Collections;
import java.util.Map;
import java.util.WeakHashMap;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntSupplier;

/**
 * Single dedicated writer thread draining a bounded queue onto a Unix Domain Socket.
 *
 * Frame layout (little-endian):
 *   u8   direction  (0 = outgoing/write, 1 = incoming/read)
 *   u64  observed_monotonic_nanos
 *   u64  emitted_monotonic_nanos
 *   u32  connection_id
 *   u32  payload_len
 *   ...  payload bytes
 *
 * The advice first reserves capacity through {@link #tryReserve(long)}. When Kapture
 * is not connected that check is a single volatile read: no payload allocation, copy,
 * connection-id lookup, or queue node is created in the application hot path.
 *
 * Once capture is active, a dropped chunk makes the Kafka byte stream impossible to
 * reassemble safely. We therefore close the UDS and clear the queue on overload/write
 * failure. Rust observes EOF and discards its partial streams before the writer
 * reconnects; it never appends a later chunk to an incomplete Kafka frame.
 *
 * The stream is plaintext Kafka, credentials included, and the socket path is a
 * name in a directory other users can write to. The writer therefore connects
 * only to a socket file owned by the user this JVM runs as, or by the user
 * {@code kapture.tap.socket.owner} names; see {@link SocketOwner}.
 */
public final class TapPublisher {

    private static final String SOCKET_PATH =
            System.getProperty("kapture.tap.socket", "/tmp/kapture-tap.sock");

    /**
     * System property, or agent argument like the socket path, naming the uid that is
     * expected to own the socket. Unset, that is the uid this JVM runs as.
     */
    static final String SOCKET_OWNER_PROPERTY = "kapture.tap.socket.owner";

    private static final String SOCKET_OWNER = System.getProperty(SOCKET_OWNER_PROPERTY);

    private static final int QUEUE_CAPACITY = 8192;
    private static final long QUEUE_BYTE_CAPACITY = 64L * 1024 * 1024;
    private static final int MAX_PAYLOAD = 16 * 1024 * 1024;
    private static final long MIN_RECONNECT_BACKOFF_MS = 100;
    private static final long MAX_RECONNECT_BACKOFF_MS = 5_000;
    private static final long SHUTDOWN_DRAIN_TIMEOUT_MS = 2_000;
    private static final long SHUTDOWN_FORCE_TIMEOUT_MS = 250;

    private static final ArrayBlockingQueue<Frame> QUEUE =
            new ArrayBlockingQueue<>(QUEUE_CAPACITY);
    private static final AtomicLong QUEUED_BYTES = new AtomicLong();
    private static final Map<Object, Integer> CONN_IDS =
            Collections.synchronizedMap(new WeakHashMap<>());
    private static final AtomicInteger NEXT_ID = new AtomicInteger(1);
    private static final AtomicBoolean STARTED = new AtomicBoolean(false);
    private static final AtomicBoolean CONNECTED = new AtomicBoolean(false);
    private static final AtomicBoolean RESET_REQUIRED = new AtomicBoolean(false);
    private static final AtomicBoolean SHUTDOWN_REQUESTED = new AtomicBoolean(false);
    private static final AtomicBoolean SHUTDOWN_REPORTED = new AtomicBoolean(false);
    private static final AtomicLong DROPPED = new AtomicLong();
    private static final AtomicBoolean WARNED_NO_SOCKET = new AtomicBoolean(false);
    private static final AtomicReference<SocketChannel> ACTIVE_CHANNEL = new AtomicReference<>();
    private static volatile Thread writerThread;

    private TapPublisher() {}

    static final class Frame {
        final byte direction;
        final long nanos;
        final int connId;
        final byte[] payload;

        Frame(byte direction, long nanos, int connId, byte[] payload) {
            this.direction = direction;
            this.nanos = nanos;
            this.connId = connId;
            this.payload = payload;
        }
    }

    public static void start() {
        if (!STARTED.compareAndSet(false, true)) return;
        Thread writer = new Thread(TapPublisher::runLoop, "kapture-tap-writer");
        writer.setDaemon(true);
        writerThread = writer;
        Runtime.getRuntime().addShutdownHook(
                new Thread(TapPublisher::shutdownAndDrain, "kapture-tap-shutdown"));
        writer.start();
    }

    /**
     * Reserve the bytes before advice allocates its copy. Returns false while capture
     * is inactive or when the bounded byte budget cannot accept the complete chunk.
     */
    public static boolean tryReserve(long payloadLength) {
        if (!CONNECTED.get() || payloadLength <= 0) return false;
        if (payloadLength > MAX_PAYLOAD) {
            poisonStream();
            return false;
        }

        while (true) {
            long current = QUEUED_BYTES.get();
            if (current > QUEUE_BYTE_CAPACITY - payloadLength) {
                poisonStream();
                return false;
            }
            if (QUEUED_BYTES.compareAndSet(current, current + payloadLength)) return true;
        }
    }

    /** Complete a reservation made by {@link #tryReserve(long)}. */
    public static void publishReserved(Object owner, byte direction, byte[] payload) {
        if (payload == null || payload.length == 0) return;
        if (!CONNECTED.get() || RESET_REQUIRED.get()) {
            releaseReservation(payload.length);
            return;
        }

        Frame frame = new Frame(direction, System.nanoTime(), connectionId(owner), payload);
        if (!QUEUE.offer(frame)) {
            releaseReservation(payload.length);
            poisonStream();
        }
    }

    /** Release a reservation when advice could not finish its payload copy. */
    public static void releaseReservation(long payloadLength) {
        if (payloadLength > 0) QUEUED_BYTES.addAndGet(-payloadLength);
    }

    private static int connectionId(Object owner) {
        synchronized (CONN_IDS) {
            Integer id = CONN_IDS.get(owner);
            if (id != null) return id;
            int newId = NEXT_ID.getAndIncrement();
            CONN_IDS.put(owner, newId);
            return newId;
        }
    }

    private static void poisonStream() {
        DROPPED.incrementAndGet();
        CONNECTED.set(false);
        RESET_REQUIRED.set(true);
    }

    private static void runLoop() {
        SocketChannel ch = null;
        long reconnectBackoffMs = MIN_RECONNECT_BACKOFF_MS;
        ByteBuffer header = ByteBuffer.allocate(1 + 8 + 8 + 4 + 4).order(ByteOrder.LITTLE_ENDIAN);

        while (!Thread.currentThread().isInterrupted()) {
            if (SHUTDOWN_REQUESTED.get() && QUEUE.isEmpty()) break;

            if (RESET_REQUIRED.getAndSet(false)) {
                CONNECTED.set(false);
                closeTrackedChannel(ch);
                ch = null;
                clearQueue();
            }

            if (ch == null || !ch.isOpen()) {
                if (SHUTDOWN_REQUESTED.get()) {
                    clearQueue();
                    break;
                }
                ch = tryConnect();
                if (ch == null) {
                    CONNECTED.set(false);
                    if (WARNED_NO_SOCKET.compareAndSet(false, true)) {
                        System.err.println("[kapture-jvm-agent] tap socket not available at "
                                + SOCKET_PATH + " — capture inactive; reconnecting in background");
                    }
                    try {
                        Thread.sleep(reconnectBackoffMs);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                    reconnectBackoffMs = Math.min(MAX_RECONNECT_BACKOFF_MS, reconnectBackoffMs * 2);
                    continue;
                }
                ACTIVE_CHANNEL.set(ch);
                reconnectBackoffMs = MIN_RECONNECT_BACKOFF_MS;
                WARNED_NO_SOCKET.set(false);
                try {
                    writeHealth(ch, header);
                } catch (IOException ioe) {
                    closeTrackedChannel(ch);
                    ch = null;
                    continue;
                }
                if (!SHUTDOWN_REQUESTED.get()) CONNECTED.set(true);
            }

            Frame frame;
            try {
                frame = QUEUE.poll(250, TimeUnit.MILLISECONDS);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                break;
            }
            if (frame == null) continue;
            releaseReservation(frame.payload.length);

            try {
                header.clear();
                header.put(frame.direction);
                header.putLong(frame.nanos);
                header.putLong(System.nanoTime());
                header.putInt(frame.connId);
                header.putInt(frame.payload.length);
                header.flip();
                writeFully(ch, new ByteBuffer[] {header, ByteBuffer.wrap(frame.payload)});
            } catch (IOException ioe) {
                DROPPED.incrementAndGet();
                CONNECTED.set(false);
                closeTrackedChannel(ch);
                ch = null;
                clearQueue();
            }
        }

        CONNECTED.set(false);
        closeTrackedChannel(ch);
        clearQueue();
    }

    /**
     * Stop accepting new frames and give the writer a bounded window to flush the
     * queue. Closing the active channel after the deadline unblocks a stalled write;
     * any abandoned frames are then counted as drops rather than silently lost.
     */
    static boolean shutdownAndDrain() {
        CONNECTED.set(false);
        SHUTDOWN_REQUESTED.set(true);

        Thread writer = writerThread;
        boolean stopped = writer == null || !writer.isAlive();
        if (!stopped && writer != Thread.currentThread()) {
            stopped = joinWriter(writer, SHUTDOWN_DRAIN_TIMEOUT_MS);
            if (!stopped) {
                closeQuietly(ACTIVE_CHANNEL.getAndSet(null));
                writer.interrupt();
                stopped = joinWriter(writer, SHUTDOWN_FORCE_TIMEOUT_MS);
            }
        }
        if (!stopped) clearQueue();
        reportDropsOnce();
        return stopped;
    }

    private static boolean joinWriter(Thread writer, long timeoutMillis) {
        try {
            writer.join(timeoutMillis);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
        return !writer.isAlive();
    }

    private static void reportDropsOnce() {
        if (!SHUTDOWN_REPORTED.compareAndSet(false, true)) return;
        long dropped = DROPPED.get();
        if (dropped > 0) {
            System.err.println("[kapture-jvm-agent] dropped frames: " + dropped);
        }
    }

    private static SocketChannel tryConnect() {
        return SocketOwner.connect(Path.of(SOCKET_PATH), SocketOwner.currentUid(), SOCKET_OWNER);
    }

    /**
     * Who may receive the tap stream.
     *
     * Kapture removes its socket when a capture stops, while this agent stays loaded
     * and keeps reconnecting. Without a check, any other local user could bind the
     * freed path and be sent the stream. Ownership of the path entry is what tells
     * Kapture's socket from theirs: in a sticky directory nobody else can create or
     * replace an entry owned by this user.
     *
     * A JVM that runs as another user than Kapture (root in a container with the
     * developer's socket mounted, a service account) is refused by that rule, and has
     * to be told whose socket to expect: {@code kapture.tap.socket.owner=<uid>}, as a
     * system property or an agent argument. Naming the owner replaces the default, it
     * does not add to it.
     *
     * Kept apart from TapPublisher's own state so it can be exercised without
     * starting the publisher.
     */
    static final class SocketOwner {

        private static final AtomicBoolean WARNED_FOREIGN_SOCKET = new AtomicBoolean(false);

        private SocketOwner() {}

        /**
         * The decision: the socket's owner is the expected one. An owner or an expected
         * user that could not be determined is a refusal.
         */
        static boolean mayReceive(int socketOwnerUid, int currentUid) {
            return socketOwnerUid >= 0 && socketOwnerUid == currentUid;
        }

        /**
         * The uid expected to own the socket: the one {@code named} by
         * {@code kapture.tap.socket.owner} when it is set, {@code currentUid} otherwise.
         * A value that is not a uid is -1, which matches no socket: a mistyped
         * acceptance must not fall back to accepting something else.
         */
        static int expectedOwner(String named, int currentUid) {
            if (named == null || named.isBlank()) return currentUid;
            try {
                int uid = Integer.parseInt(named.trim());
                return uid >= 0 ? uid : -1;
            } catch (NumberFormatException e) {
                return -1;
            }
        }

        /** What is printed, once, when the socket at the path is not the expected owner's. */
        static String refusal(Path socket, int owner, int currentUid, String named) {
            String what = "[kapture-jvm-agent] refusing tap socket " + socket
                    + ": it is owned by uid " + owner;
            String caution = " The stream is plaintext Kafka, credentials included.";
            if (named == null || named.isBlank()) {
                return what + ", this JVM runs as "
                        + (currentUid < 0 ? "an undetermined user" : "uid " + currentUid)
                        + ". If uid " + owner + " is the user who runs Kapture, start this JVM with -D"
                        + SOCKET_OWNER_PROPERTY + "=" + owner + ", or pass " + SOCKET_OWNER_PROPERTY
                        + "=" + owner + " as an agent argument." + caution;
            }
            if (expectedOwner(named, currentUid) < 0) {
                return what + ", and " + SOCKET_OWNER_PROPERTY + "=" + named.trim()
                        + " is not a uid: nothing is sent until it is one. If uid " + owner
                        + " is the user who runs Kapture, set it to " + owner + "." + caution;
            }
            return what + ", and " + SOCKET_OWNER_PROPERTY + " names uid " + named.trim()
                    + ". If uid " + owner + " is the user who runs Kapture, set it to " + owner
                    + "." + caution;
        }

        /**
         * Owner of the path entry itself, or -1 when there is none or it cannot be read.
         * Links are not followed: a link planted by someone else is theirs, wherever it points.
         */
        static int uidOf(Path path) {
            try {
                return (Integer) Files.getAttribute(path, "unix:uid", LinkOption.NOFOLLOW_LINKS);
            } catch (IOException
                    | UnsupportedOperationException
                    | IllegalArgumentException
                    | SecurityException e) {
                return -1;
            }
        }

        /** The uid this JVM creates files as, or -1 when it cannot be determined. */
        static int currentUid() {
            return CurrentUid.VALUE;
        }

        /**
         * Connect to {@code socket} if its file belongs to {@code currentUid}. Returns null
         * when there is no socket, when the connection fails, or when it is someone else's.
         */
        static SocketChannel connect(Path socket, int currentUid) {
            return connect(socket, currentUid, null);
        }

        /**
         * Connect to {@code socket} if its file belongs to the expected owner: the uid
         * {@code named} by {@code kapture.tap.socket.owner}, or {@code currentUid} when
         * nothing is named.
         */
        static SocketChannel connect(Path socket, int currentUid, String named) {
            int owner = uidOf(socket);
            if (owner < 0) return null;
            if (!mayReceive(owner, expectedOwner(named, currentUid))) {
                if (WARNED_FOREIGN_SOCKET.compareAndSet(false, true)) {
                    System.err.println(refusal(socket, owner, currentUid, named));
                }
                return null;
            }
            try {
                SocketChannel channel = SocketChannel.open(StandardProtocolFamily.UNIX);
                channel.connect(UnixDomainSocketAddress.of(socket));
                channel.configureBlocking(true);
                WARNED_FOREIGN_SOCKET.set(false);
                return channel;
            } catch (IOException e) {
                return null;
            }
        }

        /**
         * The uid this JVM runs as. {@code user.name} is a name that can be overridden or
         * have no entry at all, so three sources are asked, in this order:
         *
         * 1. {@code fromOperatingSystem}: getuid(2) itself, through the JDK's own JAAS
         *    module. Nothing is written and no file system is trusted to report owners. It
         *    is first for that, and comes with a way out because the module can be left out
         *    of a reduced runtime.
         * 2. and 3.: {@link #probeCurrentUid}, the owner of a file this JVM creates, then
         *    the owner of its /proc entry.
         */
        static int resolveCurrentUid(
                IntSupplier fromOperatingSystem, Path tmpDir, Path processDir) {
            int uid = fromOperatingSystem.getAsInt();
            return uid >= 0 ? uid : probeCurrentUid(tmpDir, processDir);
        }

        /** getuid(2) as the JDK reports it, or -1 where it cannot. */
        static int uidFromOperatingSystem() {
            return uidFrom("com.sun.security.auth.module.UnixSystem");
        }

        /**
         * {@code getUid()} of a new instance of {@code className}, or -1.
         *
         * By reflection: jdk.security.auth is not in every runtime image, and the class
         * loads a native library that may be missing too. Through the platform class
         * loader, which sees the module wherever this agent's own classes were loaded from.
         */
        static int uidFrom(String className) {
            try {
                Class<?> type =
                        Class.forName(className, true, ClassLoader.getPlatformClassLoader());
                Object system = type.getConstructor().newInstance();
                long uid = ((Number) type.getMethod("getUid").invoke(system)).longValue();
                return uid >= 0 && uid <= Integer.MAX_VALUE ? (int) uid : -1;
            } catch (ReflectiveOperationException | LinkageError | RuntimeException e) {
                return -1;
            }
        }

        /**
         * The two sources that need no JDK module.
         *
         * First: the owner of a file created in {@code tmpDir}, which is the uid the
         * kernel compares against a socket file's owner. Where nothing can be written (a
         * read-only container), the owner of {@code processDir}, on Linux /proc/self, read
         * through the link. It comes second because the kernel gives that directory to root
         * when the process is not dumpable (a JVM granted file capabilities, for one): wrong
         * then, on the side of refusing.
         */
        static int probeCurrentUid(Path tmpDir, Path processDir) {
            int fromNewFile = uidOfNewFileIn(tmpDir);
            if (fromNewFile >= 0) return fromNewFile;
            try {
                return (Integer) Files.getAttribute(processDir, "unix:uid");
            } catch (IOException
                    | UnsupportedOperationException
                    | IllegalArgumentException
                    | SecurityException e) {
                return -1;
            }
        }

        /**
         * Whether another user could replace an entry of {@code dir} between its creation
         * and the reading of its owner: the directory is writable by group or others and
         * is not sticky. A directory whose mode cannot be read is taken to be one.
         */
        static boolean entriesCanBeReplacedByOthers(Path dir) {
            try {
                int mode = (Integer) Files.getAttribute(dir, "unix:mode");
                return (mode & 0022) != 0 && (mode & 01000) == 0;
            } catch (IOException
                    | UnsupportedOperationException
                    | IllegalArgumentException
                    | SecurityException e) {
                return true;
            }
        }

        private static int uidOfNewFileIn(Path dir) {
            // The owner is read by name: in such a directory the name may be someone
            // else's file by then, and this JVM would take their uid for its own.
            if (entriesCanBeReplacedByOthers(dir)) return -1;
            try {
                Path file = Files.createTempFile(dir, "kapture-tap-uid", null);
                try {
                    return uidOf(file);
                } finally {
                    Files.deleteIfExists(file);
                }
            } catch (IOException
                    | UnsupportedOperationException
                    | IllegalArgumentException
                    | SecurityException e) {
                return -1;
            }
        }

        /** Resolved once, on first use. */
        private static final class CurrentUid {
            static final int VALUE = resolve();

            private CurrentUid() {}

            private static int resolve() {
                try {
                    return resolveCurrentUid(
                            SocketOwner::uidFromOperatingSystem,
                            Path.of(System.getProperty("java.io.tmpdir", "/tmp")),
                            Path.of("/proc/self"));
                } catch (IllegalArgumentException | SecurityException e) {
                    return -1;
                }
            }
        }
    }

    private static void writeFully(SocketChannel ch, ByteBuffer[] buffers) throws IOException {
        while (buffers[0].hasRemaining() || buffers[1].hasRemaining()) ch.write(buffers);
    }

    /** Report losses accumulated since the previous successful session. */
    private static void writeHealth(SocketChannel ch, ByteBuffer header) throws IOException {
        long drops = DROPPED.get();
        long now = System.nanoTime();
        ByteBuffer payload = ByteBuffer.allocate(Long.BYTES).order(ByteOrder.LITTLE_ENDIAN);
        payload.putLong(drops).flip();
        header.clear();
        header.put((byte) 2);
        header.putLong(now);
        header.putLong(System.nanoTime());
        header.putInt(0);
        header.putInt(Long.BYTES);
        header.flip();
        writeFully(ch, new ByteBuffer[] {header, payload});
        if (drops > 0) DROPPED.addAndGet(-drops);
    }

    private static void clearQueue() {
        Frame frame;
        while ((frame = QUEUE.poll()) != null) {
            releaseReservation(frame.payload.length);
            DROPPED.incrementAndGet();
        }
    }

    private static void closeQuietly(SocketChannel ch) {
        if (ch == null) return;
        try {
            ch.close();
        } catch (IOException ignored) {
            // Best effort on the telemetry-only path.
        }
    }

    private static void closeTrackedChannel(SocketChannel ch) {
        if (ch == null) return;
        ACTIVE_CHANNEL.compareAndSet(ch, null);
        closeQuietly(ch);
    }
}
