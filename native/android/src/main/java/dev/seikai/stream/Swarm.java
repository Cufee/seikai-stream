package dev.seikai.stream;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/**
 * One native swarm. Close the swarm and each requested range independently.
 * Waits and reads belong on worker threads. Use stop or cancel to wake them.
 * All timeouts are in milliseconds, with zero meaning poll.
 */
public final class Swarm implements AutoCloseable {
    static { System.loadLibrary("seikai_stream"); }

    public enum Policy {
        DIRECT(0), ATTACHED_ONLY(1);
        final int value;
        Policy(int value) { this.value = value; }
    }

    public enum PeerIdentity { V1, V2 }

    public enum Priority {
        PLAY(0), WARM(1), IDLE(2);
        final int value;
        Priority(int value) { this.value = value; }
    }

    public static final class StreamException extends IOException {
        private static final long serialVersionUID = 1L;
        public static final int INVALID = -1, CLOSED = -2, TIMEOUT = -3, OFFLINE = -4,
                POLICY = -5, BUSY = -6, IO = -7;
        public final int code;

        private StreamException(int code) {
            super("Seikai stream error " + code);
            this.code = code;
        }
    }

    private static int check(int result) throws StreamException {
        if (result < 0) throw new StreamException(result);
        return result;
    }

    // Native handles can have tagged high bits on Android. Keep them separate
    // from status codes. A lease keeps the pointer alive across a blocking call
    // without holding the monitor needed to interrupt that call.
    private static final class Handle {
        final long[] pointer = new long[1];
        final boolean range;
        private int users;
        private boolean stopped;

        Handle(boolean range) { this.range = range; }

        synchronized long acquire() throws StreamException {
            if (stopped) throw new StreamException(StreamException.CLOSED);
            if (range && users != 0) throw new StreamException(StreamException.BUSY);
            ++users;
            return pointer[0];
        }

        synchronized void release() {
            if (--users == 0) notifyAll();
        }

        synchronized void stop() {
            if (!stopped) {
                stopped = true;
                nStop(pointer[0], range);
            }
        }

        synchronized void close() {
            stop();
            boolean interrupted = false;
            while (users != 0) {
                try {
                    wait();
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
            if (pointer[0] != 0) {
                nFree(pointer[0], range);
                pointer[0] = 0;
            }
            if (interrupted) Thread.currentThread().interrupt();
        }
    }

    public static final class Metadata {
        public final byte[] infoHash;
        public final String name;
        public final boolean isMultiFile;
        public final int fileCount, pieceLength;
        public final long totalBytes;
        public final boolean isPrivate;

        private Metadata(int count, byte[] hash, long[] fields, byte[] title) {
            fileCount = count;
            infoHash = hash;
            name = new String(title, StandardCharsets.UTF_8);
            isMultiFile = fields[3] != 0;
            totalBytes = fields[0];
            pieceLength = (int) fields[1];
            isPrivate = fields[2] != 0;
        }
    }

    public static final class FileInfo {
        /** UTF-8 display name from the torrent. Never use this as a filesystem path. */
        public final String name;
        public final long offset, length;
        public final boolean isPadding;

        private FileInfo(byte[] utf8, long[] fields) {
            name = new String(utf8, StandardCharsets.UTF_8);
            offset = fields[0];
            length = fields[1];
            isPadding = fields[2] != 0;
        }
    }

    public static final class Stats {
        public final long acceptedBytes, readyPeers, peerDrops;
        /** Peers advertising every piece, including choked peers. */
        public final long completePeers;
        public final long receivedBytes, verifiedBytes, discardedBytes;
        public final long requests, cancels, hedges, badHashes;
        public final long cacheBytes, pendingBytes, peers, ranges;

        private Stats(long[] fields) {
            receivedBytes = fields[0];
            verifiedBytes = fields[1];
            discardedBytes = fields[2];
            requests = fields[3];
            cancels = fields[4];
            hedges = fields[5];
            badHashes = fields[6];
            cacheBytes = fields[7];
            pendingBytes = fields[8];
            peers = fields[9];
            ranges = fields[10];
            acceptedBytes = fields[11];
            readyPeers = fields[12];
            peerDrops = fields[13];
            completePeers = fields[14];
        }
    }

    private final Handle handle = new Handle(false);
    private Swarm() {}

    /** Extract a v1 hash without connecting to trackers or other URI hints. */
    public static byte[] magnetHash(String uri) throws StreamException {
        if (uri == null || uri.length() > 65536) throw new StreamException(StreamException.INVALID);
        byte[] hash = new byte[20];
        check(nMagnet(uri.getBytes(StandardCharsets.UTF_8), hash));
        return hash;
    }

    /**
     * Read the optional SHA-256 topic of a v1 magnet. Returns null when
     * absent, malformed or conflicting. Only trust a pin from a trusted link.
     */
    public static byte[] magnetHybridHash(String uri) throws StreamException {
        if (uri == null || uri.length() > 65536) throw new StreamException(StreamException.INVALID);
        byte[] hash = new byte[32];
        return check(nMagnet(uri.getBytes(StandardCharsets.UTF_8), hash)) == 1 ? hash : null;
    }

    /**
     * Pass full torrent bytes with a null hash, raw info with its 20-byte v1
     * hash, or null bytes with a hash to fetch metadata. Zero cacheBytes uses
     * the native default. ATTACHED_ONLY prevents direct connections.
     */
    public static Swarm open(byte[] bytes, byte[] hash, long cacheBytes, Policy policy)
            throws StreamException {
        Swarm swarm = new Swarm();
        check(nOpen(bytes, hash, cacheBytes, policy.value, swarm.handle.pointer));
        return swarm;
    }

    /**
     * Open a full hybrid torrent with an independently trusted 32-byte SHA-256
     * digest of its exact bencoded info dictionary. Reserve at least a
     * piece of cache for peers that serve whole pieces only.
     */
    public static Swarm openHybrid(byte[] torrent, byte[] trustedSha256, long cacheBytes, Policy policy)
            throws StreamException {
        Swarm swarm = new Swarm();
        check(nOpenHybrid(torrent, trustedSha256, cacheBytes, policy.value, swarm.handle.pointer));
        return swarm;
    }

    /**
     * Resolve hybrid metadata using its 20-byte v1 digest and an independently trusted
     * 32-byte SHA-256 digest of the same bencoded info dictionary. Multi-piece files
     * need v2 peer proofs or piece layers supplied in a full torrent.
     */
    public static Swarm openHybridHash(byte[] hash, byte[] trustedSha256, long cacheBytes, Policy policy)
            throws StreamException {
        Swarm swarm = new Swarm();
        check(nOpenHybridHash(hash, trustedSha256, cacheBytes, policy.value, swarm.handle.pointer));
        return swarm;
    }

    /** Read untrusted tracker tiers from a torrent or UTF-8 magnet without
     * networking. Validate these URLs before use and never log them. */
    public static String[][] trackerTiers(byte[] source) throws StreamException {
        byte[] bytes = new byte[65536];
        int n = check(nTrackers(source, bytes));
        if (n == 0) return new String[0][];
        String[] tiers = new String(bytes, 0, n, StandardCharsets.UTF_8).split("\n\n");
        String[][] result = new String[tiers.length][];
        for (int i = 0; i < tiers.length; i++) result[i] = tiers[i].split("\n");
        return result;
    }

    /** Supply a literal IP and port in direct mode. */
    public void addPeer(String endpoint) throws StreamException {
        addPeer(endpoint, PeerIdentity.V1);
    }

    /** Choose V2 on a hybrid swarm when the peer expects the truncated v2 info hash. */
    public void addPeer(String endpoint, PeerIdentity identity) throws StreamException {
        if (identity == null) throw new StreamException(StreamException.INVALID);
        long p = handle.acquire();
        try { check(identity == PeerIdentity.V2 ? nAddPeerV2(p, endpoint) : nAddPeer(p, endpoint)); }
        finally { handle.release(); }
    }

    /**
     * Attach a connected stream socket, e.g. via ParcelFileDescriptor.getFd().
     * The duplicate shares nonblocking mode. Close the host copy after success.
     */
    public void attach(int fd) throws StreamException {
        attach(fd, PeerIdentity.V1);
    }

    /**
     * Choose V2 on a hybrid swarm when the peer expects the truncated v2 info hash.
     * The duplicate shares nonblocking mode. Close the host copy after success.
     */
    public void attach(int fd, PeerIdentity identity) throws StreamException {
        if (identity == null) throw new StreamException(StreamException.INVALID);
        long p = handle.acquire();
        try { check(identity == PeerIdentity.V2 ? nAttachV2(p, fd) : nAttach(p, fd)); }
        finally { handle.release(); }
    }

    /** Going offline drops all sockets. Reattach after reconnecting. */
    public void setOnline(boolean online) throws StreamException {
        long p = handle.acquire();
        try { check(nOnline(p, online)); }
        finally { handle.release(); }
    }

    /** Enable stalled-peer eviction with a limit in 1 through 96. A limit below occupancy returns busy. */
    public void setPeerLimit(int limit) throws StreamException {
        long p = handle.acquire();
        try { check(nSetPeerLimit(p, limit)); }
        finally { handle.release(); }
    }

    /**
     * Enable uploads from complete, verified classic v1 pieces in the cache.
     * Configure this before peers connect or after going offline. Pass null to disable.
     * The swarm retains its allowance after the caller closes the budget.
     */
    public void setUploadBudget(UploadBudget budget) throws StreamException {
        long p = handle.acquire();
        try {
            if (budget == null) check(nSetUploadBudget(p, 0));
            else budget.attachTo(p);
        } finally { handle.release(); }
    }

    /** Media bytes written to peer sockets by this swarm, represented as an unsigned long. */
    public long uploadedBytes() throws StreamException {
        long[] bytes = new long[1];
        long p = handle.acquire();
        try { check(nUploaded(p, bytes)); }
        finally { handle.release(); }
        return bytes[0];
    }

    /** A lifetime upload allowance shared by all swarms that use it. */
    public static final class UploadBudget implements AutoCloseable {
        private long pointer;

        /** Supply a positive byte limit. A zero rate leaves the upload rate uncapped. */
        public UploadBudget(long maxBytes, long bytesPerSecond) throws StreamException {
            long[] out = new long[1];
            check(nUploadBudgetNew(maxBytes, bytesPerSecond, out));
            pointer = out[0];
        }

        private long openPointer() throws StreamException {
            if (pointer == 0) throw new StreamException(StreamException.CLOSED);
            return pointer;
        }

        private synchronized void attachTo(long swarm) throws StreamException {
            check(nSetUploadBudget(swarm, openPointer()));
        }

        /** Payload committed to frames, including frames interrupted by a lost connection. */
        public synchronized long usedBytes() throws StreamException {
            long[] out = new long[1];
            check(nUploadBudgetUsed(openPointer(), out));
            return out[0];
        }

        @Override public synchronized void close() {
            if (pointer != 0) {
                nUploadBudgetFree(pointer);
                pointer = 0;
            }
        }
    }

    public byte[] peerId() throws StreamException {
        byte[] id = new byte[20];
        long p = handle.acquire();
        try { check(nPeerId(p, id)); }
        finally { handle.release(); }
        return id;
    }

    public static final class Event {
        public static final int METADATA = 1, FIRST_BYTE = 2, ABANDONED = 3,
                OFFLINE = 4, ONLINE = 5, BAD_HASH = 6;
        /** First accepted, authenticated BEP 52 hashes. Time is measured from swarm open. */
        public static final int HYBRID_PROOF = 7;
        /** V1 can serve the data. Add a v2 peer or provide a full .torrent for its hashes. */
        public static final int NEED_PIECE_LAYERS = 8;
        public final long sequence, elapsedMicros;
        public final int kind;

        private Event(long[] fields) {
            sequence = fields[0];
            kind = (int) fields[1];
            elapsedMicros = fields[2];
        }
    }

    /** Poll the last 64 anonymous milestones. Pass back the previous sequence. */
    public Event nextEvent(long after) throws StreamException {
        long[] fields = new long[3];
        long p = handle.acquire();
        try { return check(nEvent(p, after, fields)) == 0 ? null : new Event(fields); }
        finally { handle.release(); }
    }

    public Stats stats() throws StreamException {
        long[] fields = new long[15];
        long p = handle.acquire();
        try { check(nStats(p, fields)); }
        finally { handle.release(); }
        return new Stats(fields);
    }

    /** Supply a provider's torrent or cached info while peer discovery runs.
     * Verifies the digests supplied at open, ignores tracker hints and wakes metadata waits. */
    public void provideMetadata(byte[] data) throws StreamException {
        long p = handle.acquire();
        try { check(nProvideMetadata(p, data)); }
        finally { handle.release(); }
    }

    /** Await metadata before accessing files, installing an index or requesting ranges. */
    public Metadata metadata(int timeoutMs) throws StreamException {
        byte[] hash = new byte[20];
        long[] fields = new long[4];
        long p = handle.acquire();
        try {
            int count = check(nMetadata(p, timeoutMs, hash, fields));
            byte[] title = new byte[check(nTitle(p, null))];
            check(nTitle(p, title));
            return new Metadata(count, hash, fields, title);
        }
        finally { handle.release(); }
    }

    /** Exact bencoded info dictionary. */
    public byte[] info() throws StreamException {
        long p = handle.acquire();
        try {
            byte[] bytes = new byte[check(nInfo(p, null))];
            check(nInfo(p, bytes));
            return bytes;
        } finally { handle.release(); }
    }

    /** Zero-based v1 file index, including padding entries. */
    public FileInfo file(int file) throws StreamException {
        long[] fields = new long[3];
        long p = handle.acquire();
        try {
            check(nFile(p, file, fields));
            byte[] name = new byte[check(nName(p, file, null))];
            check(nName(p, file, name));
            return new FileInfo(name, fields);
        } finally { handle.release(); }
    }

    /** Before the first range, supply SKI1 or the SKI2 root and an independently trusted pin. */
    public void installIndex(byte[] index, byte[] trustedSha256) throws StreamException {
        long p = handle.acquire();
        try { check(nIndex(p, index, trustedSha256)); }
        finally { handle.release(); }
    }

    /** Optional SKI2 page for a torrent piece. Can be installed during playback. */
    public void installPage(int piece, byte[] hashes) throws StreamException {
        long p = handle.acquire();
        try { check(nPage(p, piece, hashes)); }
        finally { handle.release(); }
    }

    /** Sum of verified cached intervals in this file. Can decrease on eviction. */
    public long cached(int file) throws StreamException {
        long p = handle.acquire();
        try {
            long count = nCached(p, file);
            if (count < 0) throw new StreamException((int) count);
            return count;
        } finally { handle.release(); }
    }

    /** Contiguous verified bytes from a file-relative offset. */
    public long buffered(int file, long offset) throws StreamException {
        long p = handle.acquire();
        try {
            long count = nBuffered(p, file, offset);
            if (count < 0) throw new StreamException((int) count);
            return count;
        } finally { handle.release(); }
    }

    /** Request file-relative bytes. Seek by requesting a new range and closing the old one. */
    public Range request(int file, long offset, long length, Priority priority) throws StreamException {
        Range range = new Range();
        long p = handle.acquire();
        try { check(nRequest(p, file, offset, length, priority.value, range.handle.pointer)); }
        finally { handle.release(); }
        return range;
    }

    public void stop() { handle.stop(); }
    @Override public void close() { handle.close(); }

    /** One reader per range. Independent ranges may be used concurrently. */
    public static final class Range implements AutoCloseable {
        private final Handle handle = new Handle(true);
        private Range() {}

        /**
         * Read verified bytes into the remaining writable direct buffer, advancing
         * its position. Returns zero at EOF. Keep the buffer exclusive until return.
         */
        public int read(ByteBuffer dst, int timeoutMs) throws StreamException {
            if (!dst.isDirect() || dst.isReadOnly() || !dst.hasRemaining())
                throw new IllegalArgumentException("Expected a writable, nonempty direct buffer");
            long p = handle.acquire();
            try {
                int start = dst.position();
                int count = check(nRead(p, dst, start, dst.remaining(), timeoutMs));
                dst.position(start + count);
                return count;
            } finally { handle.release(); }
        }

        /** Consume verified bytes without copying, for cache warming. */
        public int advance(int timeoutMs) throws StreamException {
            long p = handle.acquire();
            try { return check(nAdvance(p, timeoutMs)); }
            finally { handle.release(); }
        }

        public void cancel() { handle.stop(); }
        @Override public void close() { handle.close(); }
    }

    private static native int nOpen(byte[] data, byte[] hash, long cache, int policy, long[] out);
    private static native int nOpenHybrid(byte[] torrent, byte[] pin, long cache, int policy, long[] out);
    private static native int nOpenHybridHash(byte[] hash, byte[] pin, long cache, int policy, long[] out);
    private static native int nMagnet(byte[] input, byte[] hash);
    private static native int nTrackers(byte[] source, byte[] out);
    private static native void nStop(long p, boolean range);
    private static native void nFree(long p, boolean range);
    private static native int nAddPeer(long p, String endpoint);
    private static native int nAddPeerV2(long p, String endpoint);
    private static native int nAttach(long p, int fd);
    private static native int nAttachV2(long p, int fd);
    private static native int nOnline(long p, boolean online);
    private static native int nSetPeerLimit(long p, int limit);
    private static native int nSetUploadBudget(long p, long budget);
    private static native int nUploaded(long p, long[] out);
    private static native int nUploadBudgetNew(long maxBytes, long bytesPerSecond, long[] out);
    private static native void nUploadBudgetFree(long budget);
    private static native int nUploadBudgetUsed(long budget, long[] out);
    private static native int nPeerId(long p, byte[] id);
    private static native int nStats(long p, long[] fields);
    private static native int nEvent(long p, long after, long[] fields);
    private static native int nMetadata(long p, int timeoutMs, byte[] hash, long[] fields);
    private static native int nProvideMetadata(long p, byte[] data);
    private static native int nInfo(long p, byte[] bytes);
    private static native int nTitle(long p, byte[] bytes);
    private static native int nFile(long p, int file, long[] fields);
    private static native int nName(long p, int file, byte[] bytes);
    private static native int nIndex(long p, byte[] index, byte[] pin);
    private static native int nPage(long p, int piece, byte[] hashes);
    private static native long nBuffered(long p, int file, long offset);
    private static native long nCached(long p, int file);
    private static native int nRequest(long p, int file, long offset, long length, int priority, long[] out);
    private static native int nRead(long p, ByteBuffer dst, int start, int length, int timeoutMs);
    private static native int nAdvance(long p, int timeoutMs);
}
