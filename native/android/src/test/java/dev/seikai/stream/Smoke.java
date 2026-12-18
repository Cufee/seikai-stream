package dev.seikai.stream;

import dev.seikai.stream.Swarm.StreamException;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.Base64;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import static java.nio.charset.StandardCharsets.UTF_8;

public final class Smoke {
    private interface Operation { void run() throws Exception; }

    private static void require(boolean ok) {
        if (!ok) throw new AssertionError();
    }

    private static void expect(int code, Operation op) throws Exception {
        try {
            op.run();
            throw new AssertionError("Expected error " + code);
        } catch (StreamException e) {
            if (e.code != code) throw e;
        }
    }

    // Confirm that the worker has entered the native call before interrupting it.
    private static void interrupt(String method, Operation op, Runnable stop) throws Exception {
        FutureTask<Void> pending = new FutureTask<>(() -> {
            expect(StreamException.CLOSED, op);
            return null;
        });
        Thread worker = new Thread(pending);
        worker.setDaemon(true);
        worker.start();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (System.nanoTime() < deadline && !pending.isDone()) {
            for (StackTraceElement frame : worker.getStackTrace()) {
                if (frame.isNativeMethod() && frame.getMethodName().equals(method)) {
                    stop.run();
                    pending.get(2, TimeUnit.SECONDS);
                    require(System.nanoTime() < deadline);
                    return;
                }
            }
            Thread.sleep(1);
        }
        if (pending.isDone()) pending.get();
        throw new AssertionError("Did not observe blocking " + method);
    }

    private static byte[] concat(byte[]... parts) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (byte[] part : parts) out.write(part);
        return out.toByteArray();
    }

    private static void checkUploadControls(byte[] torrent) throws Exception {
        try (Swarm s = Swarm.open(torrent, null, 0, Swarm.Policy.ATTACHED_ONLY);
             Swarm other = Swarm.open(torrent, null, 0, Swarm.Policy.ATTACHED_ONLY)) {
            expect(StreamException.INVALID, () -> s.setPeerLimit(-1));
            expect(StreamException.INVALID, () -> s.setPeerLimit(0));
            expect(StreamException.INVALID, () -> s.setPeerLimit(97));
            s.setPeerLimit(1);
            require(s.uploadedBytes() == 0);
            expect(StreamException.INVALID, () -> new Swarm.UploadBudget(0, 0));
            expect(StreamException.INVALID, () -> new Swarm.UploadBudget(1, -1));
            Swarm.UploadBudget budget = new Swarm.UploadBudget(32768, 8192);
            try (Swarm.UploadBudget allowance = budget) {
                s.setUploadBudget(allowance);
                other.setUploadBudget(allowance);
                require(allowance.usedBytes() == 0);
            }
            expect(StreamException.CLOSED, budget::usedBytes);
            expect(StreamException.CLOSED, () -> other.setUploadBudget(budget));
            s.setUploadBudget(null);
            other.setUploadBudget(null);
        }
    }

    private static void checkHybrid(byte[] data) throws Exception {
        MessageDigest sha1 = MessageDigest.getInstance("SHA-1");
        MessageDigest sha256 = MessageDigest.getInstance("SHA-256");
        byte[] info = concat("d9:file treed1:xd0:d6:lengthi3e11:pieces root32:".getBytes(UTF_8),
                sha256.digest(data),
                ("eee6:lengthi3e12:meta versioni2e4:name1:x12:piece lengthi16384e6:pieces20:")
                        .getBytes(UTF_8),
                sha1.digest(data), "e".getBytes(UTF_8));
        byte[] torrent = concat("d4:info".getBytes(UTF_8), info, "12:piece layersdee".getBytes(UTF_8));
        expect(StreamException.INVALID, () -> Swarm.openHybrid(torrent, new byte[31], 0, Swarm.Policy.ATTACHED_ONLY));
        expect(StreamException.INVALID, () -> Swarm.openHybrid(torrent, new byte[32], 0, Swarm.Policy.ATTACHED_ONLY));
        byte[] pin = sha256.digest(info);
        byte[] hash = sha1.digest(info);
        expect(StreamException.INVALID, () -> Swarm.openHybridHash(hash, new byte[31], 0, Swarm.Policy.ATTACHED_ONLY));
        expect(StreamException.INVALID, () -> Swarm.openHybridHash(hash, new byte[32], 0, Swarm.Policy.ATTACHED_ONLY));
        expect(StreamException.INVALID, () -> Swarm.openHybridHash(new byte[20], pin, 0, Swarm.Policy.ATTACHED_ONLY));
        byte[] wrongPin = pin.clone();
        wrongPin[0] ^= 1;
        try (Swarm s = Swarm.openHybridHash(hash, wrongPin, 0, Swarm.Policy.ATTACHED_ONLY)) {
            expect(StreamException.INVALID, () -> s.provideMetadata(info));
        }
        try (Swarm s = Swarm.openHybridHash(hash, pin, 0, Swarm.Policy.ATTACHED_ONLY)) {
            expect(StreamException.TIMEOUT, () -> s.metadata(0));
            s.provideMetadata(info);
            require(Arrays.equals(s.metadata(0).infoHash, hash) && s.file(0).name.equals("x"));
        }
        try (Swarm s = Swarm.openHybrid(torrent, pin, 0, Swarm.Policy.DIRECT);
             ServerSocket server = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            Swarm.Metadata meta = s.metadata(0);
            require(Arrays.equals(hash, meta.infoHash) && meta.fileCount == 1);
            Swarm.FileInfo file = s.file(0);
            require(file.name.equals("x") && file.length == 3);
            server.setSoTimeout(4000);
            s.addPeer("127.0.0.1:" + server.getLocalPort(), Swarm.PeerIdentity.V2);
            try (Socket peer = server.accept()) {
                peer.setSoTimeout(4000);
                byte[] handshake = new byte[68];
                new DataInputStream(peer.getInputStream()).readFully(handshake);
                require(Arrays.equals(Arrays.copyOfRange(handshake, 28, 48), Arrays.copyOf(pin, 20)));
            }
        }
    }

    private static void events(Swarm s, int... kinds) throws Exception {
        long after = 0;
        for (int kind : kinds) {
            Swarm.Event event = s.nextEvent(after);
            require(event != null && event.sequence == after + 1 && event.kind == kind
                    && event.elapsedMicros >= 0);
            after = event.sequence;
        }
        require(s.nextEvent(after) == null);
    }

    // The peer loop publishes stats asynchronously after flushing requests.
    private static Swarm.Stats peerStats(Swarm s, long ready, long drops) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        do {
            Swarm.Stats stats = s.stats();
            if (stats.readyPeers == ready && stats.peerDrops == drops) return stats;
            Thread.sleep(1);
        } while (System.nanoTime() < deadline);
        throw new AssertionError("Expected readyPeers=" + ready + ", peerDrops=" + drops);
    }

    // A local peer advertising exactly one piece.
    private static void serve(ServerSocket server, byte[] payload, Swarm s) throws Exception {
        try (Socket peer = server.accept()) {
            peer.setSoTimeout(4000);
            DataInputStream in = new DataInputStream(peer.getInputStream());
            DataOutputStream out = new DataOutputStream(peer.getOutputStream());
            byte[] handshake = new byte[68];
            in.readFully(handshake);
            Arrays.fill(handshake, 20, 28, (byte) 0);
            Arrays.fill(handshake, 48, 68, (byte) 'p');
            out.write(handshake);
            out.write(new byte[] {0, 0, 0, 2, 5, (byte) 0x80, 0, 0, 0, 1, 1});
            for (;;) {
                int length = in.readInt();
                require(length >= 0 && length < 32768);
                byte[] frame = new byte[length];
                in.readFully(frame);
                if (length != 13 || frame[0] != 6) continue;
                ByteBuffer request = ByteBuffer.wrap(frame, 1, 12);
                require(request.getInt() == 0 && request.getInt() == 0
                        && request.getInt() == payload.length);
                Swarm.Stats active = peerStats(s, 1, 0);
                require(active.requests == 1 && active.completePeers == 1);
                out.writeInt(9 + payload.length);
                out.writeByte(7);
                out.writeLong(0);
                out.write(payload);
                return;
            }
        }
    }

    public static void main(String[] args) throws Exception {
        byte[] expected = new byte[20];
        for (int i = 0; i < expected.length; i++) expected[i] = (byte) i;
        require(Arrays.equals(expected, Swarm.magnetHash(
                "magnet:?dn=🎬&xt=urn:btih:AAAQEAYEAUDAOCAJBIFQYDIOB4IBCEQT")));
        expect(StreamException.INVALID, () -> Swarm.magnetHash("magnet:?xt=urn:btih:bad"));
        String uri = "magnet:?xt=urn:btih:AAAQEAYEAUDAOCAJBIFQYDIOB4IBCEQT";
        byte[] v2 = new byte[32];
        Arrays.fill(v2, (byte) 0xab);
        require(Swarm.magnetHybridHash(uri) == null);
        require(Arrays.equals(v2, Swarm.magnetHybridHash(uri + "&xt=urn:btmh:1220"
                + "abababababababababababababababababababababababababababababababab")));

        byte[] data = "abc".getBytes(UTF_8);
        checkHybrid(data);
        MessageDigest sha1 = MessageDigest.getInstance("SHA-1");
        byte[] info = concat("d6:lengthi3e4:name8:🎬.mkv12:piece lengthi16384e6:pieces20:".getBytes(UTF_8),
                sha1.digest(data), "7:privatei1ee".getBytes(UTF_8));
        byte[] hash = sha1.digest(info);
        byte[] torrent = concat("d4:info".getBytes(UTF_8), info, "e".getBytes(UTF_8));
        checkUploadControls(torrent);
        byte[] hints = "d8:announce3:old13:announce-listll7:udp://a7:udp://bel8:http://cee4:infodee".getBytes(UTF_8);
        require(Arrays.deepEquals(Swarm.trackerTiers(hints),
                new String[][] {{"udp://a", "udp://b"}, {"http://c"}}));
        require(Swarm.trackerTiers(torrent).length == 0);
        byte[] index = concat("SKI1".getBytes(UTF_8), hash,
                MessageDigest.getInstance("SHA-256").digest(data));
        byte[] pin = Base64.getDecoder().decode("oTUq7kupKkIJYAF8owIaV6/fv0SgYLQoQeWsWgeOb2o=");

        try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"));
             Swarm s = Swarm.open(torrent, null, 0, Swarm.Policy.DIRECT)) {
            server.setSoTimeout(4000);
            Swarm.Metadata m = s.metadata(0);
            require(m.name.equals("🎬.mkv") && !m.isMultiFile);
            require(m.totalBytes == 3 && m.isPrivate && m.fileCount == 1 && m.pieceLength == 16384);
            require(Arrays.equals(hash, m.infoHash) && Arrays.equals(info, s.info()));
            Swarm.FileInfo f = s.file(0);
            require(f.name.equals("🎬.mkv") && f.offset == 0 && f.length == 3 && !f.isPadding);
            require(s.peerId().length == 20 && s.buffered(0, 0) == 0);
            expect(StreamException.INVALID, () -> s.addPeer(
                    "127.0.0.1:" + server.getLocalPort(), Swarm.PeerIdentity.V2));
            expect(StreamException.INVALID, () -> s.installIndex(index, new byte[32]));
            s.installIndex(index, pin);
            try (Swarm.Range r = s.request(0, 0, 3, Swarm.Priority.PLAY)) {
                ByteBuffer dst = ByteBuffer.allocateDirect(8);
                dst.position(2).limit(4);
                expect(StreamException.TIMEOUT, () -> r.read(dst, 0));
                require(dst.position() == 2);
                s.addPeer("127.0.0.1:" + server.getLocalPort());
                serve(server, data, s);
                require(r.read(dst, 4000) == 2 && dst.position() == 4);
                dst.limit(8);
                require(r.read(dst, 4000) == 1 && dst.position() == 5);
                require(r.read(dst, 0) == 0 && dst.get(1) == 0 && dst.get(5) == 0);
                for (int i = 0; i < data.length; i++) require(dst.get(i + 2) == data[i]);
                Swarm.Stats stats = peerStats(s, 0, 1);
                require(s.buffered(0, 1) == 2 && stats.verifiedBytes == 3 && stats.acceptedBytes == 3);
                require(s.cached(0) == 3 && stats.completePeers == 0 && s.uploadedBytes() == 0);
                events(s, Swarm.Event.METADATA, Swarm.Event.FIRST_BYTE);
            }
        }
        byte[] multi = concat(("d5:filesld6:lengthi1e4:pathl1:aeed6:lengthi2e4:pathl1:beee"
                + "4:name4:🎬12:piece lengthi16384e6:pieces20:").getBytes(UTF_8),
                sha1.digest(data), "e".getBytes(UTF_8));
        byte[] multiHash = sha1.digest(multi);
        try (Swarm s = Swarm.open(multi, multiHash, 0, Swarm.Policy.ATTACHED_ONLY)) {
            Swarm.Metadata m = s.metadata(0);
            require(m.isMultiFile && !m.isPrivate && m.name.equals("🎬") && m.fileCount == 2);
            Swarm.FileInfo second = s.file(1);
            require(second.name.equals("b") && second.offset == 1 && second.length == 2);
            MessageDigest sha256 = MessageDigest.getInstance("SHA-256");
            byte[] page = sha256.digest(data);
            byte[] root = concat("SKI2".getBytes(UTF_8), multiHash, sha256.digest(page));
            s.installIndex(root, sha256.digest(root));
            expect(StreamException.INVALID, () -> s.installPage(0, new byte[32]));
            s.installPage(0, page);
        }
        try (Swarm s = Swarm.open(info, hash, 0, Swarm.Policy.ATTACHED_ONLY)) {
            s.metadata(0);
            expect(StreamException.POLICY, () -> s.addPeer("127.0.0.1:1234"));
            expect(StreamException.INVALID, () -> s.attach(-1));
            s.setOnline(false);
            s.setOnline(true);
            try (Swarm.Range r = s.request(0, 0, 3, Swarm.Priority.PLAY)) {
                interrupt("nRead", () -> r.read(ByteBuffer.allocateDirect(3), 10000), r::close);
                expect(StreamException.CLOSED, () -> r.advance(0));
            }
            events(s, Swarm.Event.METADATA, Swarm.Event.OFFLINE, Swarm.Event.ONLINE,
                    Swarm.Event.ABANDONED);
            try (Swarm.Range r = s.request(0, 0, 3, Swarm.Priority.WARM)) {
                interrupt("nAdvance", () -> r.advance(10000), r::cancel);
            }
            try (Swarm.Range r = s.request(0, 0, 3, Swarm.Priority.IDLE)) {
                interrupt("nAdvance", () -> r.advance(10000), s::stop);
            }
        }
        try (Swarm s = Swarm.open(null, hash, 0, Swarm.Policy.ATTACHED_ONLY)) {
            expect(StreamException.INVALID, () -> s.provideMetadata(null));
            expect(StreamException.INVALID, () -> s.provideMetadata(multi));
            expect(StreamException.TIMEOUT, () -> s.metadata(0));
            s.provideMetadata(torrent);
            s.provideMetadata(info);
            require(Arrays.equals(hash, s.metadata(0).infoHash));
            require(Arrays.equals(info, s.info()));
        }
        try (Swarm s = Swarm.open(null, hash, 0, Swarm.Policy.ATTACHED_ONLY)) {
            interrupt("nMetadata", () -> s.metadata(10000), s::close);
            expect(StreamException.CLOSED, s::stats);
        }
        System.out.println("JNI smoke passed");
    }
}
