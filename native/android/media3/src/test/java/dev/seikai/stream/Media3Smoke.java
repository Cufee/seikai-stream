package dev.seikai.stream;

import android.net.Uri;
import androidx.media3.common.C;
import androidx.media3.datasource.DataSource;
import androidx.media3.datasource.DataSourceException;
import androidx.media3.datasource.DataSpec;
import androidx.media3.datasource.TransferListener;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import static java.nio.charset.StandardCharsets.US_ASCII;

public final class Media3Smoke implements TransferListener {
    private final StringBuilder events = new StringBuilder();

    private static void require(boolean ok) {
        if (!ok) throw new AssertionError();
    }

    @Override public void onTransferInitializing(DataSource source, DataSpec spec, boolean network) {
        require(network);
        events.append('I');
    }

    @Override public void onTransferStart(DataSource source, DataSpec spec, boolean network) {
        require(network && spec.uri.equals(source.getUri()));
        events.append('S');
    }

    @Override public void onBytesTransferred(DataSource source, DataSpec spec, boolean network, int n) {
        require(network && n > 0);
        events.append(n);
    }

    @Override public void onTransferEnd(DataSource source, DataSpec spec, boolean network) {
        require(network);
        events.append('E');
    }

    // One piece spanning two files, so an accidental absolute offset reads the wrong bytes.
    private static byte[] torrent(byte[] piece) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.write(("d4:infod5:filesld6:lengthi2e4:pathl1:aeed6:lengthi4e4:pathl1:beee" +
                "4:name1:x12:piece lengthi16384e6:pieces20:").getBytes(US_ASCII));
        out.write(MessageDigest.getInstance("SHA-1").digest(piece));
        out.write("7:privatei1eee".getBytes(US_ASCII));
        return out.toByteArray();
    }

    private static void serve(Swarm swarm, byte[] piece) throws IOException {
        try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            server.setSoTimeout(4000);
            swarm.addPeer("127.0.0.1:" + server.getLocalPort());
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
                    int n = in.readInt();
                    require(n >= 0 && n < 32768);
                    byte[] msg = new byte[n];
                    in.readFully(msg);
                    if (n == 13 && msg[0] == 6) break;
                }
                out.writeInt(9 + piece.length);
                out.writeByte(7);
                out.writeLong(0);
                out.write(piece);
            }
        }
    }

    private static void cancelRead(SwarmDataSource source, DataSpec spec, boolean interrupt)
            throws Exception {
        FutureTask<Void> task = new FutureTask<>(() -> {
            try {
                source.open(spec);
                source.read(new byte[2], 0, 2);
                throw new AssertionError("Cancellation returned data or EOF");
            } catch (InterruptedIOException e) {
                require(interrupt && Thread.currentThread().isInterrupted());
            } catch (Swarm.StreamException e) {
                require(!interrupt && e.code == Swarm.StreamException.CLOSED);
            } finally {
                source.close();
            }
            return null;
        });
        Thread worker = new Thread(task);
        worker.setDaemon(true);
        worker.start();
        long start = System.nanoTime();
        while (!task.isDone() && System.nanoTime() - start < TimeUnit.SECONDS.toNanos(2)) {
            for (StackTraceElement frame : worker.getStackTrace()) {
                if (frame.isNativeMethod() && "nRead".equals(frame.getMethodName())) {
                    if (interrupt) worker.interrupt();
                    else source.cancel();
                    task.get(1, TimeUnit.SECONDS);
                    return;
                }
            }
            Thread.sleep(1);
        }
        if (task.isDone()) task.get();
        throw new AssertionError("Did not observe blocking read");
    }

    public static void main(String[] args) throws Exception {
        byte[] piece = "abcdef".getBytes(US_ASCII);
        try (Swarm swarm = Swarm.open(torrent(piece), null, 0, Swarm.Policy.DIRECT)) {
            require(swarm.metadata(0).fileCount == 2);
            SwarmDataSource.Factory factory = new SwarmDataSource.Factory(swarm, 1);
            SwarmDataSource source = factory.createDataSource();
            DataSpec spec = new DataSpec.Builder().setUri(Uri.parse("seikai://local/b"))
                    .setUriPositionOffset(123).build();
            byte[] bytes = new byte[6];
            cancelRead(source, spec, true);
            cancelRead(source, spec, false);
            require(swarm.stats().ranges == 0);

            Media3Smoke listener = new Media3Smoke();
            source.addTransferListener(listener);
            require(source.open(spec) == 4);
            swarm.setOnline(false);
            try {
                source.read(bytes, 0, 4);
                throw new AssertionError("Expected offline error");
            } catch (Swarm.StreamException e) {
                require(e.code == Swarm.StreamException.OFFLINE);
            }
            source.close();
            swarm.setOnline(true);

            require(source.open(spec.subrange(1, Long.MAX_VALUE)) == Long.MAX_VALUE);
            serve(swarm, piece);
            require(source.read(bytes, 1, 1) == 1 && source.read(bytes, 2, 4) == 2);
            require(Arrays.equals(bytes, new byte[] {0, 'd', 'e', 'f', 0, 0}));
            require(source.read(bytes, 0, 4) == C.RESULT_END_OF_INPUT);
            source.close();
            source.close();
            require(source.getUri() == null);

            require(source.open(spec.subrange(0, 2)) == 2);
            require(source.read(bytes, 0, 6) == 2 && bytes[0] == 'c' && bytes[1] == 'd');
            require(source.read(bytes, 0, 4) == C.RESULT_END_OF_INPUT);
            source.close();
            require(source.open(spec.subrange(4)) == 0);
            require(source.read(bytes, 0, 0) == 0);
            require(source.read(bytes, 0, 4) == C.RESULT_END_OF_INPUT);
            source.close();
            try {
                source.open(spec.subrange(5));
                throw new AssertionError("Expected invalid position");
            } catch (IOException e) {
                require(DataSourceException.isCausedByPositionOutOfRange(e));
            }
            source.close();
            require("ISEIS12EIS2EISEI".contentEquals(listener.events));

            // Cached reads work offline. Canceling one loader must leave the other intact.
            swarm.setOnline(false);
            SwarmDataSource seek = factory.createDataSource();
            require(source.open(spec) == 4);
            for (int i = 0; i < 128; i++) {
                int offset = i % 4;
                require(seek.open(spec.subrange(offset)) == 4 - offset);
                require(seek.read(bytes, 0, 1) == 1 && bytes[0] == piece[2 + offset]);
                seek.cancel();
                seek.close();
            }
            require(source.read(bytes, 0, 4) == 4 && bytes[0] == 'c' && bytes[3] == 'f');
            source.close();
            require(swarm.stats().ranges == 0 && swarm.stats().verifiedBytes == 6);
        }
        System.out.println("Media3 JNI smoke passed");
    }
}
