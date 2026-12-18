package dev.seikai.stream;

import android.net.Uri;
import androidx.media3.common.C;
import androidx.media3.common.PlaybackException;
import androidx.media3.common.util.UnstableApi;
import androidx.media3.datasource.BaseDataSource;
import androidx.media3.datasource.DataSource;
import androidx.media3.datasource.DataSourceException;
import androidx.media3.datasource.DataSpec;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.ByteBuffer;
import java.util.concurrent.TimeUnit;

/**
 * A progressive media source for one file. After awaiting swarm metadata, use
 * {@code new ProgressiveMediaSource.Factory(new SwarmDataSource.Factory(swarm, fileIndex))}.
 * Supply a unique MediaItem URI per file. The URI identifies the transfer but never selects
 * a file or a network endpoint. The app owns the swarm and closes it after releasing the player.
 *
 * <p>Keep open, read and close on the loader thread. Seek by closing and reopening.
 * A loader interrupt breaks a stalled read. Custom loaders can also call cancel from another
 * thread, then close on the loader thread as usual.
 */
@UnstableApi
public final class SwarmDataSource extends BaseDataSource {
    public static final class Factory implements DataSource.Factory {
        private final Swarm swarm;
        private final int file;

        public Factory(Swarm swarm, int file) {
            this.swarm = swarm;
            this.file = file;
        }

        @Override public SwarmDataSource createDataSource() {
            return new SwarmDataSource(swarm, file);
        }
    }

    private static final int POLL_MS = 50;
    private static final long STALL_NS = TimeUnit.SECONDS.toNanos(15);

    private final Swarm swarm;
    private final int file;
    private final ByteBuffer buffer = ByteBuffer.allocateDirect(64 * 1024);
    private volatile Swarm.Range range;
    private Uri uri;

    private SwarmDataSource(Swarm swarm, int file) {
        super(true);
        this.swarm = swarm;
        this.file = file;
    }

    @Override public long open(DataSpec spec) throws IOException {
        if (uri != null) throw new IllegalStateException("Close the previous transfer first");
        transferInitializing(spec);
        long available = swarm.file(file).length - spec.position;
        if (available < 0) {
            throw new DataSourceException(PlaybackException.ERROR_CODE_IO_READ_POSITION_OUT_OF_RANGE);
        }
        // Media3 reports the original bounded length even if the file ends sooner.
        long length = spec.length == C.LENGTH_UNSET ? available : spec.length;
        long count = Math.min(length, available);
        if (count > 0) range = swarm.request(file, spec.position, count, Swarm.Priority.PLAY);
        uri = spec.uri;
        transferStarted(spec);
        return length;
    }

    @Override public Uri getUri() { return uri; }

    @Override public int read(byte[] dst, int offset, int length) throws IOException {
        if (offset < 0 || length < 0 || offset > dst.length - length)
            throw new IndexOutOfBoundsException();
        if (length == 0) return 0;
        if (uri == null) throw new IllegalStateException("Source is closed");
        Swarm.Range current = range;
        if (current == null) return C.RESULT_END_OF_INPUT;

        buffer.clear();
        buffer.limit(Math.min(length, buffer.capacity()));
        int count = readVerified(current);
        if (count == 0) return C.RESULT_END_OF_INPUT;
        buffer.flip();
        buffer.get(dst, offset, count);
        bytesTransferred(count);
        return count;
    }

    private int readVerified(Swarm.Range current) throws IOException {
        // JNI condition waits cannot see Java interrupts. Bound each wait and let
        // Media3's load error policy handle sustained stalls and offline errors.
        long start = System.nanoTime();
        while (!Thread.currentThread().isInterrupted()) {
            try {
                return current.read(buffer, POLL_MS);
            } catch (Swarm.StreamException e) {
                if (e.code != Swarm.StreamException.TIMEOUT || System.nanoTime() - start >= STALL_NS)
                    throw e;
            }
        }
        current.cancel();
        throw new InterruptedIOException("Swarm read interrupted");
    }

    /** Wake a pending read without joining the loader or stopping other ranges. */
    public void cancel() {
        Swarm.Range current = range;
        if (current != null) current.cancel();
    }

    @Override public void close() {
        if (uri == null) return;
        Swarm.Range current = range;
        range = null;
        uri = null;
        if (current != null) current.close();
        transferEnded();
    }
}
