#include <jni.h>
#include <stdlib.h>
#include "seikai_stream.h"

#define JNI(name) Java_dev_seikai_stream_Swarm_##name
#define UNUSED __attribute__((unused))

static sk_swarm *swarm(jlong p) { return (sk_swarm *)(uintptr_t)p; }
static sk_range *range(jlong p) { return (sk_range *)(uintptr_t)p; }
static sk_upload_budget *upload_budget(jlong p) { return (sk_upload_budget *)(uintptr_t)p; }

// Snapshot mutable Java inputs before Rust verifies and stores their contents.
// These bounds match the v1 torrent and SKI1 limits and precede allocation.
enum { MAX_TORRENT = 8 << 20, MAX_INDEX = 24 + (32 << 20) };

static uint8_t *snapshot(JNIEnv *env, jbyteArray data, jsize length) {
    uint8_t *bytes = malloc((size_t)length);
    if (!bytes) return NULL;
    (*env)->GetByteArrayRegion(env, data, 0, length, (jbyte *)bytes);
    if ((*env)->ExceptionCheck(env)) {
        free(bytes);
        return NULL;
    }
    return bytes;
}

JNIEXPORT jint JNICALL JNI(nMagnet)(JNIEnv *env, jclass UNUSED cls, jbyteArray input,
                                    jbyteArray hash) {
    if (!input || !hash) return SK_INVALID;
    jsize length = (*env)->GetArrayLength(env, input);
    jsize width = (*env)->GetArrayLength(env, hash);
    if (length <= 0 || length > 65536 || (width != 20 && width != 32)) return SK_INVALID;
    uint8_t *bytes = snapshot(env, input, length);
    if (!bytes) return SK_IO;
    uint8_t digest[32];
    jint status = width == 20 ? sk_magnet_hash(bytes, length, digest)
                              : sk_magnet_hybrid_hash(bytes, length, digest);
    free(bytes);
    if (status == (width == 20 ? SK_OK : 1)) {
        (*env)->SetByteArrayRegion(env, hash, 0, width, (const jbyte *)digest);
    }
    return status;
}

JNIEXPORT jint JNICALL JNI(nTrackers)(JNIEnv *env, jclass UNUSED cls, jbyteArray data, jbyteArray out) {
    if (!data || !out) return SK_INVALID;
    jsize length = (*env)->GetArrayLength(env, data);
    jsize capacity = (*env)->GetArrayLength(env, out);
    if (length <= 0 || length > MAX_TORRENT || capacity != 65536) return SK_INVALID;
    uint8_t *bytes = snapshot(env, data, length);
    if (!bytes) return SK_IO;
    jbyte *buf = (*env)->GetByteArrayElements(env, out, NULL);
    jint size = buf ? sk_tracker_hints(bytes, length, (uint8_t *)buf, capacity) : SK_IO;
    if (buf) (*env)->ReleaseByteArrayElements(env, out, buf, 0);
    free(bytes);
    return size > capacity ? SK_IO : size;
}

JNIEXPORT jint JNICALL JNI(nOpen)(JNIEnv *env, jclass UNUSED cls, jbyteArray data,
                                  jbyteArray hash, jlong cache, jint policy, jlongArray out) {
    uint8_t digest[20];
    if (cache < 0 || (uint64_t)cache > SIZE_MAX || (!data && !hash)) return SK_INVALID;
    if (hash) {
        if ((*env)->GetArrayLength(env, hash) != 20) return SK_INVALID;
        (*env)->GetByteArrayRegion(env, hash, 0, 20, (jbyte *)digest);
        if ((*env)->ExceptionCheck(env)) return SK_IO;
    }
    jsize length = data ? (*env)->GetArrayLength(env, data) : 0;
    if (data && (!length || length > MAX_TORRENT)) return SK_INVALID;
    uint8_t *bytes = data ? snapshot(env, data, length) : NULL;
    if (data && !bytes) return SK_IO;
    sk_swarm *s = NULL;
    jint status = sk_open(bytes, length, hash ? digest : NULL, (size_t)cache, policy, &s);
    free(bytes);
    if (status == SK_OK) {
        jlong pointer = (jlong)(uintptr_t)s;
        (*env)->SetLongArrayRegion(env, out, 0, 1, &pointer);
    }
    return status;
}

static jint publish_hybrid(JNIEnv *env, jlongArray out, jint status, sk_swarm *s) {
    if (status != SK_OK) return status;
    jlong pointer = (jlong)(uintptr_t)s;
    (*env)->SetLongArrayRegion(env, out, 0, 1, &pointer);
    if ((*env)->ExceptionCheck(env)) {
        sk_free(s);
        return SK_IO;
    }
    return status;
}

JNIEXPORT jint JNICALL JNI(nOpenHybrid)(JNIEnv *env, jclass UNUSED cls, jbyteArray data,
                                        jbyteArray pin, jlong cache, jint policy, jlongArray out) {
    if (!data || !pin || cache < 0 || (uint64_t)cache > SIZE_MAX) return SK_INVALID;
    jsize length = (*env)->GetArrayLength(env, data);
    uint8_t digest[32];
    if (!length || length > MAX_TORRENT || (*env)->GetArrayLength(env, pin) != sizeof(digest)) {
        return SK_INVALID;
    }
    (*env)->GetByteArrayRegion(env, pin, 0, sizeof(digest), (jbyte *)digest);
    if ((*env)->ExceptionCheck(env)) return SK_IO;
    uint8_t *bytes = snapshot(env, data, length);
    if (!bytes) return SK_IO;
    sk_swarm *s = NULL;
    jint status = sk_open_hybrid(bytes, length, digest, (size_t)cache, policy, &s);
    free(bytes);
    return publish_hybrid(env, out, status, s);
}

JNIEXPORT jint JNICALL JNI(nOpenHybridHash)(JNIEnv *env, jclass UNUSED cls, jbyteArray hash,
                                            jbyteArray pin, jlong cache, jint policy, jlongArray out) {
    uint8_t v1[20], v2[32];
    if (!hash || !pin || cache < 0 || (uint64_t)cache > SIZE_MAX ||
        (*env)->GetArrayLength(env, hash) != sizeof(v1) ||
        (*env)->GetArrayLength(env, pin) != sizeof(v2)) {
        return SK_INVALID;
    }
    (*env)->GetByteArrayRegion(env, hash, 0, sizeof(v1), (jbyte *)v1);
    if ((*env)->ExceptionCheck(env)) return SK_IO;
    (*env)->GetByteArrayRegion(env, pin, 0, sizeof(v2), (jbyte *)v2);
    if ((*env)->ExceptionCheck(env)) return SK_IO;
    sk_swarm *s = NULL;
    jint status = sk_open_hybrid_hash(v1, v2, (size_t)cache, policy, &s);
    return publish_hybrid(env, out, status, s);
}

JNIEXPORT void JNICALL JNI(nStop)(JNIEnv UNUSED *env, jclass UNUSED cls, jlong p, jboolean is_range) {
    if (is_range) sk_cancel(range(p));
    else sk_stop(swarm(p));
}

JNIEXPORT void JNICALL JNI(nFree)(JNIEnv UNUSED *env, jclass UNUSED cls, jlong p, jboolean is_range) {
    if (is_range) sk_range_free(range(p));
    else sk_free(swarm(p));
}

static jint add_peer(JNIEnv *env, jlong p, jstring endpoint,
                     int32_t (*add)(sk_swarm *, const char *)) {
    if (!endpoint) return SK_INVALID;
    const char *address = (*env)->GetStringUTFChars(env, endpoint, NULL);
    if (!address) return SK_IO;
    jint status = add(swarm(p), address);
    (*env)->ReleaseStringUTFChars(env, endpoint, address);
    return status;
}

JNIEXPORT jint JNICALL JNI(nAddPeer)(JNIEnv *env, jclass UNUSED cls, jlong p, jstring endpoint) {
    return add_peer(env, p, endpoint, sk_add_peer);
}

JNIEXPORT jint JNICALL JNI(nAddPeerV2)(JNIEnv *env, jclass UNUSED cls, jlong p, jstring endpoint) {
    return add_peer(env, p, endpoint, sk_add_peer_v2);
}

JNIEXPORT jint JNICALL JNI(nAttach)(JNIEnv UNUSED *env, jclass UNUSED cls, jlong p, jint fd) {
    return fd < 0 ? SK_INVALID : sk_attach(swarm(p), fd);
}

JNIEXPORT jint JNICALL JNI(nAttachV2)(JNIEnv UNUSED *env, jclass UNUSED cls, jlong p, jint fd) {
    return fd < 0 ? SK_INVALID : sk_attach_v2(swarm(p), fd);
}

JNIEXPORT jint JNICALL JNI(nOnline)(JNIEnv UNUSED *env, jclass UNUSED cls, jlong p, jboolean online) {
    return sk_online(swarm(p), online);
}

JNIEXPORT jint JNICALL JNI(nSetPeerLimit)(JNIEnv UNUSED *env, jclass UNUSED cls, jlong p, jint limit) {
    return limit <= 0 ? SK_INVALID : sk_set_peer_limit(swarm(p), (uint32_t)limit);
}

JNIEXPORT jint JNICALL JNI(nSetUploadBudget)(JNIEnv UNUSED *env, jclass UNUSED cls, jlong p, jlong budget) {
    return sk_set_upload_budget(swarm(p), upload_budget(budget));
}

static jint write_count(JNIEnv *env, jlongArray out, jint status, uint64_t count) {
    if (status == SK_OK) {
        jlong bytes = (jlong)count;
        (*env)->SetLongArrayRegion(env, out, 0, 1, &bytes);
        if ((*env)->ExceptionCheck(env)) return SK_IO;
    }
    return status;
}

JNIEXPORT jint JNICALL JNI(nUploaded)(JNIEnv *env, jclass UNUSED cls, jlong p, jlongArray out) {
    uint64_t bytes = 0;
    jint status = sk_uploaded(swarm(p), &bytes);
    return write_count(env, out, status, bytes);
}

JNIEXPORT jint JNICALL JNI(nUploadBudgetNew)(JNIEnv *env, jclass UNUSED cls, jlong max_bytes,
                                             jlong bytes_per_second, jlongArray out) {
    if (max_bytes <= 0 || bytes_per_second < 0) return SK_INVALID;
    sk_upload_budget *budget = NULL;
    jint status = sk_upload_budget_new((uint64_t)max_bytes, (uint64_t)bytes_per_second, &budget);
    if (status == SK_OK) {
        jlong pointer = (jlong)(uintptr_t)budget;
        (*env)->SetLongArrayRegion(env, out, 0, 1, &pointer);
        if ((*env)->ExceptionCheck(env)) {
            sk_upload_budget_free(budget);
            return SK_IO;
        }
    }
    return status;
}

JNIEXPORT void JNICALL JNI(nUploadBudgetFree)(JNIEnv UNUSED *env, jclass UNUSED cls, jlong budget) {
    sk_upload_budget_free(upload_budget(budget));
}

JNIEXPORT jint JNICALL JNI(nUploadBudgetUsed)(JNIEnv *env, jclass UNUSED cls, jlong budget, jlongArray out) {
    uint64_t bytes = 0;
    jint status = sk_upload_budget_used(upload_budget(budget), &bytes);
    return write_count(env, out, status, bytes);
}

JNIEXPORT jint JNICALL JNI(nPeerId)(JNIEnv *env, jclass UNUSED cls, jlong p, jbyteArray id) {
    uint8_t peer[20];
    jint status = sk_peer_id(swarm(p), peer);
    if (status == SK_OK) (*env)->SetByteArrayRegion(env, id, 0, 20, (const jbyte *)peer);
    return status;
}

JNIEXPORT jint JNICALL JNI(nStats)(JNIEnv *env, jclass UNUSED cls, jlong p, jlongArray out) {
    sk_stats stats;
    jint status = sk_stats_get(swarm(p), &stats);
    if (status == SK_OK) {
        const jlong fields[] = {
            stats.received_bytes, stats.verified_bytes, stats.discarded_bytes,
            stats.requests, stats.cancels, stats.hedges, stats.bad_hashes,
            stats.cache_bytes, stats.pending_bytes, stats.peers, stats.ranges,
            stats.accepted_bytes, stats.ready_peers, stats.peer_drops, stats.complete_peers
        };
        (*env)->SetLongArrayRegion(env, out, 0, sizeof(fields) / sizeof(fields[0]), fields);
    }
    return status;
}

JNIEXPORT jint JNICALL JNI(nEvent)(JNIEnv *env, jclass UNUSED cls, jlong p,
                                  jlong after, jlongArray out) {
    if (after < 0) return SK_INVALID;
    sk_event event;
    jint status = sk_next_event(swarm(p), after, &event);
    if (status == 1) {
        const jlong fields[] = {event.sequence, event.kind, event.elapsed_us};
        (*env)->SetLongArrayRegion(env, out, 0, 3, fields);
    }
    return status;
}

JNIEXPORT jint JNICALL JNI(nMetadata)(JNIEnv *env, jclass UNUSED cls, jlong p,
                                      jint timeout, jbyteArray hash, jlongArray out) {
    if (timeout < 0) return SK_INVALID;
    jint files = sk_wait(swarm(p), timeout);
    if (files < 0) return files;
    uint8_t digest[20];
    uint64_t total;
    uint32_t piece;
    int32_t private_flag, multi;
    jint status = sk_meta(swarm(p), digest, &total, &piece, &private_flag, &multi);
    if (status != SK_OK) return status;
    const jlong fields[] = { total, piece, private_flag, multi };
    (*env)->SetByteArrayRegion(env, hash, 0, 20, (const jbyte *)digest);
    if ((*env)->ExceptionCheck(env)) return SK_IO;
    (*env)->SetLongArrayRegion(env, out, 0, 4, fields);
    return files;
}

JNIEXPORT jint JNICALL JNI(nFile)(JNIEnv *env, jclass UNUSED cls, jlong p, jint file, jlongArray out) {
    if (file < 0) return SK_INVALID;
    uint64_t offset, length;
    int32_t padding;
    jint status = sk_file(swarm(p), file, &offset, &length, &padding);
    if (status == SK_OK) {
        const jlong fields[] = { offset, length, padding };
        (*env)->SetLongArrayRegion(env, out, 0, 3, fields);
    }
    return status;
}

// Only use ordinary array elements for bounded metadata copies. No Java
// array is pinned across the blocking wait, read or advance calls.
static jint copy_bytes(JNIEnv *env, sk_swarm *s, jint file, jbyteArray out) {
    jsize length = out ? (*env)->GetArrayLength(env, out) : 0;
    jbyte *bytes = length ? (*env)->GetByteArrayElements(env, out, NULL) : NULL;
    if (length && !bytes) return SK_IO;
    jint size = file == -2 ? sk_title(s, (uint8_t *)bytes, length)
              : file == -1 ? sk_info(s, (uint8_t *)bytes, length)
                         : sk_name(s, file, (uint8_t *)bytes, length);
    if (bytes) (*env)->ReleaseByteArrayElements(env, out, bytes, 0);
    return out && size >= 0 && size != length ? SK_IO : size;
}

JNIEXPORT jint JNICALL JNI(nInfo)(JNIEnv *env, jclass UNUSED cls, jlong p, jbyteArray out) {
    return copy_bytes(env, swarm(p), -1, out);
}

JNIEXPORT jint JNICALL JNI(nTitle)(JNIEnv *env, jclass UNUSED cls, jlong p, jbyteArray out) {
    return copy_bytes(env, swarm(p), -2, out);
}

JNIEXPORT jint JNICALL JNI(nName)(JNIEnv *env, jclass UNUSED cls, jlong p, jint file, jbyteArray out) {
    return file < 0 ? SK_INVALID : copy_bytes(env, swarm(p), file, out);
}

JNIEXPORT jint JNICALL JNI(nProvideMetadata)(JNIEnv *env, jclass UNUSED cls, jlong p, jbyteArray data) {
    jsize length = data ? (*env)->GetArrayLength(env, data) : 0;
    if (!length || length > MAX_TORRENT) return SK_INVALID;
    uint8_t *bytes = snapshot(env, data, length);
    if (!bytes) return SK_IO;
    jint status = sk_provide_metadata(swarm(p), bytes, length);
    free(bytes);
    return status;
}

JNIEXPORT jint JNICALL JNI(nIndex)(JNIEnv *env, jclass UNUSED cls, jlong p,
                                   jbyteArray index, jbyteArray pin) {
    if (!index || !pin || (*env)->GetArrayLength(env, pin) != 32) return SK_INVALID;
    uint8_t digest[32];
    (*env)->GetByteArrayRegion(env, pin, 0, 32, (jbyte *)digest);
    if ((*env)->ExceptionCheck(env)) return SK_IO;
    jsize length = (*env)->GetArrayLength(env, index);
    if (!length || length > MAX_INDEX) return SK_INVALID;
    uint8_t *bytes = snapshot(env, index, length);
    if (!bytes) return SK_IO;
    jint status = sk_index(swarm(p), bytes, length, digest);
    free(bytes);
    return status;
}

JNIEXPORT jint JNICALL JNI(nPage)(JNIEnv *env, jclass UNUSED cls, jlong p,
                                  jint piece, jbyteArray hashes) {
    if (piece < 0 || !hashes) return SK_INVALID;
    jsize length = (*env)->GetArrayLength(env, hashes);
    if (length <= 0 || length > 65536) return SK_INVALID;
    uint8_t *bytes = snapshot(env, hashes, length);
    if (!bytes) return SK_IO;
    jint status = sk_page(swarm(p), piece, bytes, length);
    free(bytes);
    return status;
}

JNIEXPORT jlong JNICALL JNI(nCached)(JNIEnv UNUSED *env, jclass UNUSED cls, jlong p, jint file) {
    if (file < 0) return SK_INVALID;
    return sk_cached(swarm(p), file);
}

JNIEXPORT jlong JNICALL JNI(nBuffered)(JNIEnv UNUSED *env, jclass UNUSED cls, jlong p,
                                       jint file, jlong offset) {
    if (file < 0 || offset < 0) return SK_INVALID;
    return sk_buffered(swarm(p), file, offset);
}

JNIEXPORT jint JNICALL JNI(nRequest)(JNIEnv *env, jclass UNUSED cls, jlong p, jint file,
                                     jlong offset, jlong length, jint priority, jlongArray out) {
    if (file < 0 || offset < 0 || length < 0) return SK_INVALID;
    sk_range *r = NULL;
    jint status = sk_request(swarm(p), file, offset, length, priority, &r);
    if (status == SK_OK) {
        jlong pointer = (jlong)(uintptr_t)r;
        (*env)->SetLongArrayRegion(env, out, 0, 1, &pointer);
    }
    return status;
}

JNIEXPORT jint JNICALL JNI(nRead)(JNIEnv *env, jclass UNUSED cls, jlong p, jobject dst,
                                  jint start, jint length, jint timeout) {
    if (start < 0 || length <= 0 || timeout < 0 ||
        (jlong)start + length > (*env)->GetDirectBufferCapacity(env, dst)) return SK_INVALID;
    uint8_t *bytes = (*env)->GetDirectBufferAddress(env, dst);
    if (!bytes) return SK_INVALID;
    return sk_read(range(p), bytes + start, length, timeout);
}

JNIEXPORT jint JNICALL JNI(nAdvance)(JNIEnv UNUSED *env, jclass UNUSED cls, jlong p, jint timeout) {
    return timeout < 0 ? SK_INVALID : sk_advance(range(p), timeout);
}
