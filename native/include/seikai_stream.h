#ifndef SEIKAI_STREAM_H
#define SEIKAI_STREAM_H
#include <stddef.h>
#include <stdint.h>
#ifdef __cplusplus
extern "C" {
#endif

/* API v1. Opaque handles are thread-safe. Call stop/cancel to interrupt a
 * blocked call, join concurrent callers, then free that handle exactly once.
 * A range may outlive the swarm handle, but cannot read after swarm stop.
 * All buffers are borrowed only for the duration of a call. */
typedef struct sk_swarm sk_swarm;
typedef struct sk_range sk_range;
typedef struct sk_upload_budget sk_upload_budget;

enum sk_error {
    SK_OK = 0, SK_INVALID = -1, SK_CLOSED = -2, SK_TIMEOUT = -3,
    SK_OFFLINE = -4, SK_POLICY = -5, SK_BUSY = -6, SK_IO = -7
};
enum sk_policy { SK_DIRECT = 0, SK_ATTACHED_ONLY = 1 };
enum sk_priority { SK_PLAY = 0, SK_WARM = 1, SK_IDLE = 2 };

typedef struct {
    uint64_t received_bytes, verified_bytes, discarded_bytes;
    uint64_t requests, cancels, hedges, bad_hashes;
    uint64_t cache_bytes, pending_bytes, peers, ranges;
    uint64_t accepted_bytes, ready_peers, peer_drops;
    /* Advertises every piece, including peers currently choking us. */
    uint64_t complete_peers;
} sk_stats;

enum sk_event_kind {
    SK_METADATA = 1, SK_FIRST_BYTE = 2, SK_ABANDONED = 3,
    SK_SUSPENDED = 4, SK_RESUMED = 5, SK_BAD_HASH = 6, SK_HYBRID_PROOF = 7,
    /* V1 can serve a requested piece, but a hybrid magnet still needs
     * a v2 peer or sk_provide_metadata with a full .torrent. Once per swarm. */
    SK_NEED_PIECE_LAYERS = 8
};
typedef struct {
    uint64_t sequence, kind, elapsed_us;
} sk_event;

/* Parse a UTF-8 magnet, accepting hex and base32 v1 topics. No networking. */
int32_t sk_magnet_hash(const uint8_t *bytes, size_t length, uint8_t out[20]);
/* For a valid v1 magnet, returns 1 and writes the optional btmh SHA-256
 * or 0 for missing, malformed or conflicting btmh topics. Negative on
 * invalid input. Only trust a digest from an authenticated source. */
int32_t sk_magnet_hybrid_hash(const uint8_t *bytes, size_t length, uint8_t out[32]);
/* Inspect a magnet or .torrent without connecting or storing credentials.
 * UTF-8 URLs separated by LF, with a blank line between BEP 12 tiers.
 * URLs cannot contain whitespace or control characters. Returns the byte
 * count (0..65536) or a negative error. Copies only if capacity suffices.
 * Hints are untrusted and may contain private passkeys. Never log them. */
int32_t sk_tracker_hints(const uint8_t *bytes, size_t length, uint8_t *dst, size_t capacity);

/* Supply full .torrent bytes with hash=NULL, raw info bytes plus expected
 * 20-byte v1 hash, or only a hash for BEP 9. No trackers, DNS, peer exchange
 * or web seeds are contacted implicitly. cache_bytes=0 selects 48 MiB.
 * Direct mode accepts literal IP endpoints. Attached-only mode accepts only
 * already connected sockets provided by the host, e.g. through a VPN. */
int32_t sk_open(const uint8_t *bytes, size_t length, const uint8_t *hash,
                size_t cache_bytes, int32_t policy, sk_swarm **out);
/* Opt in to v2 verification of a full hybrid .torrent (including piece
 * layers). Supply the trusted SHA-256 of the exact info dictionary. The
 * v1 hash remains the discovery identity. Every media byte is verified
 * using the v2 tree, even when a peer only supports whole-piece reads.
 * Size the cache for at least one piece to allow that fallback. */
int32_t sk_open_hybrid(const uint8_t *torrent, size_t length, const uint8_t info_sha256[32],
                       size_t cache_bytes, int32_t policy, sk_swarm **out);
/* Start a trusted hybrid magnet with both topics. Race BEP 9 with
 * sk_provide_metadata. Multi-piece files need a v2 peer to authenticate
 * the requested piece layer or a matching full .torrent from the host.
 * Data is never released solely on the basis of a v1 hash in this mode. */
int32_t sk_open_hybrid_hash(const uint8_t hash[20], const uint8_t info_sha256[32],
                            size_t cache_bytes, int32_t policy, sk_swarm **out);
void sk_stop(sk_swarm *swarm);
void sk_free(sk_swarm *swarm);
int32_t sk_add_peer(sk_swarm *swarm, const char *ip_port);
/* Duplicates fd on Unix. The descriptor must be a connected stream. The
 * duplicate shares nonblocking mode. Close your copy after a successful call. */
int32_t sk_attach(sk_swarm *swarm, int32_t fd);
/* For a known v2 endpoint of a hybrid swarm, start and require the v2
 * handshake. Use the first 20 bytes of info_sha256 for discovery or MSE
 * on that route. The ordinary calls offer an upgrade on the v1 swarm. */
int32_t sk_add_peer_v2(sk_swarm *swarm, const char *ip_port);
int32_t sk_attach_v2(sk_swarm *swarm, int32_t fd);
/* Going offline synchronously drops all sockets. Reattach after reconnect. */
int32_t sk_online(sk_swarm *swarm, int32_t online);
int32_t sk_peer_id(sk_swarm *swarm, uint8_t out[20]);
int32_t sk_stats_get(sk_swarm *swarm, sk_stats *out);
/* Optional limit 1..96. Enables reclamation of stalled slots under real
 * demand. Lowering below current occupancy returns SK_BUSY. */
int32_t sk_set_peer_limit(sk_swarm *swarm, uint32_t limit);
/* Optional host-wide media payload allowance. max_bytes must be positive.
 * A nonzero bytes_per_second adds a token bucket with a 16 KiB burst.
 * Each attached swarm retains the allowance after the owner frees its
 * handle. Used counts payload committed, even if a connection later drops.
 * Protocol control traffic and metadata are outside the media allowance. */
int32_t sk_upload_budget_new(uint64_t max_bytes, uint64_t bytes_per_second, sk_upload_budget **out);
void sk_upload_budget_free(sk_upload_budget *budget);
int32_t sk_upload_budget_used(sk_upload_budget *budget, uint64_t *out);
/* Off by default. Set before connecting or after sk_online(0). NULL
 * disables. Only complete verified classic v1 pieces in cache are
 * eligible. No inbound listener, disk reads or extra media requests. */
int32_t sk_set_upload_budget(sk_swarm *swarm, sk_upload_budget *budget);
/* Per-swarm media bytes written to peer sockets. */
int32_t sk_uploaded(sk_swarm *swarm, uint64_t *out);
/* Anonymous events. Start at after=0, then pass the previous sequence.
 * The latest 64 events are retained. Returns 1, 0 when empty, or an error.
 * elapsed_us measures metadata or first authenticated hybrid proof from
 * open, or a play range's first read/abandonment from the request. */
int32_t sk_next_event(sk_swarm *swarm, uint64_t after, sk_event *out);

/* Wait for metadata. A zero timeout polls. Returns file count or error.
 * Metadata accessors require a successful wait. File indexes are zero-based
 * in v1 order including padding. Names are UTF-8 display strings, never paths.
 * sk_title (root name), sk_name and sk_info return required byte length,
 * without a NUL terminator.
 * They copy only when capacity is sufficient. */
int32_t sk_wait(sk_swarm *swarm, uint32_t timeout_ms);
/* Race BEP 9 against a provider's .torrent or cached raw info dictionary.
 * Verifies the opened hash, ignores hints and wakes all metadata waiters.
 * Matching input is idempotent. No peer or active range is restarted. */
int32_t sk_provide_metadata(sk_swarm *swarm, const uint8_t *bytes, size_t length);
int32_t sk_meta(sk_swarm *swarm, uint8_t hash[20], uint64_t *total,
                uint32_t *piece_length, int32_t *is_private, int32_t *multi_file);
int32_t sk_title(sk_swarm *swarm, uint8_t *dst, size_t capacity);
int32_t sk_info(sk_swarm *swarm, uint8_t *dst, size_t capacity);
int32_t sk_file(sk_swarm *swarm, uint32_t file, uint64_t *offset,
                uint64_t *length, int32_t *is_padding);
int32_t sk_name(sk_swarm *swarm, uint32_t file, uint8_t *dst, size_t capacity);
/* Optional SKI1 full index or SKI2 root. Only before the first range. Pin
 * the SHA-256 via a trusted publisher, never from the index download. */
int32_t sk_index(sk_swarm *swarm, const uint8_t *bytes, size_t length,
                 const uint8_t trusted_sha256[32]);
/* Optional SKI2 page. From the separate pages object fetch 32 bytes per
 * 16384-byte block, starting at piece * piece_length / 16384 * 32. Round
 * up the last block. May be installed during playback. Without a page the
 * core verifies a whole v1 piece. Page storage is capped at 32 MiB. */
int32_t sk_page(sk_swarm *swarm, uint32_t piece, const uint8_t *hashes, size_t length);

/* Offsets are file-relative. Count excludes all bytes past a hole or EOF. */
int64_t sk_buffered(sk_swarm *swarm, uint32_t file, uint64_t offset);
/* Verified bytes across all cached ranges in this file, excluding adjacent
 * files and padding. This can decrease on eviction. */
int64_t sk_cached(sk_swarm *swarm, uint32_t file);
int32_t sk_request(sk_swarm *swarm, uint32_t file, uint64_t offset,
                   uint64_t length, int32_t priority, sk_range **out);
/* Blocking off-UI-thread read, one caller per range. Returns verified byte
 * count, zero at EOF or a negative sk_error. sk_advance primes the cache
 * without copying. Start a new range to seek, cancel the superseded one. */
int32_t sk_read(sk_range *range, uint8_t *dst, size_t capacity, uint32_t timeout_ms);
int32_t sk_advance(sk_range *range, uint32_t timeout_ms);
void sk_cancel(sk_range *range);
void sk_range_free(sk_range *range);

#ifdef __cplusplus
}
#endif
#endif
