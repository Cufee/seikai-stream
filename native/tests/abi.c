/* A C host does not run Rust's main or install its signal handlers. */
#define _POSIX_C_SOURCE 200809L
#include <assert.h>
#include <signal.h>
#include <stdint.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>
#include "seikai_stream.h"

int main(void) {
    assert(signal(SIGPIPE, SIG_DFL) != SIG_ERR);
    sk_swarm *pool = NULL;
    const uint8_t hash[20] = {1};
    assert(sk_open(NULL, 0, hash, 0, SK_ATTACHED_ONLY, &pool) == SK_OK);
    assert(sk_add_peer(pool, "127.0.0.1:6881") == SK_POLICY);
    assert(sk_wait(pool, 0) == SK_TIMEOUT);
    assert(sk_set_peer_limit(pool, 0) == SK_INVALID);
    assert(sk_set_peer_limit(pool, 97) == SK_INVALID);
    assert(sk_set_peer_limit(pool, 4) == SK_OK);
    sk_upload_budget *budget = NULL;
    uint64_t uploaded = 1;
    assert(sk_upload_budget_new(0, 0, &budget) == SK_INVALID && !budget);
    assert(sk_upload_budget_new(65536, 8192, &budget) == SK_OK && budget);
    assert(sk_upload_budget_used(budget, &uploaded) == SK_OK && !uploaded);
    assert(sk_set_upload_budget(pool, budget) == SK_OK);
    sk_upload_budget_free(budget);
    assert(sk_uploaded(pool, &uploaded) == SK_OK && !uploaded);
    assert(sk_set_upload_budget(pool, NULL) == SK_OK);
    struct {
        sk_stats stats;
        uint64_t sentinel;
    } snapshot = {.sentinel = UINT64_MAX};
    for (uint64_t i = 1; i <= 32; ++i) {
        int pair[2];
        assert(socketpair(AF_UNIX, SOCK_STREAM, 0, pair) == 0);
        /* Leave the read half and peer open, forcing EPIPE on handshake. */
        assert(shutdown(pair[0], SHUT_WR) == 0);
        assert(sk_attach(pool, pair[0]) == SK_OK);
        assert(close(pair[0]) == 0);
        for (int n = 0; n < 2000; ++n) {
            assert(sk_stats_get(pool, &snapshot.stats) == SK_OK);
            if (snapshot.stats.peer_drops == i) break;
            nanosleep(&(struct timespec){.tv_nsec = 1000000}, NULL);
        }
        assert(snapshot.stats.peer_drops == i && snapshot.stats.peers == 0);
        assert(snapshot.sentinel == UINT64_MAX);
        assert(close(pair[1]) == 0);
    }
    assert(sk_online(pool, 0) == SK_OK);
    sk_event event;
    assert(sk_next_event(pool, 0, &event) == 1 && event.kind == SK_SUSPENDED);
    assert(sk_next_event(pool, event.sequence, &event) == 0);
    sk_stop(pool);
    assert(sk_wait(pool, 0) == SK_CLOSED);
    sk_free(pool);
    /* The library must neither kill the process nor mutate its disposition. */
    assert(signal(SIGPIPE, SIG_DFL) == SIG_DFL);
    return 0;
}
