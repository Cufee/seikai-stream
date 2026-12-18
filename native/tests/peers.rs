//! Loopback BEP 3 peers. Each expected wire message is a synchronization
//! point with the swarm's worker. Timeouts only bound a stalled test.
use seikai_stream::{EventKind, Policy, Priority, Range, Swarm, BLOCK};
use sha1::{Digest, Sha1};
use sha2::Sha256;
use std::{
    io::{ErrorKind, Read, Write},
    net::{Ipv4Addr, TcpListener, TcpStream},
    time::Duration,
};

const TIMEOUT: Duration = Duration::from_secs(5);
const REQUEST: u8 = 6;
const CANCEL: u8 = 8;
const SIZE: u64 = BLOCK as u64;

// Each byte in the fixture expands to one full block of that value.
fn swarm(blocks: &[u8], piece_blocks: usize, cache_blocks: usize) -> Swarm {
    let mut torrent = format!(
        "d4:infod6:lengthi{}e4:name5:video12:piece lengthi{}e6:pieces{}:",
        blocks.len() * BLOCK,
        piece_blocks * BLOCK,
        blocks.len().div_ceil(piece_blocks) * 20
    )
    .into_bytes();
    for piece in blocks.chunks(piece_blocks) {
        let mut hash = Sha1::new();
        for &byte in piece {
            hash.update([byte; BLOCK]);
        }
        torrent.extend_from_slice(&hash.finalize());
    }
    torrent.extend_from_slice(b"ee");
    Swarm::open(&torrent, None, cache_blocks * BLOCK, Policy::AttachedOnly).unwrap()
}

#[test]
fn invalid_destinations_are_rejected_before_connect() {
    let s = Swarm::open(&[], Some([1; 20]), 0, Policy::Direct).unwrap();
    for address in [
        "0.0.0.0:1",
        "[::]:1",
        "[::ffff:0.0.0.0]:1",
        "[::ffff:224.0.0.1]:1",
        "[ff02::1]:1",
        "127.0.0.1:0",
    ] {
        assert_eq!(
            s.add_peer(address.parse().unwrap()).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
    }
}

struct Peer(TcpStream);

impl Peer {
    fn seed(swarm: &Swarm, id: u8) -> Self {
        Self::with_limit(swarm, id, None)
    }

    fn with_limit(swarm: &Swarm, id: u8, reqq: Option<u8>) -> Self {
        let meta = swarm.wait(Duration::ZERO).unwrap();
        Self::connect(swarm, id, reqq, meta.hash, meta.pieces.len())
    }

    fn connect(swarm: &Swarm, id: u8, reqq: Option<u8>, hash: [u8; 20], pieces: usize) -> Self {
        Self::negotiate(swarm, id, reqq, hash, pieces, None)
    }

    fn negotiate(
        swarm: &Swarm,
        id: u8,
        reqq: Option<u8>,
        hash: [u8; 20],
        pieces: usize,
        upgrade: Option<[u8; 20]>,
    ) -> Self {
        let mut peer = Self::choked(swarm, id, reqq, hash, pieces, upgrade);
        peer.unchoke();
        peer
    }

    fn unchoke(&mut self) {
        self.0.write_all(&[0, 0, 0, 1, 1]).unwrap();
    }

    fn choked(
        swarm: &Swarm,
        id: u8,
        reqq: Option<u8>,
        hash: [u8; 20],
        pieces: usize,
        upgrade: Option<[u8; 20]>,
    ) -> Self {
        Self::choked_after(swarm, id, reqq, hash, pieces, upgrade, Duration::ZERO)
    }

    fn choked_after(
        swarm: &Swarm,
        id: u8,
        reqq: Option<u8>,
        hash: [u8; 20],
        pieces: usize,
        upgrade: Option<[u8; 20]>,
        delay: Duration,
    ) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (mut socket, _) = listener.accept().unwrap();
        socket.set_read_timeout(Some(TIMEOUT)).unwrap();
        socket.set_write_timeout(Some(TIMEOUT)).unwrap();
        socket.set_nodelay(true).unwrap();
        swarm.attach(client).unwrap();

        let mut handshake = [0; 68];
        socket.read_exact(&mut handshake).unwrap();
        if !delay.is_zero() {
            std::thread::sleep(delay);
        }
        assert_eq!(&handshake[..20], b"\x13BitTorrent protocol");
        assert_eq!(handshake[28..48], hash);
        assert_eq!(handshake[48..], swarm.peer_id());
        if let Some(v2) = upgrade {
            assert_ne!(handshake[27] & 0x10, 0);
            handshake[28..48].copy_from_slice(&v2);
        }
        handshake[20..28].fill(0);
        if reqq.is_some() {
            handshake[25] = 0x10;
        }
        handshake[48..].fill(id);
        socket.write_all(&handshake).unwrap();
        assert!(pieces <= 8);
        let bits = (0xffu16 << (8 - pieces)) as u8;
        socket.write_all(&[0, 0, 0, 2, 5, bits]).unwrap();
        if let Some(limit) = reqq {
            let msg = format!("d1:mde4:reqqi{limit}ee");
            socket
                .write_all(&(msg.len() as u32 + 2).to_be_bytes())
                .unwrap();
            socket.write_all(&[20, 0]).unwrap();
            socket.write_all(msg.as_bytes()).unwrap();
        }
        let mut interested = [0; 5];
        socket.read_exact(&mut interested).unwrap();
        assert_eq!(interested, [0, 0, 0, 1, 2]);
        if reqq.is_some() {
            let mut size = [0; 4];
            socket.read_exact(&mut size).unwrap();
            let mut msg = vec![0; u32::from_be_bytes(size) as usize];
            socket.read_exact(&mut msg).unwrap();
            assert_eq!(&msg[..2], &[20, 0]);
        }
        Self(socket)
    }

    #[track_caller]
    fn expect(&mut self, kind: u8, index: u32, begin: usize) {
        self.expect_size(kind, index, begin, BLOCK);
    }

    #[track_caller]
    fn expect_size(&mut self, kind: u8, index: u32, begin: usize, size: usize) {
        let mut frame = [0; 17];
        self.0.read_exact(&mut frame).unwrap();
        Self::check_request(&frame, kind, index, begin, size);
    }

    #[track_caller]
    fn check_request(frame: &[u8], kind: u8, index: u32, begin: usize, size: usize) {
        assert_eq!(frame[..5], [0, 0, 0, 13, kind]);
        assert_eq!(frame[5..9], index.to_be_bytes());
        assert_eq!(frame[9..13], (begin as u32).to_be_bytes());
        assert_eq!(frame[13..], (size as u32).to_be_bytes());
    }

    fn piece(&mut self, index: u32, begin: usize, byte: u8) {
        let mut frame = vec![byte; 13 + BLOCK];
        frame[..4].copy_from_slice(&(9 + BLOCK as u32).to_be_bytes());
        frame[4] = 7;
        frame[5..9].copy_from_slice(&index.to_be_bytes());
        frame[9..13].copy_from_slice(&(begin as u32).to_be_bytes());
        self.0.write_all(&frame).unwrap();
    }
}

#[track_caller]
fn read_block(range: &Range, byte: u8) {
    let mut bytes = vec![0; BLOCK];
    assert_eq!(range.read(&mut bytes, TIMEOUT).unwrap(), BLOCK);
    assert!(bytes.iter().all(|&b| b == byte));
    assert_eq!(range.advance(Duration::ZERO).unwrap(), 0);
}

#[test]
fn sustained_reads_overlap_large_pieces_without_releasing_unverified_bytes() {
    // Each piece fills the entire lookahead. With a two-slot queue the
    // second slot can start the next piece while the last block is in flight.
    const N: usize = 256;
    let pool = swarm(&[7; 3 * N], N, 2 * N);
    let mut peer = Peer::with_limit(&pool, 1, Some(2));
    let range = pool
        .request(0, 0, 3 * N as u64 * SIZE, Priority::Play)
        .unwrap();
    for i in 0..N {
        peer.expect(REQUEST, 0, i * BLOCK);
        peer.piece(0, i * BLOCK, 7);
    }
    for _ in 0..4 {
        assert_eq!(range.advance(TIMEOUT).unwrap(), 1 << 20);
    }
    for i in 0..N - 1 {
        peer.expect(REQUEST, 1, i * BLOCK);
        peer.piece(1, i * BLOCK, 7);
    }
    peer.expect(REQUEST, 1, (N - 1) * BLOCK);
    peer.expect(REQUEST, 2, 0);
    assert_eq!(pool.buffered(0, N as u64 * SIZE).unwrap(), 0);
    peer.piece(1, (N - 1) * BLOCK, 7);
    assert_eq!(range.advance(TIMEOUT).unwrap(), 1 << 20);
}

#[test]
fn a_late_private_torrent_uses_the_existing_connection_and_refuses_metadata_requests() {
    let mut info = b"d6:lengthi16384e4:name1:x12:piece lengthi16384e6:pieces20:".to_vec();
    info.extend(Sha1::digest([5; BLOCK]));
    info.extend(b"7:privatei1ee");
    let hash = Sha1::digest(&info).into();
    let pool = Swarm::open(&[], Some(hash), BLOCK, Policy::AttachedOnly).unwrap();
    let mut peer = Peer::connect(&pool, 1, Some(1), hash, 1);
    // No ut_metadata service from this peer. An unrelated provider result
    // cannot wake the wait or change the swarm's expected identity.
    let other = swarm(&[1], 1, 1).wait(TIMEOUT).unwrap();
    assert!(pool.provide_metadata(&other.info).is_err());
    assert!(pool.wait(Duration::ZERO).is_err());
    let torrent = [b"d4:info".as_slice(), &info, b"e"].concat();
    pool.provide_metadata(&torrent).unwrap();
    assert!(pool.wait(Duration::ZERO).unwrap().private);
    let range = pool.request(0, 0, SIZE, Priority::Play).unwrap();
    peer.expect(REQUEST, 0, 0);
    pool.provide_metadata(&info).unwrap();
    assert!(pool.next_event(1).is_none());
    peer.piece(0, 0, 5);
    read_block(&range, 5);
    // The extension was negotiated before the private flag was known.
    // Answer a later peer metadata request with a rejection, never the info.
    for msg in [
        b"\x14\x00d1:md11:ut_metadatai7eee".as_slice(),
        b"\x14\x01d8:msg_typei0e5:piecei0ee",
    ] {
        peer.0.write_all(&(msg.len() as u32).to_be_bytes()).unwrap();
        peer.0.write_all(msg).unwrap();
    }
    let reject = b"\x14\x07d8:msg_typei2e5:piecei0ee";
    let mut frame = vec![0; 4 + reject.len()];
    peer.0.read_exact(&mut frame).unwrap();
    assert_eq!(&frame[4..], reject);
    assert_eq!(pool.stats().requests, 1);
}

#[test]
fn playback_hedges_a_stalled_block_and_cancels_the_loser() {
    let swarm = swarm(&[1], 1, 1);
    let mut slow = Peer::seed(&swarm, 1);
    let playback = swarm.request(0, 0, SIZE, Priority::Play).unwrap();
    slow.expect(REQUEST, 0, 0);

    // Keep the first socket open and silent until the other peer wins.
    let mut fast = Peer::seed(&swarm, 2);
    fast.expect(REQUEST, 0, 0);
    fast.piece(0, 0, 1);
    read_block(&playback, 1);
    slow.expect(CANCEL, 0, 0);
    let stats = swarm.stats();
    assert_eq!(stats.hedges, 1);
    assert_eq!(stats.requests, 2);
    assert_eq!(stats.verified_bytes, SIZE);
}

// Wire writes and verified reader bytes can become visible before the
// worker publishes its recomputed pending-byte total for this poll.
#[track_caller]
fn check_copies(pool: &Swarm, requests: u64, cancels: u64, pending: u64) {
    check_transfers(pool, requests, cancels, pending, 0);
}

#[track_caller]
fn check_transfers(pool: &Swarm, requests: u64, cancels: u64, pending: u64, drops: u64) {
    let start = std::time::Instant::now();
    loop {
        let stats = pool.stats();
        assert!(
            stats.requests <= requests && stats.cancels <= cancels && stats.peer_drops <= drops,
            "{stats:?}"
        );
        if (
            stats.requests,
            stats.cancels,
            stats.pending_bytes,
            stats.peer_drops,
        ) == (requests, cancels, pending * SIZE, drops)
        {
            return;
        }
        assert!(start.elapsed() < TIMEOUT, "{stats:?}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn playback_rotates_a_stalled_hedge_only_when_a_third_source_arrives() {
    let pool = swarm(&[7], 1, 1);
    let mut first = Peer::seed(&pool, 1);
    let play = pool.request(0, 0, SIZE, Priority::Play).unwrap();
    first.expect(REQUEST, 0, 0);
    let mut second = Peer::seed(&pool, 2);
    second.expect(REQUEST, 0, 0);

    // Without an alternate, leave both requests live across repeated stall
    // checks. Canceling and reissuing to the same two peers cannot help.
    assert_eq!(
        play.advance(Duration::from_millis(1500))
            .unwrap_err()
            .kind(),
        ErrorKind::TimedOut
    );
    check_copies(&pool, 2, 0, 2);

    let mut late = Peer::seed(&pool, 3);
    late.expect(REQUEST, 0, 0);
    check_copies(&pool, 3, 1, 2);
    late.piece(0, 0, 7);
    read_block(&play, 7);
    first.expect(CANCEL, 0, 0);
    second.expect(CANCEL, 0, 0);
    check_copies(&pool, 3, 2, 0);
    assert_eq!(pool.stats().verified_bytes, SIZE);
}

#[test]
fn warm_work_resumes_at_the_probe_deadline_without_new_socket_traffic() {
    let pool = swarm(&[7, 8], 1, 2);
    let hash = pool.wait(Duration::ZERO).unwrap().hash;
    let mut only = Peer::connect(&pool, 1, None, hash, 1);
    let _missing = pool.request(0, SIZE, SIZE, Priority::Play).unwrap();
    let warm = pool.request(0, 0, SIZE, Priority::Warm).unwrap();
    only.0
        .set_read_timeout(Some(Duration::from_millis(650)))
        .unwrap();
    only.expect(REQUEST, 0, 0);
    only.piece(0, 0, 7);
    read_block(&warm, 7);
}

#[test]
fn a_new_peer_can_replace_a_stale_copy_while_a_fresh_hedge_stays_live() {
    let pool = swarm(&[7], 1, 1);
    let mut old = Peer::seed(&pool, 1);
    let play = pool.request(0, 0, SIZE, Priority::Play).unwrap();
    old.expect(REQUEST, 0, 0);
    assert_eq!(
        play.advance(Duration::from_millis(500)).unwrap_err().kind(),
        ErrorKind::TimedOut
    );
    let mut fresh = Peer::seed(&pool, 2);
    fresh.expect(REQUEST, 0, 0);
    let mut late = Peer::seed(&pool, 3);
    late.0
        .set_read_timeout(Some(Duration::from_millis(250)))
        .unwrap();
    late.expect(REQUEST, 0, 0);
    old.expect(CANCEL, 0, 0);
    check_copies(&pool, 3, 1, 2);
    fresh.piece(0, 0, 7);
    read_block(&play, 7);
    late.expect(CANCEL, 0, 0);
    check_copies(&pool, 3, 2, 0);
}

#[test]
fn silent_copies_do_not_cycle_and_a_choked_alternate_is_left_alone() {
    let pool = swarm(&[7], 1, 1);
    let mut first = Peer::seed(&pool, 1);
    let play = pool.request(0, 0, SIZE, Priority::Play).unwrap();
    first.expect(REQUEST, 0, 0);
    let mut second = Peer::seed(&pool, 2);
    second.expect(REQUEST, 0, 0);
    let mut third = Peer::seed(&pool, 3);
    third.expect(REQUEST, 0, 0);
    first.expect(CANCEL, 0, 0);
    check_copies(&pool, 3, 1, 2);

    let hash = pool.wait(Duration::ZERO).unwrap().hash;
    let mut fourth = Peer::choked(&pool, 4, None, hash, 1, None);
    // A canceled connection must not get the block again. Keepalives
    // on the live pair must neither count as progress nor trigger churn.
    for _ in 0..22 {
        second.0.write_all(&[0; 4]).unwrap();
        third.0.write_all(&[0; 4]).unwrap();
        std::thread::sleep(Duration::from_millis(40));
    }
    check_copies(&pool, 3, 1, 2);
    fourth.unchoke();
    fourth.expect(REQUEST, 0, 0);
    second.expect(CANCEL, 0, 0);
    check_copies(&pool, 4, 2, 2);
    fourth.piece(0, 0, 7);
    read_block(&play, 7);
    third.expect(CANCEL, 0, 0);
    check_copies(&pool, 4, 3, 0);
}

#[test]
fn a_late_seed_finishes_the_probe_and_seek_without_refilling_ten_silent_queues() {
    use std::time::Instant;

    const N: usize = 8;
    const DEADLINE: Duration = Duration::from_millis(1500);
    let blocks: Vec<_> = (1..=2 * N as u8).collect();
    let pool = swarm(&blocks, N, 2 * N);
    pool.set_peer_limit(40).unwrap();
    let _silent: Vec<_> = (1..=10).map(|id| Peer::seed(&pool, id)).collect();
    let start = Instant::now();
    loop {
        let stats = pool.stats();
        if stats.complete_peers == 10 && stats.ready_peers == 10 {
            break;
        }
        assert!(start.elapsed() < TIMEOUT, "{stats:?}");
        std::thread::sleep(Duration::from_millis(1));
    }

    let head = pool.request(0, 0, SIZE, Priority::Play).unwrap();
    assert_eq!(
        head.advance(Duration::from_millis(500)).unwrap_err().kind(),
        ErrorKind::TimedOut
    );
    assert!(pool.stats().requests >= N as u64);

    let arrival = Instant::now();
    let mut seed = Peer::seed(&pool, 11);
    seed.0.set_read_timeout(Some(DEADLINE)).unwrap();
    let mut serve = |piece: u32, play: Range, start: Instant| {
        let mut seen = [false; N];
        for i in 0..N {
            let mut frame = [0; 17];
            seed.0.read_exact(&mut frame).unwrap();
            let begin = u32::from_be_bytes(frame[9..13].try_into().unwrap()) as usize;
            let slot = begin / BLOCK;
            Peer::check_request(&frame, REQUEST, piece, slot * BLOCK, BLOCK);
            assert!(slot < N && !seen[slot], "unexpected block {piece}/{slot}");
            seen[slot] = true;
            // Model the first round trip and then a 2 MiB/s payload stream.
            std::thread::sleep(Duration::from_millis(if i == 0 { 80 } else { 8 }));
            seed.piece(piece, begin, blocks[piece as usize * N + slot]);
        }
        read_block(&play, blocks[piece as usize * N]);
        assert!(
            start.elapsed() < DEADLINE,
            "piece {piece} took {:?}",
            start.elapsed()
        );
    };
    serve(0, head, arrival);
    let start = Instant::now();
    let seek = pool
        .request(0, N as u64 * SIZE, SIZE, Priority::Play)
        .unwrap();
    serve(1, seek, start);

    // Only the late seed served data. Every other request must have
    // been canceled, regardless of the order in which peers were polled.
    let requests = pool.stats().requests;
    let served = (2 * N) as u64;
    let silent = requests - served;
    check_copies(&pool, requests, silent, 0);
    assert!(silent <= 16, "{silent} requests to silent peers");
    assert_eq!(pool.stats().verified_bytes, served * SIZE);
}

#[test]
fn fresh_payload_requalifies_a_rotated_peer_after_a_disconnect() {
    let pool = swarm(&[7, 8], 1, 2);
    let hash = pool.wait(Duration::ZERO).unwrap().hash;
    let mut first = Peer::with_limit(&pool, 1, Some(1));
    let old = pool.request(0, 0, SIZE, Priority::Play).unwrap();
    first.expect(REQUEST, 0, 0);
    let mut second = Peer::connect(&pool, 2, None, hash, 1);
    second.expect(REQUEST, 0, 0);
    let mut third = Peer::connect(&pool, 3, None, hash, 1);
    third.expect(REQUEST, 0, 0);
    first.expect(CANCEL, 0, 0);
    check_copies(&pool, 3, 1, 2);

    // Only the rotated peer offers piece 1. Keep its single slot occupied
    // until the replacement disconnects, leaving piece 0 stuck on second.
    let seek = pool.request(0, SIZE, SIZE, Priority::Play).unwrap();
    first.expect(REQUEST, 1, 0);
    drop(third);
    check_transfers(&pool, 4, 1, 2, 1);
    first.piece(1, 0, 8);
    read_block(&seek, 8);

    first
        .0
        .set_read_timeout(Some(Duration::from_millis(1500)))
        .unwrap();
    first.expect(REQUEST, 0, 0);
    check_transfers(&pool, 5, 1, 2, 1);
    first.piece(0, 0, 7);
    read_block(&old, 7);
    second.expect(CANCEL, 0, 0);
    check_transfers(&pool, 5, 2, 0, 1);
    assert_eq!(pool.stats().verified_bytes, 2 * SIZE);
}

#[test]
fn a_slow_peer_can_finish_the_piece_when_the_winner_stalls_or_disconnects() {
    for disconnect in [false, true] {
        let pool = swarm(&[7, 8], 2, 2);
        let mut slow = Peer::with_limit(&pool, 1, Some(1));
        let play = pool.request(0, 0, SIZE, Priority::Play).unwrap();
        slow.expect(REQUEST, 0, 0);
        // Age the first request so the late peer gets its hedge before
        // the remaining block and the losing peer goes into backoff.
        assert_eq!(
            play.advance(Duration::from_millis(600)).unwrap_err().kind(),
            ErrorKind::TimedOut
        );
        let mut winner = Peer::with_limit(&pool, 2, Some(2));
        winner.expect(REQUEST, 0, 0);
        winner.piece(0, 0, 7);
        winner.expect(REQUEST, 0, BLOCK);
        slow.expect(CANCEL, 0, 0);
        assert_eq!(pool.buffered(0, 0).unwrap(), 0);

        let mut winner = (!disconnect).then_some(winner);
        let drops = u64::from(disconnect);
        slow.0
            .set_read_timeout(Some(Duration::from_millis(1500)))
            .unwrap();
        slow.expect(REQUEST, 0, BLOCK);
        check_transfers(&pool, 4, 1, 2 - drops, drops);
        slow.piece(0, BLOCK, 8);
        read_block(&play, 7);
        if let Some(peer) = &mut winner {
            peer.expect(CANCEL, 0, BLOCK);
        }
        check_transfers(&pool, 4, 2 - drops, 0, drops);
        assert_eq!(pool.stats().verified_bytes, 2 * SIZE);
    }
}

#[test]
fn recent_progress_can_expire_after_the_duplicate_probe_deadline() {
    let pool = swarm(&[7, 8], 2, 2);
    let mut slow = Peer::with_limit(&pool, 1, Some(1));
    let play = pool.request(0, 0, SIZE, Priority::Play).unwrap();
    slow.expect(REQUEST, 0, 0);
    assert_eq!(
        play.advance(Duration::from_millis(500)).unwrap_err().kind(),
        ErrorKind::TimedOut
    );
    let mut winner = Peer::with_limit(&pool, 2, Some(2));
    winner.expect(REQUEST, 0, 0);
    winner.expect(REQUEST, 0, BLOCK);
    // At two seconds the second block is late, but its source still
    // looks productive. Wake again when its last progress expires.
    std::thread::sleep(Duration::from_millis(1800));
    winner.piece(0, 0, 7);
    slow.expect(CANCEL, 0, 0);
    slow.0
        .set_read_timeout(Some(Duration::from_millis(1250)))
        .unwrap();
    slow.expect(REQUEST, 0, BLOCK);
    slow.piece(0, BLOCK, 8);
    read_block(&play, 7);
    winner.expect(CANCEL, 0, BLOCK);
    check_copies(&pool, 4, 2, 0);
}

#[test]
fn unrelated_warm_request_cannot_exclude_the_only_late_source() {
    let pool = swarm(&[7, 8], 1, 2);
    let hash = pool.wait(Duration::ZERO).unwrap().hash;
    let mut first = Peer::connect(&pool, 1, None, hash, 1);
    let play = pool.request(0, 0, SIZE, Priority::Play).unwrap();
    first.expect(REQUEST, 0, 0);
    let mut second = Peer::connect(&pool, 2, None, hash, 1);
    second.expect(REQUEST, 0, 0);

    let warm = pool.request(0, SIZE, SIZE, Priority::Warm).unwrap();
    let mut late = Peer::choked(&pool, 3, Some(2), hash, 0, None);
    late.0.write_all(&[0, 0, 0, 5, 4, 0, 0, 0, 1]).unwrap();
    late.unchoke();
    late.expect(REQUEST, 1, 0);
    // The new source already has a free slot. Don't wait for the
    // foreground retry timer just because a warm request is outstanding.
    late.0
        .set_read_timeout(Some(Duration::from_millis(1500)))
        .unwrap();
    late.0.write_all(&[0, 0, 0, 5, 4, 0, 0, 0, 0]).unwrap();
    late.expect(REQUEST, 0, 0);
    first.expect(CANCEL, 0, 0);
    check_copies(&pool, 4, 1, 3);
    late.piece(0, 0, 7);
    read_block(&play, 7);
    second.expect(CANCEL, 0, 0);
    warm.cancel();
    late.expect(CANCEL, 1, 0);
    check_copies(&pool, 4, 3, 0);
}

#[test]
fn playback_keeps_an_original_copy_live_for_the_last_missing_block() {
    let pool = swarm(&[7, 8, 9], 3, 3);
    pool.set_peer_limit(40).unwrap();
    let mut first = Peer::seed(&pool, 1);
    let play = pool.request(0, 0, SIZE, Priority::Play).unwrap();
    for begin in [0, BLOCK, 2 * BLOCK] {
        first.expect(REQUEST, 0, begin);
    }
    first.piece(0, 0, 7);
    first.piece(0, 2 * BLOCK, 9);
    wait_received(&pool, 2 * SIZE);

    let mut second = Peer::seed(&pool, 2);
    second.expect(REQUEST, 0, BLOCK);
    let mut late = Peer::seed(&pool, 3);
    late.expect(REQUEST, 0, BLOCK);
    check_copies(&pool, 5, 1, 2);
    assert_eq!(pool.buffered(0, 0).unwrap(), 0);

    // Race both old replies against cancellation. Either original may
    // survive, but it must finish the piece without the new peer's reply.
    first.piece(0, BLOCK, 8);
    second.piece(0, BLOCK, 8);
    read_block(&play, 7);
    late.expect(CANCEL, 0, BLOCK);
    wait_received(&pool, 4 * SIZE);
    check_copies(&pool, 5, 2, 0);
    let stats = pool.stats();
    assert_eq!(stats.accepted_bytes, 3 * SIZE);
    assert_eq!(stats.verified_bytes, 3 * SIZE);
    assert_eq!(stats.discarded_bytes, SIZE);
}

#[test]
fn corrupt_piece_is_invisible_and_retried_from_a_good_peer() {
    let swarm = swarm(&[1, 2], 2, 2);
    let mut bad = Peer::seed(&swarm, 1);
    let playback = swarm.request(0, 0, SIZE, Priority::Play).unwrap();
    bad.expect(REQUEST, 0, 0);
    bad.expect(REQUEST, 0, BLOCK);
    bad.piece(0, 0, 99);

    // A choke clears outstanding requests. The renewed request proves
    // the worker has processed the first block but still lacks the tail.
    bad.0.write_all(&[0, 0, 0, 1, 0, 0, 0, 0, 1, 1]).unwrap();
    bad.expect(REQUEST, 0, BLOCK);
    let check_empty = || {
        let mut byte = [42];
        let err = playback.read(&mut byte, Duration::ZERO).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::TimedOut);
        assert_eq!(byte, [42]);
        assert_eq!(swarm.buffered(0, 0).unwrap(), 0);
        assert_eq!(swarm.stats().verified_bytes, 0);
    };
    check_empty();
    bad.piece(0, BLOCK, 2);
    assert_eq!(bad.0.read(&mut [0]).unwrap(), 0);
    check_empty();

    let mut good = Peer::seed(&swarm, 2);
    good.expect(REQUEST, 0, 0);
    good.expect(REQUEST, 0, BLOCK);
    good.piece(0, BLOCK, 2);
    good.piece(0, 0, 1);
    read_block(&playback, 1);
    let stats = swarm.stats();
    assert_eq!(stats.bad_hashes, 1);
    assert_eq!(stats.discarded_bytes, 2 * SIZE);
    assert_eq!(stats.verified_bytes, 2 * SIZE);
}

#[test]
fn seek_cancels_an_accelerated_queue_before_requesting_the_new_piece() {
    const N: usize = 64;
    let mut bytes = vec![7; N];
    bytes.push(8);
    let pool = swarm(&bytes, N, N);
    let hash = pool.wait(Duration::ZERO).unwrap().hash;
    let mut peer = Peer::choked_after(&pool, 1, Some(56), hash, 2, None, Duration::from_millis(40));
    peer.unchoke();
    let old = pool.request(0, 0, SIZE, Priority::Play).unwrap();
    for i in 0..8 {
        peer.expect(REQUEST, 0, i * BLOCK);
    }
    for i in 0..8 {
        std::thread::sleep(Duration::from_millis(if i == 0 { 600 } else { 2 }));
        peer.piece(0, i * BLOCK, 7);
        wait_received(&pool, (i + 1) as u64 * SIZE);
    }
    let depth = (pool.stats().pending_bytes / SIZE) as usize;
    assert!((16..=56).contains(&depth), "unexpected queue depth {depth}");
    for i in 8..8 + depth {
        peer.expect(REQUEST, 0, i * BLOCK);
    }
    old.cancel();
    let seek = pool
        .request(0, N as u64 * SIZE, SIZE, Priority::Play)
        .unwrap();
    let mut seen = [false; N];
    for _ in 0..depth {
        let mut frame = [0; 17];
        peer.0.read_exact(&mut frame).unwrap();
        let begin = u32::from_be_bytes(frame[9..13].try_into().unwrap()) as usize;
        let i = begin / BLOCK;
        Peer::check_request(&frame, CANCEL, 0, i * BLOCK, BLOCK);
        assert!((8..8 + depth).contains(&i) && !seen[i]);
        seen[i] = true;
    }
    peer.expect(REQUEST, 1, 0);
    peer.piece(0, 8 * BLOCK, 7);
    peer.piece(1, 0, 8);
    read_block(&seek, 8);
    check_copies(&pool, depth as u64 + 9, depth as u64, 0);
    let stats = pool.stats();
    assert_eq!(stats.verified_bytes, SIZE);
    assert!(stats.discarded_bytes >= SIZE);
    eprintln!("seek canceled {depth} pending blocks");
}

#[test]
fn seek_cancels_only_unshared_work_and_discards_late_data() {
    let swarm = swarm(&[1, 2, 3], 1, 3);
    let mut peer = Peer::seed(&swarm, 1);
    let stale = swarm.request(0, 0, 2 * SIZE, Priority::Play).unwrap();
    peer.expect(REQUEST, 0, 0);
    peer.expect(REQUEST, 1, 0);

    let other = swarm.request(0, SIZE, SIZE, Priority::Warm).unwrap();
    stale.cancel();
    peer.expect(CANCEL, 0, 0);
    assert_eq!(
        stale.advance(Duration::ZERO).unwrap_err().kind(),
        ErrorKind::Interrupted
    );
    let seek = swarm.request(0, 2 * SIZE, SIZE, Priority::Play).unwrap();
    peer.expect(REQUEST, 2, 0);

    // Send a valid late block first, then the two live responses in order.
    peer.piece(0, 0, 1);
    peer.piece(2, 0, 3);
    peer.piece(1, 0, 2);
    read_block(&seek, 3);
    read_block(&other, 2);
    assert_eq!(swarm.buffered(0, 0).unwrap(), 0);
    assert_eq!(swarm.buffered(0, SIZE).unwrap(), 2 * SIZE);
    let stats = swarm.stats();
    assert_eq!(stats.discarded_bytes, SIZE);
    assert_eq!(stats.verified_bytes, 2 * SIZE);
    assert_eq!(stats.cancels, 1);
    assert_eq!(stats.requests, 3);
}

#[test]
fn bounded_cache_keeps_recently_read_pieces_and_refetches_evicted_data() {
    let swarm = swarm(&[1, 2, 3], 1, 2);
    let mut peer = Peer::seed(&swarm, 1);
    let mut fetch = |index: u32| {
        let range = swarm
            .request(0, u64::from(index) * SIZE, SIZE, Priority::Play)
            .unwrap();
        peer.expect(REQUEST, index, 0);
        assert!(swarm.stats().cache_bytes <= SIZE);
        let byte = index as u8 + 1;
        peer.piece(index, 0, byte);
        read_block(&range, byte);
        assert!(swarm.stats().cache_bytes <= 2 * SIZE);
    };
    fetch(0);
    fetch(1);
    assert_eq!(swarm.buffered(0, 0).unwrap(), 2 * SIZE);
    let replay = swarm.request(0, 0, SIZE, Priority::Play).unwrap();
    read_block(&replay, 1);
    fetch(2);
    assert_eq!(swarm.buffered(0, 0).unwrap(), SIZE);
    assert_eq!(swarm.buffered(0, SIZE).unwrap(), 0);
    assert_eq!(swarm.cached(0).unwrap(), 2 * SIZE);
    fetch(1);
    assert_eq!(swarm.buffered(0, 0).unwrap(), 0);
    assert_eq!(swarm.buffered(0, SIZE).unwrap(), 2 * SIZE);
    assert_eq!(swarm.stats().requests, 4);
}

#[test]
fn a_preempted_reader_immediately_moves_to_an_idle_source() {
    let pool = swarm(&[7, 8], 1, 2);
    let mut first = Peer::with_limit(&pool, 1, Some(1));
    let old = pool.request(0, 0, SIZE, Priority::Play).unwrap();
    first.expect(REQUEST, 0, 0);
    let hash = pool.wait(Duration::ZERO).unwrap().hash;
    let mut other = Peer::connect(&pool, 2, Some(1), hash, 1);
    let new = pool.request(0, SIZE, SIZE, Priority::Play).unwrap();
    first.expect(CANCEL, 0, 0);
    first.expect(REQUEST, 1, 0);
    other.expect(REQUEST, 0, 0);
    check_copies(&pool, 3, 1, 2);
    first.piece(1, 0, 8);
    other.piece(0, 0, 7);
    read_block(&new, 8);
    read_block(&old, 7);
}

#[test]
fn releasing_upload_space_wakes_all_waiting_swarms() {
    use seikai_stream::UploadBudget;
    let prepare = |budget: &UploadBudget| {
        let pool = swarm(&[1, 2, 3], 1, 2);
        pool.set_upload_budget(Some(budget)).unwrap();
        let mut seed = Peer::seed(&pool, 1);
        let first = pool.request(0, 0, SIZE, Priority::Play).unwrap();
        seed.expect(REQUEST, 0, 0);
        seed.piece(0, 0, 1);
        read_block(&first, 1);
        let hash = pool.wait(Duration::ZERO).unwrap().hash;
        let mut downloader = Peer::choked(&pool, 2, None, hash, 0, None).0;
        let mut have = [0; 9];
        downloader.read_exact(&mut have).unwrap();
        assert_eq!(have, [0, 0, 0, 5, 4, 0, 0, 0, 0]);
        downloader.write_all(&[0, 0, 0, 1, 2]).unwrap();
        let mut control = [0; 5];
        downloader.read_exact(&mut control).unwrap();
        assert_eq!(control, [0, 0, 0, 1, 1]);
        let held = pool.request(0, SIZE, SIZE, Priority::Play).unwrap();
        seed.expect(REQUEST, 1, 0);
        seed.piece(1, 0, 2);
        assert_eq!(held.read(&mut [0; 1], TIMEOUT).unwrap(), 1);
        let warm = pool.request(0, 2 * SIZE, SIZE, Priority::Warm).unwrap();
        seed.0
            .set_read_timeout(Some(Duration::from_millis(650)))
            .unwrap();
        (pool, seed, downloader, held, warm)
    };
    for disconnect in [false, true] {
        let budget = UploadBudget::new(SIZE, 0).unwrap();
        let (a, mut seed, mut receiver, _held, warm) = prepare(&budget);
        let other = (!disconnect).then(|| prepare(&budget));
        assert_eq!(
            warm.advance(Duration::from_millis(100)).unwrap_err().kind(),
            ErrorKind::TimedOut
        );
        assert_eq!(a.stats().requests, 2);
        if disconnect {
            drop(receiver);
        } else {
            receiver
                .write_all(&[0, 0, 0, 13, 6, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 64, 0])
                .unwrap();
            let mut frame = vec![0; BLOCK + 13];
            receiver.read_exact(&mut frame).unwrap();
            assert_eq!(budget.used(), SIZE);
        }
        seed.expect(REQUEST, 2, 0);
        seed.piece(2, 0, 3);
        read_block(&warm, 3);
        if let Some((_pool, mut seed, _receiver, _held, warm)) = other {
            seed.expect(REQUEST, 2, 0);
            seed.piece(2, 0, 3);
            read_block(&warm, 3);
        }
    }
}

#[test]
fn uploading_pins_only_one_verified_piece_until_the_allowance_is_spent() {
    let pool = swarm(&[1, 2, 3, 4], 1, 2);
    let allowance = seikai_stream::UploadBudget::new(SIZE, 0).unwrap();
    pool.set_upload_budget(Some(&allowance)).unwrap();
    let mut seed = Peer::seed(&pool, 1);
    let mut fetch = |index: u32| {
        let range = pool
            .request(0, u64::from(index) * SIZE, SIZE, Priority::Play)
            .unwrap();
        seed.expect(REQUEST, index, 0);
        let byte = index as u8 + 1;
        seed.piece(index, 0, byte);
        read_block(&range, byte);
        assert!(pool.cached(0).unwrap() <= 2 * SIZE);
    };
    fetch(0);
    let hash = pool.wait(Duration::ZERO).unwrap().hash;
    let mut downloader = Peer::choked(&pool, 2, None, hash, 0, None).0;
    let mut have = [0; 9];
    downloader.read_exact(&mut have).unwrap();
    assert_eq!(have, [0, 0, 0, 5, 4, 0, 0, 0, 0]);
    downloader.write_all(&[0, 0, 0, 1, 2]).unwrap();
    let mut control = [0; 5];
    downloader.read_exact(&mut control).unwrap();
    assert_eq!(control, [0, 0, 0, 1, 1]);

    fetch(1);
    fetch(2);
    assert_eq!(pool.buffered(0, 0).unwrap(), SIZE);
    assert_eq!(pool.buffered(0, SIZE).unwrap(), 0);
    assert_eq!(allowance.used(), 0);
    downloader
        .write_all(&[0, 0, 0, 13, 6, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 64, 0])
        .unwrap();
    let mut frame = vec![0; 13 + BLOCK];
    downloader.read_exact(&mut frame).unwrap();
    assert_eq!(frame[..13], [0, 0, 64, 9, 7, 0, 0, 0, 0, 0, 0, 0, 0]);
    assert!(frame[13..].iter().all(|&b| b == 1));
    downloader.read_exact(&mut control).unwrap();
    assert_eq!(control, [0, 0, 0, 1, 0]);
    assert_eq!(allowance.used(), SIZE);
    fetch(3);
    assert_eq!(pool.buffered(0, 0).unwrap(), 0);
    assert_eq!(pool.buffered(0, 2 * SIZE).unwrap(), 2 * SIZE);
    assert_eq!(pool.stats().requests, 4);
}

#[test]
fn cached_replay_recovers_if_another_read_evicts_the_data() {
    let pool = swarm(&[1, 2], 1, 1);
    let mut peer = Peer::seed(&pool, 1);
    let first = pool.request(0, 0, SIZE, Priority::Play).unwrap();
    peer.expect(REQUEST, 0, 0);
    peer.piece(0, 0, 1);
    read_block(&first, 1);
    drop(first);

    let replay = pool.request(0, 0, SIZE, Priority::Play).unwrap();
    let other = pool.request(0, SIZE, SIZE, Priority::Play).unwrap();
    peer.expect(REQUEST, 1, 0);
    peer.piece(1, 0, 2);
    read_block(&other, 2);
    drop(other);
    assert_eq!(pool.buffered(0, 0).unwrap(), 0);
    assert_eq!(
        replay.advance(Duration::ZERO).unwrap_err().kind(),
        ErrorKind::TimedOut
    );
    peer.expect(REQUEST, 0, 0);
    peer.piece(0, 0, 1);
    read_block(&replay, 1);
    assert_eq!(pool.stats().requests, 3);
}

#[test]
fn blocked_reader_can_displace_a_paused_head_in_a_one_piece_cache() {
    let swarm = swarm(&[1, 2], 1, 1);
    let older = swarm.request(0, 0, SIZE, Priority::Play).unwrap();
    let newer = swarm.request(0, SIZE, SIZE, Priority::Play).unwrap();
    let mut peer = Peer::seed(&swarm, 1);
    peer.expect(REQUEST, 1, 0);
    peer.piece(1, 0, 2);
    assert_eq!(newer.read(&mut [0; 1], TIMEOUT).unwrap(), 1);
    std::thread::scope(|scope| {
        scope.spawn(|| read_block(&older, 1));
        peer.expect(REQUEST, 0, 0);
        peer.piece(0, 0, 1);
    });
    peer.expect(REQUEST, 1, 0);
    peer.piece(1, 0, 2);
    assert_eq!(newer.advance(TIMEOUT).unwrap(), BLOCK - 1);
    assert_eq!(swarm.stats().cache_bytes, SIZE);
}

#[test]
fn cold_seek_preempts_a_full_warm_queue() {
    let swarm = swarm(&[1, 2, 3, 4, 5], 1, 5);
    let mut peer = Peer::with_limit(&swarm, 1, Some(4));
    let warm = swarm.request(0, 0, 4 * SIZE, Priority::Warm).unwrap();
    for i in 0..4 {
        peer.expect(REQUEST, i, 0);
    }
    // No reply from this seed yet. Waiting for a free slot would hang here.
    let play = swarm.request(0, 4 * SIZE, SIZE, Priority::Play).unwrap();
    peer.expect(CANCEL, 3, 0);
    peer.expect(REQUEST, 4, 0);
    peer.piece(4, 0, 5);
    read_block(&play, 5);
    peer.expect(REQUEST, 3, 0);
    for i in 0..4 {
        peer.piece(i, 0, i as u8 + 1);
    }
    let mut n = 0;
    while n < 4 * BLOCK {
        n += warm.advance(TIMEOUT).unwrap();
    }
    assert_eq!(swarm.buffered(0, 0).unwrap(), 5 * SIZE);
}

#[test]
fn a_new_probe_crossing_a_piece_boundary_cannot_be_preempted_by_the_old_reader() {
    let swarm = swarm(&[1, 2, 3], 1, 3);
    let mut peer = Peer::with_limit(&swarm, 1, Some(2));
    let old = swarm.request(0, 0, SIZE, Priority::Play).unwrap();
    peer.expect(REQUEST, 0, 0);
    let new = swarm.request(0, 2 * SIZE - 1, 2, Priority::Play).unwrap();
    peer.expect(REQUEST, 1, 0);
    peer.expect(CANCEL, 0, 0);
    peer.expect(REQUEST, 2, 0);
    peer.piece(2, 0, 3);
    peer.expect(REQUEST, 0, 0);
    peer.piece(1, 0, 2);
    let mut bytes = [0; 2];
    assert_eq!(new.read(&mut bytes, TIMEOUT).unwrap(), 2);
    assert_eq!(bytes, [2, 3]);
    peer.piece(0, 0, 1);
    read_block(&old, 1);
    assert_eq!(swarm.stats().cancels, 1);
}

#[test]
fn small_last_piece_fits_below_nominal_piece_size() {
    let swarm = swarm(&[7], 64, 1);
    let mut peer = Peer::seed(&swarm, 1);
    let play = swarm.request(0, 0, SIZE, Priority::Play).unwrap();
    peer.expect(REQUEST, 0, 0);
    peer.piece(0, 0, 7);
    read_block(&play, 7);
    assert_eq!(
        swarm
            .request(0, SIZE, 0, Priority::Play)
            .unwrap()
            .advance(TIMEOUT)
            .unwrap(),
        0
    );
}

#[test]
fn block_index_requires_correct_torrent_pin_and_original_bytes() {
    let swarm = swarm(&[11, 22, 33], 2, 4);
    let meta = swarm.wait(TIMEOUT).unwrap();
    let mut original = vec![11; BLOCK];
    original.extend(vec![22; BLOCK]);
    original.extend(vec![33; BLOCK]);
    let (index, pin) = seikai_stream::build_index(&meta, &original[..]).unwrap();
    assert!(seikai_stream::build_index(&meta, &original[..2 * BLOCK]).is_err());
    original.push(0);
    assert!(seikai_stream::build_index(&meta, &original[..]).is_err());
    original[15] = 99;
    assert!(seikai_stream::build_index(&meta, &original[..3 * BLOCK]).is_err());
    let mut altered = index.clone();
    altered[25] ^= 1;
    assert!(swarm.set_index(&altered, pin).is_err());
    swarm.set_index(&index, pin).unwrap();
    assert!(swarm.set_index(&index, pin).is_err());
    let mut malicious = Peer::seed(&swarm, 1);
    let play = swarm.request(0, SIZE, SIZE, Priority::Play).unwrap();
    malicious.expect(REQUEST, 0, BLOCK);
    malicious.piece(0, BLOCK, 11);
    assert_eq!(malicious.0.read(&mut [0]).unwrap(), 0);
    assert_eq!(swarm.buffered(0, SIZE).unwrap(), 0);
    let mut good = Peer::seed(&swarm, 2);
    good.expect(REQUEST, 0, BLOCK);
    good.piece(0, BLOCK, 22);
    read_block(&play, 22);
    assert_eq!(swarm.buffered(0, 0).unwrap(), 0);
    assert_eq!(swarm.stats().bad_hashes, 1);
}

fn paged(pool: &Swarm, blocks: &[u8]) -> Vec<u8> {
    let mut original = Vec::new();
    for &b in blocks {
        original.extend([b; BLOCK]);
    }
    let mut pages = Vec::new();
    let meta = pool.wait(TIMEOUT).unwrap();
    let (root, pin) = seikai_stream::build_paged_index(&meta, &original[..], &mut pages).unwrap();
    assert_eq!(root.len(), 24 + 32 * meta.pieces.len());
    assert_eq!(pages.len(), 32 * blocks.len());
    assert!(pool.set_index(&root, [0; 32]).is_err());
    pool.set_index(&root, pin).unwrap();
    pages
}

fn wait_received(pool: &Swarm, bytes: u64) {
    let start = std::time::Instant::now();
    while pool.stats().received_bytes < bytes {
        assert!(start.elapsed() < TIMEOUT);
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn hybrid_fixture() -> (Swarm, [u8; 20], Vec<u8>) {
    let page = [Sha256::digest([0x11; BLOCK]), Sha256::digest([0x22; BLOCK])].concat();
    // Deliberately inconsistent v1 piece hash. This mode must authenticate
    // against the pinned v2 tree even after a peer declines the upgrade.
    let info = [
        b"d9:file treed1:xd0:d6:lengthi32768e11:pieces root32:".as_slice(),
        &Sha256::digest(&page),
        b"eee6:lengthi32768e12:meta versioni2e4:name1:x12:piece lengthi32768e6:pieces20:",
        &Sha1::digest([0x33; BLOCK * 2]),
        b"e",
    ]
    .concat();
    let torrent = [b"d4:info".as_slice(), &info, b"12:piece layersdee"].concat();
    let pin: [u8; 32] = Sha256::digest(&info).into();
    assert!(Swarm::open_hybrid(&torrent, [0; 32], 2 * BLOCK, Policy::AttachedOnly).is_err());
    let pool = Swarm::open_hybrid(&torrent, pin, 2 * BLOCK, Policy::AttachedOnly).unwrap();
    (pool, pin[..20].try_into().unwrap(), page)
}

fn hybrid_seek(pool: &Swarm, v2: [u8; 20], page: &[u8]) -> (Peer, Range, Vec<u8>) {
    let meta = pool.wait(Duration::ZERO).unwrap();
    let mut peer = Peer::negotiate(pool, 1, None, meta.hash, 1, Some(v2));
    let range = pool.request(0, SIZE, SIZE, Priority::Play).unwrap();
    // Hash requests are legal before UNCHOKE. The media requests must
    // still begin with the playhead, regardless of handshake timing.
    let mut pair = [0; 17 + 53];
    peer.0.read_exact(&mut pair).unwrap();
    if pair[4] == 21 {
        pair.rotate_right(17);
    }
    let (request, frame) = pair.split_at(17);
    Peer::check_request(request, REQUEST, 0, BLOCK, BLOCK);
    assert_eq!(frame[..5], [0, 0, 0, 49, 21]);
    assert_eq!(frame[5..37], Sha256::digest(page)[..]);
    assert_eq!(frame[37..45], [0; 8]);
    assert_eq!(frame[45..49], 2u32.to_be_bytes());
    assert_eq!(frame[49..], [0; 4]);
    peer.expect(REQUEST, 0, 0);
    peer.piece(0, BLOCK, 0x22);
    wait_received(pool, SIZE);
    assert_eq!(pool.buffered(0, SIZE).unwrap(), 0);
    (peer, range, frame.to_vec())
}

#[test]
fn magnet_pipelines_one_block_and_recovers_via_peer_or_late_torrent() {
    let first = [Sha256::digest([0x11; BLOCK]), Sha256::digest([0x22; BLOCK])].concat();
    let last = [Sha256::digest([0x33; BLOCK]), Sha256::digest([0x44; BLOCK])].concat();
    let layer = [Sha256::digest(&first), Sha256::digest(&last)].concat();
    let root = Sha256::digest(&layer);
    let info = [
        b"d9:file treed1:xd0:d6:lengthi65536e11:pieces root32:".as_slice(),
        &root,
        b"eee6:lengthi65536e12:meta versioni2e4:name1:x12:piece lengthi32768e6:pieces40:",
        &[0; 40],
        b"e",
    ]
    .concat();
    let torrent = [
        b"d4:info".as_slice(),
        &info,
        b"12:piece layersd32:",
        &root,
        b"64:",
        &layer,
        b"ee",
    ]
    .concat();
    let v1 = Sha1::digest(&info).into();
    let pin: [u8; 32] = Sha256::digest(&info).into();
    let upgrade = Some(pin[..20].try_into().unwrap());
    enum Scenario {
        OutOfOrder,
        LateUnchoke,
        SlowLayer,
        Retry,
        Provider,
    }
    for scenario in [
        Scenario::OutOfOrder,
        Scenario::LateUnchoke,
        Scenario::SlowLayer,
        Scenario::Retry,
        Scenario::Provider,
    ] {
        let pool = Swarm::open_hybrid_hash(v1, pin, 2 * BLOCK, Policy::AttachedOnly).unwrap();
        pool.provide_metadata(&info).unwrap();
        let mut peer = Peer::choked(&pool, 1, None, v1, 2, upgrade);
        if !matches!(scenario, Scenario::LateUnchoke) {
            peer.unchoke();
        }
        let seek = pool.request(0, SIZE, SIZE, Priority::Play).unwrap();
        let response = |peer: &mut Peer, base: u32, hashes: &[u8]| {
            let mut header = [0; 53];
            peer.0.read_exact(&mut header).unwrap();
            assert_eq!(header[..5], [0, 0, 0, 49, 21]);
            assert_eq!(header[5..37], root[..]);
            assert_eq!(header[37..41], base.to_be_bytes());
            assert_eq!(header[41..45], [0; 4]);
            assert_eq!(header[45..49], 2u32.to_be_bytes());
            assert_eq!(header[49..], [0; 4]);
            header[3] += hashes.len() as u8;
            header[4] = 22;
            [header.as_slice(), hashes].concat()
        };
        let mut roots = response(&mut peer, 1, &layer);
        if matches!(scenario, Scenario::LateUnchoke) {
            // The unchoke can arrive after the request for missing roots.
            // Wait for the playhead request before returning any proof.
            peer.unchoke();
        }
        peer.expect(REQUEST, 0, BLOCK);
        let page = response(&mut peer, 0, &first);
        peer.0.write_all(&page).unwrap();
        if matches!(
            scenario,
            Scenario::OutOfOrder | Scenario::LateUnchoke | Scenario::SlowLayer
        ) {
            peer.piece(0, BLOCK, 0x22);
            wait_received(&pool, SIZE);
            assert_eq!(pool.buffered(0, SIZE).unwrap(), 0);
            assert_eq!(pool.stats().verified_bytes, 0);
            if matches!(scenario, Scenario::SlowLayer) {
                // Neither the bytes nor the leaves need to be downloaded
                // again when an alternate peer supplies only the roots.
                let mut alternate = Peer::negotiate(&pool, 2, None, v1, 2, upgrade);
                alternate
                    .0
                    .set_read_timeout(Some(Duration::from_secs(2)))
                    .unwrap();
                let proof = response(&mut alternate, 1, &layer);
                alternate.0.write_all(&proof).unwrap();
            } else {
                peer.0.write_all(&roots).unwrap();
            }
            read_block(&seek, 0x22);
            assert_eq!(pool.stats().verified_bytes, SIZE);
            assert_eq!(pool.stats().requests, 1);
            assert_eq!(pool.stats().bad_hashes, 0);
            continue;
        }
        roots[53] ^= 1;
        peer.0.write_all(&roots).unwrap();
        assert_eq!(peer.0.read(&mut [0]).unwrap(), 0);
        // The worker drops the bad socket before publishing its counters.
        let start = std::time::Instant::now();
        while pool.stats().bad_hashes == 0 {
            assert!(start.elapsed() < TIMEOUT);
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(pool.stats().bad_hashes, 1);
        assert_eq!(pool.buffered(0, SIZE).unwrap(), 0);

        if matches!(scenario, Scenario::Provider) {
            let mut good = Peer::seed(&pool, 2);
            let mut malformed = torrent.clone();
            let last_hash = malformed.len() - 3;
            malformed[last_hash] ^= 1;
            assert!(pool.provide_metadata(&malformed).is_err());
            assert_eq!(
                seek.advance(Duration::from_millis(20)).unwrap_err().kind(),
                ErrorKind::TimedOut
            );
            let start = std::time::Instant::now();
            let event = loop {
                if let Some(event) = pool.next_event(2) {
                    break event;
                }
                assert!(start.elapsed() < TIMEOUT);
                std::thread::sleep(Duration::from_millis(1));
            };
            assert_eq!(event.kind, EventKind::NeedPieceLayers);
            assert_eq!(event.elapsed_us, 0);
            assert!(pool.next_event(event.sequence).is_none());
            pool.provide_metadata(&torrent).unwrap();
            good.expect(REQUEST, 0, BLOCK);
            good.expect(REQUEST, 0, 0);
            good.piece(0, BLOCK, 0x22);
            good.piece(0, 0, 0x11);
            read_block(&seek, 0x22);
            assert_eq!(pool.stats().verified_bytes, 2 * SIZE);
            assert_eq!(
                pool.next_event(event.sequence).unwrap().kind,
                EventKind::FirstByte
            );
        } else {
            let mut good = Peer::negotiate(&pool, 2, None, v1, 2, upgrade);
            let roots = response(&mut good, 1, &layer);
            good.0.write_all(&roots).unwrap();
            good.expect(REQUEST, 0, BLOCK);
            let page = response(&mut good, 0, &first);
            good.0.write_all(&page).unwrap();
            good.piece(0, BLOCK, 0x22);
            read_block(&seek, 0x22);
            assert_eq!(pool.stats().verified_bytes, SIZE);
        }
    }
}

#[test]
fn slow_leaf_proof_can_be_retried_independently_of_media() {
    let (pool, v2, page) = hybrid_fixture();
    let (_slow, seek, mut frame) = hybrid_seek(&pool, v2, &page);
    let hash = pool.wait(Duration::ZERO).unwrap().hash;
    let mut alternate = Peer::negotiate(&pool, 2, None, hash, 1, Some(v2));
    alternate
        .0
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    // A hedge for the other block can precede the proof request. Never
    // return that block here, so only the validated leaf can unblock us.
    let mut actual = [0; 53];
    alternate.0.read_exact(&mut actual[..5]).unwrap();
    if actual[4] == REQUEST {
        let mut request = [0; 12];
        alternate.0.read_exact(&mut request).unwrap();
        assert_eq!(request[..8], [0; 8]);
        alternate.0.read_exact(&mut actual[..5]).unwrap();
    }
    alternate.0.read_exact(&mut actual[5..]).unwrap();
    assert_eq!(actual[..], frame);
    frame[3] += page.len() as u8;
    frame[4] = 22;
    frame.extend(page);
    alternate.0.write_all(&frame).unwrap();
    read_block(&seek, 0x22);
    assert_eq!(pool.stats().verified_bytes, SIZE);
}

#[test]
fn negotiated_hybrid_seek_unlocks_one_block_and_cancels_the_rest() {
    let (pool, v2, page) = hybrid_fixture();
    let (mut peer, seek, mut frame) = hybrid_seek(&pool, v2, &page);
    frame[3] += page.len() as u8;
    frame[4] = 22;
    frame.extend(&page);
    peer.0.write_all(&frame).unwrap();
    peer.expect(CANCEL, 0, 0);
    read_block(&seek, 0x22);
    assert_eq!(pool.stats().verified_bytes, SIZE);
    assert_eq!(pool.stats().requests, 2);
    assert_eq!(pool.next_event(0).unwrap().kind, EventKind::Metadata);
    let proof = pool.next_event(1).unwrap();
    assert_eq!(proof.kind, EventKind::HybridProof);
    assert_eq!(
        pool.next_event(proof.sequence).unwrap().kind,
        EventKind::FirstByte
    );
}

#[test]
fn explicit_v2_peer_must_echo_the_truncated_v2_identity() {
    let (pool, v2, _) = hybrid_fixture();
    let v1 = pool.wait(Duration::ZERO).unwrap().hash;
    let classic = swarm(&[1], 1, 1);
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (mut remote, _) = listener.accept().unwrap();
    remote.set_read_timeout(Some(TIMEOUT)).unwrap();
    assert_eq!(
        classic
            .attach_v2(client.try_clone().unwrap())
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );
    pool.attach_v2(client).unwrap();
    let mut frame = [0; 73];
    remote.read_exact(&mut frame).unwrap();
    assert_eq!(frame[28..48], v2);
    assert_eq!(frame[27] & 0x10, 0);
    frame[28..48].copy_from_slice(&v1);
    frame[48..68].fill(1);
    remote.write_all(&frame[..68]).unwrap();
    assert_eq!(remote.read(&mut [0]).unwrap(), 0);
}

#[test]
fn v2_reject_releases_the_slot_and_retries_without_waiting_for_a_timeout() {
    let (pool, v2, page) = hybrid_fixture();
    let (mut peer, seek, mut frame) = hybrid_seek(&pool, v2, &page);
    frame[4] = 23;
    // A lone seed sends no more data until the rejected block is retried.
    frame.extend([0, 0, 0, 13, 16, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 64, 0]);
    peer.0.write_all(&frame).unwrap();
    peer.expect(REQUEST, 0, 0);
    peer.piece(0, 0, 0x11);
    read_block(&seek, 0x22);
    assert_eq!(pool.stats().requests, 3);
    assert_eq!(pool.stats().peer_drops, 0);
}

#[test]
fn hybrid_never_fetches_or_reserves_padding_even_without_an_upgrade() {
    let info = [
        b"d9:file treed1:xd0:d6:lengthi3e11:pieces root32:".as_slice(),
        &Sha256::digest(b"abc"),
        b"eee5:filesld6:lengthi3e4:pathl1:xeed4:attr1:p6:lengthi65533e4:pathl4:.pad5:65533eee",
        b"12:meta versioni2e4:name1:r12:piece lengthi65536e6:pieces20:",
        &[0; 20],
        b"e",
    ]
    .concat();
    let torrent = [b"d4:info".as_slice(), &info, b"12:piece layersdee"].concat();
    let pin = Sha256::digest(&info).into();
    let pool = Swarm::open_hybrid(&torrent, pin, BLOCK, Policy::AttachedOnly).unwrap();
    let mut peer = Peer::seed(&pool, 1);
    assert!(pool.request(1, 0, 1, Priority::Play).is_err());
    let range = pool.request(0, 1, 2, Priority::Play).unwrap();
    peer.expect_size(REQUEST, 0, 0, 3);
    peer.0
        .write_all(&[0, 0, 0, 12, 7, 0, 0, 0, 0, 0, 0, 0, 0, b'a', b'b', b'c'])
        .unwrap();
    let mut out = [0; 2];
    assert_eq!(range.read(&mut out, TIMEOUT).unwrap(), 2);
    assert_eq!(&out, b"bc");
    assert_eq!(pool.buffered(0, 0).unwrap(), 3);
    assert_eq!(pool.cached(0).unwrap(), 3);
    assert_eq!(pool.stats().cache_bytes, 3);
    assert_eq!(pool.stats().requests, 1);
}

#[test]
fn rejected_or_corrupt_hashes_still_require_a_complete_verified_piece() {
    for corrupt in [false, true] {
        let (pool, v2, mut page) = hybrid_fixture();
        let (mut peer, seek, mut frame) = hybrid_seek(&pool, v2, &page);
        if corrupt {
            page[0] ^= 1;
            frame[3] += page.len() as u8;
            frame[4] = 22;
            frame.extend(page);
        } else {
            frame[4] = 23;
        }
        peer.0.write_all(&frame).unwrap();
        assert_eq!(
            seek.advance(Duration::from_millis(20)).unwrap_err().kind(),
            ErrorKind::TimedOut
        );
        peer.piece(0, 0, 0x11);
        read_block(&seek, 0x22);
        assert_eq!(pool.stats().verified_bytes, 2 * SIZE);
        assert_eq!(pool.stats().bad_hashes, u64::from(corrupt));
    }
}

#[test]
fn v1_peer_cannot_downgrade_a_hybrid_stream_to_sha1() {
    let (pool, _, _) = hybrid_fixture();
    let mut peer = Peer::seed(&pool, 1);
    let seek = pool.request(0, SIZE, SIZE, Priority::Play).unwrap();
    peer.expect(REQUEST, 0, BLOCK);
    peer.expect(REQUEST, 0, 0);
    peer.piece(0, BLOCK, 0x33);
    peer.piece(0, 0, 0x33);
    assert_eq!(peer.0.read(&mut [0]).unwrap(), 0);
    // Rejecting a corrupt piece closes the source just before stats
    // publication. Wait for both wire blocks to appear in that snapshot.
    wait_received(&pool, 2 * SIZE);
    assert_eq!(pool.stats().verified_bytes, 0);
    assert_eq!(pool.stats().bad_hashes, 1);
    let mut good = Peer::seed(&pool, 2);
    good.expect(REQUEST, 0, BLOCK);
    good.expect(REQUEST, 0, 0);
    good.piece(0, 0, 0x11);
    good.piece(0, BLOCK, 0x22);
    read_block(&seek, 0x22);
    assert_eq!(pool.stats().verified_bytes, 2 * SIZE);
}

#[test]
fn warm_tail_requests_its_own_block_while_waiting_for_a_page() {
    let blocks = [1, 2, 3, 4];
    let pool = swarm(&blocks, 4, 4);
    let page = paged(&pool, &blocks);
    let mut peer = Peer::with_limit(&pool, 1, Some(1));
    let tail = pool.request(0, 2 * SIZE, 1, Priority::Warm).unwrap();
    peer.expect(REQUEST, 0, 2 * BLOCK);
    pool.set_page(0, &page).unwrap();
    peer.piece(0, 2 * BLOCK, 3);
    assert_eq!(tail.advance(TIMEOUT).unwrap(), 1);
    assert_eq!(pool.stats().requests, 1);
}

#[test]
fn live_page_upgrades_preserve_verified_data_and_cancel_only_excess_requests() {
    let blocks = [1, 2, 3, 4, 5];
    let pool = swarm(&blocks, 2, 5);
    let pages = paged(&pool, &blocks);
    let mut peer = Peer::seed(&pool, 5);
    // An unrelated piece's page and a truncated page both fail closed.
    assert!(pool.set_page(0, &pages[64..128]).is_err());
    assert!(pool.set_page(1, &pages[64..127]).is_err());
    assert!(pool.set_page(3, &pages[128..]).is_err());
    let seek = pool.request(0, 3 * SIZE, SIZE, Priority::Play).unwrap();
    peer.expect(REQUEST, 1, BLOCK);
    peer.expect(REQUEST, 1, 0);
    peer.piece(1, BLOCK, 4);
    wait_received(&pool, SIZE);
    assert_eq!(pool.buffered(0, 3 * SIZE).unwrap(), 0);
    pool.set_page(1, &pages[64..128]).unwrap();
    pool.set_page(1, &pages[64..128]).unwrap();
    peer.expect(CANCEL, 1, 0);
    read_block(&seek, 4);
    assert_eq!(pool.stats().verified_bytes, SIZE);
    assert_eq!(pool.stats().requests, 2);
    // Adjacent unindexed piece still needs both blocks before delivery.
    let before = pool.request(0, 0, SIZE, Priority::Play).unwrap();
    peer.expect(REQUEST, 0, 0);
    peer.expect(REQUEST, 0, BLOCK);
    peer.piece(0, 0, 1);
    wait_received(&pool, 2 * SIZE);
    assert_eq!(pool.buffered(0, 0).unwrap(), 0);
    peer.piece(0, BLOCK, 2);
    read_block(&before, 1);
    pool.set_page(0, &pages[..64]).unwrap();
    assert_eq!(pool.buffered(0, 0).unwrap(), 2 * SIZE);
    assert_eq!(pool.stats().cache_bytes, 3 * SIZE);
    pool.set_page(2, &pages[128..]).unwrap();
    let cross = pool.request(0, SIZE, 4 * SIZE, Priority::Play).unwrap();
    peer.expect(REQUEST, 1, 0);
    peer.expect(REQUEST, 2, 0);
    peer.piece(1, 0, 3);
    peer.piece(2, 0, 5);
    let mut data = vec![0; 4 * BLOCK];
    let mut read = 0;
    while read < data.len() {
        read += cross.read(&mut data[read..], TIMEOUT).unwrap();
    }
    for (i, block) in data.chunks(BLOCK).enumerate() {
        assert!(block.iter().all(|&b| b == 2 + i as u8));
    }
    assert_eq!(pool.stats().verified_bytes, 5 * SIZE);
    assert_eq!(pool.buffered(0, 0).unwrap(), 5 * SIZE);
}

#[test]
fn corrupt_partial_cannot_escape_via_a_late_page() {
    let pool = swarm(&[1, 2], 2, 2);
    let pages = paged(&pool, &[1, 2]);
    let mut peer = Peer::seed(&pool, 4);
    let read = pool.request(0, 0, SIZE, Priority::Play).unwrap();
    peer.expect(REQUEST, 0, 0);
    peer.expect(REQUEST, 0, BLOCK);
    peer.piece(0, 0, 99);
    wait_received(&pool, SIZE);
    pool.set_page(0, &pages).unwrap();
    assert_eq!(pool.stats().bad_hashes, 1);
    assert_eq!(pool.buffered(0, 0).unwrap(), 0);
    peer.expect(CANCEL, 0, BLOCK);
    peer.expect(REQUEST, 0, 0);
    peer.piece(0, 0, 1);
    read_block(&read, 1);
}

#[test]
fn paged_range_must_fit_its_largest_verification_unit() {
    let pool = swarm(&[1, 2, 3, 4], 2, 1);
    let pages = paged(&pool, &[1, 2, 3, 4]);
    pool.set_page(0, &pages[..64]).unwrap();
    assert!(pool.request(0, 0, 2 * SIZE, Priority::Play).is_ok());
    assert!(pool.request(0, SIZE, 2 * SIZE, Priority::Play).is_err());
    pool.set_page(1, &pages[64..]).unwrap();
    assert!(pool.request(0, SIZE, 2 * SIZE, Priority::Play).is_ok());
}

#[cfg(feature = "tokio")]
#[test]
fn async_reads_wait_only_for_their_own_piece_and_wake_on_disconnect_or_stop() {
    use std::{
        pin::Pin,
        sync::{mpsc, Arc},
        task::{Context, Poll, Wake, Waker},
    };
    use tokio::io::{AsyncRead, ReadBuf};

    struct Notify(mpsc::Sender<()>);
    impl Wake for Notify {
        fn wake(self: Arc<Self>) {
            let _ = self.0.send(());
        }
    }
    let (tx, rx) = mpsc::channel();
    let waker = Waker::from(Arc::new(Notify(tx)));
    let mut cx = Context::from_waker(&waker);
    let pool = swarm(&[2, 4, 6], 1, 3);
    let mut peer = Peer::seed(&pool, 1);
    let mut r = pool.request(0, SIZE + 1, 120, Priority::Play).unwrap();
    let mut buf = [0; 256];
    let mut dst = ReadBuf::new(&mut buf);
    assert!(Pin::new(&mut r).poll_read(&mut cx, &mut dst).is_pending());
    peer.expect(REQUEST, 1, 0);
    let other = pool.request(0, 0, 1, Priority::Play).unwrap();
    peer.expect(REQUEST, 0, 0);
    peer.piece(0, 0, 2);
    assert_eq!(other.advance(TIMEOUT).unwrap(), 1);
    assert!(rx.try_recv().is_err());
    peer.piece(1, 0, 4);
    rx.recv_timeout(TIMEOUT).unwrap();
    assert!(matches!(
        Pin::new(&mut r).poll_read(&mut cx, &mut dst),
        Poll::Ready(Ok(()))
    ));
    assert_eq!(dst.filled(), &[4; 120]);
    dst.clear();
    assert!(matches!(
        Pin::new(&mut r).poll_read(&mut cx, &mut dst),
        Poll::Ready(Ok(()))
    ));
    assert!(dst.filled().is_empty());
    drop(r);
    let mut stalled = pool.request(0, 2 * SIZE, SIZE, Priority::Play).unwrap();
    assert!(Pin::new(&mut stalled)
        .poll_read(&mut cx, &mut dst)
        .is_pending());
    pool.online(false).unwrap();
    rx.recv_timeout(TIMEOUT).unwrap();
    assert!(
        matches!(Pin::new(&mut stalled).poll_read(&mut cx, &mut dst),
        Poll::Ready(Err(e)) if e.kind() == ErrorKind::NotConnected)
    );
    pool.online(true).unwrap();
    assert!(Pin::new(&mut stalled)
        .poll_read(&mut cx, &mut dst)
        .is_pending());
    pool.stop();
    rx.recv_timeout(TIMEOUT).unwrap();
    assert!(
        matches!(Pin::new(&mut stalled).poll_read(&mut cx, &mut dst),
        Poll::Ready(Err(e)) if e.kind() == ErrorKind::BrokenPipe)
    );
}

#[test]
fn reopening_a_partial_piece_reuses_blocks_without_exposing_them() {
    let pool = swarm(&[1, 2, 3, 4], 2, 4);
    let mut peer = Peer::seed(&pool, 2);
    let first = pool.request(0, 0, SIZE, Priority::Play).unwrap();
    peer.expect(REQUEST, 0, 0);
    peer.expect(REQUEST, 0, BLOCK);
    peer.piece(0, 0, 1);
    wait_received(&pool, SIZE);
    first.cancel();
    peer.expect(CANCEL, 0, BLOCK);
    assert_eq!(pool.buffered(0, 0).unwrap(), 0);
    let tail = pool.request(0, 2 * SIZE, SIZE, Priority::Play).unwrap();
    peer.expect(REQUEST, 1, 0);
    peer.expect(REQUEST, 1, BLOCK);
    peer.piece(1, 0, 3);
    peer.piece(1, BLOCK, 4);
    read_block(&tail, 3);
    let head = pool.request(0, 0, SIZE, Priority::Play).unwrap();
    peer.expect(REQUEST, 0, BLOCK);
    assert_eq!(pool.buffered(0, 0).unwrap(), 0);
    peer.piece(0, BLOCK, 2);
    read_block(&head, 1);
    assert_eq!(pool.stats().accepted_bytes, 4 * SIZE);
    assert_eq!(pool.stats().verified_bytes, 4 * SIZE);
}

#[test]
fn seek_preemption_invalidates_the_stale_pair_before_hedge_rotation() {
    // Z, Y, X each fill one cache slot. C has Z and Y, but its only
    // request slot stays occupied by Z until the seek displaces it.
    let pool = swarm(&[1, 2, 3], 1, 2);
    let hash = pool.wait(Duration::ZERO).unwrap().hash;
    let mut c = Peer::connect(&pool, 3, Some(1), hash, 2);
    let z = pool.request(0, 0, SIZE, Priority::Play).unwrap();
    c.expect(REQUEST, 0, 0);

    // A supplies Y and X only. Observe its unchoke after both HAVEs
    // before opening Y so the new probe cannot preempt C's Z.
    let mut a = Peer::choked(&pool, 1, Some(1), hash, 0, None);
    for index in [1, 2] {
        a.0.write_all(&[0, 0, 0, 5, 4, 0, 0, 0, index]).unwrap();
    }
    a.unchoke();
    let start = std::time::Instant::now();
    while pool.stats().ready_peers != 2 {
        assert!(start.elapsed() < TIMEOUT);
        std::thread::sleep(Duration::from_millis(1));
    }
    let y = pool.request(0, SIZE, SIZE, Priority::Play).unwrap();
    a.expect(REQUEST, 1, 0);

    // Age Y before B joins so its single slot hedges the active probe
    // instead of Z. Then age both copies past the rotation threshold.
    let age = Duration::from_millis(600);
    assert_eq!(y.advance(age).unwrap_err().kind(), ErrorKind::TimedOut);
    let mut b = Peer::connect(&pool, 2, Some(1), hash, 2);
    b.expect(REQUEST, 1, 0);
    assert_eq!(y.advance(age).unwrap_err().kind(), ErrorKind::TimedOut);
    check_copies(&pool, 3, 0, 3);

    // The same pass frees C and preempts A's older copy of Y for X.
    // Rotating the old pair onto C would cancel A's Y a second time.
    let x = pool.request(0, 2 * SIZE, SIZE, Priority::Play).unwrap();
    c.expect(CANCEL, 0, 0);
    a.expect(CANCEL, 1, 0);
    a.expect(REQUEST, 2, 0);
    c.expect(REQUEST, 1, 0);
    check_copies(&pool, 5, 2, 3);
    z.cancel();
    c.piece(1, 0, 2);
    b.expect(CANCEL, 1, 0);
    read_block(&y, 2);
    a.piece(2, 0, 3);
    read_block(&x, 3);
    check_copies(&pool, 5, 3, 0);
}
