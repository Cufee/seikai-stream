//! Only attached loopback sockets. Wire requests synchronize with the worker.
use seikai_stream::{Policy, Priority, Swarm, BLOCK};
use sha1::{Digest, Sha1};
use std::{
    io::{ErrorKind, Read, Write},
    net::{Ipv4Addr, TcpListener, TcpStream},
    thread,
    time::{Duration, Instant},
};

const TIMEOUT: Duration = Duration::from_secs(5);
const SIZE: u64 = BLOCK as u64;

fn swarm() -> Swarm {
    let mut info = format!(
        "d6:lengthi{}e4:name1:x12:piece lengthi{BLOCK}e6:pieces40:",
        2 * BLOCK
    )
    .into_bytes();
    for byte in [1u8, 2] {
        info.extend(Sha1::digest([byte; BLOCK]));
    }
    info.push(b'e');
    Swarm::open(
        &info,
        Some(Sha1::digest(&info).into()),
        2 * BLOCK,
        Policy::AttachedOnly,
    )
    .unwrap()
}

#[track_caller]
fn until(mut ready: impl FnMut() -> bool) {
    let start = Instant::now();
    while !ready() {
        assert!(start.elapsed() < TIMEOUT, "worker made no progress");
        thread::sleep(Duration::from_millis(10));
    }
}

fn attach(swarm: &Swarm) -> std::io::Result<TcpStream> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let client = TcpStream::connect(listener.local_addr()?)?;
    let (stream, _) = listener.accept()?;
    stream.set_read_timeout(Some(TIMEOUT))?;
    stream.set_write_timeout(Some(TIMEOUT))?;
    stream.set_nodelay(true)?;
    swarm.attach(client)?;
    Ok(stream)
}

fn peer(swarm: &Swarm, id: u8, bits: u8) -> TcpStream {
    let mut stream = attach(swarm).unwrap();
    let mut handshake = [0; 68];
    stream.read_exact(&mut handshake).unwrap();
    handshake[20..28].fill(0);
    handshake[48..].fill(id);
    stream.write_all(&handshake).unwrap();
    stream
        .write_all(&[0, 0, 0, 2, 5, bits, 0, 0, 0, 1, 1])
        .unwrap();
    let mut interested = [0; 5];
    stream.read_exact(&mut interested).unwrap();
    assert_eq!(interested, [0, 0, 0, 1, 2]);
    stream
}

fn expect_request(stream: &mut TcpStream, index: u32) {
    let mut frame = [0; 17];
    stream.read_exact(&mut frame).unwrap();
    assert_eq!(frame[..5], [0, 0, 0, 13, 6]);
    assert_eq!(frame[5..9], index.to_be_bytes());
    assert_eq!(frame[9..13], [0; 4]);
    assert_eq!(frame[13..], (BLOCK as u32).to_be_bytes());
}

fn piece(index: u32) -> Vec<u8> {
    let mut frame = vec![index as u8 + 1; 13 + BLOCK];
    frame[..4].copy_from_slice(&(BLOCK as u32 + 9).to_be_bytes());
    frame[4] = 7;
    frame[5..9].copy_from_slice(&index.to_be_bytes());
    frame[9..13].fill(0);
    frame
}

#[test]
fn cap_accounts_for_queued_sockets_and_rejects_invalid_limits() {
    let pool = swarm();
    for limit in [0, 97] {
        assert_eq!(
            pool.set_peer_limit(limit).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
    }
    pool.set_peer_limit(2).unwrap();
    let _a = attach(&pool).unwrap();
    let _b = attach(&pool).unwrap();
    assert_eq!(
        pool.set_peer_limit(1).unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    assert_eq!(attach(&pool).unwrap_err().kind(), ErrorKind::WouldBlock);
    pool.set_peer_limit(3).unwrap();
    let _c = attach(&pool).unwrap();
    pool.online(false).unwrap();
    pool.online(true).unwrap();
    let _fresh = attach(&pool).unwrap();
}

#[test]
fn a_stale_hedge_is_replaced_even_while_junk_keeps_arriving() {
    let pool = swarm();
    pool.set_peer_limit(5).unwrap();
    // Three unchoked peers lack the head. The other two answer neither
    // the original request nor its hedge, blocking a third copy.
    let mut peers: Vec<_> = (1..=5)
        .map(|id| peer(&pool, id, if id <= 3 { 0x40 } else { 0xc0 }))
        .collect();
    until(|| pool.stats().ready_peers == 5);
    let range = pool.request(0, 0, SIZE, Priority::Play).unwrap();
    expect_request(&mut peers[3], 0);
    expect_request(&mut peers[4], 0);
    let junk = piece(1);
    let start = Instant::now();
    while pool.stats().peers == 5 {
        assert!(start.elapsed() < TIMEOUT, "junk prevented replacement");
        for p in &mut peers {
            // A close can race the last write before stats publication.
            let _ = p.write_all(&[0; 4]);
            let _ = p.write_all(&junk);
        }
        thread::sleep(Duration::from_millis(40));
    }
    let stats = pool.stats();
    assert_eq!((stats.peers, stats.peer_drops), (4, 1));
    assert!(stats.discarded_bytes > 0);
    assert_eq!(stats.accepted_bytes, 0);
    let mut late = peer(&pool, 6, 0xc0);
    expect_request(&mut late, 0);
    late.write_all(&piece(0)).unwrap();
    assert_eq!(range.advance(TIMEOUT).unwrap(), BLOCK);
    assert_eq!(pool.stats().verified_bytes, SIZE);
}

#[test]
fn fresh_seed_gets_the_hedge_even_if_all_old_peers_claim_the_piece() {
    let pool = swarm();
    pool.set_peer_limit(5).unwrap();
    let _silent: Vec<_> = (1..=5).map(|id| peer(&pool, id, 0xc0)).collect();
    until(|| pool.stats().ready_peers == 5);
    let range = pool.request(0, 0, SIZE, Priority::Play).unwrap();
    until(|| pool.stats().hedges == 1);
    until(|| pool.stats().peers == 4);
    let mut late = peer(&pool, 6, 0xc0);
    late.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
    expect_request(&mut late, 0);
    late.write_all(&piece(0)).unwrap();
    assert_eq!(range.advance(TIMEOUT).unwrap(), BLOCK);
}

#[test]
fn missing_metadata_reclaims_a_slot_without_a_range() {
    let pool = Swarm::open(&[], Some([1; 20]), BLOCK, Policy::AttachedOnly).unwrap();
    pool.set_peer_limit(1).unwrap();
    let mut silent = peer(&pool, 1, 0);
    assert_eq!(silent.read(&mut [0; 1]).unwrap(), 0);
    until(|| pool.stats().peer_drops == 1);
    let _replacement = peer(&pool, 2, 0);
}

#[test]
fn idle_demand_spares_peers_and_a_warm_miss_spares_recent_contributors() {
    let pool = swarm();
    pool.set_peer_limit(2).unwrap();
    let mut useful = peer(&pool, 1, 0x80);
    let mut silent = peer(&pool, 2, 0);
    until(|| pool.stats().ready_peers == 2);
    let _idle = pool.request(0, SIZE, SIZE, Priority::Idle).unwrap();
    let first = pool.request(0, 0, SIZE, Priority::Play).unwrap();
    expect_request(&mut useful, 0);
    useful.write_all(&piece(0)).unwrap();
    until(|| pool.stats().verified_bytes == SIZE);
    // The play head is cached although the range hasn't been consumed.
    // Keep both demands alive past the reclamation window.
    thread::sleep(Duration::from_millis(1200));
    assert_eq!(pool.stats().peer_drops, 0);
    assert_eq!(first.advance(TIMEOUT).unwrap(), BLOCK);

    let warm = pool.request(0, SIZE, SIZE, Priority::Warm).unwrap();
    assert_eq!(silent.read(&mut [0; 1]).unwrap(), 0);
    useful.write_all(&[0, 0, 0, 5, 4, 0, 0, 0, 1]).unwrap(); // HAVE piece 1
    expect_request(&mut useful, 1);
    useful.write_all(&piece(1)).unwrap();
    assert_eq!(warm.advance(TIMEOUT).unwrap(), BLOCK);
}
