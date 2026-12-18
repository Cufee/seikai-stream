//! BEP 9 over attached loopback sockets. Keep the first two sockets open
//! throughout so a late source cannot benefit from a test-side disconnect.
use seikai_stream::{Policy, Swarm, BLOCK};
use sha1::{Digest, Sha1};
use std::{
    io::{Read, Write},
    net::{Ipv4Addr, TcpListener, TcpStream},
    thread,
    time::{Duration, Instant},
};

const DEADLINE: Duration = Duration::from_millis(1500);

fn fixture() -> Vec<u8> {
    // An opaque extra field gives us two full metadata blocks and a short tail.
    let mut info = b"d5:extra40960:".to_vec();
    info.extend([b'x'; 40 * 1024]);
    info.extend_from_slice(b"6:lengthi1e4:name1:x12:piece lengthi16384e6:pieces20:");
    info.extend(Sha1::digest(b"x"));
    info.push(b'e');
    info
}

struct Peer(TcpStream);

impl Peer {
    fn offer(swarm: &Swarm, id: u8, size: usize) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (mut socket, _) = listener.accept().unwrap();
        socket.set_read_timeout(Some(DEADLINE)).unwrap();
        socket.set_write_timeout(Some(DEADLINE)).unwrap();
        socket.set_nodelay(true).unwrap();
        swarm.attach(client).unwrap();

        let mut handshake = [0; 68];
        socket.read_exact(&mut handshake).unwrap();
        assert_ne!(handshake[25] & 0x10, 0);
        handshake[48..].fill(id);
        socket.write_all(&handshake).unwrap();

        let mut peer = Self(socket);
        // This peer advertises ID 7, while the client advertises ID 1.
        peer.send(
            0,
            &format!("d1:md11:ut_metadatai7ee13:metadata_sizei{size}ee"),
            &[],
        );
        assert_eq!(peer.frame(), [2]); // Interested
        assert_eq!(peer.frame(), b"\x14\x00d1:md11:ut_metadatai1eee");
        peer
    }

    fn send(&mut self, id: u8, header: &str, data: &[u8]) {
        let len = (2 + header.len() + data.len()) as u32;
        self.0.write_all(&len.to_be_bytes()).unwrap();
        self.0.write_all(&[20, id]).unwrap();
        self.0.write_all(header.as_bytes()).unwrap();
        self.0.write_all(data).unwrap();
    }

    fn frame(&mut self) -> Vec<u8> {
        let mut len = [0; 4];
        self.0.read_exact(&mut len).unwrap();
        let len = u32::from_be_bytes(len) as usize;
        assert!(len <= 1024);
        let mut frame = vec![0; len];
        self.0.read_exact(&mut frame).unwrap();
        frame
    }

    fn expect_requests(&mut self, size: usize) {
        for index in 0..size.div_ceil(BLOCK) {
            self.expect_request(index);
        }
    }

    fn expect_request(&mut self, index: usize) {
        assert_eq!(
            self.frame(),
            format!("\x14\x07d8:msg_typei0e5:piecei{index}ee").as_bytes()
        );
    }

    // A reject proves that the worker processed all preceding blocks.
    fn sync(&mut self) {
        self.send(1, "d8:msg_typei0e5:piecei0ee", &[]);
        assert_eq!(self.frame(), b"\x14\x07d8:msg_typei2e5:piecei0ee");
    }

    fn reply(&mut self, info: &[u8], index: usize) {
        let size = info.len();
        let header = format!("d8:msg_typei1e5:piecei{index}e10:total_sizei{size}ee");
        self.send(
            1,
            &header,
            &info[index * BLOCK..((index + 1) * BLOCK).min(size)],
        );
    }
}

fn late_source(partial: bool, delay: Duration) {
    let info = fixture();
    let hash = Sha1::digest(&info).into();
    let swarm = Swarm::open(&[], Some(hash), BLOCK, Policy::AttachedOnly).unwrap();
    let mut first = Peer::offer(&swarm, 1, info.len());
    first.expect_requests(info.len());
    let mut second = Peer::offer(&swarm, 2, info.len());
    second.expect_requests(info.len());
    if partial {
        first.reply(&info, 0);
        second.reply(&info, 0);
    }

    // The two fetches are now in flight. The only remaining source must
    // get a turn well before the ordinary four-second inactivity timeout.
    let start = Instant::now();
    thread::sleep(delay);
    let mut healthy = Peer::offer(&swarm, 3, info.len());
    healthy.expect_requests(info.len());
    for index in 0..info.len().div_ceil(BLOCK) {
        healthy.reply(&info, index);
    }
    let result = swarm
        .wait(DEADLINE.saturating_sub(start.elapsed()))
        .unwrap();
    assert!(
        start.elapsed() <= DEADLINE,
        "metadata took {:?}",
        start.elapsed()
    );
    assert_eq!(result.hash, hash);
    assert_eq!(result.info, info);
}

#[test]
fn silent_fetches_yield_to_a_healthy_peer() {
    late_source(false, Duration::from_millis(150));
}

#[test]
fn partially_completed_fetches_yield_to_a_healthy_peer() {
    late_source(true, Duration::from_millis(150));
}

#[test]
fn a_healthy_peer_can_arrive_after_the_stall_threshold() {
    late_source(true, Duration::from_millis(500));
}

// Peer 1 has made progress since peer 2's requests were sent. Peer 2
// therefore yields its slot when peer 3 offers metadata. Keep every
// connection open so no ordinary fetch slot becomes available.
fn displaced_fetch(info: &[u8]) -> (Swarm, [Peer; 3]) {
    let swarm = Swarm::open(
        &[],
        Some(Sha1::digest(info).into()),
        BLOCK,
        Policy::AttachedOnly,
    )
    .unwrap();
    let partial = fixture();
    let mut first = Peer::offer(&swarm, 1, partial.len());
    first.expect_requests(partial.len());
    let mut second = Peer::offer(&swarm, 2, info.len());
    second.expect_requests(info.len());
    first.reply(&partial, 0);
    first.sync();

    let mut third = Peer::offer(&swarm, 3, partial.len());
    third.expect_requests(partial.len());
    assert_eq!(swarm.stats().peer_drops, 0);
    (swarm, [first, second, third])
}

#[test]
fn displaced_fetch_can_finish_out_of_order() {
    let info = fixture();
    let (swarm, mut peers) = displaced_fetch(&info);
    for index in [2, 0, 1] {
        peers[1].reply(&info, index);
    }
    let result = swarm.wait(DEADLINE).unwrap();
    assert_eq!(result.hash[..], Sha1::digest(&info)[..]);
    assert_eq!(result.info, info);
}

#[test]
fn displaced_single_block_can_win() {
    let info = b"d6:lengthi1e4:name1:x12:piece lengthi16384e6:pieces20:01234567890123456789e";
    let (swarm, mut peers) = displaced_fetch(info);
    let partial = fixture();
    peers[0].reply(&partial, 1);
    peers[0].sync();
    peers[2].reply(&partial, 0);
    peers[2].sync();
    peers[1].reply(info, 0);
    assert_eq!(swarm.wait(DEADLINE).unwrap().info, &info[..]);
}

#[test]
fn a_resumed_source_survives_another_inter_block_gap() {
    let info = fixture();
    let (swarm, mut peers) = displaced_fetch(&info);
    peers[0].reply(&info, 1);
    peers[0].sync();
    peers[1].reply(&info, 2);
    peers[1].sync();
    // A fourth offer still gets a turn. The resumed connection must not
    // permanently lose its only chance to send the remaining two blocks.
    thread::sleep(Duration::from_millis(450));
    let mut fourth = Peer::offer(&swarm, 4, info.len());
    fourth.expect_requests(info.len());
    peers[1].reply(&info, 1);
    peers[1].reply(&info, 0);
    assert_eq!(swarm.wait(DEADLINE).unwrap().info, info);
}

#[test]
fn a_reject_for_a_completed_or_unrequested_block_cannot_retire_a_fetch() {
    let info = fixture();
    let swarm = Swarm::open(
        &[],
        Some(Sha1::digest(&info).into()),
        BLOCK,
        Policy::AttachedOnly,
    )
    .unwrap();
    let mut peer = Peer::offer(&swarm, 1, info.len());
    peer.expect_requests(info.len());
    peer.reply(&info, 0);
    peer.send(1, "d8:msg_typei2e5:piecei0ee", &[]);
    peer.send(1, "d8:msg_typei2e5:piecei9ee", &[]);
    peer.reply(&info, 1);
    peer.reply(&info, 2);
    assert_eq!(swarm.wait(DEADLINE).unwrap().info, info);
}

#[test]
fn displaced_fetch_still_checks_the_infohash() {
    let mut info = fixture();
    let (swarm, mut peers) = displaced_fetch(&info);
    // Change only a byte inside the opaque string, preserving valid bencode.
    info[BLOCK] ^= 1;
    for index in 0..3 {
        peers[1].reply(&info, index);
    }
    assert_eq!(
        swarm.wait(Duration::from_millis(250)).unwrap_err().kind(),
        std::io::ErrorKind::TimedOut
    );
    assert_eq!(swarm.stats().peer_drops, 1);
}

#[test]
fn resumed_fetch_reissues_only_discarded_data_within_eight_slots() {
    // Ten blocks. The first two sources begin with eight requests each.
    let mut info = format!("d5:extra{}:", 9 * BLOCK).into_bytes();
    info.resize(info.len() + 9 * BLOCK, b'x');
    info.extend_from_slice(b"6:lengthi1e4:name1:x12:piece lengthi16384e6:pieces20:");
    info.extend(Sha1::digest(b"x"));
    info.push(b'e');
    let swarm = Swarm::open(
        &[],
        Some(Sha1::digest(&info).into()),
        BLOCK,
        Policy::AttachedOnly,
    )
    .unwrap();
    let mut first = Peer::offer(&swarm, 1, info.len());
    first.expect_requests(8 * BLOCK);
    let mut second = Peer::offer(&swarm, 2, info.len());
    second.expect_requests(8 * BLOCK);
    // Make the less complete transfer reach its stall deadline first.
    // Each refill proves that the worker processed the previous reply.
    second.reply(&info, 0);
    second.expect_request(8);
    for i in 0..2 {
        first.reply(&info, i);
        first.expect_request(8 + i);
    }
    let mut third = Peer::offer(&swarm, 3, info.len());
    third.expect_requests(8 * BLOCK);
    // The second source yielded its buffer. Block 0 must be reacquired,
    // while blocks 1..8 are already on the wire. No ninth live request.
    second.reply(&info, 8);
    second.expect_request(0);
    second.sync();
    second.reply(&info, 2);
    second.expect_request(9);
    second.sync();
    for i in [9, 7, 6, 5, 4, 3, 1, 0] {
        second.reply(&info, i);
    }
    assert_eq!(swarm.wait(DEADLINE).unwrap().info, info);
    assert_eq!(swarm.stats().peer_drops, 0);
}

#[test]
fn late_data_does_not_displace_two_progressing_fetches() {
    let info = fixture();
    let (swarm, mut peers) = displaced_fetch(&info);
    peers[0].reply(&info, 1);
    peers[0].sync();
    peers[2].reply(&info, 0);
    peers[2].sync();
    peers[1].reply(&info, 2);
    peers[1].sync();
    peers[2].reply(&info, 1);
    peers[2].reply(&info, 2);
    assert_eq!(swarm.wait(DEADLINE).unwrap().info, info);
    assert_eq!(swarm.stats().peer_drops, 0);
}
