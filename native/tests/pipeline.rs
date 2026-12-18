//! Two sequential 1 MiB v1 reads from a single rate-limited loopback source.
//! cargo test --release --test pipeline -- --ignored --nocapture
use seikai_stream::{Policy, Priority, Swarm, BLOCK};
use sha1::{Digest, Sha1};
use std::{
    io::{Read, Write},
    net::{Ipv4Addr, TcpListener, TcpStream},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

const SIZE: usize = 1 << 20;
const N: usize = SIZE / BLOCK;
const TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Direct,
    ShortHandshake,
    Seek,
    SplitBurst,
    RateDrop,
}

fn command(socket: &mut TcpStream, kind: u8, piece: usize) -> u32 {
    loop {
        let mut size = [0; 4];
        socket.read_exact(&mut size).unwrap();
        let mut frame = vec![0; u32::from_be_bytes(size) as usize];
        socket.read_exact(&mut frame).unwrap();
        if frame == [2] || frame.starts_with(&[20, 0]) {
            continue;
        }
        assert_eq!(frame.len(), 13);
        assert_eq!(frame[0], kind);
        assert_eq!(frame[1..5], (piece as u32).to_be_bytes());
        assert_eq!(frame[9..], (BLOCK as u32).to_be_bytes());
        let offset = u32::from_be_bytes(frame[5..9].try_into().unwrap());
        assert_eq!(offset as usize % BLOCK, 0);
        assert!((offset as usize) < SIZE);
        return offset;
    }
}

// Earliest completion on the simulated link if every freed slot is
// refilled immediately, with no time spent on decoding or verification.
// The first response permits growth to the full advertised cap.
fn best_case(rtt: Duration, service: &[Duration; N], initial: usize, limit: usize) -> Duration {
    assert!(initial > 0 && initial <= limit);
    let mut ready = [Duration::ZERO; N];
    let mut finish = Duration::ZERO;
    for (i, &cost) in service.iter().enumerate() {
        let issued = if i < initial {
            Duration::ZERO
        } else {
            ready[i.saturating_sub(limit)]
        };
        finish = finish.max(issued + rtt) + cost;
        ready[i] = finish;
    }
    finish
}

#[test]
fn startup_and_peer_limits_can_each_leave_a_gap() {
    let ms = Duration::from_millis;
    let service = [ms(10); N];
    // With four requests queued, the first reply frees a slot at
    // 110 ms and block four completes at 140 ms. Block five cannot
    // start transmission until 210 ms, a 70 ms gap.
    let full = ms(100 + 10 * N as u64);
    assert_eq!(best_case(ms(100), &service, N, N), full);
    assert_eq!(best_case(ms(100), &service, 4, N), full + ms(70));
    assert_eq!(
        best_case(ms(100), &service, 4, 4),
        full + ms(70) * ((N - 1) / 4) as u32
    );
    assert_eq!(best_case(ms(100), &service, 1, 1), ms(110 * N as u64));
}

// Read requests independently of the reply timer. Sleeping for a round
// trip inside the read loop would serialize the entire pipeline.
fn measure(rtt_ms: u64, kib_s: u64, limit: usize, mode: Mode, choked: u8) {
    let rtt = Duration::from_millis(rtt_ms);
    let serial = Duration::from_secs_f64(BLOCK as f64 / (kib_s * 1024) as f64);
    let mut info = format!(
        "d6:lengthi{}e4:name1:x12:piece lengthi{SIZE}e6:pieces40:",
        2 * SIZE
    )
    .into_bytes();
    info.extend(Sha1::digest(vec![7; SIZE]));
    info.extend(Sha1::digest(vec![8; SIZE]));
    info.push(b'e');
    let swarm = Swarm::open(
        &info,
        Some(Sha1::digest(&info).into()),
        2 * SIZE,
        Policy::AttachedOnly,
    )
    .unwrap();
    swarm.set_peer_limit(40).unwrap();
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let mut passive = Vec::new();
    for id in 0..choked {
        swarm
            .attach(TcpStream::connect(listener.local_addr().unwrap()).unwrap())
            .unwrap();
        let (mut peer, _) = listener.accept().unwrap();
        peer.set_read_timeout(Some(TIMEOUT)).unwrap();
        let mut hello = [0; 68];
        peer.read_exact(&mut hello).unwrap();
        hello[20..28].fill(0);
        hello[48..].fill(id + 10);
        peer.write_all(&hello).unwrap();
        peer.write_all(&[0, 0, 0, 2, 5, if id < 3 { 0xc0 } else { 0 }])
            .unwrap();
        passive.push(peer);
    }
    let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (mut socket, _) = listener.accept().unwrap();
    let read_timeout = if mode == Mode::RateDrop {
        Duration::from_secs(40)
    } else {
        TIMEOUT
    };
    socket.set_read_timeout(Some(read_timeout)).unwrap();
    socket.set_write_timeout(Some(TIMEOUT)).unwrap();
    socket.set_nodelay(true).unwrap();
    swarm.attach(client).unwrap();
    let mut start = Instant::now();
    let first = if mode == Mode::Seek { SIZE as u64 } else { 0 };
    let mut read = swarm.request(0, first, 1, Priority::Play).unwrap();
    let mut hello = [0; 68];
    socket.read_exact(&mut hello).unwrap();
    hello[20..28].fill(0);
    hello[25] = 0x10;
    hello[48..].fill(9);
    let mut handshake = hello.to_vec();
    handshake.extend([0, 0, 0, 2, 5, 0xc0]);
    let ext = format!("d1:mde4:reqqi{limit}ee");
    handshake.extend((ext.len() as u32 + 2).to_be_bytes());
    handshake.extend([20, 0]);
    handshake.extend(ext.as_bytes());
    if mode == Mode::ShortHandshake {
        thread::sleep(Duration::from_millis(5));
        socket.write_all(&handshake).unwrap();
        let mut interest = [0; 5];
        socket.read_exact(&mut interest).unwrap();
        assert_eq!(interest, [0, 0, 0, 1, 2]);
        thread::sleep(rtt);
        socket.write_all(&[0, 0, 0, 1, 1]).unwrap();
    } else {
        handshake.extend([0, 0, 0, 1, 1]);
        thread::sleep(rtt);
        socket.write_all(&handshake).unwrap();
    }

    let mut reply = vec![7; 13 + BLOCK];
    reply[..4].copy_from_slice(&(BLOCK as u32 + 9).to_be_bytes());
    let mut canceled = 0;
    if mode == Mode::Seek {
        let mut old = Vec::new();
        for _ in 0..8 {
            old.push(command(&mut socket, 6, 1));
        }
        start = Instant::now();
        drop(read);
        read = swarm.request(0, 0, 1, Priority::Play).unwrap();
        let late = old[0];
        while !old.is_empty() {
            let offset = command(&mut socket, 8, 1);
            old.swap_remove(old.iter().position(|&x| x == offset).unwrap());
            canceled += 1;
        }
        // A reply already in transit can still arrive after CANCEL.
        reply[5..9].copy_from_slice(&1u32.to_be_bytes());
        reply[9..13].copy_from_slice(&late.to_be_bytes());
        reply[13..].fill(8);
        socket.write_all(&reply).unwrap();
        reply[13..].fill(7);
    }

    let mut requests = socket.try_clone().unwrap();
    let (tx, rx) = mpsc::channel();
    let listener = thread::spawn(move || {
        let mut seen = [false; 2 * N];
        let mut sent = Vec::with_capacity(2 * N);
        while sent.len() < 2 * N {
            let piece = sent.len() / N;
            let offset = command(&mut requests, 6, piece);
            let at = Instant::now();
            assert!(!std::mem::replace(
                &mut seen[piece * N + offset as usize / BLOCK],
                true
            ));
            sent.push(at);
            tx.send((at, offset)).unwrap();
        }
        sent
    });
    let mut burst = Vec::new();
    let mut delivered = Vec::with_capacity(2 * N);
    let mut finish = Instant::now();
    let mut first_end = None;
    let mut costs = [serial; N];
    if mode == Mode::RateDrop {
        // A burst can fill a queue that must then drain at 32 KiB/s.
        costs[8..].fill(Duration::from_millis(500));
    }
    for i in 0..2 * N {
        if i == N {
            assert_eq!(read.advance(TIMEOUT).unwrap(), 1);
            first_end = Some(Instant::now());
            read = swarm.request(0, SIZE as u64, 1, Priority::Play).unwrap();
            reply[13..].fill(8);
        }
        reply[5..9].copy_from_slice(&((i / N) as u32).to_be_bytes());
        let (at, offset) = rx.recv_timeout(TIMEOUT).unwrap();
        let service = costs.get(i).copied().unwrap_or(serial);
        finish = finish.max(at + rtt) + service;
        reply[9..13].copy_from_slice(&offset.to_be_bytes());
        if mode == Mode::SplitBurst && i < 8 {
            burst.extend_from_slice(&reply);
            if i == 7 {
                thread::sleep(finish.saturating_duration_since(Instant::now()));
                delivered.extend([Instant::now(); 4]);
                let (first, rest) = burst.split_at(4 * reply.len() + 123);
                socket.write_all(first).unwrap();
                thread::sleep(Duration::from_millis(8));
                delivered.extend([Instant::now(); 4]);
                socket.write_all(rest).unwrap();
            }
            continue;
        }
        thread::sleep(finish.saturating_duration_since(Instant::now()));
        delivered.push(Instant::now());
        socket.write_all(&reply).unwrap();
    }
    assert_eq!(read.advance(TIMEOUT).unwrap(), 1);
    let end = Instant::now();
    let sent = listener.join().unwrap();
    let stats = swarm.stats();
    assert_eq!(stats.peers, 1 + u64::from(choked));
    assert_eq!(stats.ready_peers, 1);
    assert_eq!(stats.complete_peers, 1 + u64::from(choked.min(3)));
    assert_eq!(stats.verified_bytes, (2 * SIZE) as u64);
    assert_eq!(stats.requests, (2 * N) as u64 + canceled);
    assert_eq!(stats.cancels, canceled);
    assert_eq!(
        stats.discarded_bytes,
        if canceled > 0 { BLOCK as u64 } else { 0 }
    );

    // Number outstanding just before each reply, as seen by the seed.
    let depth: Vec<_> = delivered
        .iter()
        .enumerate()
        .map(|(i, at)| sent.partition_point(|t| t <= at) - i)
        .collect();
    let peak = *depth[..N].iter().max().unwrap();
    assert!(depth.iter().all(|&d| d > 0 && d <= limit));
    let first_end = first_end.unwrap();
    let elapsed = first_end.duration_since(sent[0]);
    let cap_floor = best_case(rtt, &costs, limit, limit);
    let cold_floor = best_case(rtt, &costs, depth[0], limit);
    let mut middle = depth[N / 4..3 * N / 4].to_vec();
    middle.sort_unstable();
    println!(
        "rtt_ms={rtt_ms} kib_s={kib_s} reqq={limit} elapsed_ms={} excess_ms={} peak={peak} \
         windows={:?} second_ms={} choked={choked} mode={mode:?} read_ms={} first_block_ms={} \
         half_ms={} cap_floor_ms={} cold_floor_ms={} middle_depth={}",
        elapsed.as_millis(),
        elapsed.saturating_sub(cap_floor).as_millis(),
        [0, 1, 3, 7, 15, 31, 47].map(|i| depth[i]),
        end.duration_since(first_end).as_millis(),
        first_end.duration_since(start).as_millis(),
        delivered[0].duration_since(sent[0]).as_millis(),
        delivered[N / 2 - 1].duration_since(sent[0]).as_millis(),
        cap_floor.as_millis(),
        cold_floor.as_millis(),
        middle[middle.len() / 2],
    );
}

#[test]
#[ignore = "wall-clock measurement, run explicitly"]
fn cold_piece() {
    for group in [
        [
            (20, 8192, 64),
            (80, 2048, 64),
            (180, 8192, 64),
            (320, 8192, 64),
        ],
        [
            (80, 256, 64),
            (180, 512, 64),
            (320, 1024, 64),
            (500, 2048, 64),
        ],
        [
            (320, 256, 64),
            (500, 192, 64),
            (180, 2048, 8),
            (320, 2048, 4),
        ],
    ] {
        thread::scope(|s| {
            for (rtt, rate, limit) in group {
                s.spawn(move || measure(rtt, rate, limit, Mode::Direct, 0));
            }
        });
    }
}

#[test]
#[ignore = "wall-clock measurement, run explicitly"]
fn single_ready_peer() {
    thread::scope(|s| {
        s.spawn(|| measure(200, 180, 64, Mode::Direct, 29));
        s.spawn(|| measure(500, 192, 64, Mode::Direct, 29));
        s.spawn(|| measure(320, 1024, 64, Mode::Direct, 29));
    });
    thread::scope(|s| {
        s.spawn(|| measure(200, 180, 4, Mode::Direct, 29));
        s.spawn(|| measure(200, 180, 8, Mode::Direct, 29));
        s.spawn(|| measure(200, 180, 64, Mode::ShortHandshake, 29));
    });
}

#[test]
#[ignore = "wall-clock measurement, run explicitly"]
fn cold_start_variations() {
    thread::scope(|s| {
        s.spawn(|| measure(320, 1024, 64, Mode::ShortHandshake, 0));
        s.spawn(|| measure(320, 1024, 64, Mode::Seek, 0));
        s.spawn(|| measure(320, 256, 64, Mode::SplitBurst, 0));
        s.spawn(|| measure(500, 192, 64, Mode::Seek, 0));
    });
}

#[test]
#[ignore = "28-second rate change, run explicitly"]
fn slow_after_first_burst() {
    measure(320, 8192, 64, Mode::RateDrop, 0);
}
