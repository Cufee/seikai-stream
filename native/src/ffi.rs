//! C ABI for include/seikai_stream.h.
//!
//! # Safety
//! Non-null handles must be live boxes returned by this library, with the
//! correct type. Only free a handle once, after all its callers have joined.
//! All other non-null pointers must address the specified number of bytes
//! for the duration of the call. Inputs are initialized and immutable (the
//! endpoint is NUL-terminated), outputs are writable and exclusive. No
//! pointers into caller buffers or metadata escape a call. A descriptor
//! passed to sk_attach must not be closed or replaced during the call.
use crate::{Policy, Priority, Range, Stats, Swarm, UploadBudget, MAX_INDEX, MAX_INFO, MAX_PAGE};
use std::{
    ffi::c_char,
    io::{self, ErrorKind, Result},
    panic::{catch_unwind, AssertUnwindSafe},
    ptr, slice,
    time::Duration,
};

fn error(kind: ErrorKind) -> i32 {
    match kind {
        ErrorKind::InvalidInput | ErrorKind::InvalidData | ErrorKind::UnexpectedEof => -1,
        ErrorKind::BrokenPipe | ErrorKind::Interrupted => -2,
        ErrorKind::TimedOut => -3,
        ErrorKind::NotConnected => -4,
        ErrorKind::PermissionDenied => -5,
        ErrorKind::WouldBlock => -6,
        _ => -7,
    }
}

// No Rust unwind may cross the ABI, including during cancellation and drop.
fn guard<T: From<i32>>(call: impl FnOnce() -> Result<T>) -> T {
    match catch_unwind(AssertUnwindSafe(call)) {
        Ok(Ok(value)) => value,
        Ok(Err(e)) => error(e.kind()).into(),
        Err(_) => (-7).into(),
    }
}

fn count(n: usize) -> Result<i32> {
    i32::try_from(n).map_err(|_| ErrorKind::InvalidData.into())
}

fn timeout(ms: u32) -> Duration {
    Duration::from_millis(ms.into())
}

fn check<T>(p: *mut T) -> Result<*mut T> {
    if p.is_null() || !p.is_aligned() {
        return Err(ErrorKind::InvalidInput.into());
    }
    Ok(p)
}

// Only shared borrows, so stop and cancel can overlap other operations.
unsafe fn handle<'a, T>(p: *mut T) -> Result<&'a T> {
    Ok(&*check(p)?)
}

unsafe fn release<T>(p: *mut T) {
    guard(|| {
        drop(Box::from_raw(check(p)?));
        Ok(0)
    });
}

unsafe fn input<'a>(p: *const u8, len: usize, limit: usize) -> Result<&'a [u8]> {
    if len == 0 {
        return Ok(&[]);
    }
    if p.is_null() || len > limit {
        return Err(ErrorKind::InvalidInput.into());
    }
    Ok(slice::from_raw_parts(p, len))
}

unsafe fn copy_bytes(bytes: &[u8], dst: *mut u8, capacity: usize) -> Result<i32> {
    let size = count(bytes.len())?;
    if capacity >= bytes.len() && !bytes.is_empty() {
        ptr::copy_nonoverlapping(bytes.as_ptr(), check(dst)?, bytes.len());
    }
    Ok(size)
}

unsafe fn magnet(bytes: *const u8, length: usize) -> Result<crate::magnet::Magnet> {
    let raw = std::str::from_utf8(input(bytes, length, 64 << 10)?)
        .map_err(|_| ErrorKind::InvalidInput)?;
    crate::magnet::parse(raw)
}

#[no_mangle]
pub unsafe extern "C" fn sk_magnet_hash(bytes: *const u8, length: usize, out: *mut u8) -> i32 {
    guard(|| {
        let topic = magnet(bytes, length)?;
        check(out)?.cast::<[u8; 20]>().write(topic.hash);
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn sk_magnet_hybrid_hash(
    bytes: *const u8,
    length: usize,
    out: *mut u8,
) -> i32 {
    guard(|| {
        let Some(hash) = magnet(bytes, length)?.hybrid_hash else {
            return Ok(0);
        };
        check(out)?.cast::<[u8; 32]>().write(hash);
        Ok(1)
    })
}

#[no_mangle]
pub unsafe extern "C" fn sk_tracker_hints(
    bytes: *const u8,
    length: usize,
    dst: *mut u8,
    capacity: usize,
) -> i32 {
    guard(|| {
        let tiers = crate::tracker_tiers(input(bytes, length, 2 * MAX_INFO)?)?;
        let text = tiers
            .into_iter()
            .map(|tier| tier.join("\n"))
            .collect::<Vec<_>>()
            .join("\n\n");
        copy_bytes(text.as_bytes(), dst, capacity)
    })
}

fn policy_from_int(policy: i32) -> Result<Policy> {
    match policy {
        0 => Ok(Policy::Direct),
        1 => Ok(Policy::AttachedOnly),
        _ => Err(ErrorKind::InvalidInput.into()),
    }
}

#[no_mangle]
pub unsafe extern "C" fn sk_open_hybrid(
    bytes: *const u8,
    length: usize,
    info_sha256: *const u8,
    cache_bytes: usize,
    policy: i32,
    out: *mut *mut Swarm,
) -> i32 {
    guard(|| {
        check(out)?.write(ptr::null_mut());
        let data = input(bytes, length, 2 * MAX_INFO)?;
        let pin = input(info_sha256, 32, 32)?.try_into().unwrap();
        let swarm = Swarm::open_hybrid(data, pin, cache_bytes, policy_from_int(policy)?)?;
        out.write(Box::into_raw(Box::new(swarm)));
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn sk_open_hybrid_hash(
    hash: *const u8,
    info_sha256: *const u8,
    cache_bytes: usize,
    policy: i32,
    out: *mut *mut Swarm,
) -> i32 {
    guard(|| {
        check(out)?.write(ptr::null_mut());
        let v1 = input(hash, 20, 20)?.try_into().unwrap();
        let pin = input(info_sha256, 32, 32)?.try_into().unwrap();
        let swarm = Swarm::open_hybrid_hash(v1, pin, cache_bytes, policy_from_int(policy)?)?;
        out.write(Box::into_raw(Box::new(swarm)));
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn sk_open(
    bytes: *const u8,
    length: usize,
    hash: *const u8,
    cache_bytes: usize,
    policy: i32,
    out: *mut *mut Swarm,
) -> i32 {
    guard(|| {
        check(out)?.write(ptr::null_mut());
        let policy = policy_from_int(policy)?;
        let hash = if hash.is_null() {
            None
        } else {
            Some(hash.cast::<[u8; 20]>().read())
        };
        let data = input(
            bytes,
            length,
            if hash.is_some() {
                MAX_INFO
            } else {
                2 * MAX_INFO
            },
        )?;
        let swarm = Swarm::open(data, hash, cache_bytes, policy)?;
        out.write(Box::into_raw(Box::new(swarm)));
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn sk_stop(swarm: *mut Swarm) {
    guard(|| {
        handle(swarm)?.stop();
        Ok(0)
    });
}

#[no_mangle]
pub unsafe extern "C" fn sk_free(swarm: *mut Swarm) {
    release(swarm);
}

#[no_mangle]
pub unsafe extern "C" fn sk_add_peer(swarm: *mut Swarm, ip_port: *const c_char) -> i32 {
    add_peer(swarm, ip_port, Swarm::add_peer)
}

#[no_mangle]
pub unsafe extern "C" fn sk_add_peer_v2(swarm: *mut Swarm, ip_port: *const c_char) -> i32 {
    add_peer(swarm, ip_port, Swarm::add_peer_v2)
}

unsafe fn add_peer(
    swarm: *mut Swarm,
    ip_port: *const c_char,
    add: fn(&Swarm, std::net::SocketAddr) -> Result<()>,
) -> i32 {
    guard(|| {
        let swarm = handle(swarm)?;
        let ip = check(ip_port.cast_mut())?.cast::<u8>();
        // Bound the scan even for malformed input. IPv6 with a numeric
        // scope ID, brackets, port, and terminator fits in 80 bytes.
        let n = (0..80)
            .find(|&i| ip.add(i).read() == 0)
            .ok_or(ErrorKind::InvalidInput)?;
        let addr = std::str::from_utf8(slice::from_raw_parts(ip, n))
            .ok()
            .and_then(|s| s.parse().ok())
            .ok_or(ErrorKind::InvalidInput)?;
        add(swarm, addr)?;
        Ok(0)
    })
}

#[cfg(unix)]
fn duplicate_stream(fd: i32) -> Result<std::net::TcpStream> {
    use std::os::fd::{FromRawFd, OwnedFd};

    // Validate before duplicating. Even a temporary duplicate of a regular
    // file could release the caller's POSIX record locks when closed.
    let mut kind: libc::c_int = 0;
    let mut len = size_of_val(&kind) as libc::socklen_t;
    // SAFETY: both output pointers are valid for the specified sizes.
    let rc = unsafe {
        libc::getsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_TYPE,
            ptr::addr_of_mut!(kind).cast(),
            &mut len,
        )
    };
    if rc != 0 || kind != libc::SOCK_STREAM {
        return Err(ErrorKind::InvalidInput.into());
    }
    // SAFETY: sockaddr_storage contains only integer fields and padding.
    let mut addr: libc::sockaddr_storage = unsafe { std::mem::zeroed() };
    len = size_of_val(&addr) as libc::socklen_t;
    // SAFETY: sockaddr_storage is aligned and large enough for the peer.
    let rc = unsafe { libc::getpeername(fd, ptr::addr_of_mut!(addr).cast(), &mut len) };
    if rc != 0
        || !matches!(
            addr.ss_family as i32,
            libc::AF_INET | libc::AF_INET6 | libc::AF_UNIX
        )
    {
        return Err(ErrorKind::InvalidInput.into());
    }
    let raw = unsafe { libc::fcntl(fd, libc::F_DUPFD_CLOEXEC, 0) };
    if raw < 0 {
        let e = io::Error::last_os_error();
        return Err(if e.raw_os_error() == Some(libc::EBADF) {
            ErrorKind::InvalidInput.into()
        } else {
            e
        });
    }
    // SAFETY: fcntl returned a fresh descriptor, owned here on all paths.
    let dup = unsafe { OwnedFd::from_raw_fd(raw) };
    Ok(dup.into())
}

#[no_mangle]
pub unsafe extern "C" fn sk_attach(swarm: *mut Swarm, fd: i32) -> i32 {
    attach(swarm, fd, Swarm::attach)
}

#[no_mangle]
pub unsafe extern "C" fn sk_attach_v2(swarm: *mut Swarm, fd: i32) -> i32 {
    attach(swarm, fd, Swarm::attach_v2)
}

unsafe fn attach(
    swarm: *mut Swarm,
    fd: i32,
    add: fn(&Swarm, std::net::TcpStream) -> Result<()>,
) -> i32 {
    guard(|| {
        let swarm = handle(swarm)?;
        #[cfg(unix)]
        {
            add(swarm, duplicate_stream(fd)?)?;
            Ok(0)
        }
        #[cfg(not(unix))]
        {
            let _ = (swarm, fd, add);
            Err(io::Error::from(ErrorKind::Unsupported))
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn sk_online(swarm: *mut Swarm, online: i32) -> i32 {
    guard(|| {
        handle(swarm)?.online(online != 0)?;
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn sk_peer_id(swarm: *mut Swarm, out: *mut u8) -> i32 {
    guard(|| {
        check(out)?
            .cast::<[u8; 20]>()
            .write(handle(swarm)?.peer_id());
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn sk_set_peer_limit(swarm: *mut Swarm, limit: u32) -> i32 {
    guard(|| {
        handle(swarm)?.set_peer_limit(limit as usize)?;
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn sk_upload_budget_new(
    max_bytes: u64,
    rate: u64,
    out: *mut *mut UploadBudget,
) -> i32 {
    guard(|| {
        let out = check(out)?;
        *out = ptr::null_mut();
        *out = Box::into_raw(Box::new(UploadBudget::new(max_bytes, rate)?));
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn sk_upload_budget_free(budget: *mut UploadBudget) {
    release(budget)
}

#[no_mangle]
pub unsafe extern "C" fn sk_upload_budget_used(budget: *mut UploadBudget, out: *mut u64) -> i32 {
    guard(|| {
        *check(out)? = handle(budget)?.used();
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn sk_set_upload_budget(swarm: *mut Swarm, budget: *mut UploadBudget) -> i32 {
    guard(|| {
        let budget = if budget.is_null() {
            None
        } else {
            Some(handle(budget)?)
        };
        handle(swarm)?.set_upload_budget(budget)?;
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn sk_uploaded(swarm: *mut Swarm, out: *mut u64) -> i32 {
    guard(|| {
        *check(out)? = handle(swarm)?.uploaded();
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn sk_stats_get(swarm: *mut Swarm, out: *mut Stats) -> i32 {
    guard(|| {
        check(out)?.write(handle(swarm)?.stats());
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn sk_next_event(
    swarm: *mut Swarm,
    after: u64,
    out: *mut crate::Event,
) -> i32 {
    guard(|| {
        let out = check(out)?;
        if let Some(event) = handle(swarm)?.next_event(after) {
            out.write(event);
            return Ok(1);
        }
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn sk_wait(swarm: *mut Swarm, timeout_ms: u32) -> i32 {
    guard(|| count(handle(swarm)?.wait(timeout(timeout_ms))?.files.len()))
}

#[no_mangle]
pub unsafe extern "C" fn sk_provide_metadata(
    swarm: *mut Swarm,
    bytes: *const u8,
    length: usize,
) -> i32 {
    guard(|| {
        handle(swarm)?.provide_metadata(input(bytes, length, 2 * MAX_INFO)?)?;
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn sk_meta(
    swarm: *mut Swarm,
    hash: *mut u8,
    total: *mut u64,
    piece_length: *mut u32,
    is_private: *mut i32,
    multi_file: *mut i32,
) -> i32 {
    guard(|| {
        let meta = handle(swarm)?.wait(Duration::ZERO)?;
        check(hash)?;
        check(total)?;
        check(piece_length)?;
        check(is_private)?;
        check(multi_file)?;
        hash.cast::<[u8; 20]>().write(meta.hash);
        total.write(meta.length);
        piece_length.write(meta.piece_length as u32);
        is_private.write(meta.private.into());
        multi_file.write(meta.multi_file.into());
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn sk_title(swarm: *mut Swarm, dst: *mut u8, capacity: usize) -> i32 {
    guard(|| {
        copy_bytes(
            handle(swarm)?.wait(Duration::ZERO)?.name.as_bytes(),
            dst,
            capacity,
        )
    })
}

#[no_mangle]
pub unsafe extern "C" fn sk_info(swarm: *mut Swarm, dst: *mut u8, capacity: usize) -> i32 {
    guard(|| copy_bytes(&handle(swarm)?.wait(Duration::ZERO)?.info, dst, capacity))
}

#[no_mangle]
pub unsafe extern "C" fn sk_file(
    swarm: *mut Swarm,
    file: u32,
    offset: *mut u64,
    length: *mut u64,
    is_padding: *mut i32,
) -> i32 {
    guard(|| {
        let meta = handle(swarm)?.wait(Duration::ZERO)?;
        let file = meta
            .files
            .get(file as usize)
            .ok_or(ErrorKind::InvalidInput)?;
        check(offset)?;
        check(length)?;
        check(is_padding)?;
        offset.write(file.offset);
        length.write(file.length);
        is_padding.write(file.padding.into());
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn sk_name(
    swarm: *mut Swarm,
    file: u32,
    dst: *mut u8,
    capacity: usize,
) -> i32 {
    guard(|| {
        let meta = handle(swarm)?.wait(Duration::ZERO)?;
        let file = meta
            .files
            .get(file as usize)
            .ok_or(ErrorKind::InvalidInput)?;
        copy_bytes(file.name.as_bytes(), dst, capacity)
    })
}

#[no_mangle]
pub unsafe extern "C" fn sk_index(
    swarm: *mut Swarm,
    bytes: *const u8,
    length: usize,
    trusted_sha256: *const u8,
) -> i32 {
    guard(|| {
        let pin = check(trusted_sha256.cast_mut())?.cast::<[u8; 32]>().read();
        handle(swarm)?.set_index(input(bytes, length, MAX_INDEX)?, pin)?;
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn sk_page(
    swarm: *mut Swarm,
    piece: u32,
    hashes: *const u8,
    length: usize,
) -> i32 {
    guard(|| {
        handle(swarm)?.set_page(piece as usize, input(hashes, length, MAX_PAGE)?)?;
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn sk_buffered(swarm: *mut Swarm, file: u32, offset: u64) -> i64 {
    guard(|| {
        let bytes = handle(swarm)?.buffered(file as usize, offset)?;
        i64::try_from(bytes).map_err(|_| ErrorKind::InvalidData.into())
    })
}

#[no_mangle]
pub unsafe extern "C" fn sk_cached(swarm: *mut Swarm, file: u32) -> i64 {
    guard(|| {
        let bytes = handle(swarm)?.cached(file as usize)?;
        i64::try_from(bytes).map_err(|_| ErrorKind::InvalidData.into())
    })
}

#[no_mangle]
pub unsafe extern "C" fn sk_request(
    swarm: *mut Swarm,
    file: u32,
    offset: u64,
    length: u64,
    priority: i32,
    out: *mut *mut Range,
) -> i32 {
    guard(|| {
        check(out)?.write(ptr::null_mut());
        let priority = match priority {
            0 => Priority::Play,
            1 => Priority::Warm,
            2 => Priority::Idle,
            _ => return Err(ErrorKind::InvalidInput.into()),
        };
        let range = handle(swarm)?.request(file as usize, offset, length, priority)?;
        out.write(Box::into_raw(Box::new(range)));
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn sk_read(
    range: *mut Range,
    dst: *mut u8,
    capacity: usize,
    timeout_ms: u32,
) -> i32 {
    guard(|| {
        check(dst)?;
        if capacity == 0 || capacity > isize::MAX as usize {
            return Err(ErrorKind::InvalidInput.into());
        }
        // Caller storage may be uninitialized. Borrow at most one MiB
        // per call, and initialize only the returned prefix.
        let dst = slice::from_raw_parts_mut(dst.cast(), capacity.min(1 << 20));
        count(handle(range)?.read_uninit(dst, timeout(timeout_ms))?)
    })
}

#[no_mangle]
pub unsafe extern "C" fn sk_advance(range: *mut Range, timeout_ms: u32) -> i32 {
    guard(|| count(handle(range)?.advance(timeout(timeout_ms))?))
}

#[no_mangle]
pub unsafe extern "C" fn sk_cancel(range: *mut Range) {
    guard(|| {
        handle(range)?.cancel();
        Ok(0)
    });
}

#[no_mangle]
pub unsafe extern "C" fn sk_range_free(range: *mut Range) {
    release(range);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ptr::{null, null_mut};

    #[test]
    fn handles_lengths_and_cancellation() {
        let torrent =
            b"d4:infod6:lengthi1e4:name3:vid12:piece lengthi1e6:pieces20:01234567890123456789ee";
        let mut swarm = null_mut();
        let mut range = null_mut();
        let mut dst = [0xff; 4];
        unsafe {
            assert_eq!(sk_open(null(), usize::MAX, null(), 0, 1, &mut swarm), -1);
            assert!(swarm.is_null());
            assert_eq!(
                sk_open(torrent.as_ptr(), torrent.len(), null(), 0, 1, &mut swarm),
                0
            );
            assert_eq!(sk_wait(swarm, 0), 1);
            assert_eq!(sk_add_peer(swarm, c"localhost:1234".as_ptr()), -1);
            assert_eq!(sk_add_peer(swarm, c"[::1]:1234".as_ptr()), -5);
            assert_eq!(sk_info(swarm, null_mut(), 0), (torrent.len() - 8) as i32);
            assert_eq!(sk_name(swarm, 1, null_mut(), 0), -1);
            assert_eq!(sk_name(swarm, 0, dst.as_mut_ptr(), 2), 3);
            assert_eq!(dst, [0xff; 4]);
            assert_eq!(sk_name(swarm, 0, dst.as_mut_ptr(), dst.len()), 3);
            assert_eq!(&dst, b"vid\xff");
            assert_eq!(sk_request(swarm, 0, 0, 1, 3, &mut range), -1);
            assert!(range.is_null());
            assert_eq!(sk_request(swarm, 0, 0, 1, 0, &mut range), 0);
            assert_eq!(sk_read(range, null_mut(), 1, 0), -1);
            assert_eq!(sk_read(range, dst.as_mut_ptr(), dst.len(), 0), -3);
            assert_eq!(&dst, b"vid\xff");
            sk_cancel(range);
            assert_eq!(sk_advance(range, 0), -2);
            sk_free(swarm);
            assert_eq!(sk_read(range, dst.as_mut_ptr(), dst.len(), 0), -2);
            sk_range_free(range);
        }
    }

    #[cfg(unix)]
    #[test]
    fn only_duplicates_connected_streams() {
        use std::{
            io::{Read, Write},
            net::{TcpListener, TcpStream, UdpSocket},
            os::{fd::AsRawFd, unix::net::UnixStream},
        };

        let tcp = TcpListener::bind("127.0.0.1:0").unwrap();
        let udp = UdpSocket::bind("127.0.0.1:0").unwrap();
        udp.connect(udp.local_addr().unwrap()).unwrap();
        let file = std::fs::File::open("/dev/null").unwrap();
        for fd in [-1, file.as_raw_fd(), udp.as_raw_fd(), tcp.as_raw_fd()] {
            assert_eq!(
                duplicate_stream(fd).unwrap_err().kind(),
                ErrorKind::InvalidInput
            );
        }
        let stream = TcpStream::connect(tcp.local_addr().unwrap()).unwrap();
        let copy = duplicate_stream(stream.as_raw_fd()).unwrap();
        drop(stream);
        assert_eq!(copy.peer_addr().unwrap(), tcp.local_addr().unwrap());

        let (mut left, mut right) = UnixStream::pair().unwrap();
        let mut duplicate = duplicate_stream(left.as_raw_fd()).unwrap();
        duplicate.write_all(b"a").unwrap();
        drop(duplicate);
        left.write_all(b"b").unwrap();
        let mut bytes = [0; 2];
        right.read_exact(&mut bytes).unwrap();
        assert_eq!(&bytes, b"ab");
    }
}
