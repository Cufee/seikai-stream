"""Local, single-file hybrid seeder for the opt-in FFmpeg decoder test."""
import os
import sys
import time
from pathlib import Path

import libtorrent as lt

clip = Path(sys.argv[1]).resolve()
piece_size = int(sys.argv[2])
if clip.name not in ("clip.mp4", "clip.mkv"):
    raise ValueError("expected a generated test clip")

if hasattr(lt, "create_file_entry"):
    files = [lt.create_file_entry(clip.name, clip.stat().st_size)]
else:
    # The 2.0 Python bindings predate create_file_entry.
    files = lt.file_storage()
    files.add_file(clip.name, clip.stat().st_size)
builder = lt.create_torrent(files, piece_size, 0)
# Magnet trials need a seed willing to serve BEP 9 metadata. The session
# remains loopback-only and every discovery mechanism stays disabled.
builder.set_priv(os.environ.get("PLAYBACK_MAGNET") != "1")
lt.set_piece_hashes(builder, str(clip.parent))
data = builder.generate()
if b"piece layers" not in data or b"pieces" not in data[b"info"]:
    raise ValueError("libtorrent 2.x with hybrid support required")
Path(sys.argv[3]).write_bytes(lt.bencode(data))

session = lt.session(dict(
    listen_interfaces="127.0.0.1:0",
    enable_dht=False,
    dht_bootstrap_nodes="",
    enable_lsd=False,
    enable_upnp=False,
    enable_natpmp=False,
    enable_ip_notifier=False,
    enable_incoming_utp=False,
    enable_outgoing_utp=False,
    enable_outgoing_tcp=False,
    enable_incoming_tcp=True,
))
params = lt.add_torrent_params()
params.save_path = str(clip.parent)
params.ti = lt.torrent_info(data)
flags = lt.torrent_flags
params.flags |= flags.disable_pex | flags.disable_lsd | flags.disable_dht
params.flags &= ~(flags.paused | flags.auto_managed)
handle = session.add_torrent(params)
deadline = time.monotonic() + 10
while not (session.listen_port() and handle.status().is_seeding):
    if time.monotonic() > deadline:
        raise TimeoutError("libtorrent did not verify the fixture")
    time.sleep(0.02)
print(f"127.0.0.1:{session.listen_port()}", flush=True)
sys.stdin.buffer.read(1)
