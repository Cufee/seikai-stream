//! Loopback librqbit server for the decoder benchmark.

use std::{
    env, fs,
    io::SeekFrom,
    net::{Ipv4Addr, SocketAddrV4},
};

use anyhow::{Context, Result, ensure};
use librqbit::{
    AddTorrent, AddTorrentOptions, Api, Session, SessionOptions,
    http_api::{HttpApi, HttpApiOptions},
};
use librqbit_dualstack_sockets::{BindOpts, TcpListener};
use serde::Deserialize;
use tokio::io::{AsyncBufReadExt, AsyncSeekExt, BufReader};

// Only the benchmark's local single-file v1 metainfo is allowed. In particular,
// reject trackers, web seeds, paths and additional files. Private disables PEX.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Fixture<'a> {
    #[serde(borrow)]
    info: Info<'a>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Info<'a> {
    name: &'a str,
    length: u64,
    #[serde(rename = "piece length")]
    piece_length: u32,
    pieces: &'a [u8],
    private: bool,
}

fn validate_fixture(bytes: &[u8]) -> Result<u64> {
    let Fixture { info } = librqbit_bencode::from_bytes(bytes).map_err(|e| e.into_kind())?;
    ensure!(
        info.private && matches!(info.name, "clip.mp4" | "clip.mkv"),
        "expected private playback fixture"
    );
    ensure!(
        info.length > 0
            && info.piece_length > 0
            && info.pieces.len() % 20 == 0
            && info.length.div_ceil(info.piece_length.into()) == (info.pieces.len() / 20) as u64,
        "invalid fixture piece count"
    );
    Ok(info.length)
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = env::args().collect();
    ensure!(
        args.len() == 4 || (args.len() == 5 && args[4] == "warm"),
        "usage: rqbit-baseline METAFILE.torrent 127.0.0.1:SEEDPORT EMPTY_STORAGE_DIR [warm]"
    );
    let seed: SocketAddrV4 = args[2].parse()?;
    ensure!(
        *seed.ip() == Ipv4Addr::LOCALHOST && seed.port() != 0,
        "expected 127.0.0.1:SEEDPORT"
    );
    ensure!(
        fs::read_dir(&args[3])?.next().is_none(),
        "storage must be empty"
    );
    ensure!(
        fs::metadata(&args[1])?.is_file(),
        "expected local torrent file"
    );
    let bytes = fs::read(&args[1])?;
    let length = validate_fixture(&bytes)?;

    let session = Session::new_with_opts(
        args[3].clone().into(),
        SessionOptions {
            dht: None,
            listen: None,
            disable_trackers: true,
            disable_local_service_discovery: true,
            ipv4_only: true,
            bind_device_name: Some(
                if cfg!(target_os = "linux") {
                    "lo"
                } else {
                    "lo0"
                }
                .into(),
            ),
            ..Default::default()
        },
    )
    .await?;
    let listener = TcpListener::bind_tcp(
        (Ipv4Addr::LOCALHOST, 0).into(),
        BindOpts {
            request_dualstack: false,
            ..Default::default()
        },
    )?;
    let addr = listener.bind_addr();
    let api = HttpApi::new(
        Api::new(session.clone(), None, None),
        Some(HttpApiOptions {
            read_only: true,
            ..Default::default()
        }),
    );
    let server = tokio::spawn(api.make_http_api_and_run(listener, None));

    let mut commands = BufReader::new(tokio::io::stdin()).lines();
    println!("READY");
    let mut held = Vec::new();
    let mut command = commands.next_line().await?;
    if command.as_deref() == Some("GO") {
        let handle = session
            .add_torrent(
                AddTorrent::from_bytes(bytes),
                Some(AddTorrentOptions {
                    only_files: Some(Vec::new()),
                    initial_peers: Some(vec![seed.into()]),
                    disable_trackers: true,
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .context("missing torrent handle")?;

        // Keep both warmup ranges active during playback.
        if args.len() == 5 {
            for offset in [0, length.saturating_sub(4 * 1024 * 1024)] {
                let mut stream = handle.clone().stream(0).await?;
                stream.seek(SeekFrom::Start(offset)).await?;
                held.push(stream);
            }
        }
        println!("URL http://{addr}/torrents/{}/stream/0", handle.id());
        command = commands.next_line().await?;
    }
    ensure!(
        matches!(command.as_deref(), None | Some("STOP")),
        "expected GO then STOP or EOF"
    );
    println!("BYTES {}", session.stats_snapshot().counters.fetched_bytes);
    drop(held);
    server.abort();
    session.stop().await;
    Ok(())
}
