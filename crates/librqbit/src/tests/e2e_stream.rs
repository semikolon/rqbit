use std::{net::SocketAddr, time::Duration};

use anyhow::Context;
use tempfile::TempDir;
use tokio::{io::AsyncReadExt, time::timeout};
use tracing::info;

use crate::{
    create_torrent,
    tests::test_util::{setup_test_logging, TestPeerMetadata},
    AddTorrent, CreateTorrentOptions, Session,
};

use super::test_util::create_default_random_dir_with_torrents;

async fn e2e_stream() -> anyhow::Result<()> {
    setup_test_logging();
    let files = create_default_random_dir_with_torrents(1, 8192, Some("test_e2e_stream"));
    let torrent = create_torrent(
        files.path(),
        CreateTorrentOptions {
            name: None,
            piece_length: Some(1024),
        },
    )
    .await?;

    let orig_content = std::fs::read(files.path().join("0.data")).unwrap();
    let server_session = Session::new_with_opts(
        files.path().into(),
        crate::SessionOptions {
            disable_dht: true,
            peer_id: Some(TestPeerMetadata::good().as_peer_id()),
            persistence: None,
            listen_port_range: Some(16001..16100),
            enable_upnp_port_forwarding: false,
            ..Default::default()
        },
    )
    .await
    .context("error creating server session")?;

    info!("created server session");

    timeout(
        Duration::from_secs(5),
        server_session
            .add_torrent(
                AddTorrent::from_bytes(torrent.as_bytes()?),
                Some(crate::AddTorrentOptions {
                    paused: false,
                    output_folder: Some(files.path().to_str().unwrap().to_owned()),
                    overwrite: true,
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .unwrap()
            .wait_until_completed(),
    )
    .await?
    .context("error adding torrent")?;

    info!("server torrent was completed");

    let peer = SocketAddr::new(
        "127.0.0.1".parse().unwrap(),
        server_session.tcp_listen_port().unwrap(),
    );

    let client_dir = TempDir::with_prefix("test_e2e_stream_client")?;

    let client_session = Session::new_with_opts(
        client_dir.path().into(),
        crate::SessionOptions {
            disable_dht: true,
            persistence: None,
            peer_id: Some(TestPeerMetadata::good().as_peer_id()),
            listen_port_range: None,
            enable_upnp_port_forwarding: false,
            ..Default::default()
        },
    )
    .await?;

    info!("created client session");

    let client_handle = client_session
        .add_torrent(
            AddTorrent::from_bytes(torrent.as_bytes()?),
            Some(crate::AddTorrentOptions {
                paused: false,
                initial_peers: Some(vec![peer]),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .unwrap();

    client_handle.wait_until_initialized().await?;

    info!("client torrent initialized, starting stream");

    let mut stream = client_handle.stream(0)?;
    let mut buf = Vec::<u8>::with_capacity(8192);
    stream.read_to_end(&mut buf).await?;

    if buf != orig_content {
        panic!("contents differ")
    }

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_e2e_stream() -> anyhow::Result<()> {
    timeout(Duration::from_secs(10), e2e_stream()).await?
}

#[derive(Clone, Copy, PartialEq)]
enum SlowPeer {
    Honest,
    /// Passed its own hash check, then its file was overwritten.
    SendsGarbage,
    /// Goes away while it holds pieces of the opening.
    Leaves,
}

const MIB: usize = 1024 * 1024;

/// A peer at a distance: forwards connections to `to` and delivers every byte `delay` later in
/// each direction. Between sessions on one machine a waiting peer costs nothing, so what a peer
/// loses by letting its requests run out shows only here.
async fn far_away(to: SocketAddr, delay: Duration) -> anyhow::Result<SocketAddr> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    tokio::spawn(async move {
        while let Ok((near, _)) = listener.accept().await {
            let Ok(far) = tokio::net::TcpStream::connect(to).await else {
                continue;
            };
            let ((nr, nw), (fr, fw)) = (near.into_split(), far.into_split());
            for (mut from, mut into) in [(nr, fw), (fr, nw)] {
                let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 64 * 1024];
                    while let Ok(n @ 1..) = from.read(&mut buf).await {
                        let due = tokio::time::Instant::now() + delay;
                        if tx.send((due, buf[..n].to_vec())).is_err() {
                            break;
                        }
                    }
                });
                tokio::spawn(async move {
                    while let Some((due, bytes)) = rx.recv().await {
                        tokio::time::sleep_until(due).await;
                        if into.write_all(&bytes).await.is_err() {
                            break;
                        }
                    }
                });
            }
        }
    });
    Ok(addr)
}

/// Seeders of the given speeds, the first of which may misbehave: how long until a reader has
/// the first `opening` bytes, and how many times over was the file fetched?
async fn opening_from(
    speeds: &[u32],
    slow: SlowPeer,
    distance: Duration,
    piece: usize,
    opening_len: usize,
    file: usize,
) -> anyhow::Result<(Duration, f64)> {
    use crate::limits::LimitsConfig;
    use std::num::NonZeroU32;

    let files = create_default_random_dir_with_torrents(1, file, Some("test_slow_peer"));
    let torrent = create_torrent(
        files.path(),
        CreateTorrentOptions {
            name: None,
            piece_length: Some(piece as u32),
        },
    )
    .await?;
    let bytes = torrent.as_bytes()?;
    let orig = std::fs::read(files.path().join("0.data"))?;

    let mut peers = Vec::new();
    let mut seeders = Vec::new();
    let slow_dir = TempDir::with_prefix("test_slow_peer_own_copy")?;
    std::fs::copy(files.path().join("0.data"), slow_dir.path().join("0.data"))?;
    for (i, bps) in speeds.iter().copied().enumerate() {
        let dir = if i == 0 {
            slow_dir.path()
        } else {
            files.path()
        };
        let session = Session::new_with_opts(
            dir.into(),
            crate::SessionOptions {
                disable_dht: true,
                peer_id: Some(TestPeerMetadata::good().as_peer_id()),
                persistence: None,
                listen_port_range: Some(16200..16300),
                enable_upnp_port_forwarding: false,
                ratelimits: LimitsConfig {
                    upload_bps: NonZeroU32::new(bps),
                    download_bps: None,
                },
                ..Default::default()
            },
        )
        .await?;
        session
            .add_torrent(
                AddTorrent::from_bytes(bytes.clone()),
                Some(crate::AddTorrentOptions {
                    output_folder: Some(dir.to_str().unwrap().to_owned()),
                    overwrite: true,
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .unwrap()
            .wait_until_completed()
            .await?;
        if i == 0 && slow == SlowPeer::SendsGarbage {
            use std::io::Write;
            std::fs::OpenOptions::new()
                .write(true)
                .open(dir.join("0.data"))?
                .write_all(&vec![0xAB; orig.len()])?;
        }
        let near = SocketAddr::new(
            "127.0.0.1".parse().unwrap(),
            session.tcp_listen_port().unwrap(),
        );
        peers.push(if distance.is_zero() {
            near
        } else {
            far_away(near, distance / 2).await?
        });
        seeders.push(session);
    }

    let client_dir = TempDir::with_prefix("test_slow_peer_client")?;
    let client = Session::new_with_opts(
        client_dir.path().into(),
        crate::SessionOptions {
            disable_dht: true,
            persistence: None,
            peer_id: Some(TestPeerMetadata::good().as_peer_id()),
            listen_port_range: None,
            enable_upnp_port_forwarding: false,
            ..Default::default()
        },
    )
    .await?;
    let handle = client
        .add_torrent(
            AddTorrent::from_bytes(bytes),
            Some(crate::AddTorrentOptions {
                initial_peers: Some(peers),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .unwrap();
    handle.wait_until_initialized().await?;
    assert_eq!(handle.available_from(0, 0)?, 0, "nothing has been fetched");

    let started = std::time::Instant::now();
    let mut stream = handle.clone().stream(0)?;
    let mut buf = vec![0u8; opening_len];
    if slow == SlowPeer::Leaves {
        let leaving = seeders.remove(0);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(1800)).await;
            leaving.stop().await;
        });
    }
    stream.read_exact(&mut buf).await?;
    let opening = started.elapsed();
    let here = handle.available_from(0, 0)?;
    assert!(
        here >= opening_len as u64,
        "{here} after reading {opening_len}"
    );
    // From the middle of a piece the answer ends at the same place.
    assert_eq!(handle.available_from(0, 1000)?, here - 1000);
    assert!(buf == orig[..opening_len], "opening differs");
    // The rest must still arrive whole.
    let mut rest = Vec::new();
    stream.read_to_end(&mut rest).await?;
    let end = file as u64;
    assert_eq!(handle.available_from(0, 0)?, end);
    assert_eq!(handle.available_from(0, end - 10)?, 10);
    assert_eq!(handle.available_from(0, end)?, 0);
    assert!(handle.available_from(1, 0).is_err());
    assert!(rest == orig[opening_len..], "the rest differs");
    let fetched = handle.stats().live.unwrap().snapshot.fetched_bytes as f64 / file as f64;
    println!(
        "opening after {opening:?}, whole file after {:?}, fetched {fetched:.2} times",
        started.elapsed(),
    );
    drop(seeders);
    Ok((opening, fetched))
}

// The slow seeder needs 21 s for one piece; three fast ones need about 2 s for the opening.
async fn assert_opening_is_quick(slow: SlowPeer) -> anyhow::Result<()> {
    let speeds = [100_000, 3_000_000, 3_000_000, 3_000_000];
    let run = opening_from(&speeds, slow, Duration::ZERO, 2 * MIB, 16 * MIB, 96 * MIB);
    let (opening, _) = timeout(Duration::from_secs(60), run).await??;
    assert!(opening < Duration::from_secs(6), "took {opening:?}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_a_slow_peer_does_not_hold_up_the_opening() -> anyhow::Result<()> {
    assert_opening_is_quick(SlowPeer::Honest).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_a_slow_peer_that_sends_garbage_spoils_nothing() -> anyhow::Result<()> {
    assert_opening_is_quick(SlowPeer::SendsGarbage).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_a_slow_peer_that_leaves_holds_nothing_up() -> anyhow::Result<()> {
    assert_opening_is_quick(SlowPeer::Leaves).await
}

const ROUND_TRIP: Duration = Duration::from_millis(200);

// Every seeder needs 4 s for one piece alone, and a reader can use nothing of a piece before
// all of it is here. Together they need a good second.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_the_first_piece_is_shared_from_the_start() -> anyhow::Result<()> {
    let speeds = [1_000_000; 4];
    let run = opening_from(
        &speeds,
        SlowPeer::Honest,
        ROUND_TRIP,
        4 * MIB,
        MIB,
        32 * MIB,
    );
    let (opening, fetched) = timeout(Duration::from_secs(60), run).await??;
    assert!(opening < Duration::from_millis(2600), "took {opening:?}");
    assert!(fetched < 1.3, "fetched {fetched:.2} times over");
    Ok(())
}

// One seeder in four is fast, as in most real swarms. The slow ones may help it with a piece and
// never hold it back.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_slow_peers_do_not_hold_back_a_fast_one() -> anyhow::Result<()> {
    let speeds = [150_000, 150_000, 4_000_000, 150_000];
    let run = opening_from(
        &speeds,
        SlowPeer::Honest,
        ROUND_TRIP,
        4 * MIB,
        12 * MIB,
        48 * MIB,
    );
    let (opening, fetched) = timeout(Duration::from_secs(60), run).await??;
    assert!(opening < Duration::from_millis(5000), "took {opening:?}");
    assert!(fetched < 1.6, "fetched {fetched:.2} times over");
    Ok(())
}
