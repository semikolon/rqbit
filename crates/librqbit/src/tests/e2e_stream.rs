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

/// One slow seeder among fast ones: how long until a reader has the first 16 MiB?
async fn opening_with_a_slow_peer(slow: SlowPeer) -> anyhow::Result<Duration> {
    use crate::limits::LimitsConfig;
    use std::num::NonZeroU32;

    const PIECE: u32 = 2 * 1024 * 1024;
    const OPENING: usize = 16 * 1024 * 1024;
    let files =
        create_default_random_dir_with_torrents(1, 96 * 1024 * 1024, Some("test_slow_peer"));
    let torrent = create_torrent(
        files.path(),
        CreateTorrentOptions {
            name: None,
            piece_length: Some(PIECE),
        },
    )
    .await?;
    let bytes = torrent.as_bytes()?;
    let orig = std::fs::read(files.path().join("0.data"))?;

    let mut peers = Vec::new();
    let mut seeders = Vec::new();
    let slow_dir = TempDir::with_prefix("test_slow_peer_own_copy")?;
    std::fs::copy(files.path().join("0.data"), slow_dir.path().join("0.data"))?;
    for bps in [100_000u32, 3_000_000, 3_000_000, 3_000_000] {
        let dir = if bps == 100_000 {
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
        if bps == 100_000 && slow == SlowPeer::SendsGarbage {
            use std::io::Write;
            std::fs::OpenOptions::new()
                .write(true)
                .open(dir.join("0.data"))?
                .write_all(&vec![0xAB; orig.len()])?;
        }
        peers.push(SocketAddr::new(
            "127.0.0.1".parse().unwrap(),
            session.tcp_listen_port().unwrap(),
        ));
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

    let started = std::time::Instant::now();
    let mut stream = handle.clone().stream(0)?;
    let mut buf = vec![0u8; OPENING];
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
    assert!(here >= OPENING as u64, "{here} after reading {OPENING}");
    // From the middle of a piece the answer ends at the same place.
    assert!(handle.available_from(0, 1000)? >= here - 1000);
    assert!(buf == orig[..OPENING], "opening differs");
    // The rest must still arrive whole.
    let mut rest = Vec::new();
    stream.read_to_end(&mut rest).await?;
    let end = orig.len() as u64;
    assert_eq!(handle.available_from(0, 0)?, end);
    assert_eq!(handle.available_from(0, end - 10)?, 10);
    assert_eq!(handle.available_from(0, end)?, 0);
    assert!(handle.available_from(1, 0).is_err());
    assert!(rest == orig[OPENING..], "the rest differs");
    println!(
        "opening after {opening:?}, whole file after {:?}, fetched {:.1} MiB",
        started.elapsed(),
        handle.stats().live.unwrap().snapshot.fetched_bytes as f64 / 1048576.
    );
    drop(seeders);
    Ok(opening)
}

// The slow seeder needs 21 s for one piece; three fast ones need about 2 s for the opening.
async fn assert_opening_is_quick(slow: SlowPeer) -> anyhow::Result<()> {
    let opening = timeout(Duration::from_secs(60), opening_with_a_slow_peer(slow)).await??;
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
