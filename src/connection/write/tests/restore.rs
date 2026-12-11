//! The re-subscribe after a reconnect.

use super::*;

/// Ten restore SUBSCRIBEs, together larger than the pipe a broker that stopped reading leaves.
fn blocking_restore() -> Vec<String> {
    (0..10)
        .map(|index| format!("restore/{index}/{}", "x".repeat(500)))
        .collect()
}

/// A restore window of 8 to 16 KiB on a socket that does not drain, as a broker that stopped
/// reading leaves it: `shutdown()` still ends the write task. The SUBSCRIBEs past
/// `FramedWrite`'s 8 KiB boundary must not flush inside the feed, where nothing stops it.
#[tokio::test(start_paused = true)]
async fn shutdown_ends_a_restore_window_past_the_feed_boundary() {
    let (framed, _peer_end) = duplex_framed_write();
    let restore = (0..10)
        .map(|index| format!("restore/{index}/{}", "x".repeat(1400)))
        .collect();
    let harness = spawn_write_task(
        framed,
        WriteSessionOverrides {
            restore,
            ..WriteSessionOverrides::default()
        },
    );
    tokio::time::sleep(Duration::from_millis(50)).await;
    harness.shutdown_notify.cancel();
    let outcome = timeout(Duration::from_secs(5), harness.join)
        .await
        .expect("the write task ends")
        .expect("join");
    assert_eq!(outcome, WriteOutcome::Shutdown);
}

/// The restore SUBSCRIBE waits behind a backlog that takes longer than `ack_timeout` to leave
/// a slow uplink: its SUBACK deadline counts from when it left, so the SUBACK that follows
/// in time completes the restore instead of the connection ending over a missing answer.
#[tokio::test(start_paused = true)]
async fn a_restore_slow_to_leave_gets_its_whole_ack_timeout() {
    use crate::codec::{DecodedFrame, Packet};
    use tokio_util::codec::Decoder;

    let written = Arc::new(std::sync::Mutex::new(Vec::new()));
    let writer = OpensLater {
        open_at: Box::pin(tokio::time::sleep(Duration::from_secs(10))),
        written: Arc::clone(&written),
    };
    let mut framed = FramedWrite::new(writer, V5Codec::with_max_packet_size(0));
    framed.write_buffer_mut().extend_from_slice(&[0xC0, 0x00]); // a PINGREQ not yet written
    let (ready_tx, mut ready_rx) = oneshot::channel();
    let harness = spawn_write_task(
        framed,
        WriteSessionOverrides {
            restore: vec!["restore/a".to_owned()],
            restore_ready: Some(ready_tx),
            ack_timeout: Duration::from_secs(5),
            ..WriteSessionOverrides::default()
        },
    );
    tokio::time::sleep(Duration::from_millis(10_500)).await;
    assert!(
        !harness.join.is_finished(),
        "the connection ended before the broker could answer"
    );
    let mut codec = V5Codec::with_max_packet_size(0);
    let mut bytes = BytesMut::from(&written.lock().expect("written")[..]);
    let mut subscribe_id = None;
    while let Ok(Some((frame, _))) = codec.decode(&mut bytes) {
        if let DecodedFrame::Control(Packet::Subscribe(subscribe)) = frame {
            subscribe_id = Some(subscribe.packet_id);
        }
    }
    harness
        .control_tx
        .try_send(subscribe_ack(subscribe_id.expect("the restore SUBSCRIBE went out")))
        .expect("suback");
    timeout(Duration::from_secs(1), &mut ready_rx)
        .await
        .expect("Connected after the SUBACK")
        .expect("ready");
    harness.cancel.cancel();
}

/// `shutdown()` while the restore SUBSCRIBEs wait for a full socket: once the broker reads
/// again it gets them and one Normal DISCONNECT, the last packet; `Connected` never fires.
#[tokio::test(start_paused = true)]
async fn shutdown_while_the_restore_waits_for_the_socket_sends_one_disconnect_last() {
    use crate::codec::{DecodedFrame, Packet};

    let (framed, peer_end) = duplex_framed_write();
    let (ready_tx, mut ready_rx) = oneshot::channel();
    let harness = spawn_write_task(
        framed,
        WriteSessionOverrides {
            restore: blocking_restore(),
            restore_ready: Some(ready_tx),
            ..WriteSessionOverrides::default()
        },
    );
    tokio::time::sleep(Duration::from_millis(50)).await;
    harness.shutdown_notify.cancel();
    tokio::time::sleep(Duration::from_millis(50)).await;

    let mut peer = FramedRead::new(peer_end, V5Codec::with_max_packet_size(0));
    let mut frames = Vec::new();
    while let Ok(Some(Ok((frame, _)))) = timeout(Duration::from_secs(3), peer.next()).await {
        frames.push(match frame {
            DecodedFrame::Control(Packet::Disconnect(d)) => format!("DISCONNECT({:?})", d.reason_code),
            DecodedFrame::Control(other) => format!("{:?}", other.packet_type()),
            DecodedFrame::Publish(_) => "PUBLISH".to_owned(),
        });
    }
    let disconnects: Vec<_> = frames.iter().filter(|f| f.starts_with("DISCONNECT")).collect();
    assert_eq!(disconnects, ["DISCONNECT(NormalDisconnection)"], "{frames:?}");
    assert_eq!(
        frames.last().map(String::as_str),
        Some("DISCONNECT(NormalDisconnection)")
    );
    assert!(frames.len() > 1, "the restore SUBSCRIBEs went out first: {frames:?}");
    let outcome = timeout(Duration::from_secs(3), harness.join)
        .await
        .expect("write task ends")
        .expect("join");
    assert_eq!(outcome, WriteOutcome::Shutdown);
    assert!(
        ready_rx.try_recv().is_err(),
        "no Connected for a restore never answered"
    );
}

/// A broker that stops reading while the restore SUBSCRIBEs wait for the socket: the write
/// stall ends the connection as unresponsive, and `Connected` never fires.
#[tokio::test(start_paused = true)]
async fn a_restore_stuck_on_a_full_socket_ends_the_connection() {
    let (framed, _peer_end) = duplex_framed_write();
    let (ready_tx, mut ready_rx) = oneshot::channel();
    let harness = spawn_write_task(
        framed,
        WriteSessionOverrides {
            restore: blocking_restore(),
            restore_ready: Some(ready_tx),
            keep_alive: Duration::from_millis(200),
            ..WriteSessionOverrides::default()
        },
    );
    let outcome = timeout(Duration::from_secs(3), harness.join)
        .await
        .expect("write task ends")
        .expect("join");
    assert!(
        matches!(
            outcome,
            WriteOutcome::Transport(TransportError::Unresponsive {
                awaited: crate::error::Awaited::WriteProgress,
                ..
            })
        ),
        "{outcome:?}"
    );
    assert!(
        ready_rx.try_recv().is_err(),
        "no Connected for a restore never answered"
    );
}
