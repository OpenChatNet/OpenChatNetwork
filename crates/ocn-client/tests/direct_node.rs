//! LAN direct transfer at the node layer (spec 2026-12-12 §5): two clients
//! on loopback, addresses injected, no mDNS.
use std::time::Duration;

use libp2p::Multiaddr;
use ocn_client::direct::{DirectInbound, DirectView, PeerBlobInbound};
use ocn_client::{spawn, ClientConfig, ClientError, ClientHandle};
use ocn_proto::v1::{
    peer_blob_request, peer_blob_response, PeerBlobProbeRequest, PeerBlobProbeResponse,
    PeerBlobRequest, PeerBlobResponse,
};
use prost::Message;

fn config(secret: u8) -> ClientConfig {
    ClientConfig { secret: [secret; 32], bootstrap: Vec::new(), mdns: false }
}

fn loopback() -> Multiaddr {
    "/ip4/127.0.0.1/tcp/0".parse().expect("a valid multiaddr")
}

/// `NewListenAddr` reaches the view through the actor's poll loop, so a
/// read right after the switch may still be empty: poll until it is not.
async fn wait_listen_addr(handle: &ClientHandle) -> DirectView {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let view = handle.direct_view().await.unwrap();
        if !view.listen_addrs.is_empty() {
            return view;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "no direct listen address arrived within 10 s"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// A client with LAN direct transfer on, listening on loopback. It answers
/// its first request — a probe — with `ok` from a task of its own, the way
/// the chat service does it.
async fn direct_client(secret: u8) -> (ClientHandle, Multiaddr, tokio::task::JoinHandle<()>) {
    let mut handle = spawn(config(secret)).await.unwrap();
    handle.set_direct_listening(true, &[loopback()]).await.unwrap();
    let addr = wait_listen_addr(&handle).await.listen_addrs[0].clone();
    let sender = handle.sender();
    let mut inbound = handle.take_direct_inbound().expect("handed out once");
    let answerer = tokio::spawn(async move {
        match inbound.recv().await {
            Some(DirectInbound::Request(PeerBlobInbound { id, request, .. })) => {
                let answer = PeerBlobProbeResponse { ok: true, refusal: 0 };
                let response = match request.request {
                    Some(peer_blob_request::Request::Probe(_)) => PeerBlobResponse {
                        response: Some(peer_blob_response::Response::Probe(answer)),
                    },
                    _ => return,
                };
                sender
                    .peer_blob_respond(id, response.encode_to_vec())
                    .await
                    .expect("the request is still parked");
            }
            other => panic!("expected one request, got {other:?}"),
        }
    });
    (handle, addr, answerer)
}

#[tokio::test]
async fn an_inbound_request_reaches_the_upper_layer_and_its_answer_returns() {
    let (server, addr, answerer) = direct_client(2).await;
    let asker = spawn(config(1)).await.unwrap();
    asker.set_direct(true).await.unwrap();
    let peer = server.peer_id();
    asker.add_direct_peer(peer, addr).await.unwrap();
    asker.direct_connect(peer).await.unwrap();

    let ask = PeerBlobRequest {
        request: Some(peer_blob_request::Request::Probe(PeerBlobProbeRequest {
            plain_size: 30 * 1024 * 1024,
        })),
    };
    let back = asker.peer_blob_rpc(peer, ask.encode_to_vec()).await.unwrap();
    let back = PeerBlobResponse::decode(back.as_slice()).unwrap();
    assert_eq!(
        back.response,
        Some(peer_blob_response::Response::Probe(PeerBlobProbeResponse { ok: true, refusal: 0 }))
    );
    answerer.await.unwrap();
}

#[tokio::test]
async fn turning_direct_off_removes_the_listeners_and_refuses_the_rpc() {
    let handle = spawn(config(3)).await.unwrap();
    handle.set_direct_listening(true, &[loopback()]).await.unwrap();
    let view = wait_listen_addr(&handle).await;
    assert!(view.enabled);
    assert_eq!(view.listen_addrs.len(), 1);

    handle.set_direct(false).await.unwrap();
    let view = handle.direct_view().await.unwrap();
    assert!(!view.enabled);
    assert!(view.listen_addrs.is_empty());
    let anyone = libp2p::identity::Keypair::generate_ed25519().public().to_peer_id();
    assert!(matches!(
        handle.peer_blob_rpc(anyone, Vec::new()).await,
        Err(ClientError::DirectDisabled)
    ));
}

#[tokio::test]
async fn turning_direct_off_disconnects_the_peers_connected_for_a_pull() {
    let (server, addr, _answerer) = direct_client(6).await;
    let asker = spawn(config(7)).await.unwrap();
    asker.set_direct_listening(true, &[loopback()]).await.unwrap();
    let peer = server.peer_id();
    asker.add_direct_peer(peer, addr).await.unwrap();
    asker.direct_connect(peer).await.unwrap();
    assert!(asker.is_connected(peer).await.unwrap());

    asker.set_direct(false).await.unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if !asker.is_connected(peer).await.unwrap() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the direct connection outlived the switch-off"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(!asker.is_connected(peer).await.unwrap());
}

#[tokio::test]
async fn only_lan_addresses_are_kept_for_a_direct_peer() {
    let handle = spawn(config(4)).await.unwrap();
    let anyone = libp2p::identity::Keypair::generate_ed25519().public().to_peer_id();
    let public: Multiaddr = "/ip4/8.8.8.8/tcp/4001".parse().unwrap();
    assert!(matches!(handle.add_direct_peer(anyone, public).await, Err(ClientError::Direct(_))));
    let lan: Multiaddr = "/ip4/192.168.1.5/udp/4001/quic-v1".parse().unwrap();
    handle.add_direct_peer(anyone, lan.clone()).await.unwrap();
    assert_eq!(handle.direct_view().await.unwrap().peers, vec![(anyone, vec![lan])]);
}

#[tokio::test]
async fn a_listener_that_cannot_bind_leaves_direct_off() {
    let handle = spawn(config(5)).await.unwrap();
    // Not an address of this host: the bind fails.
    let unbindable: Multiaddr = "/ip4/203.0.113.7/tcp/0".parse().unwrap();
    assert!(matches!(
        handle.set_direct_listening(true, &[unbindable]).await,
        Err(ClientError::Direct(_))
    ));
    let view = handle.direct_view().await.unwrap();
    assert!(!view.enabled);
    assert!(view.listen_addrs.is_empty());
}
