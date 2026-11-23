//! Composed cross-restart ratchet test (4.1 leftover, spec §2.4).
//! A sends msg 1 -> snapshot::serialize -> ClientStore snapshot row ->
//! reopen ClientStore -> restore -> MlsGroup::load -> send msg 2 ->
//! peer B decrypts both in order. Proves the sender ratchet never
//! regresses across a disk restart.

use ocn_client::store::{ClientStore, MlsConversationRecord, MlsConversationStatus};
use ocn_core::identity::{DeviceIdentity, RootIdentity};
use ocn_core::mls::provider::MlsProvider;
use ocn_core::mls::signer::OcnSigner;
use openmls::prelude::*;
use openmls::prelude::tls_codec::Deserialize as _;

const SUITE: Ciphersuite = Ciphersuite::MLS_128_DHKEMX25519_AES128GCM_SHA256_Ed25519;

fn fixture(user: u8, device: u8) -> (MlsProvider, OcnSigner<'static>, CredentialWithKey) {
    let provider = MlsProvider::new();
    let device: &'static DeviceIdentity =
        Box::leak(Box::new(DeviceIdentity::from_secret([device; 32])));
    let signer = OcnSigner::new(device);
    let user_id = RootIdentity::from_secret([user; 32]).user_id();
    let credential = OcnSigner::credential(&user_id, device);
    (provider, signer, credential)
}

#[test]
fn restart_between_messages_keeps_ratchet_advancing() {
    let (pa, sa, ca) = fixture(1, 1);
    let (pb, sb, cb) = fixture(2, 2);
    let group_id = [7u8; 32];

    // A creates the group and invites B (probe-verified add_members flow).
    let mut group_a = MlsGroup::builder()
        .with_group_id(GroupId::from_slice(&group_id))
        .with_wire_format_policy(MIXED_CIPHERTEXT_WIRE_FORMAT_POLICY)
        .build(&pa, &sa, ca.clone())
        .expect("group creation");
    let bundle_b = KeyPackage::builder()
        .build(SUITE, &pb, &sb, cb.clone())
        .expect("B key package");
    let (_commit, welcome, _) = group_a
        .add_members(&pa, &sa, &[bundle_b.key_package().clone()])
        .expect("add B");
    group_a.merge_pending_commit(&pa).expect("A merges add commit");

    let tree = group_a.export_ratchet_tree();
    let welcome_bytes = welcome.to_bytes().expect("welcome bytes");
    let mut cur = welcome_bytes.as_slice();
    let welcome = match MlsMessageIn::tls_deserialize(&mut cur).expect("welcome parses").extract() {
        MlsMessageBodyIn::Welcome(w) => w,
        other => panic!("expected welcome, got {other:?}"),
    };
    let mut group_b = StagedWelcome::new_from_welcome(
        &pb,
        &MlsGroupJoinConfig::builder()
            .wire_format_policy(MIXED_CIPHERTEXT_WIRE_FORMAT_POLICY)
            .build(),
        welcome,
        Some(tree.into()),
    )
    .expect("B stages welcome")
    .into_group(&pb)
    .expect("B joins");

    // msg 1: A sends, B decrypts.
    let msg1 = group_a
        .create_message(&pa, &sa, b"msg-1")
        .expect("msg 1")
        .to_bytes()
        .expect("msg 1 bytes");

    // A's state crosses a disk restart via the 4.1 snapshot machinery.
    let dir = tempfile::tempdir().expect("tempdir");
    let mut store = ClientStore::open(&dir.path().join("client.db")).expect("store opens");
    let record = MlsConversationRecord {
        group_id: group_id.to_vec(),
        route_id: vec![1u8; 32],
        group_route_key: vec![2u8; 32],
        current_epoch: group_a.epoch().as_u64(),
        applied_commit_id: None,
        status: MlsConversationStatus::Active,
        created_at_ms: 1,
        route_id_old: Vec::new(),
        route_ticket_new: None,
        transition_deadline_ms: 0,
        last_ticket: None,
    };
    store.mls_upsert_conversation(&record).expect("conversation row");
    store
        .mls_store_epoch_snapshot(
            &group_id,
            group_a.epoch().as_u64(),
            &ocn_core::mls::snapshot::serialize(pa.storage()),
            1,
        )
        .expect("snapshot row");
    drop(store);
    drop(group_a);
    let store = ClientStore::open(&dir.path().join("client.db")).expect("reopened store");
    let (_epoch, bytes) = store
        .mls_load_latest_snapshot(&group_id)
        .expect("snapshot read")
        .expect("snapshot exists");
    let provider_a = MlsProvider::from_storage(
        ocn_core::mls::snapshot::restore(&bytes).expect("snapshot restores"),
    );
    let mut group_a = MlsGroup::load(provider_a.storage(), &GroupId::from_slice(&group_id))
        .expect("load ok")
        .expect("group loads from restored snapshot");

    // msg 2 after restart: the ratchet must continue, not restart.
    let msg2 = group_a
        .create_message(&pa, &sa, b"msg-2")
        .expect("msg 2 after restart")
        .to_bytes()
        .expect("msg 2 bytes");

    // B decrypts both, in order — proof the sender ratchet did not regress.
    for (bytes, expected) in [(msg1, &b"msg-1"[..]), (msg2, &b"msg-2"[..])] {
        let mut cur = bytes.as_slice();
        let pm = MlsMessageIn::tls_deserialize(&mut cur)
            .expect("peer message parses")
            .try_into_protocol_message()
            .expect("peer message to protocol message");
        let processed = group_b.process_message(&pb, pm).expect("B decrypts");
        match processed.into_content() {
            ProcessedMessageContent::ApplicationMessage(app) => {
                assert_eq!(app.into_bytes(), expected);
            }
            other => panic!("expected application message, got {other:?}"),
        }
    }
}
