//! Round trips and wire values of the peer-blob messages (docs/02).
use prost::Message;

use super::v1::{
    peer_blob_request, peer_blob_response, PeerBlobDoneRequest, PeerBlobDoneResponse,
    PeerBlobGetRequest, PeerBlobGetResponse, PeerBlobHeadRequest, PeerBlobHeadResponse,
    PeerBlobProbeRequest, PeerBlobProbeResponse, PeerBlobRefusal, PeerBlobRequest,
    PeerBlobResponse,
};

#[test]
fn every_request_and_response_round_trips() {
    let hash = vec![0xab; 32];
    let four_gib = 4_u64 * 1024 * 1024 * 1024;
    let requests = [
        PeerBlobRequest {
            request: Some(peer_blob_request::Request::Probe(PeerBlobProbeRequest { plain_size: four_gib })),
        },
        PeerBlobRequest {
            request: Some(peer_blob_request::Request::Head(PeerBlobHeadRequest { cipher_hash: hash.clone() })),
        },
        PeerBlobRequest {
            request: Some(peer_blob_request::Request::Get(PeerBlobGetRequest { cipher_hash: hash.clone(), chunk_index: 16383 })),
        },
        PeerBlobRequest { request: Some(peer_blob_request::Request::Done(PeerBlobDoneRequest { cipher_hash: hash.clone() })) },
    ];
    let responses = [
        PeerBlobResponse {
            response: Some(peer_blob_response::Response::Probe(PeerBlobProbeResponse { ok: false, refusal: 3 })),
        },
        PeerBlobResponse {
            response: Some(peer_blob_response::Response::Head(PeerBlobHeadResponse {
                offered: true,
                chunk_count: 16384,
                cipher_size: four_gib + 16 * 16384,
                chunk_size: 262144,
                refusal: 0,
            })),
        },
        PeerBlobResponse {
            response: Some(peer_blob_response::Response::Get(PeerBlobGetResponse { chunk: vec![7; 262144], refusal: 0 })),
        },
        PeerBlobResponse { response: Some(peer_blob_response::Response::Done(PeerBlobDoneResponse {})) },
    ];
    for (request, response) in requests.into_iter().zip(responses.into_iter()) {
        assert_eq!(PeerBlobRequest::decode(request.encode_to_vec().as_slice()).unwrap(), request);
        assert_eq!(PeerBlobResponse::decode(response.encode_to_vec().as_slice()).unwrap(), response);
    }
}

#[test]
fn the_refusal_values_are_the_ones_the_document_names() {
    assert_eq!(PeerBlobRefusal::Unspecified as i32, 0);
    assert_eq!(PeerBlobRefusal::NotAllowed as i32, 1);
    assert_eq!(PeerBlobRefusal::NotOffered as i32, 2);
    assert_eq!(PeerBlobRefusal::NoSpace as i32, 3);
    assert_eq!(PeerBlobRefusal::Busy as i32, 4);
    assert_eq!(PeerBlobRefusal::Unspecified.as_str_name(), "PEER_BLOB_REFUSAL_UNSPECIFIED");
}

#[test]
fn a_sixteen_thousand_chunk_count_is_not_truncated() {
    let response = PeerBlobHeadResponse { offered: true, chunk_count: 16384, cipher_size: 4_295_098_368, chunk_size: 262144, refusal: 0 };
    let back = PeerBlobHeadResponse::decode(response.encode_to_vec().as_slice()).unwrap();
    assert_eq!(back.chunk_count, 16384);
    assert_eq!(back.cipher_size, 4_295_098_368_u64);
}
