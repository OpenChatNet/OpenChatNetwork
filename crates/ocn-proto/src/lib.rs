pub mod v1 {
    include!(concat!(env!("OUT_DIR"), "/ocn.v1.rs"));
}

pub mod wire_sign;

#[cfg(test)]
mod sync_tests;
#[cfg(test)]
mod peer_blob_tests;
