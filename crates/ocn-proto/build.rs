fn main() -> Result<(), Box<dyn std::error::Error>> {
    std::env::set_var("PROTOC", protoc_bin_vendored::protoc_bin_path()?);

    let files = ["common", "identity", "discovery", "group", "message", "sync", "blob", "peer_blob"]
        .map(|name| format!("../../proto/ocn/v1/{name}.proto"));

    for file in &files {
        println!("cargo:rerun-if-changed={file}");
    }

    prost_build::Config::new().compile_protos(&files, &["../../proto"])?;
    Ok(())
}
