fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto/database_v1.proto");
    let output = std::path::PathBuf::from(std::env::var_os("OUT_DIR").unwrap());
    prost_build::Config::new()
        .file_descriptor_set_path(output.join("database.v1.bin"))
        .protoc_executable(protoc_bin_vendored::protoc_bin_path()?)
        .compile_protos(&["proto/database_v1.proto"], &["proto"])?;
    Ok(())
}
