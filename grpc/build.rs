use prost::Message;
use tonic_prost_build::FileDescriptorSet;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let schema = FileDescriptorSet::decode(database_protocol::FILE_DESCRIPTOR_SET)?;
    tonic_prost_build::configure()
        .build_transport(false)
        .extern_path(".database.v1", "::database_protocol::v1")
        .codec_path("crate::codec::DatabaseCodec")
        .compile_fds(schema)?;
    Ok(())
}
