include!("../../build_info.rs");

fn main() -> Result<(), Box<dyn std::error::Error>> {
    emit_build_info("connector-v");
    println!("cargo:rerun-if-env-changed=REGENERATE_PROTO");
    println!("cargo:rerun-if-changed=mev-protos");
    if std::env::var("REGENERATE_PROTO").is_err() {
        return Ok(());
    }
    tonic_prost_build::configure().out_dir("src/jito_protos/generated").compile_protos(
        &[
            "mev-protos/auth.proto",
            "mev-protos/packet.proto",
            "mev-protos/shared.proto",
            "mev-protos/bundle.proto",
            "mev-protos/block_engine.proto",
        ],
        &["mev-protos"],
    )?;
    Ok(())
}
