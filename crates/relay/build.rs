include!("../../build_info.rs");

fn main() {
    println!("cargo:rerun-if-changed=provisioning/migrations");
    emit_build_info("relay-v");
}
