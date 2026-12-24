fn main() {
    println!("cargo:rerun-if-changed=assets/albion-rust.ico");
    println!("cargo:rerun-if-changed=assets/albion-rust.rc");

    let target_os = std::env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    if target_os == "windows" {
        let _ = embed_resource::compile("assets/albion-rust.rc", embed_resource::NONE)
            .manifest_optional();
    }
}
