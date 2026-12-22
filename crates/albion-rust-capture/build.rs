// Workaround for rust-lang/rust#165915: since Rust 1.100, `std`'s Windows
// `WaitOnAddress`/`WakeByAddress*` bindings resolve through whichever import
// library lists `__imp_WaitOnAddress` first. `windows_x86_64_msvc` 0.36.1 (pulled
// in transitively by `pcap` 2.5.0) lists it under `vertdll.dll` (the VBS enclave
// runtime), so the binary imports from there and faults with `0xC0000005` the
// first time a thread parks. Linking the SDK's `synchronization.lib` (which
// exports the same symbol against `api-ms-win-core-synch-l1-2-0.dll`) makes the
// linker resolve the symbol from the correct import library instead.
//
// Only emitted when the `live` feature pulls in `pcap` on Windows; other targets
// and feature sets are untouched.
fn main() {
    println!("cargo:rerun-if-changed=build.rs");

    let target_os = std::env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    let live = std::env::var_os("CARGO_FEATURE_LIVE").is_some();
    if target_os == "windows" && live {
        println!("cargo:rustc-link-lib=synchronization");
    }
}
