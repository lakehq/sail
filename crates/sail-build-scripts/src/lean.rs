// SPDX-License-Identifier: Apache-2.0

/// Configures the custom `lean` `cfg` flag when extracting Rust code for Lean verification.
///
/// Registers `cfg(lean)` with `rustc` and enables it whenever the extraction toolchain sets
/// `hax_backend_lean` (either on the host build script or via target `RUSTFLAGS`) or when
/// `cfg(lean)` is explicitly supplied.
pub fn configure_lean_cfg() {
    println!("cargo::rustc-check-cfg=cfg(lean)");
    if cfg!(hax_backend_lean)
        || std::env::var_os("CARGO_CFG_HAX_BACKEND_LEAN").is_some()
        || std::env::var_os("CARGO_CFG_LEAN").is_some()
    {
        println!("cargo::rustc-cfg=lean");
    }
}
