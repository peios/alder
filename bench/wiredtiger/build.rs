//! Compile the C shim and link WiredTiger statically from ALDER_WT_PREFIX,
//! for example an extracted Ubuntu package tree ending in `/usr`.
use std::path::Path;

fn main() {
    println!("cargo:rerun-if-env-changed=ALDER_WT_PREFIX");
    println!("cargo:rerun-if-changed=src/shim.c");
    let prefix = std::env::var("ALDER_WT_PREFIX")
        .expect("set ALDER_WT_PREFIX to a WiredTiger 3.2 prefix containing include/ and lib/");
    let prefix = Path::new(&prefix);
    let include = prefix.join("include");
    assert!(
        include.join("wiredtiger.h").is_file(),
        "no wiredtiger.h under {include:?}"
    );
    let lib = ["lib/x86_64-linux-gnu", "lib"]
        .iter()
        .map(|d| prefix.join(d))
        .find(|d| d.join("libwiredtiger.a").is_file())
        .expect("no libwiredtiger.a under the prefix");
    cc::Build::new()
        .file("src/shim.c")
        .include(&include)
        .warnings_into_errors(true)
        .compile("alder_wt_shim");
    println!("cargo:rustc-link-search=native={}", lib.display());
    println!("cargo:rustc-link-lib=static=wiredtiger");
    for system in ["pthread", "dl", "m"] {
        println!("cargo:rustc-link-lib=dylib={system}");
    }
}
