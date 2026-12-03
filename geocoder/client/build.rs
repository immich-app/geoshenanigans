fn main() {
    #[cfg(feature = "patch")]
    {
        for dir in ["../builder/tools", "../builder/src", "src/patch_entry.cpp"] {
            println!("cargo:rerun-if-changed={dir}");
        }
        cc::Build::new()
            .cpp(true)
            .std("c++17")
            .flag("-ffp-contract=off")
            .define("_FILE_OFFSET_BITS", "64")
            .include("../builder/tools")
            .include("../builder/src")
            .include(std::env::var_os("DEP_ZSTD_INCLUDE").expect("zstd-sys headers"))
            .file("src/patch_entry.cpp")
            .compile("geocoder_patch");
    }
}
