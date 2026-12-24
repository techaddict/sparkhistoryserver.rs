fn main() {
    println!("cargo:rerun-if-changed=proto/history.proto");
    let files =
        protox::compile(["proto/history.proto"], ["proto"]).expect("history.proto is valid");
    prost_build::compile_fds(files).expect("generate Rust types");
}
