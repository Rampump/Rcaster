fn main() {
    println!("cargo:rerun-if-changed=../../proto/admission_coordinator.proto");
    // 优先使用调用方显式提供的 protoc；否则回退到随 crate 分发的预编译二进制，
    // 这样在未安装系统 protoc 的机器（CI、开发机、离线环境）上也能完成构建。
    if std::env::var_os("PROTOC").is_none() {
        let protoc = protoc_bin_vendored::protoc_bin_path()
            .expect("vendored protoc binary is available for this platform");
        // SAFETY: build script 是单线程的，且此处发生在任何依赖线程启动之前。
        unsafe { std::env::set_var("PROTOC", protoc) };
    }
    tonic_prost_build::configure()
        .build_client(true)
        .build_server(true)
        .compile_protos(
            &["../../proto/admission_coordinator.proto"],
            &["../../proto"],
        )
        .expect("compile admission coordinator protobuf");
}
