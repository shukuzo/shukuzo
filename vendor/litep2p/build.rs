fn main() {
    println!("cargo::rustc-check-cfg=cfg(feature, values(\"quic\", \"webrtc\", \"fuzz\"))");
    let mut config = prost_build::Config::new();
    // Configure Prost to add #[derive(Serialize, Deserialize)] to all generated structs
    config.type_attribute(
        ".",
        "#[cfg_attr(feature = \"fuzz\", derive(serde::Serialize, serde::Deserialize))]",
    );
    config
        .compile_protos(
            &[
                "src/schema/keys.proto",
                "src/schema/noise.proto",
                "src/protocol/libp2p/schema/identify.proto",
                "src/protocol/libp2p/schema/kademlia.proto",
                "src/protocol/libp2p/schema/bitswap.proto",
            ],
            &["src"],
        )
        .unwrap();
}
