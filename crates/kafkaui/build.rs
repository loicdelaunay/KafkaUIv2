fn main() {
    println!("cargo:rerun-if-changed=assets/kafkaui.ico");
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("windows") {
        let mut res = winresource::WindowsResource::new();
        res.set_icon("assets/kafkaui.ico")
            .set("ProductName", "KafkaUI")
            .set("FileDescription", "KafkaUI - client Kafka de bureau")
            .set("CompanyName", "KafkaUI")
            .set("LegalCopyright", "MIT")
            .set("OriginalFilename", "kafkaui.exe");
        if let Err(error) = res.compile() {
            println!("cargo:warning=cannot embed Windows resources: {error}");
        }
    }
}
