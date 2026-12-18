use linerate::Log;

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    let log = Log::open("target/embedded-demo", 32, 16)?;
    let start = log.head()?;
    let mut writer = log.writer();
    writer.write(b"hello").await?;
    writer.write(b"world!").await?;
    writer.close().await?;

    let mut reader = log.reader(start).await?;
    for _ in 0..2 {
        let record = reader.next().await?;
        println!("{} {}", record.id, String::from_utf8_lossy(record.payload));
    }
    log.close()
}
