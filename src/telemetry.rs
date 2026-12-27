use tracing_appender::non_blocking::WorkerGuard;

pub fn init() -> WorkerGuard {
    let (writer, guard) = tracing_appender::non_blocking(std::io::stdout());
    tracing_subscriber::fmt()
        .with_target(false)
        .with_writer(writer)
        .init();
    guard
}
