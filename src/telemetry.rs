pub fn init() {
    tracing_subscriber::fmt().with_target(false).init();
}
