use log::LevelFilter;
use env_logger::Builder;
use std::io::Write;

pub fn init_logger() {
    Builder::new()
        .format(|buf, record| {
            writeln!(
                buf,
                "{} [{}] - {}",
                chrono::Local::now().format("%Y-%m-%d %H:%M:%S"),
                record.level(),
                record.args()
            )
        })
        .filter(None, LevelFilter::Info)
        .init();
    log::info!("Logger initialized.");
}

pub fn handle_error<E: std::error::Error>(error: E) {
    log::error!("An error occurred: {}", error);
    // In a real application, you might want to send this error to a monitoring system
}
