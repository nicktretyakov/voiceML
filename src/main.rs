mod voip_integration;
mod speech_recognition;
mod nlp;
mod user_management;
mod iot_integration;
mod utils;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    utils::init_logger();
    log::info!("VUI Project started.");

    // Пример использования модулей
    voip_integration::start_sip_client().await?;
    speech_recognition::recognize_audio("path/to/audio.wav").await?;
    nlp::analyze_text("Hello, how are you?").await?;
    user_management::authenticate_user_by_voice("user_id").await?;
    iot_integration::connect_to_mqtt_broker().await?;

    log::info!("VUI Project finished.");
    Ok(())
}
