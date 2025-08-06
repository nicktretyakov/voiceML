use rumqttc::{Client, MqttOptions, QoS, Event, Packet};
use tokio::time::{self, Duration};
use log::{info, error};

pub async fn connect_to_mqtt_broker() -> Result<(), Box<dyn std::error::Error>> {
    info!("Connecting to MQTT broker...");
    let mut mqtt_options = MqttOptions::new("vui_client", "localhost", 1883);
    mqtt_options.set_keep_alive(Duration::from_secs(5));

    let (client, mut eventloop) = Client::new(mqtt_options, 10);

    tokio::spawn(async move {
        for i in 0..5 {
            let topic = "vui/status";
            let payload = format!("Hello from VUI! Message {}", i);
            if let Err(e) = client.publish(topic, QoS::AtLeastOnce, false, payload).await {
                error!("Failed to publish message: {:?}", e);
            }
            time::sleep(Duration::from_secs(1)).await;
        }
    });

    while let Ok(notification) = eventloop.poll().await {
        match notification {
            Event::Incoming(Packet::ConnAck(_)) => info!("Connected to MQTT broker!"),
            Event::Incoming(Packet::Publish(p)) => {
                info!("Received message on topic '{}': {}", p.topic, String::from_utf8_lossy(&p.payload));
            },
            Event::Outgoing(Packet::Publish(_)) => {}, // Ignore outgoing publish acks
            _ => info!("MQTT Event: {:?}", notification),
        }
    }

    info!("MQTT connection closed.");
    Ok(())
}
