use anyhow::{Error, anyhow};
use axum::Router;
use axum::http::StatusCode;
use axum::response::Sse;
use axum::response::sse::Event;
use axum::routing::get;
use btleplug::api::{Central, Manager as _, Peripheral as _, ScanFilter};
use btleplug::platform::{Manager, Peripheral};
use futures::StreamExt;
use std::convert::Infallible;
use std::time::Duration;
use tokio::sync::broadcast;
use tokio::task::JoinHandle;
use tokio::time::sleep;
use tokio_stream::wrappers::BroadcastStream;
use uuid::Uuid;

const HR_CHAR_UUID: Uuid = Uuid::from_u128(0x00002A37_0000_1000_8000_00805f9b34fb);

#[tokio::main]
async fn main() {
    let app: Router = Router::new().route("/start_broadcast", get(start_broadcast));

    let listener = tokio::net::TcpListener::bind("0.0.0.0:8082").await.unwrap();
    axum::serve(listener, app).await.unwrap();
}

async fn start_broadcast()
-> Result<Sse<impl tokio_stream::Stream<Item = Result<Event, Infallible>>>, (StatusCode, String)> {
    let (bc_tx, _) = broadcast::channel::<Option<u16>>(100);

    let bc_rx = bc_tx.subscribe();

    let _hr_handle = stream_hr(bc_tx).await.map_err(|e| {
        eprintln!("Failed to start HR monitoring {e}");
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "Failed to start HR monitoring".to_string(),
        )
    })?;

    let stream = BroadcastStream::new(bc_rx).map(|result| match result {
        Ok(data) => Ok(Event::default()
            .json_data(data)
            .unwrap_or_else(|_| Event::default().data("error"))),
        Err(_) => Ok(Event::default().data("stream ended")),
    });

    Ok(Sse::new(stream).keep_alive(axum::response::sse::KeepAlive::default()))
}

pub async fn stream_hr(tx: broadcast::Sender<Option<u16>>) -> Result<JoinHandle<()>, Error> {
    let manager = Manager::new().await?;
    let adapter_list = manager.adapters().await?;
    let adapter = adapter_list
        .into_iter()
        .next()
        .ok_or(anyhow!("There was an error getting the BLE adapters"))?;

    println!("Starting scan for BLE devices");
    adapter.start_scan(ScanFilter::default()).await?;

    // Wait for device to be found
    sleep(Duration::from_secs(5)).await;

    let peripherals = adapter.peripherals().await?;
    let mut hr_device: Option<Peripheral> = None;

    for p in &peripherals {
        if let Some(props) = p.properties().await? {
            let name = props.local_name.unwrap_or_default();
            if name.contains("Instinct") {
                println!("Found HR device: {name}");
                hr_device = Some(p.clone());
                break;
            }
        }
    }

    let device = hr_device.ok_or(anyhow!("No heart rate device found"))?;
    adapter.stop_scan().await?;

    device.connect().await?;
    device.discover_services().await?;

    let chars = device.characteristics();
    let hr_char = chars
        .iter()
        .find(|c| c.uuid == HR_CHAR_UUID)
        .ok_or(anyhow!("HR characteristic not found"))?;

    device.subscribe(hr_char).await?;

    println!("Subscribed to heart rate notifications.\n");

    let hr_char = hr_char.clone();
    let handle = tokio::spawn(async move {
        let mut stream = match device.notifications().await {
            Ok(s) => s,
            Err(e) => {
                eprintln!("Failed to get notification stream: {e}");
                return;
            }
        };

        loop {
            match stream.next().await {
                Some(notification) if notification.uuid == HR_CHAR_UUID => {
                    let bpm = parse_heart_rate(&notification.value);
                    if tx.send(Some(bpm)).is_err() {
                        break;
                    }
                }
                Some(_) => {}  // different characteristic, ignore
                None => break, // stream ended (device disconnected)
            }
        }

        println!("All receivers dropped, cleaning up BLE connection");
        match device.unsubscribe(&hr_char).await {
            Ok(()) => println!("Unsubscribed from heart rate notifications"),
            Err(e) => eprintln!("Failed to unsubscribe: {e}"),
        }
        match device.disconnect().await {
            Ok(()) => println!("Disconnected from device"),
            Err(e) => eprintln!("Failed to disconnect: {e}"),
        }
    });

    Ok(handle)
}

fn parse_heart_rate(data: &[u8]) -> u16 {
    if data.is_empty() {
        return 0;
    }
    // Bit 0 of flags: 0 = u8 format, 1 = u16 format
    if data[0] & 0x01 == 0 {
        data.get(1).copied().unwrap_or(0) as u16
    } else {
        u16::from_le_bytes([
            data.get(1).copied().unwrap_or(0),
            data.get(2).copied().unwrap_or(0),
        ])
    }
}
