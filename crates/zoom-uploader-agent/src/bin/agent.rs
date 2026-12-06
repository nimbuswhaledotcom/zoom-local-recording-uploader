use zoom_recording_core::discovery::{discover_recordings, DiscoveryConfig};
use zoom_uploader_agent::{run_agent_once, UploadRequest};

#[tokio::main]
async fn main() {
    let argument = std::env::args().nth(1);
    let Some(path) = argument else {
        let json = match discover_recordings(&DiscoveryConfig::default()) {
            Ok(value) => value,
            Err(error) => {
                eprintln!("discovery failed: {error}");
                std::process::exit(1);
            }
        };
        println!(
            "{}",
            serde_json::to_string_pretty(&json).expect("serialization failed")
        );
        return;
    };

    let contents = match std::fs::read_to_string(&path) {
        Ok(value) => value,
        Err(error) => {
            eprintln!("unable to read agent config: {error}");
            std::process::exit(1);
        }
    };
    let request: UploadRequest = match serde_json::from_str(&contents) {
        Ok(value) => value,
        Err(error) => {
            eprintln!("invalid agent config: {error}");
            std::process::exit(1);
        }
    };
    match run_agent_once(request).await {
        Ok(report) => println!(
            "{}",
            serde_json::to_string_pretty(&report).expect("serialization failed")
        ),
        Err(error) => {
            eprintln!("upload failed: {error}");
            std::process::exit(1);
        }
    }
}
