use std::process::ExitCode;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;

use zoom_recording_core::discovery::{discover_recordings, DiscoveryConfig};
use zoom_uploader_agent::cli::{parse_args, Command, USAGE};
use zoom_uploader_agent::{run_agent_until, UploadRequest};

const EXIT_ERROR: u8 = 1;
const EXIT_USAGE: u8 = 2;
const EXIT_FAILED_JOBS: u8 = 3;
const EXIT_SIGINT: u8 = 130;
// Only reachable where SIGTERM exists.
#[cfg_attr(not(unix), allow(dead_code))]
const EXIT_SIGTERM: u8 = 143;

/// Waits for SIGINT or SIGTERM (Ctrl-C on Windows) and reports which exit status it maps to.
/// The handlers are installed when this is created, so a signal arriving while the agent is
/// still starting up is not lost.
struct Signals {
    #[cfg(unix)]
    interrupt: tokio::signal::unix::Signal,
    #[cfg(unix)]
    terminate: tokio::signal::unix::Signal,
}

impl Signals {
    #[cfg(unix)]
    fn install() -> std::io::Result<Self> {
        use tokio::signal::unix::{signal, SignalKind};
        Ok(Self {
            interrupt: signal(SignalKind::interrupt())?,
            terminate: signal(SignalKind::terminate())?,
        })
    }

    #[cfg(not(unix))]
    fn install() -> std::io::Result<Self> {
        Ok(Self {})
    }

    #[cfg(unix)]
    async fn wait(&mut self) -> u8 {
        tokio::select! {
            _ = self.interrupt.recv() => EXIT_SIGINT,
            _ = self.terminate.recv() => EXIT_SIGTERM,
        }
    }

    #[cfg(not(unix))]
    async fn wait(&mut self) -> u8 {
        let _ = tokio::signal::ctrl_c().await;
        EXIT_SIGINT
    }
}

fn print_json<T: serde::Serialize>(value: &T) {
    match serde_json::to_string_pretty(value) {
        Ok(text) => println!("{text}"),
        Err(error) => eprintln!("could not format output: {error}"),
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let command = match parse_args(std::env::args().skip(1)) {
        Ok(command) => command,
        Err(message) => {
            eprintln!("{message}\n\n{USAGE}");
            return ExitCode::from(EXIT_USAGE);
        }
    };
    let path = match command {
        Command::Help => {
            println!("{USAGE}");
            return ExitCode::SUCCESS;
        }
        Command::Version => {
            println!("zoom-local-uploader-agent {}", env!("CARGO_PKG_VERSION"));
            return ExitCode::SUCCESS;
        }
        Command::List => {
            return match discover_recordings(&DiscoveryConfig::default()) {
                Ok(meetings) => {
                    print_json(&meetings);
                    ExitCode::SUCCESS
                }
                Err(error) => {
                    eprintln!("discovery failed: {error}");
                    ExitCode::from(EXIT_ERROR)
                }
            };
        }
        Command::Run(path) => path,
    };

    let mut signals = match Signals::install() {
        Ok(signals) => signals,
        Err(error) => {
            eprintln!("could not install signal handlers: {error}");
            return ExitCode::from(EXIT_ERROR);
        }
    };
    let contents = match std::fs::read_to_string(&path) {
        Ok(value) => value,
        Err(error) => {
            eprintln!("unable to read agent config: {error}");
            return ExitCode::from(EXIT_ERROR);
        }
    };
    let request: UploadRequest = match serde_json::from_str(&contents) {
        Ok(value) => value,
        Err(error) => {
            eprintln!("invalid agent config: {error}");
            return ExitCode::from(EXIT_ERROR);
        }
    };

    let signalled = Arc::new(AtomicU8::new(0));
    let shutdown = {
        let signalled = signalled.clone();
        async move {
            let code = signals.wait().await;
            signalled.store(code, Ordering::SeqCst);
            eprintln!("stopping: transfers will be paused and resume on the next run (signal again to quit now)");
            // A second signal means "now": do not wait for the graceful stop.
            tokio::spawn(async move {
                signals.wait().await;
                eprintln!("quitting immediately");
                std::process::exit(i32::from(code));
            });
        }
    };

    match run_agent_until(request, shutdown).await {
        Ok(report) => {
            print_json(&report);
            match signalled.load(Ordering::SeqCst) {
                0 if report.failed_jobs > 0 => {
                    eprintln!(
                        "{} file(s) could not be uploaded and will be retried on the next run",
                        report.failed_jobs
                    );
                    ExitCode::from(EXIT_FAILED_JOBS)
                }
                code => ExitCode::from(code),
            }
        }
        Err(error) => {
            eprintln!("upload failed: {error}");
            ExitCode::from(match signalled.load(Ordering::SeqCst) {
                0 => EXIT_ERROR,
                code => code,
            })
        }
    }
}
