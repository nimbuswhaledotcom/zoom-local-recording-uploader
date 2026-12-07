//! Command-line parsing for the headless agent.

use std::path::PathBuf;

pub const USAGE: &str = "\
Zoom Local Recording Uploader agent

USAGE:
    zoom-local-uploader-agent [OPTIONS] [CONFIG.json]

With no CONFIG, discovered recordings are listed as JSON and nothing is uploaded.
With a CONFIG file, one complete discover, upload, verify, and publish cycle is run and
its report is printed as JSON. See the README for the configuration format.

OPTIONS:
    -h, --help       Print this help and exit
    -V, --version    Print the version and exit

ENVIRONMENT:
    ZOOM_UPLOADER_LEDGER    Ledger database path used when CONFIG has no \"ledger_path\"

SIGNALS:
    SIGINT / SIGTERM (Ctrl-C) stop gracefully: running transfers are paused and can resume
    on the next run. A second signal exits immediately.

EXIT STATUS:
    0   every file is uploaded (or there was nothing to do)
    1   the run could not complete (bad config, unreachable destination, ...)
    2   bad usage
    3   the run finished but some files are still failed; the next run retries them
    130 interrupted by SIGINT
    143 interrupted by SIGTERM";

#[derive(Debug, PartialEq, Eq)]
pub enum Command {
    Help,
    Version,
    /// Print discovered recordings.
    List,
    /// Run one upload cycle from a configuration file.
    Run(PathBuf),
}

/// Parse the arguments after the program name.
pub fn parse_args<I: IntoIterator<Item = String>>(args: I) -> Result<Command, String> {
    let mut config = None;
    let mut version = false;
    let mut positional_only = false;
    for argument in args {
        if !positional_only {
            match argument.as_str() {
                "-h" | "--help" => return Ok(Command::Help),
                "-V" | "--version" => {
                    version = true;
                    continue;
                }
                // Everything after `--` is a file name, even if it starts with a dash.
                "--" => {
                    positional_only = true;
                    continue;
                }
                flag if flag.starts_with('-') && flag != "-" => {
                    return Err(format!("unknown option: {flag}"));
                }
                _ => {}
            }
        }
        if config.replace(PathBuf::from(&argument)).is_some() {
            return Err("only one configuration file may be given".to_owned());
        }
    }
    Ok(match (version, config) {
        (true, _) => Command::Version,
        (false, Some(path)) => Command::Run(path),
        (false, None) => Command::List,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<Command, String> {
        parse_args(args.iter().map(|arg| (*arg).to_owned()))
    }

    #[test]
    fn arguments_select_a_command() {
        assert_eq!(parse(&[]).unwrap(), Command::List);
        assert_eq!(
            parse(&["agent.json"]).unwrap(),
            Command::Run("agent.json".into())
        );
        assert_eq!(parse(&["--help"]).unwrap(), Command::Help);
        assert_eq!(parse(&["agent.json", "-h"]).unwrap(), Command::Help);
        assert_eq!(parse(&["-V"]).unwrap(), Command::Version);
        assert_eq!(
            parse(&["--", "-odd-name.json"]).unwrap(),
            Command::Run("-odd-name.json".into())
        );
    }

    #[test]
    fn bad_arguments_are_reported() {
        assert!(parse(&["--frobnicate"])
            .unwrap_err()
            .contains("--frobnicate"));
        assert!(parse(&["a.json", "b.json"]).is_err());
    }
}
