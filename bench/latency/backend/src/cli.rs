//! Command-line arguments.

use std::{net::SocketAddr, num::NonZeroUsize};

pub const USAGE: &str = "\
usage: latency-backend --listen <ADDR:PORT> --threads <N>

Fixed-response HTTP/1.1 backend for the Sōzu latency benchmark.

  --listen <ADDR:PORT>  address to listen on, e.g. 127.0.0.1:8080
                        (port 0 picks a free port)
  --threads <N>         worker threads, at least 1
  -h, --help            print this help

Prints `listening on <ADDR:PORT>` on stdout once it accepts connections.
Endpoints: GET or HEAD /0b, /1kib, /100kib, /1mib.";

#[derive(Debug, PartialEq, Eq)]
pub struct Args {
    pub listen: SocketAddr,
    pub threads: NonZeroUsize,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Command {
    Run(Args),
    Help,
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum CliError {
    #[error("missing required option {0}")]
    Missing(&'static str),
    #[error("option {0} needs a value")]
    MissingValue(&'static str),
    #[error("option {0} given more than once")]
    Repeated(&'static str),
    #[error("invalid value {value:?} for {option}: expected {expected}")]
    Invalid {
        option: &'static str,
        value: String,
        expected: &'static str,
    },
    #[error("unexpected argument {0:?}")]
    Unexpected(String),
}

/// Parses the arguments that follow the program name.
pub fn parse(args: impl IntoIterator<Item = String>) -> Result<Command, CliError> {
    let mut listen = None;
    let mut threads = None;
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        let option = match arg.as_str() {
            "-h" | "--help" => return Ok(Command::Help),
            "--listen" => "--listen",
            "--threads" => "--threads",
            _ => return Err(CliError::Unexpected(arg)),
        };
        let value = args.next().ok_or(CliError::MissingValue(option))?;
        let invalid = |expected| CliError::Invalid {
            option,
            value: value.clone(),
            expected,
        };
        if option == "--listen" {
            let addr = value.parse().map_err(|_| invalid("an IP:PORT address"))?;
            if listen.replace(addr).is_some() {
                return Err(CliError::Repeated(option));
            }
        } else {
            let n = value.parse().map_err(|_| invalid("an integer >= 1"))?;
            if threads.replace(n).is_some() {
                return Err(CliError::Repeated(option));
            }
        }
    }
    Ok(Command::Run(Args {
        listen: listen.ok_or(CliError::Missing("--listen"))?,
        threads: threads.ok_or(CliError::Missing("--threads"))?,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_args(args: &[&str]) -> Result<Command, CliError> {
        parse(args.iter().map(|&arg| arg.to_owned()))
    }

    #[test]
    fn listen_and_threads() {
        assert_eq!(
            parse_args(&["--threads", "2", "--listen", "[::1]:8080"]),
            Ok(Command::Run(Args {
                listen: "[::1]:8080".parse().unwrap(),
                threads: NonZeroUsize::new(2).unwrap(),
            }))
        );
    }

    #[test]
    fn help() {
        assert_eq!(parse_args(&["-h"]), Ok(Command::Help));
        assert_eq!(
            parse_args(&["--listen", "x", "--help"]),
            Err(CliError::Invalid {
                option: "--listen",
                value: "x".to_owned(),
                expected: "an IP:PORT address",
            })
        );
    }

    #[test]
    fn errors() {
        assert_eq!(
            parse_args(&["--threads", "1"]),
            Err(CliError::Missing("--listen"))
        );
        assert_eq!(
            parse_args(&["--listen", "127.0.0.1:0"]),
            Err(CliError::Missing("--threads"))
        );
        assert_eq!(
            parse_args(&["--listen"]),
            Err(CliError::MissingValue("--listen"))
        );
        assert_eq!(
            parse_args(&["--threads", "1", "--threads", "2"]),
            Err(CliError::Repeated("--threads"))
        );
        assert_eq!(
            parse_args(&["--listen", "127.0.0.1:1", "--listen", "127.0.0.1:2"]),
            Err(CliError::Repeated("--listen"))
        );
        assert_eq!(
            parse_args(&["--port", "1"]),
            Err(CliError::Unexpected("--port".to_owned()))
        );
        for bad in ["0", "-1", "two", ""] {
            assert_eq!(
                parse_args(&["--threads", bad]),
                Err(CliError::Invalid {
                    option: "--threads",
                    value: bad.to_owned(),
                    expected: "an integer >= 1",
                })
            );
        }
        for bad in ["localhost:80", "127.0.0.1", "127.0.0.1:65536"] {
            assert!(matches!(
                parse_args(&["--listen", bad]),
                Err(CliError::Invalid {
                    option: "--listen",
                    ..
                })
            ));
        }
    }
}
