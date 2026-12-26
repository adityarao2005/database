use std::{
    collections::HashSet, ffi::OsString, net::SocketAddr, path::PathBuf, str::FromStr,
    time::Duration,
};

use database_grpc::ExporterConfig;
use local_engine::ExecutionLimits;

use crate::Result;

pub const HELP: &str = "\
Usage: database-server (--memory | --file PATH [--create-new]) [OPTIONS]

  --memory                   Use a fresh in-memory database
  --file PATH                Open an existing database
  --create-new               Create a new file and fail if it exists
  --listen IP:PORT           Default 127.0.0.1:50051, port 0 chooses a free port
  --token-file PATH          Read one bearer token per line
  --tls-cert PATH            PEM certificate chain
  --tls-key PATH             PEM private key

Non-loopback addresses require both TLS and a token file.
All limits are positive integers.

  --max-sessions N           Concurrent database sessions
  --max-results N            Live results across all sessions
  --page-workers N           Concurrent page producers
  --page-rows N              Rows per response page
  --timeout-ms N             RPC operation timeout
  --session-idle-ms N        Session idle lease
  --result-idle-ms N         Result idle lease
  --max-transaction-ms N     Absolute transaction lifetime
  --max-result-ms N          Absolute result lifetime
  --max-output-bytes N       Temporary output per statement
  --max-statement-bytes N    All temporary storage per statement
  --max-total-bytes N        All temporary storage across this database";

pub enum Storage {
    Memory,
    File { path: PathBuf, create_new: bool },
}

pub struct Config {
    pub storage: Storage,
    pub listen: SocketAddr,
    pub tls: Option<(PathBuf, PathBuf)>,
    pub exporter: ExporterConfig,
    pub execution: ExecutionLimits,
}

fn positive<T: FromStr + Default + PartialEq>(option: &str, value: OsString) -> Result<T> {
    value
        .to_str()
        .and_then(|s| s.parse().ok())
        .filter(|v| *v != T::default())
        .ok_or_else(|| format!("{option} requires a positive integer in range").into())
}

impl Config {
    pub fn parse(mut args: impl Iterator<Item = OsString>) -> Result<Self> {
        let mut listen = SocketAddr::from(([127, 0, 0, 1], 50051));
        let mut memory = false;
        let mut file = None;
        let mut create_new = false;
        let mut cert = None;
        let mut key = None;
        let mut token_file = None;
        let mut exporter = ExporterConfig::default();
        let mut execution = ExecutionLimits::default();
        let mut seen = HashSet::new();

        while let Some(arg) = args.next() {
            let flag = arg.to_str().ok_or("invalid option name")?;
            if !seen.insert(flag.to_owned()) {
                return Err(format!("duplicate option {flag}").into());
            }
            let mut value = || {
                args.next()
                    .filter(|s| !s.is_empty() && !s.as_encoded_bytes().starts_with(b"--"))
                    .ok_or_else(|| format!("missing value for {flag}"))
            };
            let limits = &mut exporter.limits;
            match flag {
                "--memory" => memory = true,
                "--file" => file = Some(PathBuf::from(value()?)),
                "--create-new" => create_new = true,
                "--listen" => {
                    listen = value()?
                        .to_str()
                        .and_then(|s| s.parse().ok())
                        .ok_or("--listen requires an IP:PORT address")?;
                }
                "--token-file" => token_file = Some(PathBuf::from(value()?)),
                "--tls-cert" => cert = Some(PathBuf::from(value()?)),
                "--tls-key" => key = Some(PathBuf::from(value()?)),
                "--max-sessions" => exporter.max_sessions = positive(flag, value()?)?,
                "--max-results" => exporter.max_results = positive(flag, value()?)?,
                "--page-workers" => exporter.page_workers = positive(flag, value()?)?,
                "--timeout-ms" => {
                    exporter.operation_timeout = Duration::from_millis(positive(flag, value()?)?)
                }
                "--page-rows" => limits.max_page_rows = positive(flag, value()?)?,
                "--session-idle-ms" => limits.session_idle_ms = positive(flag, value()?)?,
                "--result-idle-ms" => limits.result_idle_ms = positive(flag, value()?)?,
                "--max-transaction-ms" => limits.max_transaction_ms = positive(flag, value()?)?,
                "--max-result-ms" => limits.max_result_ms = positive(flag, value()?)?,
                "--max-output-bytes" => execution.max_output_bytes = positive(flag, value()?)?,
                "--max-statement-bytes" => {
                    execution.max_statement_bytes = positive(flag, value()?)?
                }
                "--max-total-bytes" => execution.max_total_bytes = positive(flag, value()?)?,
                _ => return Err("unknown option, see --help".into()),
            }
        }
        let storage = match (memory, file, create_new) {
            (true, None, false) => Storage::Memory,
            (false, Some(path), create_new) => Storage::File { path, create_new },
            _ => return Err("choose --memory or --file PATH [--create-new]".into()),
        };
        let tls = match (cert, key) {
            (Some(cert), Some(key)) => Some((cert, key)),
            (None, None) => None,
            _ => return Err("--tls-cert and --tls-key must be supplied together".into()),
        };
        if !listen.ip().is_loopback() && (tls.is_none() || token_file.is_none()) {
            return Err("non-loopback listeners require TLS and --token-file".into());
        }
        if let Some(path) = token_file {
            let contents = std::fs::read_to_string(path)
                .map_err(|e| format!("cannot read token file: {e}"))?;
            // An empty file must never silently disable authentication.
            if contents.is_empty() {
                return Err("empty token file".into());
            }
            exporter.tokens = contents.lines().map(str::to_owned).collect();
        }
        exporter.validate()?;
        Ok(Self {
            storage,
            listen,
            tls,
            exporter,
            execution,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &str) -> Result<Config> {
        Config::parse(args.split_whitespace().map(OsString::from))
    }

    fn with_tokens(args: &str, contents: &str) -> Result<Config> {
        let file = tempfile::NamedTempFile::new()?;
        std::fs::write(file.path(), contents)?;
        let flags = args.split_whitespace().map(OsString::from);
        Config::parse(flags.chain(["--token-file".into(), file.path().into()]))
    }

    #[test]
    fn storage_and_creation_require_explicit_selection() {
        let options = parse("--file example.db").unwrap();
        assert_eq!(options.listen, SocketAddr::from(([127, 0, 0, 1], 50051)));
        assert!(matches!(
            options.storage,
            Storage::File {
                create_new: false,
                ..
            }
        ));
        assert!(matches!(
            parse("--create-new --file example.db").unwrap().storage,
            Storage::File {
                create_new: true,
                ..
            }
        ));
        for args in [
            "",
            "--memory --file example.db",
            "--memory --create-new",
            "--file --create-new",
            "--file first.db --file second.db",
            "--memory --unknown",
        ] {
            assert!(parse(args).is_err(), "{args}");
        }
    }

    #[test]
    fn wildcard_listeners_require_authentication_and_complete_tls_identity() {
        assert!(parse("--memory --listen [::1]:0").is_ok());
        assert!(parse("--memory --listen [::]:0").is_err());
        assert!(parse("--memory --tls-key key").is_err());
        let public = "--memory --listen 0.0.0.0:0";
        assert!(with_tokens(public, "first").is_err());
        assert!(with_tokens(&format!("{public} --tls-cert c"), "first").is_err());
        let tls = format!("{public} --tls-cert c --tls-key k");
        assert!(parse(&tls).is_err());
        let options = with_tokens(&tls, "first\r\nsecond\r\n").unwrap();
        assert!(options.tls.is_some());
        assert_eq!(options.exporter.tokens, ["first", "second"]);
    }

    #[test]
    fn token_file_cannot_disable_authentication_or_merge_principals() {
        for invalid in [
            "",
            "\n",
            "first\n\nsecond",
            "has space",
            "same\nsame",
            "a\0b",
        ] {
            assert!(with_tokens("--memory", invalid).is_err());
        }
    }

    #[test]
    fn enforce_integer_ranges_and_protocol_ceilings() {
        let options = parse(
            "--memory --page-rows 1 --max-sessions 2 --timeout-ms 50 --max-output-bytes 4096",
        )
        .unwrap();
        assert_eq!(options.exporter.limits.max_page_rows, 1);
        assert_eq!(options.exporter.max_sessions, 2);
        assert_eq!(
            options.exporter.operation_timeout,
            Duration::from_millis(50)
        );
        assert_eq!(options.execution.max_output_bytes, 4096);
        for flag in [
            "--page-rows 257",
            "--page-workers 0",
            "--max-results -1",
            "--timeout-ms never",
            "--session-idle-ms 60001",
            "--max-output-bytes 18446744073709551616",
        ] {
            assert!(parse(&format!("--memory {flag}")).is_err(), "{flag}");
        }
    }
}
