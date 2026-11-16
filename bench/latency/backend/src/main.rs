use std::{
    convert::Infallible,
    io::{self, Write},
    process::ExitCode,
};

use anyhow::Context;
use latency_backend::{
    Server,
    cli::{self, Command, USAGE},
};

fn main() -> ExitCode {
    let args = match cli::parse(std::env::args().skip(1)) {
        Ok(Command::Run(args)) => args,
        Ok(Command::Help) => {
            println!("{USAGE}");
            return ExitCode::SUCCESS;
        }
        Err(err) => {
            eprintln!("latency-backend: {err}\n\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    let Err(err) = run(args);
    eprintln!("latency-backend: {err:#}");
    ExitCode::FAILURE
}

/// Serves until a worker fails: it never returns successfully.
fn run(args: cli::Args) -> anyhow::Result<Infallible> {
    let server = Server::bind(args.listen, args.threads)
        .with_context(|| format!("cannot listen on {}", args.listen))?;
    // The runner waits for this line before it starts sending load.
    let mut stdout = io::stdout().lock();
    writeln!(stdout, "listening on {}", server.local_addr())?;
    stdout.flush()?;
    drop(stdout);
    server.run().context("worker failed")
}
