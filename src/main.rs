use pm_goldbach_adapter::{preview, run_scenario, Scenario};
use std::io::{self, Read};
use std::process::ExitCode;

fn read_limited(limit: u64) -> Option<Vec<u8>> {
    let mut bytes = Vec::new();
    io::stdin().take(limit + 1).read_to_end(&mut bytes).ok()?;
    (bytes.len() as u64 <= limit).then_some(bytes)
}

fn main() -> ExitCode {
    let mode = std::env::args().nth(1);
    match mode.as_deref() {
        None | Some("preview") => match read_limited(16_384) {
            Some(bytes) => match preview(&bytes) {
                Some(result) => {
                    println!("{result}");
                    ExitCode::SUCCESS
                }
                None => {
                    eprintln!("invalid input");
                    ExitCode::FAILURE
                }
            },
            None => {
                eprintln!("invalid input");
                ExitCode::FAILURE
            }
        },
        Some("replay") => {
            let Some(bytes) = read_limited(1024 * 1024) else {
                eprintln!("invalid input: replay exceeds 1 MiB");
                return ExitCode::FAILURE;
            };
            let scenario: Scenario = match serde_json::from_slice(&bytes) {
                Ok(scenario) => scenario,
                Err(error) => {
                    eprintln!("invalid scenario: {error}");
                    return ExitCode::FAILURE;
                }
            };
            match run_scenario(scenario) {
                Ok(report) => {
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&report).expect("report serializes")
                    );
                    ExitCode::SUCCESS
                }
                Err(error) => {
                    eprintln!("replay rejected: {error}");
                    ExitCode::FAILURE
                }
            }
        }
        Some("--help" | "-h") => {
            println!("Usage: pm-goldbach-adapter [preview|replay] < input.json");
            ExitCode::SUCCESS
        }
        Some(_) => {
            eprintln!("unknown command; expected preview or replay");
            ExitCode::from(2)
        }
    }
}
