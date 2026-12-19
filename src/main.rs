use std::io::{self, Read};
use std::process::ExitCode;

fn main() -> ExitCode {
    let mut bytes = Vec::new();
    if io::stdin().take(16385).read_to_end(&mut bytes).is_ok() && bytes.len() <= 16384 {
        if let Some(result) = pm_goldbach_adapter::preview(&bytes) {
            println!("{result}");
            return ExitCode::SUCCESS;
        }
    }
    eprintln!("invalid input");
    ExitCode::FAILURE
}
