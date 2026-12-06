//! `inspect <dir>`: reports a journal's segments, generations and problems without changing anything. It takes no
//! lock and never prints record bytes. Exits with status 1 if it found a problem, 2 if it could not read the journal.

use std::process::ExitCode;

fn main() -> ExitCode {
    let mut args = std::env::args().skip(1);
    let (Some(dir), None) = (args.next(), args.next()) else {
        eprintln!("usage: inspect <journal dir>");
        return ExitCode::from(2);
    };
    let report = match durable_log::inspect(&dir) {
        Ok(report) => report,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::from(2);
        }
    };
    let show = |p: Option<durable_log::Position>| p.map_or_else(|| "-".to_string(), |p| p.to_string());
    for (generation, first_seq) in &report.generations {
        println!("generation {} first-seq {first_seq}", generation.get());
    }
    for s in &report.segments {
        println!(
            "segment {} {} id {} {} frames {} first {} last {}",
            s.path.display(),
            s.kind,
            s.id,
            s.state,
            s.frames,
            show(s.first),
            show(s.last)
        );
    }
    println!("certified {} last {}", show(report.certified), show(report.last));
    for p in &report.problems {
        println!("problem {p}");
    }
    if report.problems.is_empty() { ExitCode::SUCCESS } else { ExitCode::from(1) }
}
