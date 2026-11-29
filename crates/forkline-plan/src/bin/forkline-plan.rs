//! `forkline-plan check FILE...`: check plan graphs in CI.
//! `forkline-plan graph FILE --plan NAME`: draw a plan.
//!
//! This binary contains no modules, so it checks the graph rules only, and
//! draws structure only. A server binary built with its modules can run the
//! full check, including module kinds, key types and module config
//! (`<server> check`), and draw contracts too (`<server> graph`).

#![forbid(unsafe_code)]

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand, ValueEnum};
use forkline_plan::{GraphView, PlansFile, check_structure, layout, to_dot, to_mermaid, to_svg};

#[derive(Parser)]
#[command(name = "forkline-plan", version, about = "Forkline plan tools")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Check the graph rules of one or more plans files.
    Check {
        /// Plans files to check.
        #[arg(required = true)]
        files: Vec<PathBuf>,
    },
    /// Draw one plan of a plans file: its nodes, links and labels.
    Graph {
        /// The plans file.
        file: PathBuf,
        /// The plan to draw.
        #[arg(long)]
        plan: String,
        /// Output format.
        #[arg(long, value_enum, default_value_t = Format::Svg)]
        format: Format,
    },
}

/// What `graph` writes.
#[derive(Clone, Copy, ValueEnum)]
enum Format {
    /// A self-contained SVG image.
    Svg,
    /// Graphviz DOT.
    Dot,
    /// A Mermaid flowchart, for Markdown.
    Mermaid,
}

fn main() -> ExitCode {
    match Cli::parse().command {
        Command::Check { files } => check(&files),
        Command::Graph { file, plan, format } => graph(&file, &plan, format),
    }
}

fn graph(path: &std::path::Path, name: &str, format: Format) -> ExitCode {
    let file = match PlansFile::load(path) {
        Ok(file) => file,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::FAILURE;
        }
    };
    let Some(plan) = file.plans.get(name) else {
        let names: Vec<&str> = file.plans.keys().map(String::as_str).collect();
        eprintln!("error: {}: no plan `{name}`; the file has {names:?}", path.display());
        return ExitCode::FAILURE;
    };
    let view = match GraphView::from_config(name, plan) {
        Ok(view) => view,
        Err(problems) => {
            for p in problems {
                eprintln!("error: {}: {p}", path.display());
            }
            return ExitCode::FAILURE;
        }
    };
    let out = match format {
        Format::Svg => to_svg(&view, &layout(&view)),
        Format::Dot => to_dot(&view),
        Format::Mermaid => to_mermaid(&view),
    };
    print!("{out}");
    ExitCode::SUCCESS
}

fn check(files: &[PathBuf]) -> ExitCode {
    let mut failed = false;
    for path in files {
        let file = match PlansFile::load(path) {
            Ok(file) => file,
            Err(e) => {
                eprintln!("error: {e}");
                failed = true;
                continue;
            }
        };
        let mut problems = 0;
        for (name, plan) in &file.plans {
            for d in check_structure(name, plan).1 {
                eprintln!("error: {}: {d}", path.display());
                problems += 1;
            }
        }
        if problems == 0 {
            println!("ok: {} ({} plans)", path.display(), file.plans.len());
        } else {
            failed = true;
        }
    }
    if failed { ExitCode::FAILURE } else { ExitCode::SUCCESS }
}
