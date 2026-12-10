//! The `simraft-node` binary: `serve` runs one Raft cluster node in
//! the foreground, `client` issues one linearizable key-value
//! operation against a cluster member, and `completions` prints a
//! static shell completion script.
//!
//! Exit codes:
//! - `0`: the node exited cleanly, a write (`put` or `delete`)
//!   committed and printed `ok`, `get` found the key and printed
//!   its value, or `completions` printed a completion script.
//! - `1`: `client get <key>` confirmed linearizably that `<key>` is
//!   absent from the store (prints `simraft-node: key not found` to
//!   stderr and nothing to stdout).
//! - `2`: invalid arguments, storage failure, or transport/cluster
//!   unavailability.

#![forbid(unsafe_code)]

use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Args, Parser, Subcommand};
use simraft_core::NodeId;
use simraft_node::{
    Client, ClientOp, MemberConfig, NodeConfig, Shell, completions_script, query_status,
    run_client, run_node,
};

#[derive(Parser)]
#[command(
    name = "simraft-node",
    version,
    about = "Run or query a simraft-kv Raft cluster node"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run one cluster node in the foreground.
    Serve(ServeArgs),
    /// Issue one linearizable client operation against a member.
    Client(ClientArgs),
    /// Print static shell completions for `bash`, `zsh`, `fish`, or `powershell`.
    Completions(CompletionsArgs),
}

#[derive(Args)]
struct CompletionsArgs {
    /// Target shell (`bash`, `zsh`, `fish`, or `powershell`).
    #[arg(value_enum, value_name = "SHELL")]
    shell: Shell,
}

#[derive(Args)]
struct ServeArgs {
    /// This node's numeric id.
    #[arg(long)]
    id: u64,
    /// A cluster member as id@host:port, repeated for every
    /// member including this node.
    #[arg(long = "member", required = true)]
    members: Vec<String>,
    /// The directory holding this node's durable records.
    #[arg(long)]
    data_dir: PathBuf,
    /// Wall-clock milliseconds between core ticks.
    #[arg(long, default_value_t = 50)]
    tick_ms: u64,
}

#[derive(Args)]
struct ClientArgs {
    /// The member to talk to, as a socket address (follows leader redirects).
    #[arg(long)]
    server: SocketAddr,
    #[command(subcommand)]
    op: ClientCommand,
}

#[derive(Subcommand)]
enum ClientCommand {
    /// Store a value under a key (prints `ok` and exits 0 on commit).
    Put {
        /// The key.
        key: String,
        /// The value.
        value: String,
    },
    /// Fetch the value under a key (prints the value and exits 0 if present, or exits 1 if absent).
    Get {
        /// The key.
        key: String,
    },
    /// Remove a key (prints `ok` and exits 0 on commit).
    Delete {
        /// The key.
        key: String,
    },
    /// Atomically replace a key's value if its precondition holds (exit 0 swapped, 1 mismatch).
    Cas {
        /// The key.
        key: String,
        /// The replacement value.
        value: String,
        /// Expected current value required for the swap to succeed.
        #[arg(long, value_name = "VAL", conflicts_with = "absent")]
        expected: Option<String>,
        /// Require the key to be absent before setting `value`.
        #[arg(long)]
        absent: bool,
    },
    /// Inspect the contacted node's live Raft state without redirecting.
    Status {
        /// Print raw JSON instead of a single summary line.
        #[arg(long)]
        json: bool,
    },
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    match cli.command {
        Command::Serve(args) => match serve(args) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("simraft-node: {error}");
                ExitCode::from(2)
            }
        },
        Command::Client(args) => client(args),
        Command::Completions(args) => {
            print!("{}", completions_script(args.shell));
            ExitCode::SUCCESS
        }
    }
}

fn serve(args: ServeArgs) -> Result<(), simraft_node::NodeError> {
    let mut members = Vec::with_capacity(args.members.len());
    for spec in &args.members {
        members.push(MemberConfig::parse(spec)?);
    }
    let config = NodeConfig {
        id: NodeId(args.id),
        members,
        data_dir: args.data_dir,
        tick_ms: args.tick_ms,
    };
    run_node(&config)
}

fn json_field<'a>(json: &'a str, key: &str) -> &'a str {
    let needle = format!("\"{key}\":");
    let Some(start) = json.find(&needle) else {
        return "-";
    };
    let rest = &json[start + needle.len()..];
    rest.strip_prefix('"').map_or_else(
        || {
            let end = rest.find([',', '}']).unwrap_or(rest.len());
            &rest[..end]
        },
        |quoted| {
            let end = quoted.find('"').unwrap_or(quoted.len());
            &quoted[..end]
        },
    )
}

fn client(args: ClientArgs) -> ExitCode {
    if let ClientCommand::Status { json } = args.op {
        return match query_status(args.server) {
            Ok(body) => {
                if json {
                    println!("{body}");
                } else {
                    println!(
                        "node={} role={} term={} leader={} commit={} applied={} last_log={} snapshot={}",
                        json_field(&body, "node_id"),
                        json_field(&body, "role"),
                        json_field(&body, "current_term"),
                        json_field(&body, "leader"),
                        json_field(&body, "commit_index"),
                        json_field(&body, "last_applied"),
                        json_field(&body, "last_log_index"),
                        json_field(&body, "snapshot_index"),
                    );
                }
                ExitCode::SUCCESS
            }
            Err(error) => {
                eprintln!("simraft-node: {error}");
                ExitCode::from(2)
            }
        };
    }
    if let ClientCommand::Cas {
        key,
        value,
        expected,
        absent,
    } = args.op
    {
        if expected.is_none() && !absent {
            eprintln!("simraft-node: cas requires either --expected <VAL> or --absent");
            return ExitCode::from(2);
        }
        let expected_bytes = if absent {
            None
        } else {
            expected.map(String::into_bytes)
        };
        let mut c = Client::new(args.server);
        return match c.compare_and_swap(key.into_bytes(), expected_bytes, value.into_bytes()) {
            Ok(true) => {
                println!("ok");
                ExitCode::SUCCESS
            }
            Ok(false) => {
                eprintln!("simraft-node: cas mismatch");
                ExitCode::from(1)
            }
            Err(error) => {
                eprintln!("simraft-node: {error}");
                ExitCode::from(2)
            }
        };
    }
    let is_get = matches!(args.op, ClientCommand::Get { .. });
    let op = match args.op {
        ClientCommand::Put { key, value } => ClientOp::Put {
            key: key.into_bytes(),
            value: value.into_bytes(),
        },
        ClientCommand::Get { key } => ClientOp::Get {
            key: key.into_bytes(),
        },
        ClientCommand::Delete { key } => ClientOp::Delete {
            key: key.into_bytes(),
        },
        ClientCommand::Cas { .. } | ClientCommand::Status { .. } => ClientOp::Status,
    };
    match run_client(args.server, &op) {
        Ok(Some(value)) => {
            println!("{}", String::from_utf8_lossy(&value));
            ExitCode::SUCCESS
        }
        Ok(None) if is_get => {
            eprintln!("simraft-node: key not found");
            ExitCode::from(1)
        }
        Ok(None) => {
            println!("ok");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("simraft-node: {error}");
            ExitCode::from(2)
        }
    }
}
