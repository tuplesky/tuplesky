//! `coordctl`: login, refresh, logout and status, and a running node's
//! feature activation (task-d99), state digest (task-d152) and catch-up
//! status (task-d173).

use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use clap::{Parser, Subcommand, ValueEnum};
use coordctl::{
    BrokerClient, CliError, Credentials, StoreKind, UpdateLock, begin_update, open_store, update,
};

#[derive(Parser)]
#[command(name = "coordctl", about = "TupleSky operator CLI")]
struct Cli {
    /// Broker base URL (every command but `feature`, `state` and
    /// `catch-up`).
    #[arg(long)]
    broker: Option<String>,
    /// Registered client identifier.
    #[arg(long, default_value = "coordctl")]
    client_id: String,
    /// Credential store. The default is the platform's secret store, so
    /// a login survives the process; `memory` keeps the credentials for
    /// this process only and is an explicit choice.
    #[arg(long, value_enum, default_value_t = Store::Platform)]
    store: Store,
    /// Lock file serializing shared-credential updates.
    #[arg(long, default_value = "/tmp/coordctl.lock")]
    lock: PathBuf,
    #[command(subcommand)]
    command: Command,
}

#[derive(Clone, Copy, ValueEnum)]
enum Store {
    /// The platform's own secret store.
    Platform,
    Memory,
    Keychain,
    SecretService,
}

#[derive(Subcommand)]
enum Command {
    /// Log in through the browser (default) or a device code.
    Login {
        #[arg(long)]
        device: bool,
    },
    /// Rotate the refresh family and obtain a new token.
    Refresh,
    /// Retire the session and clear stored credentials.
    Logout,
    /// Show the stored credentials' metadata (never secrets).
    Status,
    /// A running domain's replicated features (task-d99), through a
    /// voter's admin socket. Activation goes to the leader: a follower
    /// refuses it and names the leader.
    Feature {
        /// The voter's admin socket: `<state_directory>/admin.sock`.
        #[arg(long)]
        socket: PathBuf,
        #[command(subcommand)]
        action: FeatureAction,
    },
    /// A running voter's replicated state (task-d152), through its admin
    /// socket.
    State {
        /// The voter's admin socket: `<state_directory>/admin.sock`.
        #[arg(long)]
        socket: PathBuf,
        #[command(subcommand)]
        action: StateAction,
    },
    /// A running domain's sessions (task-d157), through a voter's admin
    /// socket.
    Session {
        /// The voter's admin socket: `<state_directory>/admin.sock`.
        #[arg(long)]
        socket: PathBuf,
        #[command(subcommand)]
        action: SessionAction,
    },
    /// A leader's catch-up reserve (task-d172) and the voters it marked
    /// for replacement (task-d173), through its admin socket.
    CatchUp {
        /// The voter's admin socket: `<state_directory>/admin.sock`.
        #[arg(long)]
        socket: PathBuf,
        #[command(subcommand)]
        action: CatchUpAction,
    },
}

#[derive(Subcommand)]
enum CatchUpAction {
    /// The rate the reserve holds the domain to, the voters it runs for,
    /// and the voters marked for replacement, each with its lag. Only the
    /// leader keeps a reserve: ask it.
    Status,
}

#[derive(Subcommand)]
enum StateAction {
    /// The position this voter's state is at and the digest of everything
    /// replicated there. Voters at one position must print one root; roots
    /// at different positions say nothing about each other. Reads the
    /// whole state, off the voter's serving thread, for up to 60 s.
    Digest,
}

#[derive(Subcommand)]
enum SessionAction {
    /// The sessions that have not been revoked, as this voter's store has
    /// them: each with its principal and when its credential expires, in
    /// Unix seconds.
    List,
    /// End a session for good. It goes to the leader: a follower refuses
    /// it and names the leader. Exits 0 once the domain refuses whatever
    /// the session sends next.
    Revoke {
        /// The session, as `list` prints it.
        session: String,
    },
}

#[derive(Subcommand)]
enum FeatureAction {
    /// Prepare `name` at every voter and activate it once each has
    /// durably reported it. Refused, naming the voters, while any voter
    /// has not advertised it.
    Activate {
        /// The feature, e.g. `early-proposal`.
        name: String,
    },
    /// Each voter's advertised, prepared and held features, and the
    /// active set, as this voter sees them: the leader's is the domain's.
    Status,
}

/// How long a node has to answer its admin socket.
const ASK_TIMEOUT: Duration = Duration::from_secs(20);

/// `coordctl feature`: one request to the node's admin socket.
fn feature(socket: &std::path::Path, action: &FeatureAction) -> ! {
    let line = match action {
        FeatureAction::Activate { name } => format!("feature activate {name}"),
        FeatureAction::Status => "feature status".to_owned(),
    };
    print_answer(&ask(socket, &line, ASK_TIMEOUT))
}

/// `coordctl state`: likewise, with time for the voter to read its state.
fn state(socket: &std::path::Path, action: &StateAction) -> ! {
    let line = match action {
        StateAction::Digest => "state digest",
    };
    print_answer(&ask(socket, line, Duration::from_secs(70)))
}

/// Print what the node answered, if anything, and exit 0.
fn print_answer(text: &str) -> ! {
    if !text.is_empty() {
        println!("{text}");
    }
    std::process::exit(0);
}

/// `coordctl catch-up`: one request to the node's admin socket (#479
/// review: the answer was dropped and the command went on to want a
/// broker).
fn catch_up(socket: &std::path::Path, action: &CatchUpAction) -> ! {
    let line = match action {
        CatchUpAction::Status => "catch-up status",
    };
    print_answer(&ask(socket, line, ASK_TIMEOUT))
}

/// `coordctl session`: a revocation is one request to the node's admin
/// socket, and a list one for each page.
fn session(socket: &std::path::Path, action: &SessionAction) -> ! {
    match action {
        SessionAction::Revoke { session } => print_answer(&ask(
            socket,
            &format!("session revoke {session}"),
            ASK_TIMEOUT,
        )),
        SessionAction::List => {
            let mut line = "session list".to_owned();
            loop {
                let text = ask(socket, &line, ASK_TIMEOUT);
                let (sessions, more) = coordctl::admin::session_page(&text);
                for session in sessions {
                    println!("{session}");
                }
                match more {
                    Some(after) => line = format!("session list {after}"),
                    None => break,
                }
            }
        }
    }
    std::process::exit(0);
}

/// What the node at `socket` answers to `line`. A refusal, or a node that
/// can't be reached, ends the process.
fn ask(socket: &std::path::Path, line: &str, timeout: Duration) -> String {
    match coordctl::admin::request(socket, line, timeout) {
        Ok(answer) if answer.ok => answer.text,
        Ok(answer) => {
            eprintln!("refused: {}", answer.text);
            std::process::exit(1);
        }
        Err(e) => {
            eprintln!("cannot reach the node at {}: {e}", socket.display());
            std::process::exit(2);
        }
    }
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    if let Command::Feature { socket, action } = &cli.command {
        feature(socket, action);
    }
    if let Command::State { socket, action } = &cli.command {
        state(socket, action);
    }
    if let Command::Session { socket, action } = &cli.command {
        session(socket, action);
    }
    if let Command::CatchUp { socket, action } = &cli.command {
        catch_up(socket, action);
    }
    let Some(broker) = cli.broker.clone() else {
        eprintln!("--broker is required for this command");
        std::process::exit(2);
    };
    let kind = match cli.store {
        // Defaulting to memory meant a successful login was discarded
        // when the process exited and every later command found nothing.
        Store::Platform => {
            if cfg!(target_os = "macos") {
                StoreKind::Keychain
            } else {
                StoreKind::SecretService
            }
        }
        Store::Memory => StoreKind::Memory,
        Store::Keychain => StoreKind::Keychain,
        Store::SecretService => StoreKind::SecretService,
    };
    if matches!(cli.store, Store::Memory) {
        eprintln!("note: --store memory keeps credentials for this process only");
    }
    let store = match open_store(kind, "coordctl", &broker) {
        Ok(s) => s,
        Err(e) => {
            eprintln!(
                "credential store unavailable: {e:?}; use --store memory or workload identity"
            );
            std::process::exit(2);
        }
    };
    let lock = UpdateLock::new(&cli.lock);
    let client = match BrokerClient::new(&broker, &cli.client_id, Duration::from_secs(20)) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("{e:?}");
            std::process::exit(2);
        }
    };
    let mut ui = std::io::stderr();
    let result: Result<(), CliError> = match cli.command {
        Command::Login { device } => {
            let response = if device {
                client.device_login(&mut ui).await
            } else {
                client
                    .browser_login(&mut ui, Duration::from_secs(300))
                    .await
            };
            response.and_then(|r| {
                let credentials = Credentials::from_response(&broker, &cli.client_id, now(), &r);
                update(store.as_ref(), &lock, |_| Ok(Some(credentials)))
                    .map(|_| ())
                    .map_err(CliError::Store)
            })
        }
        Command::Refresh => {
            // The whole rotation is one critical section: the secret is
            // single use, so reading it, spending it and writing its
            // replacement cannot be interleaved with another invocation.
            let guard = begin_update(store.as_ref(), &lock).map_err(CliError::Store);
            match guard {
                Err(e) => Err(e),
                Ok(guard) => {
                    let current = guard.load().map_err(CliError::Store);
                    match current {
                        Ok(Some(c)) => match c.refresh_token.as_deref() {
                            Some(t) => match client.refresh(t).await {
                                Ok(r) => {
                                    let next = Credentials::from_response(
                                        &broker,
                                        &cli.client_id,
                                        now(),
                                        &r,
                                    );
                                    guard.save(&next).map_err(CliError::Store)
                                }
                                Err(CliError::FreshLoginRequired) => {
                                    let _ = guard.clear();
                                    Err(CliError::FreshLoginRequired)
                                }
                                Err(e) => Err(e),
                            },
                            None => Err(CliError::NoRefreshToken),
                        },
                        Ok(None) => Err(CliError::NoRefreshToken),
                        Err(e) => Err(e),
                    }
                }
            }
        }
        Command::Logout => {
            let current = store.load().map_err(CliError::Store);
            let result = match current {
                Ok(Some(c)) => match c.refresh_token.as_deref() {
                    Some(t) => client.logout(t).await,
                    None => Ok(()),
                },
                Ok(None) => Ok(()),
                Err(e) => Err(e),
            };
            update(store.as_ref(), &lock, |_| Ok(None))
                .map_err(CliError::Store)
                .and(result)
        }
        Command::Feature { .. }
        | Command::State { .. }
        | Command::Session { .. }
        | Command::CatchUp { .. } => {
            unreachable!("answered above")
        }
        Command::Status => match store.load() {
            Ok(Some(c)) => {
                println!("{} store={}", c.summary(), store.name());
                Ok(())
            }
            Ok(None) => {
                println!("not logged in (store={})", store.name());
                Ok(())
            }
            Err(e) => Err(CliError::Store(e)),
        },
    };
    if let Err(e) = result {
        match e {
            CliError::FreshLoginRequired => {
                eprintln!(
                    "the refresh family was revoked or the session retired: run `coordctl login` again"
                )
            }
            other => eprintln!("{other:?}"),
        }
        std::process::exit(1);
    }
}
