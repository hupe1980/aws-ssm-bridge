//! Run commands, open shells and forward TCP ports through AWS Systems Manager
//! Session Manager from Tokio. No CLI plugin or subprocess is required.
//!
//! ```no_run
//! use aws_ssm_bridge::SessionManager;
//!
//! #[tokio::main]
//! async fn main() -> aws_ssm_bridge::Result<std::process::ExitCode> {
//!     let manager = SessionManager::new().await?;
//!     let result = manager.run_command("i-0123456789abcdef0", "uname -a").await?;
//!     if result.success() {
//!         print!("{}", String::from_utf8_lossy(&result.output));
//!         Ok(std::process::ExitCode::SUCCESS)
//!     } else {
//!         eprintln!("command incomplete or unsuccessful: {result:?}");
//!         Ok(std::process::ExitCode::FAILURE)
//!     }
//! }
//! ```
//!
//! # What you get
//!
//! | Capability | Where |
//! |---|---|
//! | Capture or stream a command | [`SessionManager::run_command`], [`SessionManager::stream_command`] |
//! | Inspect operation and cleanup errors | [`Error::failure`], [`CommandResult`] |
//! | Shell sessions | [`Session`], [`documents`] |
//! | TCP port forwarding (smux-multiplexed) | [`PortForwarder`] |
//! | End-to-end KMS session encryption | [`crypto`] (feature `kms`) |
//! | Interactive terminal | [`InteractiveShell`] (feature `interactive`) |
//! | Automatic reconnection | [`ReconnectingSession`] |
//! | Many concurrent sessions | [`SessionPool`] |
//! | Metrics hooks | [`metrics`] |
//!
//! # Session lifetime
//!
//! Await [`Session::closed`] and inspect [`Session::close_reason`] for the first
//! cause of shutdown.
//!
//! ```no_run
//! # use std::sync::Arc;
//! # async fn example(session: Arc<aws_ssm_bridge::Session>) {
//! tokio::select! {
//!     () = session.closed() => {
//!         eprintln!("session ended: {}", session.close_reason().unwrap());
//!     }
//!     _ = do_work(&session) => {}
//! }
//! # }
//! # async fn do_work(_: &aws_ssm_bridge::Session) {}
//! ```
//!
//! # Ordering and delivery
//!
//! Output is ordered. Chunks can split lines or UTF-8 characters. Check
//! [`OutputStream::lagged`] at EOF to detect eviction of a slow reader.
//!
//! # Feature flags
//!
//! | Feature | Default | Effect |
//! |---|---|---|
//! | `interactive` | yes | [`terminal`] and [`InteractiveShell`]; pulls in `crossterm` |
//! | `kms` | yes | KMS session encryption; pulls in `aws-sdk-kms` and `aes-gcm` |
//! | `python` | no | PyO3 bindings |
//! | `extension-module` | no | Link the bindings as a Python extension module; set by `maturin` |
//!
//! Without `kms`, a session whose account requires encrypted sessions fails the
//! handshake with an explicit error rather than downgrading to plaintext.
//!
//! Use `cargo test --features python` for linked Python tests. Maturin enables
//! `extension-module` when building a wheel.
//!
//! This project is independent of AWS.

// ---------------------------------------------------------------------------
// Modules
// ---------------------------------------------------------------------------

pub mod ack;
pub mod binary_protocol;
pub mod builder;
pub mod command;
pub mod crypto;
pub mod documents;
pub mod errors;
pub mod handshake;
pub mod metrics;
pub mod mux;
pub mod pool;
pub mod port_forward;
pub mod reconnect;
pub mod session;
pub mod shutdown;

#[cfg(feature = "interactive")]
pub mod interactive;
#[cfg(feature = "interactive")]
pub mod terminal;

mod budget;
pub use budget::BufferStats;
mod channels;
mod connection;
mod signing;

/// PyO3 bindings.
#[cfg(feature = "python")]
pub mod python;

// ---------------------------------------------------------------------------
// Re-exports
// ---------------------------------------------------------------------------

pub use builder::SessionBuilder;
pub use channels::OutputStream;
pub use command::{CommandChunk, CommandOptions, CommandOutcome, CommandResult, CommandStream};
pub use connection::EndpointPolicy;
pub use documents::{SessionType, SsmDocument};
pub use errors::{Error, Failure, Result};
pub use metrics::MetricsRecorder;
pub use mux::{SmuxConfig, SmuxSession, SmuxStream};
pub use pool::{PoolConfig, PoolStats, SessionPool, StartPacer};
pub use port_forward::{
    ForwardSnapshot, ForwardState, PortForwardConfig, PortForwarder, ReleaseState,
};
pub use reconnect::{ReconnectConfig, ReconnectEvent, ReconnectingSession, RecoveryStatus};
pub use session::{CloseReason, DocumentSpec, Session, SessionConfig, SessionManager};
pub use shutdown::{install_signal_handlers, ShutdownSignal};

#[cfg(feature = "interactive")]
pub use interactive::{InteractiveConfig, InteractiveShell};
#[cfg(feature = "interactive")]
pub use terminal::TerminalSize;

/// The version of this crate.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
