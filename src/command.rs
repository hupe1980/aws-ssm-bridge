//! Bounded, single-session command capture. Commands are never replayed.

use crate::{
    documents::NonInteractiveCommand, CloseReason, DocumentSpec, Error, Result, SessionConfig,
    SessionManager,
};
use bytes::Bytes;
use std::time::Duration;

/// Options for one non-interactive command.
#[derive(Clone, Debug)]
pub struct CommandOptions {
    /// Override the session document. It must accept a single `command` parameter.
    pub document_name: Option<String>,
    /// Maximum retained prefix in bytes. Zero allows silent commands only.
    pub max_bytes: usize,
    /// Total time for starting and collecting, excluding bounded cleanup.
    pub timeout: Duration,
    /// Require the agent to prove possession of a negotiated KMS key.
    pub require_encryption: bool,
}

impl Default for CommandOptions {
    fn default() -> Self {
        Self {
            document_name: None,
            max_bytes: 8 * 1024 * 1024,
            timeout: Duration::from_secs(30),
            require_encryption: false,
        }
    }
}

/// Why capture stopped.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CommandOutcome {
    /// Agent closed normally with a known exit status.
    Exited,
    /// Agent closed without a usable exit status.
    UnknownExit,
    /// Total deadline elapsed after opening.
    TimedOut,
    /// The next byte would exceed the capture budget.
    Truncated,
    /// Output queue overflowed or the connection failed.
    Interrupted,
}

/// A command's raw output and the evidence available about completion.
pub struct CommandResult {
    /// Exact captured prefix. Output and error streams are combined in wire order.
    pub output: Bytes,
    /// Reported status, if received. A status alone does not prove complete delivery.
    pub exit_code: Option<i32>,
    /// Capture outcome, independent of cleanup.
    pub outcome: CommandOutcome,
    /// Explicit remote release failure, when applicable.
    pub cleanup_error: Option<Error>,
    /// Failure details for interrupted capture, without remote output.
    pub failure: Option<String>,
}

impl CommandResult {
    /// True only for complete output, status zero and successful release.
    pub fn success(&self) -> bool {
        self.outcome == CommandOutcome::Exited
            && self.exit_code == Some(0)
            && self.cleanup_error.is_none()
    }
}

impl SessionManager {
    /// Execute a non-interactive command using secure production defaults.
    pub async fn run_command(
        &self,
        target: impl Into<String>,
        command: impl Into<String>,
    ) -> Result<CommandResult> {
        self.run_command_with(
            SessionConfig::new(target),
            command,
            CommandOptions::default(),
        )
        .await
    }

    /// Run once. Setup errors return an error. Once open, partial output is
    /// retained even on timeout. Dropping the future schedules best-effort release.
    /// The command document replaces any document in the supplied session config.
    pub async fn run_command_with(
        &self,
        mut config: SessionConfig,
        command: impl Into<String>,
        options: CommandOptions,
    ) -> Result<CommandResult> {
        let deadline = tokio::time::Instant::now()
            .checked_add(options.timeout)
            .ok_or_else(|| Error::Config("command timeout is too large".into()))?;
        config.require_encryption |= options.require_encryption;
        config.ready_timeout = options.timeout;
        let mut document = DocumentSpec::new(&NonInteractiveCommand::new(command));
        if let Some(name) = options.document_name {
            if name.trim().is_empty() {
                return Err(Error::Config(
                    "command document name must not be blank".into(),
                ));
            }
            document.name = name;
        }
        // Custom documents need only accept the command parameter.
        if document.name != NonInteractiveCommand::DOCUMENT_NAME {
            document.parameters.remove("separateOutputStream");
        }
        config.document = Some(document);
        let session = self.start_session(config).await?;
        let mut guard = self.guard(session.id());
        let mut stream = session.output();
        let mut output = Vec::new();
        let mut failure = None;
        let outcome = loop {
            let item = tokio::select! {
                biased;
                () = tokio::time::sleep_until(deadline) => break CommandOutcome::TimedOut,
                item = stream.recv() => item,
            };
            let Some(chunk) = item else {
                if stream.lagged() {
                    failure = Some("output consumer fell behind".into());
                    break CommandOutcome::Interrupted;
                }
                if !matches!(
                    session.close_reason(),
                    Some(CloseReason::AgentClosed { .. })
                ) {
                    failure = session.close_reason().map(|reason| reason.to_string());
                    break CommandOutcome::Interrupted;
                }
                break if session.exit_code().is_some() {
                    CommandOutcome::Exited
                } else {
                    CommandOutcome::UnknownExit
                };
            };
            let n = chunk.len().min(options.max_bytes - output.len());
            output.extend_from_slice(&chunk[..n]);
            if n < chunk.len() {
                break CommandOutcome::Truncated;
            }
        };
        let cleanup_error = session.terminate().await.err();
        guard.id = None;
        Ok(CommandResult {
            output: Bytes::from(output),
            exit_code: session.exit_code(),
            outcome,
            cleanup_error,
            failure,
        })
    }
}

impl std::fmt::Debug for CommandResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CommandResult")
            .field("bytes", &self.output.len())
            .field("exit_code", &self.exit_code)
            .field("outcome", &self.outcome)
            .field("cleanup_failed", &self.cleanup_error.is_some())
            .finish_non_exhaustive()
    }
}
