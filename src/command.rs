//! Bounded, single-session command capture. Commands are never replayed.

use crate::{binary_protocol::PayloadType, Failure, OutputStream, Session};
use crate::{
    documents::NonInteractiveCommand, CloseReason, DocumentSpec, Error, Result, SessionConfig,
    SessionManager,
};
use bytes::Bytes;
use std::sync::Arc;
use std::time::Duration;
use tokio::{sync::oneshot, time::Instant};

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
#[derive(Clone)]
pub struct CommandResult {
    /// Bytes returned to the caller, including streamed bytes.
    pub delivered_bytes: u64,
    /// Exact captured prefix. Output and error streams are combined in wire order.
    pub output: Bytes,
    /// Reported status, if received. A status alone does not prove complete delivery.
    pub exit_code: Option<i32>,
    /// Capture outcome, independent of cleanup.
    pub outcome: CommandOutcome,
    /// Explicit remote release failure, when applicable.
    pub cleanup_error: Option<Failure>,
    /// Failure details for interrupted capture, without remote output.
    pub failure: Option<Failure>,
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
        config: SessionConfig,
        command: impl Into<String>,
        options: CommandOptions,
    ) -> Result<CommandResult> {
        let invoked = std::time::Instant::now();
        let max_bytes = options.max_bytes;
        let mut reader = self.stream_command_with(config, command, options).await?;
        let mut output = Vec::new();
        while let Some(chunk) = reader.next().await {
            if output.is_empty() {
                crate::metrics::histogram(
                    crate::metrics::names::COMMAND_FIRST_BYTE_SECONDS,
                    invoked.elapsed().as_secs_f64(),
                );
            }
            let n = chunk.data.len().min(max_bytes - output.len());
            output.extend_from_slice(&chunk.data[..n]);
            if n < chunk.data.len() {
                reader.outcome = Some(CommandOutcome::Truncated);
                break;
            }
        }
        let mut result = reader.finish().await;
        result.delivered_bytes = output.len() as u64;
        result.output = Bytes::from(output);
        Ok(result)
    }

    /// Stream one command with default session limits and a total deadline.
    pub async fn stream_command(
        &self,
        target: impl Into<String>,
        command: impl Into<String>,
    ) -> Result<CommandStream> {
        self.stream_command_with(
            SessionConfig::new(target),
            command,
            CommandOptions::default(),
        )
        .await
    }

    /// Pull output without accumulating a transcript. SessionConfig limits queued
    /// bytes. CommandOptions.max_bytes applies only to collected output.
    pub async fn stream_command_with(
        &self,
        mut config: SessionConfig,
        command: impl Into<String>,
        options: CommandOptions,
    ) -> Result<CommandStream> {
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

        let separate = document.name == NonInteractiveCommand::DOCUMENT_NAME;
        config.document = Some(document);
        let session = Arc::new(self.start_session(config).await?);
        let stream = session.output();
        // A dropped reader and an idle reader both release without another poll.
        // One owner also makes cancellation during finish safe.
        let (stop, closed) = oneshot::channel();
        let owner = session.clone();
        let release = tokio::spawn(async move {
            let _ = tokio::time::timeout_at(deadline, closed).await;
            owner.terminate().await.err().map(|e| e.release_failure())
        });
        Ok(CommandStream {
            session,
            stream,
            deadline,
            separate,
            stop: Some(stop),
            release,
            delivered: 0,
            outcome: None,
            result: None,
        })
    }
}

/// One frame in wire order. Data can split a character or line.
#[derive(Clone)]
pub struct CommandChunk {
    /// stdout, stderr or combined for unclassified output.
    pub channel: &'static str,
    /// Unmodified payload.
    pub data: Bytes,
}

/// Single consumer of command output. Drain with next, then await finish.
pub struct CommandStream {
    session: Arc<Session>,
    stream: OutputStream,
    deadline: Instant,
    separate: bool,
    stop: Option<oneshot::Sender<()>>,
    release: tokio::task::JoinHandle<Option<Failure>>,
    delivered: u64,
    outcome: Option<CommandOutcome>,
    result: Option<CommandResult>,
}

impl std::fmt::Debug for CommandChunk {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CommandChunk")
            .field("channel", &self.channel)
            .field("bytes", &self.data.len())
            .finish()
    }
}
impl std::fmt::Debug for CommandStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CommandStream")
            .field("delivered", &self.delivered)
            .field("outcome", &self.outcome)
            .finish_non_exhaustive()
    }
}

impl CommandStream {
    /// Pull one labeled frame. None indicates that finish can report the outcome.
    pub async fn next(&mut self) -> Option<CommandChunk> {
        if self.outcome.is_some() {
            return None;
        }
        let frame = tokio::select! {
            biased;
            () = tokio::time::sleep_until(self.deadline) => Err(CommandOutcome::TimedOut),
            frame = self.stream.recv_frame() => Ok(frame),
        };
        let outcome = match frame {
            Err(outcome) => outcome,
            Ok(Some((kind, data))) => {
                let channel = match kind {
                    PayloadType::StdErr => "stderr",
                    PayloadType::Output if self.separate => "stdout",
                    _ => "combined",
                };
                self.delivered += data.len() as u64;
                return Some(CommandChunk { channel, data });
            }
            Ok(None)
                if self.stream.lagged()
                    || !matches!(
                        self.session.close_reason(),
                        Some(CloseReason::AgentClosed { .. })
                    ) =>
            {
                CommandOutcome::Interrupted
            }
            Ok(None) if self.session.exit_code().is_some() => CommandOutcome::Exited,
            Ok(None) => CommandOutcome::UnknownExit,
        };
        self.outcome = Some(outcome);
        self.stop.take();
        None
    }

    /// Settle once. Early finish interrupts delivery. The summary has empty
    /// output because the caller already owns all delivered chunks.
    pub async fn finish(&mut self) -> CommandResult {
        if let Some(result) = &self.result {
            return result.clone();
        }
        let outcome = *self
            .outcome
            .get_or_insert(if Instant::now() >= self.deadline {
                CommandOutcome::TimedOut
            } else {
                CommandOutcome::Interrupted
            });
        self.stop.take();
        self.stream.discard();
        let cleanup_error = (&mut self.release)
            .await
            .unwrap_or_else(|_| Some(Failure::new("terminate", "unknown")));
        let failure = match outcome {
            CommandOutcome::TimedOut => Some("timeout"),
            CommandOutcome::Interrupted => Some("interrupted"),
            CommandOutcome::Truncated => Some("limit"),
            CommandOutcome::UnknownExit => Some("unknown_exit"),
            CommandOutcome::Exited => None,
        }
        .map(|class| Failure {
            cleanup: cleanup_error.clone().map(Box::new),
            ..Failure::new("capture", class)
        });
        let result = CommandResult {
            outcome,
            failure,
            cleanup_error,
            exit_code: self.session.exit_code(),
            output: Bytes::new(),
            delivered_bytes: self.delivered,
        };
        self.result = Some(result.clone());
        result
    }
}

impl std::fmt::Debug for CommandResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CommandResult")
            .field("delivered_bytes", &self.delivered_bytes)
            .field("exit_code", &self.exit_code)
            .field("outcome", &self.outcome)
            .field("cleanup_failed", &self.cleanup_error.is_some())
            .finish_non_exhaustive()
    }
}
