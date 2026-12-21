// SPDX-License-Identifier: Apache-2.0
//! `krishiv mcp` as a function: the stdio server both the command line (`krishiv mcp`) and the
//! Python wheel (`krishiv-mcp`) run, so the refusals and their messages are one.

use std::path::PathBuf;

use crate::{KrishivMcpServer, McpConfig, gate};

/// What a refused start says and the exit code it carries (1).
fn refusal(data: &std::path::Path, allow_root: bool) -> Option<String> {
    if gate::is_root() && !allow_root {
        return Some("refusing to run as root; pass --allow-root to override".to_owned());
    }
    if !data.is_dir() {
        return Some(format!("--data {} is not a directory", data.display()));
    }
    None
}

/// Serves the read-only query tools over `data` on stdio until the client closes it. Returns the
/// exit code: 0 after a clean close, 1 for a refused start (running as root without `allow_root`,
/// `data` not a directory) or a failure, whose message goes to stderr as `krishiv mcp: <why>`.
/// Nothing but protocol messages is written to stdout.
#[must_use]
#[expect(
    clippy::print_stderr,
    reason = "the command's own stderr is its interface"
)]
pub fn run_stdio(data: PathBuf, allow_root: bool) -> i32 {
    if let Some(why) = refusal(&data, allow_root) {
        eprintln!("krishiv mcp: {why}");
        return 1;
    }
    let runtime = match tokio::runtime::Runtime::new() {
        Ok(r) => r,
        Err(e) => {
            eprintln!("krishiv mcp: {e}");
            return 1;
        }
    };
    let server = KrishivMcpServer::with_tools(McpConfig::new(data));
    let result = runtime.block_on(async {
        let running = server.serve_stdio().await.map_err(|e| e.to_string())?;
        running
            .waiting()
            .await
            .map(|_| ())
            .map_err(|e| e.to_string())
    });
    match result {
        Ok(()) => 0,
        Err(e) => {
            eprintln!("krishiv mcp: {e}");
            1
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_missing_data_directory_is_refused_with_the_clis_message() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("nope");
        let why = refusal(&missing, true).unwrap();
        assert_eq!(
            why,
            format!("--data {} is not a directory", missing.display())
        );
        assert_eq!(run_stdio(missing, true), 1);
        assert!(refusal(dir.path(), true).is_none());
    }
}
