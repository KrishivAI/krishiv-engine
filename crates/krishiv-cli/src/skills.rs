// SPDX-License-Identifier: Apache-2.0
//! `krishiv skills install`: copies the Krishiv agent skills that match this
//! CLI's version into a project or a coding agent's user folder.
//!
//! The skills come from the `krishiv-agent-skills` repository through the
//! user's own `git`. That repository has its own version numbers, so the tag
//! used is the newest one whose `versions.toml` names this CLI's version as the
//! engine version. No other version is ever installed.

use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;

use clap::{Args, Subcommand, ValueEnum};

/// Repository the skills are installed from.
const SKILLS_REPOSITORY: &str = "https://github.com/KrishivAI/krishiv-agent-skills.git";

/// Arguments of `krishiv skills`.
#[derive(Args, Debug)]
pub(crate) struct SkillsArgs {
    #[command(subcommand)]
    command: SkillsCommand,
}

#[derive(Subcommand, Debug)]
enum SkillsCommand {
    /// Install the agent skills that match this CLI's version.
    Install(InstallArgs),
}

/// Arguments of `krishiv skills install`.
#[derive(Args, Debug)]
struct InstallArgs {
    /// Install into this coding agent's user folder, for all of its projects.
    #[arg(long, value_enum, conflicts_with = "project")]
    client: Option<Client>,
    /// Install into `.agents/skills/` of the current directory (the default).
    #[arg(long)]
    project: bool,
    /// Git repository to install from instead of the published one (tests).
    #[arg(long, hide = true, default_value = SKILLS_REPOSITORY)]
    source: String,
}

/// A coding agent with a user-level skills folder.
#[derive(Clone, Copy, Debug, ValueEnum)]
enum Client {
    Claude,
    Codex,
    Cursor,
    Copilot,
    Gemini,
}

impl Client {
    /// Skills folder below the home directory, as each client documents it.
    const fn folder(self) -> &'static str {
        match self {
            Self::Claude => ".claude/skills",
            Self::Codex => ".agents/skills",
            Self::Cursor => ".cursor/skills",
            Self::Copilot => ".copilot/skills",
            Self::Gemini => ".gemini/skills",
        }
    }
}

/// One file of a skill.
struct SkillFile {
    content: Vec<u8>,
    executable: bool,
}

/// The files of each skill, by skill name and then by path inside the skill.
type Skills = BTreeMap<String, BTreeMap<PathBuf, SkillFile>>;

/// Runs `krishiv skills` and returns the exit status.
pub(crate) fn run(args: &SkillsArgs) -> i32 {
    let SkillsCommand::Install(args) = &args.command;
    match install(args) {
        Ok(()) => 0,
        Err(message) => {
            report(&message);
            1
        }
    }
}

#[expect(clippy::print_stderr, reason = "CLI error output")]
fn report(message: &str) {
    eprintln!("krishiv: {message}");
}

fn install(args: &InstallArgs) -> Result<(), String> {
    let destination = destination(args.client)?;
    let (tag, skills) = fetch(&args.source, env!("CARGO_PKG_VERSION"))?;

    // Every conflict is found before anything is written.
    let mut missing = Vec::new();
    for (name, files) in &skills {
        let target = destination.join(name);
        if fs::symlink_metadata(&target).is_err() {
            missing.push((name, files));
        } else if !same_folder(&target, files)? {
            return Err(format!(
                "{} already exists and differs from the skill in tag {tag}; \
                 remove it and run the command again (nothing was installed)",
                target.display()
            ));
        }
    }

    if !missing.is_empty() {
        write_skills(&destination, &missing)?;
    }
    writeln!(
        std::io::stdout(),
        "{} skills from tag {tag} in {} ({} new, {} already there)",
        skills.len(),
        destination.display(),
        missing.len(),
        skills.len() - missing.len()
    )
    .map_err(|e| format!("cannot write to standard output: {e}"))
}

fn destination(client: Option<Client>) -> Result<PathBuf, String> {
    if let Some(client) = client {
        let home = std::env::home_dir()
            .filter(|home| home.is_absolute())
            .ok_or("cannot find the home directory")?;
        return Ok(home.join(client.folder()));
    }
    // A link here could lead a project install into a user-level folder.
    for path in [".agents", ".agents/skills"] {
        if fs::symlink_metadata(path).is_ok_and(|m| m.is_symlink()) {
            return Err(format!(
                "{path} is a symbolic link; a project install writes only inside the project"
            ));
        }
    }
    Ok(PathBuf::from(".agents/skills"))
}

/// Runs `git` in `repository` and returns its standard output.
fn git(repository: &Path, args: &[&OsStr]) -> Result<Vec<u8>, String> {
    let output = Command::new("git")
        .args(args)
        .current_dir(repository)
        .env("GIT_TERMINAL_PROMPT", "0")
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_OBJECT_DIRECTORY")
        .output()
        .map_err(|e| format!("cannot run `git`, which this command needs: {e}"))?;
    if output.status.success() {
        Ok(output.stdout)
    } else {
        Err(String::from_utf8_lossy(&output.stderr).trim().to_owned())
    }
}

/// Fetches the tags of `source` and reads the skills of the newest tag made for
/// engine `version`.
fn fetch(source: &str, version: &str) -> Result<(String, Skills), String> {
    let temp = tempfile::tempdir().map_err(|e| format!("cannot create a temporary folder: {e}"))?;
    let repository = temp.path();
    // A relative local path is relative to the caller, not to the temporary folder.
    let source = match fs::canonicalize(source) {
        Ok(path) => path.into_os_string(),
        Err(_) => source.into(),
    };
    git(
        repository,
        &["init".as_ref(), "--bare".as_ref(), "--quiet".as_ref()],
    )?;
    git(
        repository,
        &[
            "fetch".as_ref(),
            "--quiet".as_ref(),
            "--depth".as_ref(),
            "1".as_ref(),
            "--".as_ref(),
            &source,
            "refs/tags/*:refs/tags/*".as_ref(),
        ],
    )
    .map_err(|e| format!("cannot fetch the skills repository: {e}"))?;

    let listing = git(repository, &["tag".as_ref(), "--sort=-v:refname".as_ref()])?;
    let listing = String::from_utf8_lossy(&listing);
    let tags: Vec<&str> = listing.lines().collect();
    for tag in &tags {
        let spec = format!("refs/tags/{tag}:versions.toml");
        let Ok(versions) = git(
            repository,
            &["cat-file".as_ref(), "blob".as_ref(), spec.as_ref()],
        ) else {
            continue;
        };
        if engine_version(&String::from_utf8_lossy(&versions)) == Some(version) {
            return Ok(((*tag).to_owned(), read_skills(repository, tag)?));
        }
    }
    let found = if tags.is_empty() {
        "none".to_owned()
    } else {
        tags.join(", ")
    };
    Err(format!(
        "no skills tag matches Krishiv {version} (tags in the repository: {found}); nothing was installed"
    ))
}

/// The `version` of the `[engine]` table of `versions.toml`.
fn engine_version(versions: &str) -> Option<&str> {
    versions
        .lines()
        .map(str::trim)
        .skip_while(|line| *line != "[engine]")
        .skip(1)
        .take_while(|line| !line.starts_with('['))
        .find_map(|line| {
            let (key, value) = line.split_once('=')?;
            if key.trim() != "version" {
                return None;
            }
            value.trim().strip_prefix('"')?.split('"').next()
        })
}

/// Reads `skills/<name>/...` of `tag` from the object store, without a checkout.
fn read_skills(repository: &Path, tag: &str) -> Result<Skills, String> {
    let tree = format!("refs/tags/{tag}");
    let listing = git(
        repository,
        &[
            "ls-tree".as_ref(),
            "-r".as_ref(),
            "-z".as_ref(),
            tree.as_ref(),
            "--".as_ref(),
            "skills/".as_ref(),
        ],
    )?;
    let mut skills = Skills::new();
    for entry in listing.split(|b| *b == 0).filter(|entry| !entry.is_empty()) {
        let entry = std::str::from_utf8(entry)
            .map_err(|_| format!("tag {tag} has a file name that is not UTF-8"))?;
        let unusable = || format!("tag {tag} has an entry that cannot be installed: {entry}");
        let (info, path) = entry.split_once('\t').ok_or_else(unusable)?;
        let mut info = info.split(' ');
        let (Some(mode), Some("blob"), Some(object)) = (info.next(), info.next(), info.next())
        else {
            return Err(unusable());
        };
        let parts: Vec<&str> = path.split('/').collect();
        if parts.iter().any(|part| !safe_component(part)) || !matches!(mode, "100644" | "100755") {
            return Err(unusable());
        }
        // Files directly in `skills/` belong to no skill.
        let [_, name, rest @ ..] = parts.as_slice() else {
            continue;
        };
        if rest.is_empty() {
            continue;
        }
        let content = git(
            repository,
            &["cat-file".as_ref(), "blob".as_ref(), object.as_ref()],
        )?;
        skills.entry((*name).to_owned()).or_default().insert(
            rest.iter().collect(),
            SkillFile {
                content,
                executable: mode == "100755",
            },
        );
    }
    if skills.is_empty() {
        return Err(format!("tag {tag} holds no skills"));
    }
    Ok(skills)
}

/// Whether `part` is a plain file name on every platform.
fn safe_component(part: &str) -> bool {
    !matches!(part, "" | "." | "..")
        && !part.eq_ignore_ascii_case(".git")
        && !part.contains(['\\', ':'])
}

/// Whether the folder at `target` holds exactly `files`.
fn same_folder(target: &Path, files: &BTreeMap<PathBuf, SkillFile>) -> Result<bool, String> {
    let read_error = |e: std::io::Error| format!("cannot read {}: {e}", target.display());
    if !fs::symlink_metadata(target).map_err(read_error)?.is_dir() {
        return Ok(false);
    }
    let mut folders = vec![target.to_path_buf()];
    let mut seen = 0;
    while let Some(folder) = folders.pop() {
        for entry in fs::read_dir(&folder).map_err(read_error)? {
            let entry = entry.map_err(read_error)?;
            let kind = entry.file_type().map_err(read_error)?;
            let path = entry.path();
            if kind.is_dir() {
                folders.push(path);
                continue;
            }
            let expected = path.strip_prefix(target).ok().and_then(|p| files.get(p));
            let Some(expected) = expected.filter(|_| kind.is_file()) else {
                return Ok(false);
            };
            if fs::read(&path).map_err(read_error)? != expected.content {
                return Ok(false);
            }
            seen += 1;
        }
    }
    Ok(seen == files.len())
}

/// Writes each skill to a staging folder first, so that a failed write leaves no
/// partial skill behind.
fn write_skills(
    destination: &Path,
    skills: &[(&String, &BTreeMap<PathBuf, SkillFile>)],
) -> Result<(), String> {
    let error = |e: std::io::Error| format!("cannot write to {}: {e}", destination.display());
    fs::create_dir_all(destination).map_err(error)?;
    let staging = tempfile::tempdir_in(destination).map_err(error)?;
    for (name, files) in skills {
        for (path, file) in *files {
            let path = staging.path().join(name).join(path);
            if let Some(parent) = path.parent() {
                fs::create_dir_all(parent).map_err(error)?;
            }
            fs::write(&path, &file.content).map_err(error)?;
            if file.executable {
                make_executable(&path).map_err(error)?;
            }
        }
    }
    for (name, _) in skills {
        fs::rename(staging.path().join(name), destination.join(name)).map_err(error)?;
    }
    Ok(())
}

#[cfg(unix)]
fn make_executable(path: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(path, fs::Permissions::from_mode(0o755))
}

#[cfg(not(unix))]
fn make_executable(_path: &Path) -> std::io::Result<()> {
    Ok(())
}
