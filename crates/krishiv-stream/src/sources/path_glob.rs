// SPDX-License-Identifier: Apache-2.0
//! The default path matching of the `cloudFiles` format, used unless
//! `cloudFiles.useStrictGlobber` is true. It is looser than Spark's: a path with wildcards is a
//! prefix filter. A trailing slash is dropped, `*` also crosses `/`, and any text may follow the
//! pattern, so `/a/*/c/` matches `/a/b/x/y/c/file.txt` and `/a/b/c_file.txt`. A path without
//! wildcards is a directory: `/a/b` matches what is below `/a/b/` only.
//!
//! The documentation gives examples, not a grammar. Not shown there, chosen here: `?` and a
//! class match one character other than `/`; `!` negates a class as `^` does; braces nest; `\`
//! takes the next character literally.
//!
//! Matching runs all alternatives side by side, so its time is bounded by the pattern's length
//! times the path's, whatever the pattern.

/// A path pattern that cannot be read, with the reason in words for the user.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct PathGlobError(&'static str);

/// One step of the compiled pattern.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Step {
    /// This character.
    Char(char),
    /// One character other than `/`.
    One,
    /// Any text, `/` included.
    Star,
    /// One character other than `/`, inside (or, negated, outside) the ranges.
    Class {
        negated: bool,
        ranges: Vec<(char, char)>,
    },
    /// Go on at each of these steps.
    Split(Vec<usize>),
    /// Go on at this step.
    Jump(usize),
}

/// A brace group that is still open while the pattern is compiled.
struct OpenGroup {
    /// The group's `Split` step.
    split: usize,
    /// Where each alternative starts.
    starts: Vec<usize>,
    /// The `Jump` at the end of each alternative but the last.
    jumps: Vec<usize>,
}

/// A compiled `cloudFiles` input path under the default matching rules.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PathGlob {
    steps: Vec<Step>,
    base: String,
    wildcards: bool,
}

impl PathGlob {
    /// Compiles `path`.
    ///
    /// # Errors
    /// A `[` or `{` that is not closed, a `}` without its `{`, an empty or reversed class, or a
    /// `\` at the end.
    pub fn parse(path: &str) -> Result<Self, PathGlobError> {
        let trimmed = path.trim_end_matches('/');
        let mut steps = Vec::new();
        let mut open: Vec<OpenGroup> = Vec::new();
        let mut literal = String::new();
        let mut wildcards = false;
        let mut chars = trimmed.chars();
        while let Some(c) = chars.next() {
            wildcards |= matches!(c, '*' | '?' | '[' | '{');
            match c {
                '*' => steps.push(Step::Star),
                '?' => steps.push(Step::One),
                '[' => steps.push(class(&mut chars)?),
                '{' => {
                    open.push(OpenGroup {
                        split: steps.len(),
                        starts: vec![steps.len() + 1],
                        jumps: Vec::new(),
                    });
                    steps.push(Step::Split(Vec::new()));
                }
                '}' => {
                    let group = open.pop().ok_or(PathGlobError("a '}' has no '{'"))?;
                    let end = steps.len();
                    for jump in group.jumps {
                        if let Some(step) = steps.get_mut(jump) {
                            *step = Step::Jump(end);
                        }
                    }
                    if let Some(step) = steps.get_mut(group.split) {
                        *step = Step::Split(group.starts);
                    }
                }
                ',' if !open.is_empty() => {
                    if let Some(group) = open.last_mut() {
                        group.jumps.push(steps.len());
                        group.starts.push(steps.len() + 1);
                    }
                    // Its target is known at the closing brace.
                    steps.push(Step::Jump(0));
                }
                _ => {
                    let c = if c == '\\' {
                        chars
                            .next()
                            .ok_or(PathGlobError("a '\\' has no character after it"))?
                    } else {
                        c
                    };
                    if !wildcards {
                        literal.push(c);
                    }
                    steps.push(Step::Char(c));
                }
            }
        }
        if !open.is_empty() {
            return Err(PathGlobError("a '{' is not closed"));
        }
        let base = if wildcards {
            literal
                .rfind('/')
                .and_then(|at| literal.get(..=at))
                .unwrap_or_default()
                .to_owned()
        } else {
            steps.push(Step::Char('/'));
            literal + "/"
        };
        Ok(Self {
            steps,
            base,
            wildcards,
        })
    }

    /// Whether the path has wildcards.
    #[must_use]
    pub fn has_wildcards(&self) -> bool {
        self.wildcards
    }

    /// The deepest directory that holds every match, ending in `/` (empty for a relative pattern
    /// whose first part has a wildcard): where a listing starts.
    #[must_use]
    pub fn base(&self) -> &str {
        &self.base
    }

    /// Whether the file at `path` belongs to the input.
    #[must_use]
    pub fn matches(&self, path: &str) -> bool {
        let mut now = vec![false; self.steps.len()];
        let mut todo = vec![0];
        if self.reach(&mut todo, &mut now) {
            return true;
        }
        for c in path.chars() {
            todo.clear();
            for (at, step) in self.steps.iter().enumerate() {
                if !now.get(at).copied().unwrap_or_default() {
                    continue;
                }
                match step {
                    Step::Star => todo.push(at),
                    Step::Char(want) if *want == c => todo.push(at + 1),
                    Step::One if c != '/' => todo.push(at + 1),
                    Step::Class { negated, ranges }
                        if c != '/'
                            && ranges.iter().any(|(lo, hi)| (*lo..=*hi).contains(&c))
                                != *negated =>
                    {
                        todo.push(at + 1);
                    }
                    _ => {}
                }
            }
            if todo.is_empty() {
                return false;
            }
            now.fill(false);
            if self.reach(&mut todo, &mut now) {
                return true;
            }
        }
        false
    }

    /// Marks in `now` every step reachable from `todo` without reading a character. True when the
    /// end of the pattern is among them: what is left of the path does not matter then.
    fn reach(&self, todo: &mut Vec<usize>, now: &mut [bool]) -> bool {
        while let Some(at) = todo.pop() {
            let (Some(step), Some(seen)) = (self.steps.get(at), now.get_mut(at)) else {
                return true;
            };
            if std::mem::replace(seen, true) {
                continue;
            }
            match step {
                Step::Star => todo.push(at + 1),
                Step::Split(starts) => todo.extend(starts),
                Step::Jump(to) => todo.push(*to),
                Step::Char(_) | Step::One | Step::Class { .. } => {}
            }
        }
        false
    }
}

/// Reads a class after its `[`, up to and including the `]`.
fn class(chars: &mut std::str::Chars<'_>) -> Result<Step, PathGlobError> {
    const OPEN: PathGlobError = PathGlobError("a '[' is not closed");
    let mut ranges = Vec::new();
    let mut next = chars.next().ok_or(OPEN)?;
    let negated = matches!(next, '^' | '!');
    if negated {
        next = chars.next().ok_or(OPEN)?;
    }
    while next != ']' {
        let lo = if next == '\\' {
            chars.next().ok_or(OPEN)?
        } else {
            next
        };
        next = chars.next().ok_or(OPEN)?;
        let mut hi = lo;
        if next == '-' {
            next = chars.next().ok_or(OPEN)?;
            if next == ']' {
                // A '-' before the ']' stands for itself.
                ranges.push(('-', '-'));
            } else {
                hi = if next == '\\' {
                    chars.next().ok_or(OPEN)?
                } else {
                    next
                };
                next = chars.next().ok_or(OPEN)?;
            }
        }
        if hi < lo {
            return Err(PathGlobError("a range in '[...]' is reversed"));
        }
        ranges.push((lo, hi));
    }
    if ranges.is_empty() {
        return Err(PathGlobError("a '[...]' is empty"));
    }
    Ok(Step::Class { negated, ranges })
}

#[cfg(test)]
mod tests;
