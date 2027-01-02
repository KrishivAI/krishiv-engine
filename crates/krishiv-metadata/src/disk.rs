// SPDX-License-Identifier: Apache-2.0
//! A model of a disk for the tests: what a process sees, and what is left of
//! it after the process is killed or the power is lost.
//!
//! - **Names are apart from contents.** A created, renamed or removed name
//!   is pending until its folder is synced. After a power loss each pending
//!   change is there or not, in any combination.
//! - **Contents are pending until the file is synced.** After a power loss
//!   the file has the old bytes, the new ones, or some blocks of each, and it
//!   can be longer than its data: the rest is zeros.
//! - A process that is killed loses nothing: the next one sees all of it,
//!   still pending.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::io;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::rc::Rc;

use crate::coordinator::{Ids, Started, start};
use crate::log::Names;
use crate::log::fs::Fs;
use crate::{LogError, LogView};

/// The coordinator's folder in the model.
pub(crate) const DIR: &str = "/c";
/// The version that the tests write.
pub(crate) const VERSION: &str = "0.4.0";

type Bytes = Rc<Vec<u8>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Node {
    Dir,
    File(usize),
}

#[derive(Debug, Clone)]
enum NameChange {
    Insert(String, Node),
    Remove(String),
    Rename(String, String, Node),
}

impl NameChange {
    fn apply(&self, names: &mut BTreeMap<String, Node>) {
        match self {
            Self::Insert(name, node) => {
                names.insert(name.clone(), *node);
            }
            Self::Remove(name) => {
                names.remove(name);
            }
            Self::Rename(from, to, node) => {
                names.remove(from);
                names.insert(to.clone(), *node);
            }
        }
    }
}

#[derive(Debug, Clone, Default)]
struct Folder {
    durable: BTreeMap<String, Node>,
    seen: BTreeMap<String, Node>,
    pending: Vec<NameChange>,
}

#[derive(Debug, Clone, Default)]
struct Inode {
    durable: Bytes,
    seen: Bytes,
    /// The bytes written since the last sync.
    written: Option<Range<usize>>,
}

impl Inode {
    /// What the file can hold after a power loss.
    fn after_power_loss(&self) -> Vec<Bytes> {
        let mut all = vec![Rc::clone(&self.durable)];
        let mut add = |bytes: Bytes| {
            if !all.contains(&bytes) {
                all.push(bytes);
            }
        };
        add(Rc::clone(&self.seen));
        let Some(range) = self.written.clone() else {
            return all;
        };
        // The new length, with only this part of the write.
        let with = |part: Range<usize>| {
            let mut bytes = self.durable.to_vec();
            bytes.resize(self.seen.len(), 0);
            bytes[part.clone()].copy_from_slice(&self.seen[part]);
            Rc::new(bytes)
        };
        add(with(range.start..range.start));
        let middle = usize::midpoint(range.start, range.end);
        add(with(range.start..middle));
        add(with(middle..range.end));
        if self.seen.len() > self.durable.len() && middle > self.durable.len() {
            add(Rc::new(self.seen[..middle].to_vec()));
        }
        for block in [512, 4 * 1024, 64 * 1024] {
            // The first block boundary in the write: one side of it arrived.
            let boundary = range.start.next_multiple_of(block);
            if boundary > range.start && boundary < range.end {
                add(with(range.start..boundary));
                add(with(boundary..range.end));
            }
        }
        all
    }
}

/// The disk. A clone is a snapshot.
#[derive(Debug, Clone)]
pub(crate) struct Disk {
    folders: RefCell<BTreeMap<PathBuf, Folder>>,
    inodes: RefCell<Vec<Inode>>,
    steps: Cell<usize>,
    /// The step that is not done any more.
    stop: Cell<Option<usize>>,
    /// How a sync of the folder above [`DIR`] fails.
    pub(crate) above_fails: Cell<Option<io::ErrorKind>>,
}

impl Disk {
    /// A disk with an empty folder [`DIR`].
    pub(crate) fn new() -> Self {
        Self {
            folders: RefCell::new(BTreeMap::from([(PathBuf::from(DIR), Folder::default())])),
            inodes: RefCell::default(),
            steps: Cell::new(0),
            stop: Cell::new(None),
            above_fails: Cell::new(None),
        }
    }

    /// A disk after some starts, with the number of the start in its ids.
    pub(crate) fn after(starts: u8, roll: u64) -> Self {
        let disk = Self::new();
        for n in 1..=starts {
            disk.start(n, roll).unwrap();
        }
        disk
    }

    pub(crate) fn names() -> Names {
        Names::new(Path::new(DIR))
    }

    /// One start.
    pub(crate) fn start(&self, n: u8, roll: u64) -> Result<Started, LogError> {
        start(self, &Self::names(), &ids(n), VERSION, roll)
    }

    /// The log as a reader sees it.
    pub(crate) fn view(&self) -> Result<Option<LogView>, LogError> {
        crate::coordinator::read_with(self, Path::new(DIR))
    }

    /// A start that stops before step `stop`. `None` when it had no more
    /// steps than that.
    pub(crate) fn start_until(&self, stop: usize, n: u8, roll: u64) -> Option<Self> {
        let disk = self.clone();
        disk.steps.set(0);
        disk.stop.set(Some(stop));
        let result = disk.start(n, roll);
        let stopped = disk.steps.get() == usize::MAX;
        assert_eq!(result.is_err(), stopped, "at step {stop}: {result:?}");
        disk.steps.set(0);
        disk.stop.set(None);
        stopped.then_some(disk)
    }

    /// Every disk that a power loss can leave of this one.
    pub(crate) fn after_power_loss(&self) -> Vec<Self> {
        let folders = self.folders.borrow();
        let inodes = self.inodes.borrow();
        let mut contents: Vec<Vec<Inode>> = vec![Vec::new()];
        for inode in inodes.iter() {
            let options = inode.after_power_loss();
            contents = contents
                .iter()
                .flat_map(|before| {
                    options.iter().map(|bytes| {
                        let mut all = before.clone();
                        all.push(Inode {
                            durable: Rc::clone(bytes),
                            seen: Rc::clone(bytes),
                            written: None,
                        });
                        all
                    })
                })
                .collect();
        }
        let mut names: Vec<BTreeMap<PathBuf, Folder>> = vec![BTreeMap::new()];
        for (path, folder) in folders.iter() {
            assert!(folder.pending.len() < 8, "too many pending names");
            let mut options: Vec<BTreeMap<String, Node>> = Vec::new();
            for chosen in 0..1_u32 << folder.pending.len() {
                let mut left = folder.durable.clone();
                for (bit, change) in folder.pending.iter().enumerate() {
                    if chosen >> bit & 1 == 1 {
                        change.apply(&mut left);
                    }
                }
                if !options.contains(&left) {
                    options.push(left);
                }
            }
            names = names
                .iter()
                .flat_map(|before| {
                    options.iter().map(|left| {
                        let mut all = before.clone();
                        // A folder without a name is gone. The one above
                        // comes first in this order.
                        let above = path.parent().and_then(|above| all.get(above));
                        let name = path.file_name().unwrap().to_str().unwrap();
                        if path == Path::new(DIR)
                            || above.is_some_and(|a| a.seen.contains_key(name))
                        {
                            all.insert(
                                path.clone(),
                                Folder {
                                    durable: left.clone(),
                                    seen: left.clone(),
                                    pending: Vec::new(),
                                },
                            );
                        }
                        all
                    })
                })
                .collect();
        }
        names
            .iter()
            .flat_map(|folders| {
                contents.iter().map(|inodes| Self {
                    folders: RefCell::new(folders.clone()),
                    inodes: RefCell::new(inodes.clone()),
                    steps: Cell::new(0),
                    stop: Cell::new(None),
                    above_fails: Cell::new(None),
                })
            })
            .collect()
    }

    /// All files and their bytes.
    pub(crate) fn files(&self) -> BTreeMap<PathBuf, Vec<u8>> {
        let inodes = self.inodes.borrow();
        let mut files = BTreeMap::new();
        for (path, folder) in self.folders.borrow().iter() {
            for (name, node) in &folder.seen {
                if let Node::File(inode) = node {
                    files.insert(path.join(name), inodes[*inode].seen.to_vec());
                }
            }
        }
        files
    }

    /// Puts a durable file on the disk, or takes it away, without a step.
    pub(crate) fn put(&self, path: &Path, bytes: Option<Vec<u8>>) {
        let mut folders = self.folders.borrow_mut();
        let mut inodes = self.inodes.borrow_mut();
        let folder = folders.get_mut(path.parent().unwrap()).unwrap();
        let name = path.file_name().unwrap().to_str().unwrap().to_owned();
        if let Some(bytes) = bytes {
            let bytes = Rc::new(bytes);
            let node = Node::File(inodes.len());
            inodes.push(Inode {
                durable: Rc::clone(&bytes),
                seen: bytes,
                written: None,
            });
            folder.durable.insert(name.clone(), node);
            folder.seen.insert(name, node);
        } else {
            folder.durable.remove(&name);
            folder.seen.remove(&name);
        }
    }

    fn check(&self) -> io::Result<()> {
        if self.steps.get() == usize::MAX {
            return Err(io::Error::other("stopped"));
        }
        Ok(())
    }

    fn step(&self) -> io::Result<()> {
        self.check()?;
        if self.stop.get() == Some(self.steps.get()) {
            self.steps.set(usize::MAX);
            return self.check();
        }
        self.steps.set(self.steps.get() + 1);
        Ok(())
    }

    fn change_name(&self, path: &Path, change: NameChange) -> io::Result<()> {
        self.step()?;
        let mut folders = self.folders.borrow_mut();
        let folder = folder_of(&mut folders, path)?;
        change.apply(&mut folder.seen);
        folder.pending.push(change);
        Ok(())
    }

    fn inode(&self, path: &Path) -> io::Result<usize> {
        self.check()?;
        let mut folders = self.folders.borrow_mut();
        match folder_of(&mut folders, path)?.seen.get(&name_of(path)) {
            Some(Node::File(inode)) => Ok(*inode),
            _ => Err(io::ErrorKind::NotFound.into()),
        }
    }

    fn change(&self, inode: usize, written: Range<usize>, change: impl FnOnce(&mut Vec<u8>)) {
        let mut inodes = self.inodes.borrow_mut();
        let inode = &mut inodes[inode];
        change(Rc::make_mut(&mut inode.seen));
        inode.written = Some(match inode.written.take() {
            Some(w) => w.start.min(written.start)..w.end.max(written.end),
            None => written,
        });
    }

    fn sync(&self, inode: usize) -> io::Result<()> {
        self.step()?;
        let mut inodes = self.inodes.borrow_mut();
        let inode = &mut inodes[inode];
        inode.durable = Rc::clone(&inode.seen);
        inode.written = None;
        Ok(())
    }
}

fn name_of(path: &Path) -> String {
    path.file_name().unwrap().to_str().unwrap().to_owned()
}

fn folder_of<'a>(
    folders: &'a mut BTreeMap<PathBuf, Folder>,
    path: &Path,
) -> io::Result<&'a mut Folder> {
    path.parent()
        .and_then(|above| folders.get_mut(above))
        .ok_or_else(|| io::ErrorKind::NotFound.into())
}

/// The ids of start `n`.
pub(crate) fn ids(n: u8) -> Ids {
    Ids {
        volume_id: [0x10 + n; 16],
        cluster_id: [0x50 + n; 16],
        batch_id: [0x90 + n; 16],
        process_start: 0xd000_0000_0000_0000 + u64::from(n),
    }
}

impl Fs for Disk {
    fn create_dir(&self, path: &Path) -> io::Result<()> {
        if self.is_dir(path) {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        self.change_name(path, NameChange::Insert(name_of(path), Node::Dir))?;
        self.folders
            .borrow_mut()
            .insert(path.to_path_buf(), Folder::default());
        Ok(())
    }

    fn list(&self, path: &Path) -> io::Result<Vec<String>> {
        self.check()?;
        match self.folders.borrow().get(path) {
            Some(folder) => Ok(folder.seen.keys().cloned().collect()),
            None => Err(io::ErrorKind::NotFound.into()),
        }
    }

    fn is_dir(&self, path: &Path) -> bool {
        self.folders.borrow().contains_key(path)
    }

    fn read(&self, path: &Path, _limit: u64) -> io::Result<Vec<u8>> {
        let inode = self.inode(path)?;
        Ok(self.inodes.borrow()[inode].seen.to_vec())
    }

    fn create(&self, path: &Path, bytes: &[u8]) -> io::Result<()> {
        if self.inode(path).is_ok() {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        let inode = self.inodes.borrow().len();
        self.change_name(path, NameChange::Insert(name_of(path), Node::File(inode)))?;
        self.inodes.borrow_mut().push(Inode::default());
        self.step()?;
        self.change(inode, 0..bytes.len(), |b| b.extend(bytes));
        self.sync(inode)
    }

    fn write_at(&self, path: &Path, offset: u64, bytes: &[u8]) -> io::Result<()> {
        let inode = self.inode(path)?;
        self.step()?;
        let start = usize::try_from(offset).map_err(io::Error::other)?;
        let end = start + bytes.len();
        self.change(inode, start..end, |b| {
            if b.len() < end {
                b.resize(end, 0);
            }
            b[start..end].copy_from_slice(bytes);
        });
        self.sync(inode)
    }

    fn truncate(&self, path: &Path, length: u64) -> io::Result<()> {
        let inode = self.inode(path)?;
        self.step()?;
        let length = usize::try_from(length).map_err(io::Error::other)?;
        let mut inodes = self.inodes.borrow_mut();
        Rc::make_mut(&mut inodes[inode].seen).truncate(length);
        drop(inodes);
        self.sync(inode)
    }

    fn sync_file(&self, path: &Path) -> io::Result<()> {
        self.sync(self.inode(path)?)
    }

    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        self.check()?;
        if !self.is_dir(path) {
            // Above the coordinator's folder.
            return self.above_fails.get().map_or(Ok(()), |e| Err(e.into()));
        }
        self.step()?;
        let mut folders = self.folders.borrow_mut();
        let folder = folders.get_mut(path).unwrap();
        folder.durable = folder.seen.clone();
        folder.pending.clear();
        Ok(())
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        let node = Node::File(self.inode(from)?);
        self.change_name(to, NameChange::Rename(name_of(from), name_of(to), node))
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.inode(path)?;
        self.change_name(path, NameChange::Remove(name_of(path)))
    }
}
