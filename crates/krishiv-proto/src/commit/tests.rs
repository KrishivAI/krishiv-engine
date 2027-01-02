// SPDX-License-Identifier: Apache-2.0
//! The settle table of a commit, on a real directory.

use super::*;

fn intent(target: &Path, key: &str) -> Intent {
    let write = write_id(key);
    let mut writer = DataWriter::new(target, &write, 1).unwrap();
    writer.add(&["1\ta".to_owned(), "2\tb".to_owned()]).unwrap();
    let file = writer.finish().unwrap();
    assert_eq!((file.rows, file.bytes), (2, 8));
    Intent {
        query: 7,
        write,
        base: head(target).unwrap(),
        files: vec![file],
    }
}

fn names(dir: &Path) -> Vec<String> {
    let entries = std::fs::read_dir(dir).unwrap();
    let mut names: Vec<String> = entries
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort_unstable();
    names
}

const FIRST: Attempt = Attempt::Committed {
    version: 1,
    rows: 2,
};

#[test]
fn a_write_is_committed_once_however_often_it_is_tried() {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path();
    let mine = intent(target, "a");
    assert_eq!(attempt(target, &mine, 1, true).unwrap(), FIRST);
    assert_eq!(attempt(target, &mine, 2, false).unwrap(), FIRST);
    // A log that lost the intent: the query ran again and has other files and a newer base.
    let again = intent(target, "a");
    assert_eq!(again.base, 1);
    assert_eq!(attempt(target, &again, 2, true).unwrap(), FIRST);
    assert_eq!(names(&commits(target)).len(), 1);
    // Only the committed file stays.
    assert_eq!(clean(target, &mine.write).unwrap(), 1);
    assert_eq!(names(&data(target)), [mine.files[0].name.clone()]);
}

#[test]
fn another_writer_moves_the_target_and_both_get_in() {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path();
    let mut mine = intent(target, "a");
    let other = intent(target, "b");
    assert_eq!(attempt(target, &other, 1, true).unwrap(), FIRST);
    assert_eq!(attempt(target, &mine, 1, false).unwrap(), Attempt::Moved(1));
    mine.base = 1;
    let second = Attempt::Committed {
        version: 2,
        rows: 2,
    };
    assert_eq!(attempt(target, &mine, 1, true).unwrap(), second);
    assert_eq!(names(&commits(target)).len(), 2);
}

#[test]
fn a_write_whose_versions_are_gone_is_not_tried_again() {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path();
    let mine = intent(target, "a");
    for key in ["b", "c"] {
        attempt(target, &intent(target, key), 1, true).unwrap();
    }
    std::fs::remove_file(version_file(target, 1)).unwrap();
    // The write may have been version 1.
    let tried = attempt(target, &mine, 1, false).unwrap();
    assert!(matches!(tried, Attempt::Unknown(_)), "{tried:?}");
    // A leader that has sent nothing yet knows that it was not.
    assert_eq!(attempt(target, &mine, 1, true).unwrap(), Attempt::Moved(2));
    // A target that went back to an older state may have had it as well.
    let later = Intent { base: 3, ..mine };
    let tried = attempt(target, &later, 1, true).unwrap();
    assert!(matches!(tried, Attempt::Unknown(_)), "{tried:?}");
}

#[test]
fn of_many_writers_at_once_each_gets_one_version() {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path();
    let writers: Vec<Intent> = (0..8).map(|i| intent(target, &i.to_string())).collect();
    std::thread::scope(|scope| {
        for mut mine in writers {
            scope.spawn(move || {
                loop {
                    match attempt(target, &mine, 1, true).unwrap() {
                        Attempt::Committed { .. } => return,
                        Attempt::Moved(head) => mine.base = head,
                        Attempt::Unknown(why) => panic!("{why}"),
                    }
                }
            });
        }
    });
    let all = versions(target).unwrap();
    assert_eq!(all, (1..=8).collect::<Vec<_>>());
    for i in 0..8 {
        let write = write_id(&i.to_string());
        assert!(find(target, &all, &write).unwrap().is_some());
        clean(target, &write).unwrap();
    }
    assert_eq!(names(&data(target)).len(), 8);
    assert_eq!(names(&commits(target)).len(), 8);
}
