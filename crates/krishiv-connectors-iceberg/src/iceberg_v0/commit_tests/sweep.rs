// SPDX-License-Identifier: Apache-2.0
//! The commit loop's generated schedules (R:S3): seeded faults, foreign commits and late deliveries over
//! `commit_tests`' catalog and clock.

use super::*;

/// A small deterministic generator (splitmix64) for the schedule sweep.
struct Seeded(u64);

impl Seeded {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// Uniform in `0..n`.
    fn below(&mut self, n: usize) -> usize {
        usize::try_from(self.next() % u64::try_from(n).unwrap()).unwrap()
    }

    fn when(&mut self) -> When {
        match self.below(3) {
            0 => When::BeforeRequest(1 + self.below(5)),
            1 => When::AfterRequest(1 + self.below(5)),
            _ => When::BeforeLoad(1 + self.below(20)),
        }
    }
}

/// One generated schedule: a fault per request, up to three foreign commits
/// (on `main` or `dev`) at random points, failing loads, and held requests
/// landed at a random point or after the run.
/// Whether the run committed with statistics of this write.
fn sweep_one(seed: u64, version: u8) -> bool {
    let mut g = Seeded(seed);
    // One schedule in three merges on the first attempt (from the seed, so
    // the other draws, and the schedules, stay as they were).
    let merging = seed.is_multiple_of(3);
    // Every other schedule carries statistics over a sketched base (PR-54b),
    // and its foreign appends on `main` with an even id are sketched too.
    let sketched = seed % 2 == 1;
    let mut c = case_on(
        version,
        if merging { MERGE } else { &[] },
        sketched.then_some((0..100, 50..120)),
    );
    let mut faults: Vec<Fault> = (0..5)
        .map(|_| match g.below(11) {
            0 => Fault::LostResponse,
            1 => Fault::DelayedApply(g.below(8)),
            2 => Fault::Held,
            3 => Fault::Conflict409,
            4 => Fault::Stale400,
            5 => Fault::DuplicateId400,
            6 => Fault::Unauthorized401,
            7 => Fault::ServerErrorBeforeApply,
            8 => Fault::Duplicated,
            _ => Fault::Answer,
        })
        .collect();
    let mut main_foreign = Vec::new();
    for n in 0..g.below(4) {
        let id = 980 + i64::try_from(n).unwrap();
        let name = format!("s{n}.parquet");
        // v1 metadata keeps no refs, so other branches are v2 only.
        let branch = if g.below(3) == 0 && version > 1 {
            "dev"
        } else {
            "main"
        };
        if branch == "main" {
            main_foreign.push((id, format!("{id}|1|{name}")));
        }
        let foreign = foreign_full(
            &c.env,
            &c.clock,
            &c.base,
            &name,
            id,
            branch,
            None,
            (sketched && id % 2 == 0).then_some(0..300),
        );
        c.cat.on(g.when(), foreign);
    }
    // One schedule in four fails 4-8 loads, enough to outlast a conflict's
    // refresh (B1's shape: a conflict, then no successful load).
    let failing = if g.below(4) == 0 {
        4 + g.below(5)
    } else {
        g.below(3)
    };
    c.cat.fail_loads(failing);
    if g.below(2) == 0 {
        c.cat.land_held_at(g.when());
    }
    // One schedule in three rolls `main` back to the write's base (review-1
    // pass 2 P1), during the run or after it: a request settled as "not
    // applied" can then land.
    let rolled = g.below(3) == 0;
    let base = c.base.current_snapshot_id().unwrap();
    let roll_after = rolled && g.below(2) == 0;
    // On v1 those schedules hold the first request: the shape of the P1
    // (unknown, the branch moves, a known failure, the rollback, the held
    // request lands).
    if version == 1 && roll_after {
        faults[0] = Fault::Held;
    }
    c.cat.script(&faults);
    if rolled && !roll_after {
        c.cat.on(g.when(), rollback(base));
    }
    let schedule = format!(
        "seed {seed}: {faults:?}, rollback {rolled}, merging {merging}, sketched {sketched}"
    );
    let out = c.run();
    // PR-54b: a statistics file of this write survives the run only when the
    // committed metadata names it, or the write kept its files (unresolved,
    // or failed after an unknown answer).
    for p in &c.new.statistics_files {
        let named = |m: &TableMetadata| m.statistics_iter().any(|f| &f.statistics_path == p);
        let may_stay = match &out {
            Ok(m) => named(m),
            Err(e) => !e.message().contains("removed where possible"),
        };
        assert!(
            may_stay || !exists(p),
            "{schedule}: an abandoned statistics file {p} was left"
        );
    }
    assert_eq!(
        c.new.merged.len(),
        usize::from(merging),
        "{schedule}: merged only on the first attempt"
    );
    // Files the write produced before any late delivery.
    let data = exists(&c.data());
    let manifest = exists(&c.manifest());
    let merged = c.new.merged.iter().all(|m| exists(m));
    let list1 = exists(&c.list(1));
    let ours_now = |c: &Case| {
        c.cat.metadata().0.snapshots().any(|s| {
            s.summary().additional_properties.get(WRITE_ID_PROP) == Some(&OUR_KEY.to_owned())
        })
    };
    match &out {
        Ok(m) => {
            let s = m.snapshot_by_id(OURS);
            assert!(s.is_some(), "{schedule}");
            // Every manifest the committed list names exists (a merged
            // first attempt's list names the merged manifest, not the new
            // one it absorbed).
            let listed = s.map(|s| c.listed(s.manifest_list())).unwrap_or_default();
            assert!(
                data && listed.iter().all(|p| exists(p)),
                "{schedule}: a committed write's file deleted"
            );
        }
        Err(e) if e.error_class() == ErrorClass::KrishivIcebergCommitStateUnknown => {
            assert!(
                data && manifest && merged && list1,
                "{schedule}: an unresolved write deleted a file: {e}"
            );
        }
        // Every request known: never in the table, a rollback or not.
        Err(e) if e.message().contains("removed where possible") => {
            assert!(!ours_now(&c), "{schedule}: failed but committed: {e}");
        }
        Err(e) => {
            if e.message().contains("files were kept") {
                assert!(
                    data && manifest && merged,
                    "{schedule}: kept files deleted: {e}"
                );
            }
            assert!(
                rolled || !ours_now(&c),
                "{schedule}: failed but committed: {e}"
            );
        }
    }
    if roll_after {
        c.env.rt.block_on(async {
            let (m, _) = c.cat.metadata();
            let request = rollback(base)(m).await;
            assert!(c.cat.state.lock().unwrap().land(&request).is_ok());
        });
    }
    c.cat.land_held();
    // Delayed requests still pending land on later loads.
    for _ in 0..10 {
        let _ = c.env.rt.block_on(c.cat.load(true));
    }
    // A known failure lands later only through a rollback after an unknown
    // answer (the accepted remainder), never when every request was known.
    if let Err(e) = &out
        && e.error_class() != ErrorClass::KrishivIcebergCommitStateUnknown
        && (!rolled || e.message().contains("removed where possible"))
    {
        assert!(
            !ours_now(&c),
            "{schedule}: a known failure landed later: {e}"
        );
    }
    // The rows of `main`'s ancestry; reading them fails if a landed snapshot
    // names a deleted file.
    let (m, _) = c.cat.metadata();
    let ancestry = main_ancestry(&m);
    let mut expected: Vec<String> = vec![INIT.to_owned()];
    expected.extend(
        main_foreign
            .iter()
            .filter(|(id, _)| ancestry.contains(id))
            .map(|(_, row)| row.clone()),
    );
    if ancestry.contains(&OURS) {
        expected.push(MINE.to_owned());
    }
    expected.sort_by_key(|r| r.split('|').next().unwrap().parse::<i64>().unwrap());
    let expected: Vec<&str> = expected.iter().map(String::as_str).collect();
    c.check(&expected);
    // PR-54b: every statistics file the table names exists.
    for f in m.statistics_iter() {
        assert!(
            exists(&f.statistics_path),
            "{schedule}: the table names a deleted statistics file {}",
            f.statistics_path
        );
    }
    m.statistics_for_snapshot(OURS).is_some()
}

/// R:S3: generated schedules (seeded, on virtual time). After each: the
/// write in at most one snapshot; committed → its files there; a known
/// failure → never in the table, even after late deliveries; unknown →
/// nothing deleted; and once every held or delayed request has landed,
/// every live file listed once and the rows those of the commits that are
/// in the table, read through SQL and iceberg-rust's planning.
#[test]
fn generated_schedules_keep_the_invariants() {
    let with_statistics = (0..300).filter(|seed| sweep_one(*seed, 2)).count();
    assert!(
        with_statistics > 10,
        "{with_statistics} runs committed statistics"
    );
}

/// The sweep on a v1 table, where no sequence number stops a request settled
/// as "not applied" from landing after a rollback (review-1 pass 2 P1).
#[test]
fn generated_schedules_on_v1_keep_the_invariants() {
    let with_statistics = (0..200).filter(|seed| sweep_one(*seed, 1)).count();
    assert!(
        with_statistics > 10,
        "{with_statistics} runs committed statistics"
    );
}
