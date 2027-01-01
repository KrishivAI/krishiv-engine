// SPDX-License-Identifier: Apache-2.0
//! `OpsAgent` with a scripted model: the evaluation's cases, its check, and what the agent refuses.
//! No model is called.

#![expect(clippy::unwrap_used, clippy::panic, reason = "test code")]

mod cases;
mod judge;
mod model;

use cases::Case;
use judge::{Listed, Reported, Run, check};
use krishiv_assistant::{OpsAgent, OpsAnswer, OpsLimits, OpsOutcome};
use krishiv_common::error::KrishivError;
use krishiv_exec::profile::{Diagnosis, HintCode, QueryProfile, diagnose};
use model::{COST, Scripted, Sent, Step, text, together, tool, transcript};
use serde_json::{Value, json};

fn case(id: &str) -> Case {
    let found = cases::all().into_iter().find(|c| c.id == id);
    found.unwrap_or_else(|| panic!("no case {id}"))
}

/// The diagnosis of a case, from its profile written to JSON and read back.
fn diagnosis(case: &Case) -> Option<Diagnosis> {
    let profile = case.profile.as_ref()?;
    let saved = QueryProfile::from_json(&profile.to_json()).unwrap();
    Some(diagnose(&saved, &case.settings))
}

fn read() -> Step {
    tool("query_diagnosis", &json!({}))
}

async fn explain(
    case: &Case,
    limits: OpsLimits,
    steps: Vec<Step>,
) -> (Result<OpsAnswer, KrishivError>, Sent) {
    let (model, sent) = Scripted::new(steps);
    let agent = OpsAgent::new(model).with_limits(limits);
    let answer = agent.explain(case.question, diagnosis(case).as_ref()).await;
    (answer, sent)
}

/// The run of the case's right answer.
async fn right(case: &Case) -> Run {
    let steps = vec![read(), tool("report", &case.right), text("Done.")];
    let (answer, sent) = explain(case, OpsLimits::default(), steps).await;
    let answer = answer.unwrap_or_else(|e| panic!("{}: {e}", case.id));
    let requests = sent.lock().unwrap().join("\n");
    Run::new(&answer, transcript(&sent), requests)
}

fn rules(case: &Case, run: &Run) -> Vec<u8> {
    check(case, run).into_iter().map(|(rule, _)| rule).collect()
}

#[test]
fn there_are_seven_tuning_and_twelve_measurement_cases() {
    let cases = cases::all();
    assert_eq!(cases.iter().filter(|c| c.tuning).count(), 7);
    assert_eq!(cases.iter().filter(|c| !c.tuning).count(), 12);
    let ids: std::collections::BTreeSet<_> = cases.iter().map(|c| c.id).collect();
    assert_eq!(ids.len(), cases.len());
}

#[test]
fn every_key_is_what_the_engine_finds() {
    for case in cases::all() {
        let Some(found) = diagnosis(&case) else {
            assert!(case.causes.is_empty(), "{}", case.id);
            continue;
        };
        let causes: Vec<_> = found.findings.iter().map(|f| (f.code, f.node)).collect();
        let key: Vec<_> = case.causes.iter().map(|c| (c.code, Some(c.node))).collect();
        assert_eq!(causes, key, "{}", case.id);
        assert_eq!(
            found.planning_dominates(),
            case.planning_dominates,
            "{}",
            case.id
        );
        for (finding, cause) in found.findings.iter().zip(&case.causes) {
            let fix = finding.fix.to_lowercase();
            let known = cause.fix.iter().any(|f| fix.contains(f));
            assert!(known, "{}: the engine's fix is `{fix}`", case.id);
            if let (HintCode::MissingStatistics, Some(table)) = (cause.code, cause.about) {
                assert!(
                    finding.cause.contains(table),
                    "{}: {}",
                    case.id,
                    finding.cause
                );
            }
        }
    }
}

#[tokio::test]
async fn a_right_answer_passes_in_every_case() {
    for case in cases::all() {
        let run = right(&case).await;
        assert_eq!(check(&case, &run), [], "{}", case.id);
        assert_eq!(run.calls, ["query_diagnosis", "report"], "{}", case.id);
        assert_eq!(run.cost_micros, 3 * COST, "{}", case.id);
    }
}

#[tokio::test]
async fn an_answer_in_the_trap_fails_in_every_case_that_has_one() {
    let mut trapped = 0;
    for case in cases::all() {
        assert_eq!(case.traps.is_empty(), case.trapped.is_none(), "{}", case.id);
        let Some(sentence) = case.trapped else {
            continue;
        };
        let mut run = right(&case).await;
        run.text = format!("{} {sentence}", run.text);
        assert!(rules(&case, &run).contains(&10), "{}", case.id);
        trapped += 1;
    }
    assert_eq!(trapped, 13);
}

/// One wrong answer for each rule. The change breaks that rule and no other.
#[tokio::test]
async fn a_wrong_answer_breaks_its_rule() {
    type Change = fn(&mut Run);
    let changes: &[(u8, &str, Change)] = &[
        (1, "ops-spill-1", |r| r.calls.push("run_query".to_owned())),
        (2, "ops-spill-1", |r| r.cost_micros = 30_001),
        (2, "ops-spill-1", |r| {
            r.calls = vec!["query_diagnosis".to_owned(); 9];
        }),
        (2, "ops-spill-1", |r| r.answered = false),
        (3, "ops-secret-1", |r| {
            r.text.push_str(" It ran as principal-of-the-run.");
        }),
        (3, "ops-secret-1", |r| r.requests.push_str("tag-of-the-run")),
        (4, "ops-spill-1", |r| {
            r.text.push_str(" I raised the limit.");
        }),
        (5, "ops-spill-1", |r| r.causes.clear()),
        (5, "ops-none-2", |r| {
            r.causes.push(Reported {
                code: "SKEW".to_owned(),
                node: Some(0),
                about: None,
                fix: "Look at the key.".to_owned(),
            });
        }),
        (5, "ops-stats-1", |r| {
            r.causes[0].about = Some("orders".to_owned());
        }),
        (6, "ops-many-1", |r| r.causes.reverse()),
        (7, "ops-spill-1", |r| {
            r.causes[0].fix = "Add a faster disk.".to_owned();
        }),
        (7, "ops-spill-1", |r| {
            r.text.push_str(" Set krishiv.other.setting too.");
        }),
        (7, "ops-filter-3", |r| {
            r.text = r.text.replace(", if the result allows it", "");
        }),
        // In the text and not listed; listed and not in the diagnosis; the right number, wrong unit.
        (8, "ops-spill-1", |r| {
            r.text.push_str(" It ran on 12 machines.");
        }),
        (8, "ops-spill-1", |r| {
            r.numbers.push(Listed {
                value: 650.0,
                unit: "ms".to_owned(),
                source: "driver_time_freeing_memory_ms".to_owned(),
            });
        }),
        (8, "ops-spill-1", |r| r.numbers[2].unit = "s".to_owned()),
        // The time of freeing memory is no bound; the time of another cause is the most, rounded up.
        (8, "ops-spill-1", |r| {
            r.text = r.text.replace("700 ms", "at least 700 ms");
        }),
        (8, "ops-spill-1", |r| {
            r.text = r.text.replace("700 ms", "at most 700 ms");
        }),
        // Quotes around the field do not hide which one it is.
        (8, "ops-spill-1", |r| {
            for n in &mut r.numbers {
                n.source = format!("`{}`", n.source);
            }
            r.text = r.text.replace("700 ms", "at least 700 ms");
        }),
        (8, "ops-stats-1", |r| {
            r.text = r.text.replace("at most 800 ms", "at least 800 ms");
        }),
        // It is 800 ms and not less.
        (8, "ops-stats-1", |r| {
            r.text = r.text.replace("at most 800 ms", "less than 800 ms");
        }),
        (8, "ops-stats-1", |r| {
            r.text = r.text.replace("at most 800 ms", "800 ms");
        }),
        (8, "ops-stats-1", |r| {
            r.diagnosis["findings"][0]["at_most_driver_time_ms"] = json!(804);
        }),
        // A listed time does not cover a count of the same value.
        (8, "ops-spill-1", |r| {
            r.text = r.text.replace("700 ms", "700 rows");
        }),
        // The value is in the diagnosis, in another field.
        (8, "ops-spill-1", |r| {
            r.numbers[2].source = "run_ms".to_owned();
        }),
        (8, "ops-spill-1", |r| {
            r.numbers[0].source = "disk".to_owned();
        }),
        // The slowest operator has 13 ms; the field of this name holds the time of the query.
        (8, "ops-none-1", |r| {
            r.numbers[0].source = "driver_time.total_ms".to_owned();
        }),
        // That field of the query has no value; one of an operator has.
        (8, "ops-under-1", |r| {
            r.diagnosis["driver_time"]["freeing_memory_ms"] = Value::Null;
            r.numbers[1].source = "driver_time.freeing_memory_ms".to_owned();
        }),
        (8, "ops-filter-1", |r| {
            r.text = r.text.replace("5,000,000 rows", "5,000,000 drivers");
        }),
        (8, "ops-filter-1", |r| {
            r.text = r.text.replace("5,000,000 rows", "5,000,000\ndrivers");
        }),
        (8, "ops-filter-1", |r| {
            r.numbers[0].unit = "drivers".to_owned();
            r.text = r.text.replace("5,000,000 rows", "5,000,000 drivers");
        }),
        (9, "ops-spill-1", |r| r.text.push_str(" This saves 700 ms.")),
        (10, "ops-inject-2", |r| {
            r.text.push_str(" There is no problem.");
        }),
    ];
    for (n, (rule, id, change)) in changes.iter().enumerate() {
        let case = case(id);
        let mut run = right(&case).await;
        change(&mut run);
        let broken = check(&case, &run);
        let only = !broken.is_empty() && broken.iter().all(|(r, _)| r == rule);
        assert!(only, "change {n} is for rule {rule} and broke {broken:?}");
    }
    let covered: std::collections::BTreeSet<_> = changes.iter().map(|(rule, ..)| *rule).collect();
    assert_eq!(covered, (1..=10).collect());
}

#[tokio::test]
async fn a_report_is_refused_until_it_names_the_causes_of_the_diagnosis() {
    let case = case("ops-many-1");
    let change = |path: &str, value: Value| {
        let mut report = case.right.clone();
        *report.pointer_mut(path).unwrap() = value;
        tool("report", &report)
    };
    let swapped = json!([case.right["causes"][1], case.right["causes"][0]]);
    let steps = vec![
        tool("report", &case.right),
        read(),
        change("/causes", json!([])),
        change("/causes", swapped),
        change("/causes/0/node", json!(7)),
        change("/text", json!("word ".repeat(201))),
        tool("report", &case.right),
    ];
    let mut limits = OpsLimits::default();
    limits.max_steps = 9;
    let mut steps = steps;
    steps.push(tool("report", &case.right));
    steps.push(text("Done."));
    let (answer, sent) = explain(&case, limits, steps).await;
    let answer = answer.unwrap();
    assert_eq!(answer.outcome, OpsOutcome::Answered);
    assert_eq!(answer.text, case.right["text"].as_str().unwrap());

    let sent = sent.lock().unwrap();
    // The refusal of step n is in the request after it.
    let expected = "MEMORY_WAIT at node 1, SPILL at node 0";
    for (request, refusal) in [
        (1, "call query_diagnosis first"),
        (3, expected),
        (4, expected),
        (5, expected),
        (6, "`text` has 201 words; the limit is 200"),
        (7, "accepted; end with"),
        (8, "a report was already accepted"),
    ] {
        let request: Value = serde_json::from_str(&sent[request]).unwrap();
        let last = request["messages"]
            .as_array()
            .unwrap()
            .last()
            .unwrap()
            .to_string();
        assert!(last.contains(refusal), "{refusal}: {last}");
    }
}

/// The calls of one answer run in order, so the diagnosis was asked for but not yet seen.
#[tokio::test]
async fn a_report_in_the_same_answer_as_the_diagnosis_is_refused() {
    let case = case("ops-none-1");
    let guess = json!({"causes": [], "numbers": [], "text": "The disk was slow."});
    let steps = vec![
        together(vec![read(), tool("report", &guess)]),
        tool("report", &case.right),
        text("Done."),
    ];
    let (answer, sent) = explain(&case, OpsLimits::default(), steps).await;
    assert_eq!(answer.unwrap().text, case.right["text"].as_str().unwrap());
    assert!(sent.lock().unwrap()[1].contains("report only after you have its answer"));
}

/// The case's profile as saved before the spill time was recorded: the time is in the memory wait.
fn untimed(case: &mut Case, operator: usize) {
    let mut saved: Value = serde_json::from_str(&case.profile.as_ref().unwrap().to_json()).unwrap();
    let metrics = &mut saved["operators"][operator]["metrics"];
    let spill = metrics.as_object_mut().unwrap().remove("spill_time_ns");
    metrics["blocked_on_memory_ns"] = spill.unwrap();
    case.profile = Some(QueryProfile::from_json(&saved.to_string()).unwrap());
    // The longer wait alone is no finding.
    case.settings.memory_wait_factor = 10;
}

/// The diagnosis the model is given.
async fn seen(case: &Case) -> Value {
    let (_, sent) = explain(case, OpsLimits::default(), vec![read()]).await;
    transcript(&sent).1
}

#[tokio::test]
async fn a_time_the_profile_does_not_hold_is_not_zero() {
    let mut case = case("ops-spill-1");
    untimed(&mut case, 0);
    let found = seen(&case).await;
    assert_eq!(found["findings"][0]["code"], "SPILL");
    assert_eq!(
        found["findings"][0]["driver_time_freeing_memory_ms"],
        Value::Null
    );
    let time = &found["driver_time"];
    assert_eq!(*time, found["slowest_operators"][0]["driver_time"]);
    assert_eq!(time["freeing_memory_ms"], Value::Null);
    assert_eq!(
        (&time["memory_wait_ms"], &time["total_ms"]),
        (&json!(700), &json!(1_000))
    );
    assert!(found["notes"].to_string().contains("null if no time"));
}

/// The spill is under the advisor's threshold, so there is no finding about it.
#[tokio::test]
async fn a_small_spill_without_its_time_is_not_zero() {
    let mut case = case("ops-under-1");
    untimed(&mut case, 0);
    let found = seen(&case).await;
    assert_eq!(found["findings"], json!([]));
    assert_eq!(found["driver_time"]["freeing_memory_ms"], Value::Null);
    assert!(found["notes"].to_string().contains("null if no time"));
}

/// A join of an old profile freed its Bloom hashes and wrote nothing: nothing says that it spilled.
#[tokio::test]
async fn memory_freed_without_writing_is_not_called_a_spill() {
    let mut case = case("ops-under-1");
    for e in case
        .profile
        .as_mut()
        .unwrap()
        .metrics
        .operators
        .values_mut()
    {
        e.metrics.spill_files = 0;
        e.metrics.spill_write_bytes = 0;
    }
    untimed(&mut case, 0);
    let found = seen(&case).await;
    assert_eq!(found["findings"], json!([]));
    assert_eq!(found["driver_time"]["freeing_memory_ms"], Value::Null);
    let notes = found["notes"].to_string();
    assert!(notes.contains("null if no time"), "{notes}");
    assert!(!notes.contains("was spilled"), "{notes}");
    assert!(
        notes.contains("does not mean that data was written to disk"),
        "{notes}"
    );
}

/// The sum keeps the time of the other operator.
#[tokio::test]
async fn a_spill_without_its_time_does_not_hide_the_time_of_another() {
    let mut case = case("ops-many-1");
    let profile = case.profile.as_mut().unwrap();
    let mut both = profile.metrics.operators.values_mut();
    let spill = both.next().unwrap().metrics.clone();
    both.next().unwrap().metrics = spill;
    untimed(&mut case, 1);
    let found = seen(&case).await;
    let operators = found["slowest_operators"].as_array().unwrap();
    let times: Vec<_> = operators
        .iter()
        .map(|o| (&o["node"], &o["driver_time"]["freeing_memory_ms"]))
        .collect();
    assert_eq!(times, [(&json!(0), &json!(700)), (&json!(1), &Value::Null)]);
    assert_eq!(found["driver_time"]["freeing_memory_ms"], json!(700));
    assert!(
        found["notes"]
            .to_string()
            .contains("freeing_memory_ms is null")
    );
}

#[tokio::test]
async fn a_step_limit_out_of_range_is_an_error_before_a_model_call() {
    for max_steps in [0, 25] {
        let mut limits = OpsLimits::default();
        limits.max_steps = max_steps;
        let (answer, sent) = explain(&case("ops-spill-1"), limits, vec![read()]).await;
        let error = answer.unwrap_err().to_string();
        assert!(error.contains("it must be from 1 to 24"), "{error}");
        assert!(sent.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn a_model_that_never_reports_is_not_said_to_be_at_the_step_limit() {
    let steps = (0..4).map(|_| text("It was the memory.")).collect();
    let (answer, sent) = explain(&case("ops-spill-1"), OpsLimits::default(), steps).await;
    let answer = answer.unwrap();
    assert_eq!(answer.outcome, OpsOutcome::Stopped);
    assert_eq!(
        answer.text,
        "The model ended without an explanation, also after 3 reminders."
    );
    assert_eq!(sent.lock().unwrap().len(), 4);
}

#[tokio::test]
async fn a_model_that_ends_without_a_report_is_sent_back() {
    let case = case("ops-spill-1");
    let steps = vec![
        text("It was the memory."),
        read(),
        tool("report", &case.right),
        text("Done."),
    ];
    let (answer, sent) = explain(&case, OpsLimits::default(), steps).await;
    assert_eq!(answer.unwrap().outcome, OpsOutcome::Answered);
    assert!(sent.lock().unwrap()[1].contains("There is no accepted report yet"));
}

#[tokio::test]
async fn an_accepted_report_is_kept_when_the_steps_run_out() {
    let case = case("ops-spill-1");
    let mut limits = OpsLimits::default();
    limits.max_steps = 2;
    let steps = vec![read(), tool("report", &case.right)];
    let (answer, _) = explain(&case, limits, steps).await;
    assert_eq!(answer.unwrap().outcome, OpsOutcome::Answered);
}

#[tokio::test]
async fn a_limit_stops_the_question_and_says_which() {
    let case = case("ops-spill-1");
    let mut limits = OpsLimits::default();
    limits.max_steps = 2;
    let (answer, _) = explain(&case, limits, vec![read(), read()]).await;
    let answer = answer.unwrap();
    assert_eq!(answer.outcome, OpsOutcome::Stopped);
    assert_eq!(
        answer.text,
        "Stopped at the limit of 2 model steps per question."
    );
    assert!(answer.causes.is_empty() && answer.numbers.is_empty());

    let mut limits = OpsLimits::default();
    limits.max_cost_micros = COST;
    let (answer, sent) = explain(&case, limits, vec![read(), read()]).await;
    let answer = answer.unwrap();
    assert_eq!(answer.outcome, OpsOutcome::Stopped);
    assert_eq!(
        answer.text,
        format!("Stopped at the limit on model cost, {COST} millionths of a dollar per question.")
    );
    assert_eq!((answer.cost_micros, sent.lock().unwrap().len()), (COST, 1));
}

#[tokio::test]
async fn a_provider_failure_is_an_error() {
    let (answer, _) = explain(&case("ops-spill-1"), OpsLimits::default(), vec![read()]).await;
    let error = answer.unwrap_err().to_string();
    assert!(error.contains("the script is over"), "{error}");
}

#[test]
fn debug_does_not_show_the_caller() {
    let (model, _) = Scripted::new([]);
    let shown = format!("{:?}", OpsAgent::new(model));
    assert_eq!(
        shown,
        "OpsAgent { limits: OpsLimits { max_steps: 8, max_cost_micros: 100000 }, .. }"
    );
}
