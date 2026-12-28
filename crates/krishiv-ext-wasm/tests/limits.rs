// SPDX-License-Identifier: Apache-2.0
//! The host's limits against guests written as text: echo, loop, memory growth, stack, bad results, cancel.
#![expect(clippy::unwrap_used, reason = "tests")]

use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringViewArray};
use arrow_schema::DataType as ArrowType;
use futures::executor::block_on;
use krishiv_exec::Result;
use krishiv_exec::python_eval::{PreparedUdf, UdfCallSpec, UdfRuntime};
use krishiv_ext_wasm::{Limits, Registration, WasmHost, WasmUdfs};
use krishiv_memory::{MemoryConfig, MemoryPool, Reservation, TreePool};
use krishiv_plan::PythonEvalType;
use krishiv_types::DataType;

/// A module whose `call` has `body`; its input is at 1024. `more` adds fields to the module.
fn module(more: &str, body: &str) -> Vec<u8> {
    module_with("1", more, body)
}

/// [`module`] with the memory's limits `pages`: the minimum and, optionally, the maximum.
fn module_with(pages: &str, more: &str, body: &str) -> Vec<u8> {
    wat::parse_str(format!(
        r#"(module
            {more}
            (memory (export "memory") {pages})
            (func $deep (param i64) (result i64)
                (i64.add (i64.const 1) (call $deep (local.get 0))))
            (func (export "input") (param i32) (result i32) (i32.const 1024))
            (func (export "call") (param $len i32) (result i64) {body}))"#
    ))
    .unwrap()
}

fn spec(digest: [u8; 32], t: ArrowType) -> UdfCallSpec {
    UdfCallSpec {
        name: "f".to_owned(),
        version: 1,
        eval_type: PythonEvalType::ScalarArrow,
        thread_safe: false,
        digest: Some(digest),
        arg_types: vec![DataType::Long],
        arg_names: Vec::new(),
        return_type: DataType::Long,
        return_arrow: t,
    }
}

fn host() -> WasmHost {
    WasmHost::try_new(Limits::default()).unwrap()
}

/// Loads `udf` on `udfs`'s host and registers it as version 1 of `name`; its digest.
fn register(udfs: &WasmUdfs, name: &str, udf: &Registration<'_>) -> [u8; 32] {
    let function = block_on(udfs.host().load(name, udf)).unwrap();
    let digest = function.digest();
    udfs.register(name, 1, function);
    digest
}

/// The error of loading `udf`.
fn refused(host: &WasmHost, udf: &Registration<'_>) -> String {
    block_on(host.load("f", udf)).unwrap_err().to_string()
}

fn prepare_as(udf: &Registration<'_>, t: ArrowType) -> Arc<dyn PreparedUdf> {
    let udfs = WasmUdfs::new(host());
    let digest = register(&udfs, "f", udf);
    udfs.prepare(&spec(digest, t)).unwrap()
}

/// A guest whose `call` has `body`.
fn prepare(body: &str) -> Arc<dyn PreparedUdf> {
    prepare_as(&Registration::new(&module("", body)), ArrowType::Int64)
}

const ECHO: &str =
    "(i64.or (i64.shl (i64.const 1024) (i64.const 32)) (i64.extend_i32_u (local.get $len)))";
const SPIN: &str = "(loop $l (br $l)) (i64.const 0)";

fn args() -> RecordBatch {
    let a: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), None, Some(3)]));
    RecordBatch::try_from_iter_with_nullable([("a", a, true)]).unwrap()
}

fn error(result: Result<ArrayRef>) -> String {
    result.unwrap_err().to_string()
}

#[test]
fn echoes_batches_through_one_instance() {
    let udf = prepare(ECHO);
    for _ in 0..3 {
        assert_eq!(&block_on(udf.call(args())).unwrap(), args().column(0));
    }
}

#[test]
fn an_endless_loop_hits_the_batch_time() {
    let wasm = module("", SPIN);
    let udf = Registration {
        batch_time: Duration::from_millis(200),
        ..Registration::new(&wasm)
    };
    let udf = prepare_as(&udf, ArrowType::Int64);
    let start = Instant::now();
    let e = error(block_on(udf.call(args())));
    assert!(e.contains("over its time limit"), "{e}");
    assert!(start.elapsed() < Duration::from_secs(5));
}

#[test]
fn memory_over_the_limit_is_an_error() {
    let udf = prepare("(drop (memory.grow (i32.const 2000))) (i64.const 0)");
    let e = error(block_on(udf.call(args())));
    assert!(e.contains("memory"), "{e}");
}

#[test]
fn a_stack_overflow_is_an_error() {
    let udf = prepare("(call $deep (i64.const 1))");
    let e = error(block_on(udf.call(args())));
    assert!(e.contains("stack"), "{e}");
}

#[test]
fn a_result_outside_memory_or_not_arrow_is_an_error() {
    let udf = prepare("(i64.const -1)");
    let e = error(block_on(udf.call(args())));
    assert!(e.contains("outside the guest's memory"), "{e}");
    // 16 zero bytes at 0.
    let udf = prepare("(i64.const 16)");
    assert!(block_on(udf.call(args())).is_err());
}

#[test]
fn dropping_a_call_stops_the_guest() {
    // Spins on a long input and echoes a short one. Both calls share a thread and the batch time is 30 s, so
    // the second answers soon only if dropping the first stopped it.
    let udf = prepare(&format!(
        "(if (i32.gt_u (local.get $len) (i32.const 4096)) (then (loop $l (br $l)))) {ECHO}"
    ));
    let long: ArrayRef = Arc::new(Int64Array::from(vec![7; 1000]));
    let first = udf.call(RecordBatch::try_from_iter([("a", long)]).unwrap());
    std::thread::sleep(Duration::from_millis(100));
    let start = Instant::now();
    drop(first);
    assert_eq!(&block_on(udf.call(args())).unwrap(), args().column(0));
    let took = start.elapsed();
    assert!(took < Duration::from_secs(2), "{took:?}");
}

#[test]
fn imports_are_refused() {
    let wasm = wat::parse_str(r#"(module (import "env" "f" (func)))"#).unwrap();
    let e = refused(&host(), &Registration::new(&wasm));
    assert!(e.contains("env.f"), "{e}");
}

#[test]
fn a_module_without_the_exports_or_too_large_is_refused() {
    let empty = wat::parse_str("(module)").unwrap();
    let e = refused(&host(), &Registration::new(&empty));
    assert!(e.contains("exports no memory"), "{e}");
    let small = Limits {
        module: 10,
        ..Limits::default()
    };
    let e = refused(
        &WasmHost::try_new(small).unwrap(),
        &Registration::new(&module("", ECHO)),
    );
    assert!(e.contains("more than the limit of 10"), "{e}");
}

#[test]
fn a_call_with_another_digest_is_not_the_function() {
    let udfs = WasmUdfs::new(host());
    let wasm = module("", ECHO);
    let digest = register(&udfs, "F", &Registration::new(&wasm));
    let other = Registration {
        deterministic: false,
        ..Registration::new(&wasm)
    };
    assert_ne!(register(&udfs, "g", &other), digest);
    assert!(udfs.prepare(&spec(digest, ArrowType::Int64)).is_ok());
    let e = udfs
        .prepare(&spec([0; 32], ArrowType::Int64))
        .err()
        .unwrap();
    assert!(e.to_string().contains("KRISHIV_UDF_NOT_AVAILABLE"), "{e}");
}

/// `init` keeps the payload's first byte, `error` reports eight bytes of text.
const INIT: &str = r#"
    (global $first (mut i32) (i32.const 0))
    (data (i32.const 16) "bad call")
    (func (export "error") (result i64)
        (i64.or (i64.shl (i64.const 16) (i64.const 32)) (i64.const 8)))
    (func (export "init") (param i32) (result i32)
        (global.set $first (i32.load8_u (i32.const 1024)))
        (i32.eq (global.get $first) (i32.const 120)))"#;

#[test]
fn init_gets_the_payload_and_error_explains_a_failure() {
    // Echoes when the payload began with `a`, else fails.
    let body = format!(
        "(if (result i64) (i32.eq (global.get $first) (i32.const 97))
            (then {ECHO}) (else (i64.const 0)))"
    );
    let wasm = module(INIT, &body);
    let run = |payload: &[u8]| {
        let udf = Registration {
            setup: Some(payload),
            ..Registration::new(&wasm)
        };
        block_on(prepare_as(&udf, ArrowType::Int64).call(args()))
    };
    assert_eq!(&run(b"abc").unwrap(), args().column(0));
    // `call` fails for `b`, `init` already at the load for `x`.
    let e = error(run(b"b"));
    assert!(e.contains("bad call"), "{e}");
    let udf = Registration {
        setup: Some(b"x"),
        ..Registration::new(&wasm)
    };
    let e = refused(&host(), &udf);
    assert!(e.contains("bad call"), "{e}");
}

#[test]
fn a_payload_needs_an_init() {
    let wasm = module("", ECHO);
    let udf = Registration {
        setup: Some(b"a"),
        ..Registration::new(&wasm)
    };
    let e = refused(&host(), &udf);
    assert!(e.contains("no function init"), "{e}");
}

#[test]
fn a_function_can_be_called_once_outside_a_query() {
    let host = host();
    let call = |body: &str| {
        let wasm = module("", body);
        let function = block_on(host.load("f", &Registration::new(&wasm))).unwrap();
        block_on(host.call_once("f", &function, args(), ArrowType::Int64))
    };
    assert_eq!(&call(ECHO).unwrap(), args().column(0));
    let e = error(call("unreachable"));
    assert!(e.contains("FAILED_EXECUTE_UDF"), "{e}");
}

#[test]
fn dropping_a_single_call_stops_the_guest() {
    // One host thread and a batch time of 30 s: the echo answers soon only if dropping stopped the loop.
    let limits = Limits {
        threads: 1,
        ..Limits::default()
    };
    let host = WasmHost::try_new(limits).unwrap();
    let load = |body: &str| {
        let wasm = module("", body);
        block_on(host.load("f", &Registration::new(&wasm))).unwrap()
    };
    let (spin, echo) = (load(SPIN), load(ECHO));
    let first = host.call_once("f", &spin, args(), ArrowType::Int64);
    std::thread::sleep(Duration::from_millis(100));
    let start = Instant::now();
    drop(first);
    let result = block_on(host.call_once("f", &echo, args(), ArrowType::Int64));
    assert_eq!(&result.unwrap(), args().column(0));
    let took = start.elapsed();
    assert!(took < Duration::from_secs(2), "{took:?}");
}

#[test]
fn only_a_nondeterministic_function_sees_the_clock() {
    // Echoes when the clock is 0, else fails.
    let wasm = module(
        r#"(import "env" "__rquickjs_host_now_us" (func $now (result f64)))"#,
        &format!(
            "(if (result i64) (f64.eq (call $now) (f64.const 0)) (then {ECHO}) (else (i64.const 0)))"
        ),
    );
    for deterministic in [true, false] {
        let udf = Registration {
            deterministic,
            ..Registration::new(&wasm)
        };
        let result = block_on(prepare_as(&udf, ArrowType::Int64).call(args()));
        assert_eq!(result.is_ok(), deterministic);
    }
}

#[test]
fn string_views_go_through_as_plain_strings() {
    let text: ArrayRef = Arc::new(StringViewArray::from(vec![
        Some("short"),
        None,
        Some("a string longer than a view's twelve bytes"),
    ]));
    let batch = RecordBatch::try_from_iter_with_nullable([("a", Arc::clone(&text), true)]).unwrap();
    let wasm = module("", ECHO);
    let udf = prepare_as(&Registration::new(&wasm), ArrowType::Utf8View);
    assert_eq!(&block_on(udf.call(batch)).unwrap(), &text);
}

/// A pool of `limit` bytes that reserves by the WebAssembly page, and one reservation in it.
fn pool(limit: usize) -> (Arc<dyn MemoryPool>, Reservation) {
    let pool: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig {
        limit: Some(limit),
        quantum: 65_536,
        ..MemoryConfig::default()
    });
    let id = pool.register("udf", None);
    let memory = Reservation::new(Arc::clone(&pool), id);
    (pool, memory)
}

/// Grows by 100 pages, then echoes.
const GROW: &str = "(if (i32.lt_u (memory.size) (i32.const 100)) \
    (then (drop (memory.grow (i32.const 100)))))";

#[test]
fn the_guests_memory_is_charged_and_released() {
    let grown = 101 * 65_536;
    let udf = prepare(&format!("{GROW} {ECHO}"));
    let (pool, memory) = pool(64 << 20);
    udf.start(memory);
    for _ in 0..2 {
        block_on(udf.call(args())).unwrap();
        assert_eq!(pool.reserved(), grown);
    }
    udf.finish();
    // The host thread may still end its last step, which then frees the instance.
    let start = Instant::now();
    while pool.reserved() > 0 && start.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(pool.reserved(), 0);
}

#[test]
fn a_growth_past_the_modules_maximum_is_not_charged() {
    let body = format!("(drop (memory.grow (i32.const 100))) {ECHO}");
    let wasm = module_with("1 2", "", &body);
    let udf = prepare_as(&Registration::new(&wasm), ArrowType::Int64);
    let (pool, memory) = pool(64 << 20);
    udf.start(memory);
    for _ in 0..2 {
        block_on(udf.call(args())).unwrap();
        assert_eq!(pool.reserved(), 65_536);
    }
    udf.finish();
}

#[test]
fn a_refused_charge_is_the_engines_memory_error() {
    let udf = prepare(&format!("{GROW} {ECHO}"));
    let (pool, memory) = pool(1 << 20);
    udf.start(memory);
    let e = error(block_on(udf.call(args())));
    assert!(e.contains("UNABLE_TO_ACQUIRE_MEMORY"), "{e}");
    assert_eq!(pool.reserved(), 0);
}

#[test]
fn many_functions_share_few_threads() {
    let limits = Limits {
        threads: 1,
        ..Limits::default()
    };
    let udfs = WasmUdfs::new(WasmHost::try_new(limits).unwrap());
    let digest = register(&udfs, "f", &Registration::new(&module("", ECHO)));
    let prepared: Vec<_> = (0..8)
        .map(|_| udfs.prepare(&spec(digest, ArrowType::Int64)).unwrap())
        .collect();
    let calls = (0..3).flat_map(|_| prepared.iter().map(|udf| udf.call(args())));
    let calls: Vec<_> = calls.collect();
    for result in block_on(futures::future::join_all(calls)) {
        assert_eq!(&result.unwrap(), args().column(0));
    }
}
