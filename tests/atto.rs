//! Execute the Atto contract fixture.
//!
//! `atto/run.atto` drives every contract function in `atto/broker.atto`
//! and scores each case with a bit; `main` returns the sum of the bits of
//! the passing cases. This test compiles the fixture with the Atto compiler
//! (`compile_with_imports`, rooted at `atto/`) and runs the exported `main`
//! in a Wasmtime instance — the fixture is executed, not skipped.

fn compile_fixture() -> Vec<u8> {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("atto");
    let path = root.join("run.atto");
    let source = std::fs::read_to_string(&path).expect("read atto/run.atto");
    atto_compiler::compile_with_imports(&source, std::path::Path::new("run.atto"), |p| {
        std::fs::read_to_string(root.join(p))
    })
    .expect("compile atto/run.atto")
}

#[test]
fn atto_contract_fixture_executes() {
    let wasm = compile_fixture();
    let engine = wasmtime::Engine::new(&wasmtime::Config::new()).unwrap();
    let module = wasmtime::Module::new(&engine, &wasm).unwrap();
    let mut store = wasmtime::Store::new(&engine, ());
    let mut linker = wasmtime::Linker::new(&engine);
    for imp in module.imports() {
        linker
            .func_wrap(imp.module(), imp.name(), |_c: wasmtime::Caller<'_, ()>, _p: i32| {})
            .ok();
    }
    let caller = linker.instantiate_pre(&module).unwrap().instantiate(&mut store).unwrap();
    let main =
        caller.get_export(&mut store, "main").and_then(|e| e.into_func()).expect("main export");
    let mut results = vec![wasmtime::Val::I64(0); main.ty(&store).results().len()];
    main.call(&mut store, &[], &mut results).unwrap();
    let score = results
        .first()
        .map(|v| match v {
            wasmtime::Val::I64(v) => *v,
            wasmtime::Val::I32(v) => *v as i64,
            other => panic!("unexpected main result: {other:?}"),
        })
        .unwrap_or(0);
    // 255 = bits 1+2+4+8+16+32+64+128: all eight cases passed.
    assert_eq!(score, 255, "not every Atto contract case passed");
}