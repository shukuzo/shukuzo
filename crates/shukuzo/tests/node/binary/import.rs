use crate::binary::{collected, command, run};
use crate::setup;
use crate::setup::store_directory;
use parity_scale_codec::Encode as _;
use shukuzo_test_support::spec;
use shukuzo_test_utils::wait;
use sp_runtime::OpaqueExtrinsic;
use std::fs;

#[test]
fn commit_error_prints_its_cause() {
    let directory = shukuzo_test_utils::directory::scratch();
    let source = directory.path().join("source");
    let (document, headers) = setup::bootstrapped(&source, 1, 2, usize::MAX);
    {
        let db = setup::database(&source);
        let body = vec![OpaqueExtrinsic::from_bytes(&vec![1_u8].encode()).unwrap()];
        setup::put(&db, "col5", &setup::key(&headers[1]), &body.encode());
    }
    let before = setup::files(&source);
    let chain = directory.path().join("chain.json");
    fs::write(&chain, spec::declaring_blocks_per_file(&document, 32)).unwrap();
    let output = collected(
        command(&["import", "--state-pruning", "256", "--chain"])
            .arg(&chain)
            .arg("--base-path")
            .arg(directory.path().join("store"))
            .arg("--source")
            .arg(&source),
        None,
        wait::START,
    );
    assert!(!output.status.success());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("import block 2: "), "{stderr}");
    assert!(stderr.contains("extrinsics root at block 2 is "), "{stderr}");
    assert_eq!(setup::files(&source), before);
}

#[test]
fn fresh_import_requires_state_retention_before_creating_the_destination() {
    let directory = shukuzo_test_utils::directory::scratch();
    let source = directory.path().join("source");
    let (document, _) = setup::source(&source);
    let chain = directory.path().join("chain.json");
    fs::write(&chain, spec::declaring_blocks_per_file(&document, 32)).unwrap();
    let base = directory.path().join("destination");
    let output = collected(
        command(&["import", "--chain"])
            .arg(&chain)
            .arg("--base-path")
            .arg(&base)
            .arg("--source")
            .arg(&source),
        None,
        wait::START,
    );
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(
        stderr
            .contains("new import requires --state-pruning archive-canonical or a positive number"),
        "{stderr}"
    );
    assert!(!base.exists());
}

#[test]
fn import_with_all_states_reopens_without_a_state_choice() {
    let directory = shukuzo_test_utils::directory::scratch();
    let source = directory.path().join("source");
    let (document, headers) = setup::source(&source);
    let chain = directory.path().join("chain.json");
    fs::write(&chain, spec::declaring_blocks_per_file(&document, 32)).unwrap();
    let base = directory.path().join("destination");
    let args = [
        "import",
        "--chain",
        chain.to_str().unwrap(),
        "--base-path",
        base.to_str().unwrap(),
        "--source",
        source.to_str().unwrap(),
    ];
    let mut first = args.to_vec();
    first.extend(["--state-pruning", "archive-canonical"]);
    let _ = run(&first);
    let _ = run(&args);
    let store = setup::store(&store_directory(&base, &document), &document, 32);
    assert_eq!(store.head(), Some((31, headers[2].hash())));
    assert_eq!(store.pruning().states, None);
}

#[test]
fn reimport_preserves_pruning() {
    let directory = shukuzo_test_utils::directory::scratch();
    let generated = shukuzo_test_utils::directory::scratch();
    let source = generated.path().join("archive");
    let (document, headers) = setup::source(&source);
    let before = setup::files(&source);
    let chain = directory.path().join("chain.json");
    fs::write(&chain, spec::declaring_blocks_per_file(&document, 32)).unwrap();
    let base = directory.path().join("store");
    let _ = run(&[
        "import",
        "--state-pruning",
        "256",
        "--chain",
        chain.to_str().unwrap(),
        "--base-path",
        base.to_str().unwrap(),
        "--source",
        source.to_str().unwrap(),
    ]);
    assert_eq!(setup::files(&source), before);
    {
        let store = setup::store(&store_directory(&base, &document), &document, 32);
        assert_eq!(store.head(), Some((31, headers[2].hash())));
    }
    let import = |extra: &[&str]| {
        collected(
            command(&[
                "import",
                "--chain",
                chain.to_str().unwrap(),
                "--base-path",
                base.to_str().unwrap(),
                "--source",
                source.to_str().unwrap(),
            ])
            .args(extra),
            None,
            wait::START,
        )
    };
    let again = import(&[]);
    assert!(again.status.success(), "{}", String::from_utf8_lossy(&again.stderr));
    let narrowed = import(&["--state-pruning", "16"]);
    assert!(narrowed.status.success(), "{}", String::from_utf8_lossy(&narrowed.stderr));
    {
        let store = setup::store(&store_directory(&base, &document), &document, 32);
        assert_eq!(store.pruning().states.unwrap().get(), 16);
    }
    let refused = import(&["--state-pruning", "archive-canonical"]);
    assert!(!refused.status.success());
    let stderr = String::from_utf8(refused.stderr).unwrap();
    let refusal = "store keeps the states of the last 16 blocks; omit --state-pruning or give it a number of blocks";
    assert_eq!(stderr.matches(refusal).count(), 1, "{stderr}");
    assert_eq!(setup::files(&source), before);
}
