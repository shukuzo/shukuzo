use std::fs;

use crate::cli::Command;
use crate::tests::chain;

#[test]
fn verify_reports_a_future_proof_version_before_decoding_its_body() {
    let directory = shukuzo_test_utils::directory::scratch();
    let proof = directory.path().join("proof");
    fs::write(&proof, [3, 0, 0, 0, 255]).unwrap();
    let Command::Verify(command) = crate::cli::options::parse(&[
        "shukuzo".into(),
        "verify".into(),
        "--chain".into(),
        "fixture".into(),
        proof.into_os_string(),
    ])
    .unwrap()
    .command
    else {
        panic!("verify command");
    };
    let chain = chain(&[shukuzo_test_support::spec::small_genesis()]);
    let mut output = Vec::new();
    let error = command.run(&chain, &mut output).unwrap_err();
    assert_eq!(error.to_string(), "proof version 3 is unsupported, expected 1");
    assert_eq!(output, Vec::<u8>::new());
}

#[test]
fn verify_reports_an_unreadable_proof_as_a_read_failure() {
    let directory = shukuzo_test_utils::directory::scratch();
    let Command::Verify(command) = crate::cli::options::parse(&[
        "shukuzo".into(),
        "verify".into(),
        "--chain".into(),
        "fixture".into(),
        directory.path().as_os_str().to_owned(),
    ])
    .unwrap()
    .command
    else {
        panic!("verify command");
    };
    let chain = chain(&[shukuzo_test_support::spec::small_genesis()]);
    let mut output = Vec::new();
    let error = command.run(&chain, &mut output).unwrap_err();
    assert_eq!(error.to_string(), "file read failed");
    let source = core::error::Error::source(&error).unwrap();
    assert_eq!(
        source.downcast_ref::<std::io::Error>().unwrap().kind(),
        std::io::ErrorKind::IsADirectory
    );
    assert_eq!(output, Vec::<u8>::new());
}

#[tokio::test]
async fn proof_error_does_not_repeat_its_source() {
    let handle = tokio::spawn(async {
        core::future::pending::<()>().await;
    });
    handle.abort();
    let join = handle.await.unwrap_err();
    let serialized = serde_json::from_str::<u8>("bad").unwrap_err();
    let errors = [
        crate::cli::proof::ProofError::Join(join),
        crate::cli::proof::ProofError::Write(std::io::Error::other("broken pipe")),
        crate::cli::proof::ProofError::Output(crate::cli::output::OutputError::Create {
            directory: std::path::PathBuf::from("/x"),
            source: std::io::Error::other("denied"),
        }),
        crate::cli::proof::ProofError::Serialize(serialized),
        crate::cli::proof::ProofError::Store(Box::new(shukuzo_store::StoreError::Read(
            std::io::Error::other("disk"),
        ))),
    ];
    for error in &errors {
        let mut current: &(dyn core::error::Error + 'static) = error;
        while let Some(next) = current.source() {
            let outer = format!("{current}");
            let inner = format!("{next}");
            assert!(!outer.ends_with(&inner), "layer repeated its source: {outer} -> {inner}");
            current = next;
        }
    }
    assert_eq!(
        shukuzo_core::error::report(&errors[2]),
        "cannot create output in output directory /x: denied"
    );
    assert_eq!(shukuzo_core::error::report(&errors[4]), "file read failed: disk");
}
