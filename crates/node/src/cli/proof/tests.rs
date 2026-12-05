use crate::cli::{Cli, Subcommand};
use crate::tests::chain;
use std::fs;

#[test]
fn verify_reports_a_future_proof_version_before_decoding_its_body() {
    let directory = shukuzo_test_utils::directory::scratch();
    let proof = directory.path().join("proof");
    fs::write(&proof, [3, 0, 0, 0, 255]).unwrap();
    let Subcommand::Verify(command) = Cli::try_from_iter([
        "shukuzo".as_ref(),
        "verify".as_ref(),
        "--chain".as_ref(),
        "fixture".as_ref(),
        proof.as_os_str(),
    ])
    .unwrap()
    .command
    else {
        panic!("verify command");
    };
    let chain = chain(&[shukuzo_test_support::spec::small_genesis()]);
    let mut output = Vec::new();
    let error = command.run(&chain, 1 << 20, &mut output).unwrap_err();
    assert_eq!(error.to_string(), "proof version 3 is unsupported, expected 2");
    assert_eq!(output, Vec::<u8>::new());
}
