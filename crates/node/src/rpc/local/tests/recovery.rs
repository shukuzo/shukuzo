use crate::rpc::local::open;
use crate::rpc::local::tests::mutations::{clear, set};
use crate::rpc::local::tests::write;
use nix::sys::signal::{Signal, kill};
use nix::unistd::getpid;
use sp_core::offchain::{OffchainStorage as _, STORAGE_PREFIX};
use std::fs;
use std::io::Write as _;
use std::os::unix::process::ExitStatusExt as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;

const CHILD: &str = "offchain-write-child";

fn stop() -> ! {
    kill(getpid(), Signal::SIGKILL).unwrap();
    panic!("SIGKILL returned");
}

fn child(root: &Path, point: usize, remove: bool) {
    let data = root.join("data");
    let stable = root.join("stable");
    if point >= 4 {
        let observer: shukuzo_store::sync::testing::Observer = Arc::new({
            let data = data.clone();
            move |_, path, _| {
                if point == 4 {
                    assert_eq!(path, data);
                    stop();
                }
                if path == data.join("offchain") {
                    if point == 6 {
                        fs::remove_file(stable.join("1.next")).unwrap();
                    }
                    stop();
                }
            }
        });
        let _observing = shukuzo_store::sync::testing::observe(&data, observer);
        let _ = open(&data, shukuzo_store::sync::testing::observed).unwrap();
        panic!("opening passed its stopping point");
    }
    let local = open(&data, shukuzo_store::sync::testing::observed).unwrap();
    let observer: shukuzo_store::sync::testing::Observer = Arc::new({
        let directory = local.directory.clone();
        move |_, path, _| {
            assert!(fs::read_dir(&directory).unwrap().count() <= 2);
            if path == directory.join("1.next") {
                if point == 0 {
                    stop();
                }
                let _ = fs::copy(path, stable.join("1.next")).unwrap();
                if point == 1 {
                    stop();
                }
            } else {
                assert_eq!(path, directory);
                if point == 2 {
                    stop();
                }
                fs::rename(stable.join("1.next"), stable.join("1")).unwrap();
                stop();
            }
        }
    });
    let _observing = shukuzo_store::sync::testing::observe(&local.directory, observer);
    if remove {
        clear(&local, b"key").unwrap();
    } else {
        set(&local, b"key", b"new").unwrap();
    }
    println!("offchain storage acknowledged");
    panic!("the write passed its stopping point");
}

fn killed(point: usize) {
    if std::env::args().any(|argument| argument == CHILD) {
        let (root, remove): (PathBuf, bool) =
            serde_json::from_reader(std::io::stdin().lock()).unwrap();
        child(&root, point, remove);
        return;
    }
    let operations: &[bool] = if point < 4 { &[false, true] } else { &[false] };
    for &remove in operations {
        let directory = shukuzo_test_utils::directory::scratch();
        let data = directory.path().join("data");
        fs::create_dir(&data).unwrap();
        let stable = directory.path().join("stable");
        fs::create_dir(&stable).unwrap();
        if point != 4 {
            fs::create_dir(data.join("offchain")).unwrap();
            write(&data.join("offchain/1"), &[(b"key".to_vec(), b"old".to_vec())]);
            let _ = fs::copy(data.join("offchain/1"), stable.join("1")).unwrap();
        }
        if point >= 5 {
            fs::write(data.join("offchain/1.next"), b"unfinished").unwrap();
            let _ = fs::copy(data.join("offchain/1.next"), stable.join("1.next")).unwrap();
        }
        let thread = std::thread::current();
        let name = thread.name().unwrap();
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", name, "--nocapture", "--skip", CHILD])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut input = child.stdin.take().unwrap();
        serde_json::to_writer(&mut input, &(directory.path(), remove)).unwrap();
        input.flush().unwrap();
        drop(input);
        let output = child.wait_with_output().unwrap();
        assert_eq!(output.status.signal(), Some(9), "{}", String::from_utf8_lossy(&output.stderr));
        assert!(!String::from_utf8_lossy(&output.stdout).contains("offchain storage acknowledged"));

        let recovered = directory.path().join("recovered");
        fs::create_dir(&recovered).unwrap();
        shukuzo_test_utils::directory::copy(&stable, &recovered.join("offchain"));
        let new = if remove { None } else { Some(b"new".to_vec()) };
        let old = Some(b"old".to_vec());
        let restored = open(&recovered, shukuzo_store::sync::testing::observed).unwrap();
        assert_eq!(
            restored.records.lock().get(STORAGE_PREFIX, b"key"),
            if point == 4 {
                None
            } else if point == 3 {
                new.clone()
            } else {
                old.clone()
            }
        );
        assert_eq!(fs::read_dir(&restored.directory).unwrap().count(), usize::from(point != 4));
        let restarted = open(&data, shukuzo_store::sync::testing::observed).unwrap();
        assert_eq!(
            restarted.records.lock().get(STORAGE_PREFIX, b"key"),
            if point == 4 {
                None
            } else if point == 2 || point == 3 {
                new
            } else {
                old
            }
        );
        assert_eq!(fs::read_dir(&restarted.directory).unwrap().count(), usize::from(point != 4));
    }
}

#[test]
fn offchain_mutations_recover_a_kill_before_file_synchronization() {
    killed(0);
}

#[test]
fn offchain_mutations_recover_a_kill_after_file_synchronization() {
    killed(1);
}

#[test]
fn offchain_mutations_recover_a_kill_after_rename() {
    killed(2);
}

#[test]
fn offchain_mutations_recover_a_kill_after_directory_synchronization() {
    killed(3);
}

#[test]
fn offchain_mutations_recover_a_kill_before_parent_synchronization() {
    killed(4);
}

#[test]
fn offchain_mutations_recover_a_kill_before_cleanup_synchronization() {
    killed(5);
}

#[test]
fn offchain_mutations_recover_a_kill_after_cleanup_synchronization() {
    killed(6);
}
