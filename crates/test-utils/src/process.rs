use core::time::Duration;
use std::ffi::OsString;
use std::fs::File;
use std::io::{Read as _, Seek as _, Write as _};
#[cfg(unix)]
use std::os::unix::process::CommandExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};

/// The calling thread's alternate signal stack, in bytes.
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub fn signal_stack_bytes() -> std::io::Result<usize> {
    let mut stack = nix::libc::stack_t { ss_sp: core::ptr::null_mut(), ss_flags: 0, ss_size: 0 };
    // SAFETY: a null first argument only queries the stack, writing to the local value.
    if unsafe { nix::libc::sigaltstack(core::ptr::null(), &raw mut stack) } != 0_i32 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(stack.ss_size)
}

/// The variable naming the test a child process of the test binary runs alone.
const ALONE: &str = "SHUKUZO_TEST_ALONE";

/// The variable naming the directory a parent test hands the child process it starts.
const DIRECTORY: &str = "SHUKUZO_TEST_DIRECTORY";

/// The value the parent test set in `variable` for this child process of the test binary.
#[expect(
    clippy::disallowed_methods,
    reason = "a shared test helper has no `main` to read the variable in; the parent sets it for the child"
)]
fn from_parent(variable: &str) -> Option<OsString> {
    std::env::var_os(variable)
}

/// Runs `test` as the only test of a child process of this test binary, for a test whose subject
/// is the process itself: a signal it raises reaches every thread of the process, and so every
/// other test running beside it. The child runs this test by its exact name with the variable
/// set; the parent asserts that it passed.
/// The parent ends the process at [`PROGRESS`], including workers its scopes cannot join
/// and, on Unix, nested commands in the test's process group.
pub fn alone(test: impl FnOnce()) {
    let thread = std::thread::current();
    let name = thread.name().expect("libtest names each test thread");
    if from_parent(ALONE).is_some_and(|alone| alone == name) {
        return test();
    }
    let output = output(
        &format!("test {name} finishes"),
        &mut test_command(name).expect("test binary path"),
        PROGRESS,
        None,
    )
    .expect("run the test in its own process");
    assert!(
        output.status.success(),
        "{name} in its own process: {}\n{}{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
}

/// The bound for a test process to finish.
pub const PROGRESS: Duration = Duration::from_secs(300);

/// The pause between checks where the native handle exposes no timed wait.
pub const INTERVAL: Duration = Duration::from_millis(10);

#[cfg(unix)]
const GROUP: &str = "SHUKUZO_TEST_PROCESS_GROUP";

/// The enclosing isolated test's Unix process group, inherited by its commands.
#[cfg(unix)]
#[expect(
    clippy::disallowed_methods,
    reason = "a shared test helper has no `main` to read the variable in; the parent command sets it"
)]
pub fn inherited_group() -> Option<core::num::NonZeroU32> {
    std::env::var_os(GROUP).map(|group| {
        group
            .to_str()
            .expect("the test process group is UTF-8")
            .parse()
            .expect("the test process group is a positive PID")
    })
}

/// Runs this test binary by its exact test name, publishing the Unix group before exec.
pub fn test_command(name: &str) -> std::io::Result<Command> {
    let binary = std::env::current_exe()?;
    #[cfg(unix)]
    let mut command = {
        let mut command = Command::new("/bin/sh");
        // reason: the group leader's PID is known in the child, and exec preserves that PID.
        let _ = command
            .args([
                "-c",
                "export SHUKUZO_TEST_PROCESS_GROUP=\"${SHUKUZO_TEST_PROCESS_GROUP:-$$}\"; exec \"$@\"",
                "shukuzo-test-group",
            ])
            .arg(binary);
        command
    };
    #[cfg(not(unix))]
    let mut command = Command::new(binary);
    let _ = command
        .args(["--exact", name, "--nocapture", "--test-threads", "1"])
        // reason: a background task's panic can otherwise leave only a later wait's timeout.
        .env("RUST_BACKTRACE", "1")
        .env(ALONE, name);
    Ok(command)
}

/// Runs this test binary by its exact test name, as [`test_command`] does, handing the child
/// `directory`, which it reads with [`handed_directory`].
pub fn test_command_in(name: &str, directory: &Path) -> std::io::Result<Command> {
    let mut command = test_command(name)?;
    let _ = command.env(DIRECTORY, directory);
    Ok(command)
}

/// The directory the parent test handed this process with [`test_command_in`], when this process
/// is that child.
pub fn handed_directory() -> Option<PathBuf> {
    from_parent(DIRECTORY).map(PathBuf::from)
}

/// Captures streams in files so waiting for their pipe readers cannot outlive the process.
pub fn output(
    what: &str,
    command: &mut Command,
    limit: Duration,
    input: Option<&[u8]>,
) -> std::io::Result<Output> {
    let stdout = tempfile::tempfile()?;
    let stderr = tempfile::tempfile()?;
    let stdin = match input {
        Some(bytes) => {
            let mut file = tempfile::tempfile()?;
            file.write_all(bytes)?;
            file.rewind()?;
            Stdio::from(file)
        }
        None => Stdio::null(),
    };
    #[cfg(unix)]
    {
        let group = match inherited_group() {
            Some(group) => group.get().try_into().expect("the test group fits a PID"),
            None => 0,
        };
        let _ = command.process_group(group);
    }
    let child = command
        .stdin(stdin)
        .stdout(Stdio::from(stdout.try_clone()?))
        .stderr(Stdio::from(stderr.try_clone()?))
        .spawn()?;
    collected(what, child, (stdout, stderr), limit)
}

/// Collects a child in the inherited test group, or its own Unix group outside an isolated test.
/// A deadline kills the owning group; the enclosing supervisor records the test's failure.
#[expect(clippy::disallowed_methods, reason = "this helper owns the process wait's clock")]
pub fn collected(
    what: &str,
    mut child: Child,
    (mut stdout, mut stderr): (File, File),
    limit: Duration,
) -> std::io::Result<Output> {
    let started = std::time::Instant::now();
    let id = child.id();
    // reason: std's child handle has no timed wait or completion notification.
    let result = loop {
        if let Some(status) = child.try_wait()? {
            break Ok(status);
        }
        let remaining = limit.saturating_sub(started.elapsed());
        if remaining.is_zero() {
            #[cfg(unix)]
            {
                let group = match inherited_group() {
                    Some(group) => group.get(),
                    None => id,
                };
                // reason: a nested deadline also ends its caller, so record the cause before killing the group.
                eprintln!(
                    "timed out waiting until {what} after {:?} (bound {limit:?}); last state: terminating group {group}, command {id}",
                    started.elapsed(),
                );
                let killed = Command::new("/bin/kill")
                    .args(["-KILL", "--", &format!("-{group}")])
                    .output()?;
                if !killed.status.success() {
                    return Err(std::io::Error::other(format!(
                        "terminate process group {group} while waiting until {what}: {}; {}",
                        killed.status,
                        String::from_utf8_lossy(&killed.stderr),
                    )));
                }
            }
            #[cfg(not(unix))]
            child.kill()?;
            break Err(child.wait()?);
        }
        std::thread::sleep(INTERVAL.min(remaining));
    };
    stdout.rewind()?;
    stderr.rewind()?;
    let mut output = Vec::new();
    let mut errors = Vec::new();
    let output_len = stdout.metadata()?.len();
    let errors_len = stderr.metadata()?.len();
    let _ = stdout.take(output_len).read_to_end(&mut output)?;
    let _ = stderr.take(errors_len).read_to_end(&mut errors)?;
    let status = match result {
        Ok(status) => status,
        Err(status) => panic!(
            "timed out waiting until {what} after {:?} (bound {limit:?}); last state: process {id} stopped with {status}; {} stdout bytes, {} stderr bytes\nstdout:\n{}\nstderr:\n{}",
            started.elapsed(),
            output.len(),
            errors.len(),
            String::from_utf8_lossy(&output),
            String::from_utf8_lossy(&errors),
        ),
    };
    Ok(Output { status, stdout: output, stderr: errors })
}
