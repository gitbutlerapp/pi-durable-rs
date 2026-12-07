use std::io::{ErrorKind, Read as _, Write as _};
use std::os::unix::fs::PermissionsExt as _;
use std::os::unix::process::ExitStatusExt as _;
use std::time::Duration;

use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

use crate::{Command, Stdio, while_no_child_is_starting};

fn sees_descriptor(command: &mut Command, fd: i32) -> bool {
    command
        .args(["-c", &format!("test -e /dev/fd/{fd}")])
        .status_blocking()
        .unwrap()
        .success()
}

// On macOS a child starts with only the descriptors it is given. Elsewhere std makes every descriptor with
// close-on-exec, and one that lacks it, as here, is inherited, as Node's children inherit it.
#[cfg(target_vendor = "apple")]
#[test]
fn a_child_gets_no_socket_or_pipe_that_lacks_close_on_exec_as_one_does_while_another_thread_makes_it()
 {
    use std::os::fd::{AsFd as _, AsRawFd as _};

    use rustix::io::{FdFlags, fcntl_getfd, fcntl_setfd};

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let (reader, writer) = std::io::pipe().unwrap();
    for fd in [listener.as_fd(), reader.as_fd(), writer.as_fd()] {
        fcntl_setfd(fd, FdFlags::empty()).unwrap();
        assert!(!sees_descriptor(
            &mut Command::new("/bin/sh"),
            fd.as_raw_fd()
        ));
        assert!(
            !sees_descriptor(Command::new("sh").current_dir("/"), fd.as_raw_fd()),
            "nor when it starts in another directory"
        );
        let mut async_child = Command::new("sh");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let status = runtime
            .block_on(
                async_child
                    .args(["-c", &format!("test -e /dev/fd/{}", fd.as_raw_fd())])
                    .status(),
            )
            .unwrap();
        assert!(!status.success(), "nor when it starts on a runtime");
    }
    assert_eq!(fcntl_getfd(&listener).unwrap(), FdFlags::empty());
}

#[test]
fn a_child_keeps_the_standard_streams_it_inherits() {
    for fd in [0, 1, 2] {
        assert!(sees_descriptor(&mut Command::new("sh"), fd));
    }
}

#[test]
fn no_child_starts_while_a_port_is_bound_so_none_holds_a_copy_of_a_socket_on_it_then() {
    let (started, starts) = std::sync::mpsc::channel();
    let spawner = while_no_child_is_starting(|| {
        let spawner = std::thread::spawn(move || {
            Command::new("true").status_blocking().unwrap();
            started.send(()).unwrap();
        });
        assert!(
            starts.recv_timeout(Duration::from_millis(200)).is_err(),
            "the child waits"
        );
        spawner
    });
    starts.recv().unwrap();
    spawner.join().unwrap();
}

#[tokio::test]
async fn a_child_runs_in_its_directory_with_its_environment_and_its_streams_piped() {
    let directory = tempfile::tempdir().unwrap();
    let directory = directory.path().canonicalize().unwrap();
    let output = Command::new("sh")
        .args([
            "-c",
            "pwd; echo \"$GREETING\"; echo \"${HOME:-no home}\" >&2; exit 3",
        ])
        .current_dir(&directory)
        .env_clear()
        .env("GREETING", "hello")
        .output()
        .await
        .unwrap();
    assert_eq!(
        String::from_utf8(output.stdout).unwrap(),
        format!("{}\nhello\n", directory.display())
    );
    assert_eq!(output.stderr, b"no home\n");
    assert_eq!(output.status.code(), Some(3));

    let mut child = Command::new("cat")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    input.write_all(b"echoed").await.unwrap();
    drop(input);
    let mut echoed = String::new();
    child
        .stdout
        .take()
        .unwrap()
        .read_to_string(&mut echoed)
        .await
        .unwrap();
    assert_eq!(echoed, "echoed");
    assert!(child.wait().await.unwrap().success());
    assert_eq!(child.id(), None, "a reaped child has no pid");
}

#[tokio::test]
async fn an_inherited_environment_takes_changes_and_removals() {
    let output = Command::new("sh")
        .args([
            "-c",
            "echo \"${GREETING}|${HOME:-no home}\"; test -n \"$PATH\"",
        ])
        .env("GREETING", "hi")
        .env_remove("HOME")
        .output()
        .await
        .unwrap();
    assert_eq!(output.stdout, b"hi|no home\n");
    assert!(output.status.success());
}

#[test]
fn a_program_is_found_on_the_childs_path_relative_to_its_directory() {
    let directory = tempfile::tempdir().unwrap();
    let bin = directory.path().join("bin");
    std::fs::create_dir(&bin).unwrap();
    let script = bin.join("pi-spawn-greets");
    std::fs::write(&script, "#!/bin/sh\necho greeted\n").unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    let output = Command::new("pi-spawn-greets")
        .current_dir(directory.path())
        .env("PATH", "bin:/usr/bin:/bin")
        .output_blocking()
        .unwrap();
    assert_eq!(output.stdout, b"greeted\n");
    let output = Command::new("./bin/pi-spawn-greets")
        .current_dir(directory.path())
        .output_blocking()
        .unwrap();
    assert_eq!(
        output.stdout, b"greeted\n",
        "and a relative path from there"
    );
}

#[test]
fn a_child_writes_to_a_file_it_is_given_and_reads_from_nothing_by_default_when_collected() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("output");
    let file = std::fs::File::create(&path).unwrap();
    let output = Command::new("sh")
        .args(["-c", "cat; echo written"])
        .stdout(file)
        .output_blocking()
        .unwrap();
    assert!(output.status.success());
    assert!(output.stdout.is_empty());
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "written\n");
}

#[test]
fn a_blocking_child_has_pipes_that_block() {
    let mut child = Command::new("cat")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn_blocking()
        .unwrap();
    assert!(child.id() > 0);
    child.stdin.take().unwrap().write_all(b"piped").unwrap();
    let mut echoed = String::new();
    child
        .stdout
        .take()
        .unwrap()
        .read_to_string(&mut echoed)
        .unwrap();
    assert_eq!(echoed, "piped");
    assert!(child.wait().unwrap().success());
    assert!(child.try_wait().unwrap().unwrap().success());
}

#[test]
fn a_program_or_directory_that_is_not_there_fails_to_spawn() {
    let missing = Command::new("no-such-program-anywhere")
        .status_blocking()
        .unwrap_err();
    assert_eq!(missing.kind(), ErrorKind::NotFound);
    let nowhere = Command::new("sh")
        .current_dir("/no/such/directory")
        .status_blocking()
        .unwrap_err();
    assert_eq!(nowhere.kind(), ErrorKind::NotFound);
}

#[test]
fn a_program_that_is_there_but_cannot_run_fails_with_eacces() {
    let directory = tempfile::tempdir().unwrap();
    let script = directory.path().join("pi-spawn-not-runnable");
    std::fs::write(&script, "#!/bin/sh\n").unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o644)).unwrap();
    let error = Command::new("pi-spawn-not-runnable")
        .env("PATH", directory.path())
        .status_blocking()
        .unwrap_err();
    assert_eq!(error.raw_os_error(), Some(libc_eacces()));
    let error = Command::new(&script).status_blocking().unwrap_err();
    assert_eq!(error.raw_os_error(), Some(libc_eacces()));
}

fn libc_eacces() -> i32 {
    rustix::io::Errno::ACCESS.raw_os_error()
}

#[tokio::test]
async fn a_child_in_its_own_process_group_leads_it_and_one_killed_on_drop_dies() {
    let mut leader = Command::new("sleep")
        .arg("30")
        .process_group(0)
        .spawn()
        .unwrap();
    let pid = rustix::process::Pid::from_raw(i32::try_from(leader.id().unwrap()).unwrap()).unwrap();
    assert_eq!(rustix::process::getpgid(Some(pid)).unwrap(), pid);
    leader.kill().await.unwrap();
    assert_eq!(leader.wait().await.unwrap().signal(), Some(9));

    let dropped = Command::new("sleep")
        .arg("30")
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let pid =
        rustix::process::Pid::from_raw(i32::try_from(dropped.id().unwrap()).unwrap()).unwrap();
    drop(dropped);
    let gone = async {
        while rustix::process::test_kill_process(pid).is_ok() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), gone)
        .await
        .expect("the dropped child to be killed and reaped");
}

#[tokio::test]
async fn a_child_that_is_not_in_its_own_group_shares_the_parents() {
    let mut child = Command::new("sleep").arg("30").spawn().unwrap();
    let pid = rustix::process::Pid::from_raw(i32::try_from(child.id().unwrap()).unwrap()).unwrap();
    assert_eq!(
        rustix::process::getpgid(Some(pid)).unwrap(),
        rustix::process::getpgid(None).unwrap()
    );
    child.start_kill().unwrap();
    assert_eq!(child.wait().await.unwrap().signal(), Some(9));
}

#[test]
fn a_blocking_child_is_killed_and_reaped() {
    let mut child = Command::new("sleep").arg("30").spawn_blocking().unwrap();
    assert_eq!(child.try_wait().unwrap(), None);
    child.kill().unwrap();
    assert_eq!(child.wait().unwrap().signal(), Some(9));
}
