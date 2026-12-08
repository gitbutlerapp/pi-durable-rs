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

fn write_program(path: &std::path::Path, text: &str) {
    std::fs::write(path, text).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
}

// libuv starts the program as given, so a path with `=` in it is a path like any other, in another directory too.
#[test]
fn a_program_path_with_an_equals_sign_runs_that_program() {
    let directory = tempfile::tempdir().unwrap();
    let named = directory.path().join("a=b");
    std::fs::create_dir(&named).unwrap();
    write_program(&named.join("greets"), "#!/bin/sh\necho \"greeted $1\"\n");
    let output = Command::new("a=b/greets")
        .arg("echo")
        .current_dir(directory.path())
        .output_blocking()
        .unwrap();
    assert_eq!(output.stdout, b"greeted echo\n");
    assert!(output.status.success());
}

// libuv changes directory in posix_spawn's file actions, so a directory that is there but cannot be entered fails
// the spawn with EACCES, for a program on the path and for one with a slash.
#[cfg(target_vendor = "apple")]
#[test]
fn a_directory_that_cannot_be_entered_fails_to_spawn_with_eacces() {
    let directory = tempfile::tempdir().unwrap();
    let closed = directory.path().join("closed");
    std::fs::create_dir(&closed).unwrap();
    std::fs::set_permissions(&closed, std::fs::Permissions::from_mode(0o000)).unwrap();
    let searched = Command::new("sh")
        .args(["-c", "true"])
        .current_dir(&closed)
        .status_blocking();
    let given = Command::new("/bin/sh")
        .args(["-c", "true"])
        .current_dir(&closed)
        .status_blocking();
    std::fs::set_permissions(&closed, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert_eq!(searched.unwrap_err().raw_os_error(), Some(libc_eacces()));
    assert_eq!(given.unwrap_err().raw_os_error(), Some(libc_eacces()));
}

// posix_spawn runs no shell for a file without `#!`, as execvp would; libuv returns its ENOEXEC, and stops the
// path search there.
#[cfg(target_vendor = "apple")]
#[test]
fn an_executable_without_an_interpreter_line_fails_to_spawn_with_enoexec() {
    let directory = tempfile::tempdir().unwrap();
    let first = directory.path().join("first");
    let second = directory.path().join("second");
    std::fs::create_dir(&first).unwrap();
    std::fs::create_dir(&second).unwrap();
    let script = first.join("pi-spawn-no-interpreter");
    write_program(&script, "echo ran\n");
    write_program(
        &second.join("pi-spawn-no-interpreter"),
        "#!/bin/sh\necho ran\n",
    );
    let enoexec = Some(rustix::io::Errno::NOEXEC.raw_os_error());
    let error = Command::new(&script).status_blocking().unwrap_err();
    assert_eq!(error.raw_os_error(), enoexec);
    let error = Command::new(&script)
        .current_dir(directory.path())
        .status_blocking()
        .unwrap_err();
    assert_eq!(error.raw_os_error(), enoexec, "in another directory too");
    let path = std::env::join_paths([&first, &second]).unwrap();
    let error = Command::new("pi-spawn-no-interpreter")
        .env("PATH", &path)
        .current_dir(directory.path())
        .status_blocking()
        .unwrap_err();
    assert_eq!(error.raw_os_error(), enoexec, "and found on the path");
}

// libuv moves to the next path entry only on EACCES, ENOENT and ENOTDIR, and returns any other error at once.
#[cfg(target_vendor = "apple")]
#[test]
fn a_path_entry_that_fails_other_than_with_eacces_enoent_or_enotdir_ends_the_search() {
    let directory = tempfile::tempdir().unwrap();
    let first = directory.path().join("first");
    let second = directory.path().join("second");
    std::fs::create_dir(&first).unwrap();
    std::fs::create_dir(&second).unwrap();
    let looped = first.join("pi-spawn-looped");
    std::os::unix::fs::symlink(&looped, &looped).unwrap();
    write_program(&second.join("pi-spawn-looped"), "#!/bin/sh\necho ran\n");
    let path = std::env::join_paths([&first, &second]).unwrap();
    let error = Command::new("pi-spawn-looped")
        .env("PATH", &path)
        .status_blocking()
        .unwrap_err();
    assert_eq!(
        error.raw_os_error(),
        Some(rustix::io::Errno::LOOP.raw_os_error())
    );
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

// As Node's `stdio: ["pipe", "pipe", "pipe", "pipe"]`: the child writes to fd 3 and the parent reads the other end.
#[test]
fn a_pipe_passed_as_fd_3_carries_what_the_child_writes_to_the_parent() {
    let (mut reader, writer) = std::io::pipe().unwrap();
    let mut child = Command::new("sh")
        .args(["-c", "echo through-3 >&3"])
        .pass_fd(writer, 3)
        .spawn_blocking()
        .unwrap();
    assert!(child.wait().unwrap().success());
    let mut written = String::new();
    reader.read_to_string(&mut written).unwrap();
    assert_eq!(written, "through-3\n");
}

/// Set in the copy of the test binary that a test runs itself in, to run with descriptors 3 and 4 free.
const IN_A_FRESH_PROCESS: &str = "PI_SPAWN_TEST_IN_A_FRESH_PROCESS";

/// Runs the test `name` again in a copy of the test binary started through pi-spawn, which has only its three
/// standard streams open, and returns whether this is that copy.
fn in_a_fresh_process(name: &str) -> bool {
    in_a_copy(name, Command::new(std::env::current_exe().unwrap()))
}

#[cfg(target_vendor = "apple")]
/// Runs the test `name` again in a copy of the test binary that starts with `signals` ignored, as `sh`'s `trap ''`
/// leaves them across `exec` and as nohup does for SIGHUP, and returns whether this is that copy.
fn in_a_fresh_process_that_ignores(name: &str, signals: &str) -> bool {
    let mut copy = Command::new("/bin/sh");
    copy.arg("-c")
        .arg(format!("trap '' {signals}; exec \"$0\" \"$@\""))
        .arg(std::env::current_exe().unwrap());
    in_a_copy(name, copy)
}

fn in_a_copy(name: &str, mut copy: Command) -> bool {
    if std::env::var_os(IN_A_FRESH_PROCESS).is_some() {
        return true;
    }
    let output = copy
        .args([name, "--exact", "--nocapture", "--test-threads=1"])
        .env(IN_A_FRESH_PROCESS, "1")
        .output_blocking()
        .unwrap();
    assert!(
        output.status.success(),
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        String::from_utf8_lossy(&output.stdout).contains("1 passed"),
        "the copy ran the test"
    );
    false
}

// Chromium's `--remote-debugging-pipe` reads fd 3 and writes fd 4. Sources that already sit at each other's numbers
// still each reach the number they are passed as.
#[test]
fn two_fds_passed_as_3_and_4_from_sources_at_4_and_3_each_reach_their_number() {
    use std::os::fd::{AsRawFd as _, OwnedFd};

    if !in_a_fresh_process(
        "tests::two_fds_passed_as_3_and_4_from_sources_at_4_and_3_each_reach_their_number",
    ) {
        return;
    }
    let above = |fd: OwnedFd| rustix::io::fcntl_dupfd_cloexec(&fd, 10).unwrap();
    let (first_reader, first_writer) = std::io::pipe().unwrap();
    let (second_reader, second_writer) = std::io::pipe().unwrap();
    let (first_reader, first_writer) = (above(first_reader.into()), above(first_writer.into()));
    let (second_reader, second_writer) = (above(second_reader.into()), above(second_writer.into()));
    let at_3 = rustix::io::fcntl_dupfd_cloexec(&second_writer, 3).unwrap();
    let at_4 = rustix::io::fcntl_dupfd_cloexec(&first_writer, 3).unwrap();
    assert_eq!((at_3.as_raw_fd(), at_4.as_raw_fd()), (3, 4));
    drop((first_writer, second_writer));
    let mut command = Command::new("sh");
    command
        .args(["-c", "echo one >&3; echo two >&4"])
        .pass_fd(at_4, 3)
        .pass_fd(at_3, 4);
    assert!(command.status_blocking().unwrap().success());
    drop(command);
    assert_eq!(
        std::io::read_to_string(std::fs::File::from(first_reader)).unwrap(),
        "one\n"
    );
    assert_eq!(
        std::io::read_to_string(std::fs::File::from(second_reader)).unwrap(),
        "two\n"
    );
}

// A passed descriptor is open in the child, and it is the only one beyond the standard streams: `ls /dev/fd` lists
// 0, 1, 2, the passed 5, and the directory `ls` opens to list them.
#[cfg(target_vendor = "apple")]
#[tokio::test]
async fn a_passed_fd_stays_open_in_the_child_and_nothing_else_leaks_into_it() {
    let (_reader, writer) = std::io::pipe().unwrap();
    let bare = Command::new("ls").arg("/dev/fd").output().await.unwrap();
    let output = Command::new("ls")
        .arg("/dev/fd")
        .pass_fd(writer, 5)
        .output()
        .await
        .unwrap();
    let listed = |stdout: &[u8]| {
        let mut fds = String::from_utf8(stdout.to_vec())
            .unwrap()
            .lines()
            .map(|line| line.parse::<i32>().unwrap())
            .collect::<Vec<_>>();
        fds.sort_unstable();
        fds
    };
    let bare = listed(&bare.stdout);
    let mut expected = bare.clone();
    expected.push(5);
    expected.sort_unstable();
    expected.dedup();
    assert_eq!(bare.len(), 4, "0, 1, 2 and the listed directory: {bare:?}");
    assert_eq!(listed(&output.stdout), expected);
}

#[test]
fn a_passed_fd_at_a_standard_stream_or_passed_twice_fails_to_spawn() {
    for passed in [&[2][..], &[3, 3]] {
        let mut command = Command::new("true");
        for number in passed {
            command.pass_fd(std::io::pipe().unwrap().1, *number);
        }
        let error = command.status_blocking().unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidInput, "{passed:?}");
    }
}

#[test]
fn a_command_reads_back_the_variables_set_on_it() {
    let mut command = Command::new("true");
    assert_eq!(command.get_env("PATH"), None, "not one it inherits");
    command.env("GREETING", "hello").env_remove("PATH");
    assert_eq!(command.get_env("GREETING"), Some("hello".as_ref()));
    assert_eq!(command.get_env("PATH"), None);
    command.env_clear().env("PATH", "/bin");
    assert_eq!(command.get_env("PATH"), Some("/bin".as_ref()));
    assert_eq!(command.get_env("GREETING"), None);
}

// Node resets the signals it inherits as ignored to their defaults, and libuv starts every child with each signal at
// its default and none blocked. A child of a parent that ignores SIGHUP (nohup) or SIGINT (an `&` job in sh) dies of
// that signal. A child std starts keeps it ignored, which shows the parent does ignore it. Elsewhere std starts the
// child and defaults only SIGPIPE.
#[cfg(target_vendor = "apple")]
#[test]
fn a_child_starts_with_every_signal_at_its_default_when_the_parent_ignores_it() {
    if !in_a_fresh_process_that_ignores(
        "tests::a_child_starts_with_every_signal_at_its_default_when_the_parent_ignores_it",
        "HUP INT",
    ) {
        return;
    }
    for (name, number) in [("HUP", 1), ("INT", 2)] {
        let sends_itself = format!("kill -{name} $$; exit 0");
        let ignored = std::process::Command::new("sh")
            .args(["-c", &sends_itself])
            .status()
            .unwrap();
        assert!(ignored.success(), "the parent ignores SIG{name}");
        let status = Command::new("sh")
            .args(["-c", &sends_itself])
            .status_blocking()
            .unwrap();
        assert_eq!(status.signal(), Some(number), "SIG{name}");
    }
}
