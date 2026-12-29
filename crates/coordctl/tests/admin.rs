//! `coordctl`'s admin-socket commands, run as the binary against a socket
//! that answers as a node would (#479 review: `catch-up status` dropped a
//! good answer and asked for a broker, which no test through the library
//! could see).
#![cfg(unix)]

use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixListener;
use std::path::Path;
use std::process::{Command, Output};
use std::thread;

/// Run `coordctl` with `args` against a socket that expects `line` and
/// answers `answer`.
fn against(dir: &Path, args: &[&str], line: &'static str, answer: &'static str) -> Output {
    let socket = dir.join("admin.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let node = thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        let mut asked = String::new();
        reader.read_line(&mut asked).unwrap();
        assert_eq!(asked.trim_end(), line);
        (&stream).write_all(answer.as_bytes()).unwrap();
    });
    let mut command = Command::new(env!("CARGO_BIN_EXE_coordctl"));
    for arg in args {
        command.arg(arg.replace("SOCKET", socket.to_str().unwrap()));
    }
    let output = command.output().unwrap();
    node.join().unwrap();
    output
}

#[test]
fn catch_up_status_prints_the_answer_and_exits_without_a_broker() {
    let dir = tempfile::tempdir().unwrap();
    let output = against(
        dir.path(),
        &["catch-up", "--socket", "SOCKET", "status"],
        "catch-up status",
        "ok\nreserve none\n",
    );
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&output.stdout), "reserve none\n");
}

#[test]
fn catch_up_status_refused_exits_one_with_the_reason() {
    let dir = tempfile::tempdir().unwrap();
    let output = against(
        dir.path(),
        &["catch-up", "--socket", "SOCKET", "status"],
        "catch-up status",
        "refused: this node does not vote\n",
    );
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "refused: this node does not vote\n"
    );
}
