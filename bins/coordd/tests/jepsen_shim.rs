//! The Jepsen client shim against a running domain.
//!
//! `coord-jepsen` is what a Jepsen test's clients run: one bound session
//! per client, JSON lines in and out, every operation reported as `ok`,
//! `fail` or `info`. A checker takes `fail` as a promise that the
//! operation had no effect, so the two things shown here are that each
//! operation does what its line says against a real domain, and that a
//! write whose frontend is gone is `info` -- never `fail` -- while a read
//! that could not complete is `fail`.

use std::path::PathBuf;
use std::time::{Duration, Instant};

use coord_harness::domain::{Plan, provision};
use coord_jepsen::{Codec, Named, Session, Timing, protocol};
use serde_json::{Value, json};

fn binary() -> PathBuf {
    let mut path = std::env::current_exe().expect("test binary");
    path.pop();
    if path.ends_with("deps") {
        path.pop();
    }
    path.join("coordd")
}

fn workspace(name: &str) -> PathBuf {
    let mut path = std::env::temp_dir();
    path.push(format!("coordd-jepsen-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&path);
    std::fs::create_dir_all(&path).expect("workspace");
    path
}

fn timing() -> Timing {
    Timing {
        attempt: Duration::from_secs(2),
        budget: Duration::from_secs(10),
        connect: Duration::from_secs(10),
    }
}

/// Wait until every voter's last reports show both planes linked to the
/// other two, as `multi_host.rs` does: a daemon is live before its
/// links are, and a request before then waits on them.
fn meshed(provisioned: &coord_harness::domain::Provisioned) {
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    let last = |said: &str, prefix: &str| {
        said.lines()
            .filter_map(|line| line.strip_prefix(prefix))
            .filter_map(|rest| rest.split(' ').next()?.parse::<usize>().ok())
            .next_back()
    };
    for node in &provisioned.voters {
        loop {
            let said =
                std::fs::read_to_string(node.directory.join("coordd.log")).unwrap_or_default();
            if last(&said, "peers connected=") == Some(2)
                && last(&said, "voters submittable=") == Some(2)
            {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "voter {} never meshed:\n{said}",
                node.node
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

async fn ask(session: &mut Session, codec: &Codec, line: Value) -> Value {
    protocol::answer(session, codec, &line).await
}

/// Wait until the store of the voter in `directory` holds `revision`, by
/// its `coordctl state digest`.
async fn stored(directory: &std::path::Path, revision: u64) {
    let socket = directory.join("admin.sock");
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let socket = socket.clone();
        let answer = tokio::task::spawn_blocking(move || {
            coordctl::admin::request(&socket, "state digest", Duration::from_secs(20))
        })
        .await
        .expect("the request ran")
        .expect("the node answered");
        assert!(answer.ok, "{}", answer.text);
        let mut words = answer.text.split_whitespace();
        let held = words
            .by_ref()
            .find(|word| *word == "revision")
            .and_then(|_| words.next()?.parse::<u64>().ok())
            .unwrap_or_else(|| panic!("a digest names its revision: {}", answer.text));
        if held >= revision {
            return;
        }
        assert!(Instant::now() < deadline, "{revision}: {}", answer.text);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Every function of the line protocol, through a voter that is not the
/// genesis leader.
#[tokio::test(flavor = "multi_thread")]
async fn each_operation_does_what_its_line_says() {
    let dir = workspace("operations");
    let provisioned = provision(&Plan::loopback(dir.clone(), 3, 0)).expect("provisioned");
    coord_harness::run::initialize(&binary(), &provisioned).expect("initialized");
    let _daemons = coord_harness::run::start_all(&binary(), &provisioned).expect("started");
    meshed(&provisioned);

    // One minter for the process: two would name the same session.
    let minter = coord_harness::issuer::Minter::of(&provisioned).expect("minter");
    let mut session = Session::open_minted(&provisioned, &minter, 1, 1, timing())
        .await
        .expect("bound");
    let codec = Codec {
        namespace: session.namespace,
        prefix: "jepsen-test/".into(),
    };
    let ok = |value: Value| json!({"type": "ok", "value": value});

    assert_eq!(
        ask(&mut session, &codec, json!({"f": "read", "key": "r"})).await,
        ok(Value::Null)
    );
    // A compare against what that read reported for the absent key holds.
    assert_eq!(
        ask(
            &mut session,
            &codec,
            json!({"f": "cas", "key": "r", "value": [null, 2]})
        )
        .await,
        ok(json!([null, 2]))
    );
    assert_eq!(
        ask(
            &mut session,
            &codec,
            json!({"f": "write", "key": "r", "value": 3})
        )
        .await,
        ok(json!(3))
    );
    assert_eq!(
        ask(&mut session, &codec, json!({"f": "read", "key": "r"})).await,
        ok(json!(3))
    );
    assert_eq!(
        ask(
            &mut session,
            &codec,
            json!({"f": "cas", "key": "r", "value": [3, 4]})
        )
        .await,
        ok(json!([3, 4]))
    );
    // The value is 4 now, so a compare against 3 does not hold: an
    // established result in which nothing was written.
    assert_eq!(
        ask(
            &mut session,
            &codec,
            json!({"id": 9, "f": "cas", "key": "r", "value": [3, 5]})
        )
        .await,
        json!({"type": "fail", "error": "guard-failed", "id": 9})
    );
    assert_eq!(
        ask(&mut session, &codec, json!({"f": "read", "key": "r"})).await,
        ok(json!(4))
    );

    // A transaction sees its own appends, and the next one sees them all.
    assert_eq!(
        ask(
            &mut session,
            &codec,
            json!({"f": "txn", "value": [["r", 1, null], ["append", 1, 7], ["r", 1, null], ["append", 2, 8]]})
        )
        .await,
        ok(json!([["r", 1, null], ["append", 1, 7], ["r", 1, [7]], ["append", 2, 8]]))
    );
    assert_eq!(
        ask(
            &mut session,
            &codec,
            json!({"f": "txn", "value": [["append", 1, 9], ["r", 1, null], ["r", 2, null], ["w", 3, 1], ["r", 3, null]]})
        )
        .await,
        ok(json!([["append", 1, 9], ["r", 1, [7, 9]], ["r", 2, [8]], ["w", 3, 1], ["r", 3, 1]]))
    );
    // A second session on another voter reads what the first committed.
    let mut other = Session::open_minted(&provisioned, &minter, 2, 2, timing())
        .await
        .expect("bound");
    assert_eq!(
        ask(
            &mut other,
            &codec,
            json!({"f": "txn", "value": [["r", 1, null], ["r", 2, null]]})
        )
        .await,
        ok(json!([["r", 1, [7, 9]], ["r", 2, [8]]]))
    );

    let refused = ask(&mut session, &codec, json!({"f": "increment", "key": "r"})).await;
    assert_eq!(refused["type"], "fail");
    let refused = ask(
        &mut session,
        &codec,
        json!({"f": "txn", "value": [["x", 1, 2]]}),
    )
    .await;
    assert_eq!(refused["type"], "fail");
}

/// A lease through the line protocol: granted once, attached to its keys in
/// one step, renewed, and ended by a revocation or by its TTL, which take
/// every attached key at once and for good.
#[tokio::test(flavor = "multi_thread")]
async fn a_lease_ends_with_its_keys_by_revocation_or_by_its_ttl() {
    let dir = workspace("leases");
    let provisioned = provision(&Plan::loopback(dir.clone(), 3, 0)).expect("provisioned");
    coord_harness::run::initialize(&binary(), &provisioned).expect("initialized");
    let _daemons = coord_harness::run::start_all(&binary(), &provisioned).expect("started");
    meshed(&provisioned);
    // Leases have an owner, the principal, and every shim is the same one.
    let minter = coord_harness::issuer::Minter::of(&provisioned).expect("minter");
    let mut session = Session::open_minted(&provisioned, &minter, 1, 1, timing())
        .await
        .expect("bound");
    let mut other = Session::open_minted(&provisioned, &minter, 2, 2, timing())
        .await
        .expect("bound");
    let codec = Codec {
        namespace: session.namespace,
        prefix: "jepsen-test/".into(),
    };
    let ok = |value: Value| json!({"type": "ok", "value": value});
    let fail = |error: &str| json!({"type": "fail", "error": error});
    let op = |f: &str, key: u64, value: Value| json!({"f": f, "key": key, "value": value});

    for (n, (line, answer)) in [
        (op("lease-renew", 1, Value::Null), fail("lease-not-found")),
        (op("lease-grant", 1, json!(60)), ok(json!(60))),
        (op("lease-grant", 1, json!(60)), fail("lease-exists")),
        (op("lease-attach", 1, json!([3, 7])), ok(json!([3, 7]))),
        (op("lease-renew", 1, Value::Null), ok(json!(1))),
        (op("lease-renew", 1, Value::Null), ok(json!(2))),
        (
            op("lease-ttl", 1, Value::Null),
            ok(json!({"renewals": 2, "keys": 3})),
        ),
        (op("lease-read", 1, json!(3)), ok(json!([7, 7, 7]))),
        (op("lease-revoke", 1, Value::Null), ok(json!(3))),
        (op("lease-read", 1, json!(3)), ok(json!([null, null, null]))),
        (op("lease-ttl", 1, Value::Null), fail("lease-not-found")),
        (op("lease-renew", 1, Value::Null), fail("lease-not-found")),
        (
            op("lease-attach", 1, json!([3, 8])),
            fail("lease-not-found"),
        ),
        (op("lease-grant", 1, json!(60)), fail("lease-exists")),
    ]
    .into_iter()
    .enumerate()
    {
        let by = if n % 2 == 0 { &mut session } else { &mut other };
        assert_eq!(ask(by, &codec, line.clone()).await, answer, "{n}: {line}");
    }

    // One nobody renews ends by itself, no sooner than its TTL after the
    // grant was asked for.
    let asked = std::time::Instant::now();
    let grant = ask(&mut session, &codec, op("lease-grant", 2, json!(2))).await;
    assert_eq!(grant, ok(json!(2)));
    let attach = ask(&mut session, &codec, op("lease-attach", 2, json!([2, 1]))).await;
    assert_eq!(attach, ok(json!([2, 1])));
    loop {
        let read = ask(&mut session, &codec, op("lease-read", 2, json!(2))).await;
        if read == ok(json!([null, null])) {
            assert!(asked.elapsed() >= Duration::from_secs(2), "expired early");
            break;
        }
        assert_eq!(read, ok(json!([1, 1])));
        assert!(asked.elapsed() < Duration::from_secs(60), "never expired");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let ttl = ask(&mut session, &codec, op("lease-ttl", 2, Value::Null)).await;
    assert_eq!(ttl, fail("lease-not-found"));
}

/// A group through the line protocol: writes and lists that name their
/// revisions, and watches that give each revision whole and in order,
/// replayed and live, and refuse a start that was compacted.
#[tokio::test(flavor = "multi_thread")]
async fn a_watch_gives_each_revision_of_a_group_once_and_in_order() {
    let dir = workspace("watches");
    let provisioned = provision(&Plan::loopback(dir.clone(), 3, 0)).expect("provisioned");
    coord_harness::run::initialize(&binary(), &provisioned).expect("initialized");
    let _daemons = coord_harness::run::start_all(&binary(), &provisioned).expect("started");
    meshed(&provisioned);
    let minter = coord_harness::issuer::Minter::of(&provisioned).expect("minter");
    let mut writer = Session::open_minted(&provisioned, &minter, 1, 1, timing())
        .await
        .expect("bound");
    let mut watcher = Session::open_minted(&provisioned, &minter, 2, 2, timing())
        .await
        .expect("bound");
    let codec = Codec {
        namespace: writer.namespace,
        prefix: "jepsen-test/".into(),
    };
    let write = |value: Value| json!({"f": "group-write", "key": 1, "value": value});
    let watch = |from: u64, ms: u64| json!({"f": "group-watch", "key": 1, "value": {"from": from, "ms": ms}});

    let mut revisions = Vec::new();
    for value in [
        json!([[0, 1], [1, 1]]),
        json!([[1, 2]]),
        json!([[0, null], [2, 3]]),
    ] {
        let answer = ask(&mut writer, &codec, write(value)).await;
        assert_eq!(answer["type"], "ok", "{answer}");
        revisions.push(answer["value"].as_u64().expect("a revision"));
    }
    let [a, b, c] = revisions[..] else {
        unreachable!()
    };
    assert!(a < b && b < c, "{revisions:?}");
    // Another group's write is no event of this one.
    let other = json!({"f": "group-write", "key": 12, "value": [[0, 9]]});
    let d = ask(&mut writer, &codec, other).await["value"]
        .as_u64()
        .expect("a revision");
    assert_eq!(
        ask(&mut writer, &codec, json!({"f": "group-list", "key": 1})).await["value"],
        json!({"revision": d, "items": [[1, 2, b], [2, 3, c]]})
    );

    // History, then a write that comes while the watch is open.
    let (seen, live) = tokio::join!(ask(&mut watcher, &codec, watch(a, 3_000)), async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        ask(&mut writer, &codec, write(json!([[1, null]]))).await
    });
    let e = live["value"].as_u64().expect("a revision");
    assert_eq!(
        seen["value"],
        json!({
            "from": a,
            "through": e,
            "batches": [
                [a, [[0, 1], [1, 1]]],
                [b, [[1, 2]]],
                [c, [[0, null], [2, 3]]],
                [e, [[1, null]]],
            ],
            "closed": null,
        })
    );
    // A start in the middle, and one that has only another group's writes
    // after it, whose progress still covers them.
    let seen = ask(&mut watcher, &codec, watch(c, 1_000)).await;
    assert_eq!(
        seen["value"]["batches"],
        json!([[c, [[0, null], [2, 3]]], [e, [[1, null]]]])
    );

    // Once history below a revision is gone, a watch from below it says
    // so, as soon as the node's projection holds the compaction (until
    // then it serves that history whole). One from there is served.
    let compacted = ask(&mut writer, &codec, json!({"f": "compact", "value": c})).await;
    assert_eq!(compacted, json!({"type": "ok", "value": c}));
    let by = Instant::now() + Duration::from_secs(20);
    loop {
        let seen = ask(&mut writer, &codec, watch(b, 500)).await;
        if seen["value"]["closed"] == "compacted" {
            assert_eq!(seen["value"]["batches"], json!([]));
            break;
        }
        assert_eq!(
            seen["value"]["batches"],
            json!([[b, [[1, 2]]], [c, [[0, null], [2, 3]]], [e, [[1, null]]]])
        );
        assert!(Instant::now() < by, "the compaction never showed: {seen}");
    }
    let seen = ask(&mut writer, &codec, watch(c, 1_000)).await;
    assert_eq!(
        seen["value"]["batches"],
        json!([[c, [[0, null], [2, 3]]], [e, [[1, null]]]])
    );
}

/// A watch that starts further back than its queue holds (4,096 events by
/// default) still reaches the present: each time it is cut short it says
/// how far it got, and starting again from there goes on.
#[tokio::test(flavor = "multi_thread")]
async fn a_watch_far_behind_catches_up_in_steps() {
    const MEMBERS: u64 = 100;
    const WRITES: u64 = 60;
    let dir = workspace("far-behind");
    let provisioned = provision(&Plan::loopback(dir.clone(), 3, 0)).expect("provisioned");
    coord_harness::run::initialize(&binary(), &provisioned).expect("initialized");
    let _daemons = coord_harness::run::start_all(&binary(), &provisioned).expect("started");
    meshed(&provisioned);
    let mut session = Session::open(&dir, 1, 1, timing()).await.expect("bound");
    let codec = Codec {
        namespace: session.namespace,
        prefix: "jepsen-test/".into(),
    };
    let mut revisions = Vec::new();
    for n in 0..WRITES {
        let writes: Vec<Value> = (0..MEMBERS).map(|m| json!([m, n])).collect();
        let line = json!({"f": "group-write", "key": 1, "value": writes});
        let answer = ask(&mut session, &codec, line).await;
        revisions.push(answer["value"].as_u64().expect("a revision"));
    }
    let last = *revisions.last().expect("writes");
    let mut from = revisions[0];
    let mut seen = Vec::new();
    for _ in 0..10 {
        let line = json!({"f": "group-watch", "key": 1, "value": {"from": from, "ms": 3000}});
        let answer = ask(&mut session, &codec, line).await;
        let watched = &answer["value"];
        for batch in watched["batches"].as_array().expect("batches") {
            assert_eq!(batch[1].as_array().map(Vec::len), Some(MEMBERS as usize));
            seen.push(batch[0].as_u64().expect("a revision"));
        }
        let through = watched["through"].as_u64().expect("a revision");
        if through >= last {
            break;
        }
        assert!(
            through >= from,
            "the watch from {from} got nowhere: closed {}",
            watched["closed"]
        );
        from = through + 1;
    }
    assert_eq!(seen, revisions);
}

/// A session that a test names is one session in every process that opens
/// it. It ends when an operator revokes it or its credential runs out, on
/// the voters it was bound at and on the others.
#[tokio::test(flavor = "multi_thread")]
async fn a_named_session_ends_when_it_is_revoked_or_its_credential_runs_out() {
    let dir = workspace("named");
    let provisioned = provision(&Plan::loopback(dir.clone(), 3, 0)).expect("provisioned");
    coord_harness::run::initialize(&binary(), &provisioned).expect("initialized");
    let _daemons = coord_harness::run::start_all(&binary(), &provisioned).expect("started");
    meshed(&provisioned);
    let mut own = Session::open(&dir, 0, 1, timing()).await.expect("bound");
    let codec = Codec {
        namespace: own.namespace,
        prefix: "jepsen-test/".into(),
    };
    let mut shims: Vec<Named> = (0..3)
        .map(|voter| Named::new(dir.clone(), voter, 10 + voter as u16, timing()))
        .collect();
    let since_1970 = || {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("after 1970")
    };
    let line = |key: u64, issued: u64, lifetime: u64, value: u64| {
        json!({"f": "write", "key": ["s", key], "value": value,
               "session": {"key": key, "issued": issued, "lifetime": lifetime}})
    };
    let issued = since_1970().as_secs();

    // One session on two voters at once.
    let [first, second, third] = &mut shims[..] else {
        unreachable!()
    };
    let long = line(1, issued, 3_600, 1);
    let (a, b) = tokio::join!(first.handle(&codec, &long), second.handle(&codec, &long));
    assert_eq!(
        (&a["type"], &b["type"]),
        (&json!("ok"), &json!("ok")),
        "{a} {b}"
    );

    let id = ask(&mut own, &codec, json!({"f": "session-id", "key": 1})).await["value"]
        .as_str()
        .expect("an identity")
        .to_owned();
    let revoke = |id: String, voter: usize| {
        let socket = provisioned.voters[voter].directory.join("admin.sock");
        tokio::task::spawn_blocking(move || {
            coordctl::admin::request(
                &socket,
                &format!("session revoke {id}"),
                Duration::from_secs(20),
            )
            .expect("the node answered")
        })
    };
    let mut revoked = false;
    for voter in 0..3 {
        revoked |= revoke(id.clone(), voter).await.expect("ran").ok;
    }
    assert!(revoked, "no voter revoked {id}");
    let after = line(1, issued, 3_600, 2);
    for shim in [&mut *first, second, third] {
        // Twice: on the connection it had, and on one it has to bind.
        for _ in 0..2 {
            let answer = shim.handle(&codec, &after).await;
            println!("{answer}");
            assert_ne!(answer["type"], "ok", "{answer}");
        }
    }

    // A credential of eight seconds.
    let issued = since_1970().as_secs();
    let short = line(2, issued, 8, 3);
    let answer = first.handle(&codec, &short).await;
    assert_eq!(answer["type"], "ok", "{answer}");
    let left = Duration::from_secs(issued + 9).saturating_sub(since_1970());
    tokio::time::sleep(left).await;
    for shim in [first, second] {
        let answer = shim.handle(&codec, &line(2, issued, 8, 4)).await;
        println!("{answer}");
        assert_ne!(answer["type"], "ok", "{answer}");
    }

    for (key, value) in [(1, 1), (2, 3)] {
        let read = ask(&mut own, &codec, json!({"f": "read", "key": ["s", key]})).await;
        assert_eq!(read["value"], value, "{read}");
    }
}

/// A shim that lost a named session's connection opens the session again,
/// as a client instance of its own: a new write is none of those that it
/// sent before.
#[tokio::test(flavor = "multi_thread")]
async fn a_named_session_opened_again_sends_nothing_under_an_old_identity() {
    let dir = workspace("reopened");
    let provisioned = provision(&Plan::loopback(dir.clone(), 3, 0)).expect("provisioned");
    coord_harness::run::initialize(&binary(), &provisioned).expect("initialized");
    let mut daemons = coord_harness::run::start_all(&binary(), &provisioned).expect("started");
    meshed(&provisioned);
    let codec = Codec {
        namespace: Session::open(&dir, 0, 1, timing())
            .await
            .expect("bound")
            .namespace,
        prefix: "jepsen-test/".into(),
    };
    let mut shim = Named::new(dir.clone(), 2, 12, timing());
    let issued = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("after 1970")
        .as_secs();
    let session = json!({"key": 1, "issued": issued, "lifetime": 3_600});
    let write = |value: u64| json!({"f": "write", "key": 1, "value": value, "session": session});
    let read = json!({"f": "read", "key": 1, "session": session});
    for value in [1, 2] {
        let answer = shim.handle(&codec, &write(value)).await;
        assert_eq!(answer["type"], "ok", "{answer}");
    }

    drop(daemons.remove(2));
    let answer = shim.handle(&codec, &read).await;
    assert_eq!(answer["type"], "fail", "{answer}");
    let voter = &provisioned.voters[2];
    daemons.push(
        coord_harness::run::start_node(&binary(), &voter.node, &voter.config, &voter.directory)
            .expect("started"),
    );
    // Until the session is bound again, nothing is sent.
    let deadline = Instant::now() + Duration::from_secs(60);
    let answer = loop {
        let answer = shim.handle(&codec, &write(3)).await;
        let unopened = answer["error"]
            .as_str()
            .is_some_and(|e| e.starts_with("session-not-open"));
        if !unopened || Instant::now() > deadline {
            break answer;
        }
    };
    assert_eq!(answer["type"], "ok", "{answer}");
    let answer = shim.handle(&codec, &read).await;
    assert_eq!(answer["value"], 3, "{answer}");
}

/// A backup of one voter, restored on every voter of a successor that the
/// harness provisions for it: the successor holds exactly what the backup's
/// revision had, with its history, the old cluster's leases are gone but
/// not the keys they held, and new writes go on above that revision.
#[tokio::test(flavor = "multi_thread")]
async fn a_successor_serves_exactly_what_the_backup_held() {
    let run = |config: &std::path::Path, args: &[&str]| {
        let done = std::process::Command::new(binary())
            .arg("--config")
            .arg(config)
            .args(args)
            .output()
            .expect("coordd ran");
        let said = String::from_utf8_lossy(&done.stdout).into_owned();
        assert!(
            done.status.success(),
            "{args:?}: {said}{}",
            String::from_utf8_lossy(&done.stderr)
        );
        said
    };
    let dir = workspace("restored");
    let provisioned = provision(&Plan::loopback(dir.clone(), 3, 0)).expect("provisioned");
    coord_harness::run::initialize(&binary(), &provisioned).expect("initialized");
    let mut daemons = coord_harness::run::start_all(&binary(), &provisioned).expect("started");
    meshed(&provisioned);
    let mut old = Session::open(&dir, 0, 1, timing()).await.expect("bound");
    let codec = Codec {
        namespace: old.namespace,
        prefix: "jepsen-test/".into(),
    };
    // Without voter 3 every answer needs what voter 1 has in its own journal. With it
    // the other two are enough, and voter 1 can be killed a command short of its answer.
    drop(daemons.remove(2));
    let write = |value: Value| json!({"f": "group-write", "key": 1, "value": value});
    let mut revisions = Vec::new();
    for value in [json!([[0, 1], [1, 1]]), json!([[1, null], [2, 2]])] {
        let answer = ask(&mut old, &codec, write(value)).await;
        revisions.push(answer["value"].as_u64().expect("a revision"));
    }
    for line in [
        json!({"f": "lease-grant", "key": 7, "value": 600}),
        json!({"f": "lease-attach", "key": 7, "value": [2, 5]}),
    ] {
        let answer = ask(&mut old, &codec, line).await;
        assert_eq!(answer["type"], "ok", "{answer}");
    }

    // Voter 1 has answered all of it, and an answer doesn't wait for its
    // voter's own store (`ReleaseAtExecution`). What `state digest` reads
    // is what a backup of that store holds, so all of it is there once the
    // digest is at this revision, as the disaster recovery runbook has it.
    let list = json!({"f": "group-list", "key": 1});
    let listed = ask(&mut old, &codec, list.clone()).await;
    let answered = listed["value"]["revision"].as_u64().expect("a revision");
    assert!(answered > revisions[1], "{listed}");
    stored(&provisioned.voters[0].directory, answered).await;
    drop(daemons.remove(0));
    let backup = dir.join("backup");
    let said = run(
        &provisioned.voters[0].config,
        &["backup", "--out", backup.to_str().expect("utf-8")],
    );
    let boundary: u64 = said
        .split_whitespace()
        .find_map(|word| word.strip_prefix("revision="))
        .and_then(|revision| revision.parse().ok())
        .expect("a recovery point");
    assert_eq!(boundary, answered, "{said}");
    // And what the others go on to acknowledge isn't.
    let third = &provisioned.voters[2];
    daemons.push(
        coord_harness::run::start_node(&binary(), &third.node, &third.config, &third.directory)
            .expect("started"),
    );
    let mut other = Session::open(&dir, 1, 2, timing()).await.expect("bound");
    let lost = ask(&mut other, &codec, write(json!([[2, 3]]))).await;
    assert!(lost["value"].as_u64() > Some(boundary), "{lost}");
    drop(daemons);

    let successor = provision(&Plan {
        restores: Some(backup.clone()),
        ..Plan::loopback(dir.join("successor"), 3, 0)
    })
    .expect("provisioned");
    assert_ne!(successor.cluster, provisioned.cluster);
    for voter in &successor.voters {
        let fencing = voter.directory.join(coord_harness::domain::FENCING);
        run(
            &voter.config,
            &[
                "restore",
                "--dir",
                backup.to_str().expect("utf-8"),
                "--fencing",
                fencing.to_str().expect("utf-8"),
            ],
        );
    }
    let _daemons = coord_harness::run::start_all(&binary(), &successor).expect("started");
    meshed(&successor);

    let [a, b] = revisions[..] else {
        unreachable!()
    };
    let mut last = boundary;
    for voter in 0..3 {
        let mut new = Session::open(&dir.join("successor"), voter, 1, timing())
            .await
            .expect("bound");
        let listed = ask(&mut new, &codec, list.clone()).await;
        assert_eq!(
            listed["value"],
            json!({"revision": last, "items": [[0, 1, a], [2, 2, b]]}),
            "voter {voter}"
        );
        let watch = json!({"f": "group-watch", "key": 1, "value": {"from": a, "ms": 1_000}});
        let seen = ask(&mut new, &codec, watch).await;
        assert_eq!(
            seen["value"]["batches"],
            json!([[a, [[0, 1], [1, 1]]], [b, [[1, null], [2, 2]]]]),
            "voter {voter}: {seen}"
        );
        let lease = ask(&mut new, &codec, json!({"f": "lease-ttl", "key": 7})).await;
        assert_eq!(lease["error"], "lease-not-found", "{lease}");
        let held = json!({"f": "lease-read", "key": 7, "value": 2});
        assert_eq!(ask(&mut new, &codec, held).await["value"], json!([5, 5]));
        let more = json!({"f": "group-write", "key": 2, "value": [[voter, 1]]});
        let wrote = ask(&mut new, &codec, more).await["value"].as_u64();
        assert!(wrote > Some(last), "{wrote:?} after {last}");
        last = wrote.expect("a revision");
    }
}

/// With the session's frontend gone, a write is `info` and a read is
/// `fail`: nothing the shim cannot vouch for is reported as not having
/// happened, and nothing that cannot have happened is reported as
/// unknown.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_whose_frontend_is_gone_is_info_and_a_read_is_fail() {
    let dir = workspace("gone");
    let provisioned = provision(&Plan::loopback(dir.clone(), 3, 0)).expect("provisioned");
    coord_harness::run::initialize(&binary(), &provisioned).expect("initialized");
    let mut daemons = coord_harness::run::start_all(&binary(), &provisioned).expect("started");
    meshed(&provisioned);

    let short = Timing {
        attempt: Duration::from_millis(500),
        budget: Duration::from_secs(3),
        connect: Duration::from_secs(1),
    };
    let mut session = Session::open(&dir, 2, 3, short).await.expect("bound");
    let codec = Codec {
        namespace: session.namespace,
        prefix: "jepsen-test/".into(),
    };
    assert_eq!(
        ask(
            &mut session,
            &codec,
            json!({"f": "write", "key": "g", "value": 1})
        )
        .await["type"],
        "ok"
    );

    // Voter 3's frontend is this session's; stopping it loses every
    // answer from here on.
    drop(daemons.remove(2));

    // A read that is never answered is `fail`, and its identity is
    // retired with it: kept bound, it would hold the session's
    // acknowledged floor, and a window later every request of the
    // session would be refused as out of window.
    let floor = session.retired_through();
    let answer = ask(&mut session, &codec, json!({"f": "read", "key": "g"})).await;
    assert_eq!(answer["type"], "fail", "{answer}");
    assert_eq!(session.retired_through(), floor + 1);

    for line in [
        json!({"f": "write", "key": "g", "value": 2}),
        json!({"f": "cas", "key": "g", "value": [1, 2]}),
        json!({"f": "txn", "value": [["w", "h", 1]]}),
    ] {
        let answer = ask(&mut session, &codec, line.clone()).await;
        // The transaction's snapshot read comes first and cannot be
        // answered either, so it ends before anything is written: `fail`.
        let expected = if line["f"] == "txn" { "fail" } else { "info" };
        assert_eq!(answer["type"], expected, "{line} came to {answer}");
    }
    let answer = ask(&mut session, &codec, json!({"f": "read", "key": "g"})).await;
    assert_eq!(answer["type"], "fail", "{answer}");
}
