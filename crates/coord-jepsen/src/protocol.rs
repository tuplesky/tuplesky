//! The line protocol a Jepsen client speaks to the shim.
//!
//! One JSON object per line in, one per line out, strictly in turn:
//!
//! ```text
//! {"f": "read",  "key": K}                      -> value, or null when absent
//! {"f": "write", "key": K, "value": V}          -> V
//! {"f": "cas",   "key": K, "value": [OLD, NEW]} -> [OLD, NEW], or fail
//! {"f": "txn",   "value": [["r", K, null], ["append", K, V], ["w", K, V], ...]}
//!                                               -> the micro-operations, reads filled in
//! {"f": "lease-grant",  "key": K, "value": TTL}        -> TTL, in seconds
//! {"f": "lease-attach", "key": K, "value": [COUNT, V]} -> [COUNT, V]
//! {"f": "lease-renew",  "key": K}  -> the lease's renewal sequence
//! {"f": "lease-revoke", "key": K}  -> how many keys it deleted
//! {"f": "lease-ttl",    "key": K}  -> {"renewals": N, "keys": COUNT}
//! {"f": "lease-read",   "key": K, "value": COUNT} -> the COUNT keys' values
//! {"f": "group-write", "key": K, "value": [[M, V], ...]} -> the write's revision
//! {"f": "group-list",  "key": K} -> {"revision": R, "items": [[M, V, MOD], ...]}
//! {"f": "group-watch", "key": K, "value": {"from": R, "ms": MS}}
//!     -> {"from": R, "through": R, "batches": [[R, [[M, V], ...]], ...], "closed": WHY}
//! {"f": "compact", "value": R} -> R
//! {"f": "session-id", "key": K} -> the session K names, as `coordctl` takes it
//! ```
//!
//! and every answer is `{"type": "ok", "value": ...}`,
//! `{"type": "fail", "error": ...}` or `{"type": "info", "error": ...}`,
//! with the request's `"id"` echoed when it had one. Keys and values are
//! any JSON; the shim stores a value as its JSON text.
//!
//! A read, or a transaction that reads one key, is one Range, which a
//! leader serves behind its confirmation round (task-d50); more keys are
//! one read-only transaction, which is ordered. Either is one snapshot.
//! A transaction that only reads is that snapshot read. One that writes
//! is optimistic, as the etcd test's is: a snapshot read of every key it
//! touches, then one transaction guarded on each of those keys'
//! modification revisions that writes the final value of every key it
//! wrote. The guard holding means nothing changed between the two, so
//! the reads of the first are the state the second committed against,
//! and the transaction is atomic at the second's execution point. The
//! guard failing is an established result in which nothing was written:
//! `fail`.
//!
//! A key has one lease, granted once. `lease-attach` puts V at each of
//! COUNT keys of the lease's own in one transaction, and `lease-read` is
//! one snapshot of them, so it sees all of an attach and all of an ending
//! or none of either. A lease operation that finds no lease, because it
//! ended or was never granted, is `fail` with `lease-not-found`.
//!
//! A group is the keys `[K, M]`, one for each member M. `group-write`
//! stores its members in one transaction, a `null` deleting one. A
//! `group-watch` opens a watch of the group from revision R, asking for
//! progress, and keeps it for MS milliseconds or until it closes. It
//! reports each complete revision's changes in the order they came
//! (`null`: deleted), the last revision that the watch says it is
//! complete through, and why it ended early: the close's reason, `lost`
//! for a stream or a connection that broke, `violation: ` and what came
//! where a watch may not send it, or `null` when the time was up. A
//! revision of which only a part came isn't reported.
//!
//! Any request may add `"session": {"key": K, "issued": T, "lifetime": S}`
//! to run in the session that K names instead of the shim's own, under a
//! credential issued at T (Unix seconds) for S seconds ([`crate::named`]).
//! Every shim makes the same credential of the same three. A request whose
//! session can't be bound within 3 s is `fail` with `session-not-open`.

use std::time::Duration;

use coord_types::ids::KvRevision;
use coord_types::logical_v1::LogicalRequest;
use coord_types::wire_v1::EventKindV1;
use serde_json::{Value, json};

use crate::named::Named;
use crate::ops::{self, Answer, Codec, Micro, Verdict};
use crate::session::{Session, Watched};

/// Handle one request line, in the session it names or else in the
/// process's own.
pub async fn handle(session: &mut Session, named: &mut Named, codec: &Codec, line: &str) -> Value {
    let request: Value = match serde_json::from_str(line) {
        Ok(v) => v,
        Err(e) => return render(None, Verdict::Fail(format!("unparseable request: {e}"))),
    };
    if request.get("session").is_some() {
        named.handle(codec, &request).await
    } else {
        answer(session, codec, &request).await
    }
}

/// Carry out one request in `session`.
pub async fn answer(session: &mut Session, codec: &Codec, request: &Value) -> Value {
    let id = request.get("id").cloned();
    let verdict = match run(session, codec, request).await {
        Ok(verdict) => verdict,
        Err(reason) => Verdict::Fail(reason),
    };
    render(id, verdict)
}

/// The answer line for `verdict`.
pub fn render(id: Option<Value>, verdict: Verdict) -> Value {
    let mut out = match verdict {
        Verdict::Ok(value) => json!({"type": "ok", "value": value}),
        Verdict::Fail(error) => json!({"type": "fail", "error": error}),
        Verdict::Info(error) => json!({"type": "info", "error": error}),
    };
    if let Some(id) = id {
        out["id"] = id;
    }
    out
}

fn field<'a>(request: &'a Value, name: &str) -> Result<&'a Value, String> {
    request
        .get(name)
        .ok_or_else(|| format!("the request has no `{name}`"))
}

async fn run(session: &mut Session, codec: &Codec, request: &Value) -> Result<Verdict, String> {
    match field(request, "f")?.as_str() {
        Some("read") => {
            let key = field(request, "key")?;
            let answer = session
                .execute_read(&codec.read(std::slice::from_ref(key)))
                .await;
            Ok(ops::read_verdict(answer, |r| {
                Ok(ops::snapshot(r, 1)?.remove(0).value)
            }))
        }
        Some("write") => {
            let key = field(request, "key")?;
            let value = field(request, "value")?;
            let answer = session.execute(&codec.write(key, value)).await;
            Ok(ops::write_verdict(answer, |r| {
                ops::put_applied(r).map(|()| Some(value.clone()))
            }))
        }
        Some("cas") => {
            let key = field(request, "key")?;
            let value = field(request, "value")?;
            let [old, new] = value.as_array().map(Vec::as_slice).unwrap_or_default() else {
                return Err(format!("a cas value is [old, new], not {value}"));
            };
            let answer = session.execute(&codec.cas(key, old, new)).await;
            Ok(ops::write_verdict(answer, |r| {
                ops::txn_succeeded(r).map(|ok| ok.then(|| value.clone()))
            }))
        }
        Some("txn") => {
            let mops = field(request, "value")?
                .as_array()
                .ok_or("a transaction is a list of micro-operations")?
                .iter()
                .map(Micro::parse)
                .collect::<Result<Vec<_>, _>>()?;
            Ok(txn(session, codec, &mops).await)
        }
        Some("lease-grant") => {
            let ttl = field(request, "value")?
                .as_u64()
                .and_then(|ttl| u32::try_from(ttl).ok())
                .ok_or("a lease's TTL is a number of seconds")?;
            let grant = codec.lease_grant(field(request, "key")?, ttl);
            Ok(lease_write(session, &grant).await)
        }
        Some("lease-renew") => {
            let renew = codec.lease_renew(field(request, "key")?);
            Ok(lease_write(session, &renew).await)
        }
        Some("lease-revoke") => {
            let revoke = codec.lease_revoke(field(request, "key")?);
            Ok(lease_write(session, &revoke).await)
        }
        Some("lease-ttl") => {
            let ttl = codec.lease_ttl(field(request, "key")?);
            let answer = session.execute_read(&ttl).await;
            Ok(ops::read_verdict(answer, ops::lease_report))
        }
        Some("lease-attach") => {
            let key = field(request, "key")?;
            let value = field(request, "value")?;
            let Some([count, put]) = value.as_array().map(Vec::as_slice) else {
                return Err(format!("an attach's value is [count, value], not {value}"));
            };
            let count = count.as_u64().ok_or("an attach's count is a number")?;
            let answer = session.execute(&codec.lease_attach(key, count, put)).await;
            Ok(ops::write_verdict(answer, |r| {
                ops::txn_succeeded(r).map(|ok| ok.then(|| value.clone()))
            }))
        }
        Some("lease-read") => {
            let count = field(request, "value")?
                .as_u64()
                .ok_or("a lease read's value is how many keys to read")?;
            let keys = ops::leased_keys(field(request, "key")?, count);
            let answer = session.execute_read(&codec.read(&keys)).await;
            Ok(ops::read_verdict(answer, |r| {
                let seen = ops::snapshot(r, keys.len())?;
                Ok(seen.into_iter().map(|s| s.value).collect())
            }))
        }
        Some("group-write") => {
            let write = codec.group_write(field(request, "key")?, field(request, "value")?)?;
            let answer = session.execute(&write).await;
            Ok(ops::write_verdict(answer, |r| {
                ops::txn_succeeded(r).map(|ok| ok.then(|| json!(r.revision.get())))
            }))
        }
        Some("group-list") => {
            let key = field(request, "key")?;
            let answer = session.execute_read(&codec.group_list(key)).await;
            Ok(ops::read_verdict(answer, |r| {
                ops::group_listed(codec, key, r)
            }))
        }
        Some("group-watch") => {
            let key = field(request, "key")?;
            let value = field(request, "value")?;
            let from = revision(&value["from"])?;
            let time = value["ms"].as_u64().ok_or("a watch's `ms` is a number")?;
            let (start, end) = codec.group(key);
            let watched = session
                .watch(start, end, from, Duration::from_millis(time))
                .await;
            Ok(match watched {
                Ok(watched) => Verdict::Ok(watched_value(codec, key, from, watched)),
                Err(reason) => Verdict::Fail(reason),
            })
        }
        Some("session-id") => {
            let session = codec.session(field(request, "key")?);
            let hex: String = session.0.iter().map(|b| format!("{b:02x}")).collect();
            Ok(Verdict::Ok(json!(hex)))
        }
        Some("compact") => {
            let value = field(request, "value")?;
            let answer = session.execute(&codec.compact(revision(value)?)).await;
            Ok(ops::write_verdict(answer, |r| {
                ops::compacted(r).map(|()| Some(value.clone()))
            }))
        }
        _ => Err(format!("unknown function {}", request["f"])),
    }
}

fn revision(value: &Value) -> Result<KvRevision, String> {
    value
        .as_u64()
        .and_then(|r| KvRevision::new(r).ok())
        .ok_or_else(|| format!("{value} is not a revision"))
}

fn watched_value(codec: &Codec, key: &Value, from: KvRevision, watched: Watched) -> Value {
    let batches: Vec<Value> = watched
        .batches
        .into_iter()
        .map(|(revision, events)| {
            let events: Vec<Value> = events
                .into_iter()
                .map(|e| {
                    let value = match e.kind {
                        EventKindV1::Put => ops::decode(e.value.as_slice()),
                        EventKindV1::Delete => Value::Null,
                    };
                    json!([codec.member(key, e.key.as_slice()), value])
                })
                .collect();
            json!([revision, events])
        })
        .collect();
    json!({
        "from": from.get(),
        "through": watched.through,
        "batches": batches,
        "closed": watched.closed,
    })
}

/// A lease operation that changes the lease.
async fn lease_write(session: &mut Session, request: &LogicalRequest) -> Verdict {
    let answer = session.execute(request).await;
    ops::write_verdict(answer, |r| ops::lease_report(r).map(Some))
}

async fn txn(session: &mut Session, codec: &Codec, mops: &[Micro]) -> Verdict {
    let keys = ops::keys_of(mops);
    // One budget for the whole operation: the snapshot and the guarded
    // write share it, and a snapshot that spends it leaves the write
    // unsubmitted.
    let deadline = session.deadline();
    let answer = session.execute_read_by(&codec.read(&keys), deadline).await;
    let seen = match answer {
        Answer::Established(response) => match ops::snapshot(&response, keys.len()) {
            Ok(seen) => seen,
            Err(reason) => return Verdict::Fail(reason),
        },
        // Nothing has been written yet, whatever became of the read.
        Answer::NotSubmitted(reason) | Answer::Unknown(reason) => return Verdict::Fail(reason),
    };
    let applied = match ops::apply(codec, mops, &seen) {
        Ok(applied) => applied,
        Err(reason) => return Verdict::Fail(reason),
    };
    if applied.writes.is_empty() {
        return Verdict::Ok(Value::Array(applied.completed));
    }
    let answer = session
        .execute_by(
            &codec.guarded_write(&applied.observed, &applied.writes),
            deadline,
        )
        .await;
    let completed = Value::Array(applied.completed);
    ops::write_verdict(answer, |r| {
        ops::txn_succeeded(r).map(|ok| ok.then_some(completed))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn answers_carry_the_request_id() {
        assert_eq!(
            render(Some(json!(7)), Verdict::Ok(json!([1]))),
            json!({"type": "ok", "value": [1], "id": 7})
        );
        assert_eq!(
            render(None, Verdict::Info("timeout".into())),
            json!({"type": "info", "error": "timeout"})
        );
        assert_eq!(
            render(None, Verdict::Fail("guard-failed".into())),
            json!({"type": "fail", "error": "guard-failed"})
        );
    }
}
