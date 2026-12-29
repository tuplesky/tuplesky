//! Sessions that a test names itself (task-d158).
//!
//! The shim's own session lives as long as its process, on a credential
//! good for an hour. A test of what ends a session needs more of them: one
//! that two processes on two voters use at once, with a credential that
//! runs out when the test says, and one that is still asked for after an
//! operator revoked it. Such a session is named by a Jepsen key, and every
//! shim signs the same credential for it with the provisioned issuer's key.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use coord_harness::Provisioned;
use coord_harness::issuer::Minter;
use coord_types::ids::SessionId;
use serde_json::Value;

use crate::ops::{Codec, Verdict};
use crate::protocol;
use crate::session::{Session, Timing};

/// How long one operation of a named session may take. Short, because a
/// session that has ended fails every operation, and only by not being
/// bound within this.
const BUDGET: Duration = Duration::from_secs(3);

/// The named sessions this process holds, all on its own voter.
pub struct Named {
    dir: PathBuf,
    voter: usize,
    instance: u16,
    timing: Timing,
    issuer: Option<(Provisioned, Minter)>,
    open: BTreeMap<String, Session>,
}

/// A session's name and credential, from a request's `session`.
struct Credential {
    session: SessionId,
    issued: u64,
    lifetime: u64,
}

impl Named {
    /// None open yet, for the shim of voter `voter` (zero-based).
    pub fn new(dir: PathBuf, voter: usize, instance: u16, timing: Timing) -> Self {
        Named {
            dir,
            voter,
            instance,
            timing: Timing {
                attempt: timing.attempt.min(BUDGET),
                budget: timing.budget.min(BUDGET),
                connect: timing.connect.min(BUDGET),
            },
            issuer: None,
            open: BTreeMap::new(),
        }
    }

    /// Carry out `request` in the session that its `session` names, opened
    /// if this process doesn't hold it. A session that couldn't be opened
    /// submitted nothing.
    pub async fn handle(&mut self, codec: &Codec, request: &Value) -> Value {
        let id = request.get("id").cloned();
        let name = request["session"]["key"].to_string();
        if !self.open.contains_key(&name) {
            match self.open(codec, &request["session"]).await {
                Ok(session) => {
                    self.open.insert(name.clone(), session);
                }
                Err(e) => return protocol::render(id, Verdict::Fail(e)),
            }
        }
        let session = self.open.get_mut(&name).expect("opened above");
        let answer = protocol::answer(session, codec, request).await;
        // One whose connection is gone is opened anew next time, so a
        // session that has ended fails at once instead of after the budget.
        if !session.connected() {
            self.open.remove(&name);
        }
        answer
    }

    async fn open(&mut self, codec: &Codec, asked: &Value) -> Result<Session, String> {
        let credential = Credential::parse(codec, asked)?;
        if self.issuer.is_none() {
            let provisioned = Provisioned::read(&self.dir).map_err(|e| e.to_string())?;
            let minter = Minter::of(&provisioned).map_err(|e| e.to_string())?;
            self.issuer = Some((provisioned, minter));
        }
        let (provisioned, minter) = self.issuer.as_ref().expect("read above");
        let token = minter
            .sign(
                credential.session.0,
                credential.issued,
                credential.issued + credential.lifetime,
            )
            .ok_or("the harness could not sign a token")?;
        Session::open_with(
            provisioned,
            token,
            credential.session,
            self.voter,
            self.instance,
            self.timing,
        )
        .await
        .map_err(|e| format!("session-not-open: {e}"))
    }
}

impl Credential {
    fn parse(codec: &Codec, asked: &Value) -> Result<Self, String> {
        let number = |name: &str| {
            asked[name]
                .as_u64()
                .ok_or_else(|| format!("a session's `{name}` is a number of seconds"))
        };
        Ok(Credential {
            session: codec.session(&asked["key"]),
            issued: number("issued")?,
            lifetime: number("lifetime")?,
        })
    }
}
