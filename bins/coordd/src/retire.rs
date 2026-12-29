//! Ending a session for an operator (task-d157; design Section 9.2).
//!
//! `coordctl session revoke` asks the leader over its admin socket. The
//! leader orders one command, [`CanonicalOperation::RetireSession`], the
//! way it orders a lease's expiry: accepted with no admission, which no
//! caller's can be. The operator is answered once this node's own store
//! shows the session ended, so `ok` means that the domain refuses every
//! command of the session ordered from then on.
//!
//! The invocation is the session's, so asking twice, or a second leader
//! after a first, orders one command at most. Until the store shows the
//! outcome the proposal is presented again, as an expiry is: it may have
//! been lost on its way to a quorum.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use coord_storage::Persistence;
use coord_types::RetryKey;
use coord_types::ids::{
    ClientInstanceId, ClusterId, DomainId, NamespaceId, RequestSequence, SessionId,
};
use coord_types::logical_v1::{CanonicalOperation, LogicalRequest};
use coord_types::wire_v1::{MessageV1, RequestV1};
use tokio::sync::oneshot;

/// How long an operator waits for the outcome. Less than `coordctl` waits
/// for an answer, so it hears that nothing was confirmed.
const CONFIRM_WITHIN: Duration = Duration::from_secs(15);

/// How long a proposal may go unresolved before it is presented again.
const PRESENT_AGAIN: Duration = Duration::from_secs(2);

/// How often the store is read while an operator waits.
const POLL: Duration = Duration::from_millis(50);

/// The session a retirement's own invocation is bound to. An issuer names
/// sessions, never a caller, so no caller's invocation can take its place.
const INVOKER: SessionId = SessionId(*b"coordd.retire.v1");

/// Sessions operators have asked this leader to end.
pub struct Retirements {
    cluster: ClusterId,
    domain: DomainId,
    asked: BTreeMap<SessionId, Asked>,
    polled: Option<Instant>,
}

#[derive(Default)]
struct Asked {
    presented: Option<Instant>,
    /// Who waits, and until when.
    replies: Vec<(Instant, oneshot::Sender<String>)>,
}

/// What committed state says of a session.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    /// It may submit work.
    Active,
    /// It was ended.
    Retired,
    /// There is none.
    Unknown,
}

/// Read a session's standing from `store`, or `None` when it can't be.
pub fn standing<P: Persistence>(store: &P, session: &SessionId) -> Option<Standing> {
    let gated = store.reader().snapshot().ok()?;
    let row = coord_storage::views::session_record(gated.view(), session).ok()?;
    Some(match row {
        Some(record) if record.active => Standing::Active,
        Some(_) => Standing::Retired,
        None => Standing::Unknown,
    })
}

impl Retirements {
    /// Nothing asked yet, in this domain.
    pub const fn new(cluster: ClusterId, domain: DomainId) -> Self {
        Retirements {
            cluster,
            domain,
            asked: BTreeMap::new(),
            polled: None,
        }
    }

    /// End `session`, and answer `reply` once it has ended.
    pub fn ask(&mut self, session: SessionId, now: Instant, reply: oneshot::Sender<String>) {
        let asked = self.asked.entry(session).or_default();
        asked.replies.push((now + CONFIRM_WITHIN, reply));
        self.polled = None;
    }

    /// Answer whoever's session has ended or whose time is up, and return
    /// the commands to present to the voters now, as request frames.
    pub fn due(
        &mut self,
        now: Instant,
        standing: impl Fn(&SessionId) -> Option<Standing>,
    ) -> Vec<Vec<u8>> {
        if self.polled.is_some_and(|polled| now < polled + POLL) {
            return Vec::new();
        }
        self.polled = Some(now);
        let mut present = Vec::new();
        self.asked.retain(|session, asked| {
            if standing(session) == Some(Standing::Retired) {
                let said = format!("ok\nsession {} is revoked\n", hex(session));
                asked.answer(&said, |_| true);
                return false;
            }
            let said = format!(
                "refused: not confirmed within {} s, and it may still happen; ask again\n",
                CONFIRM_WITHIN.as_secs()
            );
            asked.answer(&said, |until| until <= now);
            if asked.replies.is_empty() {
                return false;
            }
            if asked
                .presented
                .is_none_or(|at| now.duration_since(at) >= PRESENT_AGAIN)
            {
                asked.presented = Some(now);
                present.extend(frame(self.cluster, self.domain, *session));
            }
            true
        });
        present
    }

    /// This node doesn't lead any more: whoever waits is sent to the
    /// leader. What was proposed may still be ordered.
    pub fn stand_down(&mut self) {
        for asked in std::mem::take(&mut self.asked).values_mut() {
            asked.answer(
                "refused: this node stopped leading before it was confirmed, and it may \
                 still happen; ask the leader\n",
                |_| true,
            );
        }
    }

    /// When [`Retirements::due`] has something to look at.
    pub fn next_deadline(&self) -> Option<Instant> {
        (!self.asked.is_empty()).then(|| {
            self.polled
                .map_or_else(Instant::now, |polled| polled + POLL)
        })
    }
}

impl Asked {
    /// Say so to those whose deadline `whose` picks.
    fn answer(&mut self, said: &str, whose: impl Fn(Instant) -> bool) {
        for (_, reply) in self.replies.extract_if(.., |(until, _)| whose(*until)) {
            let _ = reply.send(said.to_owned());
        }
    }
}

/// The command that ends `session`, as a request frame.
fn frame(cluster: ClusterId, domain: DomainId, session: SessionId) -> Option<Vec<u8>> {
    let mut logical = LogicalRequest::new(
        // Sessions are the domain's, so any namespace of it plans this.
        NamespaceId(domain.0),
        CanonicalOperation::RetireSession { session },
    );
    logical.canonicalize();
    let retry_key = RetryKey {
        cluster_id: cluster,
        domain_id: domain,
        session_id: INVOKER,
        client_instance_id: ClientInstanceId(session.0),
        request_sequence: RequestSequence::new(1).expect("nonzero"),
    };
    let request = RequestV1::new(retry_key, &logical, 0, 0).ok()?;
    MessageV1::Request(request).encode().ok()
}

/// A session's identity as `coordctl` takes and prints it.
pub fn hex(session: &SessionId) -> String {
    session.0.iter().map(|b| format!("{b:02x}")).collect()
}

/// The session that 32 hexadecimal digits name.
pub fn parse(text: &str) -> Option<SessionId> {
    if text.len() != 32 || !text.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let mut id = [0u8; 16];
    for (i, byte) in id.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&text[2 * i..2 * i + 2], 16).ok()?;
    }
    Some(SessionId(id))
}

#[cfg(test)]
mod tests {
    use super::*;

    const CLUSTER: ClusterId = ClusterId([1; 16]);
    const DOMAIN: DomainId = DomainId([2; 16]);
    const SESSION: SessionId = SessionId([7; 16]);

    fn asked(now: Instant) -> (Retirements, oneshot::Receiver<String>) {
        let mut retirements = Retirements::new(CLUSTER, DOMAIN);
        let (reply, answer) = oneshot::channel();
        retirements.ask(SESSION, now, reply);
        (retirements, answer)
    }

    #[test]
    fn a_retirement_is_presented_until_the_store_shows_it() {
        let now = Instant::now();
        let (mut retirements, mut answer) = asked(now);
        let active = |_: &SessionId| Some(Standing::Active);
        let first = retirements.due(now, active);
        assert_eq!(first.len(), 1);
        // Not again at once, nor before the store may be read again.
        let soon = now + Duration::from_millis(10);
        assert!(retirements.due(soon, |_| unreachable!()).is_empty());
        assert!(retirements.due(now + POLL, active).is_empty());
        assert!(answer.try_recv().is_err());
        let later = now + PRESENT_AGAIN;
        assert_eq!(retirements.due(later, active), first, "the same invocation");
        let done = later + POLL;
        assert!(
            retirements
                .due(done, |_| Some(Standing::Retired))
                .is_empty()
        );
        let said = answer.try_recv().expect("answered");
        assert!(
            said.starts_with("ok\n") && said.contains(&hex(&SESSION)),
            "{said}"
        );
        assert_eq!(retirements.next_deadline(), None);
    }

    #[test]
    fn an_operator_hears_that_nothing_was_confirmed() {
        let now = Instant::now();
        let (mut retirements, mut answer) = asked(now);
        // A store that can't be read confirms nothing.
        assert_eq!(retirements.due(now, |_| None).len(), 1);
        assert!(retirements.due(now + CONFIRM_WITHIN, |_| None).is_empty());
        assert!(
            answer
                .try_recv()
                .expect("answered")
                .starts_with("refused: not confirmed")
        );

        // One who asks later waits longer, and keeps nobody else waiting.
        let (mut retirements, mut first) = asked(now);
        let (reply, mut second) = oneshot::channel();
        retirements.ask(SESSION, now + POLL, reply);
        assert_eq!(retirements.due(now + CONFIRM_WITHIN, |_| None).len(), 1);
        assert!(first.try_recv().is_ok());
        assert!(second.try_recv().is_err());
        retirements.due(now + POLL + CONFIRM_WITHIN, |_| None);
        assert!(second.try_recv().is_ok());
        assert_eq!(retirements.next_deadline(), None);

        let (mut retirements, mut answer) = asked(now);
        retirements.stand_down();
        assert!(
            answer
                .try_recv()
                .expect("answered")
                .contains("ask the leader")
        );
        assert_eq!(retirements.next_deadline(), None);
    }

    #[test]
    fn a_session_is_named_by_its_digits() {
        assert_eq!(parse(&hex(&SESSION)), Some(SESSION));
        assert_eq!(parse("07"), None);
        assert_eq!(parse(&"+7".repeat(16)), None);
        assert_eq!(parse(&"é".repeat(16)), None);
    }
}
