//! The commands that both voters run.

use std::collections::VecDeque;

use coord_consensus::PayloadRecordV1;
use coord_core::effect::StoreUpdate;
use coord_state::policy::{Action, KeyInterval, PolicyRule};
use coord_storage::policy::{bootstrap_session, rule_update};
use coord_types::ids::*;
use coord_types::logical_v1::*;
use coord_types::{CommandId, RetryKey};

use crate::support;

pub const NS: NamespaceId = NamespaceId([5; 16]);
pub const SESSION: SessionId = SessionId([3; 16]);
pub const CLIENT: ClientInstanceId = ClientInstanceId([4; 16]);
pub const ALICE: PrincipalId = PrincipalId([0xa; 16]);
pub const CLUSTER: ClusterId = ClusterId([1; 16]);
pub const DOMAIN: DomainId = DomainId([2; 16]);
pub const REPLICA: ReplicaId = ReplicaId([7; 16]);

pub type Command = (CommandId, PayloadRecordV1);

pub fn rev(n: u64) -> KvRevision {
    KvRevision::new(n).unwrap()
}

/// The rows that let [`ALICE`] do anything in [`NS`].
pub fn bootstrap() -> Vec<StoreUpdate> {
    let mut updates = bootstrap_session(&SESSION, ALICE, 1 << 20, true).unwrap();
    for (i, action) in Action::ALL.iter().enumerate() {
        let rule = PolicyRule {
            principal: ALICE,
            action: *action,
            namespace: NS,
            interval: KeyInterval::all(),
        };
        updates.push(rule_update(&PolicyRuleId([i as u8 + 1; 16]), &rule).unwrap());
    }
    updates
}

/// The commands that a seed makes.
pub struct Commands {
    random: u64,
    sequence: u64,
    /// The revision that the last command may have reached.
    pub revision: u64,
    /// The last few commands, whose results a voter still has.
    kept: VecDeque<Command>,
}

impl Commands {
    pub fn new(seed: u64) -> Self {
        Commands {
            random: seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1,
            sequence: 0,
            revision: 0,
            kept: VecDeque::new(),
        }
    }

    pub fn below(&mut self, n: u64) -> u64 {
        self.random ^= self.random << 13;
        self.random ^= self.random >> 7;
        self.random ^= self.random << 17;
        self.random % n
    }

    pub fn command(&mut self, op: CanonicalOperation) -> Command {
        self.sequence += 1;
        let command = self.command_as(self.sequence, op);
        self.kept.push_back(command.clone());
        self.kept.drain(..self.kept.len().saturating_sub(3));
        command
    }

    pub fn command_as(&mut self, sequence: u64, op: CanonicalOperation) -> Command {
        let key = RetryKey {
            cluster_id: CLUSTER,
            domain_id: DOMAIN,
            session_id: SESSION,
            client_instance_id: CLIENT,
            request_sequence: RequestSequence::new(sequence).unwrap(),
        };
        let mut request = LogicalRequest::new(NS, op);
        request.canonicalize();
        let mut payload = support::payload_of(key, &request);
        // The client has the answers to all but the last few.
        if self.below(3) == 0 {
            payload.ack_through = sequence.saturating_sub(4);
        }
        (CommandId::derive(&key, &request).unwrap(), payload)
    }

    /// Some commands of any kind, each once. One that an earlier group had is a
    /// retry, which no log has.
    pub fn group(&mut self, framed: bool) -> Vec<Command> {
        let mut group: Vec<Command> = Vec::new();
        for _ in 0..1 + self.below(5) {
            let command = match self.below(12) {
                0 if !framed && !self.kept.is_empty() => {
                    let at = self.below(self.kept.len() as u64) as usize;
                    self.kept[at].clone()
                }
                _ => self.any(),
            };
            if group.iter().all(|(id, _)| *id != command.0) {
                group.push(command);
            }
        }
        group
    }

    fn key(&mut self) -> Vec<u8> {
        vec![b'a' + self.below(8) as u8]
    }

    fn put_of(&mut self, key: Vec<u8>) -> PutOp {
        let size = [0, 8, 200, 2000][self.below(4) as usize];
        PutOp {
            key,
            value: vec![self.below(256) as u8; size],
            lease: None,
            prev_kv: self.below(3) == 0,
        }
    }

    pub fn put(&mut self) -> CanonicalOperation {
        let key = self.key();
        CanonicalOperation::Put(self.put_of(key))
    }

    /// One command of any kind.
    pub fn any(&mut self) -> Command {
        let key = self.key();
        let interval = KeyRange::interval(key.clone(), b"z".to_vec());
        let op = match self.below(20) {
            0..=8 => self.put(),
            9..=12 => {
                // Some keys more than once, and a comparison that may fail.
                let puts = (0..1 + self.below(5))
                    .map(|i| {
                        let key = vec![b'a' + ((key[0] as u64 + i * 3) % 8) as u8];
                        BranchOp::Put(self.put_of(key))
                    })
                    .collect();
                CanonicalOperation::Txn(TxnOp {
                    compares: vec![Compare {
                        key: key.clone(),
                        target: CompareTarget::Version,
                        result: CompareResult::Greater,
                        operand: CompareOperand::Counter(self.below(6)),
                    }],
                    success: puts,
                    failure: vec![BranchOp::Put(self.put_of(key))],
                })
            }
            13 => CanonicalOperation::DeleteRange(DeleteRangeOp {
                range: KeyRange::exact(key),
                prev_kv: false,
            }),
            14 => CanonicalOperation::KineCreate(KineCreateOp {
                value: vec![1; 40],
                key,
                ttl_seconds: 0,
                binding: None,
            }),
            15 => CanonicalOperation::KineUpdate(KineUpdateOp {
                value: vec![2; 40],
                key,
                expected_mod_revision: rev(self.revision.saturating_sub(self.below(4)).max(1)),
                ttl_seconds: 0,
                binding: None,
            }),
            16 => CanonicalOperation::LeaseGrant {
                lease_id: LeaseId([self.below(3) as u8 + 1; 16]),
                ttl_seconds: 60,
            },
            17 => {
                let lease = Some(LeaseId([self.below(3) as u8 + 1; 16]));
                CanonicalOperation::Put(PutOp {
                    lease,
                    ..self.put_of(key)
                })
            }
            18 => CanonicalOperation::Range(RangeOp {
                range: interval,
                revision: None,
                limit: 3,
                keys_only: false,
                count_only: false,
            }),
            _ if self.sequence == 0 => self.put(),
            _ => {
                // Another request under a retry key that one had before.
                let sequence = 1 + self.below(self.sequence);
                let value = self.random.to_be_bytes().to_vec();
                let op = CanonicalOperation::Put(PutOp {
                    value,
                    ..self.put_of(key)
                });
                return self.command_as(sequence, op);
            }
        };
        self.command(op)
    }
}
