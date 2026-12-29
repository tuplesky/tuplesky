//! Who this node is, and which domain it belongs to (design Sections
//! 10.1, 20.4, 22.1).
//!
//! Neither answer comes from a setting. The domain, its cluster and its
//! committed voters come from the genesis manifest, which is the thing
//! every replica agrees on; this node's own replica and incarnation come
//! from the URI SAN of the certificate it presents, which is what the
//! node issuer bound them to.
//!
//! Reading the identity out of the certificate rather than out of the
//! configuration is the point. A node that could be told who it was
//! could be told it was somebody else: two processes configured with the
//! same replica identity would each open that replica's store, each vote
//! under it, and between them break the one thing a replica promises.
//! The certificate cannot be handed round that way, because the peers
//! that matter check it -- and so does this process, before it opens a
//! store under the identity: `main` refuses a certificate the trust
//! bundle did not issue, or whose key it does not hold, since reading an
//! identity out of a leaf anybody could sign would be the same as being
//! told it.
//!
//! The manifest is read only through its signature. The file holds the
//! manifest as the admin signed it, and it is verified against the admin
//! public key the configuration names before anything in it is used --
//! at `init`, so that what is pinned was signed, and at every start, so
//! that what is served was. A file that is valid JSON and signed by
//! nobody is not a genesis.

use coord_membership::genesis::GenesisManifest;
use coord_membership::membership::Membership;
use coord_node_issuer::parse_node_uri;
use coord_types::ids::{ReplicaId, ReplicaIncarnation};
use coord_types::wire_v1::PeerRole;
use rustls_pki_types::CertificateDer;
use rustls_pki_types::pem::PemObject;
use x509_parser::prelude::FromDer;

/// Why this node could not establish who it is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IdentityError {
    /// The admin public key could not be read, or is not a P-256 key.
    AdminKey {
        /// Where this node looked.
        path: String,
        /// Why.
        reason: String,
    },
    /// The manifest is not signed by the admin key, or not signed at all.
    Unsigned {
        /// Where the manifest is.
        path: String,
    },
    /// The genesis manifest could not be read or parsed.
    Manifest {
        /// Where this node looked.
        path: String,
        /// Why.
        reason: String,
    },
    /// The manifest parsed but does not describe a usable configuration.
    Membership {
        /// Why, from the membership rules.
        reason: String,
    },
    /// The node certificate carries no node-identity URI, so nothing says
    /// which replica this process is.
    NoNodeIdentity {
        /// Where the certificate is.
        path: String,
    },
    /// The certificate names another cluster than the genesis does.
    ForeignCluster {
        /// Where the certificate is.
        path: String,
    },
    /// The certificate names another domain than the genesis does.
    ForeignDomain {
        /// Where the certificate is.
        path: String,
    },
    /// This node's role votes, but the committed configuration does not
    /// name it as a voter at this incarnation.
    NotACommittedVoter {
        /// The replica the certificate names.
        replica: ReplicaId,
        /// The incarnation it names.
        incarnation: ReplicaIncarnation,
    },
    /// The committed configuration names this node as a voter, but
    /// commits to a different key than the one it holds.
    NotTheCommittedKey {
        /// The replica the certificate names.
        replica: ReplicaId,
    },
    /// This node's certificate is an observer's or a learner's, and the
    /// node it names is a committed voter's.
    NonVoterNamesVoter {
        /// The replica the certificate names.
        replica: ReplicaId,
        /// The role it was issued for.
        role: PeerRole,
    },
}

impl core::fmt::Display for IdentityError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            IdentityError::Manifest { path, reason } => {
                write!(f, "cannot read the genesis manifest at {path}: {reason}")
            }
            IdentityError::AdminKey { path, reason } => {
                write!(f, "cannot use the genesis admin key at {path}: {reason}")
            }
            IdentityError::Unsigned { path } => write!(
                f,
                "genesis quarantine: the manifest at {path} does not verify against \
                 the genesis admin key, so nothing in it is used and nothing is pinned"
            ),
            IdentityError::Membership { reason } => {
                write!(
                    f,
                    "the genesis manifest is not a usable configuration: {reason}"
                )
            }
            IdentityError::NoNodeIdentity { path } => write!(
                f,
                "the certificate at {path} carries no node identity: nothing says which replica this is"
            ),
            IdentityError::ForeignCluster { path } => write!(
                f,
                "the certificate at {path} belongs to another cluster than this genesis"
            ),
            IdentityError::ForeignDomain { path } => write!(
                f,
                "the certificate at {path} belongs to another domain than this genesis"
            ),
            IdentityError::NotACommittedVoter {
                replica,
                incarnation,
            } => write!(
                f,
                "this node votes, but the committed configuration does not name \
                 {} at incarnation {} as a voter",
                hex(&replica.0),
                incarnation.get()
            ),
            IdentityError::NotTheCommittedKey { replica } => write!(
                f,
                "the committed configuration names {} as a voter but commits to a \
                 different key than this node holds: no peer would accept it",
                hex(&replica.0)
            ),
            IdentityError::NonVoterNamesVoter { replica, role } => write!(
                f,
                "this node's {role:?} certificate names {}, a committed voter: every peer \
                 refuses it, since a non-voter never holds a voter's name. Issue this node \
                 a certificate under a node of its own, or its Voter certificate once it \
                 is committed",
                hex(&replica.0)
            ),
        }
    }
}

impl core::error::Error for IdentityError {}

/// The genesis manifest at `manifest_path`, verified against the admin
/// public key at `admin_key_path` -- and only if it verifies.
pub fn read_manifest(
    manifest_path: &str,
    admin_key_path: &str,
) -> Result<GenesisManifest, IdentityError> {
    let pem = std::fs::read(admin_key_path).map_err(|e| IdentityError::AdminKey {
        path: admin_key_path.to_owned(),
        reason: e.to_string(),
    })?;
    let admin = coord_membership::genesis::admin_key_from_pem(&pem).map_err(|_| {
        IdentityError::AdminKey {
            path: admin_key_path.to_owned(),
            reason: "not a PEM-encoded P-256 public key".into(),
        }
    })?;
    let text = std::fs::read_to_string(manifest_path).map_err(|e| IdentityError::Manifest {
        path: manifest_path.to_owned(),
        reason: e.to_string(),
    })?;
    let signed = coord_membership::genesis::SignedGenesis(text.trim().to_owned());
    coord_membership::genesis::verify_genesis(
        &signed,
        &admin,
        coord_membership::genesis::SUPPORTED_PROTOCOL_VERSIONS,
    )
    .map_err(|e| match e {
        coord_membership::genesis::GenesisError::Signature
        | coord_membership::genesis::GenesisError::Algorithm
        | coord_membership::genesis::GenesisError::Malformed => IdentityError::Unsigned {
            path: manifest_path.to_owned(),
        },
        other => IdentityError::Manifest {
            path: manifest_path.to_owned(),
            reason: format!("{other:?}"),
        },
    })
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// This node, placed in its domain.
pub struct Placed {
    /// The manifest the configuration was read from, which the store
    /// pins at initialization and matches on every later start.
    pub manifest: GenesisManifest,
    /// The committed configuration this node starts from.
    pub membership: Membership,
    /// The replica this node is, as its own certificate says.
    pub replica: ReplicaId,
    /// The incarnation the certificate binds.
    pub incarnation: ReplicaIncarnation,
    /// The role the certificate was issued for.
    pub role: PeerRole,
}

/// A single-voter domain is the test profile (task-d31): its quorum is
/// the one voter, which lets one process carry a request through
/// consensus in a test, and which no deployment survives the loss of.
/// A build without debug assertions, what ships, refuses it; three or
/// five voters are what the design allows.
fn single_voter_profile(membership: &Membership, test_build: bool) -> Result<(), IdentityError> {
    if membership.voter_count() == 1 && !test_build {
        return Err(IdentityError::Membership {
            reason: "a single-voter domain is the test profile, refused by a release build: \
                     commit three or five voters"
                .into(),
        });
    }
    Ok(())
}

/// Read the genesis manifest and this node's certificate, and say who
/// this node is.
///
/// `votes` is whether the configured role includes voting; a process
/// that votes must be a current committed voter, and one that does not
/// need only be of this cluster.
pub fn place(
    manifest_path: &str,
    admin_key_path: &str,
    certificate_path: &str,
    votes: bool,
) -> Result<Placed, IdentityError> {
    let manifest = read_manifest(manifest_path, admin_key_path)?;
    let membership =
        Membership::from_genesis(&manifest).map_err(|e| IdentityError::Membership {
            reason: format!("{e:?}"),
        })?;
    single_voter_profile(&membership, cfg!(debug_assertions))?;

    let (identity, leaf) = leaf_identity(certificate_path)?;
    // The cluster and domain are checked here and not only at the
    // handshake: a node of another cluster or domain would otherwise open
    // this domain's store under its own identity before any peer ever saw
    // its certificate.
    origin(&identity, &membership, certificate_path)?;
    non_voter_role(&identity, &membership)?;
    if votes {
        if !membership.is_current_voter(&identity.node, identity.incarnation) {
            return Err(IdentityError::NotACommittedVoter {
                replica: identity.node,
                incarnation: identity.incarnation,
            });
        }
        // Genesis commits to the key, not merely to the name. A voter
        // holding some other key starts perfectly well -- nothing it
        // does alone checks this -- and is then refused by every peer it
        // meets, which looks like a network problem. It is this node's
        // own problem and it is knowable here.
        let presented = spki(&leaf);
        if !membership.is_current_voter_key(&identity.node, identity.incarnation, &presented) {
            return Err(IdentityError::NotTheCommittedKey {
                replica: identity.node,
            });
        }
    }
    Ok(Placed {
        manifest,
        membership,
        replica: identity.node,
        incarnation: identity.incarnation,
        role: identity.role,
    })
}

/// An observer's or learner's certificate does not name a committed
/// voter's node. Such a node would start, and every peer would refuse
/// it with nothing said on its own side; it is this node's problem, and
/// knowable here (design Section 10.1).
fn non_voter_role(
    identity: &coord_node_issuer::NodeIdentity,
    membership: &Membership,
) -> Result<(), IdentityError> {
    if membership.non_voter_names_voter(&identity.node, identity.role) {
        return Err(IdentityError::NonVoterNamesVoter {
            replica: identity.node,
            role: identity.role,
        });
    }
    Ok(())
}

/// The certificate's cluster and domain are the genesis's.
fn origin(
    identity: &coord_node_issuer::NodeIdentity,
    membership: &Membership,
    certificate_path: &str,
) -> Result<(), IdentityError> {
    if identity.cluster != membership.cluster() {
        return Err(IdentityError::ForeignCluster {
            path: certificate_path.to_owned(),
        });
    }
    if identity.domain != membership.domain() {
        return Err(IdentityError::ForeignDomain {
            path: certificate_path.to_owned(),
        });
    }
    Ok(())
}

/// What this node's credential is against committed membership, and
/// when it has to be renewed (task-58).
///
/// The operator-facing answer to "why is this node not voting". A peer
/// learns only that a binding was refused -- which is the right amount
/// to tell it -- so the distinctions have to be available here, on the
/// node itself, where replacing one is actually done.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Inspected {
    /// The replica the certificate names.
    pub replica: ReplicaId,
    /// The generation it names.
    pub incarnation: ReplicaIncarnation,
    /// The role it binds.
    pub role: PeerRole,
    /// What the credential is against committed membership.
    pub credential: coord_membership::CredentialChange,
    /// Whether the certificate is an observer's or learner's naming a
    /// committed voter's node, which every peer refuses whatever
    /// `credential` says.
    pub names_a_voter: bool,
    /// The leaf's validity window.
    pub leaf: coord_node_issuer::Leaf,
    /// What to do about the leaf at the given instant.
    pub renewal: coord_node_issuer::Renewal,
}

/// Inspect this node's credential at `now`, without starting anything.
///
/// Deliberately separate from [`place`]: `place` decides whether this
/// process may serve and refuses when it may not, which is what a
/// daemon needs. An operator replacing a node needs the opposite -- a
/// report that is useful *because* the node cannot serve yet.
pub fn inspect(
    manifest_path: &str,
    admin_key_path: &str,
    certificate_path: &str,
    now: u64,
    policy: &coord_node_issuer::RenewalPolicy,
) -> Result<Inspected, IdentityError> {
    let manifest = read_manifest(manifest_path, admin_key_path)?;
    let membership =
        Membership::from_genesis(&manifest).map_err(|e| IdentityError::Membership {
            reason: format!("{e:?}"),
        })?;
    let (identity, leaf) = leaf_identity(certificate_path)?;
    origin(&identity, &membership, certificate_path)?;
    let credential =
        membership.classify_credential(&identity.node, identity.incarnation, &spki(&leaf));
    let leaf = validity(&leaf);
    // The jitter seed is this node's own identity, so the report is the
    // same report every time it is run rather than a different deadline
    // on each invocation.
    let seed = u64::from_be_bytes(identity.node.as_bytes()[..8].try_into().expect("16 bytes"));
    Ok(Inspected {
        replica: identity.node,
        incarnation: identity.incarnation,
        role: identity.role,
        names_a_voter: non_voter_role(&identity, &membership).is_err(),
        credential,
        leaf,
        renewal: crate::renewal::bounded(*policy, &leaf).decide(&leaf, now, seed),
    })
}

/// The validity window of the leaf at `certificate_path` and what to do
/// about it at `now`, as the serving loop decides it: for the collector's
/// leaf, which committed membership has nothing to say about (task-d02).
pub fn inspect_leaf(
    certificate_path: &str,
    now: u64,
    policy: &coord_node_issuer::RenewalPolicy,
) -> Result<(coord_node_issuer::Leaf, coord_node_issuer::Renewal), IdentityError> {
    let (identity, leaf) = leaf_identity(certificate_path)?;
    let leaf = validity(&leaf);
    let seed = crate::renewal::seed(&identity.node);
    let renewal = crate::renewal::bounded(*policy, &leaf).decide(&leaf, now, seed);
    Ok((leaf, renewal))
}

/// The leaf's validity window in unix seconds.
fn validity(leaf: &CertificateDer<'_>) -> coord_node_issuer::Leaf {
    x509_parser::certificate::X509Certificate::from_der(leaf).map_or(
        coord_node_issuer::Leaf {
            issued_at: 0,
            expires_at: 0,
        },
        |(_, x509)| coord_node_issuer::Leaf {
            issued_at: x509.validity().not_before.timestamp().max(0) as u64,
            expires_at: x509.validity().not_after.timestamp().max(0) as u64,
        },
    )
}

/// A certificate's SubjectPublicKeyInfo, which is what genesis commits
/// to for a voter and what a peer compares against.
fn spki(leaf: &CertificateDer<'_>) -> Vec<u8> {
    x509_parser::certificate::X509Certificate::from_der(leaf)
        .map(|(_, x509)| x509.public_key().raw.to_vec())
        .unwrap_or_default()
}

/// The node identity in the leaf certificate's URI SAN, and the leaf.
fn leaf_identity(
    path: &str,
) -> Result<(coord_node_issuer::NodeIdentity, CertificateDer<'static>), IdentityError> {
    let leaf = CertificateDer::pem_file_iter(path)
        .map_err(|e| IdentityError::Manifest {
            path: path.to_owned(),
            reason: format!("{e:?}"),
        })?
        .next()
        .and_then(Result::ok)
        .ok_or_else(|| IdentityError::NoNodeIdentity {
            path: path.to_owned(),
        })?;
    let (_, x509) = x509_parser::certificate::X509Certificate::from_der(&leaf).map_err(|_| {
        IdentityError::NoNodeIdentity {
            path: path.to_owned(),
        }
    })?;
    let san = x509
        .subject_alternative_name()
        .ok()
        .flatten()
        .ok_or_else(|| IdentityError::NoNodeIdentity {
            path: path.to_owned(),
        })?;
    for name in &san.value.general_names {
        if let x509_parser::extensions::GeneralName::URI(uri) = name
            && let Some(identity) = parse_node_uri(uri)
        {
            return Ok((identity, leaf.clone()));
        }
    }
    Err(IdentityError::NoNodeIdentity {
        path: path.to_owned(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use coord_membership::genesis::{VoterSeed, b64url, hex_id};

    fn membership(count: u8) -> Membership {
        Membership::from_genesis(&GenesisManifest {
            cluster: hex_id(&[1; 16]),
            domain: hex_id(&[2; 16]),
            epoch: 1,
            voters: (1..=count)
                .map(|n| VoterSeed {
                    node: hex_id(&[n; 16]),
                    incarnation: 1,
                    public_key: b64url(&[n; 32]),
                })
                .collect(),
            issuer_roots: vec!["cm9vdA".to_owned()],
            wif_rules: vec![serde_json::json!({ "issuer": "test" })],
            admin: hex_id(&[9; 16]),
            protocol_version: 1,
            features: Vec::new(),
            restores: None,
        })
        .expect("membership")
    }

    /// An observer's or learner's certificate naming a committed voter is
    /// refused on its own node, by name, at any generation: started, it
    /// would be refused by every peer with nothing said here. The same
    /// roles for a node no voter holds, and a voter's own, are placed.
    #[test]
    fn a_non_voter_certificate_naming_a_committed_voter_is_refused_on_its_node() {
        let membership = membership(3);
        let identity =
            |node: u8, incarnation: u64, role: PeerRole| coord_node_issuer::NodeIdentity {
                cluster: membership.cluster(),
                domain: membership.domain(),
                node: ReplicaId([node; 16]),
                incarnation: ReplicaIncarnation::new(incarnation).unwrap(),
                role,
            };
        for role in [PeerRole::Observer, PeerRole::Learner] {
            for incarnation in [1, 4] {
                let refused = non_voter_role(&identity(2, incarnation, role), &membership);
                assert_eq!(
                    refused,
                    Err(IdentityError::NonVoterNamesVoter {
                        replica: ReplicaId([2; 16]),
                        role,
                    }),
                    "{role:?} at {incarnation}"
                );
                assert!(
                    refused
                        .unwrap_err()
                        .to_string()
                        .contains("a committed voter"),
                    "the reason names it"
                );
            }
            assert_eq!(non_voter_role(&identity(9, 1, role), &membership), Ok(()));
        }
        for role in [PeerRole::Voter, PeerRole::Frontend] {
            assert_eq!(non_voter_role(&identity(2, 1, role), &membership), Ok(()));
        }
    }

    /// One voter is the test profile: a test build runs it, a release
    /// build refuses it by name; three and five run in either (task-d31).
    #[test]
    fn a_single_voter_domain_is_refused_by_a_release_build() {
        assert!(single_voter_profile(&membership(1), true).is_ok());
        let refused = single_voter_profile(&membership(1), false);
        assert!(
            matches!(&refused, Err(IdentityError::Membership { reason }) if reason.contains("test profile")),
            "{refused:?}"
        );
        for count in [3, 5] {
            for test_build in [true, false] {
                assert!(single_voter_profile(&membership(count), test_build).is_ok());
            }
        }
    }
}
