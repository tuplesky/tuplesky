//! task-42 acceptance: a signed, pinned genesis initializes durable
//! membership; the peer binder binds node certificates issued by the WIF
//! issuer and refuses wrong origin, stale generation, and frontend,
//! observer or learner certificates claiming a voter slot; a cloned
//! identity carries the same incarnation and is never counted twice;
//! missing or rolled-back durable state quarantines rather than
//! reinitializing.

use std::collections::BTreeMap;

use coord_authn::ClockHealth;
use coord_membership::genesis::b64url;
use coord_membership::init::{GenesisStore, StoreFailure};
use coord_membership::{
    GenesisError, GenesisManifest, InitError, Membership, PeerBinder, SignedGenesis, VoterSeed,
    initialize, sign_genesis, verify_genesis,
};
use coord_node_issuer::{Ca, NodeIssuer, NodeRequest, RolePolicy};
use coord_transport::{BindError, IdentityBinder};
use coord_types::identity::Digest32;
use coord_types::ids::{
    ClusterId, DomainId, PrincipalId, ReplicaId, ReplicaIncarnation, StoreInstanceId,
};
use coord_types::wire_v1::{BoundedVec, HelloV1, PeerRole};
use jsonwebtoken::{Algorithm, DecodingKey, EncodingKey};
use rcgen::string::Ia5String;
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, KeyPair, KeyUsagePurpose, SanType};
use rustls_pki_types::CertificateDer;
use time::OffsetDateTime;

const CLUSTER: ClusterId = ClusterId([1; 16]);
const DOMAIN: DomainId = DomainId([2; 16]);
/// A sibling domain of the same cluster, under the same issuer.
const SIBLING: DomainId = DomainId([3; 16]);
/// A node of either domain, in any role, issued to one workload that
/// names the role and the domain it asks for.
const ANY_ROLE: [(u8, PeerRole); 5] = [
    (9, PeerRole::Observer),
    (10, PeerRole::Learner),
    (11, PeerRole::Frontend),
    (12, PeerRole::KineCollector),
    (13, PeerRole::Client),
];
const NOW: u64 = 1_700_000_000;
const AUD: &str = "node-enrollment";
const K8S_ISS: &str = "https://kubernetes.default.svc";

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn ecdsa() -> KeyPair {
    KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap()
}

// ---- an admin signing key for genesis (ES256 JWK) --------------------------

struct AdminKey {
    enc: EncodingKey,
    x: String,
    y: String,
}

fn admin_key() -> AdminKey {
    let key = ecdsa();
    let point = key.public_key_raw();
    AdminKey {
        enc: EncodingKey::from_ec_der(&key.serialize_der()),
        x: coord_sts::keys::b64url(&point[1..33]),
        y: coord_sts::keys::b64url(&point[33..65]),
    }
}

fn pinned(admin: &AdminKey) -> DecodingKey {
    DecodingKey::from_ec_components(&admin.x, &admin.y).unwrap()
}

/// The genesis protocol versions a node built from this source reads.
const THIS_BUILD: &[u32] = coord_membership::SUPPORTED_PROTOCOL_VERSIONS;

/// The versions a build from before `features` reads.
const BEFORE_FEATURES: &[u32] = &[coord_membership::PROTOCOL_VERSION];

/// `manifest` signed as a signer that applies no version rule would:
/// the claims `sign_genesis` writes, without its `check_protocol`. What a
/// verifier makes of a manifest this build's signer refuses to issue.
fn sign_unchecked(manifest: &GenesisManifest, key: &EncodingKey) -> SignedGenesis {
    let mut header = jsonwebtoken::Header::new(Algorithm::ES256);
    header.typ = Some("genesis+jwt".into());
    let mut claims = serde_json::to_value(manifest).unwrap();
    if let serde_json::Value::Object(map) = &mut claims {
        map.insert("iss".into(), "tuplesky-genesis".into());
        map.insert("sub".into(), manifest.cluster.clone().into());
        map.insert("aud".into(), manifest.domain.clone().into());
        map.insert("exp".into(), (u64::MAX / 2).into());
    }
    SignedGenesis(jsonwebtoken::encode(&header, &claims, key).unwrap())
}

// ---- the WIF issuer that mints node certificates ---------------------------

struct Issuer {
    issuer: NodeIssuer,
    idp_key: KeyPair,
    idp_kid: String,
    ca_der: Vec<u8>,
}

fn build_issuer() -> Issuer {
    let idp = ecdsa();
    let point = idp.public_key_raw();
    let jwks = serde_json::to_vec(&serde_json::json!({"keys": [{
        "kty": "EC", "crv": "P-256", "kid": "kk", "alg": "ES256", "use": "sig",
        "x": coord_sts::keys::b64url(&point[1..33]), "y": coord_sts::keys::b64url(&point[33..65]),
    }]}))
    .unwrap();
    let config = coord_authn::IssuerConfig {
        name: "k8s".into(),
        issuer: K8S_ISS.into(),
        jwks_url: "https://k8s/keys".into(),
        algorithms: vec![Algorithm::ES256],
        audiences: vec![AUD.into()],
        max_age_secs: Some(3600),
        allow_insecure_loopback: false,
    };
    let mut registry =
        coord_authn::Registry::new(vec![config], coord_authn::JwksLimits::default()).unwrap();
    registry.install_keys("k8s", &jwks, NOW).unwrap();
    let mut kinds = BTreeMap::new();
    kinds.insert(
        "k8s".to_string(),
        coord_authn::WorkloadKind::Kubernetes(coord_authn::KubernetesMode::Offline),
    );
    let verifier = coord_authn::WifVerifier::new(registry, kinds);
    // CA.
    let ca_key = ecdsa();
    let mut ca_params = CertificateParams::default();
    ca_params
        .distinguished_name
        .push(DnType::CommonName, "node CA");
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
    ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    ca_params.not_before = OffsetDateTime::from_unix_timestamp(NOW as i64 - 10).unwrap();
    ca_params.not_after = OffsetDateTime::from_unix_timestamp(NOW as i64 + 86_400).unwrap();
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let ca_der = ca_cert.der().to_vec();
    let ca = Ca::load(&ca_der, &ca_key.serialize_der(), NOW).unwrap();
    let policy_in = |domain: DomainId, node: u8, role: PeerRole, ns: &str, sa: &str| RolePolicy {
        issuer: "k8s".into(),
        required: [("namespace", ns), ("serviceaccount", sa)]
            .into_iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
        cluster: CLUSTER,
        domain,
        nodes: vec![ReplicaId([node; 16])],
        role,
        min_incarnation: 1,
        max_lifetime_secs: 3600,
        dns_names: vec![],
        ip_addresses: vec![],
    };
    let policy = |node, role, ns, sa| policy_in(DOMAIN, node, role, ns, sa);
    let mut rules = vec![
        policy(1, PeerRole::Voter, "voters", "voter-1"),
        policy(2, PeerRole::Voter, "voters", "voter-2"),
        policy(3, PeerRole::Voter, "voters", "voter-3"),
        policy(9, PeerRole::Observer, "observers", "observer-0"),
        policy(1, PeerRole::Observer, "impostors", "observer-1"),
        policy(2, PeerRole::Learner, "impostors", "learner-2"),
    ];
    for domain in [DOMAIN, SIBLING] {
        rules.push(policy_in(domain, 1, PeerRole::Voter, "any", "any"));
        for (node, role) in ANY_ROLE {
            rules.push(policy_in(domain, node, role, "any", "any"));
        }
    }
    Issuer {
        issuer: NodeIssuer::new(verifier, ca, rules),
        idp_key: idp,
        idp_kid: "kk".into(),
        ca_der,
    }
}

impl Issuer {
    fn assertion(&self, ns: &str, sa: &str) -> String {
        let mut h = jsonwebtoken::Header::new(Algorithm::ES256);
        h.kid = Some(self.idp_kid.clone());
        let claims = serde_json::json!({
            "iss": K8S_ISS, "sub": format!("system:serviceaccount:{ns}:{sa}"), "aud": AUD,
            "exp": NOW + 300, "iat": NOW,
            "kubernetes.io": {"namespace": ns, "serviceaccount": {"name": sa}},
        });
        jsonwebtoken::encode(
            &h,
            &claims,
            &jsonwebtoken::EncodingKey::from_ec_der(&self.idp_key.serialize_der()),
        )
        .unwrap()
    }

    /// Issue a certificate for a node; returns the leaf DER.
    fn issue(&mut self, node: u8, incarnation: u64, role: PeerRole, ns: &str, sa: &str) -> Vec<u8> {
        let _ = role;
        self.issue_as(&ecdsa(), node, incarnation, ns, sa, None)
    }

    /// Issue a certificate for a node under `key`, asking for `choice`'s
    /// role and domain among the workload's rules.
    fn issue_as(
        &mut self,
        key: &KeyPair,
        node: u8,
        incarnation: u64,
        ns: &str,
        sa: &str,
        choice: Option<(PeerRole, DomainId)>,
    ) -> Vec<u8> {
        let mut params = CertificateParams::default();
        params.distinguished_name.push(DnType::CommonName, "csr");
        params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        let csr = params.serialize_request(key).unwrap();
        let request = NodeRequest {
            assertion: self.assertion(ns, sa),
            csr_der: csr.der().to_vec(),
            node: [node; 16],
            incarnation,
            lifetime_secs: 300,
            role: choice.map(|(role, _)| role),
            domain: choice.map(|(_, domain)| domain.0),
        };
        self.issuer
            .enroll(&request, &ClockHealth::healthy(NOW, 5))
            .unwrap()
            .certificate
    }

    /// A certificate with no tuplesky node URI SAN (a stranger).
    fn stranger(&self) -> Vec<u8> {
        let key = ecdsa();
        let mut params = CertificateParams::new(vec!["stranger.example".to_string()]).unwrap();
        params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        let _ = SanType::DnsName(Ia5String::try_from("stranger.example").unwrap());
        params.self_signed(&key).unwrap().der().to_vec()
    }
}

/// The SubjectPublicKeyInfo a certificate carries, as genesis commits it.
fn spki(cert_der: &[u8]) -> String {
    let (_, x509) = x509_parser::parse_x509_certificate(cert_der).unwrap();
    b64url(x509.public_key().raw)
}

/// A manifest committing the three founding voters by key, together with
/// the certificates those keys belong to.
fn manifest_with_voters(issuer: &mut Issuer, admin: &AdminKey) -> (GenesisManifest, Vec<Vec<u8>>) {
    let (manifest, certs, _) = manifest_with_voter_keys(issuer, admin);
    (manifest, certs)
}

/// The same, with the voters' keys.
fn manifest_with_voter_keys(
    issuer: &mut Issuer,
    admin: &AdminKey,
) -> (GenesisManifest, Vec<Vec<u8>>, Vec<KeyPair>) {
    let _ = admin;
    let keys: Vec<KeyPair> = (1u8..=3).map(|_| ecdsa()).collect();
    let certs: Vec<Vec<u8>> = (1u8..=3)
        .map(|n| {
            let sa = format!("voter-{n}");
            issuer.issue_as(&keys[usize::from(n - 1)], n, 1, "voters", &sa, None)
        })
        .collect();
    let manifest = GenesisManifest {
        cluster: hex(&CLUSTER.0),
        domain: hex(&DOMAIN.0),
        epoch: 1,
        voters: (1u8..=3)
            .map(|n| VoterSeed {
                node: hex(&[n; 16]),
                incarnation: 1,
                public_key: spki(&certs[(n - 1) as usize]),
            })
            .collect(),
        issuer_roots: vec![b64url(&issuer.ca_der)],
        wif_rules: vec![serde_json::json!({
            "issuer": "k8s",
            "namespace": "voters",
            "serviceaccount": "voter-1",
            "scope_ceiling": 7,
        })],
        admin: hex(&PrincipalId([0xa; 16]).0),
        protocol_version: 1,
        features: Vec::new(),
        restores: None,
    };
    (manifest, certs, keys)
}

fn hello(role: PeerRole, incarnation: Option<u64>) -> HelloV1 {
    hello_in(DOMAIN, role, incarnation)
}

fn hello_in(domain: DomainId, role: PeerRole, incarnation: Option<u64>) -> HelloV1 {
    HelloV1 {
        role,
        cluster_id: CLUSTER,
        domain_id: domain,
        incarnation: incarnation.map(|i| ReplicaIncarnation::new(i).unwrap()),
        capabilities: BoundedVec::new(vec![1]).unwrap(),
    }
}

fn der(bytes: &[u8]) -> CertificateDer<'static> {
    CertificateDer::from(bytes.to_vec())
}

#[derive(Default)]
struct Store {
    pinned: Option<Digest32>,
    instance: Option<StoreInstanceId>,
    journal: bool,
    fail: bool,
}

impl GenesisStore for Store {
    fn pinned_digest(&self) -> Result<Option<Digest32>, StoreFailure> {
        if self.fail {
            return Err(StoreFailure);
        }
        Ok(self.pinned)
    }
    fn store_instance(&self) -> Result<Option<StoreInstanceId>, StoreFailure> {
        Ok(self.instance)
    }
    fn pin(&mut self, digest: Digest32, store: StoreInstanceId) -> Result<(), StoreFailure> {
        self.pinned = Some(digest);
        self.instance = Some(store);
        Ok(())
    }
    fn journal_intact(&self) -> Result<bool, StoreFailure> {
        Ok(self.journal)
    }
    fn establish_journal(&mut self) -> Result<(), StoreFailure> {
        self.journal = true;
        Ok(())
    }
}

#[test]
fn a_signed_genesis_initializes_pinned_membership() {
    let admin = admin_key();
    let mut issuer = build_issuer();
    let (manifest, voter_certs) = manifest_with_voters(&mut issuer, &admin);
    let signed = sign_genesis(&manifest, &admin.enc).unwrap();
    // Verified against the pinned key; a different key or a tampered
    // token is refused.
    let verified = verify_genesis(&signed, &pinned(&admin), THIS_BUILD).unwrap();
    assert_eq!(verified, manifest);
    let other = admin_key();
    assert_eq!(
        verify_genesis(&signed, &pinned(&other), THIS_BUILD),
        Err(GenesisError::Signature)
    );
    let mut tampered = signed.0.clone();
    tampered.pop();
    tampered.push(if signed.0.ends_with('a') { 'b' } else { 'a' });
    assert!(verify_genesis(&SignedGenesis(tampered), &pinned(&admin), THIS_BUILD).is_err());
    // An unsupported protocol version.
    assert!(matches!(
        verify_genesis(&signed, &pinned(&admin), &[2]),
        Err(GenesisError::UnsupportedProtocol { version: 1 })
    ));
    // First boot pins; a returning boot with the same manifest re-opens;
    // a different manifest is a digest mismatch (quarantine); a lost
    // journal quarantines.
    let mut store = Store::default();
    let init = initialize(&verified, &mut store, || Ok(StoreInstanceId([7; 16]))).unwrap();
    assert!(init.first_boot);
    assert_eq!(init.membership.epoch().get(), 1);
    assert_eq!(init.store_instance, StoreInstanceId([7; 16]));
    // A returning boot reads the pinned identity back, and draws none
    // (task-d121; from Astra's review of C1: a backup drew one).
    let again = initialize(&verified, &mut store, || {
        panic!("a pinned store draws no identity")
    })
    .unwrap();
    assert!(!again.first_boot);
    assert_eq!(again.store_instance, StoreInstanceId([7; 16]));
    // Five voters, not four: another manifest the design allows
    // (task-d31).
    let mut other_manifest = manifest.clone();
    for n in [4u8, 5] {
        other_manifest.voters.push(VoterSeed {
            node: hex(&[n; 16]),
            incarnation: 1,
            public_key: spki(&voter_certs[0]),
        });
    }
    let other_signed = sign_genesis(&other_manifest, &admin.enc).unwrap();
    let other_verified = verify_genesis(&other_signed, &pinned(&admin), THIS_BUILD).unwrap();
    assert!(matches!(
        initialize(&other_verified, &mut store, || Ok(StoreInstanceId([8; 16]))),
        Err(InitError::DigestMismatch { .. })
    ));
    // A pinned store without its identity is damaged, and is not given
    // a new one.
    store.instance = None;
    assert_eq!(
        initialize(&verified, &mut store, || Ok(StoreInstanceId([8; 16]))),
        Err(InitError::Store)
    );
    assert_eq!(store.instance, None);
    store.instance = Some(StoreInstanceId([7; 16]));
    store.journal = false;
    assert_eq!(
        initialize(&verified, &mut store, || Ok(StoreInstanceId([8; 16]))),
        Err(InitError::JournalLost)
    );
    let _ = &mut issuer;
}

#[test]
fn the_binder_admits_current_voters_and_refuses_everything_else() {
    let admin = admin_key();
    let mut issuer = build_issuer();
    let (manifest, voter_certs) = manifest_with_voters(&mut issuer, &admin);
    let membership = Membership::from_genesis(&manifest).unwrap();
    let binder = PeerBinder::new(membership);

    // A current voter binds: the committed node, generation and key.
    let voter1 = voter_certs[0].clone();
    let bound = binder
        .bind(&[der(&voter1)], &hello(PeerRole::Voter, Some(1)))
        .unwrap();
    assert_eq!(bound.role, PeerRole::Voter);
    assert_eq!(bound.replica, Some(ReplicaId([1; 16])));
    assert_eq!(bound.incarnation, Some(ReplicaIncarnation::new(1).unwrap()));

    // A freshly issued certificate for the same node and generation,
    // with a different key, is not this voter. Without the committed
    // key, an issuer that is compromised or merely tricked mints a peer
    // of an existing cluster.
    let reissued = issuer.issue(1, 1, PeerRole::Voter, "voters", "voter-1");
    assert_ne!(reissued, voter1);
    assert_eq!(
        binder.bind(&[der(&reissued)], &hello(PeerRole::Voter, Some(1))),
        Err(BindError::IncarnationMismatch),
        "the committed key decides, not merely the committed name"
    );

    // A stale generation (an old-disk clone returning) cannot vote.
    let stale = issuer.issue(1, 5, PeerRole::Voter, "voters", "voter-1");
    assert_eq!(
        binder.bind(&[der(&stale)], &hello(PeerRole::Voter, Some(5))),
        Err(BindError::IncarnationMismatch),
        "the committed generation is 1, not 5"
    );

    // The Hello incarnation must match the certificate's.
    assert_eq!(
        binder.bind(&[der(&voter1)], &hello(PeerRole::Voter, Some(2))),
        Err(BindError::IncarnationMismatch)
    );

    // A node that is not a committed voter (node 4 is not in genesis;
    // node 9 is an observer certificate) cannot bind as a voter.
    let observer = issuer.issue(9, 1, PeerRole::Observer, "observers", "observer-0");
    assert_eq!(
        binder.bind(&[der(&observer)], &hello(PeerRole::Voter, Some(1))),
        Err(BindError::RoleNotAuthorized),
        "an observer certificate declaring voter is refused by role"
    );
    // The observer binds as an observer (peer access, never a vote).
    let bound = binder
        .bind(&[der(&observer)], &hello(PeerRole::Observer, Some(1)))
        .unwrap();
    assert_eq!(bound.role, PeerRole::Observer);
    assert_eq!(bound.replica, Some(ReplicaId([9; 16])));

    // Wrong origin: another cluster or domain.
    let mut wrong_cluster = hello(PeerRole::Voter, Some(1));
    wrong_cluster.cluster_id = ClusterId([0xff; 16]);
    assert_eq!(
        binder.bind(&[der(&voter1)], &wrong_cluster),
        Err(BindError::ClusterMismatch)
    );
    let mut wrong_domain = hello(PeerRole::Voter, Some(1));
    wrong_domain.domain_id = DomainId([0xff; 16]);
    assert_eq!(
        binder.bind(&[der(&voter1)], &wrong_domain),
        Err(BindError::DomainMismatch)
    );

    // A stranger certificate with no node URI SAN.
    let stranger = issuer.stranger();
    assert_eq!(
        binder.bind(&[der(&stranger)], &hello(PeerRole::Voter, Some(1))),
        Err(BindError::UnknownCertificate)
    );
    assert_eq!(
        binder.bind(&[], &hello(PeerRole::Voter, Some(1))),
        Err(BindError::NoCertificate)
    );

    // A cloned identity: two connections presenting the same certificate
    // bind to the same exact (node, incarnation); consensus counts that
    // identity once. The binder never invents a second identity.
    let clone_a = binder
        .bind(&[der(&voter1)], &hello(PeerRole::Voter, Some(1)))
        .unwrap();
    let clone_b = binder
        .bind(&[der(&voter1)], &hello(PeerRole::Voter, Some(1)))
        .unwrap();
    assert_eq!(clone_a.replica, clone_b.replica);
    assert_eq!(clone_a.incarnation, clone_b.incarnation);

    // A committed handoff (task-54+) swaps membership: voter-2 rolls its
    // key to generation 2; the new certificate binds, the old does not.
    let voter2_g1 = voter_certs[1].clone();
    assert!(
        binder
            .bind(&[der(&voter2_g1)], &hello(PeerRole::Voter, Some(1)))
            .is_ok()
    );
    let voter2_g2 = issuer.issue(2, 2, PeerRole::Voter, "voters", "voter-2");
    let next = Membership::from_genesis(&GenesisManifest {
        voters: vec![
            VoterSeed {
                node: hex(&[1; 16]),
                incarnation: 1,
                public_key: spki(&voter_certs[0]),
            },
            VoterSeed {
                node: hex(&[2; 16]),
                incarnation: 2,
                public_key: spki(&voter2_g2),
            },
            VoterSeed {
                node: hex(&[3; 16]),
                incarnation: 1,
                public_key: spki(&voter_certs[2]),
            },
        ],
        ..manifest.clone()
    })
    .unwrap();
    assert!(binder.install(next), "same cluster and domain");
    assert_eq!(
        binder.bind(&[der(&voter2_g1)], &hello(PeerRole::Voter, Some(1))),
        Err(BindError::IncarnationMismatch)
    );
    assert!(
        binder
            .bind(&[der(&voter2_g2)], &hello(PeerRole::Voter, Some(2)))
            .is_ok()
    );
}

/// A non-voter peer never holds a committed voter's name (design Section
/// 10.1). The transport keys a voter's link by its replica, and the
/// provenance of every frame names the replica it came from; an observer
/// or learner certificate the issuer signed for a voter's node would be
/// that voter to both. It is refused at the committed generation and at
/// any other, while the same roles for nodes that aren't voters bind.
#[test]
fn an_observer_or_learner_certificate_naming_a_committed_voter_is_refused() {
    let admin = admin_key();
    let mut issuer = build_issuer();
    let (manifest, _) = manifest_with_voters(&mut issuer, &admin);
    let binder = PeerBinder::new(Membership::from_genesis(&manifest).unwrap());

    for incarnation in [1, 7] {
        let observer = issuer.issue(
            1,
            incarnation,
            PeerRole::Observer,
            "impostors",
            "observer-1",
        );
        assert_eq!(
            binder.bind(
                &[der(&observer)],
                &hello(PeerRole::Observer, Some(incarnation))
            ),
            Err(BindError::NonVoterNamesVoter),
            "an observer certificate for voter 1 at generation {incarnation}"
        );
        let learner = issuer.issue(2, incarnation, PeerRole::Learner, "impostors", "learner-2");
        assert_eq!(
            binder.bind(
                &[der(&learner)],
                &hello(PeerRole::Learner, Some(incarnation))
            ),
            Err(BindError::NonVoterNamesVoter),
            "a learner certificate for voter 2 at generation {incarnation}"
        );
    }

    // The control: the same roles for nodes no voter is known by bind,
    // with their own replica identity.
    let observer = issuer.issue(9, 1, PeerRole::Observer, "observers", "observer-0");
    let bound = binder
        .bind(&[der(&observer)], &hello(PeerRole::Observer, Some(1)))
        .unwrap();
    assert_eq!(
        (bound.role, bound.replica),
        (PeerRole::Observer, Some(ReplicaId([9; 16])))
    );
    let learner = issuer.issue_as(
        &ecdsa(),
        10,
        1,
        "any",
        "any",
        Some((PeerRole::Learner, DOMAIN)),
    );
    let bound = binder
        .bind(&[der(&learner)], &hello(PeerRole::Learner, Some(1)))
        .unwrap();
    assert_eq!(
        (bound.role, bound.replica),
        (PeerRole::Learner, Some(ReplicaId([10; 16])))
    );
}

/// A certificate reaches only the domain it names (design Section 11.1,
/// Codex's P1 on #267). Two domains of one cluster share its issuer, so a
/// certificate a sibling domain's rule issued is signed by the same CA
/// and names the same cluster. It used to bind here in any role whose
/// binding membership doesn't check -- a frontend's among them, which
/// submits and establishes sessions -- by naming this domain in its
/// `Hello`. Every role is refused here, and binds on its own domain.
#[test]
fn a_certificate_for_a_sibling_domain_is_refused_here_in_every_role() {
    let admin = admin_key();
    let mut issuer = build_issuer();
    let (manifest, voter_certs, voter_keys) = manifest_with_voter_keys(&mut issuer, &admin);
    let here = PeerBinder::new(Membership::from_genesis(&manifest).unwrap());
    // The sibling commits the same voters, so the voter's case turns on
    // the domain alone: the same node, generation and committed key.
    let mut sibling = manifest.clone();
    sibling.domain = hex(&SIBLING.0);
    let there = PeerBinder::new(Membership::from_genesis(&sibling).unwrap());

    let mut roles = vec![(1u8, PeerRole::Voter)];
    roles.extend(ANY_ROLE);
    for (node, role) in roles {
        let peer = coord_transport::identity::role_class(role) == coord_transport::Class::Peer;
        let incarnation = peer.then_some(1);
        let key = if role == PeerRole::Voter {
            &voter_keys[0]
        } else {
            &ecdsa()
        };
        let mine = issuer.issue_as(key, node, 1, "any", "any", Some((role, DOMAIN)));
        let theirs = issuer.issue_as(key, node, 1, "any", "any", Some((role, SIBLING)));

        // The same role, issued for this domain, binds here.
        let bound = here
            .bind(&[der(&mine)], &hello(role, incarnation))
            .unwrap_or_else(|e| panic!("{role:?} of this domain: {e:?}"));
        assert_eq!(bound.role, role);
        // The sibling's, naming this domain in its Hello, does not.
        assert_eq!(
            here.bind(&[der(&theirs)], &hello(role, incarnation)),
            Err(BindError::DomainMismatch),
            "{role:?} issued for the sibling domain"
        );
        // Nor does this domain's, naming the sibling, on the sibling's.
        assert_eq!(
            there.bind(&[der(&mine)], &hello_in(SIBLING, role, incarnation)),
            Err(BindError::DomainMismatch),
            "{role:?} issued for this domain, on the sibling"
        );
        // The sibling's binds where it was issued for.
        let bound = there
            .bind(&[der(&theirs)], &hello_in(SIBLING, role, incarnation))
            .unwrap_or_else(|e| panic!("{role:?} on its own domain: {e:?}"));
        assert_eq!(bound.role, role);
    }
    // The founding voter's own certificate is this domain's.
    assert!(
        here.bind(&[der(&voter_certs[0])], &hello(PeerRole::Voter, Some(1)))
            .is_ok()
    );
}

/// A collector's binding carries the node and incarnation its certificate
/// names (task-d172), apart from the replica a peer is linked by: a leader
/// reads a voter's progress report only from the collector beside that
/// voter. Every other role carries none.
#[test]
fn a_collectors_binding_names_the_node_it_serves_and_no_other_role_does() {
    let admin = admin_key();
    let mut issuer = build_issuer();
    let (manifest, _, voter_keys) = manifest_with_voter_keys(&mut issuer, &admin);
    let binder = PeerBinder::new(Membership::from_genesis(&manifest).unwrap());
    let mut roles = vec![(1u8, PeerRole::Voter)];
    roles.extend(ANY_ROLE);
    for (node, role) in roles {
        let peer = coord_transport::identity::role_class(role) == coord_transport::Class::Peer;
        let key = if role == PeerRole::Voter {
            &voter_keys[0]
        } else {
            &ecdsa()
        };
        let cert = issuer.issue_as(key, node, 1, "any", "any", Some((role, DOMAIN)));
        let bound = binder
            .bind(&[der(&cert)], &hello(role, peer.then_some(1)))
            .unwrap_or_else(|e| panic!("{role:?}: {e:?}"));
        let collector = matches!(role, PeerRole::Frontend | PeerRole::KineCollector);
        assert_eq!(
            bound.collector_of,
            collector.then_some((ReplicaId([node; 16]), ReplicaIncarnation::new(1).unwrap())),
            "{role:?}"
        );
        if collector {
            assert_eq!((bound.replica, bound.incarnation), (None, None), "{role:?}");
        }
    }
}

#[test]
fn first_boot_establishes_the_journal_before_pinning_the_manifest() {
    // Pinning first and crashing left a pinned digest with no journal,
    // and the returning-node path then read that as a lost journal:
    // a node that had never run was quarantined and could not start.
    #[derive(Default)]
    struct CrashOnPin {
        pinned: Option<Digest32>,
        journal: bool,
    }
    impl GenesisStore for CrashOnPin {
        fn pinned_digest(&self) -> Result<Option<Digest32>, StoreFailure> {
            Ok(self.pinned)
        }
        fn store_instance(&self) -> Result<Option<StoreInstanceId>, StoreFailure> {
            Ok(None)
        }
        fn pin(&mut self, _digest: Digest32, _store: StoreInstanceId) -> Result<(), StoreFailure> {
            // The power goes out exactly here.
            Err(StoreFailure)
        }
        fn journal_intact(&self) -> Result<bool, StoreFailure> {
            Ok(self.journal)
        }
        fn establish_journal(&mut self) -> Result<(), StoreFailure> {
            self.journal = true;
            Ok(())
        }
    }
    let admin = admin_key();
    let mut issuer = build_issuer();
    let (manifest, _certs) = manifest_with_voters(&mut issuer, &admin);
    let signed = sign_genesis(&manifest, &admin.enc).unwrap();
    let verified = verify_genesis(&signed, &pinned(&admin), THIS_BUILD).unwrap();

    let mut store = CrashOnPin::default();
    assert_eq!(
        initialize(&verified, &mut store, || Ok(StoreInstanceId([7; 16]))),
        Err(InitError::Store)
    );
    // Nothing was pinned, and the journal is there: the retry is an
    // ordinary first boot, not a quarantine.
    assert_eq!(store.pinned, None);
    assert!(store.journal);

    let mut retry = Store {
        journal: store.journal,
        ..Store::default()
    };
    let init = initialize(&verified, &mut retry, || Ok(StoreInstanceId([7; 16]))).unwrap();
    assert!(init.first_boot);
}

#[test]
fn a_binder_takes_its_origin_from_the_membership_it_holds() {
    // Cluster and domain used to be passed alongside the membership, so
    // the binder could enforce an origin the committed membership did
    // not agree with, and a handoff to another cluster's membership kept
    // the old pair rather than being refused.
    let admin = admin_key();
    let mut issuer = build_issuer();
    let (manifest, voter_certs) = manifest_with_voters(&mut issuer, &admin);
    let membership = Membership::from_genesis(&manifest).unwrap();
    let binder = PeerBinder::new(membership);
    assert!(
        binder
            .bind(&[der(&voter_certs[0])], &hello(PeerRole::Voter, Some(1)))
            .is_ok()
    );
    // A membership of another cluster is not a handoff of this one.
    let foreign = Membership::from_genesis(&GenesisManifest {
        cluster: hex(&[0xfe; 16]),
        ..manifest.clone()
    })
    .unwrap();
    assert!(!binder.install(foreign), "another cluster is refused");
    // The binder still holds the membership it started from.
    assert!(
        binder
            .bind(&[der(&voter_certs[0])], &hello(PeerRole::Voter, Some(1)))
            .is_ok()
    );
}

// ---------------------------------------------------------------------
// task-58: the credential lifecycle. What a renewal is, what it is not,
// and what a node that has one of the other things is told.
// ---------------------------------------------------------------------

/// A renewal is the committed generation presenting the committed key,
/// and it changes nothing about membership.
///
/// Everything else -- a new key at the same generation, a later
/// generation, an earlier one -- is a named refusal rather than a bool,
/// because the interesting cases *are* the refusals and an operator who
/// cannot tell a stale clone from an early replacement cannot act on
/// either.
#[test]
fn a_renewal_keeps_the_committed_key_and_everything_else_is_named() {
    use coord_membership::CredentialChange;

    let admin = admin_key();
    let mut issuer = build_issuer();
    let (manifest, certs) = manifest_with_voters(&mut issuer, &admin);
    let membership = Membership::from_genesis(&manifest).unwrap();
    let node = ReplicaId([1; 16]);
    let one = ReplicaIncarnation::new(1).unwrap();
    let two = ReplicaIncarnation::new(2).unwrap();
    let committed_key = {
        let (_, x509) = x509_parser::parse_x509_certificate(&certs[0]).unwrap();
        x509.public_key().raw.to_vec()
    };

    // The committed generation with the committed key.
    assert_eq!(
        membership.classify_credential(&node, one, &committed_key),
        CredentialChange::Renewal
    );

    // A fresh leaf at the same generation carries a fresh key, because
    // the CSR does. That is not a renewal: a key change is a generation
    // change, and a generation change is committed. Without this an
    // issuer that was compromised or merely tricked mints a second key
    // for an existing voter's current generation.
    let refreshed = issuer.issue(1, 1, PeerRole::Voter, "voters", "voter-1");
    let (_, x509) = x509_parser::parse_x509_certificate(&refreshed).unwrap();
    let other_key = x509.public_key().raw.to_vec();
    assert_ne!(other_key, committed_key);
    assert_eq!(
        membership.classify_credential(&node, one, &other_key),
        CredentialChange::UncommittedKey
    );

    // A later generation: a replacement in progress. The certificate
    // may be perfectly valid; what is missing is the committed
    // configuration that makes this generation the voter.
    assert_eq!(
        membership.classify_credential(&node, two, &other_key),
        CredentialChange::RequiresCommit {
            committed: one,
            presented: two,
        }
    );

    // An earlier one: a credential from before a replacement, or a disk
    // cloned from before one.
    let later = {
        let mut manifest = manifest.clone();
        manifest.voters[0].incarnation = 2;
        manifest.voters[0].public_key = spki(&refreshed);
        Membership::from_genesis(&manifest).unwrap()
    };
    assert_eq!(
        later.classify_credential(&node, one, &committed_key),
        CredentialChange::Stale {
            committed: two,
            presented: one,
        }
    );
    // And once the replacement is committed, the same credential that
    // required a commit is an ordinary renewal.
    assert_eq!(
        later.classify_credential(&node, two, &other_key),
        CredentialChange::Renewal
    );

    // A node that is not a voter of this epoch at all.
    assert_eq!(
        membership.classify_credential(&ReplicaId([9; 16]), one, &committed_key),
        CredentialChange::NotAVoter
    );
}

/// The binder binds a renewal and refuses every other credential state,
/// telling the peer only that it was refused.
#[test]
fn the_binder_binds_a_renewal_and_tells_a_refused_peer_nothing_else() {
    let admin = admin_key();
    let mut issuer = build_issuer();
    let (manifest, certs) = manifest_with_voters(&mut issuer, &admin);
    let membership = Membership::from_genesis(&manifest).unwrap();
    let binder = PeerBinder::new(membership);

    // The committed key binds.
    let bound = binder
        .bind(&[der(&certs[0])], &hello(PeerRole::Voter, Some(1)))
        .expect("the committed voter binds");
    assert_eq!(bound.replica, Some(ReplicaId([1; 16])));

    // A fresh leaf at the same generation does not, and neither does a
    // later generation, and neither does an earlier one. All three are
    // the same answer on the wire: which distinction it was is the node
    // operator's business, not the caller's.
    for (what, cert, incarnation) in [
        (
            "a new key at the committed generation",
            issuer.issue(1, 1, PeerRole::Voter, "voters", "voter-1"),
            1u64,
        ),
        (
            "a generation nothing committed",
            issuer.issue(1, 2, PeerRole::Voter, "voters", "voter-1"),
            2,
        ),
    ] {
        assert_eq!(
            binder.bind(&[der(&cert)], &hello(PeerRole::Voter, Some(incarnation))),
            Err(BindError::IncarnationMismatch),
            "{what} bound as the voter"
        );
    }

    // A non-voter role never binds as a voter, however current its
    // credential: an observer or a collector holds catch-up state and
    // submissions, not voting entitlement.
    for role in [PeerRole::Observer, PeerRole::Frontend, PeerRole::Learner] {
        let cert = issuer.issue(1, 1, PeerRole::Voter, "voters", "voter-1");
        assert_eq!(
            binder.bind(&[der(&cert)], &hello(role, Some(1))),
            Err(BindError::RoleNotAuthorized),
            "{role:?} bound against a voter certificate"
        );
    }
}

/// The binder says when the credential it admitted stops being valid, so
/// the transport can end the connection with it (task-58).
///
/// Certificate validation happens once, at the handshake. Without an
/// answer here a connection would outlive the credential that made it,
/// and renewal, rotation and revocation would all stop reaching the peer
/// that already got in.
#[test]
fn the_binder_reports_when_the_credential_it_admitted_ends() {
    let admin = admin_key();
    let mut issuer = build_issuer();
    let (manifest, certs) = manifest_with_voters(&mut issuer, &admin);
    let binder = PeerBinder::new(Membership::from_genesis(&manifest).unwrap());

    let chain = [der(&certs[0])];
    let expires_at = binder
        .expires_at(&chain)
        .expect("the binder knows when this leaf ends");
    use x509_parser::prelude::FromDer as _;
    let (_, leaf) = x509_parser::certificate::X509Certificate::from_der(chain[0].as_ref()).unwrap();
    assert_eq!(
        expires_at,
        u64::try_from(leaf.validity().not_after.timestamp()).unwrap(),
        "the reported deadline is not the leaf's own"
    );
    assert!(
        expires_at > NOW,
        "a certificate this fixture just issued reports an expiry in the past"
    );

    // Nothing to report about nothing: an anonymous client presents no
    // chain, and the connection is then bounded by the age cap alone.
    assert_eq!(binder.expires_at(&[]), None);
}

/// PEM-encoded admin keys, as provisioning tools and `coordd` hold them:
/// a manifest signed from the private key verifies against the public
/// one, and against no other; a key that is not P-256 is refused as a
/// key, not accepted and then failing every signature.
#[test]
fn a_manifest_signed_from_a_pem_key_verifies_against_its_public_pem() {
    use rcgen::PublicKeyData;
    fn pem(label: &str, der: &[u8]) -> String {
        const A: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut body = String::new();
        for chunk in der.chunks(3) {
            let b = [
                chunk[0],
                *chunk.get(1).unwrap_or(&0),
                *chunk.get(2).unwrap_or(&0),
            ];
            let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
            for i in 0..4 {
                if i <= chunk.len() {
                    body.push(A[((n >> (18 - 6 * i)) & 0x3f) as usize] as char);
                } else {
                    body.push('=');
                }
            }
        }
        let mut out = format!("-----BEGIN {label}-----\n");
        for line in body.as_bytes().chunks(64) {
            out.push_str(std::str::from_utf8(line).unwrap());
            out.push('\n');
        }
        out.push_str(&format!("-----END {label}-----\n"));
        out
    }
    let admin = admin_key();
    let mut issuer = build_issuer();
    let (manifest, _) = manifest_with_voters(&mut issuer, &admin);

    let key = ecdsa();
    let private = pem("PRIVATE KEY", &key.serialize_der());
    let public = pem("PUBLIC KEY", &key.subject_public_key_info());
    let signed = coord_membership::sign_genesis_pem(&manifest, private.as_bytes()).unwrap();
    let verifying = coord_membership::admin_key_from_pem(public.as_bytes()).unwrap();
    assert_eq!(
        verify_genesis(&signed, &verifying, THIS_BUILD).unwrap(),
        manifest
    );

    let other = ecdsa();
    let other_public = pem("PUBLIC KEY", &other.subject_public_key_info());
    assert_eq!(
        verify_genesis(
            &signed,
            &coord_membership::admin_key_from_pem(other_public.as_bytes()).unwrap(),
            THIS_BUILD
        ),
        Err(GenesisError::Signature)
    );

    let ed25519 = KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
    let wrong_curve = pem("PUBLIC KEY", &ed25519.subject_public_key_info());
    assert!(matches!(
        coord_membership::admin_key_from_pem(wrong_curve.as_bytes()),
        Err(GenesisError::AdminKey)
    ));
    assert!(matches!(
        coord_membership::admin_key_from_pem(b"not a key"),
        Err(GenesisError::AdminKey)
    ));
    assert!(matches!(
        coord_membership::sign_genesis_pem(&manifest, public.as_bytes()),
        Err(GenesisError::AdminKey)
    ));

    // Other keys ES256 does not verify with: RSA, and EC on P-384.
    const RSA: &str = "-----BEGIN PUBLIC KEY-----\nMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAjR5/SjSl4f7dyRVwk9e+\n4hyTYckxcibzZxyejYXxfuUtppi2+DCoA0KjipiEZ1JUIOFSaiNQ+ePG+447BVAX\ncziUz5WBPdVEcf+C9VJ5ISIhC19LvgcswL0JcuOlIVU7fbTq/5qDGmbyaSj7s7BZ\nJOWJ9fVUoA8spaGAPFAoShrqssuwoMp2ljrG8WIqJkE/ZF9ja91f+6ZIMTY76n1s\n0rLAT++rTTa4+eN/sy4cOmXUyn02y/ts7qbXEAPrKE9wwdmDF2EcvEveq0ePmefn\nqHzRyB8ldGYQ6aF0wZS5G3yVSMnqdsagQXaxp/Qo0Zqh/TWniG2fLeWROg/X3Egk\nhQIDAQAB\n-----END PUBLIC KEY-----\n";
    const P384: &str = "-----BEGIN PUBLIC KEY-----\nMHYwEAYHKoZIzj0CAQYFK4EEACIDYgAEsVFwR2nFr4OPbU58s5uzVMXpC3T6TI8L\n90kxo1BFFkxMVoM2VQtjm9PV0uhuO6zIb65YZaaZVmdd+Hdr8iSu763p9/6dsvmx\n71WrEybFIE+O4zQZqbtGLC7gAsbzZfnm\n-----END PUBLIC KEY-----\n";
    for (what, key) in [("RSA", RSA), ("P-384", P384)] {
        assert!(
            matches!(
                coord_membership::admin_key_from_pem(key.as_bytes()),
                Err(GenesisError::AdminKey)
            ),
            "{what} was accepted"
        );
    }
    // One section, and nothing else: not two keys, and not the private
    // key beside the public one, whichever comes first.
    for (what, file) in [
        ("two keys", format!("{public}{other_public}")),
        ("a private key after", format!("{public}{private}")),
        ("a private key before", format!("{private}{public}")),
    ] {
        assert!(
            matches!(
                coord_membership::admin_key_from_pem(file.as_bytes()),
                Err(GenesisError::AdminKey)
            ),
            "{what} was accepted"
        );
    }
    // Bytes after the key's own encoding.
    let mut padded = key.subject_public_key_info();
    padded.extend_from_slice(&[0, 0]);
    assert!(matches!(
        coord_membership::admin_key_from_pem(pem("PUBLIC KEY", &padded).as_bytes()),
        Err(GenesisError::AdminKey)
    ));
}

/// A token that names no algorithm, or tells the verifier where to find
/// a key, is refused before any key is tried -- the pinned admin key is
/// the only key a manifest is ever verified with.
#[test]
fn a_manifest_that_picks_its_own_algorithm_or_key_is_refused() {
    let admin = admin_key();
    let mut issuer = build_issuer();
    let (manifest, _) = manifest_with_voters(&mut issuer, &admin);
    let claims = b64url(&serde_json::to_vec(&manifest).unwrap());

    let none = coord_membership::SignedGenesis(format!(
        "{}.{claims}.",
        b64url(br#"{"alg":"none","typ":"JWT"}"#)
    ));
    assert!(matches!(
        verify_genesis(&none, &pinned(&admin), THIS_BUILD),
        Err(GenesisError::Algorithm | GenesisError::Malformed)
    ));

    let mut header = jsonwebtoken::Header::new(Algorithm::ES256);
    header.jku = Some("https://keys.example/jwks".into());
    let pointed = coord_membership::SignedGenesis(
        jsonwebtoken::encode(&header, &manifest, &admin.enc).unwrap(),
    );
    assert_eq!(
        verify_genesis(&pointed, &pinned(&admin), THIS_BUILD),
        Err(GenesisError::Algorithm)
    );
}

/// A manifest naming no features serializes as it did before the field
/// existed, so its pinned digest is unchanged; one naming them is another
/// manifest (task-d121), at a protocol version a build without features
/// refuses (#329 review).
#[test]
fn a_manifest_naming_no_features_keeps_its_digest() {
    let admin = admin_key();
    let mut issuer = build_issuer();
    let (manifest, _) = manifest_with_voters(&mut issuer, &admin);
    assert!(manifest.features.is_empty());
    let value = serde_json::to_value(&manifest).unwrap();
    assert!(
        value.get("features").is_none(),
        "an empty list is serialized, and every pinned digest moves"
    );
    // As a manifest from before the field reads: no key at all.
    let read: GenesisManifest = serde_json::from_value(value).unwrap();
    assert_eq!(read, manifest);
    assert_eq!(read.digest(), manifest.digest());

    assert_eq!(
        manifest.protocol_version,
        coord_membership::PROTOCOL_VERSION
    );
    let mut named = manifest.clone();
    named.features = vec!["release-at-execution".into(), "decided-nothing".into()];
    named.protocol_version = coord_membership::FEATURES_PROTOCOL_VERSION;
    assert_ne!(named.digest(), manifest.digest());
    let signed = sign_genesis(&named, &admin.enc).unwrap();
    let verified = verify_genesis(&signed, &pinned(&admin), THIS_BUILD).unwrap();
    assert_eq!(verified, named);
    assert_eq!(
        verified.genesis_features().unwrap(),
        [
            coord_types::formats::Feature::ReleaseAtExecution,
            coord_types::formats::Feature::DecidedNothing,
        ]
        .into_iter()
        .collect()
    );
}

/// A feature that can't be active from genesis is refused when the
/// manifest is verified, so `init` and every start refuse it too.
#[test]
fn a_feature_that_cannot_be_active_from_genesis_is_refused() {
    let admin = admin_key();
    let mut issuer = build_issuer();
    let (manifest, _) = manifest_with_voters(&mut issuer, &admin);
    let refused = |names: &[&str]| {
        let mut named = manifest.clone();
        named.features = names.iter().map(|n| (*n).to_owned()).collect();
        named.protocol_version = coord_membership::FEATURES_PROTOCOL_VERSION;
        let signed = sign_genesis(&named, &admin.enc).unwrap();
        match verify_genesis(&signed, &pinned(&admin), THIS_BUILD) {
            Err(GenesisError::Feature { name, reason }) => (name, reason),
            other => panic!("{names:?} was not refused: {other:?}"),
        }
    };
    assert_eq!(refused(&["no-such-feature"]).0, "no-such-feature");
    assert!(refused(&["decided-nothing-prepared"]).1.contains("marker"));
    assert!(
        refused(&["checkpoint-floor"])
            .1
            .contains("no prepare marker")
    );
    assert!(
        refused(&["release-at-execution", "release-at-execution"])
            .1
            .contains("twice")
    );
    let (name, reason) = refused(&["decided-nothing"]);
    assert_eq!(name, "decided-nothing");
    assert!(reason.contains("release-at-execution"), "{reason}");
    // The relay rests on answer-on-release, as its live activation does:
    // one table for both (#329 review).
    let (name, reason) = refused(&["batched-round"]);
    assert_eq!(name, "batched-round");
    assert!(reason.contains("answer-on-release"), "{reason}");
    // Its prerequisite alone is a manifest the design allows.
    let mut alone = manifest.clone();
    alone.features = vec!["release-at-execution".into()];
    alone.protocol_version = coord_membership::FEATURES_PROTOCOL_VERSION;
    let signed = sign_genesis(&alone, &admin.enc).unwrap();
    assert!(verify_genesis(&signed, &pinned(&admin), THIS_BUILD).is_ok());
    // Features at the version a build without them accepts: the signer
    // won't issue it, and a verifier refuses one signed elsewhere, so no
    // build reads them as a featureless manifest (#329 review).
    let mut old_version = alone.clone();
    old_version.protocol_version = coord_membership::PROTOCOL_VERSION;
    let at_one = |e: Result<_, GenesisError>| match e {
        Err(GenesisError::Feature { name, reason }) => {
            assert_eq!(name, "release-at-execution");
            assert!(reason.contains("protocol version 2"), "{reason}");
        }
        other => panic!("features at version 1 were not refused: {other:?}"),
    };
    at_one(sign_genesis(&old_version, &admin.enc).map(|_| ()));
    let signed = sign_unchecked(&old_version, &admin.enc);
    at_one(verify_genesis(&signed, &pinned(&admin), THIS_BUILD).map(|_| ()));
    // The features' version with none named: each version has one
    // meaning, so the signer and the verifier both refuse it (#329
    // review, 61bf620c).
    let mut bare = manifest.clone();
    bare.protocol_version = coord_membership::FEATURES_PROTOCOL_VERSION;
    let without = GenesisError::VersionWithoutFeatures {
        version: coord_membership::FEATURES_PROTOCOL_VERSION,
    };
    assert_eq!(sign_genesis(&bare, &admin.enc), Err(without.clone()));
    let signed = sign_unchecked(&bare, &admin.enc);
    assert_eq!(
        verify_genesis(&signed, &pinned(&admin), THIS_BUILD),
        Err(without)
    );
    // A build from before the field reads version 2 as no version it has.
    // That is also what it reads in a manifest naming features: it drops
    // the unknown key, and the version left is one it refuses, so it pins
    // nothing (#329 review).
    let unsupported = Err(GenesisError::UnsupportedProtocol {
        version: coord_membership::FEATURES_PROTOCOL_VERSION,
    });
    assert_eq!(
        verify_genesis(&signed, &pinned(&admin), BEFORE_FEATURES),
        unsupported
    );
    let signed = sign_genesis(&alone, &admin.enc).unwrap();
    assert_eq!(
        verify_genesis(&signed, &pinned(&admin), BEFORE_FEATURES),
        unsupported
    );
    // The caller's versions are read on every branch: a feature-bearing
    // manifest is refused by a caller that doesn't read its version.
    assert_eq!(verify_genesis(&signed, &pinned(&admin), &[99]), unsupported);
}

/// The builds from before a successor's genesis could name its backup.
const BEFORE_RESTORE_MARKER: &[u32] = &[
    coord_membership::PROTOCOL_VERSION,
    coord_membership::FEATURES_PROTOCOL_VERSION,
];

/// A restored successor's genesis names the backup it restores, at a
/// version of its own that a build from before the marker refuses, so
/// no build drops the marker and `init`s an empty voter beside restored
/// ones (#390). A manifest that names none keeps its digest.
#[test]
fn a_successors_genesis_names_its_backup_at_a_version_of_its_own() {
    let admin = admin_key();
    let mut issuer = build_issuer();
    let (manifest, _) = manifest_with_voters(&mut issuer, &admin);
    let value = serde_json::to_value(&manifest).unwrap();
    assert!(
        value.get("restores").is_none(),
        "an absent marker is serialized, and every pinned digest moves"
    );
    let read: GenesisManifest = serde_json::from_value(value).unwrap();
    assert_eq!(read.digest(), manifest.digest());

    let abandoned = ClusterId([0x0b; 16]);
    let root = Digest32([0x5a; 32]);
    let marker = coord_membership::RestoreMarker::new(abandoned, &root);
    assert_eq!(marker.abandoned_id(), Some(abandoned));
    assert_eq!(marker.backup_root(), Some(root));
    let mut successor = manifest.clone();
    successor.restores = Some(marker.clone());
    successor.protocol_version = coord_membership::RESTORE_PROTOCOL_VERSION;
    assert_ne!(successor.digest(), manifest.digest());
    let signed = sign_genesis(&successor, &admin.enc).unwrap();
    let verified = verify_genesis(&signed, &pinned(&admin), THIS_BUILD).unwrap();
    assert_eq!(verified.restores, Some(marker.clone()));

    // With features too: the marker's version carries them as well.
    let mut both = successor.clone();
    both.features = vec!["release-at-execution".into()];
    let signed = sign_genesis(&both, &admin.enc).unwrap();
    assert_eq!(
        verify_genesis(&signed, &pinned(&admin), THIS_BUILD).unwrap(),
        both
    );

    // A build from before the marker drops the unknown key and is left
    // with a version it doesn't read, so it pins nothing.
    let signed = sign_genesis(&successor, &admin.enc).unwrap();
    assert_eq!(
        verify_genesis(&signed, &pinned(&admin), BEFORE_RESTORE_MARKER),
        Err(GenesisError::UnsupportedProtocol {
            version: coord_membership::RESTORE_PROTOCOL_VERSION,
        })
    );

    // Each version has one meaning: the marker at another version, and
    // the marker's version without it, are neither signed nor verified.
    let mut low = successor.clone();
    for version in [
        coord_membership::PROTOCOL_VERSION,
        coord_membership::FEATURES_PROTOCOL_VERSION,
    ] {
        low.protocol_version = version;
        let refused = Err(GenesisError::RestoreVersion {
            version,
            names_backup: true,
        });
        assert_eq!(sign_genesis(&low, &admin.enc).map(|_| ()), refused);
        let signed = sign_unchecked(&low, &admin.enc);
        assert_eq!(
            verify_genesis(&signed, &pinned(&admin), THIS_BUILD).map(|_| ()),
            refused
        );
    }
    let mut bare = manifest.clone();
    bare.protocol_version = coord_membership::RESTORE_PROTOCOL_VERSION;
    let refused = Err(GenesisError::RestoreVersion {
        version: coord_membership::RESTORE_PROTOCOL_VERSION,
        names_backup: false,
    });
    assert_eq!(sign_genesis(&bare, &admin.enc).map(|_| ()), refused);
    let signed = sign_unchecked(&bare, &admin.enc);
    assert_eq!(
        verify_genesis(&signed, &pinned(&admin), THIS_BUILD).map(|_| ()),
        refused
    );

    // A marker that doesn't parse, or that names the successor itself as
    // abandoned, is no marker.
    for broken in [
        coord_membership::RestoreMarker {
            abandoned: "0b".into(),
            backup: marker.backup.clone(),
        },
        coord_membership::RestoreMarker {
            abandoned: marker.abandoned.clone(),
            backup: "5a5a".into(),
        },
        coord_membership::RestoreMarker::new(successor.cluster_id().unwrap(), &root),
        // The same bytes in uppercase: `restore` compares the marker as
        // written, so only its lowercase spelling is a marker (#399
        // review).
        coord_membership::RestoreMarker {
            abandoned: marker.abandoned.to_uppercase(),
            backup: marker.backup.clone(),
        },
        coord_membership::RestoreMarker {
            abandoned: marker.abandoned.clone(),
            backup: marker.backup.to_uppercase(),
        },
    ] {
        let mut named = successor.clone();
        named.restores = Some(broken);
        let signed = sign_genesis(&named, &admin.enc).unwrap();
        assert_eq!(
            verify_genesis(&signed, &pinned(&admin), THIS_BUILD),
            Err(GenesisError::Invalid)
        );
    }
}
