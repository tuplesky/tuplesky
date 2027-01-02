//! Acceptance for the daemon's own command surface (task-43).
//!
//! These drive the built binary, because what they hold is true of the
//! process and not of a function: which command creates a store, which
//! refuses to, and what a process does before it accepts a connection.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

fn binary() -> PathBuf {
    // The integration test's own executable sits beside the binary under
    // test, whichever profile built it.
    let mut path = std::env::current_exe().expect("test binary");
    path.pop();
    if path.ends_with("deps") {
        path.pop();
    }
    path.join("coordd")
}

fn workspace(name: &str) -> PathBuf {
    let mut path = std::env::temp_dir();
    path.push(format!("coordd-cli-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&path);
    std::fs::create_dir_all(&path).expect("workspace");
    path
}

const CLUSTER: [u8; 16] = [0x11; 16];
const DOMAIN: [u8; 16] = [0x22; 16];

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn b64url(bytes: &[u8]) -> String {
    const A: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
        for i in 0..4 {
            if i <= chunk.len() {
                out.push(A[((n >> (18 - 6 * i)) & 0x3f) as usize] as char);
            }
        }
    }
    out
}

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
        out.push_str(std::str::from_utf8(line).expect("base64 is ascii"));
        out.push('\n');
    }
    out.push_str(&format!("-----END {label}-----\n"));
    out
}

/// The genesis manifest this domain agrees on: three voters, of which
/// the first is the node under test.
///
/// `voter_one_key` is that node's actual public key, because genesis
/// commits to the key and not merely to the name. Without it the node
/// starts -- nothing it does alone checks the key -- and then no peer
/// will accept it, which is the failure the committed configuration
/// exists to cause.
fn genesis(dir: &Path, voter_one_key: Option<&[u8]>) {
    genesis_of(dir, 3, voter_one_key);
}

/// This directory's genesis admin: its private key, created on first use
/// and kept beside the manifest so a test can sign again with it, and its
/// public key where the configuration names it.
fn admin_key(dir: &Path) -> Vec<u8> {
    let private = dir.join("genesis-admin.key");
    if let Ok(held) = std::fs::read(&private) {
        return held;
    }
    use rcgen::PublicKeyData;
    let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).expect("admin key");
    let secret = pem("PRIVATE KEY", &key.serialize_der());
    std::fs::write(&private, &secret).expect("admin private key");
    std::fs::write(
        dir.join("genesis-admin.pem"),
        pem("PUBLIC KEY", &key.subject_public_key_info()),
    )
    .expect("admin key");
    secret.into_bytes()
}

/// Write `manifest` as the admin signed it, which is the only form a
/// node reads.
fn write_genesis(dir: &Path, manifest: &serde_json::Value) {
    let manifest: coord_membership::GenesisManifest =
        serde_json::from_value(manifest.clone()).expect("a manifest");
    let signed = coord_membership::sign_genesis_pem(&manifest, &admin_key(dir)).expect("signed");
    std::fs::write(dir.join("genesis.json"), signed.0).expect("write manifest");
}

/// This directory's manifest, read the way a node reads it: through the
/// admin's signature.
fn read_genesis(dir: &Path) -> coord_membership::GenesisManifest {
    let admin = coord_membership::admin_key_from_pem(
        &std::fs::read(dir.join("genesis-admin.pem")).expect("admin key"),
    )
    .expect("key");
    coord_membership::verify_genesis(
        &coord_membership::SignedGenesis(
            std::fs::read_to_string(dir.join("genesis.json")).expect("read"),
        ),
        &admin,
        coord_membership::SUPPORTED_PROTOCOL_VERSIONS,
    )
    .expect("the fixture is signed")
}

/// Re-sign this directory's manifest after `edit`: the same admin, a
/// different manifest.
fn resign(dir: &Path, edit: impl FnOnce(&mut serde_json::Value)) {
    let signed = std::fs::read_to_string(dir.join("genesis.json")).expect("read");
    let admin = coord_membership::admin_key_from_pem(
        &std::fs::read(dir.join("genesis-admin.pem")).expect("admin key"),
    )
    .expect("key");
    let manifest = coord_membership::verify_genesis(
        &coord_membership::SignedGenesis(signed),
        &admin,
        coord_membership::SUPPORTED_PROTOCOL_VERSIONS,
    )
    .expect("the fixture is signed");
    let mut value = serde_json::to_value(&manifest).expect("json");
    edit(&mut value);
    write_genesis(dir, &value);
}

/// Re-sign this directory's manifest after `edit` as a signer that
/// applies no version rule would: the claims `sign_genesis` writes, with
/// no `check_protocol` (#329 review). What `init` makes of a manifest
/// this build's signer refuses to issue.
fn resign_unchecked(dir: &Path, edit: impl FnOnce(&mut serde_json::Value)) {
    let mut value = serde_json::to_value(read_genesis(dir)).expect("json");
    edit(&mut value);
    let cluster = value["cluster"].clone();
    let domain = value["domain"].clone();
    if let serde_json::Value::Object(map) = &mut value {
        map.insert("iss".into(), "tuplesky-genesis".into());
        map.insert("sub".into(), cluster);
        map.insert("aud".into(), domain);
        map.insert("exp".into(), (u64::MAX / 2).into());
    }
    let mut header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::ES256);
    header.typ = Some("genesis+jwt".into());
    let der = <rustls_pki_types::PrivatePkcs8KeyDer<'_> as rustls_pki_types::pem::PemObject>::from_pem_slice(
        &admin_key(dir),
    )
    .expect("admin key");
    let key = jsonwebtoken::EncodingKey::from_ec_der(der.secret_pkcs8_der());
    let token = jsonwebtoken::encode(&header, &value, &key).expect("signed");
    std::fs::write(dir.join("genesis.json"), token).expect("write manifest");
}

/// The same manifest with `count` committed voters.
///
/// One voter is a real configuration, not a shortcut: its quorum is
/// itself, so a single process can carry a request all the way through
/// consensus and back. Three is what says that one running voter is not
/// a quorum -- the same code, a different agreement.
fn genesis_of(dir: &Path, count: u8, voter_one_key: Option<&[u8]>) {
    let voters: Vec<serde_json::Value> = (1u8..=count)
        .map(|n| {
            let key = match (n, voter_one_key) {
                (1, Some(spki)) => b64url(spki),
                _ => b64url(&[n; 32]),
            };
            serde_json::json!({
                "node": hex(&[n; 16]),
                "incarnation": 1,
                "public_key": key,
            })
        })
        .collect();
    let manifest = serde_json::json!({
        "cluster": hex(&CLUSTER),
        "domain": hex(&DOMAIN),
        "epoch": 1,
        "voters": voters,
        "issuer_roots": [b64url(&[0xca; 8])],
        "wif_rules": [{ "issuer": "test" }],
        "admin": hex(&[0xa; 16]),
        "protocol_version": 1,
    });
    write_genesis(dir, &manifest);
}

/// The domain's certificate authority: one root, everything else issued
/// under it, as a real deployment has it.
///
/// A self-signed leaf would do for the node's own startup checks and for
/// nothing else: a caller cannot be issued a certificate the node
/// trusts, so nothing could ever connect to it. A test that only ever
/// started the daemon would not have noticed.
pub struct Ca {
    key: rcgen::KeyPair,
    certificate: rcgen::Certificate,
    /// The node certificate's SubjectPublicKeyInfo, which is what
    /// genesis commits to for a voter.
    node_spki: Vec<u8>,
    /// The node's own key, PKCS#8 DER. A committed voter attests the
    /// endpoint catalog with it, which is the only way a catalog becomes
    /// this domain's rather than anybody's.
    node_key: Vec<u8>,
    /// The cluster this authority's callers and catalog belong to.
    cluster: [u8; 16],
}

impl Ca {
    fn new() -> Self {
        let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).expect("ca key");
        let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).expect("ca params");
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        params.key_usages = vec![
            rcgen::KeyUsagePurpose::KeyCertSign,
            rcgen::KeyUsagePurpose::CrlSign,
        ];
        let certificate = params.self_signed(&key).expect("ca cert");
        Ca {
            key,
            certificate,
            node_spki: Vec::new(),
            node_key: Vec::new(),
            cluster: CLUSTER,
        }
    }

    /// Issue a certificate carrying the node-identity URI SAN the issuer
    /// binds, because that -- not a setting -- is what says which
    /// replica a process is.
    fn issue(
        &self,
        name: &str,
        cluster: [u8; 16],
        replica: u8,
        role: coord_types::wire_v1::PeerRole,
    ) -> (rcgen::Certificate, rcgen::KeyPair) {
        self.issue_at(name, cluster, replica, role, 1)
    }

    /// The same, at a chosen key generation: what a replacement looks
    /// like before the configuration commits it (task-58).
    fn issue_at(
        &self,
        name: &str,
        cluster: [u8; 16],
        replica: u8,
        role: coord_types::wire_v1::PeerRole,
        incarnation: u64,
    ) -> (rcgen::Certificate, rcgen::KeyPair) {
        self.issue_in(name, cluster, DOMAIN, replica, role, incarnation)
    }

    /// The same, for a chosen domain of the cluster: what a sibling
    /// domain's node is issued under the same authority.
    fn issue_in(
        &self,
        name: &str,
        cluster: [u8; 16],
        domain: [u8; 16],
        replica: u8,
        role: coord_types::wire_v1::PeerRole,
        incarnation: u64,
    ) -> (rcgen::Certificate, rcgen::KeyPair) {
        let identity = coord_node_issuer::NodeIdentity {
            cluster: coord_types::ids::ClusterId(cluster),
            domain: coord_types::ids::DomainId(domain),
            node: coord_types::ids::ReplicaId([replica; 16]),
            incarnation: coord_types::ids::ReplicaIncarnation::new(incarnation).expect("positive"),
            role,
        };
        let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).expect("leaf key");
        let certificate = self.sign_in(&key, name, identity);
        (certificate, key)
    }

    /// A leaf for `identity` over a key the caller holds: what the
    /// authority issues when a node asks with its own key.
    fn sign_in(
        &self,
        key: &rcgen::KeyPair,
        name: &str,
        identity: coord_node_issuer::NodeIdentity,
    ) -> rcgen::Certificate {
        let mut params =
            rcgen::CertificateParams::new(vec![name.to_string()]).expect("leaf params");
        params.extended_key_usages = vec![
            rcgen::ExtendedKeyUsagePurpose::ServerAuth,
            rcgen::ExtendedKeyUsagePurpose::ClientAuth,
        ];
        params.subject_alt_names = vec![
            rcgen::SanType::DnsName(name.try_into().expect("dns name")),
            // Loopback as well, because a catalog lists addresses a
            // process can actually dial and a test has no DNS. The name
            // a certificate is valid for is not what says which voter
            // presented it -- the node-identity URI above is -- so this
            // adds a way to reach the node and no authority at all.
            rcgen::SanType::IpAddress(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)),
            rcgen::SanType::URI(
                coord_node_issuer::node_uri(&identity)
                    .try_into()
                    .expect("uri"),
            ),
        ];
        let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).expect("ca params");
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let issuer = rcgen::Issuer::from_params(&ca_params, &self.key);
        params.signed_by(key, &issuer).expect("leaf cert")
    }

    fn root_pem(&self) -> String {
        pem("CERTIFICATE", self.certificate.der())
    }
}

/// This node's credentials, issued under the domain's authority.
fn credentials(dir: &Path, replica: u8, role: coord_types::wire_v1::PeerRole) -> Ca {
    credentials_of_cluster(dir, CLUSTER, replica, role)
}

fn credentials_of_cluster(
    dir: &Path,
    cluster: [u8; 16],
    replica: u8,
    role: coord_types::wire_v1::PeerRole,
) -> Ca {
    let mut ca = Ca::new();
    ca.cluster = cluster;
    let (certificate, key) = ca.issue(SERVER_NAME, cluster, replica, role);
    ca.node_spki = spki_of(certificate.der());
    ca.node_key = key.serialize_der();
    std::fs::write(dir.join("node.pem"), pem("CERTIFICATE", certificate.der())).expect("cert");
    std::fs::write(dir.join("roots.pem"), ca.root_pem()).expect("roots");
    let key_path = dir.join("node.key");
    let _ = std::fs::remove_file(&key_path);
    std::fs::write(&key_path, pem("PRIVATE KEY", &key.serialize_der())).expect("key");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&key_path, std::fs::Permissions::from_mode(0o600)).expect("chmod");
    }
    collector_credential(dir, &ca, cluster, replica);
    ca
}

/// The credential this process presents when it submits to another
/// voter on a client's behalf.
///
/// A different certificate from the node's, because it is a different
/// principal: a node certificate binds one role, and the role that may
/// submit on a client's behalf is the collector's, not the voter's. It
/// names the same node, so an operator can still see which process it
/// is, and the genesis commits nothing about it -- what it proves is
/// that this domain's issuer said this process may act as a collector.
fn collector_credential(dir: &Path, ca: &Ca, cluster: [u8; 16], replica: u8) {
    let (certificate, key) = ca.issue(
        SERVER_NAME,
        cluster,
        replica,
        coord_types::wire_v1::PeerRole::Frontend,
    );
    std::fs::write(
        dir.join("collector.pem"),
        pem("CERTIFICATE", certificate.der()),
    )
    .expect("collector cert");
    let key_path = dir.join("collector.key");
    std::fs::write(&key_path, pem("PRIVATE KEY", &key.serialize_der())).expect("collector key");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&key_path, std::fs::Permissions::from_mode(0o600)).expect("chmod");
    }
}

/// A signed endpoint catalog naming where each committed voter is.
///
/// Attested by voter 1, which is the node under test and the only one
/// whose key this fixture holds. That is exactly the rule: a catalog is
/// this domain's because one of its committed voters signed it, and an
/// address list nobody signed is nobody's.
///
/// `addresses` gives voter n's `host:port` list -- a node has two
/// listeners and a catalog entry is one list, because which of them
/// serves which plane is settled by dialling rather than declared. The
/// voters it omits are listed at an address nothing answers on, which
/// is what makes them unreachable rather than unknown.
fn endpoints(dir: &Path, ca: &Ca, count: u8, addresses: &[(u8, Vec<String>)]) {
    use coord_types::config_v1::{EndpointCatalogV1, EndpointV1, VoterSignatureV1};

    let endpoints: Vec<EndpointV1> = (1u8..=count)
        .map(|n| EndpointV1 {
            node: coord_types::ids::ReplicaId([n; 16]),
            incarnation: coord_types::ids::ReplicaIncarnation::new(1).expect("nonzero"),
            addresses: addresses
                .iter()
                .find(|(who, _)| *who == n)
                .map(|(_, a)| a.clone())
                // Port 1 on loopback: a real address that resolves
                // and that nothing is listening on, so this voter is
                // unreachable rather than unknown.
                .unwrap_or_else(|| vec!["127.0.0.1:1".to_owned()]),
            certificate_fingerprint: None,
        })
        .collect();
    let mut catalog = EndpointCatalogV1 {
        cluster: coord_types::ids::ClusterId(ca.cluster),
        domain: coord_types::ids::DomainId(DOMAIN),
        epoch: coord_types::ids::ConfigurationEpoch::new(1).expect("nonzero"),
        generation: coord_types::ids::EndpointGeneration::new(1).expect("nonzero"),
        endpoints,
        attestation: VoterSignatureV1 {
            node: coord_types::ids::ReplicaId([1; 16]),
            incarnation: coord_types::ids::ReplicaIncarnation::new(1).expect("nonzero"),
            signature: vec![0; 64],
        },
    };
    catalog.attestation.signature = coord_membership::configuration::sign_message(
        &jsonwebtoken::EncodingKey::from_ec_der(&ca.node_key),
        &catalog.catalog_message(),
    )
    .expect("attestation");
    std::fs::write(
        dir.join("endpoints.bin"),
        postcard::to_allocvec(&catalog).expect("catalog"),
    )
    .expect("write catalog");
}

/// The name peers connect to this node by.
const SERVER_NAME: &str = "node.coordd.test";

/// The issuer's published keys, as a frontend reads them at startup.
///
/// A real key ring rather than a stub: the frontend parses these into
/// the verifier it will hold, so a shape it would reject at runtime has
/// to be rejected here too.
fn sts_keys(dir: &Path) -> coord_sts::KeyRing {
    let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).expect("sts key");
    let ring = coord_sts::KeyRing::new(
        coord_sts::SigningKey::from_pkcs8_der("coordd-test-1", &key.serialize_der())
            .expect("signing key"),
    );
    std::fs::write(
        dir.join("sts-jwks.json"),
        serde_json::to_vec_pretty(&ring.jwks()).expect("jwks"),
    )
    .expect("write jwks");
    ring
}

/// A token this domain's frontend will accept, signed by the keys it
/// reads at startup.
/// The trust rule this test cluster's issuer signs under, written into
/// the domain's genesis policy by `coordd init`. One rule admits every
/// session the issuer mints: a rule is the issuer mapping, not a
/// session.
const TRUST_RULE: [u8; 16] = [0x7c; 16];

/// The principal every token in these tests names, and the one the
/// domain's genesis grants permissions to.
const PRINCIPAL: [u8; 16] = [0xa; 16];

/// The namespace those permissions cover, and the one every request
/// here is planned in.
const REQUEST_NAMESPACE: [u8; 16] = [0x5e; 16];

/// The single-use receipt identifier of `session`'s credential.
fn receipt_of(session: [u8; 16]) -> [u8; 32] {
    let mut out = [2u8; 32];
    out[..16].copy_from_slice(&session);
    out
}

fn service_token(ring: &coord_sts::KeyRing, session: [u8; 16]) -> String {
    let issued = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock after the epoch")
        .as_secs();
    ring.sign(&coord_sts::ServiceClaims {
        iss: "https://sts.test".into(),
        sub: hex(&PRINCIPAL),
        aud: "control-plane-test".into(),
        sid: hex(&session),
        scope: 0xffff,
        rule: hex(&TRUST_RULE),
        generation: 1,
        // Per session, because a receipt is single use: the state
        // machine consumes it when it creates the session, and a second
        // session presenting the same one is correctly told the receipt
        // is spent. A fixture that minted one identifier for every
        // credential could establish exactly one session per domain.
        jti: hex(&receipt_of(session)),
        iat: issued,
        exp: issued + 3600,
    })
    .expect("signing")
}

/// A configuration whose listeners are ephemeral loopback ports, so the
/// test never depends on a fixed port or on IPv6 being available.
fn config(dir: &Path) -> PathBuf {
    let ca = credentials(dir, 1, coord_types::wire_v1::PeerRole::Voter);
    genesis(dir, Some(&ca.node_spki));
    endpoints(dir, &ca, 3, &[]);
    let _ = sts_keys(dir);
    config_only(dir)
}

/// Just the TOML, for a caller that wrote the fixture itself.
fn config_only(dir: &Path) -> PathBuf {
    let text = format!(
        r#"config_version = 2
role = "voter-frontend-observer"
cluster_manifest = "{root}/genesis.json"
genesis_admin_key = "{root}/genesis-admin.pem"
cluster_endpoints = "{root}/endpoints.bin"
domain = "control-plane-test"
state_directory = "{root}"

[listen]
api_quic = "127.0.0.1:0"
peer_quic = "127.0.0.1:0"

[capability]
writer_queue_bytes = 16777216
buffer_bytes_per_subscription = 8388608
max_live_subscriptions = 4096

[state]
root = "state"

[journal]
root = "journal"
shards = 1

[identity]
trust_bundle = "{root}/roots.pem"
node_certificate = "{root}/node.pem"
node_key = "{root}/node.key"
collector_certificate = "{root}/collector.pem"
collector_key = "{root}/collector.key"

[sts]
issuer = "https://sts.test"
resource = "control-plane-test"
jwks = "{root}/sts-jwks.json"
trust_rule = "7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c"

[[grant]]
principal = "0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a"
namespace = "5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e"
"#,
        root = dir.display()
    );
    let path = dir.join("coordd.toml");
    std::fs::write(&path, text).expect("write config");
    path
}

/// Rewrite `config` so this node publishes a recovery checkpoint once
/// the journal is `after` records past its baseline.
///
/// The trigger is a local setting precisely so that it can be one: no
/// replicated result depends on when a node images its own storage, so
/// a test may ask for the cycle to happen now instead of waiting out
/// the 65,536 records the default tolerates. It also takes off the
/// least time between publications (`checkpoint_after_seconds = 0`),
/// which is 30 s under the replay profile, so the trigger is by records
/// alone under either profile.
///
/// It cuts executed history into small segments too (task-d117, step 4),
/// so that a node of a few commands writes some, and one killed often is
/// killed while it does.
fn checkpoint_after(config: &Path, after: u64) {
    let mut text = std::fs::read_to_string(config).expect("read config");
    text.push_str(&format!(
        "\n[limits]\n\
         max_request_bytes = 2097152\n\
         max_response_bytes = 8388608\n\
         max_outstanding_per_session = 256\n\
         max_live_subscriptions = 4096\n\
         checkpoint_after_records = {after}\n\
         checkpoint_after_seconds = 0\n\
         history_segment_positions = 8\n"
    ));
    std::fs::write(config, text).expect("write config");
}

struct Run {
    code: Option<i32>,
    out: String,
    err: String,
}

/// Run `coordd` and wait for it to finish, within a bound.
///
/// The bound is not a convenience. Every case here is one where the
/// daemon must *stop*, and the way each of them regresses is that the
/// daemon starts instead -- at which point it holds its listeners and
/// parks, for ever. Without a bound the regression is a test suite that
/// hangs rather than one that fails, and a hang says nothing about
/// which case broke.
fn run(config: &Path, args: &[&str]) -> Run {
    let mut child = Command::new(binary())
        .arg("--config")
        .arg(config)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("coordd started");
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        match child.try_wait().expect("wait") {
            Some(_) => break,
            None if std::time::Instant::now() >= deadline => {
                let _ = child.kill();
                let _ = child.wait();
                panic!("coordd {args:?} did not stop within 30s: it started instead of refusing");
            }
            None => std::thread::sleep(Duration::from_millis(20)),
        }
    }
    let output = child.wait_with_output().expect("output");
    Run {
        code: output.status.code(),
        out: String::from_utf8_lossy(&output.stdout).into_owned(),
        err: String::from_utf8_lossy(&output.stderr).into_owned(),
    }
}

/// A node serves the store it already has. Finding none is reported --
/// never repaired.
///
/// This is the guard every other one is downstream of. A daemon that
/// created a store when it failed to find one would turn a lost disk, an
/// unmounted volume or a mistyped path into a fresh, empty, *valid*
/// node, which would then vote, having forgotten everything it had ever
/// promised.
#[test]
fn a_missing_store_stops_the_daemon_rather_than_being_created() {
    let dir = workspace("missing");
    let config = config(&dir);

    let refused = run(&config, &[]);
    assert_eq!(refused.code, Some(2), "{}{}", refused.out, refused.err);
    assert!(
        refused.err.contains("no store at"),
        "the refusal did not say what was missing: {}",
        refused.err
    );
    // And it says what to do, because the right answer differs: a
    // genuinely new node is initialized, an existing one is found.
    assert!(refused.err.contains("coordd init"));
    // A failed start creates nothing at all -- not the projection, and
    // not the journal that would be its authority. Either one left
    // behind is a node that looks initialized to the next start.
    assert!(
        !dir.join("state").exists(),
        "a failed start created a projection anyway"
    );
    assert!(
        !dir.join("journal").exists(),
        "a failed start created a journal anyway"
    );
}

/// Initialization is its own command, it works once, and a second one is
/// refused: running it against a node that already has a store would
/// give that node an empty history under its own identity.
#[test]
fn initializing_is_deliberate_and_happens_exactly_once() {
    let dir = workspace("init");
    let config = config(&dir);

    let first = run(&config, &["init"]);
    assert_eq!(first.code, Some(0), "{}{}", first.out, first.err);
    assert!(
        first.out.contains("gen-000001"),
        "initialization did not say what it made: {}",
        first.out
    );
    assert!(dir.join("state").join("gen-000001").is_dir());

    let second = run(&config, &["init"]);
    assert_eq!(second.code, Some(2));
    assert!(
        second.err.contains("already exists"),
        "a second initialization was not refused: {}",
        second.err
    );
    // The first generation is untouched: the refusal is a refusal, not a
    // partial replacement.
    assert!(dir.join("state").join("gen-000001").is_dir());
}

/// The features a genesis manifest names are written by `init` in its
/// genesis-policy batch (task-d121): two rows more, this voter's support
/// row and the activation record. A manifest naming one without the
/// feature it rests on is refused, and nothing is created.
#[test]
fn init_writes_the_features_genesis_names_and_refuses_one_it_cannot() {
    let rows = |out: &str| -> usize {
        out.lines()
            .find_map(|line| line.strip_prefix("genesis policy rows="))
            .and_then(|rest| rest.split_whitespace().next())
            .and_then(|n| n.parse().ok())
            .unwrap_or_else(|| panic!("no genesis policy line: {out}"))
    };
    let plain = workspace("init-no-features");
    let plain_run = run(&config(&plain), &["init"]);
    assert_eq!(
        plain_run.code,
        Some(0),
        "{}{}",
        plain_run.out,
        plain_run.err
    );

    let named = workspace("init-features");
    let named_config = config(&named);
    resign(&named, |m| {
        m["features"] = serde_json::json!(["release-at-execution", "decided-nothing"]);
        m["protocol_version"] = coord_membership::FEATURES_PROTOCOL_VERSION.into();
    });
    let named_run = run(&named_config, &["init"]);
    assert_eq!(
        named_run.code,
        Some(0),
        "{}{}",
        named_run.out,
        named_run.err
    );
    assert_eq!(
        rows(&named_run.out),
        rows(&plain_run.out) + 2,
        "the support row and the activation record: {}",
        named_run.out
    );

    let alone = workspace("init-feature-alone");
    let alone_config = config(&alone);
    resign(&alone, |m| {
        m["features"] = serde_json::json!(["decided-nothing"]);
        m["protocol_version"] = coord_membership::FEATURES_PROTOCOL_VERSION.into();
    });
    let refused = run(&alone_config, &["init"]);
    assert_eq!(refused.code, Some(2), "{}{}", refused.out, refused.err);
    assert!(
        refused.err.contains("decided-nothing") && refused.err.contains("release-at-execution"),
        "the refusal does not say which feature, or what it rests on: {}",
        refused.err
    );
    assert!(!alone.join("state").join("gen-000001").exists());

    // Features at the version a build without them accepts are refused
    // too: such a build would drop them and pin another digest, so a
    // manifest naming any carries the version it refuses (#329 review).
    // This build's signer won't issue one (#329 review, 61bf620c); one
    // from a signer that doesn't check is refused at `init`.
    let old = workspace("init-features-old-version");
    let old_config = config(&old);
    let mut features_at_one = read_genesis(&old);
    features_at_one.features = vec!["release-at-execution".into(), "decided-nothing".into()];
    assert!(
        matches!(
            coord_membership::sign_genesis_pem(&features_at_one, &admin_key(&old)),
            Err(coord_membership::GenesisError::Feature { .. })
        ),
        "the signer issued features at protocol version 1"
    );
    resign_unchecked(&old, |m| {
        m["features"] = serde_json::json!(["release-at-execution", "decided-nothing"]);
    });
    let refused = run(&old_config, &["init"]);
    assert_eq!(refused.code, Some(2), "{}{}", refused.out, refused.err);
    assert!(
        refused.err.contains("protocol version 2"),
        "the refusal does not say which version: {}",
        refused.err
    );
    assert!(!old.join("state").join("gen-000001").exists());

    // The features' version naming none: refused by the signer, and at
    // `init` by the same rule `verify_genesis` applies (#329 review).
    let bare = workspace("init-features-version-bare");
    let bare_config = config(&bare);
    let mut bare_manifest = read_genesis(&bare);
    bare_manifest.protocol_version = coord_membership::FEATURES_PROTOCOL_VERSION;
    assert_eq!(
        coord_membership::sign_genesis_pem(&bare_manifest, &admin_key(&bare)),
        Err(coord_membership::GenesisError::VersionWithoutFeatures {
            version: coord_membership::FEATURES_PROTOCOL_VERSION
        })
    );
    resign_unchecked(&bare, |m| {
        m["protocol_version"] = coord_membership::FEATURES_PROTOCOL_VERSION.into();
    });
    let refused = run(&bare_config, &["init"]);
    assert_eq!(refused.code, Some(2), "{}{}", refused.out, refused.err);
    assert!(
        refused.err.contains("VersionWithoutFeatures"),
        "the refusal does not say why: {}",
        refused.err
    );
    assert!(!bare.join("state").join("gen-000001").exists());
}

/// An initialization that failed before it finished can be run again,
/// and finishes -- including one that left a journal and no projection.
///
/// The two are separate directories, so no one write makes both exist.
/// Initialization now selects the projection before it creates the
/// journal (task-59), so one that cannot create the projection leaves
/// nothing behind. A journal and no projection is what an initialization
/// that created the journal first left (task-j08): without reusing it
/// the node was left with a journal and no projection, `init` refused
/// because a store existed, a start refused because none did, and the
/// only way out was deleting the journal by hand.
#[test]
fn an_initialization_that_stopped_between_the_journal_and_the_projection_can_be_finished() {
    let dir = workspace("half-init");
    let path = config(&dir);

    // Something that is not a directory where the projection goes: the
    // projection cannot be created, and so neither is the journal.
    std::fs::write(dir.join("state"), b"not a directory").expect("obstruct");
    let failed = run(&path, &["init"]);
    assert_eq!(failed.code, Some(2), "{}{}", failed.out, failed.err);
    assert!(
        !dir.join("journal").exists(),
        "a journal was created for a projection that was never selected"
    );
    std::fs::remove_file(dir.join("state")).expect("clear");

    // The journal an initialization that created it first left behind.
    drop(
        coord_journal_raft_engine::journal::RaftEngineJournal::create(
            &dir.join("journal"),
            coord_journal_raft_engine::journal::JournalIdentity {
                cluster: coord_types::ids::ClusterId(CLUSTER),
                replica: coord_types::ids::ReplicaId([1; 16]),
            },
            &coord_journal_raft_engine::journal::JournalOptions::default(),
        )
        .expect("a journal with no history"),
    );

    let finished = run(&path, &["init"]);
    assert_eq!(finished.code, Some(0), "{}{}", finished.out, finished.err);
    let report = start_and_report(&path);
    assert!(report.contains("owed=0"), "{report}");

    // Once the journal has been used, it is a store, and a second
    // initialization is refused as before.
    let again = run(&path, &["init"]);
    assert_eq!(again.code, Some(2), "{}{}", again.out, again.err);
    assert!(again.err.contains("already exists"), "{}", again.err);
}

/// A configuration a node cannot serve is refused under `--check` --
/// which is where an operator would want to find out, rather than at
/// the first start in production.
#[test]
fn a_configuration_this_build_cannot_serve_is_refused_under_check() {
    let dir = workspace("profile");
    let path = config(&dir);
    let text = std::fs::read_to_string(&path).expect("read");

    // The experimental engine is built and tested, so naming it is a
    // deliberate act rather than a typo. It carries no production
    // support, so it is refused all the same.
    std::fs::write(
        &path,
        text.replace("[state]\nroot", "[state]\nengine = \"fjall\"\nroot"),
    )
    .expect("write");
    let checked = run(&path, &["--check"]);
    assert_eq!(checked.code, Some(2), "{}{}", checked.out, checked.err);
    assert!(
        checked.err.contains("ExperimentalEngine"),
        "the refusal did not name the engine: {}",
        checked.err
    );

    // Without it, the same configuration checks out.
    std::fs::write(&path, text).expect("restore");
    assert_eq!(run(&path, &["--check"]).code, Some(0));
}

/// `--check` validates and does nothing else: it does not create a
/// store, and it does not bind a listener. An operator runs it on a
/// machine that is not meant to be serving.
#[test]
fn checking_a_configuration_touches_nothing() {
    let dir = workspace("check");
    let config = config(&dir);

    let checked = run(&config, &["--check"]);
    assert_eq!(checked.code, Some(0), "{}{}", checked.out, checked.err);
    assert!(
        !dir.join("state").exists(),
        "--check created a store: {}",
        checked.out
    );
    assert!(
        !checked.out.contains("listening"),
        "--check bound a listener: {}",
        checked.out
    );
}

/// A node's identity comes from its own certificate, not from a setting,
/// and the committed configuration decides whether that identity may
/// vote.
///
/// A node that could be told who it was could be told it was somebody
/// else: two processes configured with the same replica identity would
/// each open that replica's store, each vote under it, and between them
/// break the one thing a replica promises. A certificate cannot be
/// handed round that way, because the peers that matter check it.
#[test]
fn a_node_that_is_not_a_committed_voter_does_not_vote() {
    let dir = workspace("stranger");
    let path = config(&dir);

    // The configured role votes, and the certificate names a replica the
    // genesis does name: this is the node it claims to be.
    assert_eq!(run(&path, &["--check"]).code, Some(0));

    // Re-issued for a replica the committed configuration does not name.
    credentials(&dir, 9, coord_types::wire_v1::PeerRole::Voter);
    let refused = run(&path, &["--check"]);
    assert_eq!(refused.code, Some(2), "{}{}", refused.out, refused.err);
    assert!(
        refused.err.contains("does not name"),
        "the refusal did not say why: {}",
        refused.err
    );

    // A process that does not vote needs only to be of this cluster, so
    // the same certificate serves an observer.
    let text = std::fs::read_to_string(&path).expect("read");
    std::fs::write(
        &path,
        text.replace(
            "role = \"voter-frontend-observer\"",
            "role = \"frontend-observer\"",
        ),
    )
    .expect("write");
    let observer = run(&path, &["--check"]);
    assert_eq!(observer.code, Some(0), "{}{}", observer.out, observer.err);
}

/// The collector's leaf has to be this node's collector, checked at
/// start like the node's own.
///
/// It was only read: a leaf for another replica, in any role, was
/// accepted and presented as this node's collector, and renewal would
/// have kept it so, because a renewed leaf is compared with the one it
/// replaces and not with the node. Here the same domain issues this node
/// a collector leaf naming replica 2, and then one naming this node as a
/// voter; each is refused at `--check`, for what it is.
#[test]
fn a_collector_leaf_for_another_node_is_refused_at_start() {
    let dir = workspace("foreign-collector");
    let ca = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Voter);
    genesis(&dir, Some(&ca.node_spki));
    endpoints(&dir, &ca, 3, &[]);
    let _ = sts_keys(&dir);
    let path = config_only(&dir);
    assert_eq!(run(&path, &["--check"]).code, Some(0));

    collector_credential(&dir, &ca, CLUSTER, 2);
    let refused = run(&path, &["--check"]);
    assert_eq!(refused.code, Some(2), "{}{}", refused.out, refused.err);
    assert!(
        refused
            .err
            .contains("is not this node's collector: it names another node"),
        "the refusal did not say why: {}",
        refused.err
    );

    let (certificate, key) = ca.issue(
        SERVER_NAME,
        CLUSTER,
        1,
        coord_types::wire_v1::PeerRole::Voter,
    );
    std::fs::write(
        dir.join("collector.pem"),
        pem("CERTIFICATE", certificate.der()),
    )
    .expect("collector cert");
    std::fs::write(
        dir.join("collector.key"),
        pem("PRIVATE KEY", &key.serialize_der()),
    )
    .expect("collector key");
    let refused = run(&path, &["--check"]);
    assert_eq!(refused.code, Some(2), "{}{}", refused.out, refused.err);
    assert!(
        refused.err.contains("names the role voter"),
        "the refusal did not say why: {}",
        refused.err
    );
    assert!(!dir.join("state").exists(), "a refused node opened a store");
}

/// A certificate that says nothing about which replica it is, is not an
/// identity. The refusal happens before the store is opened, because a
/// process that got that far would already have taken a replica's store
/// under a name nothing vouched for.
#[test]
fn a_certificate_without_a_node_identity_is_not_an_identity() {
    let dir = workspace("anonymous");
    let path = config(&dir);

    // A perfectly good certificate that simply carries no node URI.
    let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).expect("key");
    let mut params = rcgen::CertificateParams::new(vec!["node.local".to_string()]).expect("params");
    params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let anonymous = params.self_signed(&key).expect("self-signed");
    std::fs::write(dir.join("node.pem"), pem("CERTIFICATE", anonymous.der())).expect("cert");

    let refused = run(&path, &["--check"]);
    assert_eq!(refused.code, Some(2), "{}{}", refused.out, refused.err);
    assert!(
        refused.err.contains("no node identity"),
        "the refusal did not say what was missing: {}",
        refused.err
    );
    assert!(
        !dir.join("state").exists(),
        "a node with no identity opened a store"
    );
}

/// A certificate of another cluster is refused here, not only at the
/// first handshake: a node that got past this would open this domain's
/// store under its own identity before any peer ever saw its
/// certificate.
#[test]
fn a_certificate_of_another_cluster_never_reaches_this_domains_store() {
    let dir = workspace("foreign");
    let path = config(&dir);

    // Same node identity shape, different cluster.
    let identity = coord_node_issuer::NodeIdentity {
        cluster: coord_types::ids::ClusterId([0x77; 16]),
        domain: coord_types::ids::DomainId(DOMAIN),
        node: coord_types::ids::ReplicaId([1; 16]),
        incarnation: coord_types::ids::ReplicaIncarnation::new(1).expect("positive"),
        role: coord_types::wire_v1::PeerRole::Voter,
    };
    let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).expect("key");
    let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).expect("params");
    params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    params.subject_alt_names = vec![rcgen::SanType::URI(
        coord_node_issuer::node_uri(&identity)
            .try_into()
            .expect("uri"),
    )];
    let foreign = params.self_signed(&key).expect("self-signed");
    std::fs::write(dir.join("node.pem"), pem("CERTIFICATE", foreign.der())).expect("cert");

    let refused = run(&path, &["init"]);
    assert_eq!(refused.code, Some(2), "{}{}", refused.out, refused.err);
    assert!(
        refused.err.contains("another cluster"),
        "the refusal did not name the mismatch: {}",
        refused.err
    );
    assert!(
        !dir.join("state").exists(),
        "a foreign node initialized this domain's store"
    );
}

/// A certificate of a sibling domain -- the same cluster, under the same
/// issuer -- is refused here too: the domain a node serves is the one its
/// certificate names, and a node holding another's would open this
/// domain's store as a node of that one.
#[test]
fn a_certificate_of_another_domain_never_reaches_this_domains_store() {
    let dir = workspace("foreign-domain");
    let ca = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Voter);
    genesis(&dir, Some(&ca.node_spki));
    endpoints(&dir, &ca, 3, &[]);
    let _ = sts_keys(&dir);
    let path = config_only(&dir);

    // The committed voter, its key and generation, under this domain's
    // authority: everything this domain commits to but the domain. A
    // node that serves two domains with one key is issued this.
    let identity = coord_node_issuer::NodeIdentity {
        cluster: coord_types::ids::ClusterId(CLUSTER),
        domain: coord_types::ids::DomainId([0x33; 16]),
        node: coord_types::ids::ReplicaId([1; 16]),
        incarnation: coord_types::ids::ReplicaIncarnation::new(1).expect("positive"),
        role: coord_types::wire_v1::PeerRole::Voter,
    };
    let key = rcgen::KeyPair::try_from(ca.node_key.as_slice()).expect("the node's key");
    let sibling = ca.sign_in(&key, SERVER_NAME, identity);
    std::fs::write(dir.join("node.pem"), pem("CERTIFICATE", sibling.der())).expect("cert");

    let refused = run(&path, &["init"]);
    assert_eq!(refused.code, Some(2), "{}{}", refused.out, refused.err);
    assert!(
        refused.err.contains("another domain"),
        "the refusal did not name the mismatch: {}",
        refused.err
    );
    assert!(
        !dir.join("state").exists(),
        "a node of another domain initialized this domain's store"
    );

    // And `inspect`, which reports a credential `place` would refuse,
    // says which mismatch it is rather than reading it as this domain's.
    let inspected = run(&path, &["inspect"]);
    assert_eq!(
        inspected.code,
        Some(2),
        "{}{}",
        inspected.out,
        inspected.err
    );
    assert!(
        inspected.err.contains("another domain"),
        "inspect did not name the mismatch: {}{}",
        inspected.out,
        inspected.err
    );
}

/// Present `certificate` and `key` on `daemon`'s API plane with a
/// `Hello` naming this cluster and domain in `role`, and return what the
/// node answered on the control stream: its acknowledgement, or `None`
/// once it closed the stream or the connection without one.
async fn hello_on_api(
    daemon: &Running,
    ca: &Ca,
    certificate: &rcgen::Certificate,
    key: &rcgen::KeyPair,
    role: coord_types::wire_v1::PeerRole,
) -> Option<coord_types::wire_v1::MessageV1> {
    let to = Plane {
        addr: daemon.api,
        alpn: coord_transport::ALPN_API,
        incarnation: None,
        lane: coord_transport::Lane::Unary,
    };
    hello_on(to, ca, certificate, key, role).await
}

/// Where a raw `Hello` goes: a daemon's plane, the incarnation it
/// claims and the lane it asks for.
struct Plane {
    addr: std::net::SocketAddr,
    alpn: &'static [u8],
    incarnation: Option<u64>,
    lane: coord_transport::Lane,
}

/// [`hello_on_api`] on any plane.
async fn hello_on(
    to: Plane,
    ca: &Ca,
    certificate: &rcgen::Certificate,
    key: &rcgen::KeyPair,
    role: coord_types::wire_v1::PeerRole,
) -> Option<coord_types::wire_v1::MessageV1> {
    let mut roots = rustls::RootCertStore::empty();
    roots
        .add(rustls_pki_types::CertificateDer::from(
            ca.certificate.der().to_vec(),
        ))
        .expect("ca root");
    let provider = std::sync::Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut tls = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .expect("tls13")
        .with_root_certificates(roots)
        .with_client_auth_cert(
            vec![rustls_pki_types::CertificateDer::from(
                certificate.der().to_vec(),
            )],
            rustls_pki_types::PrivateKeyDer::Pkcs8(key.serialize_der().into()),
        )
        .expect("client auth");
    tls.alpn_protocols = vec![to.alpn.to_vec()];
    let mut endpoint =
        quinn::Endpoint::client("127.0.0.1:0".parse().expect("loopback")).expect("client endpoint");
    endpoint.set_default_client_config(quinn::ClientConfig::new(std::sync::Arc::new(
        quinn::crypto::rustls::QuicClientConfig::try_from(tls).expect("quic tls"),
    )));
    let connection = endpoint
        .connect(to.addr, SERVER_NAME)
        .expect("dialable")
        .await
        .ok()?;
    let (mut control, mut control_recv) = connection.open_bi().await.ok()?;
    let hello = coord_types::wire_v1::MessageV1::Hello(coord_types::wire_v1::HelloV1 {
        role,
        cluster_id: coord_types::ids::ClusterId(CLUSTER),
        domain_id: coord_types::ids::DomainId(DOMAIN),
        incarnation: to
            .incarnation
            .map(|i| coord_types::ids::ReplicaIncarnation::new(i).expect("positive")),
        capabilities: coord_types::wire_v1::BoundedVec::new(vec![to.lane.capability()])
            .expect("bounded"),
    })
    .encode()
    .expect("hello");
    control.write_all(&hello).await.ok()?;
    let answered = tokio::time::timeout(Duration::from_secs(20), async {
        let mut reader = coord_types::wire_v1::FrameReader::new();
        let mut buf = [0u8; 4096];
        loop {
            let n = control_recv.read(&mut buf).await.ok()??;
            reader.push(&buf[..n]).ok()?;
            if let Some(frame) = reader.next_frame().ok()? {
                return coord_types::wire_v1::decode(&frame).ok();
            }
        }
    })
    .await
    .expect("the node answered or closed within the bound");
    connection.close(0u32.into(), b"done");
    answered
}

/// A non-voter peer certificate naming a committed voter is refused at
/// the handshake (design Section 10.1; the owner's decision on #185).
/// The issuer may sign an observer's or learner's certificate for any
/// node its rule lists, and a voter's link and the provenance of every
/// frame are keyed by the node's replica identity. Such a certificate
/// used to bind at n3 as n1 over a key genesis never committed: it took
/// n1's link at n3, and n3 served its catch-up ask and promised its
/// campaign (#185, 6846891832). Now n3 refuses it, as an observer or a
/// learner, at n1's committed generation and at another, on either lane
/// those roles may use, and the cluster keeps answering. An observer's
/// certificate for a node that is no voter still binds.
#[tokio::test(flavor = "multi_thread")]
async fn a_non_voter_certificate_naming_a_voter_is_refused_at_the_handshake() {
    use coord_transport::Lane;
    use coord_types::wire_v1::{MessageV1, PeerRole};
    let dir = workspace("non-voter-naming-a-voter");
    let cluster = three_voters(&dir);
    for config in &cluster.configs {
        assert_eq!(run(config, &["init"]).code, Some(0));
    }
    let running: Vec<Running> = cluster.configs.iter().map(|c| start(c)).collect();
    for node in &running {
        assert!(
            node.waits_to_say("peers connected=2 of 2"),
            "{}",
            node.said()
        );
    }
    let n3 = |incarnation, lane| Plane {
        addr: format!("127.0.0.1:{}", cluster.peer[2])
            .parse()
            .expect("address"),
        alpn: coord_transport::ALPN_PEER,
        incarnation: Some(incarnation),
        lane,
    };
    for role in [PeerRole::Observer, PeerRole::Learner] {
        for incarnation in [1, 2] {
            let (certificate, key) =
                cluster
                    .ca
                    .issue_at(SERVER_NAME, CLUSTER, 1, role, incarnation);
            for lane in [Lane::Control, Lane::Bulk] {
                let answered =
                    hello_on(n3(incarnation, lane), &cluster.ca, &certificate, &key, role).await;
                assert!(
                    !matches!(answered, Some(MessageV1::HelloAck(_))),
                    "{role:?} naming n1 at generation {incarnation} bound on {lane:?}"
                );
            }
        }
    }

    // The control: the same role for a node no voter is known by binds,
    // on either lane. The same certificate issued in a sibling domain
    // does not: the peer plane takes the domain from the certificate too
    // (#271).
    for lane in [Lane::Control, Lane::Bulk] {
        let (certificate, key) =
            cluster
                .ca
                .issue_at(SERVER_NAME, CLUSTER, 9, PeerRole::Observer, 1);
        let answered = hello_on(
            n3(1, lane),
            &cluster.ca,
            &certificate,
            &key,
            PeerRole::Observer,
        )
        .await;
        assert!(
            matches!(answered, Some(MessageV1::HelloAck(_))),
            "an observer for node 9 was refused on {lane:?}: {answered:?}"
        );
        let (certificate, key) =
            cluster
                .ca
                .issue_in(SERVER_NAME, CLUSTER, [0x33; 16], 9, PeerRole::Observer, 1);
        let answered = hello_on(
            n3(1, lane),
            &cluster.ca,
            &certificate,
            &key,
            PeerRole::Observer,
        )
        .await;
        assert!(
            !matches!(answered, Some(MessageV1::HelloAck(_))),
            "a sibling domain's observer for node 9 bound on {lane:?}: {answered:?}"
        );
    }

    // And the cluster still answers.
    let caller = Caller::bind(&running[0], &cluster.ca, &cluster.ring, [0x44; 16]).await;
    ask(&caller.connection, &caller.put(1, b"k", b"v"))
        .await
        .expect("written");
}

/// A frontend's certificate reaches only the domain it names (design
/// Section 11.1, Codex's P1 on #267). The cluster's domains share its
/// issuer, so a sibling domain's frontend certificate is signed by the
/// authority this node trusts and names this cluster. It used to bind
/// here as a frontend -- the role that submits on callers' behalf and
/// establishes their sessions -- by naming this domain in its `Hello`.
/// The handshake now refuses it; this domain's own frontend still binds.
/// The same holds for a Kine collector's certificate.
#[tokio::test(flavor = "multi_thread")]
async fn a_frontend_certificate_of_another_domain_is_refused_at_the_handshake() {
    use coord_types::wire_v1::{MessageV1, PeerRole};
    let dir = workspace("frontend-domain");
    let ca = credentials(&dir, 7, PeerRole::Frontend);
    genesis(&dir, Some(&ca.node_spki));
    endpoints(&dir, &ca, 3, &[]);
    let _ = sts_keys(&dir);
    let path = config_only(&dir);
    let text = std::fs::read_to_string(&path).expect("read");
    std::fs::write(
        &path,
        text.replace("role = \"voter-frontend-observer\"", "role = \"frontend\"")
            .replace("peer_quic = \"127.0.0.1:0\"\n", ""),
    )
    .expect("write");
    assert_eq!(run(&path, &["init"]).code, Some(0));
    let daemon = start(&path);

    // Both collector roles: the frontend, and the Kine collector, the
    // role the code calls "for one domain", which submits too.
    for role in [PeerRole::Frontend, PeerRole::KineCollector] {
        let (mine, mine_key) = ca.issue_in("frontend.coordd.test", CLUSTER, DOMAIN, 0x0f, role, 1);
        let answer = hello_on_api(&daemon, &ca, &mine, &mine_key, role).await;
        assert!(
            matches!(answer, Some(MessageV1::HelloAck(_))),
            "this domain's {role:?} binds: {answer:?}"
        );

        let (theirs, theirs_key) =
            ca.issue_in("frontend.coordd.test", CLUSTER, [0x33; 16], 0x0f, role, 1);
        let answer = hello_on_api(&daemon, &ca, &theirs, &theirs_key, role).await;
        assert!(
            !matches!(answer, Some(MessageV1::HelloAck(_))),
            "a sibling domain's {role:?} bound here: {answer:?}"
        );
    }
}

/// Start `coordd` and read its startup report, then stop it.
///
/// A serving daemon does not exit, so the smoke test reads what it says
/// about itself on the way up and then ends it. Reading is bounded: a
/// daemon that never reaches `live` is a failure to report, not a test
/// to hang.
fn start_and_report(config: &Path) -> String {
    use std::io::{BufRead, BufReader};

    let mut child = Command::new(binary())
        .arg("--config")
        .arg(config)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("coordd started");
    let stdout = child.stdout.take().expect("piped");
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut report = String::new();
        let mut live = false;
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            live = line.contains("phase=live");
            report.push_str(&line);
            report.push('\n');
            if live {
                break;
            }
        }
        // Reaching the end of its output is not reaching a serving
        // state: a daemon that printed most of a startup report and then
        // died would otherwise look like one that came up.
        let _ = tx.send(live.then_some(report));
    });
    let report = rx
        .recv_timeout(Duration::from_secs(30))
        .unwrap_or_else(|_| {
            let _ = child.kill();
            panic!("coordd did not reach a serving state within 30s")
        });
    let _ = child.kill();
    let output = child.wait_with_output().expect("output");
    report.unwrap_or_else(|| {
        panic!(
            "coordd stopped before it was serving:\n{}",
            String::from_utf8_lossy(&output.stderr)
        )
    })
}

/// The serving path opens the shared journal, attaches this domain's
/// projection to it, and replays whatever the projection owed -- and a
/// restart picks up exactly that state rather than a fresh one.
///
/// This is the composition's own evidence: attaching is where the
/// journal's frontier and the projection's are checked against each
/// other, so a daemon that reports a journaled frontier and nothing owed
/// has actually been through it. It is integration evidence and not a
/// durability qualification; task-j05 owns that, under real filesystem
/// and power-loss faults.
#[test]
fn the_serving_path_opens_the_journal_and_survives_a_restart() {
    let dir = workspace("restart");
    let path = config(&dir);

    let initialized = run(&path, &["init"]);
    assert_eq!(initialized.code, Some(0), "{}", initialized.err);
    assert!(
        dir.join("journal").is_dir(),
        "initialization made no journal: the serving profile has no authority"
    );

    let first = start_and_report(&path);
    assert!(
        first.contains("owed=0"),
        "the projection was left owing the journal: {first}"
    );
    let frontier = |report: &str| {
        report
            .lines()
            .find(|l| l.starts_with("storage "))
            .and_then(|l| {
                l.split("journaled_through=Some(")
                    .nth(1)?
                    .split(')')
                    .next()?
                    .parse::<u64>()
                    .ok()
            })
            .unwrap_or_else(|| panic!("no journal frontier reported: {report}"))
    };
    let before = frontier(&first);
    assert!(before > 0, "the journal recorded nothing: {first}");

    // The same node, started again. It opens what it had: the frontier
    // does not go backwards, nothing is owed, and it did not quietly
    // make itself a new store.
    let second = start_and_report(&path);
    let after = frontier(&second);
    assert!(
        after >= before,
        "the journal frontier went backwards across a restart: {before} then {after}"
    );
    assert!(second.contains("owed=0"), "{second}");
    assert!(
        second.contains("gen-000001"),
        "the restart did not reopen the generation it had: {second}"
    );
    assert!(
        !dir.join("state").join("gen-000002").exists(),
        "a restart created a second generation"
    );
}

/// A running daemon, with the address it is serving on, ended on drop.
struct Running {
    child: std::process::Child,
    api: std::net::SocketAddr,
    /// What the daemon has said since it came up. Runtime diagnostics go
    /// to stderr, and a test that wants to know whether a cluster formed
    /// has to be able to read them.
    said: std::sync::Arc<std::sync::Mutex<String>>,
    /// What it printed on stdout: its startup report.
    out: std::sync::Arc<std::sync::Mutex<String>>,
}

impl Running {
    /// Wait for the daemon to say something matching `needle`.
    fn waits_to_say(&self, needle: &str) -> bool {
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        while std::time::Instant::now() < deadline {
            if self.said.lock().expect("not poisoned").contains(needle) {
                return true;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        false
    }

    /// Everything it has said so far.
    fn said(&self) -> String {
        self.said.lock().expect("not poisoned").clone()
    }

    /// Wait up to `seconds` for what it has said to satisfy `test`.
    fn waits_until(&self, seconds: u64, test: impl Fn(&str) -> bool) -> bool {
        let deadline = std::time::Instant::now() + Duration::from_secs(seconds);
        while std::time::Instant::now() < deadline {
            if test(&self.said.lock().expect("not poisoned")) {
                return true;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        false
    }
}

/// The counts a daemon reported on its lines starting `prefix`, in order:
/// `peers connected=` or `voters submittable=`, each followed by `N of M`.
fn reported(said: &str, prefix: &str) -> Vec<usize> {
    said.lines()
        .filter_map(|line| line.strip_prefix(prefix))
        .filter_map(|rest| rest.split(' ').next()?.parse().ok())
        .collect()
}

/// Whether a daemon's `prefix` count reached `full`, fell below it, and
/// came back to it: a link lost and dialled again.
fn healed(said: &str, prefix: &str, full: usize) -> bool {
    came_back(&reported(said, prefix), full)
}

/// The bulk-lane counts a daemon reported on its `peers connected=`
/// lines, in order.
fn reported_bulk(said: &str) -> Vec<usize> {
    said.lines()
        .filter(|line| line.starts_with("peers connected="))
        .filter_map(|line| line.split(' ').find_map(|w| w.strip_prefix("bulk=")))
        .filter_map(|n| n.parse().ok())
        .collect()
}

/// Whether `counts` reached `full`, fell below it, and came back to it.
fn came_back(counts: &[usize], full: usize) -> bool {
    let Some(up) = counts.iter().position(|n| *n == full) else {
        return false;
    };
    let Some(down) = counts[up..].iter().position(|n| *n < full) else {
        return false;
    };
    counts[up + down..].contains(&full)
}

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Start `coordd` and leave it serving.
fn start(config: &Path) -> Running {
    start_with(config, &[])
}

/// Whether the last thing `said` says about this voter's policy is that
/// it is fresh (#320): the voter says so on each turn to fresh or stale.
fn policy_fresh(said: &str) -> bool {
    said.lines()
        .rev()
        .find(|line| line.contains("this voter's policy is "))
        .is_some_and(|line| line.contains("this voter's policy is fresh"))
}

/// Wait for a restarted single voter to lead again before a caller
/// binds to it. A restarted voter answers from its own policy only once
/// its leader has confirmed its store (#320), and a single voter is its
/// own leader once its campaign wins: a bind before that is refused.
/// `Caller::bind` then waits for the policy's fresh line.
fn leads_again(daemon: &Running) {
    assert!(
        daemon.waits_until(60, |said| said.contains("this voter leads")),
        "the restarted voter never led\n{}",
        daemon.said()
    );
}

/// Start `coordd` with `env` added to its environment and leave it
/// serving.
fn start_with(config: &Path, env: &[(&str, &str)]) -> Running {
    launch(config, env, true)
}

/// [`start_with`] for a daemon that may end before it serves, such as one
/// killed at a kill point during its boot (task-j05 step 6): one that
/// ended is handed back as it is, with no api listener.
#[cfg(debug_assertions)]
fn start_may_end(config: &Path, env: &[(&str, &str)]) -> Running {
    launch(config, env, false)
}

/// Start `coordd`; with `must_serve`, fail unless it comes to serve.
fn launch(config: &Path, env: &[(&str, &str)], must_serve: bool) -> Running {
    use std::io::{BufRead, BufReader};

    let mut child = Command::new(binary())
        .arg("--config")
        .arg(config)
        .envs(env.iter().copied())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("coordd started");
    let stdout = child.stdout.take().expect("piped");
    let (tx, rx) = std::sync::mpsc::channel();
    let out = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
    let printed = std::sync::Arc::clone(&out);
    std::thread::spawn(move || {
        let mut api = None;
        let mut live = false;
        // Reads to the end rather than stopping at `live`. A daemon that
        // prints after it is live must not be killed by a reader that
        // stopped listening, and a test that let that happen would be
        // testing its own harness.
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            {
                let mut held = printed.lock().expect("not poisoned");
                held.push_str(&line);
                held.push('\n');
            }
            if let Some(rest) = line.strip_prefix("listening api_quic=") {
                api = rest.parse::<std::net::SocketAddr>().ok();
            }
            if !live && line.contains("phase=live") {
                live = true;
                let _ = tx.send(api);
            }
        }
        if !live {
            let _ = tx.send(None);
        }
    });
    let said = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
    let stderr = child.stderr.take().expect("piped");
    let collected = std::sync::Arc::clone(&said);
    std::thread::spawn(move || {
        for line in BufReader::new(stderr).lines().map_while(Result::ok) {
            let mut held = collected.lock().expect("not poisoned");
            held.push_str(&line);
            held.push('\n');
        }
    });
    let api = match rx.recv_timeout(Duration::from_secs(30)) {
        Ok(None) if !must_serve => Some(std::net::SocketAddr::from(([0, 0, 0, 0], 0))),
        other => other.ok().flatten(),
    }
    .unwrap_or_else(|| {
        let _ = child.kill();
        let said = said.lock().expect("not poisoned").clone();
        panic!("coordd did not report a serving api listener within 30s:\n{said}")
    });
    Running {
        child,
        api,
        said,
        out,
    }
}

/// A caller with a bound session against a running daemon.
///
/// Everything here is real: the QUIC handshake against the certificate
/// the daemon loaded from disk, the peer binder built from the committed
/// membership, and the session token verified against the keys the
/// daemon read at startup. None of it is stubbed, and each piece would
/// fail the handshake or the binding on its own if it were not wired.
///
/// It dials with quinn directly rather than through `Transport`.
/// `Transport::send` opens a bidirectional stream and drops the
/// receiving half, so it cannot read a unary answer: it is the path a
/// frontend uses to deliver *to* a node it dialed, not the path a caller
/// uses to ask one a question. The caller's shape -- one stream, the
/// request written, the answer read on it -- is what the Go client
/// implements and what the daemon's responder answers on, so that is
/// what this drives. Giving the Rust SDK that shape is its own task.
struct Caller {
    connection: quinn::Connection,
    session: coord_types::ids::SessionId,
    cluster: [u8; 16],
    _endpoint: quinn::Endpoint,
    // Kept alive: dropping the control stream ends the negotiation the
    // daemon bound this connection under.
    _control: quinn::SendStream,
    _control_recv: quinn::RecvStream,
}

impl Caller {
    /// Dial `daemon`, negotiate as a client of this domain, and bind
    /// `session` with a token the daemon's own keys verify.
    ///
    /// A voter answers from its policy only while its leader has
    /// confirmed, within the allowance, a position its store has reached
    /// (#320). Until then it refuses a bind as unavailable. It says on
    /// its log when its policy turns fresh, and a caller binds once the
    /// last thing it said about its policy is that: "voters submittable"
    /// says a node holds its submission links, not that its policy is
    /// current.
    ///
    /// A fresh policy can lapse between that line and the bind: a test
    /// that has just killed this voter's leader binds while the voter
    /// still last said fresh, and the voter goes stale once the
    /// allowance passes without a confirmation. The voter then refuses
    /// the bind as unavailable, which tells a client to try again, so
    /// the caller does that, on a new connection, until the policy is
    /// fresh again or a minute has passed.
    async fn bind(daemon: &Running, ca: &Ca, ring: &coord_sts::KeyRing, session: [u8; 16]) -> Self {
        let token = service_token(ring, session);
        let bind = coord_session::bind_frame(token.as_bytes()).expect("bind frame");
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        let (endpoint, connection, control, control_recv, answer) = loop {
            assert!(
                daemon.waits_until(60, policy_fresh),
                "the voter's policy never turned fresh\n{}",
                daemon.said()
            );
            let (endpoint, connection, control, control_recv) = Self::negotiated(daemon, ca).await;
            let answered = try_ask(&connection, &bind).await;
            // A refusal ends the bind stream unanswered and closes the
            // connection after it, so the read can see either first.
            let closed = match &answered {
                Err(lost) => Some(lost.clone()),
                Ok(None) => tokio::time::timeout(Duration::from_secs(3), connection.closed())
                    .await
                    .ok(),
                Ok(Some(_)) => None,
            };
            let unavailable = matches!(
                &closed,
                Some(quinn::ConnectionError::ApplicationClosed(close))
                    if close.reason[..] == b"bind unavailable"[..]
            );
            if unavailable && std::time::Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(200)).await;
                continue;
            }
            let answer = answered.unwrap_or_else(|e| {
                panic!(
                    "the binding's connection was lost: {e:?}\n{}",
                    daemon.said()
                )
            });
            break (endpoint, connection, control, control_recv, answer);
        };
        let answer = answer
            .unwrap_or_else(|| panic!("the daemon did not answer the binding:\n{}", daemon.said()));
        let ack = coord_session::decode_bind_ack(&answer).expect("a binding acknowledgement");
        assert_eq!(
            ack.session,
            coord_types::ids::SessionId(session),
            "the daemon bound a different session than the token named"
        );
        assert!(ack.expires_at > 0, "a binding with no validity");

        Caller {
            connection,
            session: ack.session,
            cluster: ca.cluster,
            _endpoint: endpoint,
            _control: control,
            _control_recv: control_recv,
        }
    }

    /// Dial `daemon` and negotiate as a client of this domain, stopping
    /// before the binding. Separate from [`Caller::bind`] because a
    /// binding is now a replicated command, so a cluster that cannot
    /// agree does not acknowledge one -- and a test about that has to be
    /// able to reach the point of asking.
    async fn negotiated(
        daemon: &Running,
        ca: &Ca,
    ) -> (
        quinn::Endpoint,
        quinn::Connection,
        quinn::SendStream,
        quinn::RecvStream,
    ) {
        use coord_types::wire_v1::PeerRole;

        let (certificate, key) = ca.issue("caller.coordd.test", ca.cluster, 0x0c, PeerRole::Client);
        let mut roots = rustls::RootCertStore::empty();
        roots
            .add(rustls_pki_types::CertificateDer::from(
                ca.certificate.der().to_vec(),
            ))
            .expect("ca root");
        let provider = std::sync::Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let mut tls = rustls::ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])
            .expect("tls13")
            .with_root_certificates(roots)
            .with_client_auth_cert(
                vec![rustls_pki_types::CertificateDer::from(
                    certificate.der().to_vec(),
                )],
                rustls_pki_types::PrivateKeyDer::Pkcs8(key.serialize_der().into()),
            )
            .expect("client auth");
        tls.alpn_protocols = vec![coord_transport::ALPN_API.to_vec()];
        let mut endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().expect("loopback"))
            .expect("client endpoint");
        endpoint.set_default_client_config(quinn::ClientConfig::new(std::sync::Arc::new(
            quinn::crypto::rustls::QuicClientConfig::try_from(tls).expect("quic tls"),
        )));
        let connection = endpoint
            .connect(daemon.api, SERVER_NAME)
            .expect("dialable")
            .await
            .expect("the caller reached the daemon");

        // Negotiation: the control stream carries the hello that
        // declares what this caller is, which the daemon binds against
        // its committed membership before anything else happens.
        let (mut control, mut control_recv) = connection.open_bi().await.expect("control stream");
        let hello = coord_types::wire_v1::MessageV1::Hello(coord_types::wire_v1::HelloV1 {
            role: PeerRole::Client,
            cluster_id: coord_types::ids::ClusterId(ca.cluster),
            domain_id: coord_types::ids::DomainId(DOMAIN),
            incarnation: None,
            capabilities: coord_types::wire_v1::BoundedVec::new(vec![
                coord_transport::Lane::Unary.capability(),
            ])
            .expect("bounded"),
        })
        .encode()
        .expect("hello");
        control.write_all(&hello).await.expect("hello written");

        // Wait for the acknowledgement before asking anything.
        //
        // Negotiation is per connection, and a request stream opened
        // before the node has bound this caller arrives at a connection
        // the node does not yet know. A real client waits, and a test
        // that did not would pass or fail on how busy the node happened
        // to be when it connected.
        let ack = tokio::time::timeout(Duration::from_secs(20), async {
            let mut reader = coord_types::wire_v1::FrameReader::new();
            let mut buf = [0u8; 4096];
            loop {
                let n = control_recv
                    .read(&mut buf)
                    .await
                    .expect("readable")
                    .expect("the node closed the control stream");
                reader.push(&buf[..n]).expect("within the reader bound");
                if let Some(frame) = reader.next_frame().expect("a frame") {
                    return frame;
                }
            }
        })
        .await
        .expect("the node acknowledged the negotiation within the bound");
        assert!(
            matches!(
                coord_types::wire_v1::decode(&ack),
                Ok(coord_types::wire_v1::MessageV1::HelloAck(_))
            ),
            "the node answered the hello with something else: {ack:?}"
        );
        (endpoint, connection, control, control_recv)
    }

    /// The retry key of this caller's `sequence`th invocation.
    fn invocation(&self, sequence: u64) -> coord_types::RetryKey {
        coord_types::RetryKey {
            cluster_id: coord_types::ids::ClusterId(self.cluster),
            domain_id: coord_types::ids::DomainId(DOMAIN),
            session_id: self.session,
            client_instance_id: coord_types::ids::ClientInstanceId([0x0c; 16]),
            request_sequence: coord_types::ids::RequestSequence::new(sequence).expect("nonzero"),
        }
    }

    /// One `Put`, as a client would send it.
    fn put(&self, sequence: u64, key: &[u8], value: &[u8]) -> Vec<u8> {
        self.put_acking(sequence, key, value, 0)
    }

    /// A put that acknowledges every result through `ack_through`.
    fn put_acking(&self, sequence: u64, key: &[u8], value: &[u8], ack_through: u64) -> Vec<u8> {
        self.put_with(sequence, key, value, ack_through, false)
    }

    /// A put whose result carries the value it replaced: what it
    /// produced is then something only a reader of `key` may have.
    fn put_returning_previous(&self, sequence: u64, key: &[u8], value: &[u8]) -> Vec<u8> {
        self.put_with(sequence, key, value, 0, true)
    }

    fn put_with(
        &self,
        sequence: u64,
        key: &[u8],
        value: &[u8],
        ack_through: u64,
        prev_kv: bool,
    ) -> Vec<u8> {
        let mut logical = coord_types::logical_v1::LogicalRequest::new(
            coord_types::ids::NamespaceId([0x5e; 16]),
            coord_types::logical_v1::CanonicalOperation::Put(coord_types::logical_v1::PutOp {
                key: key.to_vec(),
                value: value.to_vec(),
                lease: None,
                prev_kv,
            }),
        );
        logical.canonicalize();
        coord_types::wire_v1::MessageV1::Request(
            coord_types::wire_v1::RequestV1::new(
                self.invocation(sequence),
                &logical,
                0,
                ack_through,
            )
            .expect("bounded"),
        )
        .encode()
        .expect("bounded")
    }

    /// One `op`, which acknowledges every result through `ack_through`.
    #[cfg(debug_assertions)]
    fn frame(
        &self,
        sequence: u64,
        op: &coord_types::logical_v1::CanonicalOperation,
        ack_through: u64,
    ) -> Vec<u8> {
        let namespace = coord_types::ids::NamespaceId([0x5e; 16]);
        let mut logical = coord_types::logical_v1::LogicalRequest::new(namespace, op.clone());
        logical.canonicalize();
        let invocation = self.invocation(sequence);
        let request = coord_types::wire_v1::RequestV1::new(invocation, &logical, 0, ack_through);
        coord_types::wire_v1::MessageV1::Request(request.expect("bounded"))
            .encode()
            .expect("bounded")
    }

    /// One `Range` of exactly `key`, as a client would send it.
    fn range(&self, sequence: u64, key: &[u8]) -> Vec<u8> {
        self.range_acking(sequence, key, 0)
    }

    /// One `Range` of exactly `key` that acknowledges every result
    /// through `ack_through`.
    fn range_acking(&self, sequence: u64, key: &[u8], ack_through: u64) -> Vec<u8> {
        let mut logical = coord_types::logical_v1::LogicalRequest::new(
            coord_types::ids::NamespaceId([0x5e; 16]),
            coord_types::logical_v1::CanonicalOperation::Range(coord_types::logical_v1::RangeOp {
                range: coord_types::logical_v1::KeyRange::exact(key.to_vec()),
                revision: None,
                limit: 0,
                keys_only: false,
                count_only: false,
            }),
        );
        logical.canonicalize();
        coord_types::wire_v1::MessageV1::Request(
            coord_types::wire_v1::RequestV1::new(
                self.invocation(sequence),
                &logical,
                0,
                ack_through,
            )
            .expect("bounded"),
        )
        .encode()
        .expect("bounded")
    }

    /// A bounded range read over `prefix`.
    ///
    /// A read is what shows a replica that has stopped keeping up: it
    /// is served from this node's own projection, so a frontend whose
    /// voter is behind answers from state that has stopped moving --
    /// or, for the replicated policy a binding is held against, does
    /// not answer at all.
    fn scan(&self, sequence: u64, prefix: &[u8]) -> Vec<u8> {
        let mut logical = coord_types::logical_v1::LogicalRequest::new(
            coord_types::ids::NamespaceId([0x5e; 16]),
            coord_types::logical_v1::CanonicalOperation::Range(coord_types::logical_v1::RangeOp {
                // The prefix as a half-open interval, which is how
                // a canonical range says "everything under this".
                range: coord_types::logical_v1::KeyRange::interval(prefix.to_vec(), {
                    let mut end = prefix.to_vec();
                    let last = end.len() - 1;
                    end[last] += 1;
                    end
                }),
                revision: None,
                limit: 64,
                keys_only: false,
                count_only: false,
            }),
        );
        logical.canonicalize();
        coord_types::wire_v1::MessageV1::Request(
            coord_types::wire_v1::RequestV1::new(self.invocation(sequence), &logical, 0, 0)
                .expect("bounded"),
        )
        .encode()
        .expect("bounded")
    }
}

/// Write `frame` on a fresh stream and read the answer the daemon
/// writes back on it, or `None` if it never comes.
async fn ask(connection: &quinn::Connection, frame: &[u8]) -> Option<coord_types::wire_v1::Frame> {
    try_ask(connection, frame).await.expect("readable")
}

/// [`ask`], with the connection's loss returned rather than a panic.
async fn try_ask(
    connection: &quinn::Connection,
    frame: &[u8],
) -> Result<Option<coord_types::wire_v1::Frame>, quinn::ConnectionError> {
    let (mut send, mut recv) = connection.open_bi().await?;
    match send.write_all(frame).await {
        Ok(()) => {}
        Err(quinn::WriteError::ConnectionLost(lost)) => return Err(lost),
        Err(e) => panic!("written: {e:?}"),
    }
    send.finish().expect("finished");
    // Generous on purpose. Every caller of this helper asserts that an
    // answer arrived, never that one arrived quickly: the timeout is
    // here so a wedged domain fails the test instead of hanging it, and
    // a sustained-load test sharing a machine with the rest of the suite
    // can legitimately take tens of seconds for one request without
    // anything being wrong. A test that needs the whole load to finish
    // inside a bound sets that bound itself.
    let read = tokio::time::timeout(Duration::from_secs(45), async {
        let mut bytes = Vec::new();
        let mut buf = [0u8; 4096];
        loop {
            match recv.read(&mut buf).await {
                Ok(Some(n)) => bytes.extend_from_slice(&buf[..n]),
                Ok(None) => return Ok(bytes),
                Err(quinn::ReadError::ConnectionLost(lost)) => return Err(lost),
                Err(e) => panic!("readable: {e:?}"),
            }
        }
    })
    .await;
    let Ok(bytes) = read else {
        return Ok(None);
    };
    let bytes = bytes?;
    if bytes.is_empty() {
        return Ok(None);
    }
    let mut reader = coord_types::wire_v1::FrameReader::new();
    reader.push(&bytes).expect("within the reader bound");
    Ok(reader.next_frame().expect("a frame"))
}

/// A caller binds a session against the running daemon, and the
/// acknowledgement follows the cluster agreeing that the session
/// exists.
///
/// The binding is not the frontend's own answer any more. Verifying the
/// credential says who was authenticated; it does not make a session.
/// So the frontend mints an establishment receipt, submits the
/// `ConsumeAdmission` command the receipt authorizes, and holds this
/// stream until that command has been proposed, executed against
/// current replicated policy and materialized. The acknowledgement the
/// caller reads is written after that, which is why a one-voter cluster
/// is used here: a bind against a cluster that cannot reach quorum is
/// not acknowledged, which the next test shows for a request.
#[tokio::test(flavor = "multi_thread")]
async fn a_caller_binds_a_session_against_the_running_daemon() {
    let dir = workspace("bind");
    let ca = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Voter);
    genesis_of(&dir, 1, Some(&ca.node_spki));
    let ring = sts_keys(&dir);
    let path = config_only(&dir);

    assert_eq!(run(&path, &["init"]).code, Some(0));
    let daemon = start(&path);

    let caller = Caller::bind(&daemon, &ca, &ring, [0x44; 16]).await;
    assert_eq!(caller.session, coord_types::ids::SessionId([0x44; 16]));

    // Binding again on a second connection converges on the row the
    // first established rather than creating a second session: the
    // receipt this credential carries is already consumed, and the
    // session that exists is the one it describes.
    let again = Caller::bind(&daemon, &ca, &ring, [0x44; 16]).await;
    assert_eq!(again.session, caller.session);
}

/// A process that only serves clients starts, binds no peer listener,
/// negotiates with a caller, and refuses the caller's binding as
/// unavailable.
///
/// A frontend reaches every committed voter over the api plane, as a
/// collector: they are its destinations, not peers it votes with. A
/// process that took "there are voters to reach" to mean "this process
/// has a peer plane" would demand a peer listener a frontend is not
/// required to bind, and so a supported role could never start.
///
/// It has no voter, so no leader confirms that the policy it would
/// answer from is current, and under the staleness cap (#320) it
/// answers nothing from that policy: a binding is refused at the door,
/// before it is submitted to any voter, and the caller may present its
/// credential again elsewhere. So it submits nothing, and has nothing to
/// offer again (task-c01's quiet re-offer is no longer reachable here).
#[tokio::test(flavor = "multi_thread")]
async fn a_frontend_only_process_starts_without_a_peer_plane() {
    let dir = workspace("frontend");
    let ca = credentials(&dir, 7, coord_types::wire_v1::PeerRole::Frontend);
    genesis(&dir, Some(&ca.node_spki));
    endpoints(&dir, &ca, 3, &[]);
    let ring = sts_keys(&dir);
    let path = config_only(&dir);
    let text = std::fs::read_to_string(&path).expect("read");
    std::fs::write(
        &path,
        text.replace("role = \"voter-frontend-observer\"", "role = \"frontend\"")
            .replace("peer_quic = \"127.0.0.1:0\"\n", ""),
    )
    .expect("write");

    assert_eq!(run(&path, &["init"]).code, Some(0));
    let daemon = start(&path);
    let (_endpoint, connection, _control, _control_recv) = Caller::negotiated(&daemon, &ca).await;
    let token = service_token(&ring, [0x45; 16]);
    let bind = coord_session::bind_frame(token.as_bytes()).expect("bind frame");
    let answered = tokio::time::timeout(Duration::from_secs(10), try_ask(&connection, &bind))
        .await
        .unwrap_or_else(|_| panic!("a frontend held a binding:\n{}", daemon.said()));
    // A refusal ends the bind stream unanswered and closes the
    // connection after it, so the read can see either first: an empty
    // stream is a refusal only if the close that follows it says so. A
    // serving-only process is never fresh, so it says it can't bind now
    // rather than refusing the token (#320 follow-up): a client keeps
    // its credential for a node that can.
    let closed = match &answered {
        Err(lost) => Some(lost.clone()),
        Ok(None) => tokio::time::timeout(Duration::from_secs(3), connection.closed())
            .await
            .ok(),
        Ok(Some(_)) => None,
    };
    assert!(
        matches!(
            &closed,
            Some(quinn::ConnectionError::ApplicationClosed(close))
                if close.reason[..] == b"bind unavailable"[..]
        ),
        "a frontend with no voter took a binding: {answered:?} then {closed:?}\n{}",
        daemon.said()
    );
    let said = daemon.said();
    assert!(
        !said.contains("peer listener"),
        "a frontend was asked for a peer plane: {said}"
    );
    assert!(
        !said.contains("offered a submission again"),
        "a frontend submitted a binding it refused: {said}"
    );
}

/// A request is carried all the way through by the voter in this
/// process, and the caller is answered on the stream it asked on.
///
/// This is the served-request gate, and it is a different claim from
/// the binding above. A `Bind` is answered by the frontend alone; this
/// is answered only if every stage happened: the frontend admitted it
/// and planned a fan-out, the plan resolved to the voter running here
/// and went into its ingress rather than onto a socket, the voter
/// proposed it, the record became durable, the evidence reached the
/// collector under this voter's committed identity and met the
/// committed quorum rule, the command was executed and materialized,
/// and the release was gated and written back.
///
/// The configuration commits one voter, so that quorum is this voter --
/// a real agreement of a real configuration, not a bypass. The next test
/// commits three and shows that one of them is not a quorum, with the
/// same code.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_is_served_end_to_end_by_the_voter_in_this_process() {
    let dir = workspace("served");
    let ca = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Voter);
    genesis_of(&dir, 1, Some(&ca.node_spki));
    let ring = sts_keys(&dir);
    let path = config_only(&dir);

    assert_eq!(run(&path, &["init"]).code, Some(0));
    let daemon = start(&path);
    let caller = Caller::bind(&daemon, &ca, &ring, [0x44; 16]).await;

    let answer = ask(&caller.connection, &caller.put(1, b"k", b"v"))
        .await
        .expect("the daemon never answered the request");
    let decoded = coord_types::wire_v1::decode(&answer).expect("a decodable answer");
    let coord_types::wire_v1::MessageV1::Response(response) = decoded else {
        panic!("the daemon answered a request with something else: {decoded:?}");
    };
    // The answer is about the command the caller asked for, which is
    // the one identity the whole path is keyed by: the collector
    // retained it under this retry key, the voter proposed and executed
    // exactly it, and the release was matched back to the stream that
    // is holding.
    //
    // Its *outcome* is now a real one: the binding established this
    // caller's session as a replicated command, so the Put executes
    // against a session row the cluster agreed on.
    let mut logical = coord_types::logical_v1::LogicalRequest::new(
        coord_types::ids::NamespaceId(REQUEST_NAMESPACE),
        coord_types::logical_v1::CanonicalOperation::Put(coord_types::logical_v1::PutOp {
            key: b"k".to_vec(),
            value: b"v".to_vec(),
            lease: None,
            prev_kv: false,
        }),
    );
    logical.canonicalize();
    assert_eq!(
        response.command_id,
        coord_types::CommandId::derive(&caller.invocation(1), &logical).expect("derivable"),
        "the daemon answered with some other command's result"
    );

    // And it is the result the *replicated* execution produced, decoded
    // here rather than taken on trust: a mutation, with a revision,
    // against a session row this path wrote.
    //
    // Nothing in the test wrote that row. The bind verified the
    // credential, minted an establishment receipt, and submitted a
    // `ConsumeAdmission` command; the voter proposed it, executed it
    // against current replicated policy, and the acknowledgement the
    // caller read was written only after that was durable. The Put
    // afterwards is authorized by the session that command created and
    // by the permission the domain's genesis granted its principal.
    let coord_types::wire_v1::OutcomeV1::Ok { result, revision } = &response.outcome else {
        panic!("the daemon answered with a transport-level error: {response:?}");
    };
    let executed: coord_state::Response =
        postcard::from_bytes(result.as_slice()).expect("the replicated result decodes");
    assert_eq!(
        executed.outcome,
        coord_state::Outcome::Put { prev: None },
        "the first command of an established session executes"
    );
    assert!(
        revision.is_some(),
        "a mutation that executed produced no revision: {response:?}"
    );

    // At startup the api endpoint said what the kernel gave its UDP
    // socket, against what it asked for.
    let said = daemon.said();
    assert!(
        said.lines()
            .any(|line| line.starts_with("api endpoint: udp receive buffer ")
                && line.contains("; send buffer ")),
        "no startup line for the api endpoint's UDP buffers:\n{said}"
    );
}

/// The cost a daemon reports outlives the daemon (task-d45).
///
/// A snapshot printed only at a clean end is the one a killed daemon
/// never prints, and a killed daemon is what a fault run and a stuck
/// node leave behind. With an interval, the last interval's counters
/// are in the log whatever ended the process: here SIGKILL, after it
/// executed the caller's session and three writes.
///
/// The counts are checked for what they must be, not for exact values:
/// every command this voter executed was lowered at least once, every
/// lowering wrote a journal group or a projection commit, and the
/// journal synced at least once per group it appended.
#[tokio::test(flavor = "multi_thread")]
async fn a_killed_daemon_leaves_its_last_intervals_cost_in_its_log() {
    let dir = workspace("cost-on-kill");
    let ca = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Voter);
    genesis_of(&dir, 1, Some(&ca.node_spki));
    let ring = sts_keys(&dir);
    let path = config_only(&dir);
    let mut text = std::fs::read_to_string(&path).expect("read config");
    text.push_str("\n[metrics]\ninterval_seconds = 1\n");
    std::fs::write(&path, text).expect("write config");

    assert_eq!(run(&path, &["init"]).code, Some(0));
    let mut daemon = start(&path);
    let caller = Caller::bind(&daemon, &ca, &ring, [0x46; 16]).await;
    for sequence in 1..=3u64 {
        ask(&caller.connection, &caller.put(sequence, b"k", b"v"))
            .await
            .expect("the daemon answered the write");
    }
    // An interval snapshot after the work: the first one of a run has
    // no interval behind it, so this waits for one that has.
    let executed = |line: &str| -> Option<u64> {
        let snapshot: serde_json::Value =
            serde_json::from_str(line.strip_prefix("metrics ")?).ok()?;
        let cost = &snapshot["cost"]["Observed"];
        cost["recent"]["Observed"].is_object().then_some(())?;
        cost["executed"].as_u64()
    };
    assert!(
        daemon.waits_until(10, |said| said.lines().filter_map(executed).any(|n| n >= 4)),
        "no interval snapshot counted the session and the three writes:\n{}",
        daemon.said()
    );

    // SIGKILL: nothing at the end of the run is printed.
    daemon.child.kill().expect("killed");
    daemon.child.wait().expect("reaped");
    std::thread::sleep(Duration::from_millis(200));
    let said = daemon.said();
    assert!(
        !said.contains("the api plane ended"),
        "the daemon ended cleanly, so this is not a killed daemon's log"
    );
    let last = said
        .lines()
        .rfind(|line| line.starts_with("metrics "))
        .expect("a snapshot was printed before the kill");
    let snapshot: serde_json::Value =
        serde_json::from_str(last.strip_prefix("metrics ").expect("prefixed")).expect("json");
    let cost = &snapshot["cost"]["Observed"];
    let count = |field: &str| {
        cost[field]
            .as_u64()
            .unwrap_or_else(|| panic!("{field}: {last}"))
    };
    assert!(count("executed") >= 4, "{last}");
    assert!(count("lowerings") >= count("executed"), "{last}");
    assert!(
        count("lowerings") <= count("journal_appends") + count("projection_commits"),
        "a lowering was counted that wrote nothing: {last}"
    );
    let syncs = cost["journal_syncs"]["Observed"]
        .as_u64()
        .unwrap_or_else(|| panic!("the raft-engine journal counts its syncs: {last}"));
    assert!(syncs >= count("journal_appends"), "{last}");
    assert!(
        cost["recent"]["Observed"].is_object(),
        "an interval snapshot carries its interval: {last}"
    );
    assert!(
        cost["busy"]["secs"].as_u64().is_some() && cost["uptime"]["secs"].as_u64().is_some(),
        "{last}"
    );
}

/// The same invocation is answered the same way after a restart.
///
/// The daemon stops, the process that held the collector's retained
/// results and every in-memory command goes with it, and the next
/// process comes up on the store the first one left: it recovers, it
/// serves, and the same invocation gets the same answer.
///
/// This is the retry-resolution path, not a re-execution of the same
/// request. The command executed in the first process and left a
/// retained record keyed by this invocation; the second process cannot
/// tell from its empty command table that it has seen the command, so
/// it re-proposes it -- and the applier answers from the record rather
/// than executing anything, at the position the command already has.
/// The caller gets the same command identity and the same result.
///
/// The restart is ordinary: the process is stopped and started again.
/// That is integration evidence and not a durability qualification --
/// what a torn write or a lost fsync does is task-j05's, and this says
/// nothing about it.
#[tokio::test(flavor = "multi_thread")]
async fn the_same_invocation_is_answered_the_same_way_after_a_restart() {
    let dir = workspace("retry");
    let ca = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Voter);
    genesis_of(&dir, 1, Some(&ca.node_spki));
    let ring = sts_keys(&dir);
    let path = config_only(&dir);
    assert_eq!(run(&path, &["init"]).code, Some(0));

    let first = {
        let daemon = start(&path);
        let caller = Caller::bind(&daemon, &ca, &ring, [0x44; 16]).await;
        let answer = ask(&caller.connection, &caller.put(1, b"k", b"v"))
            .await
            .expect("the daemon answered the request");
        response_of(&answer)
    };

    // A different process, the same store, and the same invocation. The
    // collector that retained this result in memory is gone with the
    // process that held it; what answers now is the record the command
    // left behind.
    let daemon = start(&path);
    leads_again(&daemon);
    let caller = Caller::bind(&daemon, &ca, &ring, [0x44; 16]).await;
    let answer = ask(&caller.connection, &caller.put(1, b"k", b"v"))
        .await
        .unwrap_or_else(|| panic!("the daemon answered the retry\n{}", daemon.said()));
    let again = response_of(&answer);

    assert_eq!(
        again.command_id, first.command_id,
        "the same invocation became a different command after a restart"
    );
    assert_eq!(
        again.outcome, first.outcome,
        "the same invocation was answered differently by the next process"
    );
}

/// A new session's first read is answered while the group that created
/// the session waits for the projection to commit it (#281).
///
/// A read is served over the projection's snapshot with the journaled
/// groups still in flight laid over it, and doesn't ask for a commit. Its
/// output is reauthorized on the way out. That barrier read the committed
/// snapshot, so a session created in a group held for a larger commit was
/// one the node had never seen, and its read was answered pending. Here
/// the hold outlasts the test. A session's record can still reach the
/// commit first (the settle of a half-established entry asks for one), so
/// five sessions each read once, and every read has to be answered.
#[tokio::test(flavor = "multi_thread")]
async fn a_new_sessions_first_read_is_answered_while_the_projection_holds_its_commit() {
    let dir = workspace("read-held-commit");
    let ca = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Voter);
    genesis_of(&dir, 1, Some(&ca.node_spki));
    let ring = sts_keys(&dir);
    let path = config_only(&dir);
    let text = std::fs::read_to_string(&path).expect("the config was written");
    let journal = "[journal]\nroot = \"journal\"\nshards = 1\n";
    assert!(text.contains(journal), "the config's journal section moved");
    std::fs::write(
        &path,
        text.replace(
            journal,
            &format!(
                "{journal}profile = \"journaled-replay-v1\"\n\
                 projection_commit_records = 1000000\n\
                 projection_commit_ms = 600000\n"
            ),
        ),
    )
    .expect("the config was rewritten");
    assert_eq!(run(&path, &["init"]).code, Some(0));

    let daemon = start(&path);
    for session in 0x47..0x4c {
        let caller = Caller::bind(&daemon, &ca, &ring, [session; 16]).await;
        let answer = ask(&caller.connection, &caller.range(1, b"k"))
            .await
            .unwrap_or_else(|| panic!("the daemon answered the read\n{}", daemon.said()));
        let outcome = response_of(&answer).outcome;
        assert!(
            matches!(outcome, coord_types::wire_v1::OutcomeV1::Ok { .. }),
            "session {session:#x}'s first read was answered {outcome:?}:\n{}",
            daemon.said()
        );
    }
}

/// A read retried after a restart is answered with its retained result,
/// not refused.
///
/// A read's output is gated on the request's namespace and keys, which
/// the frontend records when its dispatcher accepts a live request. A
/// retry answered from the durable record never reaches the dispatcher,
/// and the process that recorded them is gone -- so without recording
/// them from the retry itself, every read-bearing retry after a restart
/// was answered as not admitted while the session and its permissions
/// were unchanged.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_retried_after_a_restart_gets_its_retained_result() {
    let dir = workspace("read-retry");
    let ca = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Voter);
    genesis_of(&dir, 1, Some(&ca.node_spki));
    let ring = sts_keys(&dir);
    let path = config_only(&dir);
    assert_eq!(run(&path, &["init"]).code, Some(0));

    let first = {
        let daemon = start(&path);
        let caller = Caller::bind(&daemon, &ca, &ring, [0x46; 16]).await;
        ask(&caller.connection, &caller.put(1, b"k", b"v"))
            .await
            .expect("the daemon answered the write");
        let answer = ask(&caller.connection, &caller.range(2, b"k"))
            .await
            .expect("the daemon answered the read");
        response_of(&answer)
    };
    let coord_types::wire_v1::OutcomeV1::Ok { result, .. } = &first.outcome else {
        panic!("the read was not answered with a result: {first:?}");
    };
    let read: coord_state::Response =
        postcard::from_bytes(result.as_slice()).expect("the read's result decodes");
    assert!(
        !matches!(read.outcome, coord_state::Outcome::ErrPermissionDenied),
        "the read itself was denied, so this is not the case under test: {read:?}"
    );

    let daemon = start(&path);
    leads_again(&daemon);
    let caller = Caller::bind(&daemon, &ca, &ring, [0x46; 16]).await;
    let answer = ask(&caller.connection, &caller.range(2, b"k"))
        .await
        .unwrap_or_else(|| panic!("the daemon answered the retry\n{}", daemon.said()));
    let again = response_of(&answer);
    assert_eq!(again.command_id, first.command_id);
    assert_eq!(
        again.outcome, first.outcome,
        "a read retried after a restart was not given its retained result"
    );
}

/// A follower cut off from the domain answers a retry or a resolve of a
/// read it executed only past a cut (#312 finding 1, task-d145).
///
/// Its policy stays fresh for the allowance after its leader last
/// confirmed it, and a revocation the domain completed in that time is
/// not in it. A live result answered then is within the stated bound;
/// one retained from the past is not, since the caller asked after the
/// revocation. So a frame naming a past invocation waits for an answer
/// to a freshness ask sent after it arrived. Cut off, none comes, and
/// once the allowance from its arrival has run the follower answers as
/// a stale voter does: nothing of the result.
#[tokio::test(flavor = "multi_thread")]
async fn a_cut_off_follower_answers_a_retry_only_past_a_cut() {
    let dir = workspace("retry-cut");
    let cluster = three_voters(&dir);
    for config in &cluster.configs {
        assert_eq!(run(config, &["init"]).code, Some(0));
    }
    let mut running: Vec<Running> = cluster.configs.iter().map(|c| start(c)).collect();
    for node in &running {
        assert!(
            node.waits_to_say("voters submittable=2 of 2"),
            "{}",
            node.said()
        );
    }
    assert!(
        running[0].waits_to_say("this voter leads ballot 0"),
        "voter 1 does not lead the genesis ballot:\n{}",
        running[0].said()
    );
    let caller = Caller::bind(&running[1], &cluster.ca, &cluster.ring, [0x51; 16]).await;
    ask(&caller.connection, &caller.put(1, b"k", b"v"))
        .await
        .expect("the follower answered the write");
    // What this put produced is the value it replaced, which only a
    // caller the policy lets read `k` may have. A plain put's result
    // discloses nothing the gate protects, and a read is the leader's to
    // serve.
    let read = caller.put_returning_previous(2, b"k", b"w");
    let first = response_of(
        &ask(&caller.connection, &read)
            .await
            .expect("the follower answered the put"),
    );
    assert!(
        matches!(first.outcome, coord_types::wire_v1::OutcomeV1::Ok { .. }),
        "the put was answered {first:?}"
    );
    let resolve =
        coord_types::wire_v1::MessageV1::ResolveRequest(coord_types::wire_v1::ResolveRequestV1 {
            retry_key: caller.invocation(2),
            command_id: first.command_id,
        })
        .encode()
        .expect("bounded");

    // The others go away. The follower's policy is still fresh by the
    // allowance: what it last said of it is that.
    let follower = running.remove(1);
    drop(running);
    assert!(
        policy_fresh(&follower.said()),
        "the follower turned stale before it was asked, so this is not the case under test\n{}",
        follower.said()
    );
    let asked = std::time::Instant::now();
    let (retry, resolved) = tokio::join!(
        ask(&caller.connection, &read),
        ask(&caller.connection, &resolve)
    );
    let took = asked.elapsed();
    for (what, answer) in [("retry", retry), ("resolve", resolved)] {
        let answer = response_of(
            &answer.unwrap_or_else(|| panic!("the {what} was not answered\n{}", follower.said())),
        );
        assert_eq!(answer.command_id, first.command_id);
        assert!(
            !matches!(answer.outcome, coord_types::wire_v1::OutcomeV1::Ok { .. }),
            "a cut-off follower answered a {what} with the result after {took:?}: {answer:?}\n{}",
            follower.said()
        );
    }
}

/// Open watch `watch_id` on `key` from revision `start`, on a stream of its
/// own, and return that stream.
async fn open_watch(
    connection: &quinn::Connection,
    watch_id: u64,
    key: &[u8],
    start: u64,
    progress_notify: bool,
) -> quinn::RecvStream {
    let open = coord_types::wire_v1::MessageV1::WatchOpen(coord_types::wire_v1::WatchOpenV1 {
        watch_id,
        namespace: coord_types::ids::NamespaceId(REQUEST_NAMESPACE),
        key: coord_types::wire_v1::BoundedBytes::new(key.to_vec()).expect("bounded"),
        range_end: None,
        start_revision: Some(coord_types::ids::KvRevision::new(start).expect("nonzero")),
        prev_kv: false,
        progress_notify,
    })
    .encode()
    .expect("bounded");
    let (mut send, recv) = connection.open_bi().await.expect("a stream for the watch");
    send.write_all(&open).await.expect("the open is written");
    send.finish().expect("the open is complete");
    recv
}

/// A client that stops a watch's stream on a quiet domain has the watch
/// forgotten: nothing is written that could fail, so it would stay for as
/// long as its connection does, and with it its stream. More watches than
/// a connection may have streams, one after the other, then wouldn't be
/// opened (#473 review).
#[tokio::test(flavor = "multi_thread")]
async fn watches_stopped_on_a_quiet_domain_are_forgotten() {
    let watches = 3 * u64::from(coord_transport::LaneLimits::UNARY.max_bidi_streams);
    let dir = workspace("quiet-watches");
    let ca = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Voter);
    genesis_of(&dir, 1, Some(&ca.node_spki));
    let ring = sts_keys(&dir);
    let path = config_only(&dir);
    assert_eq!(run(&path, &["init"]).code, Some(0));
    let daemon = start(&path);
    let caller = Caller::bind(&daemon, &ca, &ring, [0x79; 16]).await;
    ask(&caller.connection, &caller.put(1, b"w", b"v"))
        .await
        .expect("the daemon answered the write");

    for watch_id in 1..=watches {
        // From a revision that never comes, so with no progress to report.
        let mut recv = tokio::time::timeout(
            Duration::from_secs(5),
            open_watch(&caller.connection, watch_id, b"w", 1000, true),
        )
        .await
        .unwrap_or_else(|_| panic!("no stream for watch {watch_id} of {watches}"));
        let sent = tokio::time::timeout(Duration::from_millis(10), recv.read(&mut [0; 1])).await;
        assert!(sent.is_err(), "a quiet watch was sent {sent:?}");
        recv.stop(0u32.into()).expect("stopped");
    }
}

/// A watch opened on a cut-off follower replays nothing of its history
/// until a cut (#312 finding 1, task-d145).
///
/// History below the frontier was produced before the caller asked, as
/// a retained result was, so a revocation the domain completed before
/// then must be in this voter's policy first. Cut off, no cut comes, and
/// once the allowance from the open has run the watch is pumped as a
/// stale voter pumps one: closed, with nothing of the value.
#[tokio::test(flavor = "multi_thread")]
async fn a_cut_off_follower_replays_a_watch_only_past_a_cut() {
    let dir = workspace("watch-cut");
    let cluster = three_voters(&dir);
    for config in &cluster.configs {
        assert_eq!(run(config, &["init"]).code, Some(0));
    }
    let mut running: Vec<Running> = cluster.configs.iter().map(|c| start(c)).collect();
    for node in &running {
        assert!(
            node.waits_to_say("voters submittable=2 of 2"),
            "{}",
            node.said()
        );
    }
    let caller = Caller::bind(&running[1], &cluster.ca, &cluster.ring, [0x52; 16]).await;
    ask(&caller.connection, &caller.put(1, b"w", b"history"))
        .await
        .expect("the follower answered the write");
    // A second revision, so a watch can start above 1 and still have
    // history to replay.
    ask(&caller.connection, &caller.put(2, b"x", b"later"))
        .await
        .expect("the follower answered the second write");
    // The follower may answer a write before it has applied it, and a
    // watch from a revision it hasn't applied is live, not history. So
    // wait for it to deliver the second write, on a watch of its own.
    let mut recv = open_watch(&caller.connection, 8, b"x", 2, false).await;
    let delivered = tokio::time::timeout(Duration::from_secs(30), async {
        let mut reader = coord_types::wire_v1::FrameReader::new();
        let mut buf = [0u8; 4096];
        while let Ok(Some(n)) = recv.read(&mut buf).await {
            reader.push(&buf[..n]).expect("within the reader bound");
            if let Some(frame) = reader.next_frame().expect("a frame") {
                return Some(
                    coord_types::wire_v1::decode(&frame).expect("a decodable watch frame"),
                );
            }
        }
        None
    })
    .await;
    assert!(
        matches!(
            &delivered,
            Ok(Some(coord_types::wire_v1::MessageV1::WatchEvents(events)))
                if events.revision.get() == 2
        ),
        "the second write was delivered as {delivered:?}\n{}",
        running[1].said()
    );
    drop(recv);

    let follower = running.remove(1);
    drop(running);
    assert!(
        policy_fresh(&follower.said()),
        "the follower turned stale before it was asked, so this is not the case under test\n{}",
        follower.said()
    );
    // Four watches at once, all opened while the policy is fresh: the
    // written key's history, a key nothing matches (with progress asked
    // for and without), and that key from revision 2, which is still
    // history. Each must end with
    // one source-lost close naming where it resumes, and nothing else,
    // whether or not anything it matches happened (Astra on #418).
    // (watch id, key, start revision, progress, resume point named)
    type Case = (u64, &'static [u8], u64, bool, Option<u64>);
    let cases: [Case; 4] = [
        (9, b"w", 1, false, Some(0)),
        (10, b"absent", 1, true, Some(0)),
        (11, b"absent", 1, false, Some(0)),
        (12, b"absent", 2, false, Some(1)),
    ];
    let watches = cases.map(|(watch_id, key, start, progress, resume)| {
        let connection = caller.connection.clone();
        async move {
            let mut recv = open_watch(&connection, watch_id, key, start, progress).await;
            // Everything the stream carries until the follower ends it,
            // within the allowance and then some.
            let mut reader = coord_types::wire_v1::FrameReader::new();
            let mut frames = Vec::new();
            let ended = tokio::time::timeout(Duration::from_secs(15), async {
                let mut buf = [0u8; 4096];
                while let Ok(Some(n)) = recv.read(&mut buf).await {
                    reader.push(&buf[..n]).expect("within the reader bound");
                    while let Some(frame) = reader.next_frame().expect("a frame") {
                        frames.push(frame);
                    }
                }
            })
            .await
            .is_ok();
            (watch_id, resume, ended, frames)
        }
    });
    let watches = watches.map(tokio::spawn);
    // A fifth, cancelled by its caller while it waits: the cancel is
    // answered `Cancelled` on its own stream, and the watch's stream
    // ends with nothing on it, not a source-lost close for a
    // subscription the caller already ended (Astra on #418).
    let mut recv = open_watch(&caller.connection, 13, b"w", 1, false).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let cancel = coord_types::wire_v1::MessageV1::WatchClose(coord_types::wire_v1::WatchCloseV1 {
        watch_id: 13,
        reason: coord_types::wire_v1::WatchCloseReasonV1::Cancelled,
        last_complete_revision: None,
    })
    .encode()
    .expect("bounded");
    let acknowledged = ask(&caller.connection, &cancel)
        .await
        .unwrap_or_else(|| panic!("the cancel was not answered\n{}", follower.said()));
    assert!(
        matches!(
            coord_types::wire_v1::decode(&acknowledged),
            Ok(coord_types::wire_v1::MessageV1::WatchClose(close))
                if close.watch_id == 13
                    && close.reason == coord_types::wire_v1::WatchCloseReasonV1::Cancelled
        ),
        "the cancel was answered {acknowledged:?}"
    );
    let mut carried = Vec::new();
    let ended = tokio::time::timeout(Duration::from_secs(15), async {
        let mut buf = [0u8; 4096];
        while let Ok(Some(n)) = recv.read(&mut buf).await {
            carried.extend_from_slice(&buf[..n]);
        }
    })
    .await
    .is_ok();
    assert!(
        ended && carried.is_empty(),
        "the cancelled watch's stream ended={ended} carrying {} bytes\n{}",
        carried.len(),
        follower.said()
    );
    for watch in watches {
        let (watch_id, resume, ended, frames) = watch.await.expect("the watch's task");
        assert!(
            ended,
            "watch {watch_id}'s stream did not end within the bound: {frames:?}\n{}",
            follower.said()
        );
        let decoded: Vec<_> = frames
            .iter()
            .map(|frame| coord_types::wire_v1::decode(frame).expect("a decodable watch frame"))
            .collect();
        match decoded.as_slice() {
            [coord_types::wire_v1::MessageV1::WatchClose(close)] => {
                assert_eq!(close.watch_id, watch_id);
                assert_eq!(
                    close.reason,
                    coord_types::wire_v1::WatchCloseReasonV1::SourceLost
                );
                assert_eq!(
                    close.last_complete_revision.map(|r| r.get()),
                    resume,
                    "watch {watch_id} names another resume point"
                );
            }
            other => panic!(
                "watch {watch_id} got {other:?}, not one source-lost close\n{}",
                follower.said()
            ),
        }
    }
}

/// A session that only reads keeps being served past its window.
///
/// A read the leader serves without ordering it records nothing and so
/// retires nothing; only an ordered command moves the session's floor.
/// A session that read through the leader alone walked its sequence out
/// of its 1024-wide window and was then refused everything, ordered
/// requests included (task-d50). Past half the window the leader now
/// leaves the read to the ordered path, which retires behind it.
#[tokio::test(flavor = "multi_thread")]
async fn a_session_that_only_reads_is_served_past_its_window() {
    let dir = workspace("read-window");
    let ca = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Voter);
    genesis_of(&dir, 1, Some(&ca.node_spki));
    let ring = sts_keys(&dir);
    let path = config_only(&dir);
    assert_eq!(run(&path, &["init"]).code, Some(0));
    let daemon = start(&path);
    let caller = Caller::bind(&daemon, &ca, &ring, [0x47; 16]).await;
    ask(&caller.connection, &caller.put(1, b"k", b"v"))
        .await
        .expect("the daemon answered the write");
    for sequence in 2..=2600u64 {
        let answer = ask(
            &caller.connection,
            &caller.range_acking(sequence, b"k", sequence - 1),
        )
        .await
        .unwrap_or_else(|| panic!("read {sequence} was not answered\n{}", daemon.said()));
        let response = response_of(&answer);
        let coord_types::wire_v1::OutcomeV1::Ok { result, .. } = &response.outcome else {
            panic!("read {sequence} was not answered with a result: {response:?}");
        };
        let read: coord_state::Response =
            postcard::from_bytes(result.as_slice()).expect("the read's result decodes");
        assert!(
            matches!(read.outcome, coord_state::Outcome::Range { .. }),
            "read {sequence} was answered {read:?}"
        );
    }
}

/// A restarted replica comes back owing what it already owed.
///
/// The consensus machine is wired from the durable record -- the
/// commands it holds, their payloads, what it has executed -- and not
/// from an empty table. A replica that came back blank would have
/// forgotten proposals it had voted on, and would be free to vote
/// differently on them.
///
/// The record it reads is the authoritative one. On this profile the
/// journal is the record and the projection may lag it, so a summary
/// built from the projection alone can omit an obligation that is
/// already durable; the persistence seam offers only the authoritative
/// cut, so there is no second source to pick by mistake. That the cut
/// and the projection genuinely differ while materialization lags is
/// `coord-storage`'s own test; what this holds is that the daemon uses
/// it.
#[tokio::test(flavor = "multi_thread")]
async fn a_restarted_replica_recovers_what_it_already_owed() {
    let dir = workspace("recover");
    let ca = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Voter);
    genesis_of(&dir, 1, Some(&ca.node_spki));
    let ring = sts_keys(&dir);
    let path = config_only(&dir);
    assert_eq!(run(&path, &["init"]).code, Some(0));

    // A fresh store owes nothing, and says so.
    {
        let daemon = start(&path);
        let caller = Caller::bind(&daemon, &ca, &ring, [0x44; 16]).await;
        ask(&caller.connection, &caller.put(1, b"k", b"v"))
            .await
            .expect("the daemon answered the request");
    }

    let report = start_and_report(&path);
    let line = report
        .lines()
        .find(|l| l.starts_with("recovered "))
        .unwrap_or_else(|| panic!("the daemon said nothing about what it recovered:\n{report}"));
    let field = |name: &str| -> u64 {
        line.split_whitespace()
            .find_map(|f| f.strip_prefix(&format!("{name}=")))
            .unwrap_or_else(|| panic!("no {name} in {line:?}"))
            .parse()
            .unwrap_or_else(|_| panic!("{name} is not a number in {line:?}"))
    };
    assert!(
        field("records") >= 1,
        "no command survived the restart: {line}"
    );
    assert!(field("payloads") >= 1, "no payload survived: {line}");
    assert!(
        field("frontier") >= 1,
        "the recovered summary says nothing has executed: {line}"
    );
    assert!(
        field("position") >= 1,
        "the next command would take a position already taken: {line}"
    );
    // Both commands wrote an executed identity: the establishment this
    // caller's binding submitted, and the request it made afterwards.
    // A refusal would take its position without writing one, so this is
    // what says the work was executed rather than merely ordered.
    assert!(
        field("executed") >= 1,
        "nothing that executed survived the restart: {line}"
    );
}

/// A voter that cannot say where its peers are does not come up.
///
/// Addresses are not committed configuration -- the manifest says who
/// the voters are and what key each proves with, and deliberately not
/// where any of them is. They come from a catalog a committed voter
/// attested, and a voter that has peers and no usable catalog would
/// serve requests it could never establish: from outside that looks
/// like a slow cluster rather than a misconfigured node.
///
/// The catalog is an address book and nothing more. It cannot introduce
/// a voter or re-incarnate one, and whoever answers at an address still
/// has to prove from its certificate that it is the voter the committed
/// configuration names.
#[test]
fn a_voter_that_cannot_find_its_peers_refuses_to_start() {
    let dir = workspace("peers");
    // The fixture `config` writes, kept at hand: the node's genesis is
    // pinned at `init`, so its catalog is restored below under the same
    // credentials rather than a re-issued key and a rewritten manifest,
    // which would be another genesis.
    let ca = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Voter);
    genesis(&dir, Some(&ca.node_spki));
    endpoints(&dir, &ca, 3, &[]);
    let _ = sts_keys(&dir);
    let path = config_only(&dir);
    assert_eq!(run(&path, &["init"]).code, Some(0));
    let catalog = dir.join("endpoints.bin");

    // Named and missing.
    std::fs::remove_file(&catalog).expect("remove");
    let refused = run(&path, &[]);
    assert_eq!(refused.code, Some(2), "{}{}", refused.out, refused.err);
    assert!(
        refused.err.contains("cannot read the endpoint catalog"),
        "the refusal did not say what was missing: {}",
        refused.err
    );
    assert!(
        !refused.out.contains("listening"),
        "a voter that cannot reach its peers bound a listener anyway: {}",
        refused.out
    );

    // Present and not attested by a voter of this domain.
    let stranger = Ca::new();
    let (certificate, key) = stranger.issue(
        SERVER_NAME,
        CLUSTER,
        1,
        coord_types::wire_v1::PeerRole::Voter,
    );
    let _ = certificate;
    let mut theirs = stranger;
    theirs.node_key = key.serialize_der();
    endpoints(&dir, &theirs, 3, &[]);
    let refused = run(&path, &[]);
    assert_eq!(refused.code, Some(2), "{}{}", refused.out, refused.err);
    assert!(
        refused.err.contains("not this domain's committed voters'"),
        "an unattested catalog was accepted: {}",
        refused.err
    );

    // Not named at all, with peers to reach.
    endpoints(&dir, &ca, 3, &[]);
    let text = std::fs::read_to_string(&path).expect("read");
    std::fs::write(
        &path,
        text.lines()
            .filter(|l| !l.starts_with("cluster_endpoints"))
            .collect::<Vec<_>>()
            .join("\n"),
    )
    .expect("write");
    let refused = run(&path, &[]);
    assert_eq!(refused.code, Some(2), "{}{}", refused.out, refused.err);
    assert!(
        refused.err.contains("names no cluster_endpoints"),
        "a voter with peers started without an address for any of them: {}",
        refused.err
    );

    // And with the catalog back, it starts and says what it found.
    std::fs::write(&path, text).expect("restore");
    let report = start_and_report(&path);
    assert!(
        report.contains("peers reachable=2 of 2"),
        "the daemon did not report the peers it resolved:\n{report}"
    );
}

/// A process that cannot verify a caller does not come up saying it can.
///
/// A JWKS that is valid JSON and holds no key this build can verify with
/// refuses every caller. A daemon that treated "the file parsed" as "the
/// verifier is configured" would bind its listeners, report itself live,
/// and reject every connection -- which from outside is indistinguishable
/// from a client problem, and is the most expensive kind of
/// misconfiguration to find.
#[test]
fn a_frontend_that_cannot_verify_a_caller_refuses_to_start() {
    let dir = workspace("nokeys");
    let path = config(&dir);
    assert_eq!(run(&path, &["init"]).code, Some(0));

    // Valid JSON, a well-formed key set, and not one key in it.
    std::fs::write(
        dir.join("sts-jwks.json"),
        serde_json::to_vec(&serde_json::json!({ "keys": [] })).expect("jwks"),
    )
    .expect("write");
    let refused = run(&path, &[]);
    assert_eq!(refused.code, Some(2), "{}{}", refused.out, refused.err);
    assert!(
        refused.err.contains("verify a caller"),
        "the refusal did not say what was unusable: {}",
        refused.err
    );
    // And it stopped before it bound anything: a listener that came up
    // is a listener something could connect to.
    assert!(
        !refused.out.contains("listening"),
        "a daemon that could verify nobody bound a listener anyway: {}",
        refused.out
    );

    // A key with a `kid` but no usable public point is no better, and
    // fails for the same reason rather than by parsing differently.
    std::fs::write(
        dir.join("sts-jwks.json"),
        serde_json::to_vec(&serde_json::json!({
            "keys": [{ "kid": "one", "kty": "EC", "crv": "P-256" }]
        }))
        .expect("jwks"),
    )
    .expect("write");
    let refused = run(&path, &[]);
    assert_eq!(refused.code, Some(2), "{}{}", refused.out, refused.err);
    assert!(refused.err.contains("verify a caller"), "{}", refused.err);
}

/// The response a frame carries.
fn response_of(frame: &coord_types::wire_v1::Frame) -> coord_types::wire_v1::ResponseV1 {
    match coord_types::wire_v1::decode(frame).expect("a decodable answer") {
        coord_types::wire_v1::MessageV1::Response(r) => r,
        other => panic!("the daemon answered a request with something else: {other:?}"),
    }
}

/// A binding the daemon refuses establishes nothing.
///
/// The credential is well formed and signed -- by a key this cluster
/// does not trust. The daemon refuses the binding and closes the
/// connection, and no `ConsumeAdmission` is submitted: a caller whose
/// credential does not verify cannot cause a session to exist, which a
/// later *valid* binding of the same session shows by creating it.
#[tokio::test(flavor = "multi_thread")]
async fn a_binding_the_daemon_refuses_establishes_nothing() {
    let dir = workspace("refused");
    let ca = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Voter);
    genesis_of(&dir, 1, Some(&ca.node_spki));
    let ring = sts_keys(&dir);
    let path = config_only(&dir);

    assert_eq!(run(&path, &["init"]).code, Some(0));
    let daemon = start(&path);

    // Another signing key entirely: the same claims, an untrusted
    // signature.
    let stranger = {
        let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).expect("key");
        coord_sts::KeyRing::new(
            coord_sts::SigningKey::from_pkcs8_der("stranger-1", &key.serialize_der())
                .expect("signing key"),
        )
    };
    let (_endpoint, connection, _control, _control_recv) = Caller::negotiated(&daemon, &ca).await;
    let token = service_token(&stranger, [0x44; 16]);
    let (mut send, mut recv) = connection.open_bi().await.expect("bind stream");
    send.write_all(&coord_session::bind_frame(token.as_bytes()).expect("bind frame"))
        .await
        .expect("written");
    send.finish().expect("finished");
    // A refused binding is a statement about the connection, not about
    // this stream: the daemon closes the peer rather than answering.
    // Which of the two the caller sees first is a race between the
    // close and the stream ending -- both are the refusal, and what
    // must never arrive is an acknowledgement.
    let mut buf = [0u8; 4096];
    let read = tokio::time::timeout(Duration::from_secs(20), recv.read(&mut buf))
        .await
        .expect("the daemon decided within the bound");
    match read {
        Ok(None) => {}
        Err(quinn::ReadError::ConnectionLost(quinn::ConnectionError::ApplicationClosed(close))) => {
            assert_eq!(close.error_code.into_inner(), 2, "{close:?}")
        }
        other => panic!("the daemon answered a binding it could not verify: {other:?}"),
    }

    // The session the refused credential named does not exist: a valid
    // credential for it is still the one that creates it, and a caller
    // whose first command executes proves the row is there.
    let caller = Caller::bind(&daemon, &ca, &ring, [0x44; 16]).await;
    let answer = ask(&caller.connection, &caller.put(1, b"k", b"v"))
        .await
        .unwrap_or_else(|| panic!("the daemon answered the request\n{}", daemon.said()));
    let coord_types::wire_v1::OutcomeV1::Ok { result, .. } = &response_of(&answer).outcome else {
        panic!("a transport-level error");
    };
    let executed: coord_state::Response =
        postcard::from_bytes(result.as_slice()).expect("the replicated result decodes");
    assert_eq!(executed.outcome, coord_state::Outcome::Put { prev: None });
}

/// One voter in this process is one voter, not a quorum.
///
/// The same code, the same local route -- and three committed voters
/// instead of one. The caller presents a credential this node verifies
/// perfectly well, so the frontend mints its establishment receipt and
/// submits the command; the frame reaches this node's voter without a
/// network hop, the voter proposes it, and the collector counts exactly
/// one contribution: its own. Nothing is released, because nothing has
/// agreed, and the binding is not acknowledged.
///
/// That the *binding* is what hangs here is the point of task-j09: a
/// verified credential says who was authenticated, and the session it
/// names exists only once the cluster has agreed to create it. A
/// frontend that acknowledged the binding on its own verification, or a
/// co-located voter that pre-counted itself, would answer this caller.
#[tokio::test(flavor = "multi_thread")]
async fn one_co_located_voter_is_not_a_quorum() {
    let dir = workspace("noquorum");
    let ca = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Voter);
    genesis_of(&dir, 3, Some(&ca.node_spki));
    endpoints(&dir, &ca, 3, &[]);
    let ring = sts_keys(&dir);
    let path = config_only(&dir);

    assert_eq!(run(&path, &["init"]).code, Some(0));
    let daemon = start(&path);
    let (_endpoint, connection, _control, _control_recv) = Caller::negotiated(&daemon, &ca).await;

    let token = service_token(&ring, [0x44; 16]);
    let (mut send, mut recv) = connection.open_bi().await.expect("bind stream");
    send.write_all(&coord_session::bind_frame(token.as_bytes()).expect("bind frame"))
        .await
        .expect("written");
    send.finish().expect("finished");

    // Not acknowledged. Held, the caller waits on evidence from two
    // voters that are not running, which is the correct thing for it to
    // be waiting on. Or refused at the door: a voter whose leader has
    // not confirmed its freshness answers nothing from its policy (#312,
    // #320), and this one, alone of three, has no leader to ask, so it
    // says it can't bind now. A refusal ends the bind stream unanswered
    // and closes the connection after it, so the read can see either
    // first.
    let mut buf = [0u8; 4096];
    let early = tokio::time::timeout(Duration::from_secs(3), recv.read(&mut buf)).await;
    let bind_unavailable = |closed: &quinn::ConnectionError| {
        matches!(
            closed,
            quinn::ConnectionError::ApplicationClosed(close)
                if close.reason[..] == b"bind unavailable"[..]
        )
    };
    let refused = match &early {
        Ok(Err(quinn::ReadError::ConnectionLost(closed))) => bind_unavailable(closed),
        Ok(Ok(None)) => tokio::time::timeout(Duration::from_secs(3), connection.closed())
            .await
            .is_ok_and(|closed| bind_unavailable(&closed)),
        _ => false,
    };
    assert!(
        early.is_err() || refused,
        "one voter established a session for a quorum of three: {early:?}"
    );
}

/// A certificate's SubjectPublicKeyInfo, as the binder reads it.
fn spki_of(der: &[u8]) -> Vec<u8> {
    use x509_parser::prelude::FromDer;
    let (_, x509) =
        x509_parser::certificate::X509Certificate::from_der(der).expect("a parseable certificate");
    x509.public_key().raw.to_vec()
}

/// Genesis commits to a voter's key, not merely to its name, and a node
/// holding some other key finds out at startup.
///
/// Without this it starts perfectly well -- nothing it does alone checks
/// the key -- and is then refused by every peer it meets, which looks
/// like a network problem. It is this node's own problem, it is knowable
/// before anything is served, and the peers are right to refuse it.
#[test]
fn a_voter_whose_key_the_configuration_does_not_commit_to_stops_at_startup() {
    let dir = workspace("wrongkey");
    let ca = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Voter);
    let _ = sts_keys(&dir);
    // The manifest names this node as a voter and commits to some other
    // key.
    genesis(&dir, None);
    let path = config_only(&dir);

    let refused = run(&path, &["--check"]);
    assert_eq!(refused.code, Some(2), "{}{}", refused.out, refused.err);
    assert!(
        refused.err.contains("different key"),
        "the refusal did not name the mismatch: {}",
        refused.err
    );
    assert!(
        !dir.join("state").exists() && !dir.join("journal").exists(),
        "a node with an uncommitted key opened durable storage"
    );

    // The same node, with the manifest committing to the key it holds.
    genesis(&dir, Some(&ca.node_spki));
    let accepted = run(&path, &["--check"]);
    assert_eq!(accepted.code, Some(0), "{}{}", accepted.out, accepted.err);
}

/// A free loopback UDP port.
///
/// Bound, read and released: a test has to know the address before the
/// daemon exists, because the endpoint catalog names it and a voter
/// reads that before it binds anything. The window between here and the
/// daemon's own bind is the standard cost of naming a port in advance.
///
/// The port is chosen below the kernel's ephemeral range rather than
/// taken from it. Every test in this file runs in its own process, and
/// the ones that bind `:0` -- a client endpoint, a daemon told to pick
/// its own address -- are handed ephemeral ports; asking the kernel for
/// one here too meant a port released by this test could be the next
/// one the kernel gave a neighbour, and the daemon then found its named
/// address taken.
///
/// Below that range, each process owns a slice of 100 ports outright.
/// It holds an exclusive lock on a file named for the slice for as long
/// as it runs, so no other process of this suite alive at the same time
/// draws from it. Keying the slice by process id alone was not enough: a
/// restart test releases a voter's port while the voter is down, and a
/// process whose id fell in the same slice could bind that port in the
/// meantime, so the restarted voter found its named address taken
/// (`Address already in use`). The kernel drops the lock when the
/// process ends, however it ends. The probe below still catches a port
/// something outside this suite holds, and a slice that runs dry takes
/// another one.
fn free_port() -> u16 {
    use std::sync::Mutex;
    const FIRST: u32 = 10000;
    const SLICE: u32 = 100;
    // 227 slices of 100 end at 32700, still below the ephemeral range.
    const SLICES: u32 = 227;
    // The slice being drawn from, the next port in it, and the lock
    // files of every slice this process has claimed.
    static OWNED: Mutex<(Option<u32>, u32, Vec<std::fs::File>)> = Mutex::new((None, 0, Vec::new()));

    let claim = |held: &mut Vec<std::fs::File>, after: u32| -> u32 {
        let dir = std::env::temp_dir().join("coordd-cli-ports");
        std::fs::create_dir_all(&dir).expect("a directory for the port locks");
        for step in 0..SLICES {
            let slice = (after + step) % SLICES;
            let file = std::fs::OpenOptions::new()
                .create(true)
                .truncate(false)
                .write(true)
                .open(dir.join(format!("slice-{slice}")))
                .expect("a port lock file");
            if file.try_lock().is_ok() {
                held.push(file);
                return slice;
            }
        }
        panic!("every port slice in 10000..32700 is held by another test process");
    };

    let mut owned = OWNED.lock().expect("not poisoned");
    let (slice, drawn, held) = &mut *owned;
    for _ in 0..SLICES * SLICE {
        let current = match *slice {
            Some(current) if *drawn < SLICE => current,
            previous => {
                let start = previous.map_or(std::process::id() % SLICES, |p| p + 1);
                let claimed = claim(held, start);
                *slice = Some(claimed);
                *drawn = 0;
                claimed
            }
        };
        let port = u16::try_from(FIRST + current * SLICE + *drawn).expect("below 32768");
        *drawn += 1;
        if std::net::UdpSocket::bind(("127.0.0.1", port)).is_ok() {
            return port;
        }
    }
    panic!("no free loopback port in 10000..32700");
}

/// Three real daemons of one domain: one certificate authority, three
/// node identities the genesis commits, one signed catalog naming where
/// each of them listens.
struct Cluster {
    ca: Ca,
    ring: coord_sts::KeyRing,
    configs: Vec<PathBuf>,
    api: Vec<u16>,
    peer: Vec<u16>,
}

fn three_voters(dir: &Path) -> Cluster {
    three_voters_of(dir, CLUSTER)
}

/// [`three_voters`] of `cluster`.
fn three_voters_of(dir: &Path, cluster: [u8; 16]) -> Cluster {
    let mut ca = Ca::new();
    ca.cluster = cluster;
    let mut spki = Vec::new();
    let mut keys = Vec::new();
    let api: Vec<u16> = (0..3).map(|_| free_port()).collect();
    let peer: Vec<u16> = (0..3).map(|_| free_port()).collect();

    let ring = {
        let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).expect("sts key");
        coord_sts::KeyRing::new(
            coord_sts::SigningKey::from_pkcs8_der("coordd-test-1", &key.serialize_der())
                .expect("signing key"),
        )
    };

    for n in 1u8..=3 {
        let node = dir.join(format!("n{n}"));
        std::fs::create_dir_all(&node).expect("node dir");
        let (certificate, key) = ca.issue(
            SERVER_NAME,
            cluster,
            n,
            coord_types::wire_v1::PeerRole::Voter,
        );
        spki.push(spki_of(certificate.der()));
        keys.push(key.serialize_der());
        std::fs::write(node.join("node.pem"), pem("CERTIFICATE", certificate.der())).expect("cert");
        std::fs::write(node.join("roots.pem"), ca.root_pem()).expect("roots");
        let key_path = node.join("node.key");
        std::fs::write(&key_path, pem("PRIVATE KEY", &key.serialize_der())).expect("key");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&key_path, std::fs::Permissions::from_mode(0o600))
                .expect("chmod");
        }
        collector_credential(&node, &ca, cluster, n);
        std::fs::write(
            node.join("sts-jwks.json"),
            serde_json::to_vec_pretty(&ring.jwks()).expect("jwks"),
        )
        .expect("write jwks");
    }

    // Genesis commits all three keys, so each of them is a voter the
    // others will accept and none of them can be impersonated.
    let voters: Vec<serde_json::Value> = (1u8..=3)
        .map(|n| {
            serde_json::json!({
                "node": hex(&[n; 16]),
                "incarnation": 1,
                "public_key": b64url(&spki[usize::from(n) - 1]),
            })
        })
        .collect();
    let manifest = serde_json::json!({
        "cluster": hex(&cluster),
        "domain": hex(&DOMAIN),
        "epoch": 1,
        "voters": voters,
        "issuer_roots": [b64url(&[0xca; 8])],
        "wif_rules": [{ "issuer": "test" }],
        "admin": hex(&[0xa; 16]),
        "protocol_version": 1,
    });
    write_genesis(dir, &manifest);

    // One catalog, attested by voter 1, naming every voter's peer
    // listener. The same file for all three: an address book is not
    // per-node state.
    ca.node_key = keys[0].clone();
    endpoints(
        dir,
        &ca,
        3,
        &(1u8..=3)
            .map(|n| {
                let i = usize::from(n) - 1;
                // Both of this node's listeners, in one entry. A voter
                // dialling the peer plane and a collector dialling the
                // api plane offer different ALPNs, so each one's wrong
                // address fails to negotiate and the other is tried.
                (
                    n,
                    vec![
                        format!("127.0.0.1:{}", peer[i]),
                        format!("127.0.0.1:{}", api[i]),
                    ],
                )
            })
            .collect::<Vec<_>>(),
    );

    let configs = (1u8..=3)
        .map(|n| {
            let node = dir.join(format!("n{n}"));
            let i = usize::from(n) - 1;
            let text = format!(
                r#"config_version = 2
role = "voter-frontend-observer"
cluster_manifest = "{root}/genesis.json"
genesis_admin_key = "{root}/genesis-admin.pem"
cluster_endpoints = "{root}/endpoints.bin"
domain = "control-plane-test"
state_directory = "{node}"

[listen]
api_quic = "127.0.0.1:{api}"
peer_quic = "127.0.0.1:{peer}"

[capability]
writer_queue_bytes = 16777216
buffer_bytes_per_subscription = 8388608
max_live_subscriptions = 4096

[state]
root = "state"

[journal]
root = "journal"
shards = 1

[identity]
trust_bundle = "{node}/roots.pem"
node_certificate = "{node}/node.pem"
node_key = "{node}/node.key"
collector_certificate = "{node}/collector.pem"
collector_key = "{node}/collector.key"

[sts]
issuer = "https://sts.test"
resource = "control-plane-test"
jwks = "{node}/sts-jwks.json"
trust_rule = "7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c"

[[grant]]
principal = "0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a"
namespace = "5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e"
"#,
                root = dir.display(),
                node = node.display(),
                api = api[i],
                peer = peer[i],
            );
            let path = node.join("coordd.toml");
            std::fs::write(&path, text).expect("write config");
            path
        })
        .collect();

    Cluster {
        ca,
        ring,
        configs,
        api,
        peer,
    }
}

/// A request is established by three separate processes agreeing.
///
/// This is the three-voter served-request gate, and it is a different
/// claim from the single-voter one. There, the quorum was the one voter
/// in the process that received the request, so every stage happened in
/// one address space. Here the committed quorum is two of three, and
/// the process the caller reached holds one vote: an answer comes back
/// only if this node's frontend submitted to the other two as this
/// domain's *collector* -- over the api plane, presenting the collector
/// credential, because a node certificate binds one role and the role
/// that may submit on a client's behalf is not the voter's -- and only
/// if those voters' evidence came back to the collector that submitted
/// rather than to the one sharing each of their processes, and met the
/// committed quorum rule under their own committed identities.
///
/// None of that is a shortcut for a co-located voter. The frontend's
/// own voter is reached through its bounded ingress instead of a
/// socket, and contributes exactly one voter's evidence through the
/// same collector validation as the other two.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_is_established_by_three_voters_agreeing() {
    let dir = workspace("quorum");
    let cluster = three_voters(&dir);
    for config in &cluster.configs {
        assert_eq!(run(config, &["init"]).code, Some(0), "each store is made");
    }
    let running: Vec<Running> = cluster.configs.iter().map(|c| start(c)).collect();
    for (n, node) in running.iter().enumerate() {
        assert!(
            node.waits_to_say("voters submittable=2 of 2"),
            "voter {} cannot submit to the other two:\n{}",
            n + 1,
            node.said()
        );
    }

    let caller = Caller::bind(&running[0], &cluster.ca, &cluster.ring, [0x44; 16]).await;
    let Some(answer) = ask(&caller.connection, &caller.put(1, b"k", b"v")).await else {
        panic!(
            "three voters never established the request\n-- voter 1 --\n{}\n             -- voter 2 --\n{}\n-- voter 3 --\n{}",
            running[0].said(),
            running[1].said(),
            running[2].said()
        );
    };
    let response = response_of(&answer);

    // The answer is about the command the caller asked for.
    let mut logical = coord_types::logical_v1::LogicalRequest::new(
        coord_types::ids::NamespaceId([0x5e; 16]),
        coord_types::logical_v1::CanonicalOperation::Put(coord_types::logical_v1::PutOp {
            key: b"k".to_vec(),
            value: b"v".to_vec(),
            lease: None,
            prev_kv: false,
        }),
    );
    logical.canonicalize();
    assert_eq!(
        response.command_id,
        coord_types::CommandId::derive(&caller.invocation(1), &logical).expect("derivable"),
        "three voters answered with some other command's result"
    );

    // And it is the replicated execution's own result, decoded here.
    // Two commands were agreed by these three processes, not one: the
    // establishment this caller's binding submitted, and then the Put
    // the session it created authorizes.
    let coord_types::wire_v1::OutcomeV1::Ok { result, revision } = &response.outcome else {
        panic!("the cluster answered with a transport-level error: {response:?}");
    };
    let executed: coord_state::Response =
        postcard::from_bytes(result.as_slice()).expect("the replicated result decodes");
    assert_eq!(
        executed.outcome,
        coord_state::Outcome::Put { prev: None },
        "three voters executed the first command of an established session"
    );
    assert!(
        revision.is_some(),
        "a mutation with no revision: {response:?}"
    );
}

/// Three real daemons of one domain form a mesh on committed
/// identities, on both of their planes.
///
/// Three processes, three certificates the genesis commits, three
/// stores, and real QUIC between them. Each reads the same signed
/// catalog, which names both of every node's addresses without saying
/// which is which, and ends up holding two kinds of link to each of the
/// other two: a peer link it votes over, and an api link its own
/// collector submits over. Each is established only if the certificate
/// on the far end binds to a committed voter of this domain at its
/// committed incarnation -- and, for the api link, only if the dialling
/// side presented a collector credential rather than its voter one.
///
/// A caller then binds against one of them, so the api plane is serving
/// callers while it is also submitting to peers.
#[tokio::test(flavor = "multi_thread")]
async fn three_voters_form_a_mesh_on_committed_identities() {
    let dir = workspace("three");
    let cluster = three_voters(&dir);
    for config in &cluster.configs {
        assert_eq!(
            run(config, &["init"]).code,
            Some(0),
            "each voter creates its own store"
        );
    }

    let running: Vec<Running> = cluster.configs.iter().map(|c| start(c)).collect();
    assert_eq!(running[0].api.port(), cluster.api[0]);

    for (n, node) in running.iter().enumerate() {
        assert!(
            node.waits_to_say("peers connected=2 of 2"),
            "voter {} does not hold a peer link to both of its peers:\n{}",
            n + 1,
            node.said()
        );
        assert!(
            node.waits_to_say("voters submittable=2 of 2"),
            "voter {} cannot submit to both of its peers:\n{}",
            n + 1,
            node.said()
        );
        // A dial that found nothing listening yet, or found the node's
        // other plane, is ordinary: an address is a hint, the two planes
        // negotiate different ALPNs, and in a full mesh the peer's own
        // dial establishes the link either way. What must not appear is
        // an *identity* refusal -- a certificate this domain's committed
        // configuration does not accept, on either end.
        assert!(
            !node.said().contains("Rejected(Rejected("),
            "voter {} refused a peer's identity or had its own refused:\n{}",
            n + 1,
            node.said()
        );
    }

    // And the api plane is serving while the peer plane is up.
    let caller = Caller::bind(&running[0], &cluster.ca, &cluster.ring, [0x44; 16]).await;
    assert_eq!(caller.session, coord_types::ids::SessionId([0x44; 16]));
}

/// Start `coordd` and report whether it came up, stopping it if it did.
///
/// A daemon that starts holds its listeners and parks, so "it came up"
/// is its own report of the phase it reached, read as it is printed; a
/// daemon that refuses exits, and that is reported as a refusal.
fn comes_up(config: &Path) -> Result<String, Run> {
    use std::io::BufRead;

    let mut child = Command::new(binary())
        .arg("--config")
        .arg(config)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("coordd started");
    let stdout = child.stdout.take().expect("stdout");
    let (lines, seen) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for line in std::io::BufReader::new(stdout)
            .lines()
            .map_while(Result::ok)
        {
            if lines.send(line).is_err() {
                break;
            }
        }
    });
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    let mut out = String::new();
    loop {
        match seen.recv_timeout(Duration::from_millis(20)) {
            Ok(line) => {
                out.push_str(&line);
                out.push('\n');
                if line.starts_with("coordd phase=") {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Ok(out);
                }
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                let output = child.wait_with_output().expect("output");
                return Err(Run {
                    code: output.status.code(),
                    out,
                    err: String::from_utf8_lossy(&output.stderr).into_owned(),
                });
            }
        }
        if std::time::Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("coordd neither came up nor stopped within 30s: {out}");
        }
    }
}

/// The genesis a node was initialized under is the only one it serves
/// under.
///
/// The manifest is a file, re-read on every start, and a file can be
/// edited. A node that re-adopted whatever it said would vote by the
/// operator's latest edit -- another set of voters, another policy,
/// under the same cluster and domain -- rather than by the configuration
/// every replica agreed on. So `init` pins it, and a start handed any
/// other manifest is a genesis quarantine, refused before the journal
/// replays anything into the projection.
#[test]
fn a_node_serves_only_under_the_genesis_it_was_initialized_with() {
    let dir = workspace("pinned");
    let path = config(&dir);
    let init = run(&path, &["init"]);
    assert_eq!(init.code, Some(0), "{}{}", init.out, init.err);

    // Under the manifest it was initialized with, it starts.
    if let Err(refused) = comes_up(&path) {
        panic!(
            "the node refused its own genesis: {}{}",
            refused.out, refused.err
        );
    }

    // The same cluster and domain, and this node still a voter; the third
    // voter swapped for a stranger -- signed by the same admin, so what
    // refuses it is the pin and not the signature.
    let manifest = std::fs::read_to_string(dir.join("genesis.json")).expect("read");
    resign(&dir, |m| {
        m["voters"][2]["node"] = serde_json::json!(hex(&[4; 16]))
    });
    let refused =
        comes_up(&path).expect_err("a node started under a genesis it was not initialized with");
    assert_eq!(refused.code, Some(2), "{}{}", refused.out, refused.err);
    assert!(
        refused.err.contains("genesis quarantine"),
        "the refusal did not say why: {}",
        refused.err
    );

    // Initializing again is not a way round it: the store is this node's,
    // under the genesis it was pinned to.
    let again = run(&path, &["init"]);
    assert_eq!(again.code, Some(2), "{}{}", again.out, again.err);
    assert!(again.err.contains("already exists"), "{}", again.err);

    // And the original manifest is still this node's.
    std::fs::write(dir.join("genesis.json"), manifest).expect("restore");
    if let Err(refused) = comes_up(&path) {
        panic!(
            "the node refused its restored genesis: {}{}",
            refused.out, refused.err
        );
    }
}

/// A start the genesis refuses changes nothing on disk, even where its
/// projection is unreadable and the replay profile would reinstall it:
/// the pin is checked on the staged generation before it is selected,
/// on the path a real start takes (Codex review on #212). Checked after
/// the store opened, the reinstall had already moved `CURRENT` and
/// pruned the earlier generations by the time the start was refused.
#[tokio::test(flavor = "multi_thread")]
async fn a_genesis_refused_start_leaves_an_unreadable_projection_selected() {
    let dir = workspace("pinned-reinstall");
    let ca = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Voter);
    genesis_of(&dir, 1, Some(&ca.node_spki));
    let ring = sts_keys(&dir);
    let path = config_only(&dir);
    let text = std::fs::read_to_string(&path).expect("read");
    std::fs::write(
        &path,
        text.replace(
            "[journal]\nroot",
            "[journal]\nprofile = \"journaled-replay-v1\"\nroot",
        ),
    )
    .expect("write");
    // By records alone: the replay profile's 30 s between publications
    // is lifted there.
    checkpoint_after(&path, 1);
    let init = run(&path, &["init"]);
    assert_eq!(init.code, Some(0), "{}{}", init.out, init.err);
    // A write, and the checkpoint a reinstall starts from.
    {
        let daemon = start(&path);
        let caller = Caller::bind(&daemon, &ca, &ring, [0x44; 16]).await;
        ask(&caller.connection, &caller.put(1, b"k", b"v"))
            .await
            .unwrap_or_else(|| panic!("the daemon answered the request\n{}", daemon.said()));
        assert!(
            daemon.waits_to_say("retired=true"),
            "the daemon never published a recovery checkpoint\n{}",
            daemon.said()
        );
    }
    let state = dir.join("state");
    let current = std::fs::read_to_string(state.join("CURRENT")).expect("CURRENT");
    let database = state.join(current.trim()).join("domain.redb");
    std::fs::write(&database, vec![0x5a; 64 << 10]).expect("garbage");
    let generations = || {
        let mut names: Vec<String> = std::fs::read_dir(&state)
            .expect("state")
            .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
            .filter(|n| n.starts_with("gen-"))
            .collect();
        names.sort();
        names
    };
    let before = generations();

    let manifest = std::fs::read_to_string(dir.join("genesis.json")).expect("read");
    // Two more voters beside this one, signed by the same admin: what
    // refuses it is the pin.
    resign(&dir, |m| {
        for id in [4u8, 5] {
            let mut stranger = m["voters"][0].clone();
            stranger["node"] = serde_json::json!(hex(&[id; 16]));
            m["voters"].as_array_mut().expect("voters").push(stranger);
        }
    });
    let refused = comes_up(&path).expect_err("a start under another genesis");
    assert_eq!(refused.code, Some(2), "{}{}", refused.out, refused.err);
    assert!(
        refused.err.contains("genesis quarantine"),
        "the refusal did not say why: {}",
        refused.err
    );
    assert_eq!(
        std::fs::read_to_string(state.join("CURRENT")).expect("CURRENT"),
        current,
        "the refused start selected the reinstall"
    );
    assert_eq!(
        std::fs::read(&database).expect("kept"),
        vec![0x5a; 64 << 10]
    );
    assert_eq!(
        generations(),
        before,
        "the refused start pruned a generation, or left its staging"
    );

    // Under its own genesis the next start reinstalls and serves.
    std::fs::write(dir.join("genesis.json"), manifest).expect("restore");
    if let Err(refused) = comes_up(&path) {
        panic!(
            "the node did not reinstall under its own genesis: {}{}",
            refused.out, refused.err
        );
    }
    assert_ne!(
        std::fs::read_to_string(state.join("CURRENT")).expect("CURRENT"),
        current,
        "the start under its own genesis did not reinstall"
    );
}

/// A manifest is read only through the admin's signature: at `init`,
/// where an unsigned one pins nothing, and at every start, where a
/// signed manifest replaced by the same content unsigned is refused.
///
/// Without the check the pin was a pin of whatever file `init` was
/// handed -- task-42's "signed genesis" held for the pin and not for the
/// signature.
#[test]
fn a_manifest_the_admin_did_not_sign_is_refused_at_init_and_at_start() {
    let dir = workspace("unsigned");
    let path = config(&dir);
    let signed = std::fs::read_to_string(dir.join("genesis.json")).expect("read");

    // The same manifest, as plain JSON.
    let manifest = coord_membership::verify_genesis(
        &coord_membership::SignedGenesis(signed.clone()),
        &coord_membership::admin_key_from_pem(
            &std::fs::read(dir.join("genesis-admin.pem")).expect("admin key"),
        )
        .expect("key"),
        coord_membership::SUPPORTED_PROTOCOL_VERSIONS,
    )
    .expect("the fixture is signed");
    let plain = serde_json::to_vec_pretty(&manifest).expect("json");
    std::fs::write(dir.join("genesis.json"), &plain).expect("unsign");
    let init = run(&path, &["init"]);
    assert_eq!(init.code, Some(2), "{}{}", init.out, init.err);
    assert!(init.err.contains("does not verify"), "{}", init.err);
    for store in ["state", "journal"] {
        assert!(
            !dir.join(store).exists()
                || std::fs::read_dir(dir.join(store))
                    .expect("dir")
                    .next()
                    .is_none(),
            "an unsigned manifest left a {store} behind"
        );
    }

    // Signed by somebody else: refused the same way.
    let stranger = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).expect("key");
    let forged = coord_membership::sign_genesis_pem(
        &manifest,
        pem("PRIVATE KEY", &stranger.serialize_der()).as_bytes(),
    )
    .expect("signed");
    std::fs::write(dir.join("genesis.json"), &forged.0).expect("forge");
    let init = run(&path, &["init"]);
    assert_eq!(init.code, Some(2), "{}{}", init.out, init.err);
    assert!(init.err.contains("does not verify"), "{}", init.err);

    // Signed, it initializes and starts; unsigned again, the next start is
    // refused although the content is the manifest it pinned.
    std::fs::write(dir.join("genesis.json"), &signed).expect("sign");
    let init = run(&path, &["init"]);
    assert_eq!(init.code, Some(0), "{}{}", init.out, init.err);
    if let Err(refused) = comes_up(&path) {
        panic!(
            "the node refused its signed genesis: {}{}",
            refused.out, refused.err
        );
    }
    std::fs::write(dir.join("genesis.json"), &plain).expect("unsign");
    let refused = comes_up(&path).expect_err("a node started under an unsigned manifest");
    assert_eq!(refused.code, Some(2), "{}{}", refused.out, refused.err);
    assert!(refused.err.contains("does not verify"), "{}", refused.err);
}

/// An initialization that stopped after it created the store and before
/// it pinned the genesis is refused by a start -- which would otherwise
/// pin whatever it was handed -- and finished by `init`, since a store
/// that was never pinned was never served either.
///
/// The journal it left is reused by that `init`, as it is for one that
/// stopped before the projection existed: the two ways of finishing an
/// initialization compose rather than one refusing the other's store.
#[test]
fn an_unfinished_initialization_is_finished_by_init_and_refused_by_a_start() {
    use coord_store_api::engine::{LocalEngine, WriteTxn};
    use coord_store_api::registry::{Collection, meta_fields};

    let dir = workspace("unpinned");
    let path = config(&dir);
    let init = run(&path, &["init"]);
    assert_eq!(init.code, Some(0), "{}{}", init.out, init.err);

    // The state an initialization interrupted between the two leaves.
    {
        let mut generation = coord_storage_redb::lifecycle::Generation::open_existing(
            &dir.join("state"),
            coord_storage_redb::lifecycle::StoreIdentity {
                cluster_id: coord_types::ids::ClusterId(CLUSTER),
                domain_id: coord_types::ids::DomainId(DOMAIN),
                replica_id: coord_types::ids::ReplicaId([1; 16]),
                incarnation: coord_types::ids::ReplicaIncarnation::new(1).expect("positive"),
            },
            coord_storage_redb::lifecycle::OpenOptions::default(),
        )
        .expect("the store opens");
        let mut txn = generation.engine().begin_write().expect("write");
        txn.delete(Collection::MetaV1.id(), meta_fields::GENESIS_DIGEST)
            .expect("unpin");
        txn.commit_durable().expect("commit");
    }

    let refused = comes_up(&path).expect_err("an unpinned store was served");
    assert_eq!(refused.code, Some(2), "{}{}", refused.out, refused.err);
    assert!(
        refused.err.contains("never pinned") && refused.err.contains("coordd init"),
        "the refusal did not say what to do: {}",
        refused.err
    );

    let finished = run(&path, &["init"]);
    assert_eq!(finished.code, Some(0), "{}{}", finished.out, finished.err);
    assert!(
        !dir.join("state").join("gen-000002").exists(),
        "finishing an initialization made a second generation"
    );
    // The policy was written before the pin, so finishing finds it there
    // and writes none of it again.
    assert!(
        finished.out.contains("genesis policy rows=0 present=")
            && !finished.out.contains("present=0"),
        "finishing rewrote a genesis policy the store already held: {}",
        finished.out
    );
    let report = start_and_report(&path);
    assert!(report.contains("owed=0"), "{report}");

    // Finished is finished: a further `init` is refused as before.
    let again = run(&path, &["init"]);
    assert_eq!(again.code, Some(2), "{}{}", again.out, again.err);
    assert!(again.err.contains("already exists"), "{}", again.err);
}

/// TIP-0003: a store that has a frame log, and that nothing closed to a build
/// which can't read one, is neither served nor backed up.
#[test]
fn a_frame_log_without_its_feature_is_neither_served_nor_backed_up() {
    use coord_consensus::frames::rows::{LogRowV1, log_update};
    use coord_storage::Persistence;
    use coord_types::ids::{Ballot, ClusterId, ConfigurationEpoch, DomainId, ReplicaId};
    use coord_types::ids::{ExecutionPosition, ReplicaIncarnation};

    let dir = workspace("frame-log");
    let path = config(&dir);
    let init = run(&path, &["init"]);
    assert_eq!(init.code, Some(0), "{}{}", init.out, init.err);
    {
        let (cluster, domain) = (ClusterId(CLUSTER), DomainId(DOMAIN));
        let replica = ReplicaId([1; 16]);
        let incarnation = ReplicaIncarnation::new(1).expect("positive");
        let generation = coord_storage_redb::lifecycle::Generation::open_existing(
            &dir.join("state"),
            coord_storage_redb::lifecycle::StoreIdentity {
                cluster_id: cluster,
                domain_id: domain,
                replica_id: replica,
                incarnation,
            },
            coord_storage_redb::lifecycle::OpenOptions::default(),
        );
        let (engine, _lock, _) = generation.expect("the store opens").into_parts();
        let journal = coord_journal_raft_engine::journal::RaftEngineJournal::open_existing(
            &dir.join("journal"),
            coord_journal_raft_engine::journal::JournalIdentity { cluster, replica },
            &coord_journal_raft_engine::journal::JournalOptions::default(),
        );
        let journal = journal.expect("the journal opens");
        let boot = coord_core::effect::BootId([9; 16]);
        let limits = coord_storage::JournalLimits::default();
        let mut store = coord_storage::journaled::JournaledStore::open(
            journal,
            cluster,
            replica,
            incarnation,
            boot,
            limits,
        )
        .expect("the journal is this voter's");
        let shard = coord_journal_api::ShardId::new(0).expect("shard zero");
        store.attach(domain, shard, engine).expect("attached");
        let label = Ballot {
            epoch: ConfigurationEpoch::new(1).expect("epoch"),
            number: 0,
            leader: replica,
        };
        let start = ExecutionPosition::ZERO;
        let start = coord_consensus::frames::replica::start_of(&domain, start);
        let log = LogRowV1 {
            label,
            start,
            from: start,
            accepted: start,
            staged: None,
        };
        let mut barriers = coord_core::outbox::BarrierAllocator::new(incarnation, boot);
        let mut domain =
            coord_storage::JournaledDomain::new(store, domain, label).expect("attached");
        let batch = coord_core::effect::PersistBatch {
            barrier: barriers.allocate(),
            base: None,
            updates: vec![log_update(label.epoch, &log).expect("a row")],
        };
        let kind = coord_storage::journaled::TransitionKind::Protocol;
        domain.submit(batch, kind).expect("submitted");
        while domain.queued() > 0 {
            domain.lower().expect("journaled");
        }
    }

    let served = comes_up(&path).expect_err("a store with a frame log was served");
    let out = dir.join("backup");
    let taken = run(&path, &["backup", "--out", out.to_str().unwrap()]);
    for refused in [served, taken] {
        assert_eq!(refused.code, Some(2), "{}{}", refused.out, refused.err);
        assert!(refused.err.contains("has a frame log"), "{}", refused.err);
    }
    assert!(!out.exists());
}

/// An initialization that stopped before it wrote the genesis policy is
/// finished by `init`, which writes the policy and only then pins, and
/// the finished node serves a caller that policy admits.
///
/// The pin is the last durable step of `init`. Pinned before the policy,
/// a stop between the two left a store every check took for initialized
/// -- a start served it, trusting nothing and granting nothing, and
/// `init` refused it as already initialized -- so a node could never be
/// given the policy it was meant to have.
///
/// The state such a stop leaves is this node's journal and its first
/// projection generation, created under its identity exactly as `init`
/// creates them, with nothing written into either: no policy rows and no
/// pin. It is made here directly, with the same calls.
#[tokio::test(flavor = "multi_thread")]
async fn an_initialization_that_stopped_before_its_policy_is_finished_and_then_serves() {
    let dir = workspace("unpolicied");
    let ca = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Voter);
    genesis_of(&dir, 1, Some(&ca.node_spki));
    let ring = sts_keys(&dir);
    let path = config_only(&dir);

    drop(
        coord_journal_raft_engine::journal::RaftEngineJournal::create(
            &dir.join("journal"),
            coord_journal_raft_engine::journal::JournalIdentity {
                cluster: coord_types::ids::ClusterId(CLUSTER),
                replica: coord_types::ids::ReplicaId([1; 16]),
            },
            &coord_journal_raft_engine::journal::JournalOptions::default(),
        )
        .expect("the journal init creates"),
    );
    drop(
        coord_storage_redb::lifecycle::Generation::create(
            &dir.join("state"),
            coord_storage_redb::lifecycle::StoreIdentity {
                cluster_id: coord_types::ids::ClusterId(CLUSTER),
                domain_id: coord_types::ids::DomainId(DOMAIN),
                replica_id: coord_types::ids::ReplicaId([1; 16]),
                incarnation: coord_types::ids::ReplicaIncarnation::new(1).expect("positive"),
            },
            coord_storage_redb::lifecycle::OpenOptions::default(),
        )
        .expect("the generation init creates"),
    );

    // A start refuses it: serving would serve a domain with no policy.
    let refused = run(&path, &[]);
    assert_eq!(refused.code, Some(2), "{}{}", refused.out, refused.err);
    assert!(
        refused.err.contains("never pinned") && refused.err.contains("coordd init"),
        "the refusal did not say what to do: {}",
        refused.err
    );

    // `init` finishes it: the policy it never wrote, and then the pin.
    let finished = run(&path, &["init"]);
    assert_eq!(finished.code, Some(0), "{}{}", finished.out, finished.err);
    assert!(
        finished.out.contains("genesis policy rows=")
            && finished.out.contains(" present=0")
            && !finished.out.contains("rows=0"),
        "finishing did not write the missing policy: {}",
        finished.out
    );
    assert!(
        !dir.join("state").join("gen-000002").exists(),
        "finishing an initialization made a second generation"
    );

    // And the finished node serves: the trust rule admits the caller's
    // binding and the grant authorizes its Put.
    let daemon = start(&path);
    let caller = Caller::bind(&daemon, &ca, &ring, [0x44; 16]).await;
    let answer = ask(&caller.connection, &caller.put(1, b"k", b"v"))
        .await
        .unwrap_or_else(|| panic!("the finished node never answered\n{}", daemon.said()));
    let response = response_of(&answer);
    let coord_types::wire_v1::OutcomeV1::Ok { result, .. } = &response.outcome else {
        panic!("the finished node refused a caller its policy admits: {response:?}");
    };
    let executed: coord_state::Response =
        postcard::from_bytes(result.as_slice()).expect("the replicated result decodes");
    assert_eq!(executed.outcome, coord_state::Outcome::Put { prev: None });

    // Finished is finished.
    drop(daemon);
    let again = run(&path, &["init"]);
    assert_eq!(again.code, Some(2), "{}{}", again.out, again.err);
    assert!(again.err.contains("already exists"), "{}", again.err);
}

/// A certificate is an identity only if the trust bundle's authority
/// issued it. The replica a node is comes out of its certificate, so a
/// leaf anybody could sign would let anybody open -- or initialize --
/// a voter's store under that voter's name.
#[test]
fn a_certificate_the_trust_bundle_did_not_issue_is_not_an_identity() {
    let dir = workspace("untrusted");
    let path = config(&dir);

    // A leaf naming a committed voter, signed by an authority the bundle
    // does not hold. The manifest commits to its key, so nothing but the
    // issuer is wrong with it.
    let stranger = Ca::new();
    let (certificate, key) = stranger.issue(
        SERVER_NAME,
        CLUSTER,
        1,
        coord_types::wire_v1::PeerRole::Voter,
    );
    genesis(&dir, Some(&spki_of(certificate.der())));
    std::fs::write(dir.join("node.pem"), pem("CERTIFICATE", certificate.der())).expect("cert");
    let key_path = dir.join("node.key");
    let _ = std::fs::remove_file(&key_path);
    std::fs::write(&key_path, pem("PRIVATE KEY", &key.serialize_der())).expect("key");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&key_path, std::fs::Permissions::from_mode(0o600)).expect("chmod");
    }

    let checked = run(&path, &["--check"]);
    assert_eq!(checked.code, Some(2), "{}{}", checked.out, checked.err);
    assert!(
        checked.err.contains("not issued by the trust bundle"),
        "the refusal did not say why: {}",
        checked.err
    );
    let refused = run(&path, &["init"]);
    assert_eq!(refused.code, Some(2), "{}{}", refused.out, refused.err);
    assert!(
        !dir.join("state").exists() && !dir.join("journal").exists(),
        "an untrusted certificate initialized a voter's durable storage"
    );
}

/// A caller assembled from the Rust pieces a real client has: the
/// `coord-transport` endpoint for the wire, and the `coord-sdk` client
/// for the request lifecycle.
///
/// The direct-quinn `Caller` above exists because the transport had no
/// caller's shape -- `Transport::send` opens a stream and drops the half
/// the answer comes back on. `Transport::request` is that shape, and
/// this is what says so: the SDK decides what to send and what an answer
/// means, the transport carries it, and neither of them is a test
/// double.
struct SdkCaller {
    transport: coord_transport::Transport,
    connection: coord_transport::ConnectionId,
    client: coord_sdk::Client<coord_sdk::StaticProvider>,
    session: coord_types::ids::SessionId,
}

impl SdkCaller {
    /// Dial `daemon` and bind `session`, driving the SDK's own binding
    /// action rather than writing a bind frame directly.
    async fn bind(
        dir: &Path,
        daemon: &Running,
        ca: &Ca,
        ring: &coord_sts::KeyRing,
        session: [u8; 16],
    ) -> Self {
        use coord_types::wire_v1::PeerRole;

        // As `Caller::bind`: once the voter says its policy is fresh.
        assert!(
            daemon.waits_until(60, policy_fresh),
            "the voter's policy never turned fresh\n{}",
            daemon.said()
        );
        let (certificate, key) = ca.issue("caller.coordd.test", CLUSTER, 0x0c, PeerRole::Client);
        let mut roots = rustls::RootCertStore::empty();
        roots
            .add(rustls_pki_types::CertificateDer::from(
                ca.certificate.der().to_vec(),
            ))
            .expect("ca root");
        // The caller's own binder is the committed membership's, from
        // the same manifest the daemon read: what it is dialing is a
        // voter of this domain because the configuration says the
        // certificate it presented is, or it is nobody.
        let manifest: coord_membership::genesis::GenesisManifest = read_genesis(dir);
        let membership =
            coord_membership::membership::Membership::from_genesis(&manifest).expect("membership");
        let identity = coord_transport::LocalIdentity {
            cluster: coord_types::ids::ClusterId(CLUSTER),
            domain: coord_types::ids::DomainId(DOMAIN),
            chain: vec![rustls_pki_types::CertificateDer::from(
                certificate.der().to_vec(),
            )],
            key: rustls_pki_types::PrivateKeyDer::Pkcs8(key.serialize_der().into()),
            roots: std::sync::Arc::new(roots),
            capabilities: coord_transport::role_lanes(PeerRole::Client)
                .iter()
                .map(|lane| lane.capability())
                .collect(),
            api_client: None,
            serves: Some(coord_transport::Class::Api),
            replica: None,
        };
        let transport = coord_transport::Transport::bind(
            "127.0.0.1:0".parse().expect("loopback"),
            identity,
            std::sync::Arc::new(coord_membership::binder::PeerBinder::new(membership)),
            coord_transport::Limits::default(),
        )
        .expect("the caller's endpoint");
        let connection = transport
            .connect(
                daemon.api,
                SERVER_NAME,
                PeerRole::Client,
                None,
                coord_transport::Lane::Unary,
                coord_transport::BoundIdentity {
                    role: PeerRole::Voter,
                    replica: Some(coord_types::ids::ReplicaId([1; 16])),
                    incarnation: Some(coord_types::ids::ReplicaIncarnation::new(1).expect("one")),
                    collector_of: None,
                    capabilities: Vec::new(),
                },
            )
            .await
            .expect("the caller reached the daemon");

        // The credential the SDK presents is the service token the
        // daemon's own keys verify. Expiry is in the SDK's ticks
        // (milliseconds), which is also the clock the client is driven
        // on below.
        let token = service_token(ring, session);
        let mut client = coord_sdk::Client::new(
            coord_sdk::ClientConfig::default(),
            coord_sdk::ClientInstance::new(
                coord_types::ids::ClusterId(CLUSTER),
                coord_types::ids::DomainId(DOMAIN),
                coord_types::ids::SessionId(session),
                coord_types::ids::ClientInstanceId([0x0c; 16]),
            ),
            coord_sdk::StaticProvider::new(coord_sdk::Credential::new(
                token.into_bytes(),
                u64::MAX,
            )),
        );
        let sdk_connection = coord_sdk::ConnectionId(connection.0);
        client
            .connect(0, sdk_connection)
            .expect("the client opened its connection");

        // Exactly one action, and it is the binding: a credential is
        // presented once per connection and never again.
        let actions = client.take_actions();
        let [coord_sdk::SdkAction::Bind { credential, .. }] = actions.as_slice() else {
            panic!("the client did not ask to bind: {actions:?}");
        };
        let frame = coord_session::bind_frame(credential.present()).expect("bind frame");
        let answer = transport
            .request(connection, frame, Duration::from_secs(20))
            .await
            .expect("the daemon answered the binding");
        let ack = coord_session::decode_bind_ack(&answer).expect("a binding acknowledgement");
        assert_eq!(ack.session, coord_types::ids::SessionId(session));
        client.bound(0, sdk_connection);

        SdkCaller {
            transport,
            connection,
            client,
            session: ack.session,
        }
    }

    /// Submit `request` and carry it to a completion.
    async fn ask(
        &mut self,
        now: u64,
        request: &coord_types::logical_v1::LogicalRequest,
    ) -> coord_sdk::Completion {
        let id = self.client.submit(now, request, 0).expect("submitted");
        let actions = self.client.take_actions();
        let [coord_sdk::SdkAction::Send { frame, .. }] = actions.as_slice() else {
            panic!("the client did not ask to send: {actions:?}");
        };
        let answer = self
            .transport
            .request(self.connection, frame.clone(), Duration::from_secs(20))
            .await
            .expect("the daemon answered the request");
        // Back to the SDK as it arrived, framed: what a frame means is
        // the SDK's to decide, and a caller that decoded it here would
        // be a second opinion about what an answer is.
        let bytes =
            coord_types::wire_v1::encode_frame(answer.kind, answer.version, &answer.payload)
                .expect("re-framed");
        self.client
            .on_frame(now, coord_sdk::ConnectionId(self.connection.0), &bytes)
            .expect("the client accepted the answer");
        let completions = self.client.take_completions();
        let [completion] = completions.as_slice() else {
            panic!("the client did not complete the request: {completions:?}");
        };
        assert_eq!(completion.request, id);
        completion.clone()
    }
}

/// A Rust caller sends a request and reads its answer through the SDK.
///
/// The same daemon the direct-quinn caller drives, and the same request,
/// carried by the pieces a Rust client actually has. The SDK allocates
/// the invocation, builds the frame and decides what the answer means;
/// `Transport::request` carries it and reads the reply on the stream it
/// was asked on.
///
/// What the answer *is* is not this test's claim -- it is the fail-closed
/// refusal every command gets until the session row exists (task-j09).
/// What is claimed is that a Rust caller asked and heard back, through
/// the SDK, with the command identity the SDK allocated.
#[tokio::test(flavor = "multi_thread")]
async fn a_rust_caller_asks_through_the_sdk_and_reads_the_answer() {
    let dir = workspace("sdk");
    let ca = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Voter);
    genesis_of(&dir, 1, Some(&ca.node_spki));
    let ring = sts_keys(&dir);
    let path = config_only(&dir);
    assert_eq!(run(&path, &["init"]).code, Some(0));
    let daemon = start(&path);

    let mut caller = SdkCaller::bind(&dir, &daemon, &ca, &ring, [0x44; 16]).await;
    assert_eq!(caller.session, coord_types::ids::SessionId([0x44; 16]));

    let mut logical = coord_types::logical_v1::LogicalRequest::new(
        coord_types::ids::NamespaceId([0x5e; 16]),
        coord_types::logical_v1::CanonicalOperation::Put(coord_types::logical_v1::PutOp {
            key: b"k".to_vec(),
            value: b"v".to_vec(),
            lease: None,
            prev_kv: false,
        }),
    );
    logical.canonicalize();
    let completion = caller.ask(1, &logical).await;

    // The SDK's own command identity, so the answer it accepted is the
    // one it asked for and not merely the next frame on the wire.
    let coord_sdk::Outcome::Established { result, .. } = &completion.outcome else {
        panic!("the daemon did not establish the request: {completion:?}");
    };
    let executed: coord_state::Response =
        postcard::from_bytes(result.as_slice()).expect("the replicated result decodes");
    assert_eq!(
        executed.outcome,
        coord_state::Outcome::Put { prev: None },
        "the SDK's caller executed against the session its binding established"
    );
}

/// A caller that keeps asking is still answered.
///
/// The number is not arbitrary: the leader's command table is created
/// with a capacity, and a table that never forgets an executed command
/// would make that capacity a *lifetime* bound rather than a bound on
/// outstanding work. A voter that answered its first sixty-four callers
/// and then silently stopped would pass every test this project had,
/// because nothing before this one ever asked it a hundred questions in
/// a row. A Kubernetes API server asks it that many while it is still
/// booting.
///
/// Sequential on purpose: one request is in flight at a time, so
/// nothing here is a concurrency bound being reached. Each request is a
/// distinct key, so nothing is deduplicated either.
#[tokio::test(flavor = "multi_thread")]
async fn a_caller_that_keeps_asking_is_still_answered() {
    let dir = workspace("sustained");
    let ca = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Voter);
    genesis_of(&dir, 1, Some(&ca.node_spki));
    let ring = sts_keys(&dir);
    let path = config_only(&dir);
    assert_eq!(run(&path, &["init"]).code, Some(0));
    let daemon = start(&path);
    let mut caller = SdkCaller::bind(&dir, &daemon, &ca, &ring, [0x44; 16]).await;

    // Comfortably past the table's capacity, which is 64.
    const ASKS: usize = 200;
    for n in 0..ASKS {
        let mut logical = coord_types::logical_v1::LogicalRequest::new(
            coord_types::ids::NamespaceId([0x5e; 16]),
            coord_types::logical_v1::CanonicalOperation::Put(coord_types::logical_v1::PutOp {
                key: format!("k{n:04}").into_bytes(),
                value: b"v".to_vec(),
                lease: None,
                prev_kv: false,
            }),
        );
        logical.canonicalize();
        let completion = caller.ask(n as u64 + 1, &logical).await;
        let coord_sdk::Outcome::Established { .. } = &completion.outcome else {
            panic!(
                "request {n} of {ASKS} was not established: {:?}\n{}",
                completion.outcome,
                daemon.said()
            );
        };
    }
}

/// A deadline that passes makes the outcome unknown, not failed, and the
/// invocation stays resolvable by its identity.
///
/// The request really is sent and really is answered; what does not
/// happen is the answer reaching this caller. That is the ambiguous case
/// the whole identity scheme exists for: the client cannot tell whether
/// the command happened, so it says unknown, keeps the invocation, and
/// asks again by identity rather than sending a second command.
#[tokio::test(flavor = "multi_thread")]
async fn an_answer_this_caller_never_saw_is_unknown_and_still_resolvable() {
    let dir = workspace("sdk-unknown");
    let ca = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Voter);
    genesis_of(&dir, 1, Some(&ca.node_spki));
    let ring = sts_keys(&dir);
    let path = config_only(&dir);
    assert_eq!(run(&path, &["init"]).code, Some(0));
    let daemon = start(&path);
    let mut caller = SdkCaller::bind(&dir, &daemon, &ca, &ring, [0x44; 16]).await;

    let mut logical = coord_types::logical_v1::LogicalRequest::new(
        coord_types::ids::NamespaceId([0x5e; 16]),
        coord_types::logical_v1::CanonicalOperation::Put(coord_types::logical_v1::PutOp {
            key: b"k".to_vec(),
            value: b"v".to_vec(),
            lease: None,
            prev_kv: false,
        }),
    );
    logical.canonicalize();

    // Sent and answered, and the answer dropped on the floor here.
    let id = caller.client.submit(1, &logical, 50).expect("submitted");
    let actions = caller.client.take_actions();
    let [coord_sdk::SdkAction::Send { frame, .. }] = actions.as_slice() else {
        panic!("{actions:?}");
    };
    let established = caller
        .transport
        .request(caller.connection, frame.clone(), Duration::from_secs(20))
        .await
        .expect("the daemon answered");

    // The deadline passes with nothing fed back.
    caller.client.tick(200);
    let completions = caller.client.take_completions();
    assert_eq!(
        completions
            .iter()
            .map(|c| c.outcome.clone())
            .collect::<Vec<_>>(),
        vec![coord_sdk::Outcome::Unknown],
        "a deadline is an unknown outcome, never a failed one"
    );

    // Two actions, and both matter. The abandoned stream is reset
    // explicitly -- nothing else closes it, and the resolution needs its
    // credit on a connection sized for one -- and the invocation is
    // asked about by its identity rather than sent again.
    let actions = caller.client.take_actions();
    assert!(
        actions
            .iter()
            .any(|a| matches!(a, coord_sdk::SdkAction::Reset { .. })),
        "the abandoned stream was not reset: {actions:?}"
    );
    let Some(coord_sdk::SdkAction::Resolve { frame, .. }) = actions
        .iter()
        .find(|a| matches!(a, coord_sdk::SdkAction::Resolve { .. }))
    else {
        panic!("the client did not ask to resolve: {actions:?}");
    };
    let resolved = caller
        .transport
        .request(caller.connection, frame.clone(), Duration::from_secs(20))
        .await
        .expect("the daemon answered the resolution");

    assert_eq!(
        response_of_frame(&resolved).command_id,
        response_of_frame(&established).command_id,
        "the resolution named another command"
    );
    let bytes =
        coord_types::wire_v1::encode_frame(resolved.kind, resolved.version, &resolved.payload)
            .expect("re-framed");
    caller
        .client
        .on_frame(400, coord_sdk::ConnectionId(caller.connection.0), &bytes)
        .expect("the client accepted the resolution");
    let completions = caller.client.take_completions();
    let [completion] = completions.as_slice() else {
        panic!("the resolution did not complete the request: {completions:?}");
    };
    assert_eq!(completion.request, id);
    let coord_sdk::Outcome::Established { result, .. } = &completion.outcome else {
        panic!("the resolution did not return a result: {completion:?}");
    };
    let coord_types::wire_v1::OutcomeV1::Ok { result: first, .. } =
        response_of_frame(&established).outcome
    else {
        panic!("the daemon's first answer was not a result");
    };
    assert_eq!(
        result.as_slice(),
        first.as_slice(),
        "resolving the same invocation gave a different answer than the request did"
    );

    // Cancelling releases this caller's slot. It says the outcome is
    // known now, and it does not say anything about the command being
    // undone: nothing here could, because the record is the cluster's.
    assert_eq!(caller.client.outstanding(), 0, "the request is finished");
    assert!(caller.client.forget(id).is_some());
}

/// The response a frame carries.
fn response_of_frame(frame: &coord_types::wire_v1::Frame) -> coord_types::wire_v1::ResponseV1 {
    match coord_types::wire_v1::decode(frame) {
        Ok(coord_types::wire_v1::MessageV1::Response(r)) => r,
        other => panic!("not a response: {other:?}"),
    }
}

/// task-j05 step 5: a journal sync that fails stops the service.
///
/// The journal's failpoint is armed with a marker that only one put's key
/// carries, so the sync that fails is the one that put's journal group
/// waited on. The puts before it are answered; the marked one never is,
/// and the process ends with the reason and serves nothing more. At the
/// pinned engine it ends by aborting, in the appender thread, on a second
/// panic during the first's unwind. A restart without the failpoint
/// reopens the journal, and every put that was answered is there; the
/// marked one is either there, replayed, or absent. A process's death
/// keeps the bytes the failed sync did not persist (the kernel holds
/// them), so here it is always there; the absent case is step 6's, on a
/// file system that drops what was not synced.
#[cfg(debug_assertions)]
async fn a_journal_sync_that_fails_stops_the_service(name: &str, profile: &str) {
    let dir = workspace(name);
    let ca = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Voter);
    genesis_of(&dir, 1, Some(&ca.node_spki));
    let ring = sts_keys(&dir);
    let path = config_only(&dir);
    // The profile is written in either case, so neither run depends on
    // which profile is the default.
    let text = std::fs::read_to_string(&path).expect("read");
    let text = text.replace(
        "[journal]\nroot",
        &format!("[journal]\nprofile = \"{profile}\"\nroot"),
    );
    assert!(text.contains(profile), "{text}");
    std::fs::write(&path, text).expect("write");
    assert_eq!(run(&path, &["init"]).code, Some(0));

    let before: u64 = std::env::var("SYNCFAIL_BEFORE")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(40);
    let marker = "syncfail-marker-6a05";
    let mut daemon = start_with(
        &path,
        &[("COORDD_TEST_FAIL_JOURNAL_SYNC_AFTER_WRITE_OF", marker)],
    );
    let caller = Caller::bind(&daemon, &ca, &ring, [0x44; 16]).await;
    for i in 1..=before {
        let key = format!("k{i}");
        let answer = try_ask(&caller.connection, &caller.put(i, key.as_bytes(), b"v"))
            .await
            .ok()
            .flatten()
            .unwrap_or_else(|| {
                panic!(
                    "put {i}, before the marked one, was not answered\n{}",
                    daemon.said()
                )
            });
        assert!(
            matches!(
                response_of(&answer).outcome,
                coord_types::wire_v1::OutcomeV1::Ok { .. }
            ),
            "put {i} was refused\n{}",
            daemon.said()
        );
    }
    // The marked put: its journal group's sync is the one that fails. It
    // must have no terminal reply while that sync is uncertain: accepted
    // are no answer, a lost connection, or an outcome the service leaves
    // unresolved (`Pending`, `Unknown`).
    let marked = before + 1;
    let answer = try_ask(
        &caller.connection,
        &caller.put(marked, marker.as_bytes(), b"v"),
    )
    .await;
    if let Ok(Some(answer)) = &answer {
        let outcome = response_of(answer).outcome;
        assert!(
            matches!(
                outcome,
                coord_types::wire_v1::OutcomeV1::Pending | coord_types::wire_v1::OutcomeV1::Unknown
            ),
            "the put whose sync failed was answered {outcome:?}\n{}",
            daemon.said()
        );
    }

    // The process ends, with the reason.
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    let status = loop {
        if let Some(status) = daemon.child.try_wait().expect("wait") {
            break status;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the daemon went on after its journal failed\n{}",
            daemon.said()
        );
        std::thread::sleep(Duration::from_millis(50));
    };
    assert!(
        !status.success(),
        "it ended as if nothing failed: {status:?}"
    );
    // Its stderr is read on another thread: wait for the whole reason to
    // have arrived rather than read it the moment the process is gone.
    // At the pinned engine the appender thread's panic is not unwound to
    // the domain thread: a destructor syncs again during the unwind and
    // panics, and the process aborts there (SIGABRT), at the failed sync
    // itself, with the engine's panic as the reason. Where the panic does
    // unwind, the domain thread's own line carries the appender's reason.
    use std::os::unix::process::ExitStatusExt as _;
    let aborted = status.signal() == Some(6);
    assert!(
        daemon.waits_until(10, |said| said
            .contains(coord_journal_raft_engine::INJECTED_SYNC_FAILURE)
            && (aborted
                || said.contains("the appender thread ended with an append out:"))),
        "it ended some other way: {status:?}\n{}",
        daemon.said()
    );
    drop(caller);
    drop(daemon);

    // A restart reopens the journal, under the same profile, and every
    // answered put is there.
    let daemon = start(&path);
    leads_again(&daemon);
    let caller = Caller::bind(&daemon, &ca, &ring, [0x45; 16]).await;
    for i in 1..=before {
        let key = format!("k{i}");
        let answer = ask(&caller.connection, &caller.range(i, key.as_bytes()))
            .await
            .unwrap_or_else(|| panic!("the restarted daemon answered\n{}", daemon.said()));
        assert_eq!(
            read_value(&answer).as_deref(),
            Some(&b"v"[..]),
            "answered put {i} was lost\n{}",
            daemon.said()
        );
    }
    // The marked put: there or not, never half.
    let answer = ask(&caller.connection, &caller.range(marked, marker.as_bytes()))
        .await
        .unwrap_or_else(|| panic!("the restarted daemon answered\n{}", daemon.said()));
    let in_flight = read_value(&answer);
    assert!(
        in_flight.is_none() || in_flight.as_deref() == Some(&b"v"[..]),
        "{in_flight:?}"
    );
    eprintln!(
        "{name}: {before} answered, the marked put was {}",
        if in_flight.is_some() {
            "replayed"
        } else {
            "absent"
        }
    );
}

#[cfg(debug_assertions)] // The failpoint is compiled out of a release build.
#[tokio::test(flavor = "multi_thread")]
async fn a_journal_sync_that_fails_stops_the_service_and_loses_no_answer_under_strict() {
    a_journal_sync_that_fails_stops_the_service("syncfail-strict", "journaled-strict-v1").await;
}

#[cfg(debug_assertions)] // The failpoint is compiled out of a release build.
#[tokio::test(flavor = "multi_thread")]
async fn a_journal_sync_that_fails_stops_the_service_and_loses_no_answer_under_replay() {
    a_journal_sync_that_fails_stops_the_service("syncfail-replay", "journaled-replay-v1").await;
}

/// task-j06: a node keeps every answer when its journal profile changes
/// between starts, in either direction, the default (replay) included.
///
/// The profile is recorded nowhere durable, and the attach replays the
/// journal above the projection's stamp under either. So a node that
/// served under strict, is killed and starts under replay, keeps what it
/// answered; and one killed under replay, whose projection holds nothing
/// durable since its last durable commit, starts under strict and replays
/// what that run left working. Each run is ended by SIGKILL.
///
/// So that the replay runs leave something working, they run with a
/// cadence that makes nothing durable on its own (as the multi-host
/// replay case does), and each is killed only once a metrics snapshot
/// taken after its last acknowledged put shows every journaled record
/// applied and the projection's durable frontier below it (#377 review):
/// the next start has to replay those puts from the journal to answer
/// them. The runs are strict, default, strict, replay, default, and a
/// last strict start that only reads: replay hands working puts to
/// strict twice (after the first default run and after the last one) and
/// to replay once (named replay to the default).
#[cfg(debug_assertions)] // A single voter is refused in a release build.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_keeps_every_answer_when_its_journal_profile_changes_between_starts() {
    let dir = workspace("profile-switch");
    let ca = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Voter);
    genesis_of(&dir, 1, Some(&ca.node_spki));
    let ring = sts_keys(&dir);
    let path = config_only(&dir);
    let mut template = std::fs::read_to_string(&path).expect("read");
    assert!(!template.contains("profile ="), "{template}");
    template.push_str("\n[metrics]\ninterval_seconds = 1\n");
    // `None` leaves the profile unnamed: the default, replay. A replay run
    // gets a cadence that never makes the projection durable on its own.
    let write_profile = |profile: Option<&str>| {
        let named = profile.map_or(String::new(), |p| format!("profile = \"{p}\"\n"));
        let cadence = if profile.is_none_or(|p| p == "journaled-replay-v1") {
            "projection_durable_commits = 4294967295\n\
             projection_durable_records = 4294967295\n\
             projection_durable_ms = 3600000\n"
        } else {
            ""
        };
        let text = template.replace(
            "[journal]\nroot",
            &format!("[journal]\n{named}{cadence}root"),
        );
        std::fs::write(&path, text).expect("write");
    };
    write_profile(Some("journaled-strict-v1"));
    assert_eq!(run(&path, &["init"]).code, Some(0));

    const PER_RUN: u64 = 20;
    let runs = [
        Some("journaled-strict-v1"),
        None,
        Some("journaled-strict-v1"),
        Some("journaled-replay-v1"),
        None,
        // Reads only: the last default run's puts, after its kill.
        Some("journaled-strict-v1"),
    ];
    let last = runs.len() - 1;
    let mut written = 0u64;
    for (run_no, profile) in runs.into_iter().enumerate() {
        write_profile(profile);
        let daemon = start(&path);
        leads_again(&daemon);
        let caller = Caller::bind(&daemon, &ca, &ring, [0x50 + run_no as u8; 16]).await;
        let mut id = 0u64;
        // Every put answered by an earlier run, under whichever profile.
        for i in 1..=written {
            id += 1;
            let key = format!("k{i}");
            let answer = ask(&caller.connection, &caller.range(id, key.as_bytes()))
                .await
                .unwrap_or_else(|| {
                    panic!("run {run_no} ({profile:?}) answered\n{}", daemon.said())
                });
            assert_eq!(
                read_value(&answer).as_deref(),
                Some(format!("v{i}").as_bytes()),
                "run {run_no} ({profile:?}) lost put {i}\n{}",
                daemon.said()
            );
        }
        let puts = if run_no == last { 0 } else { PER_RUN };
        for i in written + 1..=written + puts {
            id += 1;
            let key = format!("k{i}");
            let value = format!("v{i}");
            let answer = ask(
                &caller.connection,
                &caller.put(id, key.as_bytes(), value.as_bytes()),
            )
            .await
            .unwrap_or_else(|| panic!("run {run_no} ({profile:?}) answered\n{}", daemon.said()));
            assert!(
                matches!(
                    response_of(&answer).outcome,
                    coord_types::wire_v1::OutcomeV1::Ok { .. }
                ),
                "run {run_no} ({profile:?}) refused put {i}\n{}",
                daemon.said()
            );
        }
        written += puts;
        if profile.is_none_or(|p| p == "journaled-replay-v1") {
            // A snapshot after the last put: every journaled record
            // applied, and the projection durable below them, so the kill
            // loses working commits the next start must replay.
            let since = daemon.said().len();
            let working = |said: &str| {
                said.get(since..).unwrap_or_default().lines().any(|line| {
                    let Some(json) = line.strip_prefix("metrics ") else {
                        return false;
                    };
                    let Ok(snapshot) = serde_json::from_str::<serde_json::Value>(json) else {
                        return false;
                    };
                    let frontiers = &snapshot["frontiers"]["Observed"];
                    let (Some(journal), Some(applied), Some(durable)) = (
                        frontiers["journal"].as_u64(),
                        frontiers["materialized"].as_u64(),
                        frontiers["projection_durable"].as_u64(),
                    ) else {
                        return false;
                    };
                    applied == journal && durable < applied
                })
            };
            assert!(
                daemon.waits_until(10, working),
                "run {run_no} ({profile:?}) never showed its puts applied past the durable \
                 frontier\n{}",
                daemon.said()
            );
        }
        // Ended by SIGKILL, with no shutdown.
        drop(caller);
        drop(daemon);
    }
}

/// A running node publishes its own recovery baseline, reclaims the
/// journal prefix it represents, and comes back on it.
///
/// This is task-j04's composition on the serving path rather than in a
/// harness: the image is of the projection this daemon actually
/// materialized, the pointer goes into the journal this daemon actually
/// writes, and the prefix that is retired is the one it no longer needs.
/// Every piece is checked separately in `coord-checkpoint`; what this
/// holds is that a running daemon does it at all, and that having done
/// it the node still serves.
///
/// The last part is the one worth having. Retiring a prefix is the only
/// operation in the system that deliberately destroys durable history,
/// so the question a test has to answer is not "did it publish" but
/// "does the node still know what it promised afterwards" -- and the
/// evidence for that is the same invocation being answered the same
/// way by a process that started from the image plus what the journal
/// still holds.
///
/// It runs under each profile, named, so neither depends on which one is
/// the default.
async fn a_node_publishes_its_own_baseline_and_comes_back_on_it(name: &str, profile: &str) {
    let dir = workspace(name);
    let ca = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Voter);
    genesis_of(&dir, 1, Some(&ca.node_spki));
    let ring = sts_keys(&dir);
    let path = config_only(&dir);
    let text = std::fs::read_to_string(&path).expect("read");
    let text = text.replace(
        "[journal]\nroot",
        &format!("[journal]\nprofile = \"{profile}\"\nroot"),
    );
    assert!(text.contains(profile), "{text}");
    std::fs::write(&path, text).expect("write");
    checkpoint_after(&path, 1);
    assert_eq!(run(&path, &["init"]).code, Some(0));

    let first = {
        let daemon = start(&path);
        let caller = Caller::bind(&daemon, &ca, &ring, [0x44; 16]).await;
        let answer = ask(&caller.connection, &caller.put(1, b"k", b"v"))
            .await
            .unwrap_or_else(|| panic!("the daemon answered the request\n{}", daemon.said()));
        // The cycle ran, and it ran all the way: the pointer is durable
        // and the prefix it represents is gone from the journal. A
        // publication that could not retire would say `retired=false`,
        // which is a legitimate outcome of the operation and not of
        // this one -- nothing here fails the compaction.
        assert!(
            daemon.waits_to_say("retired=true"),
            "the daemon never published a recovery checkpoint\n{}",
            daemon.said()
        );
        // And it says how long each of its steps took, so a run whose
        // publications grow shows which step grew (task-d55).
        let said = daemon.said();
        let line = said
            .lines()
            .find(|line| line.starts_with("checkpoint ") && line.contains("retired=true"))
            .expect("the publication's line");
        for phase in [
            " took_ms=",
            " loop_ms=",
            " pin_ms=",
            " export_ms=",
            " write_ms=",
            " drain_ms=",
            " sync_ms=",
            " append_ms=",
            " retire_ms=",
            " queued_ms=",
            " reclaim_ms=",
        ] {
            assert!(line.contains(phase), "no{phase} in {line}");
        }
        let value_of = |key: &str| {
            line.split(key)
                .nth(1)
                .and_then(|rest| rest.split_whitespace().next())
                .unwrap_or_else(|| panic!("no{key} in {line}"))
        };
        // A voter publishes its pointer on the journal worker (task-d66):
        // from the queue to the outcome, the group it rode and the
        // retirement after it.
        assert!(value_of(" queued_ms=").parse::<f64>().is_ok(), "{line}");
        // So the domain thread ran none of the journal's steps, and has
        // no time of its own over them to give, where on the calling
        // thread it is read on Linux.
        for step in ["drain", "sync", "append", "retire"] {
            for of in ["cpu", "runq"] {
                let key = format!(" {step}_{of}_ms=");
                assert_eq!(value_of(&key), "-", "{key} in {line}");
            }
        }
        response_of(&answer)
    };

    // Images do not accumulate. Step 5 of the publication order
    // reclaims what a newer baseline supersedes, and a node that
    // published without reclaiming would fill its disk with the history
    // it had just decided it did not need.
    //
    // Two, not one, because stopping the daemon can land between the
    // pointer becoming durable and the cleanup finishing -- the
    // "trim complete, old cleanup interrupted" row of the crash matrix,
    // where the selected image plus the suffix suffice and the leftover
    // is garbage the next publication collects. What must never happen
    // is one image per publication, and this daemon published many.
    //
    // Images only. A `.pending-` directory is a write that was
    // interrupted, and it is not an image: nothing selects it, and the
    // next publication reclaims it along with the superseded images. A
    // `history-` directory is a segment of executed history that images
    // name, not an image either.
    let images: Vec<_> = std::fs::read_dir(dir.join("checkpoints"))
        .expect("the daemon created its checkpoint directory")
        .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
        .filter(|name| !name.starts_with(".pending-") && !name.starts_with("history-"))
        .collect();
    assert!(
        (1..=2).contains(&images.len()),
        "the checkpoint directory holds {} images: {images:?}",
        images.len()
    );

    // A different process, on a journal whose prefix has been retired.
    // It says which baseline it recovers from, and it says it before it
    // serves -- an image this node published and can no longer load is
    // the loss of a durable prefix, and the startup line is where that
    // has to surface.
    let report = start_and_report(&path);
    let baseline = report
        .lines()
        .find_map(|line| line.split("baseline=").nth(1))
        .and_then(|v| v.split_whitespace().next())
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or_else(|| panic!("the daemon reported no baseline:\n{report}"));
    assert!(
        baseline > 0,
        "the daemon came back on no baseline at all:\n{report}"
    );

    // And it still knows what it promised. The retained record that
    // answers this retry was materialized into the projection before
    // the image was taken, so it is inside the image; the journal no
    // longer holds the records that produced it.
    let daemon = start(&path);
    leads_again(&daemon);
    let caller = Caller::bind(&daemon, &ca, &ring, [0x44; 16]).await;
    let answer = ask(&caller.connection, &caller.put(1, b"k", b"v"))
        .await
        .unwrap_or_else(|| panic!("the daemon answered the retry\n{}", daemon.said()));
    let again = response_of(&answer);
    assert_eq!(
        again.command_id, first.command_id,
        "the same invocation became a different command after a reclaimed prefix"
    );
    assert_eq!(
        again.outcome, first.outcome,
        "the node answered differently once its journal prefix was reclaimed"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_publishes_its_own_baseline_and_comes_back_on_it_under_strict() {
    a_node_publishes_its_own_baseline_and_comes_back_on_it(
        "baseline-strict",
        "journaled-strict-v1",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_publishes_its_own_baseline_and_comes_back_on_it_under_replay() {
    a_node_publishes_its_own_baseline_and_comes_back_on_it(
        "baseline-replay",
        "journaled-replay-v1",
    )
    .await;
}

/// `coordd inspect` says what this node's credential is, and starts
/// nothing (task-58).
///
/// The operator-facing half of the credential lifecycle. A peer that
/// refuses a binding tells this node only that it was refused, which is
/// the right amount to tell it; replacing a node is done here, so the
/// distinctions have to be readable here -- "requires-commit
/// committed=1 presented=2" instead of a handshake that fails for
/// reasons the node cannot see.
#[test]
fn inspect_reports_the_credential_against_committed_membership_and_starts_nothing() {
    let dir = workspace("inspect");
    let ca = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Voter);
    genesis_of(&dir, 1, Some(&ca.node_spki));
    let _ = sts_keys(&dir);
    let path = config_only(&dir);

    // The committed generation presenting the committed key: a renewal,
    // which is what a node running normally always is.
    let report = run(&path, &["inspect"]);
    assert_eq!(report.code, Some(0), "{}", report.err);
    assert!(
        report.out.contains("state=renewal"),
        "expected a renewal:\n{}",
        report.out
    );
    assert!(
        report.out.contains("renewal=wait") || report.out.contains("renewal=due"),
        "expected a renewal decision:\n{}",
        report.out
    );
    // Inspecting is not starting: nothing was created, and a node whose
    // credential is wrong must be inspectable without first being
    // repaired.
    assert!(!dir.join("state").exists(), "inspect created a store");
    assert!(!dir.join("journal").exists(), "inspect created a journal");

    // A leaf at the next generation. The certificate is perfectly
    // valid; what is missing is the committed configuration that makes
    // this generation the voter.
    replace_leaves(&dir, &ca, 2);
    let report = run(&path, &["inspect"]);
    assert_eq!(report.code, Some(0), "{}", report.err);
    assert!(
        report
            .out
            .contains("state=requires-commit committed=1 presented=2"),
        "expected a replacement awaiting its commit:\n{}",
        report.out
    );
    // And the daemon refuses to serve under it rather than starting as
    // a voter nothing committed -- for that, and not because its
    // collector's leaf is at another generation.
    let refused = run(&path, &[]);
    assert_eq!(refused.code, Some(2), "{}", refused.out);
    assert!(
        !refused.err.contains("collector certificate"),
        "refused for the collector's leaf, not the node's: {}",
        refused.err
    );

    // The other direction: the configuration moved on and this disk did
    // not. A clone restored from before a replacement is exactly this,
    // and it is the case where serving anyway means a replaced node
    // voting twice.
    genesis_of_incarnation(&dir, &ca.node_spki, 2);
    let stale = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Voter);
    genesis_of_incarnation(&dir, &stale.node_spki, 2);
    let report = run(&path, &["inspect"]);
    assert_eq!(report.code, Some(0), "{}", report.err);
    assert!(
        report.out.contains("state=stale committed=2 presented=1"),
        "expected a stale credential:\n{}",
        report.out
    );
    let refused = run(&path, &[]);
    assert_eq!(refused.code, Some(2), "{}", refused.out);
    assert!(
        !refused.err.contains("collector certificate"),
        "refused for the collector's leaf, not the node's: {}",
        refused.err
    );
}

/// A node whose own certificate is an observer's naming a committed
/// voter: `inspect` says so, and the node refuses to start, rather than
/// starting to be refused by every peer with nothing said on its own
/// side (design Section 10.1). The same certificate for a node no voter
/// holds is reported as what it is.
#[test]
fn an_observer_certificate_naming_a_committed_voter_is_named_on_its_own_node() {
    let dir = workspace("observer-names-voter");
    let voter = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Voter);
    genesis_of(&dir, 3, Some(&voter.node_spki));
    let _ = sts_keys(&dir);
    let path = config_only(&dir);
    let config = std::fs::read_to_string(&path).expect("config");
    assert!(config.contains("role = \"voter-frontend-observer\""));
    std::fs::write(
        &path,
        config.replace(
            "role = \"voter-frontend-observer\"",
            "role = \"frontend-observer\"",
        ),
    )
    .expect("config");

    let _ = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Observer);
    let report = run(&path, &["inspect"]);
    assert_eq!(report.code, Some(0), "{}", report.err);
    assert!(
        report
            .out
            .contains("role=Observer state=names-a-committed-voter"),
        "expected the role named:\n{}",
        report.out
    );
    let refused = run(&path, &[]);
    assert_eq!(refused.code, Some(2), "{}", refused.out);
    assert!(
        refused.err.contains("a committed voter"),
        "refused for another reason: {}",
        refused.err
    );
    assert!(
        !dir.join("state").exists(),
        "a refused node created a store"
    );

    // The control: an observer of a node no voter holds.
    let _ = credentials(&dir, 9, coord_types::wire_v1::PeerRole::Observer);
    let report = run(&path, &["inspect"]);
    assert_eq!(report.code, Some(0), "{}", report.err);
    assert!(
        report.out.contains("role=Observer state=not-a-voter"),
        "{}",
        report.out
    );
}

/// A genesis committing voter one at `incarnation`.
fn genesis_of_incarnation(dir: &Path, voter_one_key: &[u8], incarnation: u64) {
    let manifest = serde_json::json!({
        "cluster": hex(&CLUSTER),
        "domain": hex(&DOMAIN),
        "epoch": 1,
        "voters": [{
            "node": hex(&[1u8; 16]),
            "incarnation": incarnation,
            "public_key": b64url(voter_one_key),
        }],
        "issuer_roots": [b64url(&[0xca; 8])],
        "wif_rules": [{ "issuer": "test" }],
        "admin": hex(&[0xa; 16]),
        "protocol_version": 1,
    });
    write_genesis(dir, &manifest);
}

/// A replacement whose first start fails after it has begun finishes on
/// the next start instead of quarantining the node.
///
/// The start here stops at the checkpoint directory, which is opened
/// after both of the adoption's durable writes; a stop *between* those
/// two writes is `store::tests::an_adoption_stopped_between_its_two_writes_finishes_on_the_next_start`,
/// which is where their order is held while no replacement can reach
/// `coordd` end to end.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "pending a committed reconfiguration path: a key replacement is a committed lifecycle transition (design Section 20.4), and the genesis pin admits no edited manifest, so it cannot be driven through coordd yet"]
async fn a_replacement_whose_first_start_fails_finishes_on_the_next_start() {
    let dir = workspace("replace-interrupted");
    let ca = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Voter);
    genesis_of(&dir, 1, Some(&ca.node_spki));
    let ring = sts_keys(&dir);
    let path = config_only(&dir);
    checkpoint_after(&path, 1);
    assert_eq!(run(&path, &["init"]).code, Some(0));

    let first = {
        let daemon = start(&path);
        let caller = Caller::bind(&daemon, &ca, &ring, [0x59; 16]).await;
        let answer = ask(&caller.connection, &caller.put(1, b"k", b"v"))
            .await
            .unwrap_or_else(|| panic!("the daemon answered the request\n{}", daemon.said()));
        response_of(&answer)
    };

    let next = replace_leaves(&dir, &ca, 2);
    genesis_of_incarnation(&dir, &next, 2);

    // The replacement's first start stops partway: something that is not
    // a directory where its checkpoints are, which it finds after the
    // adoption has begun.
    let checkpoints = dir.join("checkpoints");
    let aside = dir.join("checkpoints.aside");
    std::fs::rename(&checkpoints, &aside).expect("move the checkpoints aside");
    std::fs::write(&checkpoints, b"not a directory").expect("obstruct");
    let stopped = run(&path, &[]);
    assert_eq!(stopped.code, Some(2), "{}{}", stopped.out, stopped.err);
    assert!(
        stopped.err.contains("checkpoint directory"),
        "the start did not stop where this test stops it: {}",
        stopped.err
    );

    // The next start finishes the adoption and serves the same answer.
    std::fs::remove_file(&checkpoints).expect("clear");
    std::fs::rename(&aside, &checkpoints).expect("restore the checkpoints");
    let daemon = start(&path);
    let caller = Caller::bind(&daemon, &ca, &ring, [0x59; 16]).await;
    let answer = ask(&caller.connection, &caller.put(1, b"k", b"v"))
        .await
        .unwrap_or_else(|| panic!("the finished replacement did not serve\n{}", daemon.said()));
    let again = response_of(&answer);
    assert_eq!(again.command_id, first.command_id);
    assert_eq!(
        again.outcome, first.outcome,
        "an interrupted replacement came back on other state"
    );
}

/// An authorized key replacement keeps this node's durable state, and a
/// disk that was left behind by one does not come back (task-58; design
/// Sections 10.4, 20.4).
///
/// The two halves are the same stamp read in the two directions. A node
/// whose voting key is replaced is the same replica: its journal, the
/// checkpoints it published and its epoch metadata are what the new
/// generation has to serve from, and refusing them would make every
/// authorized replacement a restore from nothing. A node whose disk was
/// cloned or restored from *before* a replacement is not the current
/// replica at all, and serving from it is a replaced voter voting.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "pending a committed reconfiguration path: a key replacement is a committed lifecycle transition (design Section 20.4), and the genesis pin admits no edited manifest, so it cannot be driven through coordd yet"]
async fn an_authorized_replacement_keeps_the_state_and_a_left_behind_disk_does_not() {
    let dir = workspace("replace");
    let ca = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Voter);
    genesis_of(&dir, 1, Some(&ca.node_spki));
    let ring = sts_keys(&dir);
    let path = config_only(&dir);
    checkpoint_after(&path, 1);
    assert_eq!(run(&path, &["init"]).code, Some(0));

    let first = {
        let daemon = start(&path);
        let caller = Caller::bind(&daemon, &ca, &ring, [0x58; 16]).await;
        let answer = ask(&caller.connection, &caller.put(1, b"k", b"v"))
            .await
            .unwrap_or_else(|| panic!("the daemon answered the request\n{}", daemon.said()));
        response_of(&answer)
    };

    // Keep the credential this node held, so the other direction can be
    // tried with it afterwards.
    let retired = std::fs::read(dir.join("node.pem")).expect("cert");
    let retired_key = std::fs::read(dir.join("node.key")).expect("key");

    // The replacement: a new leaf at the next generation, and a
    // configuration that commits it. Both are needed -- a certificate
    // nothing committed is refused, and a commitment to a key this node
    // does not hold is refused too.
    let next = replace_leaves(&dir, &ca, 2);
    genesis_of_incarnation(&dir, &next, 2);

    // It comes back on its own state, and says so: the adoption is a
    // durable step and an operator replacing a node has to be able to
    // see that it happened.
    let report = start_and_report(&path);
    assert!(
        report.contains("adopted this node's durable state from incarnation 1 under 2"),
        "the replacement did not adopt this node's state:\n{report}"
    );
    let daemon = start(&path);
    let caller = Caller::bind(&daemon, &ca, &ring, [0x58; 16]).await;
    let answer = ask(&caller.connection, &caller.put(1, b"k", b"v"))
        .await
        .unwrap_or_else(|| panic!("the daemon answered the retry\n{}", daemon.said()));
    let again = response_of(&answer);
    assert_eq!(
        again.command_id, first.command_id,
        "the same invocation became a different command after an authorized replacement"
    );
    assert_eq!(
        again.outcome, first.outcome,
        "the node answered differently after an authorized replacement"
    );
    drop(daemon);

    // And the other direction. The retired credential is perfectly
    // valid and names this very replica; what it does not name is the
    // committed generation, and the root has moved past it. The node
    // refuses to start rather than serving as the voter it no longer
    // is.
    std::fs::write(dir.join("node.pem"), &retired).expect("cert");
    write_key(&dir.join("node.key"), &retired_key);
    let refused = run(&path, &[]);
    assert_eq!(
        refused.code,
        Some(2),
        "a replaced node started on its old credential:\n{}{}",
        refused.out,
        refused.err
    );
    // Told as what it is, so an operator does not read a fenced disk as
    // a broken one.
    let report = run(&path, &["inspect"]);
    assert!(
        report.out.contains("state=stale committed=2 presented=1"),
        "inspect did not name the left-behind credential:\n{}",
        report.out
    );
}

/// A replacement handed to a node as an edited genesis manifest is a
/// genesis quarantine, and it is refused before anything is adopted.
///
/// Adoption is durable and one-way: it carries the journal's stream and
/// advances the projection's manifest, after which the previous
/// credential is fenced. A start that adopted first and checked the pin
/// afterwards would be refused *and* have moved the store, so restoring
/// the manifest the node was initialized under would leave it fenced
/// under its own credential. The pin is checked on the generation as it
/// is stamped, so restoring the manifest and the credential serves the
/// same answer as before.
#[tokio::test(flavor = "multi_thread")]
async fn a_replacement_in_an_edited_genesis_is_quarantined_before_anything_is_adopted() {
    let dir = workspace("replace-pinned");
    let ca = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Voter);
    genesis_of(&dir, 1, Some(&ca.node_spki));
    let ring = sts_keys(&dir);
    let path = config_only(&dir);
    assert_eq!(run(&path, &["init"]).code, Some(0));

    let first = {
        let daemon = start(&path);
        let caller = Caller::bind(&daemon, &ca, &ring, [0x5a; 16]).await;
        let answer = ask(&caller.connection, &caller.put(1, b"k", b"v"))
            .await
            .unwrap_or_else(|| panic!("the daemon answered the request\n{}", daemon.said()));
        response_of(&answer)
    };

    let manifest = std::fs::read(dir.join("genesis.json")).expect("manifest");
    let retired = std::fs::read(dir.join("node.pem")).expect("cert");
    let retired_key = std::fs::read(dir.join("node.key")).expect("key");
    let retired_collector = std::fs::read(dir.join("collector.pem")).expect("collector cert");
    let retired_collector_key = std::fs::read(dir.join("collector.key")).expect("collector key");
    let next = replace_leaves(&dir, &ca, 2);
    genesis_of_incarnation(&dir, &next, 2);

    let refused = run(&path, &[]);
    assert_eq!(refused.code, Some(2), "{}{}", refused.out, refused.err);
    assert!(
        refused.err.contains("genesis quarantine"),
        "the refusal did not say why: {}",
        refused.err
    );
    assert!(
        !refused.out.contains("adopted"),
        "a start adopted under a genesis it then refused:\n{}",
        refused.out
    );

    std::fs::write(dir.join("genesis.json"), manifest).expect("restore the manifest");
    std::fs::write(dir.join("node.pem"), &retired).expect("cert");
    // Already PEM, and the file keeps the permissions `write_key` gave it.
    std::fs::write(dir.join("node.key"), &retired_key).expect("key");
    std::fs::write(dir.join("collector.pem"), &retired_collector).expect("collector cert");
    std::fs::write(dir.join("collector.key"), &retired_collector_key).expect("collector key");
    let daemon = start(&path);
    leads_again(&daemon);
    let caller = Caller::bind(&daemon, &ca, &ring, [0x5a; 16]).await;
    let answer = ask(&caller.connection, &caller.put(1, b"k", b"v"))
        .await
        .unwrap_or_else(|| panic!("the restored node did not serve\n{}", daemon.said()));
    let again = response_of(&answer);
    assert_eq!(again.command_id, first.command_id);
    assert_eq!(
        again.outcome, first.outcome,
        "the refused replacement moved this node's state"
    );
}

/// Replace this node's leaves with ones at `incarnation`, each under a
/// new key, as a committed replacement issues them; the new node leaf's
/// SubjectPublicKeyInfo, for the genesis that commits it.
///
/// Both leaves, because both name the node: a collector leaf left at the
/// old incarnation is refused at start as not this node's collector.
fn replace_leaves(dir: &Path, ca: &Ca, incarnation: u64) -> Vec<u8> {
    let (node, key) = ca.issue_at(
        SERVER_NAME,
        CLUSTER,
        1,
        coord_types::wire_v1::PeerRole::Voter,
        incarnation,
    );
    std::fs::write(dir.join("node.pem"), pem("CERTIFICATE", node.der())).expect("cert");
    write_key(&dir.join("node.key"), &key.serialize_der());
    let (collector, key) = ca.issue_at(
        SERVER_NAME,
        CLUSTER,
        1,
        coord_types::wire_v1::PeerRole::Frontend,
        incarnation,
    );
    std::fs::write(
        dir.join("collector.pem"),
        pem("CERTIFICATE", collector.der()),
    )
    .expect("collector cert");
    write_key(&dir.join("collector.key"), &key.serialize_der());
    spki_of(node.der())
}

/// Write a private key with the permissions the daemon insists on.
fn write_key(path: &Path, der: &[u8]) {
    std::fs::write(path, pem("PRIVATE KEY", der)).expect("key");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).expect("chmod");
    }
}

/// A backup restores a new cluster and refuses to restore the old one
/// (task-59; design Sections 5.4, 7.4, 17.16).
///
/// The whole runbook end to end on a real node: back up a running
/// domain's state, verify the backup off the disk, refuse the restore
/// without a fencing attestation and under the source identity, and
/// then restore a *different* cluster from the same bytes.
#[tokio::test(flavor = "multi_thread")]
async fn a_backup_restores_a_new_cluster_and_refuses_to_restore_the_old_one() {
    let dir = workspace("backup");
    let ca = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Voter);
    genesis_of(&dir, 1, Some(&ca.node_spki));
    let ring = sts_keys(&dir);
    let path = config_only(&dir);
    assert_eq!(run(&path, &["init"]).code, Some(0));

    // Something worth restoring.
    {
        let daemon = start(&path);
        let caller = Caller::bind(&daemon, &ca, &ring, [0x59; 16]).await;
        ask(&caller.connection, &caller.put(1, b"k", b"v"))
            .await
            .unwrap_or_else(|| panic!("the daemon answered the request\n{}", daemon.said()));
    }

    let out = dir.join("backup");
    let taken = run(&path, &["backup", "--out", out.to_str().unwrap()]);
    assert_eq!(taken.code, Some(0), "{}", taken.err);
    assert!(
        taken.out.contains("recovery_point position="),
        "the backup did not state its recovery point:\n{}",
        taken.out
    );

    // A backup is never written over one. For the duration of an
    // overwrite there would be neither the old backup nor a complete
    // new one, and a backup is exactly the thing that must not be
    // unavailable at the moment it is wanted.
    let twice = run(&path, &["backup", "--out", out.to_str().unwrap()]);
    assert_eq!(
        twice.code,
        Some(2),
        "a backup was written over an existing one:\n{}",
        twice.out
    );

    // A backup is verified from anywhere, including from a machine
    // whose own store is the one that was lost.
    let verified = run(&path, &["verify", "--dir", out.to_str().unwrap()]);
    assert_eq!(verified.code, Some(0), "{}", verified.err);
    assert!(verified.out.contains("backup verified chunks="));
    // And it prints what a successor's genesis names of it (#390).
    assert!(
        verified.out.contains(&format!(
            "successor genesis restores abandoned={} backup=",
            hex(&CLUSTER)
        )),
        "the verification did not say what a successor's genesis names:\n{}",
        verified.out
    );

    // And from a machine that is a voter of no cluster: the recovery
    // host's certificate need not be one the committed configuration
    // names, because nothing about a backup's integrity depends on who
    // is asking. Placement refuses this configuration; verification
    // does not go through placement.
    let elsewhere = workspace("backup-elsewhere");
    let elsewhere_config = config(&elsewhere);
    credentials(&elsewhere, 9, coord_types::wire_v1::PeerRole::Voter);
    let stranger = run(&elsewhere_config, &["--check"]);
    assert_eq!(
        stranger.code,
        Some(2),
        "the recovery host is placeable, so this proves nothing:\n{}",
        stranger.out
    );
    let verified = run(
        &elsewhere_config,
        &["verify", "--dir", out.to_str().unwrap()],
    );
    assert_eq!(
        verified.code,
        Some(0),
        "a backup could not be verified from a machine that is not a voter:\n{}",
        verified.err
    );
    assert!(verified.out.contains("backup verified chunks="));

    // A backup index repointed at different bytes fails verification
    // rather than at the restore.
    let tampered = dir.join("tampered");
    copy_tree(&out, &tampered);
    let chunk = tampered.join("chunk-000000");
    let mut bytes = std::fs::read(&chunk).expect("chunk");
    let last = bytes.len() - 1;
    bytes[last] ^= 0xff;
    std::fs::write(&chunk, &bytes).expect("chunk");
    let refused = run(&path, &["verify", "--dir", tampered.to_str().unwrap()]);
    assert_eq!(refused.code, Some(2), "{}", refused.out);

    // The manifest an operator reads, and the attestation they write
    // from it.
    let manifest: serde_json::Value =
        serde_json::from_slice(&std::fs::read(out.join("backup.json")).expect("manifest"))
            .expect("json");
    let root = manifest["root"].clone();

    // The successor: a different cluster, with its own genesis and its
    // own credentials.
    let new_dir = workspace("backup-successor");
    let new_cluster = [0xc5u8; 16];
    let new_ca = credentials_of_cluster(
        &new_dir,
        new_cluster,
        1,
        coord_types::wire_v1::PeerRole::Voter,
    );
    genesis_of_cluster(&new_dir, new_cluster, &new_ca.node_spki);
    let _ = sts_keys(&new_dir);
    let new_path = config_only(&new_dir);

    // Without an attestation there is nothing to restore under: the
    // isolation is an action outside this system and the restore will
    // not assume it happened.
    let unfenced = dir.join("unfenced.json");
    std::fs::write(&unfenced, b"{}").expect("write");
    let refused = run(
        &new_path,
        &[
            "restore",
            "--dir",
            out.to_str().unwrap(),
            "--fencing",
            unfenced.to_str().unwrap(),
        ],
    );
    assert_eq!(refused.code, Some(2), "{}", refused.out);

    // An attestation for the old cluster's own identity is a restore in
    // place, which is the one thing that makes a rewound history
    // indistinguishable from the live one.
    let in_place = fencing_file(&dir, "in-place.json", CLUSTER, CLUSTER, &root);
    let refused = run(
        &path,
        &[
            "restore",
            "--dir",
            out.to_str().unwrap(),
            "--fencing",
            in_place.to_str().unwrap(),
        ],
    );
    assert_eq!(
        refused.code,
        Some(2),
        "a restore in place was carried out:\n{}",
        refused.out
    );

    // A successor's genesis names the backup it restores (#390). Under
    // one that doesn't, the restore is refused before anything is
    // written, and the refusal says what to name.
    let attestation = fencing_file(&dir, "fencing.json", CLUSTER, new_cluster, &root);
    let restore_args = [
        "restore",
        "--dir",
        out.to_str().unwrap(),
        "--fencing",
        attestation.to_str().unwrap(),
    ];
    let unnamed = run(&new_path, &restore_args);
    assert_eq!(unnamed.code, Some(2), "{}", unnamed.out);
    assert!(
        unnamed.err.contains("\"restores\"") && unnamed.err.contains(&hex(&CLUSTER)),
        "the refusal did not say what the genesis must name:\n{}",
        unnamed.err
    );
    assert!(
        !new_dir.join("state").exists(),
        "a refused restore made a store"
    );
    // Nor under one naming another backup.
    let mut other = manifest.clone();
    other["root"] = serde_json::json!(vec![0x5au8; 32]);
    mark_successor(&new_dir, &other);
    let elsewhere = run(&new_path, &restore_args);
    assert_eq!(elsewhere.code, Some(2), "{}", elsewhere.out);
    assert!(
        elsewhere.err.contains("names a restore from cluster"),
        "{}",
        elsewhere.err
    );
    assert!(
        !new_dir.join("state").exists(),
        "a refused restore made a store"
    );
    mark_successor(&new_dir, &manifest);
    // Under the successor's genesis, `init` makes no store: it would be
    // an empty voter below the backup's boundary.
    let inited = run(&new_path, &["init"]);
    assert_eq!(inited.code, Some(2), "{}", inited.out);
    assert!(
        inited.err.contains("coordd restore"),
        "the refusal did not say what makes this store:\n{}",
        inited.err
    );
    assert!(
        !new_dir.join("state").exists(),
        "a refused init made a store"
    );

    // The real one. Planning writes nothing and says what will be lost.
    let planned = run(
        &new_path,
        &[
            "restore",
            "--dir",
            out.to_str().unwrap(),
            "--fencing",
            attestation.to_str().unwrap(),
            "--plan",
        ],
    );
    assert_eq!(planned.code, Some(0), "{}", planned.err);
    assert!(
        planned.out.contains("nothing was written"),
        "a planned restore wrote something:\n{}",
        planned.out
    );
    assert!(
        planned.out.contains(
            "disposition kv=restored-at-boundary retries=restored-at-boundary \
             configurations=not-carried sessions=invalidated leases=revoked \
             watches=resynchronized"
        ),
        "the plan did not state every disposition:\n{}",
        planned.out
    );
    assert!(!new_dir.join("state").exists(), "the plan created a store");

    let restored = run(
        &new_path,
        &[
            "restore",
            "--dir",
            out.to_str().unwrap(),
            "--fencing",
            attestation.to_str().unwrap(),
        ],
    );
    assert_eq!(restored.code, Some(0), "{}", restored.err);
    assert!(
        restored.out.contains("restored rows="),
        "the restore said nothing about what it wrote:\n{}",
        restored.out
    );

    // And the new cluster comes up on the restored state, under its
    // own identity: the generation attaches to its journal, the
    // frontiers agree and it reports itself live.
    let report = start_and_report(&new_path);
    assert!(
        report.contains("phase=live"),
        "the restored cluster did not come up:\n{report}"
    );
    assert!(
        report.contains("journaled_through="),
        "the restored projection never attached:\n{report}"
    );

    // Restoring a second time onto the same node is refused: a restore
    // writes a whole cluster's state and has nothing to merge with.
    let again = run(&new_path, &restore_args);
    assert_eq!(again.code, Some(2), "{}", again.out);
    // And `init` finds nothing to finish.
    let inited = run(&new_path, &["init"]);
    assert_eq!(inited.code, Some(2), "{}", inited.out);
    assert!(inited.err.contains("already initialized"), "{}", inited.err);
}

/// One backup restores every voter of a three-voter successor, and the
/// three serve the restored state and agree past it (#307; task-d27's
/// note on a restore's boundary).
///
/// The runbook fills one node. A voter of the successor that started
/// from `init` instead would hold nothing at or below the backup's
/// boundary, and no donor can serve it those commands with a decided
/// record, because a shared checkpoint carries none. So until task-d32
/// every voter of a successor is restored from the same backup, under
/// the same attestation, each on its own configuration. This is that
/// flow end to end.
#[tokio::test(flavor = "multi_thread")]
async fn one_backup_restores_every_voter_of_a_successor() {
    // Three voters on both sides, so that a release build serves them
    // too: it refuses the one-voter test profile. The same setup as
    // #313 T10's negative tests below, with no voter `init`ed.
    let successor = successor_with_inited("restore-every-voter", &[]).await;
    // Each voter serves what the backup held, and the three agree on
    // writes past the boundary.
    let first = restored_pair_serves(&successor, [1, 2], 0, 1).await;
    restored_pair_serves(&successor, [3, 1], 1, first).await;
}

/// The same, of a domain that decided by frame (TIP-0003). A backup carries no frame
/// log and no activation, so the successor starts by command and goes over in its turn.
#[tokio::test(flavor = "multi_thread")]
async fn a_backup_of_a_domain_by_frame_restores_every_voter() {
    let successor = successor_of("restore-by-frame", &[], true).await;
    let first = restored_pair_serves(&successor, [1, 2], 0, 1).await;
    let MixedSuccessor { cluster, running } = &successor;
    assert!(!running.iter().any(|node| decides_by_frame(&node.said())));
    goes_over_to_frames(cluster, running).await;
    restored_pair_serves(&successor, [3, 1], 1, first).await;
}

/// A successor of three voters made from one backup, with the voters
/// numbered in `inited` brought up with `coordd init` by mistake and the
/// others restored, all started and linked (#313 T10). The backup holds
/// `k` = `v`, written through the old cluster.
struct MixedSuccessor {
    cluster: Cluster,
    running: Vec<Running>,
}

async fn successor_with_inited(name: &str, inited: &[usize]) -> MixedSuccessor {
    successor_of(name, inited, false).await
}

async fn successor_of(name: &str, inited: &[usize], by_frame: bool) -> MixedSuccessor {
    let dir = workspace(name);
    let old = three_voters(&dir);
    for config in &old.configs {
        assert_eq!(run(config, &["init"]).code, Some(0), "each store is made");
    }
    {
        let running: Vec<Running> = old.configs.iter().map(|c| start(c)).collect();
        for node in &running {
            assert!(
                node.waits_to_say("voters submittable=2 of 2"),
                "{}",
                node.said()
            );
        }
        if by_frame {
            goes_over_to_frames(&old, &running).await;
        }
        let caller = Caller::bind(&running[0], &old.ca, &old.ring, [0x59; 16]).await;
        ask(&caller.connection, &caller.put(1, b"k", b"v"))
            .await
            .unwrap_or_else(|| panic!("the cluster answered the request\n{}", running[0].said()));
        let read = ask(&caller.connection, &caller.range(2, b"k"))
            .await
            .expect("voter 1 answered the read");
        assert_eq!(read_value(&read).as_deref(), Some(&b"v"[..]));
    }
    let out = dir.join("backup");
    let taken = run(&old.configs[0], &["backup", "--out", out.to_str().unwrap()]);
    assert_eq!(taken.code, Some(0), "{}", taken.err);
    let manifest: serde_json::Value =
        serde_json::from_slice(&std::fs::read(out.join("backup.json")).expect("manifest"))
            .expect("json");

    let new_dir = workspace(&format!("{name}-successor"));
    let new_cluster = [0xc8u8; 16];
    let cluster = three_voters_of(&new_dir, new_cluster);
    mark_successor(&new_dir, &manifest);
    let attestation = fencing_file(
        &dir,
        "fencing.json",
        CLUSTER,
        new_cluster,
        &manifest["root"],
    );
    for (n, config) in cluster.configs.iter().enumerate() {
        let made = if inited.contains(&(n + 1)) {
            // The successor's genesis refuses `init` (#390), so this
            // voter is `init`ed under one signed without the marker.
            let refused = run(config, &["init"]);
            assert_eq!(
                refused.code,
                Some(2),
                "voter {} was init'ed under the successor's genesis:\n{}",
                n + 1,
                refused.out
            );
            use_unmarked_genesis(config);
            run(config, &["init"])
        } else {
            run(
                config,
                &[
                    "restore",
                    "--dir",
                    out.to_str().unwrap(),
                    "--fencing",
                    attestation.to_str().unwrap(),
                ],
            )
        };
        assert_eq!(
            made.code,
            Some(0),
            "voter {} of the successor was not made:\n{}{}",
            n + 1,
            made.out,
            made.err
        );
    }
    let running: Vec<Running> = cluster.configs.iter().map(|c| start(c)).collect();
    for (n, node) in running.iter().enumerate() {
        assert!(
            node.waits_to_say("voters submittable=2 of 2"),
            "voter {} cannot submit to the other two:\n{}",
            n + 1,
            node.said()
        );
    }
    MixedSuccessor { cluster, running }
}

/// Every voter's output, for a failure message.
fn all_said(running: &[Running]) -> String {
    running
        .iter()
        .enumerate()
        .map(|(n, node)| format!("-- voter {} --\n{}", n + 1, node.said()))
        .collect::<Vec<_>>()
        .join("\n")
}

/// Whether a voter said it leads any ballot.
fn led_any(said: &str) -> bool {
    said.lines()
        .any(|line| line.starts_with("this voter leads ballot "))
}

/// Whether a voter's policy was ever fresh, at any point of what it
/// said: a voter that turned fresh and then stale again would have
/// served in between. [`policy_fresh`] is for waiting until one is.
fn ever_fresh(said: &str) -> bool {
    said.lines()
        .any(|line| line.contains("this voter's policy is fresh"))
}

/// The restored pair of `successor` (voters `pair`) serves the backup's
/// key from each of them and agrees on a write past `after`, a revision
/// (the backup's, or one an earlier round returned), and no voter
/// stopped. Each `round` binds its own sessions, so no answer of an
/// earlier round is a retry's. Returns the highest revision written.
async fn restored_pair_serves(
    successor: &MixedSuccessor,
    pair: [usize; 2],
    round: u8,
    after: u64,
) -> u64 {
    let MixedSuccessor { cluster, running } = successor;
    let mut highest = after;
    for (i, n) in pair.into_iter().enumerate() {
        let node = &running[n - 1];
        assert!(
            node.waits_until(60, policy_fresh),
            "restored voter {n} never turned fresh\n{}",
            all_said(running)
        );
        let session = 0x70 + 2 * round + i as u8;
        let caller = Caller::bind(node, &cluster.ca, &cluster.ring, [session; 16]).await;
        let read = ask(&caller.connection, &caller.range(1, b"k"))
            .await
            .unwrap_or_else(|| {
                panic!(
                    "restored voter {n} did not answer the read\n{}",
                    all_said(running)
                )
            });
        assert_eq!(
            read_value(&read).as_deref(),
            Some(&b"v"[..]),
            "restored voter {n} did not serve the backup's key\n{}",
            all_said(running)
        );
        let put = ask(
            &caller.connection,
            &caller.put(2, format!("k{n}").as_bytes(), b"w"),
        )
        .await
        .unwrap_or_else(|| {
            panic!(
                "the restored pair did not agree on a write\n{}",
                all_said(running)
            )
        });
        let response = response_of(&put);
        let revision = match response.outcome {
            coord_types::wire_v1::OutcomeV1::Ok {
                revision: Some(r), ..
            } => r.get(),
            _ => 0,
        };
        assert!(
            revision > after,
            "a write through restored voter {n} was answered {response:?}, not past revision {after}"
        );
        highest = highest.max(revision);
    }
    for (n, node) in running.iter().enumerate() {
        assert!(
            !node.said().contains("this node stopped"),
            "voter {} stopped\n{}",
            n + 1,
            node.said()
        );
    }
    highest
}

/// A voter `init`ed beside two restored voters can't win the successor's
/// election (#313 T10, the restore rule's negative test).
///
/// It holds nothing at or below the backup's boundary. Asked to
/// campaign, its candidate is refused as behind the voters it asks, so
/// it never leads, never serves, and the restored pair keeps serving
/// the backup's state.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn an_inited_voter_cannot_win_a_restored_successors_election() {
    let successor = successor_with_inited("t10-inited-campaigns", &[3]).await;
    let running = &successor.running;
    // The backup's one write is revision 1.
    let first = restored_pair_serves(&successor, [1, 2], 0, 1).await;

    let asked = std::process::Command::new("kill")
        .args(["-USR1", &running[2].child.id().to_string()])
        .status()
        .expect("kill runs");
    assert!(asked.success());
    assert!(
        running[2].waits_to_say("this voter was asked to campaign"),
        "{}",
        running[2].said()
    );
    assert!(
        running[2].waits_to_say("BehindVoters"),
        "the init'ed voter's campaign was not refused as behind\n{}",
        all_said(running)
    );
    // Long enough for a won campaign to have said so.
    std::thread::sleep(Duration::from_secs(10));
    assert!(
        !led_any(&running[2].said()),
        "the init'ed voter led a ballot\n{}",
        all_said(running)
    );
    assert!(
        !ever_fresh(&running[2].said()),
        "the init'ed voter's policy turned fresh, so it would serve\n{}",
        running[2].said()
    );
    // Writes still progress past the first round's, under new sessions.
    restored_pair_serves(&successor, [1, 2], 1, first).await;
}

/// The genesis leader `init`ed beside two restored voters can't lead
/// them (#313 T10).
///
/// A fresh store at the genesis ballot comes back leading it, with no
/// election. Before a restored store refused the genesis ballot, the
/// restored pair followed this one: the domain answered the backup's key
/// as absent, wrote from revision 1, and a restored voter stopped on a
/// release it had executed elsewhere. Now the pair refuses its ballot,
/// elects one of themselves, and serves the backup's state.
#[tokio::test(flavor = "multi_thread")]
async fn an_inited_genesis_leader_cannot_lead_restored_voters() {
    let successor = successor_with_inited("t10-inited-genesis-leader", &[1]).await;
    let running = &successor.running;
    assert!(
        running[0].waits_to_say("this voter leads ballot 0"),
        "the init'ed genesis leader did not come back leading the genesis ballot\n{}",
        running[0].said()
    );
    restored_pair_serves(&successor, [2, 3], 0, 1).await;
    for (n, node) in running.iter().enumerate().skip(1) {
        assert!(
            !node.said().contains("this voter follows ballot 0"),
            "restored voter {} followed the genesis ballot\n{}",
            n + 1,
            node.said()
        );
    }
    assert!(
        running[1..].iter().any(|node| led_any(&node.said())),
        "neither restored voter leads\n{}",
        all_said(running)
    );
    assert!(
        !ever_fresh(&running[0].said()),
        "the init'ed genesis leader's policy turned fresh, so it would serve\n{}",
        running[0].said()
    );
}

/// Two voters `init`ed beside a restored genesis leader serve nothing
/// (#313 T10): an init'ed majority can't serve a state without the
/// restored keys.
///
/// The restored voter campaigns and the init'ed pair follows it, but
/// they hold nothing at or below the boundary and no peer can bring
/// them past it, so nothing executes and no voter's policy turns fresh:
/// every caller is refused. An init'ed majority that includes the
/// genesis leader is a new, empty cluster that nothing tells apart from
/// one, and does serve; the release notes say so.
#[tokio::test(flavor = "multi_thread")]
async fn an_inited_majority_beside_a_restored_genesis_leader_cannot_serve() {
    let successor = successor_with_inited("t10-inited-majority", &[2, 3]).await;
    let running = &successor.running;
    // Long enough for a restored voter's campaign and a policy turned
    // fresh, as the other two tests see within seconds.
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    let mut served = false;
    while !served && std::time::Instant::now() < deadline {
        served = running.iter().any(|node| ever_fresh(&node.said()));
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(
        !served,
        "a voter of the init'ed majority's successor turned fresh, so it would serve\n{}",
        all_said(running)
    );
    for (n, node) in running.iter().enumerate() {
        assert!(
            !node.said().contains("this node stopped"),
            "voter {} stopped\n{}",
            n + 1,
            node.said()
        );
    }
}

/// A restore that stopped after its policy and before its pin is refused
/// by a start and finished by `init`, which keeps the restored rows and
/// writes none of the policy twice (task-59).
///
/// A restore ends as `init` does: attach, the successor's genesis
/// policy, and the successor's genesis pinned last. Pinned before the
/// policy, a stop between the two left a restored node that served,
/// trusting nothing and granting nothing, and that nothing would finish.
/// The state a stop just before the pin leaves is a finished restore
/// without its pin, made here by removing it.
#[tokio::test(flavor = "multi_thread")]
async fn a_restore_that_stopped_before_its_pin_is_finished_by_init() {
    use coord_store_api::engine::{LocalEngine, WriteTxn};
    use coord_store_api::registry::{Collection, meta_fields};

    let dir = workspace("restore-unpinned");
    let ca = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Voter);
    genesis_of(&dir, 1, Some(&ca.node_spki));
    let ring = sts_keys(&dir);
    let path = config_only(&dir);
    assert_eq!(run(&path, &["init"]).code, Some(0));
    {
        let daemon = start(&path);
        let caller = Caller::bind(&daemon, &ca, &ring, [0x59; 16]).await;
        ask(&caller.connection, &caller.put(1, b"k", b"v"))
            .await
            .unwrap_or_else(|| panic!("the daemon answered the request\n{}", daemon.said()));
    }
    let out = dir.join("backup");
    let taken = run(&path, &["backup", "--out", out.to_str().unwrap()]);
    assert_eq!(taken.code, Some(0), "{}", taken.err);
    let manifest: serde_json::Value =
        serde_json::from_slice(&std::fs::read(out.join("backup.json")).expect("manifest"))
            .expect("json");

    let new_dir = workspace("restore-unpinned-successor");
    let new_cluster = [0xc6u8; 16];
    let new_ca = credentials_of_cluster(
        &new_dir,
        new_cluster,
        1,
        coord_types::wire_v1::PeerRole::Voter,
    );
    genesis_of_cluster(&new_dir, new_cluster, &new_ca.node_spki);
    mark_successor(&new_dir, &manifest);
    let _ = sts_keys(&new_dir);
    let new_path = config_only(&new_dir);
    let attestation = fencing_file(
        &dir,
        "fencing.json",
        CLUSTER,
        new_cluster,
        &manifest["root"],
    );
    let restored = run(
        &new_path,
        &[
            "restore",
            "--dir",
            out.to_str().unwrap(),
            "--fencing",
            attestation.to_str().unwrap(),
        ],
    );
    assert_eq!(restored.code, Some(0), "{}", restored.err);
    // The policy is written before the pin, so the restore that finished
    // wrote all of it.
    assert!(
        restored.out.contains(" present=0") && !restored.out.contains("genesis policy rows=0"),
        "the restore did not write the successor's policy before its pin:\n{}",
        restored.out
    );

    // Stopped just before the pin.
    {
        let mut generation = coord_storage_redb::lifecycle::Generation::open_existing(
            &new_dir.join("state"),
            coord_storage_redb::lifecycle::StoreIdentity {
                cluster_id: coord_types::ids::ClusterId(new_cluster),
                domain_id: coord_types::ids::DomainId(DOMAIN),
                replica_id: coord_types::ids::ReplicaId([1; 16]),
                incarnation: coord_types::ids::ReplicaIncarnation::new(1).expect("positive"),
            },
            coord_storage_redb::lifecycle::OpenOptions::default(),
        )
        .expect("the restored store opens");
        let mut txn = generation.engine().begin_write().expect("write");
        txn.delete(Collection::MetaV1.id(), meta_fields::GENESIS_DIGEST)
            .expect("unpin");
        txn.commit_durable().expect("commit");
    }

    let refused = run(&new_path, &[]);
    assert_eq!(refused.code, Some(2), "{}{}", refused.out, refused.err);
    assert!(
        refused.err.contains("never pinned") && refused.err.contains("coordd init"),
        "the refusal did not say what to do: {}",
        refused.err
    );

    let finished = run(&new_path, &["init"]);
    assert_eq!(finished.code, Some(0), "{}{}", finished.out, finished.err);
    assert!(
        finished.out.contains("genesis policy rows=0 present=")
            && !finished.out.contains("present=0"),
        "finishing rewrote a policy the restore had written:\n{}",
        finished.out
    );
    assert!(
        !new_dir.join("state").join("gen-000002").exists(),
        "finishing the restore made a second generation"
    );

    // The finished node comes up on the restored state.
    let report = start_and_report(&new_path);
    assert!(
        report.contains("phase=live") && report.contains("owed=0"),
        "the finished restore did not come up:\n{report}"
    );
    assert!(
        !report.contains("journaled_through=None"),
        "the finished restore came up on no restored state:\n{report}"
    );
}

/// A genesis for another cluster, as a successor deployment has it.
fn genesis_of_cluster(dir: &Path, cluster: [u8; 16], voter_one_key: &[u8]) {
    let manifest = serde_json::json!({
        "cluster": hex(&cluster),
        "domain": hex(&DOMAIN),
        "epoch": 1,
        "voters": [{
            "node": hex(&[1u8; 16]),
            "incarnation": 1,
            "public_key": b64url(voter_one_key),
        }],
        "issuer_roots": [b64url(&[0xca; 8])],
        "wif_rules": [{ "issuer": "test" }],
        "admin": hex(&[0xa; 16]),
        "protocol_version": 1,
    });
    write_genesis(dir, &manifest);
}

/// An operator's fencing attestation, as the runbook has them write it.
fn fencing_file(
    dir: &Path,
    name: &str,
    abandoned: [u8; 16],
    successor: [u8; 16],
    backup_root: &serde_json::Value,
) -> PathBuf {
    let path = dir.join(name);
    let attestation = serde_json::json!({
        "abandoned": abandoned,
        "successor": successor,
        "backup": backup_root,
        "action": "revoked the old cluster's node certificates, ticket DR-91",
        "at": 1_700_000_600u64,
    });
    std::fs::write(
        &path,
        serde_json::to_vec_pretty(&attestation).expect("json"),
    )
    .expect("write");
    path
}

/// Mark `dir`'s genesis as the successor of the backup `backup` (its
/// `backup.json`), as the runbook's step 2 has an operator sign it: the
/// manifest names the abandoned cluster and the backup's root, at the
/// marker's protocol version (#390). The manifest as it was is kept
/// beside it as `genesis-unmarked.json`, for [`use_unmarked_genesis`].
fn mark_successor(dir: &Path, backup: &serde_json::Value) {
    let bytes = |value: &serde_json::Value| -> Vec<u8> {
        serde_json::from_value(value.clone()).expect("an array of bytes")
    };
    let source: [u8; 16] = bytes(&backup["source"]).try_into().expect("16 bytes");
    let root: [u8; 32] = bytes(&backup["root"]).try_into().expect("32 bytes");
    let unmarked = dir.join("genesis-unmarked.json");
    if !unmarked.exists() {
        std::fs::copy(dir.join("genesis.json"), &unmarked).expect("keep the unmarked manifest");
    }
    let mut manifest = read_genesis(dir);
    manifest.restores = Some(coord_membership::RestoreMarker::new(
        coord_types::ids::ClusterId(source),
        &coord_types::identity::Digest32(root),
    ));
    manifest.protocol_version = coord_membership::RESTORE_PROTOCOL_VERSION;
    let signed = coord_membership::sign_genesis_pem(&manifest, &admin_key(dir)).expect("signed");
    std::fs::write(dir.join("genesis.json"), signed.0).expect("write manifest");
}

/// Point the node configured at `config` at the successor's genesis as
/// it was before [`mark_successor`] marked it: an admin who also signed
/// one without the marker, the only way left to `init` a voter beside
/// restored ones.
fn use_unmarked_genesis(config: &Path) {
    let text = std::fs::read_to_string(config).expect("config");
    let pointed = text.replace("/genesis.json\"", "/genesis-unmarked.json\"");
    assert_ne!(pointed, text, "the configuration names no genesis.json");
    std::fs::write(config, pointed).expect("config");
}

/// Copy a backup directory, for the tampering case.
fn copy_tree(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).expect("dir");
    for entry in std::fs::read_dir(from).expect("read") {
        let entry = entry.expect("entry");
        std::fs::copy(entry.path(), to.join(entry.file_name())).expect("copy");
    }
}

/// A build refuses a store whose cluster has activated something it
/// cannot do, and says so before it could vote (task-60; design
/// Sections 13, 17.7).
///
/// The rollback guard from the node's side. Compatible binaries coexist
/// freely while nothing is active -- that is what makes a rolling
/// upgrade possible -- and activation is the one-way point after which
/// they do not. A node that started anyway would be operating on state
/// it can only half interpret, which is the failure mode no later care
/// recovers from.
#[test]
fn a_node_refuses_a_store_that_activated_something_this_build_cannot_do() {
    let dir = workspace("features");
    let ca = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Voter);
    genesis_of(&dir, 1, Some(&ca.node_spki));
    let _ = sts_keys(&dir);
    let path = config_only(&dir);
    assert_eq!(run(&path, &["init"]).code, Some(0));

    // The build says what it is, on every start, so a mixed fleet can
    // be reconciled by reading one line per node.
    let report = start_and_report(&path);
    assert!(
        report.contains("build schema=1") && report.contains("features=checkpoint-floor"),
        "the daemon did not report what this build is:\n{report}"
    );
    // The journal's window reads ahead, so the line gives the versions
    // read, and the one written beside them: an operator checking a fleet
    // before a rollback sees which nodes read what a successor writes,
    // and which already write it (10.7, step 1a).
    assert!(
        report.contains("journal=1..3 journal_writes=1 "),
        "the build line did not give the journal's read window and written version:\n{report}"
    );

    // Nothing activated: it serves, which is the coexistence half.
    assert_eq!(run(&path, &["--check"]).code, Some(0));

    // Now the cluster activates something this build has never heard
    // of. An activation is written by the cluster, so a build that met
    // an unknown identifier and quietly dropped it would conclude it
    // may serve precisely when it may not.
    write_activation(&dir, &[0x7fff]);
    let refused = run(&path, &[]);
    assert_eq!(
        refused.code,
        Some(2),
        "a node served a store it cannot fully read:\n{}{}",
        refused.out,
        refused.err
    );
    // It says why as an operator needs it: this build is too old, and the
    // id it doesn't know, not a corrupt record (#227 review).
    assert!(
        format!("{}{}", refused.out, refused.err).contains("too old")
            && format!("{}{}", refused.out, refused.err).contains("0x7fff"),
        "the refusal didn't say this build is too old:\n{}{}",
        refused.out,
        refused.err
    );

    // And one it does support is admitted again: the guard is about
    // capability, not about the record existing.
    write_activation(&dir, &[1]);
    let served = start_and_report(&path);
    assert!(
        served.contains("phase=live"),
        "a node refused a feature it supports:\n{served}"
    );
}

/// Write the cluster's activation record straight into the selected
/// generation, as the replicated path will once task-d99 drives it.
fn write_activation(dir: &Path, features: &[u16]) {
    write_activation_of(dir, 1, features, &[1]);
}

/// [`write_activation`] into voter `node`'s store, naming `reporters`.
fn write_activation_of(dir: &Path, node: u8, features: &[u16], reporters: &[u8]) {
    use coord_store_api::engine::{LocalEngine, WriteTxn};
    let root = dir.join("state");
    let identity = coord_storage_redb::StoreIdentity {
        cluster_id: coord_types::ids::ClusterId(CLUSTER),
        domain_id: coord_types::ids::DomainId(DOMAIN),
        replica_id: coord_types::ids::ReplicaId([node; 16]),
        incarnation: coord_types::ids::ReplicaIncarnation::new(1).unwrap(),
    };
    let options = coord_storage_redb::OpenOptions {
        cache_bytes: 4 << 20,
    };
    let mut generation =
        coord_storage_redb::Generation::open_existing(&root, identity, options).expect("open");
    let record = coord_checkpoint::feature::ActiveFeaturesV1 {
        cluster: coord_types::ids::ClusterId(CLUSTER),
        domain: coord_types::ids::DomainId(DOMAIN),
        configuration: coord_types::ids::ConfigurationEpoch::new(1).unwrap(),
        features: features.to_vec(),
        reporters: reporters
            .iter()
            .map(|r| coord_types::ids::ReplicaId([*r; 16]))
            .collect(),
    };
    let mut tx = generation.engine().begin_write().expect("write");
    tx.put(
        coord_store_api::registry::Collection::CheckpointV1.id(),
        coord_checkpoint::feature::ACTIVE_KEY,
        &record.encode().expect("encode"),
    )
    .expect("put");
    tx.commit_durable().expect("commit");
}

/// A running node reports a bounded, secret-free metrics snapshot, and
/// what it does not have says why rather than reporting zero (task-61;
/// design Sections 13, 22.3).
///
/// The snapshot is the operator-facing artifact of the whole
/// observability task, so the test is about the two properties an
/// operator relies on: it describes this node's actual storage, and it
/// contains nothing that could not safely be shipped off the host.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_reports_bounded_secret_free_metrics() {
    let dir = workspace("metrics");
    let ca = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Voter);
    genesis_of(&dir, 1, Some(&ca.node_spki));
    let ring = sts_keys(&dir);
    let path = config_only(&dir);
    assert_eq!(run(&path, &["init"]).code, Some(0));

    // Serve a write, so the node has a journal position to report, and
    // then restart: the snapshot on the startup report is of the state
    // this process actually recovered to.
    {
        let daemon = start(&path);
        let caller = Caller::bind(&daemon, &ca, &ring, [0x61; 16]).await;
        ask(&caller.connection, &caller.put(1, b"k", b"v"))
            .await
            .unwrap_or_else(|| panic!("the daemon answered\n{}", daemon.said()));
    }
    let said = start_and_report(&path);

    let rendered = said
        .lines()
        .find_map(|line| line.strip_prefix("metrics "))
        .unwrap_or_else(|| panic!("the daemon never reported metrics:\n{said}"));
    let snapshot: serde_json::Value = serde_json::from_str(rendered).expect("valid json");

    // It describes this node's actual storage: a node that served a
    // write has a journal position, and the three frontiers are
    // reported separately because they are three different facts.
    let frontiers = snapshot
        .pointer("/frontiers/Observed")
        .expect("the frontiers are observed on a node with a store");
    assert!(
        frontiers["journal"].as_u64().expect("a journal head") > 0,
        "a node that served a write reported an empty journal: {frontiers}"
    );
    assert!(frontiers.get("materialized").is_some());
    assert!(frontiers.get("checkpoint").is_some());

    // What it does not have says why, never zero. This build times no
    // view and no durability quantity, and configures no engine bound,
    // and each is a stated absence.
    for (field, reason) in [
        ("/view_age/Unavailable", "NotInstrumented"),
        ("/engine_pressure/Unavailable", "NoBound"),
        ("/durability/Unavailable", "NotInstrumented"),
    ] {
        assert_eq!(
            snapshot.pointer(field).and_then(|v| v.as_str()),
            Some(reason),
            "{field} was not a stated absence:\n{rendered}"
        );
    }

    // Every stage is present, and this node's roles decide which are
    // observed: a missing series is always a stated absence.
    let stages = snapshot["stages"].as_array().expect("stages");
    assert_eq!(stages.len(), 12, "a stage was dropped rather than stated");
    // The stages this daemon records are observed, and the ones nothing
    // in it records say so rather than reporting counts nobody took.
    let reading = |name: &str| {
        stages
            .iter()
            .find(|s| s["stage"].as_str() == Some(name))
            .unwrap_or_else(|| panic!("no {name} reading:\n{rendered}"))["metrics"]
            .clone()
    };
    for recorded in [
        "Admission",
        "Journal",
        "Materialization",
        "Checkpoint",
        "Recovery",
    ] {
        assert!(
            reading(recorded).get("Observed").is_some(),
            "{recorded} is recorded by this daemon but was not observed:\n{rendered}"
        );
    }
    // The restart replayed its journal before the report, and the report
    // has that replay as its one recovery sample (task-d55).
    assert_eq!(
        reading("Recovery").pointer("/Observed/completed"),
        Some(&serde_json::json!(1)),
        "the boot's replay is not the recovery stage's sample:\n{rendered}"
    );
    let replay = said
        .lines()
        .find(|line| line.starts_with("replayed records="))
        .unwrap_or_else(|| panic!("the daemon never said what it replayed:\n{said}"));
    assert!(
        replay.contains(" took_ms=") && replay.contains(" attach_ms="),
        "{replay}"
    );
    for unrecorded in ["FanOut", "ClientTransit", "EvidenceLearning"] {
        assert_eq!(
            reading(unrecorded)
                .pointer("/Unavailable")
                .and_then(|v| v.as_str()),
            Some("NotInstrumented"),
            "{unrecorded} has no instrumentation point but was reported:\n{rendered}"
        );
    }

    // And nothing in it could not be shipped off the host. The scan is
    // the one design Section 22.3 asks for; it finds nothing because
    // nothing of that kind is ever recorded.
    for pattern in [
        "BEGIN", "PRIVATE", "Bearer", "eyJ", "secret", "token", "password",
    ] {
        assert!(
            !rendered.contains(pattern),
            "the snapshot contains {pattern:?}:\n{rendered}"
        );
    }
    let longest = rendered
        .split(|c: char| !c.is_ascii_alphanumeric())
        .map(str::len)
        .max()
        .unwrap_or(0);
    assert!(
        longest <= 20,
        "the snapshot carries a {longest}-character run, which is identity-shaped:\n{rendered}"
    );
}

/// A watch opened against the running daemon is served the events of
/// the revisions that follow it, on the stream it was opened on.
///
/// This is the one request shape whose stream outlives its frame. The
/// caller opens it once; the events are written onto that same stream
/// for the life of the subscription, which means the daemon has to hold
/// the responder and keep moving what the hub produces onto it rather
/// than answering once and letting the stream go.
///
/// Two writes, because one proves less than it looks: a single event
/// could be delivered by a pump that happens to run when the request
/// that caused it is answered. The second arrives with nothing else
/// going on, so it is the subscription that delivered it.
///
/// What this does not test is resumption from history: the watch here
/// starts at the frontier, and replaying a compacted or retained past
/// is the certification suite's, where a real API server's reflector
/// asks for it.
#[tokio::test(flavor = "multi_thread")]
async fn a_watch_is_served_the_revisions_that_follow_it() {
    let dir = workspace("watch");
    let ca = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Voter);
    genesis_of(&dir, 1, Some(&ca.node_spki));
    let ring = sts_keys(&dir);
    let path = config_only(&dir);

    assert_eq!(run(&path, &["init"]).code, Some(0));
    let daemon = start(&path);
    let caller = Caller::bind(&daemon, &ca, &ring, [0x77; 16]).await;

    // The subscription's own stream. It is not finished: the caller has
    // said everything it has to say, and everything else on this stream
    // comes the other way.
    let (mut send, mut recv) = caller
        .connection
        .open_bi()
        .await
        .expect("a stream for the watch");
    let open = coord_types::wire_v1::MessageV1::WatchOpen(coord_types::wire_v1::WatchOpenV1 {
        watch_id: 7,
        namespace: coord_types::ids::NamespaceId(REQUEST_NAMESPACE),
        key: coord_types::wire_v1::BoundedBytes::new(b"w".to_vec()).expect("bounded"),
        range_end: None,
        // From the start of history, which is what a resuming client
        // asks for and what makes this deterministic: the open and the
        // first write are on different streams, so which of them the
        // daemon sees first is the network's to decide. A watch from a
        // revision is delivered either way -- replayed when it attached
        // above the write, live when below -- and one that attached at
        // whatever the frontier happened to be would be a test of that
        // race instead.
        start_revision: Some(coord_types::ids::KvRevision::new(1).expect("nonzero")),
        prev_kv: false,
        progress_notify: false,
    })
    .encode()
    .expect("bounded");
    send.write_all(&open).await.expect("the open is written");
    // The request half ends here, as it does for every request: a
    // caller says one thing on a stream it opens. The receiving half is
    // what stays, and it is the subscription.
    send.finish().expect("the open is complete");

    let mut reader = coord_types::wire_v1::FrameReader::new();
    let mut buffered: Vec<coord_types::wire_v1::Frame> = Vec::new();
    let mut seen: Vec<(u64, Vec<u8>)> = Vec::new();
    for (sequence, value) in [(1u64, b"one".to_vec()), (2, b"two".to_vec())] {
        let answer = ask(&caller.connection, &caller.put(sequence, b"w", &value))
            .await
            .expect("the daemon never answered the write");
        let coord_types::wire_v1::MessageV1::Response(response) =
            coord_types::wire_v1::decode(&answer).expect("a decodable answer")
        else {
            panic!("the daemon answered a write with something else");
        };
        assert!(
            matches!(response.outcome, coord_types::wire_v1::OutcomeV1::Ok { .. }),
            "the write did not execute: {response:?}"
        );

        // One event frame per write, read off the subscription's stream
        // within a bound. A watch that is registered and never pumped
        // fails here by timing out, which is what this build did before
        // the daemon held the stream.
        let frame = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                if let Some(frame) = buffered.pop() {
                    return Some(frame);
                }
                if let Some(frame) = reader.next_frame().expect("a frame") {
                    return Some(frame);
                }
                let mut buf = [0u8; 4096];
                match recv.read(&mut buf).await {
                    Ok(Some(n)) => reader.push(&buf[..n]).expect("within the reader bound"),
                    // The daemon ended the stream, or the connection.
                    // Either is a failure of the subscription, and what
                    // the daemon said about it is the diagnosis.
                    Ok(None) => return None,
                    Err(_) => return None,
                }
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "the watch delivered nothing within the bound:\n{}",
                daemon.said()
            )
        })
        .unwrap_or_else(|| panic!("the daemon ended the watch stream:\n{}", daemon.said()));
        match coord_types::wire_v1::decode(&frame).expect("a decodable watch frame") {
            coord_types::wire_v1::MessageV1::WatchEvents(events) => {
                assert_eq!(events.watch_id, 7, "another subscription's events");
                assert!(events.complete, "a revision arrived in pieces");
                let delivered: Vec<Vec<u8>> = events
                    .events
                    .as_slice()
                    .iter()
                    .map(|e| e.value.as_slice().to_vec())
                    .collect();
                seen.push((events.revision.get(), delivered.concat()));
            }
            other => panic!("the watch delivered something else: {other:?}"),
        }
    }

    // In order, each revision once, carrying what was written.
    assert_eq!(
        seen.iter().map(|(_, v)| v.clone()).collect::<Vec<_>>(),
        vec![b"one".to_vec(), b"two".to_vec()],
        "the watch delivered {seen:?}"
    );
    assert!(
        seen[0].0 < seen[1].0,
        "the watch delivered revisions out of order: {seen:?}"
    );
}

/// A watch consumer that stops reading holds up no other caller's write
/// and no election (#312 finding 2).
///
/// The domain loop used to write each watch's frames itself, and a write
/// waits on the consumer's flow control for up to the frame deadline
/// (10 s), then on the budgets with no deadline at all. A client that
/// opened a watch and stopped reading held up the loop that runs the
/// voter: every other caller's write, the voter's votes, its elections.
/// The output is written by a worker for each watch now, off the loop.
///
/// The stalled client opens enough watches on voter 3, a follower, that
/// once each has a revision of about 1 MiB in its 1.25 MB stream window
/// and a second waiting to be written, its connection's budget is spent
/// (14 MiB): later frames, and its own answers, wait for room too. A
/// healthy client on the same voter writes to the watched key throughout.
/// Each write is answered well inside one frame deadline, voter 3 takes
/// the lead when it is asked to and the writes go on under it, and the
/// stalled client's own request ends within its deadline rather than
/// waiting for room for as long as the budget stays spent.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_watch_consumer_that_stops_reading_holds_up_no_write_and_no_election() {
    let dir = workspace("stalled-watch");
    let cluster = three_voters(&dir);
    for config in &cluster.configs {
        assert_eq!(run(config, &["init"]).code, Some(0));
    }
    let running: Vec<Running> = cluster.configs.iter().map(|c| start(c)).collect();
    for node in &running {
        assert!(
            node.waits_to_say("voters submittable=2 of 2"),
            "{}",
            node.said()
        );
    }
    let said = || {
        format!(
            "-- 1 --\n{}\n-- 2 --\n{}\n-- 3 --\n{}",
            running[0].said(),
            running[1].said(),
            running[2].said()
        )
    };
    let stalled = Caller::bind(&running[2], &cluster.ca, &cluster.ring, [0x61; 16]).await;
    let healthy = Caller::bind(&running[2], &cluster.ca, &cluster.ring, [0x62; 16]).await;

    // Watches the stalled client opens and never reads: their receiving
    // halves are kept, unread, so the daemon's writes find no room.
    const WATCHES: u64 = 16;
    let mut unread = Vec::new();
    for watch_id in 1..=WATCHES {
        let (mut send, recv) = stalled
            .connection
            .open_bi()
            .await
            .expect("a stream for the watch");
        let open = coord_types::wire_v1::MessageV1::WatchOpen(coord_types::wire_v1::WatchOpenV1 {
            watch_id,
            namespace: coord_types::ids::NamespaceId(REQUEST_NAMESPACE),
            key: coord_types::wire_v1::BoundedBytes::new(b"w".to_vec()).expect("bounded"),
            range_end: None,
            start_revision: Some(coord_types::ids::KvRevision::new(1).expect("nonzero")),
            prev_kv: false,
            progress_notify: false,
        })
        .encode()
        .expect("bounded");
        send.write_all(&open).await.expect("the open is written");
        send.finish().expect("the open is complete");
        unread.push((send, recv));
    }

    // Inside one frame deadline (10 s): a write that waited on the stalled
    // watches' writes would take at least that long (11 s before #312
    // finding 2). Not tighter: on a loaded host a write here can take
    // about 5.3 s with no stalled watch at all.
    const BOUND: Duration = Duration::from_secs(8);
    let value = vec![0x77; 1024 * 1024 - 1024];
    let mut sequence = 0;
    let mut write = async |what: &str| {
        sequence += 1;
        let started = std::time::Instant::now();
        let answer = ask(&healthy.connection, &healthy.put(sequence, b"w", &value))
            .await
            .unwrap_or_else(|| panic!("no answer to write {sequence} {what}\n{}", said()));
        let took = started.elapsed();
        assert!(
            matches!(
                response_of(&answer).outcome,
                coord_types::wire_v1::OutcomeV1::Ok { .. }
            ),
            "write {sequence} {what} did not execute"
        );
        assert!(
            took < BOUND,
            "write {sequence} {what} took {took:?}\n{}",
            said()
        );
    };
    // Two revisions fill every watch's window and leave a frame waiting
    // on each, which spends the stalled connection's budget; the rest
    // are written while they wait.
    for _ in 0..6 {
        write("beside the stalled watches").await;
    }

    // The stalled client's own request: its answer needs room on the
    // spent budget, and ends within its deadline either way.
    let started = std::time::Instant::now();
    let own = tokio::time::timeout(
        Duration::from_secs(25),
        try_ask(&stalled.connection, &stalled.put(1, b"own", b"v")),
    )
    .await;
    assert!(
        own.is_ok(),
        "the stalled client's own request was still waiting after {:?}\n{}",
        started.elapsed(),
        said()
    );

    // An election on the voter the stalled watches are served from.
    let asked = std::process::Command::new("kill")
        .args(["-USR1", &running[2].child.id().to_string()])
        .status()
        .expect("kill runs");
    assert!(asked.success());
    let started = std::time::Instant::now();
    assert!(
        running[2].waits_until(10, |said| said.contains("this voter leads ballot 1")),
        "voter 3 did not take the lead it was asked to within 10 s\n{}",
        said()
    );
    let elected = started.elapsed();
    for _ in 0..4 {
        write("under the new leader").await;
    }
    eprintln!("voter 3 led {elected:?} after it was asked");
    drop(unread);
}

/// Two callers asking at the same time are both served by a quorum.
///
/// One caller at a time is the shape every earlier test has: ask, wait,
/// ask again. A domain can serialize all of its work and still pass
/// every one of them. An API server is concurrent from its first
/// second, so this asks two sessions to keep one request each in flight
/// against three voters and expects every one of them answered.
#[tokio::test(flavor = "multi_thread")]
async fn two_callers_at_once_are_both_served_by_a_quorum() {
    let dir = workspace("concurrent");
    let cluster = three_voters(&dir);
    for config in &cluster.configs {
        assert_eq!(run(config, &["init"]).code, Some(0), "each store is made");
    }
    let running: Vec<Running> = cluster.configs.iter().map(|c| start(c)).collect();
    for (n, node) in running.iter().enumerate() {
        assert!(
            node.waits_to_say("voters submittable=2 of 2"),
            "voter {} cannot submit to the other two:\n{}",
            n + 1,
            node.said()
        );
    }

    let first = Caller::bind(&running[0], &cluster.ca, &cluster.ring, [0x41; 16]).await;
    let second = Caller::bind(&running[0], &cluster.ca, &cluster.ring, [0x42; 16]).await;

    // Each caller keeps one request in flight and writes its own keys,
    // so nothing here contends for a value: what is shared is the
    // domain's ordering, not the data.
    const EACH: usize = 25;
    async fn ask_all(caller: &Caller, tag: u8) -> usize {
        let mut answered = 0;
        for n in 0..EACH {
            let key = format!("{tag:02x}-{n:04}").into_bytes();
            if ask(&caller.connection, &caller.put(n as u64 + 1, &key, b"v"))
                .await
                .is_some()
            {
                answered += 1;
            }
        }
        answered
    }
    let (a, b) = tokio::join!(ask_all(&first, 1), ask_all(&second, 2));
    assert_eq!(
        (a, b),
        (EACH, EACH),
        "two callers at once were answered {a} and {b} of {EACH} each\n-- voter 1 --\n{}\n-- voter 2 --\n{}\n-- voter 3 --\n{}",
        running[0].said(),
        running[1].said(),
        running[2].said()
    );
}

/// A key written under a time to live stops being readable, and the
/// domain says so because a replicated command deleted it.
///
/// This is the whole of the private-TTL path end to end: a Kine create
/// carries a TTL and the hidden binding it derives, the leader's
/// scheduler arms a deadline under an authority epoch it ordered, and
/// when the deadline passes it proposes a conditional expiry that every
/// replica applies at its own position. Nothing here deletes a key
/// locally because a timer went off.
///
/// The wait is generous on purpose. Expiry is allowed to be late --
/// the deadline waits `(1 + rho) * TTL` local ticks and the scheduler
/// reads committed state on an interval -- and it is not allowed to be
/// early, which the first read is there to check. Nothing but the
/// deadline may make it happen, which is why the wait is idle.
#[tokio::test(flavor = "multi_thread")]
async fn a_key_under_a_time_to_live_stops_being_readable() {
    let dir = workspace("ttl");
    let ca = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Voter);
    genesis_of(&dir, 1, Some(&ca.node_spki));
    let ring = sts_keys(&dir);
    let path = config_only(&dir);

    assert_eq!(run(&path, &["init"]).code, Some(0));
    let daemon = start(&path);
    let caller = Caller::bind(&daemon, &ca, &ring, [0x7c; 16]).await;

    let namespace = coord_types::ids::NamespaceId(REQUEST_NAMESPACE);
    let key = b"ttl-key".to_vec();
    let create = |sequence: u64| {
        let mut logical = coord_types::logical_v1::LogicalRequest::new(
            namespace,
            coord_types::logical_v1::CanonicalOperation::KineCreate(
                coord_types::logical_v1::KineCreateOp {
                    key: key.clone(),
                    value: b"v".to_vec(),
                    ttl_seconds: 1,
                    // The collector derives this from the stable
                    // request; what matters here is that it is the
                    // key's own binding and never reaches the caller.
                    binding: Some(coord_types::ids::LeaseId([0xb1; 16])),
                },
            ),
        );
        logical.canonicalize();
        coord_types::wire_v1::MessageV1::Request(
            coord_types::wire_v1::RequestV1::new(caller.invocation(sequence), &logical, 0, 0)
                .expect("bounded"),
        )
        .encode()
        .expect("bounded")
    };
    let read = |sequence: u64| {
        let mut logical = coord_types::logical_v1::LogicalRequest::new(
            namespace,
            coord_types::logical_v1::CanonicalOperation::Range(coord_types::logical_v1::RangeOp {
                range: coord_types::logical_v1::KeyRange::exact(key.clone()),
                revision: None,
                limit: 0,
                keys_only: false,
                count_only: false,
            }),
        );
        logical.canonicalize();
        coord_types::wire_v1::MessageV1::Request(
            coord_types::wire_v1::RequestV1::new(caller.invocation(sequence), &logical, 0, 0)
                .expect("bounded"),
        )
        .encode()
        .expect("bounded")
    };
    /// The rows a read answered with.
    fn rows(frame: &coord_types::wire_v1::Frame) -> u64 {
        let response = response_of(frame);
        let coord_types::wire_v1::OutcomeV1::Ok { result, .. } = &response.outcome else {
            panic!("the read failed: {response:?}");
        };
        let decoded: coord_state::Response =
            postcard::from_bytes(result.as_slice()).expect("the replicated result decodes");
        match decoded.outcome {
            coord_state::Outcome::Range { count, .. } => count,
            other => panic!("a read answered with {other:?}"),
        }
    }

    let answer = ask(&caller.connection, &create(1))
        .await
        .expect("the daemon never answered the write");
    let response = response_of(&answer);
    assert!(
        matches!(response.outcome, coord_types::wire_v1::OutcomeV1::Ok { .. }),
        "the write did not execute: {response:?}"
    );

    // Present immediately: a deadline is not permission, and nothing
    // may delete the key before its time.
    let present = ask(&caller.connection, &read(2))
        .await
        .expect("the daemon never answered the read");
    assert_eq!(rows(&present), 1, "the key was gone before its time");

    // And gone once the deadline passes -- on a domain nobody touched
    // meanwhile. The wait is idle on purpose, followed by one read: the
    // expiry has to happen because its deadline passed, not because
    // traffic arrived, and a read that arrived first and was ordered
    // ahead of the expiry would see the key. Five seconds covers the
    // one-second time to live, the clock-rate margin, the scan interval
    // and the time to order the expiry, with room to spare on a slow
    // host.
    tokio::time::sleep(Duration::from_secs(5)).await;
    let answer = ask(&caller.connection, &read(3))
        .await
        .expect("the daemon never answered the read");
    assert_eq!(
        rows(&answer),
        0,
        "the key was still readable after an idle wait well past its time to live:\n{}",
        daemon.said()
    );
}

/// A caller naming one of the service's own operations is refused,
/// whatever its session may do.
///
/// The two service operations are narrow by design, but narrowness is
/// not what keeps a caller out of them: what does is the admission
/// beside the payload. Every submission a collector makes carries a
/// receipt minted for a session, and these execute only for a command
/// accepted with no receipt at all -- which only a voter's own proposal
/// is. So this asks for the one thing a caller must never be able to
/// ask for: the deletion of somebody's key, spelled as an expiry, with
/// an authority epoch it chose itself.
#[tokio::test(flavor = "multi_thread")]
async fn a_caller_cannot_expire_a_lease_however_it_spells_it() {
    let dir = workspace("service-op");
    let ca = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Voter);
    genesis_of(&dir, 1, Some(&ca.node_spki));
    let ring = sts_keys(&dir);
    let path = config_only(&dir);

    assert_eq!(run(&path, &["init"]).code, Some(0));
    let daemon = start(&path);
    let caller = Caller::bind(&daemon, &ca, &ring, [0x5e; 16]).await;

    for (n, operation) in [
        coord_types::logical_v1::CanonicalOperation::ExpireLease {
            lease_id: coord_types::ids::LeaseId([0xb1; 16]),
            generation: coord_types::ids::LeaseGeneration::new(1).expect("nonzero"),
            expected_renewal_sequence: 0,
            authority_epoch: coord_types::ids::LeaseAuthorityEpoch::new(1).expect("nonzero"),
        },
        coord_types::logical_v1::CanonicalOperation::EstablishLeaseAuthority {
            epoch: coord_types::ids::LeaseAuthorityEpoch::new(99).expect("nonzero"),
        },
    ]
    .into_iter()
    .enumerate()
    {
        let mut logical = coord_types::logical_v1::LogicalRequest::new(
            coord_types::ids::NamespaceId(REQUEST_NAMESPACE),
            operation,
        );
        logical.canonicalize();
        let frame = coord_types::wire_v1::MessageV1::Request(
            coord_types::wire_v1::RequestV1::new(caller.invocation(n as u64 + 1), &logical, 0, 0)
                .expect("bounded"),
        )
        .encode()
        .expect("bounded");
        let answer = ask(&caller.connection, &frame)
            .await
            .expect("the daemon never answered");
        let response = response_of(&answer);
        // Refused as a replicated outcome, at the position the command
        // already has: a command chosen to execute is never left
        // unexecuted, and the refusal changes nothing.
        let coord_types::wire_v1::OutcomeV1::Ok { result, revision } = &response.outcome else {
            panic!("the daemon answered with a transport-level error: {response:?}");
        };
        assert!(
            revision.is_none(),
            "a refused service operation consumed a revision: {response:?}"
        );
        let executed: coord_state::Response =
            postcard::from_bytes(result.as_slice()).expect("the replicated result decodes");
        assert_eq!(
            executed.outcome,
            coord_state::Outcome::ErrRejected {
                reason: coord_state::RejectionReason::AdmissionMismatch
            },
            "a caller's service operation was not refused for the right reason"
        );
    }
}

/// A replica that falls behind catches up, and its own callers are
/// answered while it does.
///
/// A voter that learns a command's identity before its content asks a
/// peer for the payload, and until that arrives it executes nothing
/// past it. The ask is bounded at `MAX_PAYLOAD_TRANSFER` commands and
/// travels on the bulk lane, so the rate it is *repeated* at decides
/// whether the catch-up path works or eats itself: a replica that asks
/// again before its last batch is answered puts a fresh batch of eight
/// on that lane for every payload that lands, the lane fills, the
/// answers are dropped, and it falls further behind for having asked.
///
/// The load here is what makes a replica fall behind at all -- sustained,
/// read-heavy, and spread over all three frontends so every voter is
/// serving as well as voting. What this asserts is the visible
/// consequence: nothing wedges, no voter reports a bulk lane it could
/// not queue on, and every caller is answered. Driving the same load
/// with the ask repeated on every partial answer fills one voter's log
/// with `QueueFull { lane: Bulk }` and leaves a third of the reads
/// unanswered.
#[tokio::test(flavor = "multi_thread")]
async fn a_replica_that_falls_behind_catches_up_without_starving_its_own_catch_up() {
    let dir = workspace("catch-up-quorum");
    let cluster = three_voters(&dir);
    for config in &cluster.configs {
        assert_eq!(run(config, &["init"]).code, Some(0), "each store is made");
    }
    let running: Vec<Running> = cluster.configs.iter().map(|c| start(c)).collect();
    for (n, node) in running.iter().enumerate() {
        assert!(
            node.waits_to_say("voters submittable=2 of 2"),
            "voter {} cannot submit to the other two:\n{}",
            n + 1,
            node.said()
        );
    }

    // Two callers per frontend, so a voter that stops keeping up is a
    // voter whose own callers stop being answered -- which is how this
    // shows up in a deployment and is invisible when every caller binds
    // to the same node -- and so there is enough concurrency for a
    // replica to learn a command's identity before its content.
    const PER_FRONTEND: usize = 2;
    let mut callers = Vec::new();
    for (n, node) in running.iter().enumerate() {
        for k in 0..PER_FRONTEND {
            let session = [0x60 + (n * PER_FRONTEND + k) as u8; 16];
            callers.push(Caller::bind(node, &cluster.ca, &cluster.ring, session).await);
        }
    }

    // Writes to put every voter well past its table's capacity, so the
    // ones that are behind have payloads to ask for, and then reads,
    // which are what a replica that has stopped keeping up cannot
    // answer: a read is served from this node's own projection.
    const WRITES: u64 = 120;
    const READS: u64 = 60;
    async fn load(caller: &Caller, tag: u8) -> u64 {
        let mut answered = 0;
        for n in 1..=WRITES {
            let key = format!("b{tag:02x}-{n:04}").into_bytes();
            if ask(&caller.connection, &caller.put(n, &key, b"v"))
                .await
                .is_some()
            {
                answered += 1;
            }
        }
        for n in 1..=READS {
            let prefix = format!("b{:02x}-", (n % 6) as u8 + 1).into_bytes();
            if ask(&caller.connection, &caller.scan(WRITES + n, &prefix))
                .await
                .is_some()
            {
                answered += 1;
            }
        }
        answered
    }
    // Bounded, because the failure this guards against is a domain
    // that stops making progress rather than one that answers wrongly.
    // Without a bound a build with the defect does not fail here, it
    // hangs, and a gate that hangs tells an operator less than one that
    // fails.
    let all = tokio::time::timeout(Duration::from_secs(120), async {
        tokio::join!(
            load(&callers[0], 1),
            load(&callers[1], 2),
            load(&callers[2], 3),
            load(&callers[3], 4),
            load(&callers[4], 5),
            load(&callers[5], 6)
        )
    })
    .await;
    let Ok((a, b, c, d, e, f)) = all else {
        panic!(
            "the load never finished, so the domain stopped making progress\n-- voter 1 --\n{}\n-- voter 2 --\n{}\n-- voter 3 --\n{}",
            running[0].said(),
            running[1].said(),
            running[2].said()
        );
    };
    let answered = vec![a, b, c, d, e, f];
    assert_eq!(
        answered,
        vec![WRITES + READS; callers.len()],
        "each caller was answered {answered:?} of {} \n-- voter 1 --\n{}\n-- voter 2 --\n{}\n-- voter 3 --\n{}",
        WRITES + READS,
        running[0].said(),
        running[1].said(),
        running[2].said()
    );

    // No voter may report a sustained bulk lane it could not queue on.
    // That is the catch-up path starving itself: the answers to a
    // replica's asks are what fills that lane, so a node that cannot
    // queue on it is one whose peer asked faster than it could be
    // answered. A lane that fills and drains inside a turn is ordinary
    // and says nothing; the line appears only past
    // `UNDELIVERABLE_SAID_AT` frames and then at each doubling, so its
    // presence at all is the finding.
    let said: Vec<String> = running.iter().map(Running::said).collect();
    for (n, s) in said.iter().enumerate() {
        let complained: Vec<&str> = s
            .lines()
            .filter(|l| l.contains("QueueFull { lane: Bulk }"))
            .collect();
        assert!(
            complained.is_empty(),
            "voter {} could not queue on the lane its catch-up travels on: {:?}\n{}",
            n + 1,
            complained,
            s
        );
    }

    // And the domain still answers a caller that arrives afterwards,
    // on every frontend: a replica that quietly stopped executing
    // serves reads from a projection that has stopped moving, and the
    // first thing that shows it is a binding that is never answered.
    for (n, node) in running.iter().enumerate() {
        let later = Caller::bind(node, &cluster.ca, &cluster.ring, [0x70 + n as u8; 16]).await;
        assert!(
            ask(&later.connection, &later.put(1, b"after", b"v"))
                .await
                .is_some(),
            "voter {} never answered a caller that arrived after the load\n{}",
            n + 1,
            node.said()
        );
    }
}

/// A quorum goes on answering long past its command table's capacity.
///
/// The single-voter version of this found the reclamation defect. This
/// is the same question of a real quorum, where the answer depends on
/// every replica draining: a follower that stops executing stops
/// retiring, its table fills, and from then on it refuses every
/// submission and every proposal it is sent -- silently, because a
/// refusal at that door is not something the caller is told.
#[tokio::test(flavor = "multi_thread")]
async fn a_quorum_keeps_answering_past_its_table_capacity() {
    let dir = workspace("sustained-quorum");
    let cluster = three_voters(&dir);
    for config in &cluster.configs {
        assert_eq!(run(config, &["init"]).code, Some(0), "each store is made");
    }
    let running: Vec<Running> = cluster.configs.iter().map(|c| start(c)).collect();
    for (n, node) in running.iter().enumerate() {
        assert!(
            node.waits_to_say("voters submittable=2 of 2"),
            "voter {} cannot submit to the other two:\n{}",
            n + 1,
            node.said()
        );
    }
    let caller = Caller::bind(&running[0], &cluster.ca, &cluster.ring, [0x43; 16]).await;

    // Comfortably past the table's capacity, which is 64.
    const ASKS: u64 = 400;
    for n in 1..=ASKS {
        let key = format!("k{n:04}").into_bytes();
        let answered = ask(&caller.connection, &caller.put(n, &key, b"v")).await;
        assert!(
            answered.is_some(),
            "request {n} of {ASKS} was never answered\n-- voter 1 --\n{}\n-- voter 2 --\n{}\n-- voter 3 --\n{}",
            running[0].said(),
            running[1].said(),
            running[2].said()
        );
    }

    // And again with two callers in flight, which is what fills a
    // follower's table with the leader's proposals as well as its own
    // records. A follower in that state reclaims ahead of the leader,
    // and the next proposal names the command it has just retired: the
    // dependency guard has to read that as executed, because it was.
    // Four, not two. What this phase is really for is the race between
    // a voter hearing a command's identity from the leader and hearing
    // its content from the collector, and the more callers there are
    // the more often the first wins.
    const EACH: u64 = 120;
    const CALLERS: usize = 4;
    let mut callers = Vec::new();
    for n in 0..CALLERS {
        let session = [0x44 + n as u8; 16];
        callers.push(Caller::bind(&running[0], &cluster.ca, &cluster.ring, session).await);
    }
    async fn ask_all(caller: &Caller, tag: u8) -> u64 {
        let mut answered = 0;
        for n in 1..=EACH {
            let key = format!("c{tag:02x}-{n:04}").into_bytes();
            if ask(&caller.connection, &caller.put(n, &key, b"v"))
                .await
                .is_some()
            {
                answered += 1;
            }
        }
        answered
    }
    let mut work = Vec::new();
    for (n, caller) in callers.iter().enumerate() {
        work.push(ask_all(caller, n as u8 + 1));
    }
    // Every caller keeps one request in flight at a time, and all of
    // them are in flight at once.
    let (a, b, c, d) = tokio::join!(
        work.remove(0),
        work.remove(0),
        work.remove(0),
        work.remove(0)
    );
    let answered = vec![a, b, c, d];
    assert_eq!(
        answered,
        vec![EACH; CALLERS],
        "{CALLERS} callers past the capacity were answered {answered:?} of {EACH} each\n-- voter 1 --\n{}\n-- voter 2 --\n{}\n-- voter 3 --\n{}",
        running[0].said(),
        running[1].said(),
        running[2].said()
    );

    // The symptom of the defect was not a slow domain but a dead one:
    // every voter's table stayed full, so the next caller's session --
    // a replicated command like any other -- was refused at a door
    // that tells the caller nothing, and the binding waited out its
    // deadline. So the last thing asked here is a new session.
    let later = Caller::bind(&running[0], &cluster.ca, &cluster.ring, [0x50; 16]).await;
    assert!(
        ask(&later.connection, &later.put(1, b"after", b"v"))
            .await
            .is_some(),
        "a caller that arrived after the load was never answered\n-- voter 1 --\n{}\n-- voter 2 --\n{}\n-- voter 3 --\n{}",
        running[0].said(),
        running[1].said(),
        running[2].said()
    );

    // Two callers at once is also what makes a voter hear about a
    // command from a peer before the collector asks it for one, so this
    // run is where the holding path is exercised. The assertions above
    // are the ones that matter; these two say that they were not
    // passed vacuously, and that nothing was lost on the way.
    let said: Vec<String> = running.iter().map(Running::said).collect();
    assert!(
        said.iter()
            .any(|s| s.contains("holding evidence for a submitter it does not know yet")),
        "no voter ever held evidence, so this run did not exercise the path it is here for\n-- voter 1 --\n{}\n-- voter 2 --\n{}\n-- voter 3 --\n{}",
        said[0],
        said[1],
        said[2]
    );
    // What must not happen is the hold's own bound being reached. Under
    // this load a collector's fan-out is sometimes more than a peer's
    // lane can queue, the transport drops it, and that voter is never
    // told where the evidence for that command belongs -- so the hold
    // expiring is ordinary here and is not what this asserts. The bound
    // is sized for one hold's worth of that; reaching it would mean the
    // bound and the traffic had diverged.
    for (n, s) in said.iter().enumerate() {
        assert!(
            !s.contains("dropped held evidence for want of room"),
            "voter {} ran out of room to hold evidence in:\n{}",
            n + 1,
            s
        );
    }
    // That the hold is released on its window, not merely filled, is
    // not asserted here. A release needs a submission the transport
    // dropped under this load, and whether one is dropped on a given
    // run, to a given voter, is not something this test controls: an
    // assertion on it is a race outcome, not an invariant. The release
    // is covered deterministically instead, at three levels:
    // `coord-daemon`'s `parked.rs` (the next expiry is the oldest hold,
    // and moves on when it goes), `serve.rs`'s
    // `held_evidence_registers_its_own_next_expiry` (the serving loop
    // registers that deadline), and `repair.rs`'s
    // `a_duplicate_after_the_hold_expired_repairs_the_callers_evidence`
    // (three voters over real stores let a hold expire and repair).
    // What only this load shows stays above: the table does not fill,
    // every caller is answered, and the hold's bound is never reached.
}

/// Links a connection's age cap ends are dialled again, on both planes,
/// with no restart (task-d03).
///
/// The transport ends every connection at its age cap, twelve hours by
/// default and shortened here to three seconds. Dialled only when the
/// serving loop started, a mesh had no way back from that but restarting
/// its nodes: half a day after start the domain went quiet. Each voter
/// here loses every link it holds, on the peer plane -- both of its lanes,
/// control and bulk -- and on the api plane it submits over, and holds
/// them all again, and a request asked after the caps have run is
/// established by all three.
///
/// Debug builds only: the cap is set through a knob a release build does
/// not compile.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread")]
async fn links_the_age_cap_ends_are_dialled_again_on_both_planes() {
    let dir = workspace("age-cap");
    let cluster = three_voters(&dir);
    for config in &cluster.configs {
        assert_eq!(run(config, &["init"]).code, Some(0));
    }
    let running: Vec<Running> = cluster
        .configs
        .iter()
        .map(|c| start_with(c, &[("COORDD_TEST_CONNECTION_AGE_MS", "3000")]))
        .collect();
    for (n, node) in running.iter().enumerate() {
        assert!(
            node.waits_until(40, |said| healed(said, "peers connected=", 2)
                && came_back(&reported_bulk(said), 2)
                && healed(said, "voters submittable=", 2)),
            "voter {} did not get its links back after the age cap ended them:\n{}",
            n + 1,
            node.said()
        );
    }
    let caller = Caller::bind(&running[0], &cluster.ca, &cluster.ring, [0x4d; 16]).await;
    let answer = ask(&caller.connection, &caller.put(1, b"k", b"v"))
        .await
        .unwrap_or_else(|| {
            panic!(
                "the healed mesh did not establish a request\n-- 1 --\n{}\n-- 2 --\n{}\n-- 3 --\n{}",
                running[0].said(),
                running[1].said(),
                running[2].said()
            )
        });
    assert!(matches!(
        response_of(&answer).outcome,
        coord_types::wire_v1::OutcomeV1::Ok { .. }
    ));
}

/// A voter that is stopped and started again is dialled again by the
/// ones that stayed up, on both planes (task-d03).
///
/// The restarted voter dials its peers itself when it starts, which
/// brings its peer-plane links back from its own end. Its *collector*
/// links from the others are what nobody restored: an inbound collector
/// connection carries no replica identity, so the restarted voter's own
/// dials do not make it submittable from the survivors. They have to
/// dial it, and before this they never did.
#[tokio::test(flavor = "multi_thread")]
async fn a_restarted_voter_is_dialled_again_by_the_survivors() {
    let dir = workspace("restart-voter");
    let cluster = three_voters(&dir);
    for config in &cluster.configs {
        assert_eq!(run(config, &["init"]).code, Some(0));
    }
    let mut running: Vec<Running> = cluster.configs.iter().map(|c| start(c)).collect();
    for node in &running {
        assert!(
            node.waits_to_say("voters submittable=2 of 2"),
            "{}",
            node.said()
        );
    }
    // Voter 3 goes away, and the survivors see it go. Killed, it closes
    // nothing, so its links end at the transport's idle timeout.
    drop(running.pop());
    for node in &running {
        assert!(
            node.waits_until(50, |said| reported(said, "voters submittable=").last()
                == Some(&1)),
            "a survivor did not see voter 3 go:\n{}",
            node.said()
        );
    }
    running.push(start(&cluster.configs[2]));
    for (n, node) in running.iter().take(2).enumerate() {
        assert!(
            node.waits_until(30, |said| healed(said, "voters submittable=", 2)
                && reported(said, "peers connected=").last() == Some(&2)),
            "survivor {} did not dial the restarted voter again:\n{}",
            n + 1,
            node.said()
        );
    }
}

/// A submission made while the voters it needs were unreachable is
/// delivered when they come back, by its re-offer, and the caller gets
/// its answer without asking again (task-d03).
///
/// Voter 1 is left alone: a put it takes cannot be established, because
/// a majority is two. Voter 2 then comes back. Voter 1 has to dial it --
/// its collector link to voter 2 died with voter 2 -- and the re-offer
/// that was backing off has to go out when the link returns. Without the
/// re-dial the caller waits for ever: voter 2's own dials give it a
/// peer-plane link to voter 1, never a submission link from it.
#[tokio::test(flavor = "multi_thread")]
async fn a_submission_made_while_its_voters_were_away_is_delivered_when_they_return() {
    let dir = workspace("reoffer-return");
    let cluster = three_voters(&dir);
    for config in &cluster.configs {
        assert_eq!(run(config, &["init"]).code, Some(0));
    }
    let mut running: Vec<Running> = cluster.configs.iter().map(|c| start(c)).collect();
    for node in &running {
        assert!(
            node.waits_to_say("voters submittable=2 of 2"),
            "{}",
            node.said()
        );
    }
    // The session is bound while a majority is there: binding is itself
    // a replicated command.
    let caller = Caller::bind(&running[0], &cluster.ca, &cluster.ring, [0x4e; 16]).await;
    drop(running.pop());
    drop(running.pop());
    // Both planes, not only the submission links. A peer-plane link voter
    // 1 dialled itself outlives the killed voter until the idle timeout,
    // and while it is held a restarted voter 2's own dials lose the
    // collision to it: the surviving connection is the one the lower
    // replica identity dialled. Restarted inside that window, voter 2
    // would reach the peer plane only when the stale link ended, which is
    // the transport's idle timeout and not this test's subject.
    assert!(
        running[0].waits_until(50, |said| reported(said, "voters submittable=").last()
            == Some(&0)
            && reported(said, "peers connected=").last() == Some(&0)),
        "voter 1 did not see the others go:\n{}",
        running[0].said()
    );

    let put = caller.put(1, b"k", b"v");
    let connection = caller.connection.clone();
    let asked = tokio::spawn(async move { ask(&connection, &put).await });
    // Long enough for the offer to voter 2 to have failed and backed off.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(!asked.is_finished(), "a lone voter answered a put");

    let back = start(&cluster.configs[1]);
    let returned = std::time::Instant::now();
    let answer = asked.await.expect("the ask ran").unwrap_or_else(|| {
        panic!(
            "the submission was never delivered to the returning voter\n-- 1 --\n{}\n-- 2 --\n{}",
            running[0].said(),
            back.said()
        )
    });
    eprintln!(
        "answered {:?} after voter 2 was serving again",
        returned.elapsed()
    );
    eprintln!("-- 1 --\n{}\n-- 2 --\n{}", running[0].said(), back.said());
    assert!(matches!(
        response_of(&answer).outcome,
        coord_types::wire_v1::OutcomeV1::Ok { .. }
    ));
}

// ---------------------------------------------------------------------
// Leaf renewal inside the serving daemon (task-d02).
// ---------------------------------------------------------------------

/// Wall-clock seconds, as a leaf's validity is stated.
fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock after the epoch")
        .as_secs()
}

impl Ca {
    /// A leaf for `key` that is valid from a second ago for `secs`
    /// seconds, with the names and node identity [`Ca::issue`] gives.
    ///
    /// Short on purpose: renewal is continuous only because leaves are
    /// short-lived, and a test that wants to watch a node renew, or fail
    /// to, has to hold a leaf that ends while it watches. Returns the
    /// certificate and its `notAfter`.
    fn issue_short(&self, key: &rcgen::KeyPair, replica: u8, secs: u64) -> (Vec<u8>, u64) {
        self.issue_short_as(key, replica, secs, coord_types::wire_v1::PeerRole::Voter)
    }

    /// The same, for `role`: a collector's leaf names the node as
    /// `Frontend`.
    fn issue_short_as(
        &self,
        key: &rcgen::KeyPair,
        replica: u8,
        secs: u64,
        role: coord_types::wire_v1::PeerRole,
    ) -> (Vec<u8>, u64) {
        let identity = coord_node_issuer::NodeIdentity {
            cluster: coord_types::ids::ClusterId(CLUSTER),
            domain: coord_types::ids::DomainId(DOMAIN),
            node: coord_types::ids::ReplicaId([replica; 16]),
            incarnation: coord_types::ids::ReplicaIncarnation::new(1).expect("positive"),
            role,
        };
        let now = unix_now();
        let not_after = now + secs - 1;
        let mut params =
            rcgen::CertificateParams::new(vec![SERVER_NAME.to_string()]).expect("leaf params");
        params.not_before =
            time::OffsetDateTime::from_unix_timestamp(now as i64 - 1).expect("representable");
        params.not_after =
            time::OffsetDateTime::from_unix_timestamp(not_after as i64).expect("representable");
        params.extended_key_usages = vec![
            rcgen::ExtendedKeyUsagePurpose::ServerAuth,
            rcgen::ExtendedKeyUsagePurpose::ClientAuth,
        ];
        params.subject_alt_names = vec![
            rcgen::SanType::DnsName(SERVER_NAME.try_into().expect("dns name")),
            rcgen::SanType::IpAddress(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)),
            rcgen::SanType::URI(
                coord_node_issuer::node_uri(&identity)
                    .try_into()
                    .expect("uri"),
            ),
        ];
        let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).expect("ca params");
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let issuer = rcgen::Issuer::from_params(&ca_params, &self.key);
        let certificate = params.signed_by(key, &issuer).expect("leaf cert");
        (certificate.der().to_vec(), not_after)
    }
}

/// The platform identity the issuer's policy matches, and the audience
/// its assertions carry.
const K8S_ISS: &str = "https://kubernetes.default.svc";
const ENROLL_AUD: &str = "node-enrollment";

/// A node issuer serving this domain's CA over plain HTTP on loopback,
/// in this test's process: the same `coord_node_issuer::http::router` a
/// deployment runs, with a workload identity provider whose assertion
/// the node reads from a file.
struct NodeIssuerFixture {
    state: std::sync::Arc<coord_node_issuer::IssuerState>,
    /// The workload identity provider's key, which signs assertions.
    idp: rcgen::KeyPair,
}

impl NodeIssuerFixture {
    /// An issuer signing with `ca`, whose policy lets the workload
    /// `voters/voter-<n>` enroll node `n` as a voter, and as that node's
    /// collector (`Frontend`), for `nodes`.
    ///
    /// The voter rule comes first, so a request that did not say which
    /// role it asks for would be answered by it, and a collector's
    /// renewal refused for coming back as a voter.
    fn new(ca: &Ca, nodes: &[u8]) -> Self {
        let now = unix_now();
        let idp = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).expect("idp key");
        let point = idp.public_key_raw();
        let jwks = serde_json::to_vec(&serde_json::json!({"keys": [{
            "kty": "EC", "crv": "P-256", "kid": "kk", "alg": "ES256", "use": "sig",
            "x": b64url(&point[1..33]), "y": b64url(&point[33..65]),
        }]}))
        .expect("jwks");
        let config = coord_authn::IssuerConfig {
            name: "k8s".into(),
            issuer: K8S_ISS.into(),
            jwks_url: "https://k8s/keys".into(),
            algorithms: vec![jsonwebtoken::Algorithm::ES256],
            audiences: vec![ENROLL_AUD.into()],
            max_age_secs: Some(3600),
            allow_insecure_loopback: false,
        };
        let mut registry =
            coord_authn::Registry::new(vec![config], coord_authn::JwksLimits::default())
                .expect("registry");
        registry.install_keys("k8s", &jwks, now).expect("keys");
        let kinds = [(
            "k8s".to_string(),
            coord_authn::WorkloadKind::Kubernetes(coord_authn::KubernetesMode::Offline),
        )]
        .into_iter()
        .collect();
        let verifier = coord_authn::WifVerifier::new(registry, kinds);
        let signer =
            coord_node_issuer::Ca::load(ca.certificate.der(), &ca.key.serialize_der(), now)
                .expect("the domain's CA is a usable issuer CA");
        let rules = nodes
            .iter()
            .flat_map(|n| {
                [
                    coord_types::wire_v1::PeerRole::Voter,
                    coord_types::wire_v1::PeerRole::Frontend,
                ]
                .map(|role| (n, role))
            })
            .map(|(n, role)| coord_node_issuer::RolePolicy {
                issuer: "k8s".into(),
                required: [
                    ("namespace".to_string(), "voters".to_string()),
                    ("serviceaccount".to_string(), format!("voter-{n}")),
                ]
                .into_iter()
                .collect(),
                cluster: coord_types::ids::ClusterId(CLUSTER),
                domain: coord_types::ids::DomainId(DOMAIN),
                nodes: vec![coord_types::ids::ReplicaId([*n; 16])],
                role,
                min_incarnation: 1,
                max_lifetime_secs: 3600,
                dns_names: vec![SERVER_NAME.into()],
                ip_addresses: vec![std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)],
            })
            .collect();
        let state = coord_node_issuer::IssuerState::new(
            coord_node_issuer::NodeIssuer::new(verifier, signer, rules),
            Box::new(coord_node_issuer::SystemSignClock { uncertainty: 1 }),
            4,
            64 * 1024,
        );
        NodeIssuerFixture {
            state: std::sync::Arc::new(state),
            idp,
        }
    }

    /// Serve on `port` from now on, until the test ends.
    async fn serve(&self, port: u16) {
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", port))
            .await
            .expect("the issuer's port is free");
        let router = coord_node_issuer::router(std::sync::Arc::clone(&self.state));
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
    }

    /// Write the assertion workload `voters/voter-<n>` presents.
    fn assertion(&self, path: &Path, n: u8) {
        let now = unix_now();
        let mut header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::ES256);
        header.kid = Some("kk".into());
        let claims = serde_json::json!({
            "iss": K8S_ISS,
            "sub": format!("system:serviceaccount:voters:voter-{n}"),
            "aud": ENROLL_AUD,
            "iat": now,
            "exp": now + 900,
            "kubernetes.io": {"namespace": "voters", "serviceaccount": {"name": format!("voter-{n}")}},
        });
        let token = jsonwebtoken::encode(
            &header,
            &claims,
            &jsonwebtoken::EncodingKey::from_ec_der(&self.idp.serialize_der()),
        )
        .expect("assertion");
        std::fs::write(path, token).expect("write assertion");
    }
}

/// Give `config` a renewal section enrolling at a loopback issuer on
/// `port`, with no spread, so the leaf is due at exactly two thirds of
/// its life.
fn renew_at(config: &Path, port: u16, assertion: &Path) {
    let mut text = std::fs::read_to_string(config).expect("read config");
    text.push_str(&format!(
        "\n[renewal]\n\
         issuer = \"http://127.0.0.1:{port}\"\n\
         assertion = \"{}\"\n\
         lifetime_secs = 120\n\
         jitter_secs = 0\n\
         allow_insecure_loopback = true\n",
        assertion.display()
    ));
    std::fs::write(config, text).expect("write config");
}

/// Replace the collector leaf in `dir` with one that ends `secs` from
/// now, under the collector's own key; its `notAfter`.
fn short_collector(dir: &Path, ca: &Ca, replica: u8, secs: u64) -> u64 {
    use rustls_pki_types::pem::PemObject;
    let key = rustls_pki_types::PrivateKeyDer::from_pem_file(dir.join("collector.key"))
        .expect("the collector key");
    let key = rcgen::KeyPair::try_from(&key).expect("a usable collector key");
    let (leaf, not_after) = ca.issue_short_as(
        &key,
        replica,
        secs,
        coord_types::wire_v1::PeerRole::Frontend,
    );
    std::fs::write(dir.join("collector.pem"), pem("CERTIFICATE", &leaf)).expect("collector cert");
    not_after
}

/// The role a leaf on disk names.
fn role_on_disk(path: &Path) -> coord_types::wire_v1::PeerRole {
    use rustls_pki_types::pem::PemObject;
    let der = rustls_pki_types::CertificateDer::pem_file_iter(path)
        .expect("readable")
        .next()
        .expect("a certificate")
        .expect("pem");
    let (_, x509) = x509_parser::parse_x509_certificate(&der).expect("x509");
    x509.subject_alternative_name()
        .expect("sans")
        .expect("sans")
        .value
        .general_names
        .iter()
        .find_map(|name| match name {
            x509_parser::extensions::GeneralName::URI(uri) => {
                coord_node_issuer::parse_node_uri(uri).map(|id| id.role)
            }
            _ => None,
        })
        .expect("a node identity")
}

/// A single-voter node holding a leaf that ends `secs` from now, and the
/// domain's CA, key ring and the leaf's `notAfter`.
fn short_lived_voter(dir: &Path, secs: u64) -> (Ca, coord_sts::KeyRing, PathBuf, u64) {
    let ca = credentials(dir, 1, coord_types::wire_v1::PeerRole::Voter);
    let key = rcgen::KeyPair::try_from(ca.node_key.as_slice()).expect("node key");
    let (leaf, not_after) = ca.issue_short(&key, 1, secs);
    std::fs::write(dir.join("node.pem"), pem("CERTIFICATE", &leaf)).expect("cert");
    genesis_of(dir, 1, Some(&ca.node_spki));
    let ring = sts_keys(dir);
    let path = config_only(dir);
    (ca, ring, path, not_after)
}

/// The leaf at `path`: its SubjectPublicKeyInfo and `notAfter`.
fn leaf_on_disk(path: &Path) -> (Vec<u8>, u64) {
    use rustls_pki_types::pem::PemObject;
    let der = rustls_pki_types::CertificateDer::pem_file_iter(path)
        .expect("readable")
        .next()
        .expect("a certificate")
        .expect("pem");
    let (_, x509) = x509_parser::parse_x509_certificate(&der).expect("x509");
    (
        x509.public_key().raw.to_vec(),
        x509.validity().not_after.timestamp() as u64,
    )
}

/// Sleep until the wall clock is past `unix`.
async fn until_past(unix: u64) {
    while unix_now() <= unix {
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// A node whose leaf falls due renews it in place and keeps serving
/// (task-d02): no restart, and no connection dropped for the renewal.
///
/// The issuer is down at the due point and comes back before the
/// deadline, so this is also the outage the early due point is for: the
/// node reports the failed attempt, retries, and renews when the issuer
/// answers. The renewed leaf is on disk under the same key with a later
/// `notAfter`, so a restart would come back on it. A caller that bound
/// before the renewal was authenticated under the old leaf, and the node
/// ends that connection at the old leaf's `notAfter` -- no connection
/// outlives the leaf this end presented on it -- while a caller arriving
/// after that instant connects and is served under the renewed one,
/// which it could not be by a node still presenting the old leaf.
#[tokio::test(flavor = "multi_thread")]
async fn a_leaf_that_falls_due_is_renewed_in_place_and_serving_carries_on() {
    let dir = workspace("renew");
    let (ca, ring, path, old_not_after) = short_lived_voter(&dir, 30);
    let port = free_port();
    let issuer = NodeIssuerFixture::new(&ca, &[1]);
    issuer.assertion(&dir.join("assertion.jwt"), 1);
    renew_at(&path, port, &dir.join("assertion.jwt"));
    assert_eq!(run(&path, &["init"]).code, Some(0));
    let (spki_before, _) = leaf_on_disk(&dir.join("node.pem"));

    let daemon = start(&path);
    let report = daemon.out.lock().expect("not poisoned").clone();
    assert!(
        report.contains("renewal configured")
            && report.contains(&format!("expires_at={old_not_after}"))
            && report.contains("state=wait"),
        "the startup report does not say when this leaf is renewed:\n{report}"
    );
    let early = Caller::bind(&daemon, &ca, &ring, [0x51; 16]).await;

    // The issuer is not there when the leaf falls due.
    assert!(
        daemon.waits_until(40, |said| said.contains("renewal attempt failed")),
        "no attempt was made at the due point:\n{}",
        daemon.said()
    );
    assert!(
        unix_now() < old_not_after,
        "the first attempt came only at the deadline"
    );
    issuer.serve(port).await;
    assert!(
        daemon.waits_until(20, |said| said.contains("renewal renewed expires_at")),
        "the node did not renew once the issuer was back:\n{}",
        daemon.said()
    );
    // Written where a restart reads it: the same key, a later end.
    let (spki_after, new_not_after) = leaf_on_disk(&dir.join("node.pem"));
    assert_eq!(spki_after, spki_before, "the renewal changed the key");
    assert!(
        new_not_after > old_not_after,
        "{new_not_after} <= {old_not_after}"
    );

    // Served before the old leaf's end...
    let answer = ask(&early.connection, &early.put(1, b"k", b"v"))
        .await
        .expect("a caller connected before the renewal is served inside the old leaf's life");
    let outcome = response_of(&answer).outcome;
    assert!(
        matches!(outcome, coord_types::wire_v1::OutcomeV1::Ok { .. }),
        "the early caller's write was answered {outcome:?}:\n{}",
        daemon.said()
    );
    // ...and closed at it: that connection was authenticated under the
    // old leaf, and nothing is carried under a leaf past its end.
    until_past(old_not_after + 1).await;
    match early.connection.close_reason() {
        Some(quinn::ConnectionError::ApplicationClosed(close)) => assert_eq!(
            close.error_code,
            quinn::VarInt::from_u32(coord_transport::CloseCode::Expired as u32),
            "closed for something other than the leaf's end"
        ),
        other => panic!(
            "a connection outlived the leaf it was authenticated under: {other:?}\n{}",
            daemon.said()
        ),
    }
    // A caller arriving now connects under the renewed leaf, which it
    // could not to a node still presenting the old one.
    let late = Caller::bind(&daemon, &ca, &ring, [0x52; 16]).await;
    let answer = ask(&late.connection, &late.range(1, b"k"))
        .await
        .expect("a caller arriving after the old leaf's end is served");
    let outcome = response_of(&answer).outcome;
    assert!(
        matches!(outcome, coord_types::wire_v1::OutcomeV1::Ok { .. }),
        "the late caller's read was answered {outcome:?}:\n{}",
        daemon.said()
    );
    assert!(
        !daemon.said().contains("renewal expired"),
        "{}",
        daemon.said()
    );
}

/// With the issuer down from the due point, the node serves to its
/// deadline and stops there (task-d02). It never serves on the expired
/// leaf, and the issuer coming back afterwards does not revive it: a
/// restart on the expired leaf is refused before anything is opened.
#[tokio::test(flavor = "multi_thread")]
async fn with_the_issuer_down_a_node_serves_to_its_deadline_and_stops_there() {
    let dir = workspace("renew-outage");
    let (ca, ring, path, not_after) = short_lived_voter(&dir, 18);
    let port = free_port();
    let issuer = NodeIssuerFixture::new(&ca, &[1]);
    issuer.assertion(&dir.join("assertion.jwt"), 1);
    renew_at(&path, port, &dir.join("assertion.jwt"));
    assert_eq!(run(&path, &["init"]).code, Some(0));

    let mut daemon = start(&path);
    let caller = Caller::bind(&daemon, &ca, &ring, [0x53; 16]).await;
    assert!(
        daemon.waits_until(30, |said| said.contains("renewal attempt failed")),
        "no attempt was made at the due point:\n{}",
        daemon.said()
    );
    // Due, and not renewed: still valid, so still serving.
    assert!(unix_now() < not_after);
    let answer = ask(&caller.connection, &caller.put(1, b"k", b"v"))
        .await
        .expect("a node inside its leaf's life serves through an outage");
    assert!(matches!(
        response_of(&answer).outcome,
        coord_types::wire_v1::OutcomeV1::Ok { .. }
    ));

    // And at the deadline it stops.
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    let status = loop {
        if let Some(status) = daemon.child.try_wait().expect("wait") {
            break status;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the node kept serving past its leaf's end:\n{}",
            daemon.said()
        );
        std::thread::sleep(Duration::from_millis(50));
    };
    assert!(
        unix_now() >= not_after,
        "the node stopped before its leaf's end"
    );
    assert_eq!(status.code(), Some(2), "{}", daemon.said());
    // The reader threads have the last lines once the pipe closes.
    assert!(
        daemon.waits_until(5, |said| said.contains("reason=credential-expired")),
        "{}",
        daemon.said()
    );
    let said = daemon.said();
    assert!(said.contains("renewal expired"), "{said}");
    assert!(said.contains("phase=quarantined"), "{said}");
    assert!(!said.contains("renewal renewed expires_at"), "{said}");
    assert!(said.contains("renewal renewed=0 "), "{said}");

    // The issuer comes back. Nothing revives the node by itself: a
    // restart on the expired leaf is refused before a store is opened.
    // (Past the second `notAfter` names: X.509 counts that second as
    // valid, while the node stops serving at its start.)
    issuer.serve(port).await;
    until_past(not_after + 1).await;
    let restarted = run(&path, &[]);
    assert_eq!(
        restarted.code,
        Some(2),
        "{}{}",
        restarted.out,
        restarted.err
    );
    assert!(
        restarted.err.contains("trust bundle"),
        "the refusal did not say the leaf is not valid: {}",
        restarted.err
    );
}

/// A node that does not renew stops at its leaf's end the same way one
/// that renews does (task-d02; design Sections 10.4, 20.4): the same
/// exit status and the same quarantine reason, so an operator watches for
/// one signal whatever the configuration. Before it stops, its transport
/// has already ended the connection it accepted under that leaf.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_does_not_renew_stops_at_its_leafs_end_like_one_that_does() {
    let dir = workspace("no-renewal");
    let (ca, ring, path, not_after) = short_lived_voter(&dir, 12);
    let init = run(&path, &["init"]);
    assert_eq!(init.code, Some(0), "{}{}", init.out, init.err);

    let mut daemon = start(&path);
    let report = daemon.out.lock().expect("not poisoned").clone();
    assert!(
        report.contains("renewal not-configured")
            && report.contains(&format!("expires_at={not_after}")),
        "the startup report does not say when this leaf ends:\n{report}"
    );
    let caller = Caller::bind(&daemon, &ca, &ring, [0x54; 16]).await;
    let answer = ask(&caller.connection, &caller.put(1, b"k", b"v"))
        .await
        .expect("a node inside its leaf's life serves");
    assert!(matches!(
        response_of(&answer).outcome,
        coord_types::wire_v1::OutcomeV1::Ok { .. }
    ));

    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    let status = loop {
        if let Some(status) = daemon.child.try_wait().expect("wait") {
            break status;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "a node without renewal kept serving past its leaf's end:\n{}",
            daemon.said()
        );
        std::thread::sleep(Duration::from_millis(50));
    };
    assert!(
        unix_now() >= not_after,
        "the node stopped before its leaf's end"
    );
    assert_eq!(status.code(), Some(2), "{}", daemon.said());
    assert!(
        daemon.waits_until(5, |said| said.contains("reason=credential-expired")),
        "{}",
        daemon.said()
    );
    let said = daemon.said();
    assert!(said.contains("phase=quarantined"), "{said}");
    assert!(
        said.contains(&format!("renewal not-configured expires_at={not_after}:")),
        "{said}"
    );
    // The caller's connection went with the leaf, not with the process:
    // it was closed as expired, which a process that merely exited would
    // not have said.
    match caller.connection.close_reason() {
        Some(quinn::ConnectionError::ApplicationClosed(close)) => assert_eq!(
            close.error_code,
            quinn::VarInt::from_u32(coord_transport::CloseCode::Expired as u32)
        ),
        other => panic!("the caller's connection ended for {other:?}"),
    }
}

/// A collector's leaf is renewed like the node's, under the same
/// `[renewal]` section and its own key, and what it submits keeps going
/// past the old leaf's end (task-d02).
///
/// Voter 1's collector holds a short leaf; its node leaf is long. The
/// startup report and `inspect` name both leaves. The collector leaf is
/// renewed as `Frontend` -- the issuer holds a voter rule for the same
/// workload ahead of it, so the request has to say which it is -- and
/// written where a restart reads it, the node's left as it was. At the old
/// collector leaf's end, the links it was presented on close, and voter 1
/// dials them again under the renewed one: `voters submittable=` falls
/// and comes back to 2. Had the renewed leaf not been put into service,
/// voter 1 would dial nothing under the expired one and it would not.
#[tokio::test(flavor = "multi_thread")]
async fn a_collectors_leaf_is_renewed_and_its_links_come_back_under_it() {
    let dir = workspace("renew-collector");
    let cluster = three_voters(&dir);
    let n1 = dir.join("n1");
    let old_not_after = short_collector(&n1, &cluster.ca, 1, 36);
    let (node_spki, node_not_after) = leaf_on_disk(&n1.join("node.pem"));
    let (collector_spki, _) = leaf_on_disk(&n1.join("collector.pem"));
    let port = free_port();
    let issuer = NodeIssuerFixture::new(&cluster.ca, &[1]);
    issuer.assertion(&n1.join("assertion.jwt"), 1);
    renew_at(&cluster.configs[0], port, &n1.join("assertion.jwt"));
    issuer.serve(port).await;

    let inspected = run(&cluster.configs[0], &["inspect"]);
    assert_eq!(inspected.code, Some(0), "{}", inspected.err);
    assert!(
        inspected.out.contains("collector leaf issued_at=")
            && inspected
                .out
                .contains(&format!("expires_at={old_not_after} "))
            && inspected.out.contains("driver=configured"),
        "inspect does not report the collector leaf:\n{}",
        inspected.out
    );
    for config in &cluster.configs {
        assert_eq!(run(config, &["init"]).code, Some(0));
    }
    let running: Vec<Running> = cluster.configs.iter().map(|c| start(c)).collect();
    let report = running[0].out.lock().expect("not poisoned").clone();
    assert!(
        report
            .lines()
            .any(|l| l.starts_with("renewal configured issued_at="))
            && report.contains("collector renewal configured issued_at=")
            && report.contains(&format!("expires_at={old_not_after} ")),
        "the startup report does not name both leaves:\n{report}"
    );
    assert!(
        running[0].waits_until(40, |said| said
            .contains("collector renewal renewed expires_at")),
        "the collector leaf was not renewed:\n{}",
        running[0].said()
    );
    // Written where a restart reads it: the collector's key, a later end,
    // still the collector's role; the node's leaf untouched.
    let (spki_after, new_not_after) = leaf_on_disk(&n1.join("collector.pem"));
    assert_eq!(
        spki_after, collector_spki,
        "the renewal changed the collector key"
    );
    assert!(
        new_not_after > old_not_after,
        "{new_not_after} <= {old_not_after}"
    );
    assert_eq!(
        role_on_disk(&n1.join("collector.pem")),
        coord_types::wire_v1::PeerRole::Frontend
    );
    assert_eq!(
        leaf_on_disk(&n1.join("node.pem")),
        (node_spki, node_not_after),
        "the collector's renewal touched the node's leaf"
    );

    // Past the old collector leaf's end, and then some: X.509 counts the
    // `notAfter` second as valid, so a count read at the boundary proves
    // nothing.
    until_past(old_not_after + 2).await;
    assert!(
        running[0].waits_until(60, |said| healed(said, "voters submittable=", 2)),
        "voter 1's collector links did not come back under the renewed leaf:\n{}",
        running[0].said()
    );
    let said = running[0].said();
    assert!(!said.contains("collector renewal expired"), "{said}");
    assert!(!said.contains("reason=credential-expired"), "{said}");
}

/// A collector leaf that nothing renews ends the node at its `notAfter`,
/// the same way the node's own leaf does (task-d02): a frontend whose
/// collector can no longer reach another voter is half a node.
#[tokio::test(flavor = "multi_thread")]
async fn a_collector_leaf_nothing_renews_ends_the_node_at_its_end() {
    let dir = workspace("collector-expiry");
    let (ca, _ring, path, node_not_after) = short_lived_voter(&dir, 3000);
    let not_after = short_collector(&dir, &ca, 1, 12);
    assert_eq!(run(&path, &["init"]).code, Some(0));
    let mut daemon = start(&path);
    let report = daemon.out.lock().expect("not poisoned").clone();
    assert!(
        report.contains("collector renewal not-configured")
            && report.contains(&format!("expires_at={not_after}")),
        "the startup report does not say when the collector leaf ends:\n{report}"
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    let status = loop {
        if let Some(status) = daemon.child.try_wait().expect("wait") {
            break status;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the node kept serving past its collector leaf's end:\n{}",
            daemon.said()
        );
        std::thread::sleep(Duration::from_millis(50));
    };
    assert!(
        unix_now() >= not_after,
        "the node stopped before the collector leaf's end"
    );
    assert!(unix_now() < node_not_after);
    assert_eq!(status.code(), Some(2), "{}", daemon.said());
    assert!(
        daemon.waits_until(5, |said| said.contains("reason=credential-expired")),
        "{}",
        daemon.said()
    );
    assert!(
        daemon.said().contains(&format!(
            "collector renewal not-configured expires_at={not_after}: this node's collector leaf"
        )),
        "{}",
        daemon.said()
    );
}

/// The renewed leaf of one voter of three is admitted by its peers as a
/// renewal (task-d02): once the old leaf's end has closed every link it
/// authenticated, the peers dial and accept the node again under the new
/// one, and a request through it -- it leads, so nothing is established
/// without its links -- is established by the three.
#[tokio::test(flavor = "multi_thread")]
async fn peers_admit_a_voters_renewed_leaf() {
    let dir = workspace("renew-peers");
    let cluster = three_voters(&dir);
    let n1 = dir.join("n1");
    let key = rcgen::KeyPair::try_from(cluster.ca.node_key.as_slice()).expect("voter 1 key");
    let (leaf, old_not_after) = cluster.ca.issue_short(&key, 1, 36);
    std::fs::write(n1.join("node.pem"), pem("CERTIFICATE", &leaf)).expect("cert");
    let port = free_port();
    let issuer = NodeIssuerFixture::new(&cluster.ca, &[1]);
    issuer.assertion(&n1.join("assertion.jwt"), 1);
    renew_at(&cluster.configs[0], port, &n1.join("assertion.jwt"));
    issuer.serve(port).await;
    for config in &cluster.configs {
        assert_eq!(run(config, &["init"]).code, Some(0));
    }
    let running: Vec<Running> = cluster.configs.iter().map(|c| start(c)).collect();
    for node in &running {
        assert!(
            node.waits_to_say("peers connected=2 of 2"),
            "{}",
            node.said()
        );
    }
    assert!(
        running[0].waits_until(40, |said| said.contains("renewal renewed expires_at")),
        "voter 1 did not renew:\n{}",
        running[0].said()
    );
    // The old leaf's end closes the links it authenticated -- each peer
    // holds that deadline for voter 1's connections, and may act on it up
    // to a second early -- and the peers get them back under the renewed
    // one. What each says from just before that instant has to show the
    // link going and coming back.
    //
    // Checked from two seconds past it. A link dialled again within the
    // second `notAfter` names is still accepted under the old leaf --
    // X.509 counts that second as valid -- and is closed again at once,
    // so a count read at the boundary can say 2 for a node its peers are
    // about to refuse.
    until_past(old_not_after - 3).await;
    let marks: Vec<usize> = running.iter().map(|node| node.said().len()).collect();
    until_past(old_not_after + 2).await;
    let returned = |said: &str| {
        let counts = reported(said, "peers connected=");
        counts
            .iter()
            .position(|n| *n < 2)
            .is_some_and(|down| counts[down..].contains(&2))
            && counts.last() == Some(&2)
    };
    for (n, node) in running.iter().enumerate().skip(1) {
        assert!(
            node.waits_until(30, |said| returned(&said[marks[n]..])),
            "voter {} did not take voter 1 back under its renewed leaf:\n{}",
            n + 1,
            &node.said()[marks[n]..]
        );
        assert!(
            !node.said()[marks[n]..].contains("Rejected(Rejected("),
            "voter {} refused voter 1's renewed leaf:\n{}",
            n + 1,
            node.said()
        );
    }
    // And they stay back. A link that is refused keeps being dialled, and
    // each dial that the old leaf's last second let through is closed at
    // once; a mesh that has really taken the node back says nothing more.
    let settled: Vec<usize> = running.iter().map(|node| node.said().len()).collect();
    tokio::time::sleep(Duration::from_secs(3)).await;
    for (n, node) in running.iter().enumerate().skip(1) {
        let said = node.said();
        assert!(
            reported(&said[settled[n]..], "peers connected=").is_empty()
                && reported(&said[marks[n]..], "peers connected=").last() == Some(&2),
            "voter {}'s link to voter 1 did not hold:\n{}",
            n + 1,
            &said[marks[n]..]
        );
    }
    let caller = Caller::bind(&running[0], &cluster.ca, &cluster.ring, [0x54; 16]).await;
    let answer = ask(&caller.connection, &caller.put(1, b"k", b"v"))
        .await
        .unwrap_or_else(|| {
            panic!(
                "the renewed voter's request was not established\n-- 1 --\n{}\n-- 2 --\n{}\n-- 3 --\n{}",
                running[0].said(),
                running[1].said(),
                running[2].said()
            )
        });
    assert!(matches!(
        response_of(&answer).outcome,
        coord_types::wire_v1::OutcomeV1::Ok { .. }
    ));
    for node in &running {
        assert!(!node.said().contains("renewal expired"), "{}", node.said());
    }
}

/// The value a `Range` of one key answered with, if any.
fn read_value(answer: &coord_types::wire_v1::Frame) -> Option<Vec<u8>> {
    let response = response_of(answer);
    let coord_types::wire_v1::OutcomeV1::Ok { result, .. } = &response.outcome else {
        panic!("the read was not answered with a result: {response:?}");
    };
    let read: coord_state::Response =
        postcard::from_bytes(result.as_slice()).expect("the read's result decodes");
    match read.outcome {
        coord_state::Outcome::Range { items, .. } => items.first().map(|i| i.entry.value.clone()),
        other => panic!("a range was answered with {other:?}"),
    }
}

/// A leader killed and started again before anyone noticed it had gone
/// does not go on leading the ballot it had (task-d01).
///
/// Its command table, proposals and sequence numbers were in memory. Had
/// it resumed the genesis ballot it would have proposed again from
/// sequence zero, its followers would have accepted -- the survivors
/// still hold its old links, so nobody else campaigns -- and a new command
/// could have been ordered against one the domain had already committed.
/// It comes back following the ballot that names it, which it does not
/// lead, campaigns for the next one, and leads that only once a majority's
/// reports have rebuilt what it lost. What was written before is what
/// every voter reads after.
#[tokio::test(flavor = "multi_thread")]
async fn a_leader_restarted_before_it_is_missed_campaigns_rather_than_resuming_its_ballot() {
    let dir = workspace("leader-restart");
    let cluster = three_voters(&dir);
    for config in &cluster.configs {
        assert_eq!(run(config, &["init"]).code, Some(0));
    }
    let mut running: Vec<Running> = cluster.configs.iter().map(|c| start(c)).collect();
    for node in &running {
        assert!(
            node.waits_to_say("voters submittable=2 of 2"),
            "{}",
            node.said()
        );
    }
    assert!(
        running[0].waits_to_say("this voter leads ballot 0"),
        "{}",
        running[0].said()
    );
    let before = Caller::bind(&running[1], &cluster.ca, &cluster.ring, [0x61; 16]).await;
    let put = ask(&before.connection, &before.put(1, b"k", b"before"))
        .await
        .expect("the domain established a write while its leader was up");
    assert!(matches!(
        response_of(&put).outcome,
        coord_types::wire_v1::OutcomeV1::Ok { .. }
    ));

    // Killed and started again at once: the survivors still hold its old
    // links, so as far as they know it never went.
    drop(running.remove(0));
    let back = start(&cluster.configs[0]);
    running.insert(0, back);
    assert!(
        running[0].waits_until(120, |said| said.contains("this voter leads ballot 1")),
        "the restarted leader did not win the next ballot:\n-- 1 --\n{}\n-- 2 --\n{}\n-- 3 --\n{}",
        running[0].said(),
        running[1].said(),
        running[2].said()
    );
    assert!(
        !running[0].said().contains("this voter leads ballot 0"),
        "the restarted leader resumed the genesis ballot:\n{}",
        running[0].said()
    );
    for node in &running[1..] {
        assert!(
            node.waits_until(30, |said| said.contains("this voter follows ballot 1")),
            "a survivor did not follow the restarted leader's new ballot:\n{}",
            node.said()
        );
    }
    // A survivor's collector link to the old process is a connection to
    // nothing until the transport's idle timeout ends it (the restart
    // collision window task-d03 records), and what it submits meanwhile
    // waits for the link that replaces it. So each survivor is asked
    // through once that link is back.
    for node in &running[1..] {
        assert!(
            node.waits_until(90, |said| healed(said, "voters submittable=", 2)),
            "a survivor's collector did not get its link to the restarted leader back:\n{}",
            node.said()
        );
    }

    // Written before, read after, at every voter; and a write after is
    // what every voter reads next.
    let callers = [
        Caller::bind(&running[0], &cluster.ca, &cluster.ring, [0x62; 16]).await,
        Caller::bind(&running[1], &cluster.ca, &cluster.ring, [0x63; 16]).await,
        Caller::bind(&running[2], &cluster.ca, &cluster.ring, [0x64; 16]).await,
    ];
    for (n, caller) in callers.iter().enumerate() {
        let read = ask(&caller.connection, &caller.range(1, b"k"))
            .await
            .unwrap_or_else(|| panic!("voter {} did not answer a read", n + 1));
        assert_eq!(
            read_value(&read).as_deref(),
            Some(&b"before"[..]),
            "voter {}",
            n + 1
        );
    }
    let put = ask(&callers[0].connection, &callers[0].put(2, b"k", b"after"))
        .await
        .expect("the new ballot established a write");
    assert!(matches!(
        response_of(&put).outcome,
        coord_types::wire_v1::OutcomeV1::Ok { .. }
    ));
    for (n, caller) in callers.iter().enumerate() {
        let read = ask(&caller.connection, &caller.range(3, b"k"))
            .await
            .unwrap_or_else(|| panic!("voter {} did not answer a read", n + 1));
        assert_eq!(
            read_value(&read).as_deref(),
            Some(&b"after"[..]),
            "voter {}",
            n + 1
        );
    }
}

/// The proposals an early-sending leader sent, from the last interval
/// snapshot in `said` (task-d98).
fn early_sends(said: &str) -> u64 {
    said.lines()
        .rev()
        .filter_map(|line| line.strip_prefix("metrics "))
        .filter_map(|rendered| serde_json::from_str::<serde_json::Value>(rendered).ok())
        .filter_map(|snapshot| {
            snapshot
                .pointer("/cost/Observed/resends/early")
                .and_then(serde_json::Value::as_u64)
        })
        .next()
        .unwrap_or(0)
}

/// A genesis leader that sent its proposals before their batches were
/// durable, killed and started again at once, comes back following
/// (task-d98, design Section 4.8's fourth condition).
///
/// With `EarlyProposal` active on every voter's store, the leader sends a
/// proposal to the follower outside the fast set as soon as it is
/// batched, once its first batch is durable. That first batch is what
/// keeps a restart from reading its store as fresh: had it come back
/// leading the genesis ballot, it would have numbered its proposals from
/// zero again over orders that follower already held. It campaigns
/// instead, and what was written before is what every voter reads after.
#[tokio::test(flavor = "multi_thread")]
async fn a_leader_that_sent_early_and_restarted_comes_back_following() {
    let dir = workspace("early-restart");
    let cluster = three_voters(&dir);
    for (i, config) in cluster.configs.iter().enumerate() {
        let mut text = std::fs::read_to_string(config).expect("read config");
        text.push_str("\n[metrics]\ninterval_seconds = 1\n");
        std::fs::write(config, text).expect("write config");
        assert_eq!(run(config, &["init"]).code, Some(0));
        let node = u8::try_from(i + 1).unwrap();
        write_activation_of(
            &dir.join(format!("n{node}")),
            node,
            &[coord_types::formats::Feature::EarlyProposal.id()],
            &[1, 2, 3],
        );
    }
    let mut running: Vec<Running> = cluster.configs.iter().map(|c| start(c)).collect();
    for node in &running {
        assert!(
            node.waits_to_say("voters submittable=2 of 2"),
            "{}",
            node.said()
        );
    }
    assert!(
        running[0].waits_to_say("this voter leads ballot 0"),
        "{}",
        running[0].said()
    );
    // Writes, paced, until the leader has sent one early: it sends early
    // only to a follower that has said it holds the activation (task-d99),
    // which may land after the first few writes.
    let before = Caller::bind(&running[1], &cluster.ca, &cluster.ring, [0x65; 16]).await;
    let mut sequence = 0u64;
    while early_sends(&running[0].said()) == 0 {
        sequence += 1;
        assert!(
            sequence <= 60,
            "the leader sent nothing early with the feature active:\n{}",
            running[0].said()
        );
        let put = ask(&before.connection, &before.put(sequence, b"k", b"before"))
            .await
            .expect("the domain established a write while its leader was up");
        assert!(matches!(
            response_of(&put).outcome,
            coord_types::wire_v1::OutcomeV1::Ok { .. }
        ));
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    }

    drop(running.remove(0));
    let back = start(&cluster.configs[0]);
    running.insert(0, back);
    assert!(
        running[0].waits_until(120, |said| said.contains("this voter leads ballot 1")),
        "the restarted leader did not win the next ballot:\n-- 1 --\n{}\n-- 2 --\n{}\n-- 3 --\n{}",
        running[0].said(),
        running[1].said(),
        running[2].said()
    );
    assert!(
        !running[0].said().contains("this voter leads ballot 0"),
        "the restarted leader resumed the genesis ballot:\n{}",
        running[0].said()
    );
    for node in &running[1..] {
        assert!(
            node.waits_until(90, |said| healed(said, "voters submittable=", 2)),
            "a survivor's collector did not get its link to the restarted leader back:\n{}",
            node.said()
        );
    }
    let callers = [
        Caller::bind(&running[0], &cluster.ca, &cluster.ring, [0x66; 16]).await,
        Caller::bind(&running[1], &cluster.ca, &cluster.ring, [0x67; 16]).await,
        Caller::bind(&running[2], &cluster.ca, &cluster.ring, [0x68; 16]).await,
    ];
    for (n, caller) in callers.iter().enumerate() {
        let read = ask(&caller.connection, &caller.range(1, b"k"))
            .await
            .unwrap_or_else(|| panic!("voter {} did not answer a read", n + 1));
        assert_eq!(
            read_value(&read).as_deref(),
            Some(&b"before"[..]),
            "voter {}",
            n + 1
        );
    }
}

/// `coordctl`'s request to voter `n`'s admin socket (task-d99).
async fn admin(dir: &Path, n: u8, line: &str) -> coordctl::admin::Answer {
    let node = dir.join(format!("n{n}"));
    asked(&node, line).await.expect("the node answered")
}

/// The same, of the voter in directory `node`, which may not be up yet.
async fn asked(node: &Path, line: &str) -> std::io::Result<coordctl::admin::Answer> {
    let (socket, line) = (node.join("admin.sock"), line.to_owned());
    tokio::task::spawn_blocking(move || {
        coordctl::admin::request(&socket, &line, std::time::Duration::from_secs(20))
    })
    .await
    .expect("the request ran")
}

/// Asks for TIP-0003's frame ballots and for what they rest on, until the leader has
/// taken the request for the last of them.
///
/// Every round asks for all of them: a leader that is only preparing one may lose its
/// ballot, and the next one knows nothing of what it was asked.
async fn activate_frames(cluster: &Cluster, said: &dyn Fn() -> String) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        let mut answers = Vec::new();
        for feature in ["answer-on-release", "batched-round", "frame-log"] {
            for config in &cluster.configs {
                let node = config.parent().expect("node dir");
                match asked(node, &format!("feature activate {feature}")).await {
                    Ok(answer) if answer.ok && feature == "frame-log" => return,
                    Ok(answer) => answers.push(answer.text),
                    Err(e) => answers.push(e.to_string()),
                }
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "{}\n{}",
            answers.join("\n"),
            said()
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

/// Has every voter decide by frame, as `all_by_frame` says: what a leader was asked is asked
/// again until then, since it is lost with its ballot.
async fn go_over_to_frames(
    cluster: &Cluster,
    said: &dyn Fn() -> String,
    all_by_frame: &dyn Fn() -> bool,
) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while !all_by_frame() {
        assert!(std::time::Instant::now() < deadline, "{}", said());
        activate_frames(cluster, said).await;
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

/// Whether the last ballot that a voter said it went over to is a frame ballot.
fn decides_by_frame(said: &str) -> bool {
    let last = said
        .lines()
        .rfind(|line| line.starts_with("this voter decides by "));
    last.is_some_and(|line| line.starts_with("this voter decides by frame"))
}

/// Has every voter decide by frame.
async fn goes_over_to_frames(cluster: &Cluster, running: &[Running]) {
    let all_by_frame = || running.iter().all(|node| decides_by_frame(&node.said()));
    go_over_to_frames(cluster, &|| all_said(running), &all_by_frame).await;
}

/// An operator takes a running domain to frame ballots with `coordctl feature`
/// (TIP-0003, Section 7): refused before what they rest on is active, then with no
/// restart. What was written before is read after, and a restart of one voter and then
/// of all goes on by frame.
#[tokio::test(flavor = "multi_thread")]
async fn a_running_domain_goes_over_to_frame_ballots() {
    let dir = workspace("frames");
    let cluster = three_voters(&dir);
    for config in &cluster.configs {
        assert_eq!(run(config, &["init"]).code, Some(0));
    }
    let up = |config: &PathBuf| {
        let node = start(config);
        let linked = node.waits_to_say("voters submittable=2 of 2");
        (node, linked)
    };
    let mut running: Vec<Running> = cluster.configs.iter().map(|c| start(c)).collect();
    for node in &running {
        let linked = node.waits_to_say("voters submittable=2 of 2");
        assert!(
            linked && node.waits_until(60, policy_fresh),
            "{}",
            node.said()
        );
    }
    let put = async |node: &Running, session: u8, key: &[u8]| {
        let caller = Caller::bind(node, &cluster.ca, &cluster.ring, [session; 16]).await;
        let answer = ask(&caller.connection, &caller.put(1, key, b"v")).await;
        assert!(answer.is_some(), "{}", node.said());
    };
    let has = async |node: &Running, session: u8, keys: &[&[u8]]| {
        let caller = Caller::bind(node, &cluster.ca, &cluster.ring, [session; 16]).await;
        for (sequence, key) in (1..).zip(keys) {
            let read = ask(&caller.connection, &caller.range(sequence, key)).await;
            let read = read.unwrap_or_else(|| panic!("no answer: {}", node.said()));
            assert_eq!(read_value(&read).as_deref(), Some(&b"v"[..]));
        }
    };
    put(&running[1], 0x61, b"by-command").await;

    for n in 1..=3 {
        let refused = admin(&dir, n, "feature activate frame-log").await;
        assert!(!refused.ok, "voter {n}: {}", refused.text);
        let why = ["only once batched-round is active", "does not lead"];
        assert!(
            why.iter().any(|w| refused.text.contains(w)),
            "{}",
            refused.text
        );
    }
    goes_over_to_frames(&cluster, &running).await;
    for (n, node) in (1..).zip(&running) {
        let status = admin(&dir, n, "feature status").await;
        assert!(status.text.contains("frame-log"), "{}", status.text);
        put(node, 0x61 + n, format!("by-frame-{n}").as_bytes()).await;
    }
    let keys: [&[u8]; 4] = [b"by-command", b"by-frame-1", b"by-frame-2", b"by-frame-3"];

    drop(running.remove(0));
    let (node, linked) = up(&cluster.configs[0]);
    assert!(
        linked && node.waits_until(60, policy_fresh),
        "{}",
        node.said()
    );
    assert!(node.waits_until(20, decides_by_frame), "{}", node.said());
    has(&node, 0x71, &keys).await;
    drop((node, running));

    let running: Vec<Running> = cluster.configs.iter().map(|c| start(c)).collect();
    for (n, node) in (1..).zip(&running) {
        assert!(node.waits_until(60, policy_fresh), "{}", all_said(&running));
        assert!(node.waits_until(20, decides_by_frame), "{}", node.said());
        has(node, 0x71 + n, &keys).await;
        put(node, 0x81 + n, b"after").await;
    }
}

/// An operator activates `EarlyProposal` in a running domain with
/// `coordctl feature` (task-d99): a follower refuses and names the
/// leader; the leader prepares every voter, activates, and every voter
/// ends up holding it, with no restart; its leader then sends early; and
/// a voter restarted after it still holds it.
#[tokio::test(flavor = "multi_thread")]
async fn an_operator_activates_a_feature_in_a_running_domain() {
    let dir = workspace("feature");
    let cluster = three_voters(&dir);
    for config in &cluster.configs {
        let mut text = std::fs::read_to_string(config).expect("read config");
        text.push_str("\n[metrics]\ninterval_seconds = 1\n");
        std::fs::write(config, text).expect("write config");
        assert_eq!(run(config, &["init"]).code, Some(0));
    }
    let mut running: Vec<Running> = cluster.configs.iter().map(|c| start(c)).collect();
    for node in &running {
        assert!(
            node.waits_to_say("voters submittable=2 of 2"),
            "{}",
            node.said()
        );
    }
    assert!(
        running[0].waits_to_say("this voter leads ballot 0"),
        "{}",
        running[0].said()
    );
    let refused = admin(&dir, 2, "feature activate early-proposal").await;
    assert!(!refused.ok, "a follower activated: {}", refused.text);
    assert!(refused.text.contains("does not lead"), "{}", refused.text);
    let refused = admin(&dir, 1, "feature activate no-such-feature").await;
    assert!(!refused.ok);
    // Every voter's advertisement reaches the leader as its links come
    // up; until then the request is refused, naming the voters.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let answer = admin(&dir, 1, "feature activate early-proposal").await;
        if answer.ok {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the leader never had every voter's advertisement: {}\n-- 1 --\n{}\n-- 2 --\n{}",
            answer.text,
            running[0].said(),
            running[1].said()
        );
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    let held = |text: &str| {
        text.contains("active early-proposal")
            && text
                .lines()
                .filter(|l| l.starts_with("voter "))
                .all(|l| l.contains(" held early-proposal"))
    };
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let mut status = admin(&dir, 1, "feature status").await;
    while !held(&status.text) {
        assert!(
            std::time::Instant::now() < deadline,
            "not every voter holds the activation:\n{}",
            status.text
        );
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        status = admin(&dir, 1, "feature status").await;
    }
    assert!(status.ok);
    let caller = Caller::bind(&running[1], &cluster.ca, &cluster.ring, [0x71; 16]).await;
    for sequence in 1..=5u64 {
        let put = ask(&caller.connection, &caller.put(sequence, b"k", b"v"))
            .await
            .expect("the domain established a write");
        assert!(matches!(
            response_of(&put).outcome,
            coord_types::wire_v1::OutcomeV1::Ok { .. }
        ));
    }
    assert!(
        running[0].waits_until(30, |said| early_sends(said) > 0),
        "the leader sent nothing early once the feature was active:\n{}",
        running[0].said()
    );
    // The release rule (task-d90) is activated the same way, beside the
    // first, and the domain goes on answering under it.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let answer = admin(&dir, 1, "feature activate release-at-execution").await;
        if answer.ok {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the release rule was never activated: {}",
            answer.text
        );
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    let both = |text: &str| {
        text.lines()
            .any(|l| l.starts_with("active ") && l.contains("release-at-execution"))
            && text
                .lines()
                .filter(|l| l.starts_with("voter "))
                .filter_map(|l| l.split(" held ").nth(1))
                .all(|held| {
                    held.contains("early-proposal") && held.contains("release-at-execution")
                })
    };
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let mut status = admin(&dir, 1, "feature status").await;
    while !both(&status.text) {
        assert!(
            std::time::Instant::now() < deadline,
            "not every voter holds both activations:\n{}",
            status.text
        );
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        status = admin(&dir, 1, "feature status").await;
    }
    for sequence in 6..=10u64 {
        let put = ask(&caller.connection, &caller.put(sequence, b"k", b"v"))
            .await
            .expect("the domain established a write under the release rule");
        assert!(matches!(
            response_of(&put).outcome,
            coord_types::wire_v1::OutcomeV1::Ok { .. }
        ));
    }
    // A voter restarted after the activation holds it, and says so again.
    drop(running.remove(2));
    running.push(start(&cluster.configs[2]));
    assert!(
        running[2].waits_to_say("voters submittable=2 of 2"),
        "{}",
        running[2].said()
    );
    let mine = admin(&dir, 3, "feature status").await;
    assert!(
        mine.text.contains("active early-proposal"),
        "the restarted voter's own switch is off:\n{}",
        mine.text
    );
    assert!(
        mine.text
            .lines()
            .any(|l| l.starts_with("active ") && l.contains("release-at-execution")),
        "the restarted voter's release switch is off:\n{}",
        mine.text
    );
    // `coordctl catch-up status` (task-d173): every voter answers, and
    // the leader's reserve holds nothing on a domain in step.
    let mut leaders = 0;
    for n in 1..=3u8 {
        let status = admin(&dir, n, "catch-up status").await;
        assert!(status.ok, "voter {n}: {}", status.text);
        if status.text.starts_with("reserve ") {
            leaders += 1;
            assert_eq!(status.text.trim(), "reserve none", "voter {n}");
        } else {
            assert!(
                status.text.contains("ask the leader"),
                "voter {n}: {}",
                status.text
            );
        }
    }
    assert!(leaders <= 1, "{leaders} voters lead");
    // The restart may have moved leadership: the leader's view is the
    // domain's, wherever it is now.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    'held: loop {
        let mut seen = Vec::new();
        for n in 1..=3u8 {
            let status = admin(&dir, n, "feature status").await;
            if status.text.contains("(this node)") && held(&status.text) {
                break 'held;
            }
            seen.push(status.text);
        }
        assert!(
            std::time::Instant::now() < deadline,
            "no leader sees every voter holding the activation:\n{}\n{}",
            seen.join("\n"),
            running[2].said()
        );
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
}

/// An operator ends a session in a running domain with `coordctl session`
/// (task-d157). The leader refuses to until every voter's build can read
/// the command, and a follower always. Once the leader says `ok`, the
/// session's next command changes nothing, through whichever voter it
/// comes, its credential binds nowhere, and other sessions go on.
#[tokio::test(flavor = "multi_thread")]
async fn an_operator_revokes_a_session_in_a_running_domain() {
    let dir = workspace("revoke");
    let cluster = three_voters(&dir);
    for config in &cluster.configs {
        assert_eq!(run(config, &["init"]).code, Some(0));
    }
    let running: Vec<Running> = cluster.configs.iter().map(|c| start(c)).collect();
    for node in &running {
        assert!(
            node.waits_to_say("voters submittable=2 of 2"),
            "{}",
            node.said()
        );
    }
    let ended = "72".repeat(16);
    let victim = Caller::bind(&running[1], &cluster.ca, &cluster.ring, [0x72; 16]).await;
    let other = Caller::bind(&running[0], &cluster.ca, &cluster.ring, [0x73; 16]).await;
    let put = |caller: &Caller, sequence, value: &'static [u8]| {
        let (connection, frame) = (caller.connection.clone(), caller.put(sequence, b"k", value));
        async move { try_ask(&connection, &frame).await }
    };
    let established = |answer: &coord_types::wire_v1::Frame| {
        matches!(
            response_of(answer).outcome,
            coord_types::wire_v1::OutcomeV1::Ok {
                revision: Some(_),
                ..
            }
        )
    };
    let answer = put(&victim, 1, b"1")
        .await
        .expect("asked")
        .expect("answered");
    assert!(established(&answer), "{:?}", response_of(&answer));

    let revoke = format!("session revoke {ended}");
    let refused = admin(&dir, 1, &revoke).await;
    assert!(
        !refused.ok && refused.text.contains("session-retirement is not active"),
        "{}",
        refused.text
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while !admin(&dir, 1, "feature activate session-retirement")
        .await
        .ok
        || !admin(&dir, 1, "feature status")
            .await
            .text
            .contains("active session-retirement")
    {
        assert!(
            std::time::Instant::now() < deadline,
            "{}",
            running[0].said()
        );
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    let refused = admin(&dir, 2, &revoke).await;
    assert!(
        !refused.ok && refused.text.contains("does not lead"),
        "{}",
        refused.text
    );
    for (session, why) in [
        ("72", "is not a session"),
        (&"74".repeat(16), "there is no session"),
    ] {
        let refused = admin(&dir, 1, &format!("session revoke {session}")).await;
        assert!(
            !refused.ok && refused.text.contains(why),
            "{}",
            refused.text
        );
    }

    let listed = admin(&dir, 1, "session list").await;
    let (sessions, more) = coordctl::admin::session_page(&listed.text);
    assert_eq!((sessions.len(), more), (2, None), "{}", listed.text);
    assert!(sessions[0].starts_with(&format!("session {ended} principal ")));

    // Every voter has the session before it ends, so one that doesn't
    // list it later has applied the retirement.
    let shows = async |n: u8, listed: bool| {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        loop {
            let sessions = admin(&dir, n, "session list").await;
            if sessions.ok && sessions.text.contains(&ended) == listed {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "voter {n}, listed {listed}: {}\n{}",
                sessions.text,
                running[usize::from(n) - 1].said()
            );
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    };
    for n in 1..=3 {
        shows(n, true).await;
    }

    // Asked twice at once and once more after: one retirement.
    let (first, second) = tokio::join!(admin(&dir, 1, &revoke), admin(&dir, 1, &revoke));
    for answer in [first, second, admin(&dir, 1, &revoke).await] {
        assert!(answer.ok, "{}\n{}", answer.text, running[0].said());
    }
    // Refused, or the connection is closed: never established.
    let after = put(&victim, 2, b"2").await;
    if let Ok(Some(answer)) = &after {
        assert!(!established(answer), "{:?}", response_of(answer));
    }
    let listed = admin(&dir, 1, "session list").await;
    assert!(!listed.text.contains(&ended), "{}", listed.text);

    // Its credential is still good for an hour, and every voter that has
    // applied the retirement refuses it for good.
    let token = service_token(&cluster.ring, [0x72; 16]);
    let bind = coord_session::bind_frame(token.as_bytes()).expect("bind frame");
    for (n, node) in (1u8..).zip(&running) {
        shows(n, false).await;
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        loop {
            let (_endpoint, connection, _control, _recv) =
                Caller::negotiated(node, &cluster.ca).await;
            let answered = try_ask(&connection, &bind).await;
            assert!(
                !matches!(&answered, Ok(Some(_))),
                "a revoked session was bound: {}",
                node.said()
            );
            // An empty answer comes before the close that says why.
            let why = tokio::time::timeout(Duration::from_secs(10), connection.closed()).await;
            match &why {
                Ok(quinn::ConnectionError::ApplicationClosed(close))
                    if close.reason[..] == *coord_transport::BIND_REFUSED.as_bytes() =>
                {
                    break;
                }
                // A voter whose policy isn't fresh says so, and is asked again.
                Ok(quinn::ConnectionError::ApplicationClosed(close))
                    if close.reason[..] == *coord_transport::BIND_UNAVAILABLE.as_bytes()
                        && std::time::Instant::now() < deadline =>
                {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                _ => panic!(
                    "voter {n} never refused the credential: {why:?}\n{}",
                    node.said()
                ),
            }
        }
    }

    // No caller may order one itself, and no voter is even asked.
    let mut logical = coord_types::logical_v1::LogicalRequest::new(
        coord_types::ids::NamespaceId(REQUEST_NAMESPACE),
        coord_types::logical_v1::CanonicalOperation::RetireSession {
            session: other.session,
        },
    );
    logical.canonicalize();
    let own = coord_types::wire_v1::MessageV1::Request(
        coord_types::wire_v1::RequestV1::new(other.invocation(1), &logical, 0, 0).expect("bounded"),
    )
    .encode()
    .expect("bounded");
    let answer = ask(&other.connection, &own).await.expect("answered");
    assert!(
        matches!(
            response_of(&answer).outcome,
            coord_types::wire_v1::OutcomeV1::Err {
                code: coord_collector::codes::NOT_ADMITTED,
                ..
            }
        ),
        "{:?}",
        response_of(&answer)
    );

    let written = put(&other, 1, b"3")
        .await
        .expect("asked")
        .expect("answered");
    assert!(established(&written), "{:?}", response_of(&written));
    // Three writes were asked for, and the revoked session's second is not
    // among those that ran.
    let coord_types::wire_v1::OutcomeV1::Ok { revision, .. } = response_of(&written).outcome else {
        unreachable!()
    };
    assert_eq!(revision.map(|r| r.get()), Some(2));
}

/// The survivors of a stopped leader elect one of themselves and go on
/// serving; the old leader, started again, follows the new one; and what
/// was established before is still there (task-d01).
///
/// Before this a domain served only while the voter the genesis ballot
/// names was up: nothing chose another leader, so stopping one process
/// stopped every write. The survivors notice the leader has gone when
/// its links end -- a killed process closes nothing, so at the
/// transport's idle timeout -- and one of them campaigns. The old
/// leader comes back following the genesis ballot, which names it and
/// which it does not lead, and is told the domain has moved on when the
/// new leader sees its link return.
#[tokio::test(flavor = "multi_thread")]
async fn the_survivors_of_a_stopped_leader_elect_another_and_it_follows_when_it_returns() {
    let dir = workspace("elect");
    let cluster = three_voters(&dir);
    for config in &cluster.configs {
        assert_eq!(run(config, &["init"]).code, Some(0));
    }
    let mut running: Vec<Running> = cluster.configs.iter().map(|c| start(c)).collect();
    for node in &running {
        assert!(
            node.waits_to_say("voters submittable=2 of 2"),
            "{}",
            node.said()
        );
    }
    assert!(
        running[0].waits_to_say("this voter leads ballot 0"),
        "voter 1 does not lead the genesis ballot:\n{}",
        running[0].said()
    );
    let before = Caller::bind(&running[1], &cluster.ca, &cluster.ring, [0x4f; 16]).await;
    let put = ask(&before.connection, &before.put(1, b"k", b"before"))
        .await
        .expect("the domain established a write while its leader was up");
    assert!(matches!(
        response_of(&put).outcome,
        coord_types::wire_v1::OutcomeV1::Ok { .. }
    ));

    // The genesis leader goes away.
    let leader = running.remove(0);
    drop(leader);
    let stopped = std::time::Instant::now();
    let elected = |said: &str| said.contains("this voter leads ballot 1");
    let followed = |said: &str| said.contains("this voter follows ballot 1");
    let settled = running[0].waits_until(90, |said| elected(said) || followed(said))
        && running[1].waits_until(30, |said| elected(said) || followed(said));
    // Taken once both have settled on ballot 1. The check of which one
    // leads used to wait 30 s on the first survivor even when the other
    // led, and that wait was counted here (task-d81's CI, 36 s). Settled,
    // the leader has said so already, so the first is only looked at.
    let took = stopped.elapsed();
    assert!(
        settled && (elected(&running[0].said()) || running[1].waits_until(30, elected)),
        "the survivors did not elect a leader:\n-- 2 --\n{}\n-- 3 --\n{}",
        running[0].said(),
        running[1].said()
    );
    // Within seconds of the kill, not the 30 s a dead process's links
    // took to close before the peer plane's idle timeout (task-d82).
    assert!(
        took < Duration::from_secs(20),
        "the survivors elected a leader {took:?} after the kill:\n-- 2 --\n{}\n-- 3 --\n{}",
        running[0].said(),
        running[1].said()
    );
    let leaders = running.iter().filter(|n| elected(&n.said())).count();
    assert_eq!(
        leaders,
        1,
        "not exactly one leader of ballot 1:\n-- 2 --\n{}\n-- 3 --\n{}",
        running[0].said(),
        running[1].said()
    );

    // They serve: a write is established by the two that are left, and
    // the write made under the old leader is still what a read sees
    // before it.
    let after = Caller::bind(&running[0], &cluster.ca, &cluster.ring, [0x50; 16]).await;
    let read = ask(&after.connection, &after.range(1, b"k"))
        .await
        .unwrap_or_else(|| {
            panic!(
                "the new leader's domain did not answer a read\n-- 2 --\n{}\n-- 3 --\n{}",
                running[0].said(),
                running[1].said()
            )
        });
    assert_eq!(read_value(&read).as_deref(), Some(&b"before"[..]));
    let put = ask(&after.connection, &after.put(2, b"k", b"after"))
        .await
        .unwrap_or_else(|| {
            panic!(
                "the new leader's domain did not establish a write\n-- 2 --\n{}\n-- 3 --\n{}",
                running[0].said(),
                running[1].said()
            )
        });
    assert!(matches!(
        response_of(&put).outcome,
        coord_types::wire_v1::OutcomeV1::Ok { .. }
    ));

    // The old leader comes back, and follows.
    let back = start(&cluster.configs[0]);
    assert!(
        back.waits_until(60, |said| said.contains("this voter follows ballot 1")),
        "the old leader did not follow the new ballot when it came back:\n{}",
        back.said()
    );
    assert!(
        !back.said().contains("this voter leads ballot 1"),
        "{}",
        back.said()
    );
    // And the domain it came back to still serves, with it in it.
    let put = ask(&after.connection, &after.put(3, b"k2", b"again"))
        .await
        .unwrap_or_else(|| {
            panic!(
                "the domain stopped serving when the old leader returned\n-- 1 --\n{}\n-- 2 --\n{}\n-- 3 --\n{}",
                back.said(),
                running[0].said(),
                running[1].said()
            )
        });
    assert!(matches!(
        response_of(&put).outcome,
        coord_types::wire_v1::OutcomeV1::Ok { .. }
    ));
}

/// A leader killed and started again at once leaves the domain without a
/// leader for seconds, not for the transport's idle timeout (task-d82).
///
/// On the Jepsen runner (#98, the #173 carry's leader-kill run) a leader
/// back within the old 30 s came back still the leader on record. The
/// survivors had not seen its links end, so neither campaigned, and its
/// own dials lost the lane to their connections to the dead process until
/// those timed out: no node served for 67 s at worst. With the peer
/// plane's idle timeout at seconds, a write is established again within a
/// few, whichever voter then leads.
#[tokio::test(flavor = "multi_thread")]
async fn a_leader_killed_and_started_again_at_once_serves_again_within_seconds() {
    let dir = workspace("leader-back");
    let cluster = three_voters(&dir);
    for config in &cluster.configs {
        assert_eq!(run(config, &["init"]).code, Some(0));
    }
    let mut running: Vec<Running> = cluster.configs.iter().map(|c| start(c)).collect();
    for node in &running {
        assert!(
            node.waits_to_say("voters submittable=2 of 2"),
            "{}",
            node.said()
        );
    }
    let caller = Caller::bind(&running[0], &cluster.ca, &cluster.ring, [0x52; 16]).await;
    let put = ask(&caller.connection, &caller.put(1, b"k", b"before"))
        .await
        .expect("the domain established a write under its first leader");
    assert!(matches!(
        response_of(&put).outcome,
        coord_types::wire_v1::OutcomeV1::Ok { .. }
    ));

    // The highest identity leads, as n5 did on the runner: the pair rule
    // keeps the connection its lower peers dialled to it, so its own
    // dials after a restart lose to theirs until those close.
    let asked = std::process::Command::new("kill")
        .args(["-USR1", &running[2].child.id().to_string()])
        .status()
        .expect("kill runs");
    assert!(asked.success());
    assert!(
        running[2].waits_until(20, |said| said.contains("this voter leads ballot 1")),
        "voter 3 did not take the lead it was asked to:\n{}",
        running[2].said()
    );
    for node in running.iter().take(2) {
        assert!(
            node.waits_until(20, |said| said
                .contains("this voter follows ballot 1 led by 03030303")),
            "{}",
            node.said()
        );
    }

    // Killed, and started again at once, well within the old idle timeout.
    drop(running.remove(2));
    let killed = std::time::Instant::now();
    let back = start(&cluster.configs[2]);

    // A voter leads a later ballot within the bound: before the peer
    // plane's idle timeout was seconds, nobody did for about 30 s.
    let leads_later = |said: &str| {
        said.lines().any(|line| {
            line.strip_prefix("this voter leads ballot ")
                .and_then(|rest| rest.split_whitespace().next())
                .and_then(|n| n.parse::<u64>().ok())
                .is_some_and(|n| n >= 2)
        })
    };
    let bound = Duration::from_secs(15);
    while killed.elapsed() < bound
        && !(leads_later(&back.said()) || running.iter().any(|n| leads_later(&n.said())))
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        killed.elapsed() < bound,
        "no voter led a later ballot within {bound:?} of the leader's kill\n-- 1 --\n{}\n-- 2 --\n{}\n-- 3 --\n{}",
        running[0].said(),
        running[1].said(),
        back.said()
    );

    // And the domain serves again through a survivor, also within
    // seconds: a frontend's submission link to the dead voter is an api
    // connection, and a submission sent on it waited out the same idle
    // timeout.
    let serves = Duration::from_secs(20);
    let put = tokio::time::timeout(
        serves.saturating_sub(killed.elapsed()),
        ask(&caller.connection, &caller.put(2, b"k", b"after")),
    )
    .await
    .ok()
    .flatten()
    .unwrap_or_else(|| {
            panic!(
                "the domain did not establish a write within {serves:?} of the leader's kill\n-- 1 --\n{}\n-- 2 --\n{}\n-- 3 --\n{}",
                running[0].said(),
                running[1].said(),
                back.said()
            )
        });
    assert!(matches!(
        response_of(&put).outcome,
        coord_types::wire_v1::OutcomeV1::Ok { .. }
    ));
}

/// An operator moves leadership on purpose by asking a voter to campaign
/// (`SIGUSR1`), and the leader it replaces steps down while it is running
/// (task-d01).
///
/// The leader here is up throughout, so this is the path a failure never
/// takes: a live leader promising a higher ballot, converting to a
/// follower in place with its store and its connections carrying on, and
/// the domain serving under the new ballot straight away.
///
/// Unix only, as the signal is: `coordd` listens for it only there.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn an_operator_moves_leadership_and_the_old_leader_steps_down() {
    let dir = workspace("operator-elect");
    let cluster = three_voters(&dir);
    for config in &cluster.configs {
        assert_eq!(run(config, &["init"]).code, Some(0));
    }
    let running: Vec<Running> = cluster.configs.iter().map(|c| start(c)).collect();
    for node in &running {
        assert!(
            node.waits_to_say("voters submittable=2 of 2"),
            "{}",
            node.said()
        );
    }
    let caller = Caller::bind(&running[0], &cluster.ca, &cluster.ring, [0x51; 16]).await;
    ask(&caller.connection, &caller.put(1, b"k", b"one"))
        .await
        .expect("the domain established a write under its first leader");

    let asked = std::process::Command::new("kill")
        .args(["-USR1", &running[2].child.id().to_string()])
        .status()
        .expect("kill runs");
    assert!(asked.success());
    assert!(
        running[2].waits_until(20, |said| said.contains("this voter leads ballot 1")),
        "voter 3 did not take the lead it was asked to:\n{}",
        running[2].said()
    );
    for (n, node) in running.iter().take(2).enumerate() {
        assert!(
            node.waits_until(20, |said| said
                .contains("this voter follows ballot 1 led by 03030303")),
            "voter {} did not follow the new ballot:\n{}",
            n + 1,
            node.said()
        );
    }

    let read = ask(&caller.connection, &caller.range(2, b"k"))
        .await
        .unwrap_or_else(|| panic!("no answer to a read\n{}", running[0].said()));
    assert_eq!(read_value(&read).as_deref(), Some(&b"one"[..]));
    let put = ask(&caller.connection, &caller.put(3, b"k", b"two"))
        .await
        .unwrap_or_else(|| {
            panic!(
                "the domain did not establish a write under its new leader\n-- 1 --\n{}\n-- 2 --\n{}\n-- 3 --\n{}",
                running[0].said(),
                running[1].said(),
                running[2].said()
            )
        });
    assert!(matches!(
        response_of(&put).outcome,
        coord_types::wire_v1::OutcomeV1::Ok { .. }
    ));
}

/// Every voter's `coordctl state digest`, asked again until all three
/// answer with one position, or `seconds` have passed; the text they agree
/// on. Voters at one position with different roots fail at once.
#[cfg(unix)]
async fn agreed_digest(dir: &Path, seconds: u64) -> String {
    let position = |text: &str| {
        text.strip_prefix("position ")
            .and_then(|rest| rest.split_whitespace().next())
            .and_then(|n| n.parse::<u64>().ok())
            .unwrap_or_else(|| panic!("a digest names its position: {text}"))
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(seconds);
    loop {
        let mut said = Vec::new();
        for n in 1..=3 {
            let answer = admin(dir, n, "state digest").await;
            assert!(answer.ok, "voter {n}: {}", answer.text);
            said.push(answer.text);
        }
        if said.iter().all(|t| position(t) == position(&said[0])) {
            assert!(said.iter().all(|t| *t == said[0]), "{said:#?}");
            return said.swap_remove(0);
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the voters did not reach one position: {said:#?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// A voter that was down, and caught up, holds the state the others hold,
/// leads when an operator moves leadership to it, and the state every
/// voter then reaches under it is one again (#390 row A, task-d152).
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn the_last_recovered_voter_takes_the_lead_and_every_state_digest_agrees() {
    let dir = workspace("recovered-leads");
    let cluster = three_voters(&dir);
    for config in &cluster.configs {
        assert_eq!(run(config, &["init"]).code, Some(0));
    }
    let mut running: Vec<Running> = cluster.configs.iter().map(|c| start(c)).collect();
    for node in &running {
        assert!(
            node.waits_to_say("voters submittable=2 of 2"),
            "{}",
            node.said()
        );
    }
    let caller = Caller::bind(&running[0], &cluster.ca, &cluster.ring, [0x53; 16]).await;
    let put = async |sequence: u64, key: &[u8], value: &[u8]| {
        let answer = ask(&caller.connection, &caller.put(sequence, key, value))
            .await
            .unwrap_or_else(|| panic!("put {sequence} was not answered"));
        assert!(matches!(
            response_of(&answer).outcome,
            coord_types::wire_v1::OutcomeV1::Ok { .. }
        ));
    };
    put(1, b"k", b"before").await;
    let before = agreed_digest(&dir, 20).await;

    // Voter 3 is down while the others go on, and comes back behind.
    drop(running.remove(2));
    for n in 2..=20_u64 {
        put(n, format!("k{n}").as_bytes(), b"while it was down").await;
    }
    running.push(start(&cluster.configs[2]));
    // Its admin socket is the last run's until it opens its own, which it
    // does before it links to its peers.
    assert!(
        running[2].waits_to_say("voters submittable=2 of 2"),
        "{}",
        running[2].said()
    );
    let caught_up = agreed_digest(&dir, 60).await;
    assert_ne!(before, caught_up);

    // Leadership moves to it, and the domain writes through it.
    let asked = std::process::Command::new("kill")
        .args(["-USR1", &running[2].child.id().to_string()])
        .status()
        .expect("kill runs");
    assert!(asked.success());
    assert!(
        running[2].waits_until(20, |said| said.contains("this voter leads ballot ")),
        "voter 3 did not take the lead it was asked to:\n{}",
        running[2].said()
    );
    for n in 21..=30_u64 {
        put(
            n,
            b"k",
            format!("under the recovered leader {n}").as_bytes(),
        )
        .await;
    }
    let under_it = agreed_digest(&dir, 20).await;
    assert_ne!(caught_up, under_it);
}

/// `limits.max_request_bytes` bounds what a caller may send, refused at
/// the door with its own code (task-c01 follow-up).
///
/// It used to size the collector's undelivered-bytes budget and nothing
/// else: a request above it was admitted whenever the wire carried it, so
/// lowering the setting changed a budget and not what the domain took.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_above_the_configured_bound_is_refused_and_one_below_is_served() {
    let dir = workspace("request-bytes");
    let ca = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Voter);
    genesis_of(&dir, 1, Some(&ca.node_spki));
    let ring = sts_keys(&dir);
    let path = config_only(&dir);
    let mut text = std::fs::read_to_string(&path).expect("read config");
    text.push_str(
        "\n[limits]\n\
         max_request_bytes = 1024\n\
         max_response_bytes = 8388608\n\
         max_outstanding_per_session = 256\n\
         max_live_subscriptions = 4096\n",
    );
    std::fs::write(&path, text).expect("write config");
    assert_eq!(run(&path, &["init"]).code, Some(0));

    let daemon = start(&path);
    let caller = Caller::bind(&daemon, &ca, &ring, [0x52; 16]).await;
    // Past the bound -- the key and the value, as the protocol counts a
    // request -- and well inside what the wire carries.
    let large = vec![0x5a; 2048];
    let refused = ask(&caller.connection, &caller.put(1, b"k", &large))
        .await
        .unwrap_or_else(|| panic!("no answer to a large put\n{}", daemon.said()));
    match response_of(&refused).outcome {
        coord_types::wire_v1::OutcomeV1::Err { code, .. } => assert_eq!(
            code,
            coord_types::wire_v1::codes::REQUEST_TOO_LARGE,
            "refused, but not for its size"
        ),
        other => panic!("a request past the bound was not refused: {other:?}"),
    }
    let served = ask(&caller.connection, &caller.put(2, b"k", b"small"))
        .await
        .unwrap_or_else(|| panic!("no answer to a small put\n{}", daemon.said()));
    assert!(matches!(
        response_of(&served).outcome,
        coord_types::wire_v1::OutcomeV1::Ok { .. }
    ));

    // Through the SDK, which accepts an answer only under the command
    // identity it allocated: the refusal has to carry the invocation's
    // own, or the SDK drops it as unexpected and the request never ends.
    let mut sdk = SdkCaller::bind(&dir, &daemon, &ca, &ring, [0x53; 16]).await;
    let mut logical = coord_types::logical_v1::LogicalRequest::new(
        coord_types::ids::NamespaceId([0x5e; 16]),
        coord_types::logical_v1::CanonicalOperation::Put(coord_types::logical_v1::PutOp {
            key: b"k".to_vec(),
            value: large,
            lease: None,
            prev_kv: false,
        }),
    );
    logical.canonicalize();
    let completion = sdk.ask(1, &logical).await;
    assert_eq!(
        completion.outcome,
        coord_sdk::Outcome::Failed(coord_sdk::RetryError::RequestTooLarge),
        "{completion:?}"
    );
}

/// A voter killed under load and started again late catches up in pages,
/// not one command per re-send (task-d94).
///
/// It can come back holding pre-acceptances the others decided while it
/// was gone, and decide one each time the leader's re-send reaches it,
/// every 250 ms. Its frontier then creeps rather than stands, and a pacer
/// that asked only once the frontier had been still for a second never
/// asked: in a leader-kill run on the Jepsen runner such a voter executed
/// about 4 commands a second for minutes, holding hundreds of them.
///
/// Whether it creeps depends on what it holds when it starts, so this
/// fails on the old pacer in some runs, not all (3 of 6 when it
/// was written); the pacer's own test,
/// `a_voter_whose_frontier_creeps_asks_for_a_page`, fails on it every
/// time.
#[tokio::test(flavor = "multi_thread")]
async fn a_voter_restarted_late_under_load_catches_up_in_pages() {
    let dir = workspace("late-restart");
    let cluster = three_voters(&dir);
    for config in &cluster.configs {
        let mut text = std::fs::read_to_string(config).expect("read config");
        text.push_str("\n[metrics]\ninterval_seconds = 1\n");
        std::fs::write(config, text).expect("write config");
        assert_eq!(run(config, &["init"]).code, Some(0));
    }
    let mut running: Vec<Running> = cluster.configs.iter().map(|c| start(c)).collect();
    for node in &running {
        assert!(
            node.waits_to_say("voters submittable=2 of 2"),
            "{}",
            node.said()
        );
    }
    // The restarted voter's last reading: commands it executed since it
    // started, and the pre-acceptances it holds that the leader hasn't
    // ordered. Behind, it holds hundreds; caught up, none.
    let standing = |said: &str| -> (u64, u64) {
        said.lines()
            .filter_map(|line| {
                let v: serde_json::Value =
                    serde_json::from_str(line.strip_prefix("metrics ")?).ok()?;
                let cost = &v["cost"]["Observed"];
                Some((
                    cost["executed"].as_u64()?,
                    cost["unordered"]["pending"].as_u64().unwrap_or(0),
                ))
            })
            .next_back()
            .unwrap_or((0, u64::MAX))
    };
    // Callers on voters 2 and 3, which stay up.
    let mut callers = Vec::new();
    for (n, node) in running.iter().enumerate().skip(1) {
        for k in 0..2 {
            let session = [0x70 + (n * 2 + k) as u8; 16];
            callers.push(Caller::bind(node, &cluster.ca, &cluster.ring, session).await);
        }
    }
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut loads = Vec::new();
    for (i, caller) in callers.into_iter().enumerate() {
        let stop = stop.clone();
        loads.push(tokio::spawn(async move {
            let mut n = 0u64;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                n += 1;
                let key = format!("l{i}-{}", n % 64).into_bytes();
                let _ = tokio::time::timeout(
                    Duration::from_secs(3),
                    ask(&caller.connection, &caller.put(n, &key, b"v")),
                )
                .await;
            }
        }));
    }
    tokio::time::sleep(Duration::from_secs(5)).await;
    // Voter 1, the leader, goes; the others elect one and carry the load.
    drop(running.remove(0));
    tokio::time::sleep(Duration::from_secs(25)).await;
    // Back while the load still runs, so it takes submissions the others
    // order without it before it has caught up.
    running.insert(0, start(&cluster.configs[0]));
    tokio::time::sleep(Duration::from_secs(8)).await;
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    for load in loads {
        let _ = load.await;
    }
    // Caught up is holding nothing unordered, with the executed count
    // settled: at a page of 64 commands an ask that takes seconds. At one
    // command per re-send the voter holds hundreds for minutes, and its
    // count moves every second.
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    let mut seen: Vec<(u64, u64)> = Vec::new();
    while std::time::Instant::now() < deadline {
        seen.push(standing(&running[0].said()));
        let settled = seen.len() >= 5
            && seen[seen.len() - 5..]
                .iter()
                .all(|&(executed, pending)| pending == 0 && executed == seen[seen.len() - 1].0);
        if settled && seen[seen.len() - 1].0 > 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let last = seen.last().copied();
    panic!(
        "the restarted voter did not catch up within 30 s: (executed, unordered) {last:?}\n-- voter 1 --\n{}",
        running[0]
            .said()
            .lines()
            .filter(|l| !l.starts_with("metrics "))
            .collect::<Vec<_>>()
            .join("\n")
    );
}

/// A node whose configuration sets the runtime's worker count runs that
/// many tokio workers and serves with its peers; one that doesn't runs
/// tokio's default (task-d91).
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread")]
async fn the_runtime_runs_the_configured_number_of_workers() {
    let dir = workspace("worker-threads");
    let cluster = three_voters(&dir);
    {
        let mut text = std::fs::read_to_string(&cluster.configs[0]).expect("read config");
        text.push_str("\n[runtime]\nworker_threads = 1\n");
        std::fs::write(&cluster.configs[0], text).expect("write config");
    }
    for config in &cluster.configs {
        assert_eq!(run(config, &["init"]).code, Some(0));
    }
    // The configured node and the second run with tokio's environment
    // variable set, as the Jepsen job sets it for every voter: the
    // configuration wins on the first, the variable holds on the second
    // (#190 review).
    let running: Vec<Running> = cluster
        .configs
        .iter()
        .enumerate()
        .map(|(i, c)| {
            if i < 2 {
                start_with(c, &[("TOKIO_WORKER_THREADS", "2")])
            } else {
                start(c)
            }
        })
        .collect();
    for node in &running {
        assert!(
            node.waits_to_say("voters submittable=2 of 2"),
            "{}",
            node.said()
        );
    }
    // tokio names its workers' threads; the blocking pool's are named
    // apart, and the domain loop and store workers are threads of their
    // own.
    let workers = |node: &Running| -> usize {
        let pid = node.child.id();
        std::fs::read_dir(format!("/proc/{pid}/task"))
            .expect("the daemon's threads")
            .filter_map(|t| std::fs::read_to_string(t.ok()?.path().join("comm")).ok())
            .filter(|name| name.trim() == "tokio-rt-worker")
            .count()
    };
    assert_eq!(workers(&running[0]), 1, "the setting beats the variable");
    assert_eq!(workers(&running[1]), 2, "the variable, with no setting");
    // tokio's own default, which its environment variable overrides.
    let default = std::env::var("TOKIO_WORKER_THREADS")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or_else(|| std::thread::available_parallelism().map_or(1, |n| n.get()));
    assert_eq!(workers(&running[2]), default);
}

/// A node configured for no workers runs its network on the main thread:
/// it has no tokio worker, and it links with peers that have some.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread")]
async fn a_node_with_no_workers_serves_with_its_peers() {
    let dir = workspace("no-workers");
    let cluster = three_voters(&dir);
    for config in &cluster.configs[..2] {
        let mut text = std::fs::read_to_string(config).expect("read config");
        text.push_str("\n[runtime]\nworker_threads = 0\n");
        std::fs::write(config, text).expect("write config");
    }
    for config in &cluster.configs {
        assert_eq!(run(config, &["init"]).code, Some(0));
    }
    let running: Vec<Running> = cluster
        .configs
        .iter()
        .map(|c| start_with(c, &[("TOKIO_WORKER_THREADS", "2")]))
        .collect();
    for node in &running {
        assert!(
            node.waits_to_say("voters submittable=2 of 2"),
            "{}",
            node.said()
        );
    }
    let workers = |node: &Running| -> usize {
        std::fs::read_dir(format!("/proc/{}/task", node.child.id()))
            .expect("the daemon's threads")
            .filter_map(|t| std::fs::read_to_string(t.ok()?.path().join("comm")).ok())
            .filter(|name| name.trim() == "tokio-rt-worker")
            .count()
    };
    assert_eq!(workers(&running[0]), 0);
    assert_eq!(workers(&running[1]), 0);
    assert_eq!(workers(&running[2]), 2);
}

// ---------------------------------------------------------------------
// Subprocess death under the oracles (task-j05 step 6).
// ---------------------------------------------------------------------

/// Whether `said` holds the line `coordd` prints as its kill point fires
/// (`store.rs`, `reached`): a whole line, so the line announcing the
/// armed point at startup, which contains the same words, is not taken
/// for it.
fn kill_fired(said: &str, site: &str, at: u64) -> bool {
    let line = format!("killed before {site} {at} (COORDD_TEST_KILL_AT)");
    said.lines().any(|l| l == line)
}

#[test]
fn a_kill_counts_only_by_the_line_printed_as_it_fires() {
    let announced = "this process is killed before journal-sync 1 (COORDD_TEST_KILL_AT)\n";
    assert!(!kill_fired(announced, "journal-sync", 1));
    let fired = format!("{announced}killed before journal-sync 1 (COORDD_TEST_KILL_AT)\n");
    assert!(kill_fired(&fired, "journal-sync", 1));
    assert!(!kill_fired(&fired, "journal-sync", 10));
    assert!(!kill_fired(&fired, "journal-write", 1));
}

/// The kill points [`coordd`'s `COORDD_TEST_KILL_AT`] takes, each with the
/// range a seeded kill picks its operation from: wide enough to land
/// before, inside and after a publication at the test's cadence.
#[cfg(debug_assertions)]
const KILL_SITES: [(&str, u64); 4] = [
    ("journal-write", 120),
    ("journal-sync", 80),
    ("projection-write", 120),
    ("projection-sync", 30),
];

/// The most puts a round makes before it gives its kill point up: within
/// the session's window with the round's retries.
#[cfg(debug_assertions)]
const PUTS_PER_ROUND: usize = 200;

/// A small deterministic generator, so a failing seed runs again the
/// same way (`KILL_SEED`).
#[cfg(debug_assertions)]
struct Lcg(u64);

#[cfg(debug_assertions)]
impl Lcg {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % n
    }
}

/// What the history records of one answer: the domain's revision and
/// the outcome, in the oracle's terms.
#[cfg(debug_assertions)]
fn observed(answer: &coord_types::wire_v1::Frame) -> Option<coord_oracle::ModelResponse> {
    let response = response_of(answer);
    let coord_types::wire_v1::OutcomeV1::Ok { result, .. } = &response.outcome else {
        return None;
    };
    let decoded: coord_state::Response =
        postcard::from_bytes(result.as_slice()).expect("the result decodes");
    let entry = |e: &coord_state::KvEntry| coord_oracle::KvEntry {
        value: e.value.clone(),
        create_revision: e.create_revision.get(),
        mod_revision: e.mod_revision.get(),
        version: e.version,
        lease: e.lease.map(|l| l.0),
    };
    let outcome = match decoded.outcome {
        coord_state::Outcome::Put { prev } => coord_oracle::Outcome::Put {
            prev: prev.as_ref().map(entry),
        },
        coord_state::Outcome::Range { items, count, more } => coord_oracle::Outcome::Range {
            items: items
                .iter()
                .map(|i| coord_oracle::RangeItem {
                    key: i.key.clone(),
                    entry: entry(&i.entry),
                })
                .collect(),
            count,
            more,
        },
        coord_state::Outcome::Compacted => coord_oracle::Outcome::Compacted,
        other => panic!("answered with {other:?}"),
    };
    Some(coord_oracle::ModelResponse {
        revision: decoded.revision.get(),
        outcome,
    })
}

/// The history the oracles read: every invocation and every answer, in
/// the order the test saw them.
#[cfg(debug_assertions)]
#[derive(Default)]
struct Recorded {
    history: coord_oracle::History,
    tick: u64,
    next: coord_oracle::OpId,
    /// What came instead of the last answer that did not.
    unanswered: String,
}

#[cfg(debug_assertions)]
impl Recorded {
    fn tick(&mut self) -> u64 {
        self.tick += 1;
        self.tick
    }

    /// Ask `frame` of `caller` as operation `op`, with retry identity
    /// `retry`, and record it. The answer, if one came.
    async fn ask(
        &mut self,
        caller: &Caller,
        frame: &[u8],
        retry: Option<u64>,
        op: coord_types::logical_v1::CanonicalOperation,
    ) -> Option<coord_oracle::ModelResponse> {
        let id = self.next;
        self.next += 1;
        let tick = self.tick();
        self.history.push(coord_oracle::Observation::Invoke {
            id,
            client: 0,
            tick,
            retry,
            op,
        });
        let asked = std::time::Instant::now();
        let answer = match try_ask(&caller.connection, frame).await {
            Ok(Some(answer)) => answer,
            other => {
                self.unanswered = format!("{other:?} after {:?}", asked.elapsed());
                return None;
            }
        };
        let Some(response) = observed(&answer) else {
            self.unanswered = format!("{:?}", response_of(&answer).outcome);
            return None;
        };
        let tick = self.tick();
        self.history.push(coord_oracle::Observation::Respond {
            id,
            tick,
            response: response.clone(),
        });
        Some(response)
    }
}

#[cfg(debug_assertions)]
fn put_op(key: &[u8], value: &[u8]) -> coord_types::logical_v1::CanonicalOperation {
    coord_types::logical_v1::CanonicalOperation::Put(coord_types::logical_v1::PutOp {
        key: key.to_vec(),
        value: value.to_vec(),
        lease: None,
        prev_kv: false,
    })
}

/// A read of `key`, as it was at `revision` or as it is.
#[cfg(debug_assertions)]
fn get_op(key: &[u8], revision: Option<u64>) -> coord_types::logical_v1::CanonicalOperation {
    let revision = revision.map(|at| coord_types::ids::KvRevision::new(at).expect("bounded"));
    coord_types::logical_v1::CanonicalOperation::Range(coord_types::logical_v1::RangeOp {
        range: coord_types::logical_v1::KeyRange::exact(key.to_vec()),
        revision,
        limit: 0,
        keys_only: false,
        count_only: false,
    })
}

/// The names of the event log's segments under a node's checkpoints.
#[cfg(debug_assertions)]
fn event_segments(checkpoints: &Path) -> Vec<String> {
    let entries = |dir: &Path| {
        let entries = std::fs::read_dir(dir).expect("a directory");
        entries.map(|entry| entry.expect("entry").path())
    };
    let name = |path: &Path| {
        path.file_name()
            .expect("a name")
            .to_string_lossy()
            .into_owned()
    };
    entries(checkpoints)
        .filter(|path| name(path).starts_with("history-") && path.is_dir())
        .flat_map(|dir| entries(&dir))
        .map(|path| name(&path))
        .filter(|name| name.starts_with("events-"))
        .collect()
}

/// A copy of a node whose configuration names the same checkpoints by an
/// absolute path, as when a backup or an upgrade is rehearsed on one. While
/// the node runs the copy is refused, and the node's history segments stay:
/// each put is still there at the next start. With checkpoints of its own
/// the copy is backed up. While the node is stopped it is backed up over the
/// node's, and the node starts after it.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_of_a_node_takes_no_segment_from_it() {
    let dir = workspace("segments-of-a-copied-node");
    let copy = workspace("segments-of-a-copy");
    let ca = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Voter);
    genesis_of(&dir, 1, Some(&ca.node_spki));
    let ring = sts_keys(&dir);
    let path = config_only(&dir);
    let named = |config: &Path, from: String, to: String| {
        let text = std::fs::read_to_string(config).expect("read");
        assert!(text.contains(&from), "{text}");
        std::fs::write(config, text.replace(&from, &to)).expect("write");
    };
    let of = |dir: &Path| format!("checkpoints = \"{}\"\n", dir.join("checkpoints").display());
    named(&path, "[state]\n".into(), format!("[state]\n{}", of(&dir)));
    checkpoint_after(&path, 150);
    assert_eq!(run(&path, &["init"]).code, Some(0));
    let theirs = copy.join("node.toml");
    std::fs::copy(&path, &theirs).expect("copy");
    let state = |dir: &Path| format!("state_directory = \"{}\"", dir.display());
    named(&theirs, state(&dir), state(&copy));

    let mut seq = 0;
    for round in 0..3 {
        let node = start(&path);
        let caller = Caller::bind(&node, &ca, &ring, [0x59; 16]).await;
        for _ in 0..[4, 60, 1][round] {
            seq += 1;
            ask(
                &caller.connection,
                &caller.put_acking(seq, b"k", b"v", seq - 1),
            )
            .await
            .unwrap_or_else(|| panic!("round {round}, put {seq}\n{}", node.said()));
        }
        if round == 1 {
            let out = copy.join("out");
            let backup = ["backup", "--out", out.to_str().expect("utf-8")];
            let refused = run(&theirs, &backup);
            assert_ne!(refused.code, Some(0), "{}", refused.out);
            assert!(refused.err.contains("state.checkpoints"), "{}", refused.err);
            // The next images name the segments there, and the journal below
            // them is let go of.
            for _ in 0..60 {
                seq += 1;
                ask(
                    &caller.connection,
                    &caller.put_acking(seq, b"k", b"v", seq - 1),
                )
                .await
                .unwrap_or_else(|| panic!("put {seq}\n{}", node.said()));
            }
            assert!(node.waits_to_say("retired=true"), "{}", node.said());
            named(&theirs, of(&dir), of(&copy));
            let taken = run(&theirs, &backup);
            assert_eq!(taken.code, Some(0), "{}", taken.err);
        }
        drop(node);
        if round == 0 {
            for part in ["state", "journal", "checkpoints"] {
                copy_contents(&dir.join(part), &copy.join(part));
            }
        }
        if round == 1 {
            // Nothing refuses the copy while the node is stopped, so its
            // backup has to leave the node's files alone.
            named(&theirs, of(&copy), of(&dir));
            let out = copy.join("out-of-a-stopped-node");
            let taken = run(&theirs, &["backup", "--out", out.to_str().expect("utf-8")]);
            assert_eq!(taken.code, Some(0), "{}", taken.err);
        }
    }
}

/// A node started over another journal than its own, as with a disk that is not
/// mounted, is refused and keeps its history segments: with its own journal it
/// starts again.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread")]
async fn a_start_refused_over_another_journal_takes_no_segment() {
    let dir = workspace("segments-over-another-journal");
    let ca = credentials(&dir, 1, coord_types::wire_v1::PeerRole::Voter);
    genesis_of(&dir, 1, Some(&ca.node_spki));
    let ring = sts_keys(&dir);
    let path = config_only(&dir);
    checkpoint_after(&path, 150);
    assert_eq!(run(&path, &["init"]).code, Some(0));
    let journals = [dir.join("journal"), dir.join("another"), dir.join("own")];
    let [journal, another, own] = &journals;
    copy_contents(journal, another);

    let put = async |node: &Running, caller: &Caller, seq: u64| {
        let frame = caller.put_acking(seq, b"k", b"v", seq - 1);
        ask(&caller.connection, &frame)
            .await
            .unwrap_or_else(|| panic!("put {seq}\n{}", node.said()));
    };
    let node = start(&path);
    let caller = Caller::bind(&node, &ca, &ring, [0x5a; 16]).await;
    for seq in 1..=125 {
        put(&node, &caller, seq).await;
    }
    assert!(node.waits_to_say("retired=true"), "{}", node.said());
    drop(node);
    let segments = || {
        let mut names = event_segments(&dir.join("checkpoints"));
        names.sort();
        names
    };
    let before = segments();
    assert!(!before.is_empty());

    std::fs::rename(journal, own).expect("its own aside");
    std::fs::rename(another, journal).expect("another's in its place");
    let refused = run(&path, &[]);
    assert_ne!(refused.code, Some(0), "{}", refused.out);
    assert!(
        refused.err.contains("past the journal's durable head"),
        "{}",
        refused.err
    );
    assert_eq!(segments(), before);

    std::fs::rename(journal, another).expect("aside");
    std::fs::rename(own, journal).expect("its own back");
    let node = start(&path);
    let caller = Caller::bind(&node, &ca, &ring, [0x5a; 16]).await;
    put(&node, &caller, 126).await;
}

/// Voters killed with `SIGKILL` at seeded points among the journal's and
/// the projection's writes lose no answered put (task-j05 step 6).
///
/// Three voters on real files, each with its profile written into its
/// config. Each round restarts one voter (in turn) with a kill point,
/// `SITE:N` (the sites of [`KILL_SITES`] in turn, `N` seeded), and puts
/// through another until the armed voter has killed itself; then restarts
/// it without one, and asks again the last put answered before the kill
/// and one after, under their own retry identities. A site that no seeded
/// round's kill confirmed gets a round at its first operation, and the run
/// fails unless every site's kill point fired: a disconnected hook would
/// otherwise pass as plain kills. Every few puts are of the same key, and
/// each round begins with a compaction, whose batches ride the commits of
/// the round's puts: a kill falls while event rows are deleted, and while
/// those still read go from the event log's segments to the projection
/// (task-d117, step 4).
///
/// Half of the rounds decide by command. The domain is asked to go over to frame
/// ballots (TIP-0003) as the first of the other half begins, so a voter is killed
/// around the switch, and every site fires again once the domain is by frame. At the
/// end:
/// - every pair of voters, alone and each pair from its own copy of the
///   stopped cluster, reads every answered put at its revision: each
///   answer is durable at every quorum, not only at the one that
///   answered. Of the key put often, it reads the version of every put
///   since the last compaction, and of the others the one compaction kept;
/// - `coord-oracle` checks the whole history, which includes the
///   retries: each retry must be answered as the first answer was, and
///   the reads must find each put at its revision.
///
/// Each voter journals its executions as `records` says (TIP-0003, phase F7). By
/// facts, its starts work some out again, and it compared each as it executed.
///
/// None of this compares rows with a reference replay. A kill keeps what
/// the process wrote and did not sync, since the kernel holds it. Given
/// `lazyfs`, each voter's directory is its own LazyFS mount, and what the
/// victim did not sync is dropped after each kill, and every voter's when
/// the cluster stops: the power-loss variant.
#[cfg(debug_assertions)]
async fn voters_killed_mid_write_keep_every_answer(
    name: &str,
    profile: &str,
    records: &str,
    lazyfs: Option<&LazyFs>,
) {
    let written = if records == "facts" { 3 } else { 1 };
    let writes = format!(" journal_writes={written} ");
    let mut started_from_facts = 0;
    let mut ended = |node: &Running| {
        let said = node.said();
        assert!(!said.contains("do not give its rows back"), "{said}");
        let report = node.out.lock().expect("not poisoned");
        assert!(report.contains(&writes), "{report}");
        started_from_facts += replayed_facts(&report);
    };
    let dir = match lazyfs {
        Some(lazyfs) => lazyfs.emptied(),
        None => workspace(name),
    };
    let cluster = three_voters(&dir);
    for config in &cluster.configs {
        // Publications often enough that the kills land around them,
        // by records alone under either profile.
        checkpoint_after(config, 64);
        // The profile is written in either case, so neither run depends
        // on which profile is the default.
        let text = std::fs::read_to_string(config).expect("read");
        let text = text.replace(
            "[journal]\nroot",
            &format!("[journal]\nprofile = \"{profile}\"\nexecution_records = \"{records}\"\nroot"),
        );
        assert!(text.contains(profile), "{text}");
        std::fs::write(config, text).expect("write");
        assert_eq!(run(config, &["init"]).code, Some(0));
    }
    if lazyfs.is_some() {
        // What the operator wrote before the first start -- configuration,
        // keys, certificates -- is on disk before any power is lost, as on
        // a real node; only what the voters write after is the test's.
        for config in &cluster.configs {
            sync_tree(config.parent().expect("node dir"));
        }
    }
    let seed: u64 = std::env::var("KILL_SEED")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0x6a05_0006);
    let rounds: usize = std::env::var("KILL_ROUNDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(8);
    let mut rng = Lcg(seed);
    eprintln!("seed {seed:#x}, {rounds} rounds");

    let mut running: Vec<Option<Running>> =
        cluster.configs.iter().map(|c| Some(start(c))).collect();
    for node in running.iter().flatten() {
        assert!(
            node.waits_to_say("voters submittable=2 of 2"),
            "{}",
            node.said()
        );
    }

    let mut recorded = Recorded::default();
    // Every put answered: sequence, key, value, the answer.
    let mut answered: Vec<(u64, Vec<u8>, Vec<u8>, coord_oracle::ModelResponse)> = Vec::new();
    let mut sequence = 0u64;
    // The revision compacted last, whether or not that was answered.
    let mut compacted = 0u64;
    const OFTEN: &[u8] = b"often";
    let session = [0x6a; 16];

    // The seeded rounds: each site in turn, the operation the seed's.
    // After them, a round at the first operation of any site no seeded
    // round confirmed, so every run kills at every site at least once.
    // First so by command, then by frame.
    let mut seeded = |rounds: usize| -> std::collections::VecDeque<(&str, u64)> {
        let round = |round: usize| {
            let (site, range) = KILL_SITES[round % KILL_SITES.len()];
            (site, 1 + rng.below(range))
        };
        (0..rounds).map(round).collect()
    };
    let sites: std::collections::BTreeSet<&str> = KILL_SITES.iter().map(|(s, _)| *s).collect();
    let mut plan = seeded(rounds - rounds / 2);
    let mut confirmed = std::collections::BTreeSet::new();
    let mut covering = false;
    let mut frames = false;
    let mut put_by_frame = 0;
    let mut compactions = 0;
    let mut round = 0usize;
    loop {
        let up = || running.iter().flatten();
        let said = || up().map(Running::said).collect::<Vec<_>>().join("\n--\n");
        let all_by_frame = || up().all(|node| decides_by_frame(&node.said()));
        let Some((site, at)) = plan.pop_front() else {
            if !covering {
                covering = true;
                plan.extend(sites.difference(&confirmed).map(|site| (*site, 1)));
                continue;
            }
            // A missing hook must not pass as a plain kill.
            assert_eq!(
                confirmed, sites,
                "sites whose kill point never fired, by frame: {frames}"
            );
            if frames {
                break;
            }
            (covering, frames) = (false, true);
            confirmed.clear();
            plan = seeded(rounds / 2);
            continue;
        };
        // The first of these rounds don't wait for the switch: the kill may come before it
        // or in it. A leader that is killed forgets what it was asked. The others are by
        // frame, however slow the machine is.
        if frames && !all_by_frame() {
            if covering || plan.len() < rounds / 4 {
                go_over_to_frames(&cluster, &said, &all_by_frame).await;
            } else {
                activate_frames(&cluster, &said).await;
            }
        }
        let victim = round % 3;
        let via = (victim + 1) % 3;
        round += 1;
        let point = format!("{site}:{at}");
        eprintln!("round {round}: voter {} killed before {point}", victim + 1);

        // The victim, restarted under the kill point.
        ended(&running[victim].take().expect("running"));
        let mut armed = start_may_end(&cluster.configs[victim], &[("COORDD_TEST_KILL_AT", &point)]);
        if !running[via]
            .as_ref()
            .expect("running")
            .waits_until(60, policy_fresh)
        {
            for (i, node) in running.iter().enumerate() {
                if let Some(node) = node {
                    eprintln!("-- voter {} --\n{}", i + 1, node.said());
                }
            }
            panic!("-- armed voter --\n{}", armed.said());
        }
        let caller = Caller::bind(
            running[via].as_ref().expect("running"),
            &cluster.ca,
            &cluster.ring,
            session,
        )
        .await;

        // Puts until the victim kills itself, or a bound. Each acknowledges
        // the rounds before this one, whose retries are done, so the
        // session's window (256 outstanding, `checkpoint_after`'s limits)
        // never fills.
        let floor = sequence;
        let others = [(victim + 1) % 3, (victim + 2) % 3];
        let switched = || {
            let voter = |i: &usize| running[*i].as_ref().expect("running");
            others.iter().all(|i| decides_by_frame(&voter(i).said()))
        };
        let by_frame = switched();
        let newest = answered.last().map_or(0, |(.., put)| put.revision);
        if newest > compacted + 10 {
            compacted = newest - 10;
            let revision = coord_types::ids::KvRevision::new(compacted).expect("bounded");
            let compact = coord_types::logical_v1::CanonicalOperation::Compact { revision };
            sequence += 1;
            let frame = caller.frame(sequence, &compact, floor);
            let answer = recorded.ask(&caller, &frame, Some(sequence), compact).await;
            compactions += usize::from(answer.is_some());
        }
        let mut before = None;
        let mut died = None;
        for _ in 0..PUTS_PER_ROUND {
            if let Some(status) = armed.child.try_wait().expect("wait") {
                died = Some(status);
                break;
            }
            sequence += 1;
            let key = match sequence % 4 {
                0 => OFTEN.to_vec(),
                _ => format!("r{round}-k{sequence}").into_bytes(),
            };
            let value = format!("v{sequence}").into_bytes();
            let frame = caller.put_acking(sequence, &key, &value, floor);
            // Two voters in a frame ballot: no ballot by command decides this put.
            let after_the_switch = by_frame || switched();
            if let Some(response) = recorded
                .ask(&caller, &frame, Some(sequence), put_op(&key, &value))
                .await
            {
                before = Some(answered.len());
                put_by_frame += usize::from(after_the_switch);
                answered.push((sequence, key, value, response));
            }
        }
        // The last put may have been the one the kill point stopped: look
        // again, briefly, before calling the point unreached.
        if died.is_none() {
            let deadline = std::time::Instant::now() + Duration::from_secs(2);
            while died.is_none() && std::time::Instant::now() < deadline {
                died = armed.child.try_wait().expect("wait");
                std::thread::sleep(Duration::from_millis(50));
            }
        }
        let status = match died {
            Some(status) => status,
            None => {
                // Not reached: the workload never made that many of the
                // site's operations. Said, and the round goes on as a
                // plain kill.
                eprintln!("round {round}: {point} not reached in {PUTS_PER_ROUND} puts");
                let _ = armed.child.kill();
                armed.child.wait().expect("wait")
            }
        };
        use std::os::unix::process::ExitStatusExt as _;
        let said = armed.said();
        if died.is_some() {
            assert_eq!(
                status.signal(),
                Some(9),
                "voter {} ended some other way: {status:?}\n{said}",
                victim + 1
            );
            // Its stderr is read on another thread: wait for the line
            // the hook prints as it fires, not the one announcing it.
            assert!(
                armed.waits_until(10, |said| kill_fired(said, site, at)),
                "{}",
                armed.said()
            );
            // Not one before the switch that was already asked for.
            if by_frame == frames {
                confirmed.insert(site);
            }
        }
        ended(&armed);
        drop(armed);
        // The power-loss variant: what the victim wrote and did not sync
        // is gone, as at a power cut, before it starts again.
        if let Some(lazyfs) = lazyfs {
            lazyfs.clear_cache(victim + 1);
        }

        // Back without a kill point; it catches up with the others.
        let back = start(&cluster.configs[victim]);
        assert!(
            back.waits_to_say("voters submittable=2 of 2"),
            "voter {} did not come back\n{}",
            victim + 1,
            back.said()
        );
        running[victim] = Some(back);

        // One more put, then the retries: the last put answered before
        // the kill and this one, asked again under the same identity.
        sequence += 1;
        let key = format!("r{round}-after").into_bytes();
        let frame = caller.put_acking(sequence, &key, b"after", floor);
        let after = recorded
            .ask(&caller, &frame, Some(sequence), put_op(&key, b"after"))
            .await
            .unwrap_or_else(|| panic!("the put after round {round} was not answered"));
        put_by_frame += usize::from(by_frame);
        answered.push((sequence, key, b"after".to_vec(), after));
        let last = answered.len() - 1;
        for i in before.into_iter().chain([last]) {
            let (seq, key, value, first) = answered[i].clone();
            let again = recorded
                .ask(
                    &caller,
                    &caller.put(seq, &key, &value),
                    Some(seq),
                    put_op(&key, &value),
                )
                .await
                .unwrap_or_else(|| panic!("the retry of {seq} was not answered"));
            assert_eq!(again, first, "the retry of {seq} was answered differently");
        }
    }

    eprintln!("{put_by_frame} puts of the kill rounds answered by frame");
    assert!(put_by_frame > 0);
    assert!(compactions > 2, "{compactions} compactions answered");

    // Every quorum holds every answer. Each pair starts from its own copy
    // of the stopped cluster: a pair that ran first could otherwise repair
    // a voter that a later pair relies on.
    running.into_iter().flatten().for_each(|node| ended(&node));
    if let Some(lazyfs) = lazyfs {
        // The stopped cluster is a cluster that lost power: no voter keeps
        // what it did not sync.
        for n in 1..=3 {
            lazyfs.clear_cache(n);
        }
    }
    let node_dir = |i: usize| cluster.configs[i].parent().expect("node dir").to_path_buf();
    let stopped = dir.join("stopped");
    for i in 0..3 {
        copy_contents(&node_dir(i), &stopped.join(format!("n{}", i + 1)));
        // The compactions were carried out, not only answered: each voter's
        // event log has let go of its first segment.
        let mut logs = event_segments(&node_dir(i).join("checkpoints"));
        logs.sort();
        let first = logs
            .first()
            .unwrap_or_else(|| panic!("voter {}: no segment", i + 1));
        assert!(
            !first.starts_with(&format!("events-{:020}-", 1)),
            "{logs:?}"
        );
    }
    for (pair_index, (a, b)) in [(0usize, 1usize), (1, 2), (0, 2)].into_iter().enumerate() {
        for i in [a, b] {
            copy_contents(&stopped.join(format!("n{}", i + 1)), &node_dir(i));
        }
        let pair = [start(&cluster.configs[a]), start(&cluster.configs[b])];
        for node in &pair {
            assert!(
                node.waits_to_say("voters submittable=1 of 2"),
                "{}",
                node.said()
            );
        }
        // The pair must commit again on its own: a leader whose policy
        // never turns fresh is a quorum that stopped committing, and both
        // voters' lines say why (the follower names what a held proposal
        // waits on), not only the one a caller dials.
        if !pair[0].waits_until(60, policy_fresh) {
            panic!(
                "voters {} and {} never turned fresh\n-- voter {} --\n{}\n-- voter {} --\n{}",
                a + 1,
                b + 1,
                a + 1,
                pair[0].said(),
                b + 1,
                pair[1].said()
            );
        }
        // A fresh reader session for each pair.
        let session = [0x6b + u8::try_from(pair_index).expect("three pairs"); 16];
        let reader = Caller::bind(&pair[0], &cluster.ca, &cluster.ring, session).await;
        let mut read_sequence = 0u64;
        let mut reads = Vec::new();
        for (_, key, value, put) in &answered {
            let superseded = key == OFTEN;
            if !superseded {
                reads.push((get_op(key, None), key, value, put));
            }
            if superseded && put.revision >= compacted {
                reads.push((get_op(key, Some(put.revision)), key, value, put));
            } else if !superseded && put.revision < compacted {
                reads.push((get_op(key, Some(compacted)), key, value, put));
            }
        }
        for (read, key, value, put) in reads {
            read_sequence += 1;
            let frame = reader.frame(read_sequence, &read, read_sequence - 1);
            let Some(read) = recorded.ask(&reader, &frame, None, read).await else {
                panic!(
                    "voters {} and {} did not answer read {read_sequence}: {}\n-- {} --\n{}\n-- {} --\n{}",
                    a + 1,
                    b + 1,
                    recorded.unanswered,
                    a + 1,
                    pair[0].said(),
                    b + 1,
                    pair[1].said()
                );
            };
            let coord_oracle::Outcome::Range { items, .. } = &read.outcome else {
                panic!("a read answered {read:?}");
            };
            let found = items
                .first()
                .map(|i| (&i.entry.value, i.entry.mod_revision));
            assert_eq!(
                found,
                Some((value, put.revision)),
                "voters {} and {} lost the put of {}",
                a + 1,
                b + 1,
                String::from_utf8_lossy(key)
            );
        }
        pair.iter().for_each(&mut ended);
    }
    eprintln!("{started_from_facts} records of facts at the starts");
    assert_eq!(started_from_facts > 0, records == "facts");

    // The oracle's search recurses over the history: a debug build's
    // default thread stack is too small for a few hundred operations.
    let history = recorded.history;
    let verdict = std::thread::Builder::new()
        .stack_size(1 << 30)
        .spawn(move || coord_oracle::check_history(&history))
        .expect("the oracle's thread")
        .join()
        .expect("the oracle ran");
    assert!(verdict.ok(), "the history oracle: {verdict:?}");
    eprintln!(
        "{} puts answered and read back at every quorum",
        answered.len()
    );
}

/// How many records had facts at the start that `report` is of.
#[cfg(debug_assertions)]
fn replayed_facts(report: &str) -> u64 {
    let line = report.lines().find(|line| line.starts_with("replayed "));
    let facts = line.and_then(|line| line.split_once(" facts="));
    // One that was killed as it started didn't say yet.
    facts.map_or(0, |(_, facts)| facts.trim().parse().expect("a count"))
}

#[cfg(debug_assertions)] // The kill points are compiled out of a release build.
#[tokio::test(flavor = "multi_thread")]
async fn voters_killed_mid_write_keep_every_answer_under_strict() {
    let (name, profile) = ("kill-rows-strict", "journaled-strict-v1");
    voters_killed_mid_write_keep_every_answer(name, profile, "rows", None).await;
}

#[cfg(debug_assertions)] // The kill points are compiled out of a release build.
#[tokio::test(flavor = "multi_thread")]
async fn voters_killed_mid_write_keep_every_answer_under_replay() {
    let (name, profile) = ("kill-rows-replay", "journaled-replay-v1");
    voters_killed_mid_write_keep_every_answer(name, profile, "rows", None).await;
}

#[cfg(debug_assertions)] // The kill points are compiled out of a release build.
#[tokio::test(flavor = "multi_thread")]
async fn voters_killed_mid_write_keep_every_answer_by_facts_under_strict() {
    let (name, profile) = ("kill-facts-strict", "journaled-strict-v1");
    voters_killed_mid_write_keep_every_answer(name, profile, "facts", None).await;
}

#[cfg(debug_assertions)] // The kill points are compiled out of a release build.
#[tokio::test(flavor = "multi_thread")]
async fn voters_killed_mid_write_keep_every_answer_by_facts_under_replay() {
    let (name, profile) = ("kill-facts-replay", "journaled-replay-v1");
    voters_killed_mid_write_keep_every_answer(name, profile, "facts", None).await;
}

/// The power-loss variant (task-j05 step 6): the same rounds with each
/// voter on its own LazyFS mount, whose unsynced writes are dropped when
/// the voter is killed. Needs the mounts `scripts/ci/lazyfs_kill.sh`
/// makes, named by `COORDD_TEST_LAZYFS`.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs three LazyFS mounts (scripts/ci/lazyfs_kill.sh, COORDD_TEST_LAZYFS)"]
async fn voters_killed_mid_write_on_lazyfs_keep_every_answer_under_strict() {
    let lazyfs = LazyFs::from_env();
    voters_killed_mid_write_keep_every_answer(
        "kill-lazyfs-strict",
        "journaled-strict-v1",
        "rows",
        Some(&lazyfs),
    )
    .await;
}

/// [`voters_killed_mid_write_on_lazyfs_keep_every_answer_under_strict`],
/// under the replay-backed profile.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs three LazyFS mounts (scripts/ci/lazyfs_kill.sh, COORDD_TEST_LAZYFS)"]
async fn voters_killed_mid_write_on_lazyfs_keep_every_answer_under_replay() {
    let lazyfs = LazyFs::from_env();
    voters_killed_mid_write_keep_every_answer(
        "kill-lazyfs-replay",
        "journaled-replay-v1",
        "rows",
        Some(&lazyfs),
    )
    .await;
}

/// [`voters_killed_mid_write_on_lazyfs_keep_every_answer_under_strict`], with
/// facts in the journals.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs three LazyFS mounts (scripts/ci/lazyfs_kill.sh, COORDD_TEST_LAZYFS)"]
async fn voters_killed_mid_write_on_lazyfs_keep_every_answer_by_facts_under_strict() {
    let lazyfs = LazyFs::from_env();
    voters_killed_mid_write_keep_every_answer(
        "kill-lazyfs-facts-strict",
        "journaled-strict-v1",
        "facts",
        Some(&lazyfs),
    )
    .await;
}

/// [`voters_killed_mid_write_on_lazyfs_keep_every_answer_under_replay`], with
/// facts in the journals.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs three LazyFS mounts (scripts/ci/lazyfs_kill.sh, COORDD_TEST_LAZYFS)"]
async fn voters_killed_mid_write_on_lazyfs_keep_every_answer_by_facts_under_replay() {
    let lazyfs = LazyFs::from_env();
    voters_killed_mid_write_keep_every_answer(
        "kill-lazyfs-facts-replay",
        "journaled-replay-v1",
        "facts",
        Some(&lazyfs),
    )
    .await;
}

/// Three LazyFS mounts, one per voter (task-j05 step 6's power-loss
/// variant), under the directory `COORDD_TEST_LAZYFS` names:
/// - `n1`, `n2`, `n3`: the mounts, each a voter's directory;
/// - `n1.fifo` ...: each mount's fault FIFO;
/// - `n1.done.log` ...: what a reader the script keeps on each mount's
///   completion FIFO has read, one `finished::clear-cache` a clear.
#[cfg(debug_assertions)]
struct LazyFs {
    root: PathBuf,
}

#[cfg(debug_assertions)]
impl LazyFs {
    fn from_env() -> Self {
        let root = std::env::var_os("COORDD_TEST_LAZYFS")
            .map(PathBuf::from)
            .expect("COORDD_TEST_LAZYFS names the directory of three LazyFS mounts");
        for n in 1..=3 {
            let mount = root.join(format!("n{n}"));
            let mounted = Command::new("mountpoint")
                .arg("-q")
                .arg(&mount)
                .status()
                .expect("mountpoint");
            assert!(mounted.success(), "{} is not a mount", mount.display());
        }
        LazyFs { root }
    }

    /// The cluster's directory, with each mount emptied of an earlier
    /// run's files and the stopped copies gone.
    fn emptied(&self) -> PathBuf {
        for n in 1..=3 {
            empty_dir(&self.root.join(format!("n{n}")));
        }
        let _ = std::fs::remove_dir_all(self.root.join("stopped"));
        self.root.clone()
    }

    /// Drop every write voter `n`'s mount holds unsynced, and wait until
    /// LazyFS says it has: one more `finished::clear-cache` than before
    /// the command was sent. One deadline covers opening the fault FIFO,
    /// sending the command and the acknowledgement, so a LazyFS that
    /// stopped reading names the voter rather than hanging the test.
    fn clear_cache(&self, n: usize) {
        use std::io::Write as _;
        use std::os::unix::fs::OpenOptionsExt as _;
        // Nonblocking: an open for writing then fails at once, rather
        // than blocking, while the FIFO has no reader.
        let nonblock = i32::try_from(rustix::fs::OFlags::NONBLOCK.bits()).expect("a flag");
        let done = self.root.join(format!("n{n}.done.log"));
        let finished = || -> usize {
            std::fs::read_to_string(&done)
                .unwrap_or_else(|e| panic!("n{n}'s completion log {}: {e}", done.display()))
                .lines()
                .filter(|l| *l == "finished::clear-cache")
                .count()
        };
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        let before = finished();
        let fifo_path = self.root.join(format!("n{n}.fifo"));
        let mut fifo = loop {
            match std::fs::OpenOptions::new()
                .write(true)
                .custom_flags(nonblock)
                .open(&fifo_path)
            {
                Ok(fifo) => break fifo,
                Err(e) => {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "n{n}'s LazyFS is not reading its fault FIFO: {e}"
                    );
                    std::thread::sleep(Duration::from_millis(20));
                }
            }
        };
        fifo.write_all(b"lazyfs::clear-cache\n")
            .unwrap_or_else(|e| panic!("n{n}'s clear-cache command: {e}"));
        drop(fifo);
        loop {
            let now = finished();
            assert!(
                now >= before,
                "n{n}'s completion log went back from {before} to {now}"
            );
            if now > before {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "LazyFS did not finish clearing n{n}'s cache"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        eprintln!("n{n}: unsynced writes dropped");
    }
}

/// Sync every file and directory under `dir`, and `dir` itself.
fn sync_tree(dir: &Path) {
    for entry in std::fs::read_dir(dir).expect("read dir") {
        let path = entry.expect("entry").path();
        if path.is_dir() && !path.is_symlink() {
            sync_tree(&path);
        } else if path.is_file() {
            std::fs::File::open(&path)
                .and_then(|f| f.sync_all())
                .unwrap_or_else(|e| panic!("sync {}: {e}", path.display()));
        }
    }
    std::fs::File::open(dir)
        .and_then(|d| d.sync_all())
        .unwrap_or_else(|e| panic!("sync {}: {e}", dir.display()));
}

/// Remove everything inside `dir`, leaving `dir` itself, which may be a
/// mount point.
fn empty_dir(dir: &Path) {
    for entry in std::fs::read_dir(dir).expect("read dir") {
        let path = entry.expect("entry").path();
        if path.is_dir() && !path.is_symlink() {
            std::fs::remove_dir_all(&path).expect("remove");
        } else {
            std::fs::remove_file(&path).expect("remove");
        }
    }
}

/// Make `to` hold exactly what `from` holds. `to` is emptied, not
/// replaced, since it may be a mount point.
fn copy_contents(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).expect("create");
    empty_dir(to);
    let copied = Command::new("cp")
        .arg("-a")
        .arg(from.join("."))
        .arg(to)
        .status()
        .expect("cp");
    assert!(copied.success());
}
