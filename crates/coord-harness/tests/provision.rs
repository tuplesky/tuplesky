//! What a provisioned domain has to be true of before anything is
//! started against it.
//!
//! These are cheap checks of the fixture, and they are here because a
//! harness bug looks exactly like a result. A domain whose genesis does
//! not commit the key a node will present, or whose catalog nobody
//! signed, would make every daemon refuse to start for a reason that has
//! nothing to do with what the run is measuring.

use std::path::Path;

use coord_harness::domain::{Address, Plan, Provisioned, parse_hosts, provision};

fn provisioned(voters: u8) -> (tempfile::TempDir, Provisioned) {
    let dir = tempfile::tempdir().expect("a run directory");
    let out = provision(&Plan::loopback(dir.path().to_path_buf(), voters, 0)).expect("provisioned");
    (dir, out)
}
/// Every file the description names is on disk, and the description is
/// what a second process reads rather than reconstructs.
#[test]
fn the_description_names_material_that_exists() {
    let (dir, out) = provisioned(3);
    for path in [
        &out.trust_bundle,
        &out.manifest,
        &out.catalog,
        &out.caller_certificate,
        &out.caller_key,
        &out.authority_key,
        &out.issuer.ca,
        &out.issuer.certificate,
        &out.issuer.key,
        &out.issuer.assertion,
        &out.issuer.signing_key,
        &out.edge.server_certificate,
        &out.edge.client_ca,
        &out.edge.client_certificate,
        &out.edge.unauthorized_certificate,
        &out.edge.foreign_certificate,
    ] {
        assert!(path.is_file(), "{} is missing", path.display());
    }
    for node in &out.voters {
        assert!(node.config.is_file(), "{}", node.config.display());
        assert!(node.directory.join("node.pem").is_file());
        assert!(node.directory.join("collector.pem").is_file());
    }
    let read = Provisioned::read(dir.path()).expect("the description reads back");
    assert_eq!(read.cluster, out.cluster);
    assert_eq!(read.voters.len(), 3);
}

/// The genesis commits the key each node will actually present.
///
/// Without this a node starts perfectly well -- nothing it does alone
/// checks its own key -- and is then refused by every peer, which looks
/// like a network problem and is not.
#[test]
fn genesis_commits_the_key_every_node_presents() {
    use x509_parser::prelude::FromDer;

    let (_dir, out) = provisioned(3);
    // Read the way a node reads it: through the admin's signature.
    let manifest = serde_json::to_value(
        coord_harness::domain::verified_genesis(&out.manifest).expect("a signed manifest"),
    )
    .expect("json");
    let voters = manifest["voters"].as_array().expect("voters");
    assert_eq!(voters.len(), 3);
    for (index, node) in out.voters.iter().enumerate() {
        let pem = std::fs::read_to_string(node.directory.join("node.pem")).expect("node.pem");
        let der = decode_pem(&pem);
        let (_, certificate) =
            x509_parser::certificate::X509Certificate::from_der(&der).expect("a certificate");
        let committed = voters[index]["public_key"].as_str().expect("a key");
        assert_eq!(
            committed,
            coord_sts::keys::b64url(certificate.public_key().raw),
            "voter {} is committed under a key it does not hold",
            index + 1
        );
    }
}

/// The genesis names task-d121's rule (`release-at-execution` and
/// `decided-nothing`) and the batching features (`early-proposal`,
/// `answer-on-release`, `batched-round`) and `session-retirement`, under
/// the version a manifest naming features carries, and verifies with them:
/// every voter records each active at `init`. The rule can't be switched on once a payload is
/// lost with every holder, and without the batching features a domain
/// pays about 1.6 times the servers' CPU an operation.
#[test]
fn the_genesis_turns_the_rule_and_the_batching_features_on() {
    use coord_types::formats::Feature;

    let (_dir, out) = provisioned(3);
    let manifest =
        coord_harness::domain::verified_genesis(&out.manifest).expect("a signed manifest");
    assert_eq!(
        manifest.protocol_version,
        coord_membership::genesis::FEATURES_PROTOCOL_VERSION
    );
    assert_eq!(
        manifest
            .genesis_features()
            .expect("features this build supports"),
        [
            Feature::EarlyProposal,
            Feature::ReleaseAtExecution,
            Feature::AnswerOnRelease,
            Feature::BatchedRound,
            Feature::DecidedNothing,
            Feature::SessionRetirement,
            Feature::FrameLog,
        ]
        .into_iter()
        .collect()
    );
    assert_eq!(
        coord_harness::GENESIS_FEATURES
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>(),
        manifest
            .genesis_features()
            .expect("features this build supports"),
        "the description's list is the one the genesis names"
    );
}

/// A features-off control (the qualification's T3) provisions the
/// version-1 genesis this harness wrote before task-d121's C5c: it names
/// no feature, so `release-at-execution` and the rule stay off, and the
/// description says so: `true` or `false` on every description written
/// since. One from before carries neither and reads as unknown, not as
/// alpha's; its signed genesis says it ran features off. The binary takes it from `--featureless-genesis`
/// or `COORD_HARNESS_FEATURELESS_GENESIS`, refuses a value that is not
/// `true` or `false`, and without either writes alpha's genesis.
#[test]
fn a_featureless_genesis_names_no_feature_and_says_so() {
    use coord_types::formats::Feature;

    let named: std::collections::BTreeSet<Feature> = [
        Feature::EarlyProposal,
        Feature::ReleaseAtExecution,
        Feature::AnswerOnRelease,
        Feature::BatchedRound,
        Feature::DecidedNothing,
        Feature::SessionRetirement,
        Feature::FrameLog,
    ]
    .into_iter()
    .collect();
    let dir = tempfile::tempdir().expect("a run directory");
    let out = provision(&Plan {
        featureless_genesis: true,
        ..Plan::loopback(dir.path().to_path_buf(), 3, 0)
    })
    .expect("provisioned");
    let manifest =
        coord_harness::domain::verified_genesis(&out.manifest).expect("a signed manifest");
    assert_eq!(manifest.protocol_version, 1);
    assert!(
        manifest
            .genesis_features()
            .expect("features this build supports")
            .is_empty()
    );
    let read = Provisioned::read(dir.path()).expect("the description");
    assert_eq!(read.featureless_genesis, Some(true));
    assert!(
        read.genesis_features()
            .expect("the signed genesis")
            .is_empty()
    );
    let (alpha_dir, _) = provisioned(3);
    let read = Provisioned::read(alpha_dir.path()).expect("the description");
    assert_eq!(read.featureless_genesis, Some(false));
    assert_eq!(read.genesis_features().expect("the signed genesis"), named);

    // A description from before C5c: its genesis was the version-1 one
    // naming no feature, as the featureless one is, and it carries no
    // `featureless_genesis`. Reading it says neither that it was alpha's
    // nor that it wasn't; its signed genesis says it ran features off.
    let description = dir.path().join("harness.json");
    let mut legacy: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&description).expect("the description"))
            .expect("JSON");
    legacy
        .as_object_mut()
        .expect("an object")
        .remove("featureless_genesis")
        .expect("written since C5c");
    std::fs::write(&description, serde_json::to_vec(&legacy).expect("JSON")).expect("written");
    let read = Provisioned::read(dir.path()).expect("a description from before C5c");
    assert_eq!(read.featureless_genesis, None);
    assert!(
        read.genesis_features()
            .expect("the signed genesis")
            .is_empty()
    );

    let binary = env!("CARGO_BIN_EXE_coord-harness");
    let run = |args: &[&str], env: &[(&str, &str)]| {
        let dir = tempfile::tempdir().expect("a run directory");
        let output = std::process::Command::new(binary)
            .arg("provision")
            .arg("--dir")
            .arg(dir.path())
            .arg("--voters")
            .arg("3")
            .args(args)
            .env_remove("COORD_HARNESS_FEATURELESS_GENESIS")
            .envs(env.iter().copied())
            .output()
            .expect("ran");
        let features = output.status.success().then(|| {
            coord_harness::domain::verified_genesis(&dir.path().join("genesis.json"))
                .expect("a signed manifest")
                .genesis_features()
                .expect("features this build supports")
        });
        (
            features,
            String::from_utf8_lossy(&output.stderr).into_owned(),
        )
    };
    let none = std::collections::BTreeSet::new();
    assert_eq!(run(&[], &[]).0, Some(named.clone()));
    assert_eq!(run(&["--featureless-genesis"], &[]).0, Some(none.clone()));
    let on = [("COORD_HARNESS_FEATURELESS_GENESIS", "true")];
    assert_eq!(run(&[], &on).0, Some(none));
    let off = [("COORD_HARNESS_FEATURELESS_GENESIS", "false")];
    assert_eq!(run(&[], &off).0, Some(named.clone()));
    let empty = [("COORD_HARNESS_FEATURELESS_GENESIS", "")];
    assert_eq!(run(&[], &empty).0, Some(named));
    let (refused, stderr) = run(&[], &[("COORD_HARNESS_FEATURELESS_GENESIS", "1")]);
    assert_eq!(refused, None);
    assert!(
        stderr.contains("COORD_HARNESS_FEATURELESS_GENESIS"),
        "{stderr}"
    );
}

/// The two authorities of the storage edge are different authorities.
///
/// The API server's client CA is not the domain's peer CA, and a harness
/// that used one for both would pass the "an unauthorized client is
/// refused" case for the wrong reason.
#[test]
fn the_storage_edge_has_two_separate_authorities() {
    let (_dir, out) = provisioned(1);
    let client = std::fs::read_to_string(&out.edge.client_ca).expect("client ca");
    let server = std::fs::read_to_string(&out.edge.server_ca).expect("server ca");
    let foreign = std::fs::read_to_string(&out.edge.foreign_ca).expect("foreign ca");
    let domain = std::fs::read_to_string(&out.trust_bundle).expect("trust bundle");
    assert_ne!(client, server);
    assert_ne!(client, foreign);
    assert_ne!(client, domain);
    assert_ne!(server, domain);
}

/// A caller credential is issued per caller, and two of them are two
/// identities.
#[test]
fn every_caller_gets_its_own_identity() {
    let (_dir, out) = provisioned(1);
    let encoded = std::fs::read_to_string(&out.authority_key).expect("authority key");
    let authority =
        coord_harness::pki::Ca::reopen(&b64url_decode(&encoded).expect("base64url")).expect("ca");
    let cluster =
        coord_types::ids::ClusterId(parse_id(&out.cluster).expect("a cluster identifier"));
    let domain = coord_types::ids::DomainId(parse_id(&out.domain).expect("a domain identifier"));
    let first = coord_harness::domain::issue_caller(&authority, cluster, domain, 0);
    let second = coord_harness::domain::issue_caller(&authority, cluster, domain, 1);
    assert_ne!(
        first.certificate.der().as_ref(),
        second.certificate.der().as_ref()
    );
}

/// The minted credential is a real service token of the keys the domain
/// publishes, and two exchanges name two sessions.
#[test]
fn the_minted_credential_verifies_against_the_published_keys() {
    let (dir, out) = provisioned(1);
    let minter = coord_harness::issuer::Minter::load(dir.path()).expect("minter");
    let (first, one) = minter.mint_token().expect("a token");
    let (_second, two) = minter.mint_token().expect("a second token");
    assert_ne!(one, two, "two exchanges named one session");

    let jwks: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dir.path().join("sts-jwks.json")).expect("jwks"))
            .expect("json");
    assert!(coord_sts::usable_verification_keys(&jwks) > 0);
    let verified = coord_sts::verify_service_token(
        &first,
        &jwks,
        &out.issuer_claim,
        &out.resource,
        &coord_authn::ClockHealth::healthy(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("after the epoch")
                .as_secs(),
            5,
        ),
    )
    .expect("the domain's own verifier accepts it");
    assert_eq!(verified.sid, hex(&one));
}

/// The issuer binds loopback and refuses anything else: it signs
/// credentials on presentation of any assertion, so it must not be
/// reachable from off the host.
#[test]
fn the_issuer_is_loopback_only() {
    let (dir, _out) = provisioned(1);
    let description = dir.path().join("harness.json");
    let mut value: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&description).expect("read")).expect("json");
    value["issuer"]["listen"] = serde_json::json!("0.0.0.0:0");
    std::fs::write(&description, serde_json::to_vec(&value).expect("json")).expect("write");
    let err = coord_harness::issuer::Endpoint::bind(dir.path())
        .err()
        .expect("a non-loopback issuer is refused");
    assert!(
        matches!(err, coord_harness::issuer::IssuerError::NotLoopback(_)),
        "{err}"
    );
}

/// The configuration `coord-harness provision` wrote before a host list
/// existed, verbatim, with the one line task-43 added when a node began
/// to read the genesis only through the admin's key. `{root}`, `{node}`,
/// `{api}` and `{peer}` are the run directory, the node's directory and
/// its two loopback ports.
const LOOPBACK_CONFIG: &str = r#"# Written by `coord-harness provision`. A strict configuration: the
# daemon that reads it runs the same startup checks it runs anywhere.
config_version = 2
role = "voter-frontend-observer"
cluster_manifest = "{root}/genesis.json"
genesis_admin_key = "{root}/genesis-admin.pem"
cluster_endpoints = "{root}/endpoints.bin"
domain = "tuplesky-harness"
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
profile = "journaled-replay-v1"

[identity]
trust_bundle = "{node}/roots.pem"
node_certificate = "{node}/node.pem"
node_key = "{node}/node.key"
collector_certificate = "{node}/collector.pem"
collector_key = "{node}/collector.key"

[sts]
issuer = "https://sts.tuplesky.harness"
resource = "tuplesky-harness"
jwks = "{node}/sts-jwks.json"
trust_rule = "7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c"

[[grant]]
principal = "0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a"
namespace = "5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e"
"#;

/// Every file a three-voter loopback run directory held before a host
/// list existed, and nothing else.
const LOOPBACK_FILES: &[&str] = &[
    "caller.key",
    "caller.pem",
    "domain-ca.key",
    "edge-client-ca.pem",
    "edge-client.key",
    "edge-client.pem",
    "edge-foreign-ca.pem",
    "edge-foreign.key",
    "edge-foreign.pem",
    "edge-server-ca.pem",
    "edge-server.key",
    "edge-server.pem",
    "edge-unauthorized.key",
    "edge-unauthorized.pem",
    "endpoints.bin",
    "genesis-admin.pem",
    "genesis.json",
    "harness.json",
    "issuer-ca.pem",
    "issuer.key",
    "issuer.pem",
    "n1/collector.key",
    "n1/collector.pem",
    "n1/coordd.toml",
    "n1/node.key",
    "n1/node.pem",
    "n1/roots.pem",
    "n1/sts-jwks.json",
    "n2/collector.key",
    "n2/collector.pem",
    "n2/coordd.toml",
    "n2/node.key",
    "n2/node.pem",
    "n2/roots.pem",
    "n2/sts-jwks.json",
    "n3/collector.key",
    "n3/collector.pem",
    "n3/coordd.toml",
    "n3/node.key",
    "n3/node.pem",
    "n3/roots.pem",
    "n3/sts-jwks.json",
    "roots.pem",
    "sts-jwks.json",
    "sts-signing.key",
    "workload-assertion",
];

/// Provisioning without a host list writes what it always wrote
/// (task-d04), with one line added since: the journal profile, written
/// whichever it is once replay became the default (task-j06).
///
/// Keys and free ports are fresh on every run, so "byte for byte" is
/// byte for byte around them: the same files and no others, each node's
/// configuration exactly the text above, every address loopback, and
/// every certificate reachable at loopback and nowhere else. The
/// certification workflow, the benchmarks and every script that reads a
/// run directory depend on this staying put while the host list is
/// added beside it.
#[test]
fn provisioning_without_hosts_writes_what_it_always_wrote() {
    let (dir, out) = provisioned(3);
    let root = dir.path();

    let mut files = Vec::new();
    walk(root, root, &mut files);
    files.sort();
    assert_eq!(files, LOOPBACK_FILES);

    let catalog = catalog(&out.catalog);
    for (index, node) in out.voters.iter().enumerate() {
        let api = loopback_port(&node.api);
        let peer = loopback_port(&node.peer);
        let expected = LOOPBACK_CONFIG
            .replace("{root}", &root.display().to_string())
            .replace("{node}", &node.directory.display().to_string())
            .replace("{api}", &api.to_string())
            .replace("{peer}", &peer.to_string());
        assert_eq!(
            std::fs::read_to_string(&node.config).expect("config"),
            expected
        );
        assert_eq!(node.directory, root.join(format!("n{}", index + 1)));
        assert_eq!(
            catalog.endpoints[index].addresses,
            vec![node.peer.clone(), node.api.clone()]
        );
        for certificate in ["node.pem", "collector.pem"] {
            let names = sans(&node.directory.join(certificate));
            assert_eq!(names.len(), 3, "{names:?}");
            assert_eq!(names[..2], ["DNS:node.tuplesky.harness", "IP:127.0.0.1"]);
            assert!(names[2].starts_with("URI:tuplesky://cluster/"), "{names:?}");
        }
    }

    let issuer_port = loopback_port(&out.issuer.listen);
    assert_eq!(out.issuer.url, format!("https://127.0.0.1:{issuer_port}"));
    assert_eq!(
        sans(&out.issuer.certificate),
        ["DNS:sts.tuplesky.harness", "IP:127.0.0.1"]
    );
    let edge_port = loopback_port(&out.edge.listen);
    assert_eq!(out.edge.endpoint, format!("https://127.0.0.1:{edge_port}"));
    assert_eq!(
        sans(&out.edge.server_certificate),
        ["DNS:kine.tuplesky.harness", "IP:127.0.0.1"]
    );

    // The description has the fields it had, and no new ones but
    // `featureless_genesis`, which every description written since
    // task-d121's C5c carries: without it, one from before (whose genesis
    // named no feature) would read as alpha's; and `journal_profile`,
    // written whichever profile since replay became the default
    // (task-j06): one without it ran strict.
    let description: serde_json::Value =
        serde_json::from_slice(&std::fs::read(root.join("harness.json")).expect("read"))
            .expect("json");
    let keys = |value: &serde_json::Value| -> Vec<String> {
        let mut keys: Vec<String> = value.as_object().expect("object").keys().cloned().collect();
        keys.sort();
        keys
    };
    assert_eq!(
        keys(&description),
        [
            "authority_key",
            "caller_certificate",
            "caller_key",
            "catalog",
            "cluster",
            "domain",
            "edge",
            "featureless_genesis",
            "issuer",
            "issuer_claim",
            "journal_profile",
            "manifest",
            "namespace",
            "principal",
            "resource",
            "server_name",
            "trust_bundle",
            "trust_rule",
            "voters"
        ]
    );
    assert_eq!(
        keys(&description["voters"][0]),
        ["api", "config", "directory", "node", "peer"]
    );
    assert_eq!(
        keys(&description["issuer"]),
        [
            "assertion",
            "ca",
            "certificate",
            "key",
            "listen",
            "signing_key",
            "url"
        ]
    );
    assert_eq!(keys(&description["edge"]).len(), 15);
}

/// A host list puts every voter where it says: the catalog lists the
/// given addresses, each configuration listens on the given fixed ports,
/// and each node's certificates are valid for its host rather than for
/// loopback (task-d04).
///
/// A peer verifies the certificate it is shown against the host part of
/// the catalog address it dialled, so a node placed at `127.0.0.3` with
/// a certificate for `127.0.0.1` is refused by every peer -- and that
/// looks like a network fault. A DNS name is carried as a name and
/// listened for on the unspecified address, because a strict
/// configuration's listener is an address and not a name.
#[test]
fn a_host_list_places_every_voter_where_it_says() {
    let dir = tempfile::tempdir().expect("a run directory");
    let root = dir.path();
    let hosts = parse_hosts(
        "n1=127.0.0.2:7101:7102, n2=127.0.0.3:7101:7102, n3=n3.tuplesky.test:7101:7102",
    )
    .expect("a host list");
    let out = provision(&Plan {
        hosts,
        edge_host: Some("edge.tuplesky.test".into()),
        issuer_listen: Some(Address::parse("192.0.2.10:8443").expect("an address")),
        ..Plan::loopback(root.to_path_buf(), 3, 7379)
    })
    .expect("provisioned");

    let placed = ["127.0.0.2", "127.0.0.3", "n3.tuplesky.test"];
    let listens = ["127.0.0.2", "127.0.0.3", "0.0.0.0"];
    let reached = ["IP:127.0.0.2", "IP:127.0.0.3", "DNS:n3.tuplesky.test"];
    let catalog = catalog(&out.catalog);
    for (index, node) in out.voters.iter().enumerate() {
        assert_eq!(node.api, format!("{}:7101", placed[index]));
        assert_eq!(node.peer, format!("{}:7102", placed[index]));
        assert_eq!(
            catalog.endpoints[index].addresses,
            vec![node.peer.clone(), node.api.clone()]
        );
        let config = std::fs::read_to_string(&node.config).expect("config");
        assert!(config.contains(&format!("api_quic = \"{}:7101\"\n", listens[index])));
        assert!(config.contains(&format!("peer_quic = \"{}:7102\"\n", listens[index])));
        for certificate in ["node.pem", "collector.pem"] {
            let names = sans(&node.directory.join(certificate));
            assert_eq!(names.len(), 3, "{names:?}");
            assert_eq!(names[..2], ["DNS:node.tuplesky.harness", reached[index]]);
            assert!(names[2].starts_with("URI:tuplesky://cluster/"), "{names:?}");
        }
    }

    assert_eq!(out.issuer.listen, "192.0.2.10:8443");
    assert_eq!(out.issuer.url, "https://192.0.2.10:8443");
    assert_eq!(
        sans(&out.issuer.certificate),
        ["DNS:sts.tuplesky.harness", "IP:192.0.2.10"]
    );
    assert_eq!(out.edge.listen, "0.0.0.0:7379");
    assert_eq!(out.edge.endpoint, "https://edge.tuplesky.test:7379");
    assert_eq!(
        sans(&out.edge.server_certificate),
        ["DNS:kine.tuplesky.harness", "DNS:edge.tuplesky.test"]
    );
}

/// Each `nN/` of a placed domain is a bundle: its configuration names
/// only files inside it, relative to it, and it runs wherever it is
/// copied (task-d04).
///
/// The node reads its own copy of the genesis and the catalog, so the
/// copy has to be the same bytes the run directory's are and the genesis
/// has to commit the key the bundle's certificate holds. `coordd` opens a
/// relative path against its working directory, which is why the harness
/// starts a bundle from inside it and the runbook says to.
#[test]
fn every_placed_node_is_a_bundle_that_runs_wherever_it_is_copied() {
    use x509_parser::prelude::FromDer;

    let dir = tempfile::tempdir().expect("a run directory");
    let run = dir.path().join("run");
    let out = provision(&Plan {
        hosts: parse_hosts("n1=10.0.0.1:7101:7102,n2=10.0.0.2:7101:7102,n3=10.0.0.3:7101:7102")
            .expect("a host list"),
        ..Plan::loopback(run.clone(), 3, 0)
    })
    .expect("provisioned");

    let manifest = std::fs::read(&out.manifest).expect("genesis");
    let committed = serde_json::to_value(
        coord_harness::domain::verified_genesis(&out.manifest).expect("a signed manifest"),
    )
    .expect("json");
    for (index, node) in out.voters.iter().enumerate() {
        // Somewhere else entirely, as another host would have it.
        let bundle = dir.path().join(format!("elsewhere-{index}"));
        std::fs::create_dir_all(&bundle).expect("bundle");
        for entry in std::fs::read_dir(&node.directory).expect("read") {
            let entry = entry.expect("entry");
            std::fs::copy(entry.path(), bundle.join(entry.file_name())).expect("copy");
        }
        let config = std::fs::read_to_string(bundle.join("coordd.toml")).expect("config");
        assert!(config.contains(coord_harness::domain::BUNDLE_NOTE));
        assert!(config.contains("state_directory = \".\"\n"));
        for line in config.lines() {
            let Some((name, value)) = line.split_once(" = \"") else {
                continue;
            };
            let value = value.trim_end_matches('"');
            if !value.contains('.') || value.contains("://") || value.contains(':') {
                continue;
            }
            assert!(
                !value.starts_with('/'),
                "{name} names an absolute path: {value}"
            );
            if value != "." {
                assert!(
                    bundle.join(value).is_file(),
                    "{name} = {value} is not in the bundle"
                );
            }
        }
        assert_eq!(
            std::fs::read(bundle.join("genesis.json")).expect("genesis"),
            manifest
        );
        // The key it is verified against travels with it.
        assert_eq!(
            coord_harness::domain::verified_genesis(&bundle.join("genesis.json"))
                .expect("the bundle's own copy verifies"),
            coord_harness::domain::verified_genesis(&out.manifest).expect("verifies")
        );
        assert_eq!(
            std::fs::read(bundle.join("endpoints.bin")).expect("catalog"),
            std::fs::read(&out.catalog).expect("catalog")
        );
        let der = decode_pem(&std::fs::read_to_string(bundle.join("node.pem")).expect("pem"));
        let (_, certificate) =
            x509_parser::certificate::X509Certificate::from_der(&der).expect("a certificate");
        assert_eq!(
            committed["voters"][index]["public_key"].as_str(),
            Some(coord_sts::keys::b64url(certificate.public_key().raw).as_str()),
            "voter {} is committed under a key its bundle does not hold",
            index + 1
        );
    }
}

/// A host list names voters one to N once each, on ports no two
/// listeners share, at hosts a certificate can name -- or it is refused
/// before anything is written.
#[test]
fn a_host_list_that_does_not_place_every_voter_once_is_refused() {
    for (spec, why) in [
        ("n1=10.0.0.1:1:2,n3=10.0.0.3:1:2", "a gap"),
        ("n1=10.0.0.1:1:2,n1=10.0.0.2:1:2", "a voter twice"),
        ("n2=10.0.0.2:1:2", "no n1"),
        ("n1=10.0.0.1:1:1", "one port for both planes"),
        ("n1=10.0.0.1:1:2,n2=10.0.0.1:2:3", "two voters on one port"),
        ("n1=10.0.0.1:0:2", "an ephemeral port"),
        ("n1=10.0.0.1:1", "a missing port"),
        ("n1=bad_host!:1:2", "a host no certificate can name"),
        ("x1=10.0.0.1:1:2", "a voter name"),
        ("n1=fd00::1:7101:7102", "an IPv6 host without brackets"),
        ("", "nothing"),
    ] {
        assert!(parse_hosts(spec).is_err(), "{why} was accepted: {spec}");
    }
    assert!(Address::parse("fd00::1:7443").is_err(), "unbracketed IPv6");
    assert_eq!(
        Address::parse("[fd00::1]:7443").expect("bracketed"),
        Address {
            host: "fd00::1".into(),
            port: 7443
        }
    );

    // Two voters may share a port on different hosts, which is what a
    // deployment does, and an IPv6 host is written in brackets.
    let hosts = parse_hosts("n2=[fd00::2]:7101:7102,n1=[fd00::1]:7101:7102").expect("accepted");
    assert_eq!(hosts[0].node, 1);
    assert_eq!(hosts[0].host, "fd00::1");

    let dir = tempfile::tempdir().expect("a run directory");
    let out = provision(&Plan {
        hosts: hosts.clone(),
        ..Plan::loopback(dir.path().to_path_buf(), 2, 0)
    })
    .expect("provisioned");
    assert_eq!(out.voters[0].api, "[fd00::1]:7101");
    let config = std::fs::read_to_string(&out.voters[0].config).expect("config");
    assert!(config.contains("api_quic = \"[fd00::1]:7101\"\n"));

    // A plan whose host list does not place every committed voter.
    let dir = tempfile::tempdir().expect("a run directory");
    assert!(
        provision(&Plan {
            hosts,
            ..Plan::loopback(dir.path().to_path_buf(), 3, 0)
        })
        .is_err(),
        "a committed voter no host runs was provisioned"
    );
}

/// The credential endpoint leaves loopback only for the host its
/// certificate was provisioned for, on its port (task-d04).
///
/// It signs on presentation of any assertion, so where it listens is the
/// whole of its containment. `--issuer-listen` at provisioning is the
/// opt-in, because that is when the certificate is issued; a bind asked
/// for afterwards is checked against the certificate, so editing the
/// description does not buy a network listener.
#[test]
fn the_issuer_leaves_loopback_only_for_the_host_it_was_provisioned_for() {
    use coord_harness::issuer::{Endpoint, IssuerError};

    let free = || {
        std::net::TcpListener::bind("0.0.0.0:0")
            .and_then(|l| l.local_addr())
            .expect("a free port")
            .port()
    };
    let refused = |dir: &Path, listen: &str| match Endpoint::bind_on(
        dir,
        Some(listen.parse().expect("an address")),
    ) {
        Err(IssuerError::NotLoopback(_)) => true,
        Err(other) => panic!("{listen} was refused for another reason: {other}"),
        Ok(_) => false,
    };

    // Provisioned for a host this machine does not have, which is what
    // one-to-one NAT looks like from the inside.
    let port = free();
    let dir = tempfile::tempdir().expect("a run directory");
    provision(&Plan {
        issuer_listen: Some(Address {
            host: "192.0.2.10".into(),
            port,
        }),
        ..Plan::loopback(dir.path().to_path_buf(), 1, 0)
    })
    .expect("provisioned");
    let endpoint = Endpoint::bind_on(dir.path(), Some(format!("0.0.0.0:{port}").parse().unwrap()))
        .expect("the unspecified address on the provisioned port is permitted");
    drop(endpoint);
    assert!(refused(
        dir.path(),
        &format!("0.0.0.0:{}", port.wrapping_add(1).max(1))
    ));
    assert!(refused(dir.path(), &format!("192.0.2.11:{port}")));
    // Loopback is always permitted.
    assert!(!refused(dir.path(), "127.0.0.1:0"));

    // A loopback domain does not leave loopback, whatever is asked...
    let (dir, out) = provisioned(1);
    let port = loopback_port(&out.issuer.listen);
    assert!(refused(dir.path(), &format!("0.0.0.0:{port}")));
    // ...and pointing its description somewhere else does not change
    // what its certificate names.
    let description = dir.path().join("harness.json");
    let mut value: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&description).expect("read")).expect("json");
    value["issuer"]["url"] = serde_json::json!(format!("https://192.0.2.10:{port}"));
    std::fs::write(&description, serde_json::to_vec(&value).expect("json")).expect("write");
    assert!(refused(dir.path(), &format!("0.0.0.0:{port}")));
    // Nor does pointing it at the issuer's own name, which the loopback
    // certificate does carry, as every issuer certificate does.
    value["issuer"]["url"] = serde_json::json!(format!(
        "https://{}:{port}",
        coord_harness::domain::ISSUER_NAME.to_ascii_uppercase()
    ));
    std::fs::write(&description, serde_json::to_vec(&value).expect("json")).expect("write");
    assert!(refused(dir.path(), &format!("0.0.0.0:{port}")));

    // And that name is refused as a place to provision the endpoint at.
    let dir = tempfile::tempdir().expect("a run directory");
    let error = provision(&Plan {
        issuer_listen: Some(Address {
            host: coord_harness::domain::ISSUER_NAME.into(),
            port: free(),
        }),
        ..Plan::loopback(dir.path().to_path_buf(), 1, 0)
    })
    .expect_err("the issuer's own name is not a host");
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput, "{error}");
    // Nor is a name that only ever means the machine it is resolved on,
    // which would otherwise be a DNS name bound at the wildcard.
    for host in ["localhost", "Issuer.LOCALHOST."] {
        let dir = tempfile::tempdir().expect("a run directory");
        let error = provision(&Plan {
            issuer_listen: Some(Address {
                host: host.into(),
                port: free(),
            }),
            ..Plan::loopback(dir.path().to_path_buf(), 1, 0)
        })
        .expect_err("a loopback name is not a host other machines reach");
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput, "{error}");
    }

    // Provisioned for a DNS name, the wildcard on its port is permitted,
    // and a description naming any other host is not: the certificate
    // names exactly one, and the URL has to be it.
    let port = free();
    let dir = tempfile::tempdir().expect("a run directory");
    provision(&Plan {
        issuer_listen: Some(Address {
            host: "issuer.example".into(),
            port,
        }),
        ..Plan::loopback(dir.path().to_path_buf(), 1, 0)
    })
    .expect("provisioned");
    drop(
        Endpoint::bind_on(dir.path(), Some(format!("0.0.0.0:{port}").parse().unwrap()))
            .expect("the unspecified address on the provisioned port is permitted"),
    );
    let description = dir.path().join("harness.json");
    let mut value: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&description).expect("read")).expect("json");
    for host in ["localhost", "other.example", "192.0.2.10"] {
        value["issuer"]["url"] = serde_json::json!(format!("https://{host}:{port}"));
        std::fs::write(&description, serde_json::to_vec(&value).expect("json")).expect("write");
        assert!(refused(dir.path(), &format!("0.0.0.0:{port}")), "{host}");
    }
}

fn walk(root: &Path, dir: &Path, out: &mut Vec<String>) {
    for entry in std::fs::read_dir(dir).expect("read") {
        let path = entry.expect("entry").path();
        if path.is_dir() {
            walk(root, &path, out);
        } else {
            out.push(
                path.strip_prefix(root)
                    .expect("inside")
                    .display()
                    .to_string(),
            );
        }
    }
}

/// The port of a `127.0.0.1:port` address, which it has to be.
fn loopback_port(address: &str) -> u16 {
    address
        .strip_prefix("127.0.0.1:")
        .and_then(|port| port.parse().ok())
        .unwrap_or_else(|| panic!("{address} is not a loopback address"))
}

fn catalog(path: &Path) -> coord_types::config_v1::EndpointCatalogV1 {
    postcard::from_bytes(&std::fs::read(path).expect("catalog")).expect("a catalog")
}

/// A certificate's subject alternative names, in order, as `DNS:`,
/// `IP:` or `URI:` strings.
fn sans(path: &Path) -> Vec<String> {
    use x509_parser::extensions::GeneralName;
    use x509_parser::prelude::FromDer;

    let der = decode_pem(&std::fs::read_to_string(path).expect("pem"));
    let (_, certificate) =
        x509_parser::certificate::X509Certificate::from_der(&der).expect("a certificate");
    let names = certificate
        .subject_alternative_name()
        .expect("well formed")
        .expect("present");
    names
        .value
        .general_names
        .iter()
        .map(|name| match name {
            GeneralName::DNSName(dns) => format!("DNS:{dns}"),
            GeneralName::URI(uri) => format!("URI:{uri}"),
            GeneralName::IPAddress(bytes) => match bytes.len() {
                4 => format!(
                    "IP:{}",
                    std::net::Ipv4Addr::from(<[u8; 4]>::try_from(*bytes).expect("four"))
                ),
                16 => format!(
                    "IP:{}",
                    std::net::Ipv6Addr::from(<[u8; 16]>::try_from(*bytes).expect("sixteen"))
                ),
                _ => "IP:?".into(),
            },
            other => format!("{other:?}"),
        })
        .collect()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn parse_id(text: &str) -> Option<[u8; 16]> {
    let mut out = [0u8; 16];
    for (i, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(text.get(i * 2..i * 2 + 2)?, 16).ok()?;
    }
    Some(out)
}

fn b64url_decode(text: &str) -> Option<Vec<u8>> {
    const A: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut bits = 0u32;
    let mut have = 0u32;
    let mut out = Vec::new();
    for byte in text.trim().bytes() {
        let value = A.iter().position(|c| *c == byte)? as u32;
        bits = (bits << 6) | value;
        have += 6;
        if have >= 8 {
            have -= 8;
            out.push((bits >> have) as u8);
        }
    }
    Some(out)
}

fn decode_pem(pem: &str) -> Vec<u8> {
    const A: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let body: String = pem
        .lines()
        .filter(|line| !line.starts_with("-----"))
        .collect();
    let mut bits = 0u32;
    let mut have = 0u32;
    let mut out = Vec::new();
    for byte in body.bytes() {
        if byte == b'=' {
            break;
        }
        let Some(value) = A.iter().position(|c| *c == byte) else {
            continue;
        };
        bits = (bits << 6) | value as u32;
        have += 6;
        if have >= 8 {
            have -= 8;
            out.push((bits >> have) as u8);
        }
    }
    out
}

/// task-j06: the journal profile is part of what is provisioned. Either
/// profile is written into every voter's `[journal]`, the default
/// (replay) included, with replay's cadence where given, and the
/// description records the profile so a run is labelled by what it ran. A cadence without the replay profile, and a cadence of zero,
/// are refused before anything is written.
#[test]
fn the_journal_profile_is_written_into_every_voter_and_recorded() {
    use coord_harness::domain::{ExecutionRecords, JournalPlan, JournalProfile};
    let journal_section = |config: &std::path::Path| {
        let text = std::fs::read_to_string(config).expect("config");
        let start = text.find("[journal]\n").expect("a journal section");
        let rest = &text[start..];
        let end = rest[1..].find("\n[").map_or(rest.len(), |i| i + 1);
        rest[..end].to_owned()
    };

    let dir = tempfile::tempdir().expect("a run directory");
    let out = provision(&Plan::loopback(dir.path().to_path_buf(), 3, 0)).expect("provisioned");
    // The default is the daemon's, replay, and is written all the same.
    assert_eq!(out.journal_profile, JournalProfile::Replay);
    for node in &out.voters {
        assert_eq!(
            journal_section(&node.config),
            "[journal]\nroot = \"journal\"\nshards = 1\nprofile = \"journaled-replay-v1\"\n"
        );
    }

    let dir = tempfile::tempdir().expect("a run directory");
    let out = provision(&Plan {
        journal: JournalPlan {
            profile: JournalProfile::Strict,
            ..JournalPlan::default()
        },
        ..Plan::loopback(dir.path().to_path_buf(), 3, 0)
    })
    .expect("provisioned");
    assert_eq!(out.journal_profile, JournalProfile::Strict);
    for node in &out.voters {
        assert_eq!(
            journal_section(&node.config),
            "[journal]\nroot = \"journal\"\nshards = 1\nprofile = \"journaled-strict-v1\"\n"
        );
    }

    let dir = tempfile::tempdir().expect("a run directory");
    let out = provision(&Plan {
        journal: JournalPlan {
            profile: JournalProfile::Replay,
            projection_durable_commits: Some(32),
            projection_durable_records: None,
            projection_durable_ms: Some(50),
            projection_commit_records: Some(16),
            projection_commit_ms: None,
            execution_records: Some(ExecutionRecords::Facts),
        },
        ..Plan::loopback(dir.path().to_path_buf(), 3, 0)
    })
    .expect("provisioned");
    assert_eq!(out.journal_profile, JournalProfile::Replay);
    assert_eq!(
        Provisioned::read(dir.path())
            .expect("the description")
            .journal_profile,
        JournalProfile::Replay
    );
    for node in &out.voters {
        assert_eq!(
            journal_section(&node.config),
            "[journal]\nroot = \"journal\"\nshards = 1\nprofile = \"journaled-replay-v1\"\n\
             projection_durable_commits = 32\nprojection_durable_ms = 50\n\
             projection_commit_records = 16\nexecution_records = \"facts\"\n"
        );
    }

    for journal in [
        JournalPlan {
            profile: JournalProfile::Strict,
            projection_durable_ms: Some(50),
            ..JournalPlan::default()
        },
        JournalPlan {
            profile: JournalProfile::Strict,
            projection_commit_ms: Some(5),
            ..JournalPlan::default()
        },
        JournalPlan {
            profile: JournalProfile::Replay,
            projection_durable_records: Some(0),
            ..JournalPlan::default()
        },
    ] {
        let dir = tempfile::tempdir().expect("a run directory");
        let error = provision(&Plan {
            journal: journal.clone(),
            ..Plan::loopback(dir.path().to_path_buf(), 3, 0)
        })
        .expect_err("refused");
        assert_eq!(
            error.kind(),
            std::io::ErrorKind::InvalidInput,
            "{journal:?}"
        );
        assert!(!dir.path().join("harness.json").exists());
    }

    // Every description names its profile now. One written while strict
    // was the default named only a replay run, so one without the name
    // reads back strict.
    let description = |dir: &std::path::Path| -> serde_json::Value {
        serde_json::from_slice(&std::fs::read(dir.join("harness.json")).expect("read"))
            .expect("json")
    };
    let replayed = out.voters[0]
        .directory
        .parent()
        .expect("the run directory")
        .to_path_buf();
    assert_eq!(description(&replayed)["journal_profile"], "replay");
    let dir = tempfile::tempdir().expect("a run directory");
    provision(&Plan::loopback(dir.path().to_path_buf(), 1, 0)).expect("provisioned");
    assert_eq!(description(dir.path())["journal_profile"], "replay");
    let mut older = description(dir.path());
    older
        .as_object_mut()
        .expect("an object")
        .remove("journal_profile");
    std::fs::write(
        dir.path().join("harness.json"),
        serde_json::to_vec(&older).expect("json"),
    )
    .expect("write");
    assert_eq!(
        Provisioned::read(dir.path())
            .expect("the description")
            .journal_profile,
        JournalProfile::Strict
    );
}

/// `coord-harness provision` takes the profile from `--journal-profile`,
/// and without it from `COORD_HARNESS_JOURNAL_PROFILE` -- the route a
/// driver that runs the harness from its own environment (Jepsen's control
/// node) has -- with the flag winning, and a value that names no profile
/// refused rather than read as strict.
#[test]
fn the_binary_takes_the_profile_from_its_flag_or_its_environment() {
    let binary = env!("CARGO_BIN_EXE_coord-harness");
    let run = |args: &[&str], env: &[(&str, &str)]| {
        let dir = tempfile::tempdir().expect("a run directory");
        let mut command = std::process::Command::new(binary);
        command
            .arg("provision")
            .arg("--dir")
            .arg(dir.path())
            .arg("--voters")
            .arg("3")
            .args(args);
        for name in [
            "COORD_HARNESS_JOURNAL_PROFILE",
            "COORD_HARNESS_PROJECTION_DURABLE_COMMITS",
            "COORD_HARNESS_PROJECTION_DURABLE_RECORDS",
            "COORD_HARNESS_PROJECTION_DURABLE_MS",
            "COORD_HARNESS_CHECKPOINT_AFTER_RECORDS",
        ] {
            command.env_remove(name);
        }
        command.envs(env.iter().copied());
        let output = command.output().expect("ran");
        let config = std::fs::read_to_string(dir.path().join("n1/coordd.toml")).ok();
        (output.status.success(), config)
    };
    let replay = "profile = \"journaled-replay-v1\"";
    let strict = "profile = \"journaled-strict-v1\"";

    let (ok, config) = run(&[], &[]);
    assert!(ok);
    assert!(
        config.expect("config").contains(replay),
        "the default is replay"
    );

    let (ok, config) = run(&[], &[("COORD_HARNESS_JOURNAL_PROFILE", "strict")]);
    assert!(ok);
    assert!(config.expect("config").contains(strict));

    let (ok, config) = run(&["--journal-profile", "replay"], &[]);
    assert!(ok);
    assert!(config.expect("config").contains(replay));

    let (ok, config) = run(
        &[],
        &[
            ("COORD_HARNESS_JOURNAL_PROFILE", "replay"),
            ("COORD_HARNESS_PROJECTION_DURABLE_MS", "25"),
        ],
    );
    assert!(ok);
    let config = config.expect("config");
    assert!(config.contains(replay));
    assert!(config.contains("projection_durable_ms = 25\n"));

    let (ok, config) = run(
        &["--journal-profile", "strict"],
        &[("COORD_HARNESS_JOURNAL_PROFILE", "replay")],
    );
    assert!(ok);
    assert!(config.expect("config").contains(strict));

    // A cadence variable that does not parse is refused, flag or not.
    let (ok, config) = run(
        &["--journal-profile", "replay"],
        &[("COORD_HARNESS_PROJECTION_DURABLE_MS", "soon")],
    );
    assert!(!ok, "a cadence that does not parse was accepted");
    assert!(config.is_none());
    let (ok, config) = run(&[], &[("COORD_HARNESS_JOURNAL_PROFILE", "fast")]);
    assert!(!ok, "a profile that names nothing was accepted");
    assert!(config.is_none());
    // Nor is one that is not text at all read as strict.
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        let dir = tempfile::tempdir().expect("a run directory");
        let output = std::process::Command::new(binary)
            .arg("provision")
            .arg("--dir")
            .arg(dir.path())
            .arg("--voters")
            .arg("3")
            .env(
                "COORD_HARNESS_JOURNAL_PROFILE",
                std::ffi::OsStr::from_bytes(b"repl\xffay"),
            )
            .output()
            .expect("ran");
        assert!(
            !output.status.success(),
            "a profile that is not text was accepted"
        );
        assert!(!dir.path().join("n1/coordd.toml").exists());
    }
}

/// task-d55: how far each voter's journal runs past its last local
/// checkpoint is part of what is provisioned. Without it nothing is
/// written and the daemon's default stands; with it every voter gets a
/// `[limits]` carrying it, and the description records it. The binary
/// takes it from `--checkpoint-after-records` or, as Jepsen's control
/// node passes it, from `COORD_HARNESS_CHECKPOINT_AFTER_RECORDS`, and
/// refuses a variable that does not parse.
#[test]
fn the_checkpoint_interval_is_written_into_every_voter_and_recorded() {
    let dir = tempfile::tempdir().expect("a run directory");
    let out = provision(&Plan::loopback(dir.path().to_path_buf(), 3, 0)).expect("provisioned");
    assert_eq!(out.checkpoint_after_records, None);
    for node in &out.voters {
        let config = std::fs::read_to_string(&node.config).expect("config");
        assert!(!config.contains("[limits]"), "{config}");
    }
    let description: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dir.path().join("harness.json")).expect("read"))
            .expect("json");
    assert!(description.get("checkpoint_after_records").is_none());

    for n in [0, 65_536] {
        let dir = tempfile::tempdir().expect("a run directory");
        let out = provision(&Plan {
            checkpoint_after_records: Some(n),
            ..Plan::loopback(dir.path().to_path_buf(), 3, 0)
        })
        .expect("provisioned");
        for node in &out.voters {
            let config = std::fs::read_to_string(&node.config).expect("config");
            let limits = &config[config.find("\n[limits]\n").expect("a limits section")..];
            assert!(
                limits.contains(&format!("\ncheckpoint_after_records = {n}\n")),
                "{limits}"
            );
        }
        assert_eq!(
            Provisioned::read(dir.path())
                .expect("the description")
                .checkpoint_after_records,
            Some(n)
        );
    }

    let binary = env!("CARGO_BIN_EXE_coord-harness");
    let run = |args: &[&str], env: &[(&str, &str)]| {
        let dir = tempfile::tempdir().expect("a run directory");
        let output = std::process::Command::new(binary)
            .arg("provision")
            .arg("--dir")
            .arg(dir.path())
            .arg("--voters")
            .arg("3")
            .args(args)
            .env_remove("COORD_HARNESS_CHECKPOINT_AFTER_RECORDS")
            .envs(env.iter().copied())
            .output()
            .expect("ran");
        let config = std::fs::read_to_string(dir.path().join("n1/coordd.toml")).ok();
        (output.status.success(), config)
    };
    let (ok, config) = run(&["--checkpoint-after-records", "65536"], &[]);
    assert!(ok);
    assert!(
        config
            .expect("config")
            .contains("checkpoint_after_records = 65536\n")
    );
    let (ok, config) = run(&[], &[("COORD_HARNESS_CHECKPOINT_AFTER_RECORDS", "0")]);
    assert!(ok);
    assert!(
        config
            .expect("config")
            .contains("checkpoint_after_records = 0\n")
    );
    let (ok, config) = run(
        &["--checkpoint-after-records", "8192"],
        &[("COORD_HARNESS_CHECKPOINT_AFTER_RECORDS", "0")],
    );
    assert!(ok);
    assert!(
        config
            .expect("config")
            .contains("checkpoint_after_records = 8192\n")
    );
    let (ok, config) = run(&[], &[("COORD_HARNESS_CHECKPOINT_AFTER_RECORDS", "")]);
    assert!(ok);
    assert!(!config.expect("config").contains("[limits]"));
    let (ok, config) = run(&[], &[("COORD_HARNESS_CHECKPOINT_AFTER_RECORDS", "often")]);
    assert!(!ok, "an interval that does not parse was accepted");
    assert!(config.is_none());
}

/// task-d26: the admission rate each voter's frontend holds to is part of
/// what is provisioned, so a run can say what it ran and a throughput run
/// can lift it out of the way. Without it nothing is written and the
/// daemon's 1,000 a second stands; with it every voter's `[limits]`
/// carries it beside any checkpoint interval, and the description
/// records it. The binary takes it from `--max-admitted-per-second` or
/// `COORD_HARNESS_MAX_ADMITTED_PER_SECOND`, and refuses zero, which the
/// daemon would refuse at start.
#[test]
fn the_admission_rate_is_written_into_every_voter_and_recorded() {
    let dir = tempfile::tempdir().expect("a run directory");
    let out = provision(&Plan {
        max_admitted_per_second: Some(100_000),
        ..Plan::loopback(dir.path().to_path_buf(), 3, 0)
    })
    .expect("provisioned");
    for node in &out.voters {
        let config = std::fs::read_to_string(&node.config).expect("config");
        let limits = &config[config.find("\n[limits]\n").expect("a limits section")..];
        assert!(
            limits.contains("\nmax_admitted_per_second = 100000\n"),
            "{limits}"
        );
        assert!(!limits.contains("checkpoint_after_records"), "{limits}");
    }
    assert_eq!(
        Provisioned::read(dir.path())
            .expect("the description")
            .max_admitted_per_second,
        Some(100_000)
    );

    let binary = env!("CARGO_BIN_EXE_coord-harness");
    let run = |args: &[&str], env: &[(&str, &str)]| {
        let dir = tempfile::tempdir().expect("a run directory");
        let output = std::process::Command::new(binary)
            .arg("provision")
            .arg("--dir")
            .arg(dir.path())
            .arg("--voters")
            .arg("3")
            .args(args)
            .env_remove("COORD_HARNESS_CHECKPOINT_AFTER_RECORDS")
            .env_remove("COORD_HARNESS_MAX_ADMITTED_PER_SECOND")
            .envs(env.iter().copied())
            .output()
            .expect("ran");
        let config = std::fs::read_to_string(dir.path().join("n1/coordd.toml")).ok();
        (output.status.success(), config)
    };
    let (ok, config) = run(
        &["--max-admitted-per-second", "1000"],
        &[("COORD_HARNESS_CHECKPOINT_AFTER_RECORDS", "65536")],
    );
    assert!(ok);
    let config = config.expect("config");
    assert!(
        config.contains("checkpoint_after_records = 65536\n"),
        "{config}"
    );
    assert!(
        config.contains("max_admitted_per_second = 1000\n"),
        "{config}"
    );
    let (ok, config) = run(&[], &[("COORD_HARNESS_MAX_ADMITTED_PER_SECOND", "100000")]);
    assert!(ok);
    assert!(
        config
            .expect("config")
            .contains("max_admitted_per_second = 100000\n")
    );
    let (ok, config) = run(&[], &[("COORD_HARNESS_MAX_ADMITTED_PER_SECOND", "")]);
    assert!(ok);
    assert!(!config.expect("config").contains("[limits]"));
    for zero in [&["--max-admitted-per-second", "0"][..], &[]] {
        let env: &[(&str, &str)] = if zero.is_empty() {
            &[("COORD_HARNESS_MAX_ADMITTED_PER_SECOND", "0")]
        } else {
            &[]
        };
        let (ok, config) = run(zero, env);
        assert!(!ok, "a rate of zero was accepted");
        assert!(config.is_none());
    }
}

/// The worker count is part of what is provisioned, so a reading of voters
/// that share a host can set it and say so. Without it nothing is written
/// and the daemon's default stands. Zero is a count: the main thread alone.
#[test]
fn the_worker_count_is_written_into_every_voter_and_recorded() {
    let dir = tempfile::tempdir().expect("a run directory");
    let out = provision(&Plan {
        max_admitted_per_second: Some(100_000),
        worker_threads: Some(0),
        ..Plan::loopback(dir.path().to_path_buf(), 3, 0)
    })
    .expect("provisioned");
    for node in &out.voters {
        let config = std::fs::read_to_string(&node.config).expect("config");
        assert!(
            config.contains("\n[runtime]\nworker_threads = 0\n"),
            "{config}"
        );
    }
    assert_eq!(
        Provisioned::read(dir.path())
            .expect("the description")
            .worker_threads,
        Some(0)
    );

    let run = |args: &[&str], env: &[(&str, &str)]| {
        let dir = tempfile::tempdir().expect("a run directory");
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_coord-harness"))
            .args(["provision", "--voters", "3", "--dir"])
            .arg(dir.path())
            .args(args)
            .env_remove("COORD_HARNESS_WORKER_THREADS")
            .envs(env.iter().copied())
            .output()
            .expect("ran");
        assert!(output.status.success());
        std::fs::read_to_string(dir.path().join("n1/coordd.toml")).expect("config")
    };
    assert!(run(&["--worker-threads", "1"], &[]).contains("worker_threads = 1\n"));
    assert!(run(&[], &[("COORD_HARNESS_WORKER_THREADS", "0")]).contains("worker_threads = 0\n"));
    assert!(!run(&[], &[]).contains("[runtime]"));
}

/// task-d127: the projection's page cache is part of what is provisioned,
/// so a pair can set it on one side. Without it nothing is written and
/// the daemon's default stands; with it every voter's `[state]` carries it,
/// and the description records it. The binary takes it from
/// `--state-cache-bytes` or `COORD_HARNESS_STATE_CACHE_BYTES`; the
/// binary and `provision` itself both refuse zero.
#[test]
fn the_projection_cache_is_written_into_every_voter_and_recorded() {
    let dir = tempfile::tempdir().expect("a run directory");
    let out = provision(&Plan {
        state_cache_bytes: Some(16 << 20),
        ..Plan::loopback(dir.path().to_path_buf(), 3, 0)
    })
    .expect("provisioned");
    for node in &out.voters {
        let config = std::fs::read_to_string(&node.config).expect("config");
        let state = &config[config.find("\n[state]\n").expect("a state section")..];
        let state = &state[..state[1..].find("\n[").expect("a next section") + 1];
        assert!(state.contains("\ncache_bytes = 16777216\n"), "{state}");
    }
    assert_eq!(
        Provisioned::read(dir.path())
            .expect("the description")
            .state_cache_bytes,
        Some(16 << 20)
    );
    let zero = tempfile::tempdir().expect("a run directory");
    let refused = provision(&Plan {
        state_cache_bytes: Some(0),
        ..Plan::loopback(zero.path().to_path_buf(), 3, 0)
    })
    .expect_err("a plan with a cache of zero was provisioned");
    assert_eq!(refused.kind(), std::io::ErrorKind::InvalidInput);
    assert!(
        std::fs::read_dir(zero.path())
            .expect("the directory")
            .next()
            .is_none(),
        "a refused plan wrote into its directory"
    );

    let binary = env!("CARGO_BIN_EXE_coord-harness");
    let run = |args: &[&str], env: &[(&str, &str)]| {
        let dir = tempfile::tempdir().expect("a run directory");
        let output = std::process::Command::new(binary)
            .arg("provision")
            .arg("--dir")
            .arg(dir.path())
            .arg("--voters")
            .arg("3")
            .args(args)
            .env_remove("COORD_HARNESS_STATE_CACHE_BYTES")
            .envs(env.iter().copied())
            .output()
            .expect("ran");
        let config = std::fs::read_to_string(dir.path().join("n1/coordd.toml")).ok();
        (output.status.success(), config)
    };
    let (ok, config) = run(&["--state-cache-bytes", "33554432"], &[]);
    assert!(ok);
    assert!(config.expect("config").contains("cache_bytes = 33554432\n"));
    let (ok, config) = run(&[], &[("COORD_HARNESS_STATE_CACHE_BYTES", "8388608")]);
    assert!(ok);
    assert!(config.expect("config").contains("cache_bytes = 8388608\n"));
    let (ok, config) = run(&[], &[]);
    assert!(ok);
    assert!(!config.expect("config").contains("cache_bytes"));
    let (ok, config) = run(&[], &[("COORD_HARNESS_STATE_CACHE_BYTES", "0")]);
    assert!(!ok, "a cache of zero was accepted");
    assert!(config.is_none());
}

/// A domain provisioned to restore a backup is a cluster of its own, whose
/// genesis names the backup and the cluster it came from, and every voter
/// has the attestation that `coordd restore` asks for.
#[test]
fn a_domain_that_restores_a_backup_is_its_clusters_successor() {
    let dir = tempfile::tempdir().expect("dir");
    let backup = dir.path().join("backup");
    std::fs::create_dir_all(&backup).expect("dir");
    let (source, root) = ([0x11u8; 16], [0xabu8; 32]);
    std::fs::write(
        backup.join("backup.json"),
        serde_json::json!({ "source": source, "root": root, "taken_at": 1 }).to_string(),
    )
    .expect("write");
    let provisioned = provision(&Plan {
        restores: Some(backup),
        ..Plan::loopback(dir.path().join("successor"), 3, 0)
    })
    .expect("provisioned");

    assert_eq!(provisioned.cluster, "11111111111111111111111111111112");
    let genesis = coord_harness::domain::verified_genesis(&provisioned.manifest).expect("verified");
    let marker = genesis.restores.expect("names the backup");
    assert_eq!(marker.abandoned, "11".repeat(16));
    assert_eq!(marker.backup, "ab".repeat(32));
    for voter in &provisioned.voters {
        let fencing = voter.directory.join(coord_harness::domain::FENCING);
        let fencing: serde_json::Value =
            serde_json::from_slice(&std::fs::read(fencing).expect("read")).expect("json");
        assert_eq!(fencing["abandoned"], serde_json::json!(source));
        assert_eq!(fencing["backup"], serde_json::json!(root));
        assert_ne!(fencing["successor"], fencing["abandoned"]);
    }

    // A directory that isn't a backup provisions nothing.
    let empty = dir.path().join("empty");
    std::fs::create_dir_all(&empty).expect("dir");
    let refused = provision(&Plan {
        restores: Some(empty),
        ..Plan::loopback(dir.path().join("none"), 3, 0)
    });
    assert!(refused.is_err());
    assert!(!dir.path().join("none").exists());
}
