//! The self-contained encrypted transport (`secure`): replication end to end over a shared
//! cluster key, with no certificates.

mod support;

use replicated_rocksdb::secure::{ClusterKey, ClusterKeys};
use replicated_rocksdb::{CfSpec, ReadApi, Slave, SlaveConfig, SlaveState, UpstreamErrorKind};
use support::{Cluster, WAIT, assert_converged, wait_until};

fn keys(ks: &[&ClusterKey]) -> ClusterKeys {
    ClusterKeys::new(ks.iter().map(|k| (*k).clone()).collect()).unwrap()
}

/// A slave of `upstream` that talks over `secure`, serving downstream with `serve_secure`.
fn slave_cfg(
    c: &Cluster,
    name: &str,
    upstream: std::net::SocketAddr,
    secure: Option<ClusterKeys>,
    serve_secure: Option<ClusterKeys>,
) -> SlaveConfig {
    let (mut cfg, _) = c.slave_config(name, upstream);
    cfg.upstream.secure = secure;
    if let Some(s) = cfg.serve.as_mut() {
        s.secure = serve_secure;
    }
    cfg
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replication_runs_over_the_cluster_key_down_a_chain() {
    let c = Cluster::new();
    let k = ClusterKey::generate();
    let mut mc = c.master_config("a");
    mc.serve.as_mut().unwrap().secure = Some(keys(&[&k]));
    let m = replicated_rocksdb::Master::open(mc).await.unwrap();
    m.create_cf(CfSpec::new("c")).unwrap();
    m.put("c", b"before", b"1").unwrap();

    // B bootstraps from the master, C from B: every hop is encrypted with the same key.
    let b = Slave::open(slave_cfg(
        &c,
        "b",
        m.serve_addr().unwrap(),
        Some(keys(&[&k])),
        Some(keys(&[&k])),
    ))
    .await
    .unwrap();
    let cc = Slave::open(slave_cfg(
        &c,
        "c",
        b.serve_addr().unwrap(),
        Some(keys(&[&k])),
        None,
    ))
    .await
    .unwrap();
    m.put("c", b"after", b"2").unwrap();
    assert_converged(&m, &[("b", &b), ("c", &cc)]).await;
    assert_eq!(cc.get("c", b"before").unwrap().as_deref(), Some(&b"1"[..]));
    assert_eq!(cc.get("c", b"after").unwrap().as_deref(), Some(&b"2"[..]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slave_with_another_key_never_gets_data_and_says_why() {
    let c = Cluster::new();
    let k = ClusterKey::generate();
    let mut mc = c.master_config("a");
    mc.serve.as_mut().unwrap().secure = Some(keys(&[&k]));
    let m = replicated_rocksdb::Master::open(mc).await.unwrap();
    m.create_cf(CfSpec::new("c")).unwrap();
    m.put("c", b"secret", b"1").unwrap();

    let other = ClusterKey::generate();
    let b = Slave::open(slave_cfg(
        &c,
        "b",
        m.serve_addr().unwrap(),
        Some(keys(&[&other])),
        None,
    ))
    .await
    .unwrap();
    wait_until("the slave reports a transport-security failure", || {
        b.status().last_error_kind == Some(UpstreamErrorKind::Tls)
    })
    .await;
    assert!(
        b.status().last_error.unwrap().contains("cluster key"),
        "the message names the cause"
    );
    assert!(b.list_cfs().is_empty(), "no data reached it");
    // A plaintext slave is refused too, and does not mistake the server for a healthy one.
    let p = Slave::open(slave_cfg(&c, "p", m.serve_addr().unwrap(), None, None))
        .await
        .unwrap();
    wait_until("the plaintext slave reports a problem", || {
        p.status().last_error_kind.is_some()
    })
    .await;
    assert!(p.list_cfs().is_empty());
    assert!(!matches!(p.status().state, SlaveState::Streaming));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rotation_old_and_new_slaves_work_until_the_old_key_is_dropped() {
    let c = Cluster::new();
    let (old, new) = (ClusterKey::generate(), ClusterKey::generate());
    // Phase 1: the master serves [new, old]; one slave is still on old, one already on new.
    let mut mc = c.master_config("a");
    mc.serve.as_mut().unwrap().secure = Some(keys(&[&new, &old]));
    let m = replicated_rocksdb::Master::open(mc.clone()).await.unwrap();
    m.create_cf(CfSpec::new("c")).unwrap();
    m.put("c", b"k", b"1").unwrap();
    let on_old = Slave::open(slave_cfg(
        &c,
        "old",
        m.serve_addr().unwrap(),
        Some(keys(&[&old])),
        None,
    ))
    .await
    .unwrap();
    let on_new = Slave::open(slave_cfg(
        &c,
        "new",
        m.serve_addr().unwrap(),
        Some(keys(&[&new])),
        None,
    ))
    .await
    .unwrap();
    assert_converged(&m, &[("old", &on_old), ("new", &on_new)]).await;

    // Phase 2: the old key is dropped from the master (a restart on the same port).
    let port = m.serve_addr().unwrap().port();
    m.shutdown().await.unwrap();
    mc.serve.as_mut().unwrap().secure = Some(keys(&[&new]));
    mc.serve.as_mut().unwrap().port = port;
    let m = replicated_rocksdb::Master::open(mc).await.unwrap();
    m.put("c", b"k2", b"2").unwrap();
    // The slave on the new key goes on; the one still on the old key is cut off.
    on_new.wait_for_seq(m.last_seq(), WAIT).await.unwrap();
    wait_until("the old-key slave reports the failure", || {
        on_old.status().last_error_kind == Some(UpstreamErrorKind::Tls)
    })
    .await;
    assert!(on_old.last_seq() < m.last_seq());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn keys_rotate_on_running_nodes_without_a_restart() {
    let c = Cluster::new();
    let (old, new) = (ClusterKey::generate(), ClusterKey::generate());
    // The handles stay with the test: `set` on them changes the running nodes.
    let master_keys = keys(&[&old]);
    let slave_keys = keys(&[&old]);
    let mut mc = c.master_config("a");
    mc.serve.as_mut().unwrap().secure = Some(master_keys.clone());
    let m = replicated_rocksdb::Master::open(mc).await.unwrap();
    m.create_cf(CfSpec::new("c")).unwrap();
    m.put("c", b"k", b"1").unwrap();
    let s = Slave::open(slave_cfg(
        &c,
        "s",
        m.serve_addr().unwrap(),
        Some(slave_keys.clone()),
        None,
    ))
    .await
    .unwrap();
    assert_converged(&m, &[("s", &s)]).await;
    assert_eq!(slave_keys.last_used(), Some(old.fingerprint()));

    // 1. The master learns the new key first, next to the old one: nothing changes.
    master_keys.set(vec![new.clone(), old.clone()]).unwrap();
    m.put("c", b"k2", b"2").unwrap();
    s.wait_for_seq(m.last_seq(), WAIT).await.unwrap();

    // 2. The master drops the old key: the connection that used it ends, and the slave, which
    //    still holds only the old key, is refused and says which key it tried.
    master_keys.set(vec![new.clone()]).unwrap();
    wait_until("the slave is refused", || {
        s.status().last_error_kind == Some(UpstreamErrorKind::Tls)
    })
    .await;
    let reported = s.status().last_error.unwrap();
    assert!(reported.contains(&old.fingerprint()), "{reported}");
    m.put("c", b"k3", b"3").unwrap();

    // 3. The slave gets the new key, live, and catches up by itself.
    slave_keys.set(vec![new.clone(), old.clone()]).unwrap();
    s.wait_for_seq(m.last_seq(), WAIT).await.unwrap();
    assert_eq!(slave_keys.last_used(), Some(new.fingerprint()));
    assert_eq!(master_keys.last_used(), Some(new.fingerprint()));
    assert_converged(&m, &[("s", &s)]).await;
}
