mod common;

use std::sync::Arc;
use std::time::Duration;

use common::{T0, clock, config, log};
use replicated_rocksdb::{Batch, CfSpec, Error, IterMode, LogApi, Master, Op, ReadApi};

/// Every open of an existing database starts a new epoch (addendum §7): same `db_uuid`, the
/// next epoch number, starting at `last_seq + 1`, with a fresh nonce.
#[tokio::test]
async fn first_open_creates_identity_and_reopen_starts_a_new_epoch() {
    let dir = tempfile::tempdir().unwrap();
    let c = clock();
    let m = Master::open(config(dir.path(), &c)).await.unwrap();
    let id = m.identity();
    assert_eq!(id.epoch, 1);
    assert_eq!(
        m.epoch_history()
            .iter()
            .map(|e| (e.epoch, e.start_seq))
            .collect::<Vec<_>>(),
        vec![(1, 1)]
    );
    m.create_cf(CfSpec::new("users")).unwrap();
    m.put("users", b"k", b"v").unwrap();
    let first = m.epoch_history()[0];
    m.shutdown().await.unwrap();

    let m = Master::open(config(dir.path(), &c)).await.unwrap();
    assert_eq!(m.identity().db_uuid, id.db_uuid);
    assert_eq!(m.identity().epoch, 2);
    let history = m.epoch_history();
    assert_eq!(history[0], first, "the old record is kept as it was");
    assert_eq!((history[1].epoch, history[1].start_seq), (2, 3));
    assert_ne!(history[1].nonce, first.nonce);
    assert_eq!(m.last_seq(), 2);
    assert_eq!(m.get("users", b"k").unwrap().unwrap(), b"v");
    assert_eq!(m.put("users", b"k2", b"v").unwrap(), 3);
    assert_eq!(log(&m).last().unwrap().epoch, 2);
    m.shutdown().await.unwrap();
    // An open without writes still starts an epoch (empty epochs share their start seq).
    Master::open(config(dir.path(), &c))
        .await
        .unwrap()
        .shutdown()
        .await
        .unwrap();
    let m = Master::open(config(dir.path(), &c)).await.unwrap();
    assert_eq!(
        m.epoch_history()
            .iter()
            .map(|e| (e.epoch, e.start_seq))
            .collect::<Vec<_>>(),
        vec![(1, 1), (2, 3), (3, 4), (4, 4)]
    );
}

#[tokio::test]
async fn every_write_is_one_logged_entry() {
    let dir = tempfile::tempdir().unwrap();
    let c = clock();
    let m = Master::open(config(dir.path(), &c)).await.unwrap();
    assert_eq!(m.create_cf(CfSpec::new("c")).unwrap(), 1);
    assert_eq!(m.put("c", b"a", b"1").unwrap(), 2);
    assert_eq!(
        m.put_with_ttl("c", b"b", b"2", Duration::from_secs(1))
            .unwrap(),
        3
    );
    assert_eq!(m.delete("c", b"a").unwrap(), 4);
    assert_eq!(m.delete_range("c", b"a", b"z").unwrap(), 5);
    let mut b = Batch::new();
    b.put("c", b"x", b"1").put("c", b"y", b"2");
    assert_eq!(m.write(b).unwrap(), 6);
    assert_eq!(m.drop_cf("c").unwrap(), 7);

    let entries = log(&m);
    assert_eq!(
        entries.iter().map(|e| e.seq).collect::<Vec<_>>(),
        (1..=7).collect::<Vec<_>>()
    );
    for e in &entries {
        e.verify_crc().unwrap();
        assert_eq!(e.epoch, 1);
        assert_eq!(e.ts_ms, T0);
    }
    assert_eq!(
        entries[2].decode_ops().unwrap(),
        vec![Op::Put {
            cf: "c".into(),
            key: b"b".to_vec(),
            value: b"2".to_vec(),
            expire_at_ms: Some(T0 + 1_000)
        }]
    );
    assert_eq!(entries[5].decode_ops().unwrap().len(), 2);
}

#[tokio::test]
async fn failed_validation_consumes_no_seq() {
    let dir = tempfile::tempdir().unwrap();
    let c = clock();
    let m = Master::open(config(dir.path(), &c)).await.unwrap();
    m.create_cf(CfSpec::new("c")).unwrap();
    assert!(matches!(m.put("nope", b"k", b"v"), Err(Error::NoSuchCf(_))));
    assert!(matches!(m.write(Batch::new()), Err(Error::EmptyBatch)));
    assert!(matches!(
        m.create_cf(CfSpec::new("c")),
        Err(Error::AlreadyExists(_))
    ));
    assert!(matches!(
        m.create_cf(CfSpec::new("__x")),
        Err(Error::InvalidCfName(_))
    ));
    assert!(matches!(
        m.delete_range("c", b"b", b"a"),
        Err(Error::InvalidRange)
    ));
    assert_eq!(m.put("c", b"k", b"v").unwrap(), 2);
}

#[tokio::test]
async fn max_entry_bytes_is_enforced_at_the_boundary() {
    let dir = tempfile::tempdir().unwrap();
    let c = clock();
    let mut cfg = config(dir.path(), &c);
    cfg.max_entry_bytes = 200;
    let m = Master::open(cfg).await.unwrap();
    m.create_cf(CfSpec::new("c")).unwrap();
    // Find the value size whose encoded entry is exactly 200 bytes.
    let size_for = |n: usize| {
        let ops = vec![Op::Put {
            cf: "c".into(),
            key: b"k".to_vec(),
            value: vec![0; n],
            expire_at_ms: None,
        }];
        replicated_rocksdb::codec::entry::encoded_entry_len(2, 1, T0, &ops)
    };
    let n = (0..200)
        .find(|&n| size_for(n) == 200)
        .expect("some value size encodes to exactly 200 bytes");
    let err = m.put("c", b"k", &vec![0; n + 1]).unwrap_err();
    assert!(
        matches!(err, Error::EntryTooLarge { max: 200, .. }),
        "{err:?}"
    );
    assert_eq!(m.put("c", b"k", &vec![0; n]).unwrap(), 2);
}

#[tokio::test]
async fn timestamps_never_go_backwards() {
    let dir = tempfile::tempdir().unwrap();
    let c = clock();
    let m = Master::open(config(dir.path(), &c)).await.unwrap();
    m.create_cf(CfSpec::new("c")).unwrap();
    c.set(T0 - 60_000);
    m.put("c", b"k", b"v").unwrap();
    let entries = log(&m);
    assert_eq!(entries[1].ts_ms, T0);
}

#[tokio::test]
async fn concurrent_writers_get_unique_gap_free_seqs() {
    let dir = tempfile::tempdir().unwrap();
    let c = clock();
    let m = Arc::new(Master::open(config(dir.path(), &c)).await.unwrap());
    m.create_cf(CfSpec::new("c")).unwrap();
    let handles: Vec<_> = (0..8)
        .map(|t| {
            let m = m.clone();
            std::thread::spawn(move || {
                (0..50)
                    .map(|i| m.put("c", format!("{t}-{i}").as_bytes(), b"v").unwrap())
                    .collect::<Vec<_>>()
            })
        })
        .collect();
    let mut seqs: Vec<u64> = handles
        .into_iter()
        .flat_map(|h| h.join().unwrap())
        .collect();
    seqs.sort_unstable();
    assert_eq!(seqs, (2..=401).collect::<Vec<_>>());
    let ts: Vec<u64> = log(&*m).iter().map(|e| e.ts_ms).collect();
    assert!(ts.windows(2).all(|w| w[0] <= w[1]));
}

#[tokio::test]
async fn bump_epoch_continues_seq_and_tags_new_entries() {
    let dir = tempfile::tempdir().unwrap();
    let c = clock();
    let m = Master::open(config(dir.path(), &c)).await.unwrap();
    m.create_cf(CfSpec::new("c")).unwrap();
    let before = m.identity();
    let after = m.bump_epoch().unwrap();
    assert_eq!(after.db_uuid, before.db_uuid);
    assert_eq!(after.epoch, 2);
    assert_eq!(m.put("c", b"k", b"v").unwrap(), 2);
    let entries = log(&m);
    assert_eq!((entries[0].epoch, entries[1].epoch), (1, 2));
    assert_eq!(
        m.epoch_history()
            .iter()
            .map(|e| (e.epoch, e.start_seq))
            .collect::<Vec<_>>(),
        vec![(1, 1), (2, 2)]
    );
    m.shutdown().await.unwrap();

    let mut cfg = config(dir.path(), &c);
    cfg.bump_epoch_on_open = true;
    let m = Master::open(cfg).await.unwrap();
    assert_eq!(m.identity().epoch, 3);
    assert_eq!(
        m.epoch_history().last().map(|e| (e.epoch, e.start_seq)),
        Some((3, 3))
    );
}

#[tokio::test]
async fn edge_case_keys_and_values_through_the_master() {
    let dir = tempfile::tempdir().unwrap();
    let c = clock();
    let m = Master::open(config(dir.path(), &c)).await.unwrap();
    m.create_cf(CfSpec::new("e")).unwrap();
    let big_key = vec![0x5Au8; 1 << 20];
    let near_limit = vec![0xC3u8; (16 << 20) - 4096];
    let cases: Vec<(Vec<u8>, Vec<u8>)> = vec![
        (vec![], vec![]),
        (vec![0], vec![0]),
        (b"\0k\0".to_vec(), b"\0\0\0".to_vec()),
        (big_key.clone(), vec![]),
        (b"big".to_vec(), near_limit),
    ];
    for (k, v) in &cases {
        m.put("e", k, v).unwrap();
    }
    assert!(matches!(
        m.put("e", b"too-big", &vec![0; 16 << 20]),
        Err(Error::EntryTooLarge { .. })
    ));
    m.shutdown().await.unwrap();

    let m = Master::open(config(dir.path(), &c)).await.unwrap();
    for (k, v) in &cases {
        assert_eq!(
            m.get("e", k).unwrap().as_deref(),
            Some(v.as_slice()),
            "key of length {}",
            k.len()
        );
    }
    // An empty value is a value, not an absence.
    assert_eq!(m.get("e", b"").unwrap(), Some(vec![]));
    assert_eq!(m.iter("e", IterMode::Start).unwrap().count(), cases.len());
    // [b"", b"\x01") covers exactly the empty key and the keys starting with NUL.
    m.delete_range("e", b"", b"\x01").unwrap();
    assert_eq!(m.get("e", b"").unwrap(), None);
    assert_eq!(m.get("e", b"\0").unwrap(), None);
    assert_eq!(m.get("e", b"\0k\0").unwrap(), None);
    assert!(m.get("e", &big_key).unwrap().is_some());
    m.put_with_ttl("e", b"", b"", Duration::from_secs(1))
        .unwrap();
    assert_eq!(m.get("e", b"").unwrap(), Some(vec![]));
    c.advance(Duration::from_secs(1));
    assert_eq!(m.get("e", b"").unwrap(), None);
}

#[tokio::test]
async fn read_api_and_snapshot_on_master() {
    let dir = tempfile::tempdir().unwrap();
    let c = clock();
    let m = Master::open(config(dir.path(), &c)).await.unwrap();
    m.create_cf(CfSpec::new("c")).unwrap();
    m.put("c", b"a", b"1").unwrap();
    let snap = m.snapshot().unwrap();
    m.put("c", b"a", b"2").unwrap();
    assert_eq!(snap.seq(), 2);
    assert_eq!(snap.get("c", b"a").unwrap().unwrap(), b"1");
    assert_eq!(m.get("c", b"a").unwrap().unwrap(), b"2");
    assert_eq!(m.list_cfs(), vec![CfSpec::new("c")]);
    let (_, meta) = m.get_with_meta("c", b"a").unwrap().unwrap();
    assert_eq!(meta.write_seq, 3);
}

#[tokio::test]
async fn subscribe_sees_each_commit() {
    let dir = tempfile::tempdir().unwrap();
    let c = clock();
    let m = Master::open(config(dir.path(), &c)).await.unwrap();
    let mut rx = m.subscribe();
    m.create_cf(CfSpec::new("c")).unwrap();
    rx.changed().await.unwrap();
    assert_eq!(*rx.borrow(), 1);
}

#[tokio::test]
async fn bump_on_open_is_skipped_for_a_fresh_database() {
    let dir = tempfile::tempdir().unwrap();
    let c = clock();
    let mut cfg = config(dir.path(), &c);
    cfg.bump_epoch_on_open = true;
    let m = Master::open(cfg).await.unwrap();
    assert_eq!(m.identity().epoch, 1);
    assert_eq!(
        m.epoch_history()
            .iter()
            .map(|e| (e.epoch, e.start_seq))
            .collect::<Vec<_>>(),
        vec![(1, 1)]
    );
}

#[tokio::test]
async fn zero_heartbeat_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let c = clock();
    let mut cfg = config(dir.path(), &c);
    cfg.heartbeat = Duration::ZERO;
    assert!(matches!(Master::open(cfg).await, Err(Error::Config(_))));
}

#[tokio::test]
async fn invalid_identifier_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let c = clock();
    let mut cfg = config(dir.path(), &c);
    cfg.identifier = "bad id!".into();
    assert!(matches!(Master::open(cfg).await, Err(Error::Config(_))));
}

/// Dropping a `Master` releases the DB at once, even on a current-thread runtime where the
/// maintenance task cannot run in between.
#[tokio::test]
async fn drop_releases_the_database() {
    let dir = tempfile::tempdir().unwrap();
    let c = clock();
    let m = Master::open(config(dir.path(), &c)).await.unwrap();
    m.create_cf(CfSpec::new("c")).unwrap();
    m.put("c", b"k", b"v").unwrap();
    drop(m);
    let m = Master::open(config(dir.path(), &c)).await.unwrap();
    assert_eq!(m.get("c", b"k").unwrap().unwrap(), b"v");
}

fn counter(v: Option<(Vec<u8>, replicated_rocksdb::ValueMeta)>) -> u64 {
    v.map_or(0, |(v, _)| u64::from_be_bytes(v.try_into().unwrap()))
}

/// Concurrent `update`s of one key lose nothing and need no application lock; each logs one
/// absolute `Put`. `f` may rerun after a conflict, so it is pure.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_updates_lose_nothing() {
    use replicated_rocksdb::{Retry, Update};
    let dir = tempfile::tempdir().unwrap();
    let c = clock();
    let m = Arc::new(Master::open(config(dir.path(), &c)).await.unwrap());
    m.create_cf(CfSpec::new("c")).unwrap();
    let (tasks, each) = (8u64, 25u64);
    let patient = Retry {
        max_attempts: 10_000,
        ..Retry::default()
    };
    let handles: Vec<_> = (0..tasks)
        .map(|_| {
            let m = m.clone();
            tokio::spawn(async move {
                for _ in 0..each {
                    m.update_with("c", b"n", patient, |v| {
                        Update::Put((counter(v) + 1).to_be_bytes().to_vec())
                    })
                    .await
                    .unwrap()
                    .unwrap();
                }
            })
        })
        .collect();
    for h in handles {
        h.await.unwrap();
    }
    assert_eq!(counter(m.get_with_meta("c", b"n").unwrap()), tasks * each);
    assert_eq!(
        m.last_seq(),
        1 + tasks * each,
        "one entry per success, none for conflicts"
    );
}

/// `write_if` commits only if the stamp is unchanged; a failed check writes nothing, and
/// preconditions on several keys are all-or-nothing.
#[tokio::test]
async fn write_if_checks_stamps() {
    use replicated_rocksdb::Precondition as P;
    let dir = tempfile::tempdir().unwrap();
    let c = clock();
    let m = Master::open(config(dir.path(), &c)).await.unwrap();
    m.create_cf(CfSpec::new("c")).unwrap();
    let mut b = Batch::new();
    b.put("c", b"a", b"1");
    // Absent: must still be absent.
    let s1 = m
        .write_if(b.clone(), &[P::unchanged("c", b"a", None)])
        .unwrap();
    let before = m.last_seq();
    assert!(matches!(
        m.write_if(b.clone(), &[P::unchanged("c", b"a", None)]),
        Err(Error::Conflict { .. })
    ));
    assert_eq!(m.last_seq(), before, "a conflict consumes no seq");
    // Right stamp passes; the stale stamp now fails; a second failing key fails the batch.
    let stamp = m.get_with_meta("c", b"a").unwrap().unwrap().1.write_seq;
    assert_eq!(stamp, s1);
    let mut b2 = Batch::new();
    b2.put("c", b"a", b"2").put("c", b"z", b"9");
    assert!(matches!(
        m.write_if(
            b2.clone(),
            &[
                P::unchanged("c", b"a", Some(stamp)),
                P::unchanged("c", b"z", Some(1))
            ]
        ),
        Err(Error::Conflict { .. })
    ));
    assert_eq!(m.get("c", b"z").unwrap(), None, "all or nothing");
    let s2 = m
        .write_if(
            b2,
            &[
                P::unchanged("c", b"a", Some(stamp)),
                P::unchanged("c", b"z", None),
            ],
        )
        .unwrap();
    assert_eq!(m.get_with_meta("c", b"a").unwrap().unwrap().1.write_seq, s2);
    assert_eq!(m.get("c", b"a").unwrap().unwrap(), b"2");
}

/// Skip logs nothing, errors pass through, delete works, and exhausted retries report `Conflict`.
#[tokio::test]
async fn update_skip_delete_and_exhausted_retries() {
    use replicated_rocksdb::{Retry, Update};
    let dir = tempfile::tempdir().unwrap();
    let c = clock();
    let m = Master::open(config(dir.path(), &c)).await.unwrap();
    m.create_cf(CfSpec::new("c")).unwrap();
    let before = m.last_seq();
    assert_eq!(m.update("c", b"k", |_| Update::Skip).await.unwrap(), None);
    assert_eq!(m.last_seq(), before);
    assert_eq!(
        m.update("c", b"k", |_| Update::Put(b"v".to_vec()))
            .await
            .unwrap(),
        Some(before + 1)
    );
    assert!(matches!(
        m.update("nope", b"k", |_| Update::Put(vec![])).await,
        Err(Error::NoSuchCf(_))
    ));
    assert_eq!(
        m.update("c", b"k", |_| Update::Delete).await.unwrap(),
        Some(before + 2)
    );
    assert_eq!(m.get("c", b"k").unwrap(), None);

    // A competing write lands between every read and commit: retries run out.
    let mut runs = 0;
    let r = m
        .update_with(
            "c",
            b"k",
            Retry {
                max_attempts: 3,
                ..Retry::default()
            },
            |_| {
                runs += 1;
                m.put("c", b"k", b"other").unwrap();
                Update::Put(b"mine".to_vec())
            },
        )
        .await;
    assert!(matches!(r, Err(Error::Conflict { .. })));
    assert_eq!(runs, 3);
    assert_eq!(m.get("c", b"k").unwrap().unwrap(), b"other");
}

// ---- `*_nowait`: a handle at once, durability on request ---------------------------------

/// 5000 writes, no waiting: consecutive seqs at once, then one wait for the last handle covers
/// them all, and every entry is in the log in order.
#[tokio::test]
async fn nowait_burst_gets_consecutive_seqs_and_one_wait_covers_all() {
    let dir = tempfile::tempdir().unwrap();
    let c = clock();
    let m = Arc::new(Master::open(config(dir.path(), &c)).await.unwrap());
    m.create_cf(CfSpec::new("c")).unwrap();
    let mut last = None;
    for i in 0..5000u32 {
        let h = m
            .put_nowait("c", format!("k{i:05}").as_bytes(), b"v")
            .unwrap();
        assert_eq!(h.seq(), 2 + u64::from(i), "consecutive, no gap");
        last = Some(h);
    }
    let last = last.unwrap();
    assert_eq!(last.wait().unwrap(), last.seq());
    assert!(last.is_durable());
    assert_eq!(m.last_seq(), last.seq());
    assert_eq!(m.get("c", b"k00000").unwrap().unwrap(), b"v");
    assert_eq!(m.get("c", b"k04999").unwrap().unwrap(), b"v");
    let seqs: Vec<u64> = log(&*m).iter().map(|e| e.seq).collect();
    assert_eq!(seqs, (1..=last.seq()).collect::<Vec<_>>());
    // Already durable: waiting again returns at once, also by raw seq and for earlier seqs.
    last.wait().unwrap();
    last.wait_async().await.unwrap();
    m.wait_durable(2).unwrap();
    m.wait_durable_async(last.seq()).await.unwrap();
    // A seq nobody was given is refused, not waited for.
    assert!(m.wait_durable(last.seq() + 1).is_err());
    assert!(m.wait_durable_async(last.seq() + 1).await.is_err());
}

/// Entries share fsyncs: much cheaper per write than waiting for each.
#[tokio::test]
async fn nowait_entries_share_fsyncs() {
    if std::env::var_os("RRDB_TEST_MAX_GROUP_ENTRIES").is_some() {
        return; // the bound is forced (groups of one): there is nothing to share
    }
    let dir = tempfile::tempdir().unwrap();
    let c = clock();
    let m = Master::open(config(dir.path(), &c)).await.unwrap();
    m.create_cf(CfSpec::new("c")).unwrap();
    let start = std::time::Instant::now();
    let mut last = None;
    for i in 0..2000u32 {
        last = Some(m.put_nowait("c", format!("k{i}").as_bytes(), b"v").unwrap());
    }
    last.unwrap().wait().unwrap();
    let per_nowait = start.elapsed() / 2000;
    let start = std::time::Instant::now();
    for i in 0..300u32 {
        m.put("c", format!("s{i}").as_bytes(), b"v").unwrap();
    }
    let per_sync = start.elapsed() / 300;
    eprintln!("nowait {per_nowait:?} per write, waiting {per_sync:?} per write");
    assert!(
        per_nowait * 3 < per_sync,
        "pipelined writes should be several times cheaper: {per_nowait:?} vs {per_sync:?}"
    );
}

/// Invalid writes fail where they are submitted and consume no seq, so the log has no gap.
#[tokio::test]
async fn nowait_failures_get_no_seq() {
    let dir = tempfile::tempdir().unwrap();
    let c = clock();
    let m = Master::open(config(dir.path(), &c)).await.unwrap();
    m.create_cf(CfSpec::new("c")).unwrap();
    let a = m.put_nowait("c", b"a", b"1").unwrap();
    assert!(matches!(
        m.put_nowait("nope", b"x", b"1"),
        Err(Error::NoSuchCf(_))
    ));
    assert!(matches!(
        m.put_nowait_async("nope", b"x", b"1").await,
        Err(Error::NoSuchCf(_))
    ));
    let mut huge = Batch::new();
    huge.put("c", b"big", &vec![0u8; 64 << 20]);
    assert!(matches!(
        m.write_nowait(huge),
        Err(Error::EntryTooLarge { .. })
    ));
    let b = m.put_nowait("c", b"b", b"2").unwrap();
    assert_eq!((a.seq(), b.seq()), (2, 3));
    b.wait().unwrap();
    assert_eq!(m.last_seq(), 3);
}

/// Preconditions see entries that are handed out and not yet durable.
#[tokio::test]
async fn nowait_preconditions_see_entries_that_are_not_durable_yet() {
    use replicated_rocksdb::Precondition;
    let dir = tempfile::tempdir().unwrap();
    let c = clock();
    let m = Master::open(config(dir.path(), &c)).await.unwrap();
    m.create_cf(CfSpec::new("c")).unwrap();
    let mut b1 = Batch::new();
    b1.put("c", b"k", b"1");
    let h1 = m
        .write_if_nowait(b1, &[Precondition::unchanged("c", b"k", None)])
        .unwrap();
    // The key is "absent" only in RocksDB, which has not seen the first write yet.
    let mut b2 = Batch::new();
    b2.put("c", b"k", b"2");
    assert!(matches!(
        m.write_if_nowait(b2, &[Precondition::unchanged("c", b"k", None)]),
        Err(Error::Conflict { .. })
    ));
    // The seq of the handle is the right stamp to build the next write on.
    let mut b3 = Batch::new();
    b3.put("c", b"k", b"3");
    let h3 = m
        .write_if_nowait_async(b3, &[Precondition::unchanged("c", b"k", Some(h1.seq()))])
        .await
        .unwrap();
    assert_eq!(h3.seq(), h1.seq() + 1, "the refused write took no seq");
    h3.wait().unwrap();
    assert_eq!(m.get("c", b"k").unwrap().unwrap(), b"3");

    // A range delete that is not durable yet: the overlay cannot answer, so the check waits
    // for it and reads the real state.
    let h4 = m.put_nowait("c", b"d1", b"x").unwrap();
    h4.wait().unwrap();
    m.delete_range("c", b"d", b"e").unwrap();
    let mut b5 = Batch::new();
    b5.put("c", b"d1", b"y");
    assert!(matches!(
        m.write_if_nowait(b5, &[Precondition::unchanged("c", b"d1", Some(h4.seq()))]),
        Err(Error::Conflict { .. })
    ));
}

/// Threads, plain writes, CF changes and epoch bumps interleaved with unwaited writes: the
/// log stays gap-free and in order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nowait_mixes_with_every_other_kind_of_write() {
    let dir = tempfile::tempdir().unwrap();
    let c = clock();
    let m = Arc::new(Master::open(config(dir.path(), &c)).await.unwrap());
    m.create_cf(CfSpec::new("c")).unwrap();
    let handles: Vec<_> = (0..6)
        .map(|t| {
            let m = m.clone();
            std::thread::spawn(move || {
                let mut seqs = Vec::new();
                for i in 0..200 {
                    let k = format!("{t}-{i}");
                    seqs.push(m.put_nowait("c", k.as_bytes(), b"v").unwrap().seq());
                    if i % 50 == 25 {
                        seqs.push(m.put("c", format!("sync-{k}").as_bytes(), b"v").unwrap());
                    }
                    if t == 0 && i == 100 {
                        seqs.push(m.create_cf(CfSpec::new("late")).unwrap());
                    }
                    if t == 1 && i == 120 {
                        m.bump_epoch().unwrap();
                    }
                }
                seqs
            })
        })
        .collect();
    let mut seqs: Vec<u64> = handles
        .into_iter()
        .flat_map(|h| h.join().unwrap())
        .collect();
    let last = *seqs.iter().max().unwrap();
    m.wait_durable(last).unwrap();
    seqs.sort_unstable();
    seqs.dedup();
    assert_eq!(seqs, (2..=last).collect::<Vec<_>>(), "unique and gap-free");
    assert_eq!(m.last_seq(), last);
    let entries = log(&*m);
    assert_eq!(
        entries.iter().map(|e| e.seq).collect::<Vec<_>>(),
        (1..=last).collect::<Vec<_>>()
    );
    assert!(entries.windows(2).all(|w| w[0].epoch <= w[1].epoch));
    assert!(m.list_cfs().iter().any(|c| c.name == "late"));
    for t in 0..6 {
        assert_eq!(
            m.get("c", format!("{t}-199").as_bytes()).unwrap().unwrap(),
            b"v"
        );
    }
}

/// Waiting and flushing are independent: a waiter may start before the entry is durable,
/// after it, or at any point in between, from any thread or task, and every one returns.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn waits_work_in_either_order_from_threads_and_tasks() {
    let dir = tempfile::tempdir().unwrap();
    let c = clock();
    let m = Arc::new(Master::open(config(dir.path(), &c)).await.unwrap());
    m.create_cf(CfSpec::new("c")).unwrap();
    let mut waiters = Vec::new();
    let mut tasks = Vec::new();
    for i in 0..1500u32 {
        let h = m.put_nowait("c", format!("k{i}").as_bytes(), b"v").unwrap();
        // Before the flush most likely, after it sometimes: whatever the scheduler decides.
        let t = h.clone();
        waiters.push(std::thread::spawn(move || t.wait().map(|_| ())));
        let t = h.clone();
        tasks.push(tokio::spawn(
            async move { t.wait_async().await.map(|_| ()) },
        ));
        match i % 3 {
            0 => drop(h.wait().unwrap()),
            1 => h.wait_async().await.map(drop).unwrap(),
            _ => {} // never waited for here; it commits anyway
        }
    }
    for w in waiters {
        w.join().unwrap().unwrap();
    }
    for t in tasks {
        t.await.unwrap().unwrap();
    }
    assert_eq!(m.last_seq(), 1501);
}

/// The async submit calls: no thread is held while the seq is handed out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn async_nowait_submits_and_waits() {
    let dir = tempfile::tempdir().unwrap();
    let c = clock();
    let m = Arc::new(Master::open(config(dir.path(), &c)).await.unwrap());
    m.create_cf(CfSpec::new("c")).unwrap();
    let tasks: Vec<_> = (0..8)
        .map(|t| {
            let m = m.clone();
            tokio::spawn(async move {
                let mut last = None;
                for i in 0..250 {
                    let k = format!("{t}-{i}");
                    last = Some(m.put_nowait_async("c", k.as_bytes(), b"v").await.unwrap());
                }
                let last = last.unwrap();
                last.wait_async().await.unwrap();
                last.seq()
            })
        })
        .collect();
    let mut lasts = Vec::new();
    for t in tasks {
        lasts.push(t.await.unwrap());
    }
    assert_eq!(*lasts.iter().max().unwrap(), 2001);
    assert_eq!(m.last_seq(), 2001);
    m.delete_nowait_async("c", b"0-0")
        .await
        .unwrap()
        .wait_async()
        .await
        .unwrap();
    assert!(m.get("c", b"0-0").unwrap().is_none());
}

/// What `wait` confirmed is there after a restart; and a clean shutdown (or a drop) flushes
/// writes nobody waited for.
#[tokio::test]
async fn waited_for_entries_survive_a_restart_and_shutdown_flushes_the_rest() {
    let dir = tempfile::tempdir().unwrap();
    let c = clock();
    let m = Master::open(config(dir.path(), &c)).await.unwrap();
    m.create_cf(CfSpec::new("c")).unwrap();
    let mut last = None;
    for i in 0..500u32 {
        last = Some(m.put_nowait("c", format!("k{i}").as_bytes(), b"v").unwrap());
    }
    let last = last.unwrap();
    last.wait().unwrap();
    m.shutdown().await.unwrap();
    let m = Master::open(config(dir.path(), &c)).await.unwrap();
    assert_eq!(m.last_seq(), last.seq());
    assert_eq!(m.get("c", b"k499").unwrap().unwrap(), b"v");

    // Nobody waits: shutdown commits what was handed out; the handle still answers afterwards.
    let mut tail = None;
    for i in 0..300u32 {
        tail = Some(m.put_nowait("c", format!("u{i}").as_bytes(), b"v").unwrap());
    }
    let tail = tail.unwrap();
    m.shutdown().await.unwrap();
    assert!(tail.is_durable());
    tail.wait().unwrap();
    let m = Master::open(config(dir.path(), &c)).await.unwrap();
    assert_eq!(m.get("c", b"u299").unwrap().unwrap(), b"v");
    // And a plain drop does the same.
    let h = m.put_nowait("c", b"dropped", b"v").unwrap();
    drop(m);
    h.wait().unwrap();
    let m = Master::open(config(dir.path(), &c)).await.unwrap();
    assert_eq!(m.get("c", b"dropped").unwrap().unwrap(), b"v");
}
