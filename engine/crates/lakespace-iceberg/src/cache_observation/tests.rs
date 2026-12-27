use super::*;
use crate::descriptor::TableBinding;
use datafusion::{arrow::datatypes::Schema, error::DataFusionError};
use futures::{FutureExt, StreamExt, stream};
const B: u64 = DATA_BLOCK_BYTES;
fn binding() -> (Arc<Observe>, ScanDescriptor) {
    let id = "00000000-0000-0000-0000-000000000001".to_string();
    let obs = Observe::new(3, &[(id.clone(), 17)]).unwrap();
    let desc = ScanDescriptor {
        table: Some(TableBinding {
            table_uuid: id,
            snapshot_id: 17,
            ..Default::default()
        }),
        ..Default::default()
    };
    (obs, desc)
}
fn scope(obs: &Arc<Observe>, op: impl FnOnce()) {
    CURRENT.sync_scope(
        Arc::new(Partition {
            obs: obs.clone(),
            table: 0,
            group: AtomicUsize::new(GROUPS),
            file: AtomicUsize::new(GROUPS),
        }),
        op,
    )
}
#[test]
fn overlaps_adjacent_tail_and_generation() {
    let (obs, _) = binding();
    scope(&obs, || {
        group(&[0, 1, 5], &[0, 5], Some(4));
        for (a, b) in [(B, 3 * B), (0, 2 * B), (0, 2 * B), (3 * B, 3 * B + 7)] {
            aligned(Some(4), 3 * B + 7, a, b);
        }
        group(&[5], &[5], Some(5));
        aligned(Some(5), B, 0, B);
        decoded(|| 42);
        widened(64);
    });
    let r = obs.reduce().unwrap();
    let v = &r.tables[0];
    assert_eq!(
        (
            r.attempt,
            r.groups[0].missing,
            r.groups[0].completed_reads,
            r.groups[0].transferred
        ),
        (3, 33, 4, 6 * B + 7)
    );
    assert_eq!(
        (
            v.unique_runs,
            v.unique_blocks,
            v.unique_bytes,
            v.widened_bytes,
            r.groups[1].decoded_buffer_bytes
        ),
        (2, 5, 4 * B + 7, 64, 42)
    );
}
#[test]
fn bounds_and_unsupported_inputs() {
    assert!(Observe::new(0, &[]).is_none());
    for n in 0..9 {
        let (obs, _) = binding();
        scope(&obs, || {
            group(&[0], &[0], Some(4));
            match n {
                0 => {
                    for _ in 0..GROUPS {
                        group(&[0], &[0], Some(4))
                    }
                }
                1 => {
                    for _ in 0..=RUNS {
                        aligned(Some(4), B, 0, B)
                    }
                }
                2 => group(&[16], &[], Some(4)),
                3 => group(&[0, 0], &[], Some(4)),
                4 => aligned(Some(5), B, 0, B),
                5 => aligned(Some(4), B, 1, B),
                6 => unaligned(),
                7 => group(&[0], &[], None),
                _ => {
                    widened(u64::MAX);
                    widened(1)
                }
            }
        });
        assert!(obs.reduce().is_none());
    }
}
#[test]
fn dropped_failed_and_mismatched_streams_cannot_publish() {
    for mode in 0..4 {
        let (obs, mut desc) = binding();
        if mode == 2 {
            desc.table.as_mut().unwrap().snapshot_id += 1;
        }
        let source = stream::poll_fn(move |_| {
            group(&[1], &[1], Some(1));
            match mode {
                0 => Poll::Pending,
                1 => Poll::Ready(Some(Err(DataFusionError::Execution("sentinel".into())))),
                _ => Poll::Ready(None),
            }
        });
        let input = Box::pin(RecordBatchStreamAdapter::new(
            Arc::new(Schema::empty()),
            source,
        ));
        let mut stream = wrap(obs.clone(), &desc, input);
        let r = stream.next().now_or_never();
        match mode {
            0 => assert!(r.is_none()),
            1 => assert!(
                matches!(r,Some(Some(Err(DataFusionError::Execution(ref e)))) if e=="sentinel")
            ),
            _ => assert!(matches!(r, Some(None))),
        };
        drop(stream);
        assert_eq!(obs.reduce().is_some(), mode == 3);
    }
}
#[test]
fn interleaved_statements_do_not_share_observations() {
    let (a, _) = binding();
    let (b, _) = binding();
    scope(&a, || {
        group(&[1], &[], Some(4));
        widened(8);
        scope(&b, || {
            group(&[1], &[], Some(4));
            widened(88)
        });
        widened(8);
    });
    assert_eq!(a.reduce().unwrap().tables[0].widened_bytes, 16);
    assert_eq!(b.reduce().unwrap().tables[0].widened_bytes, 88);
}

#[test]
fn stale_store_scope_and_incomplete_reads_are_rejected() {
    use crate::io_cache;
    use iceberg::io::StorageConfig;
    let auth = io_cache::scope(&StorageConfig::new());
    for mode in 0..6 {
        let (obs, _) = binding();
        let path = format!("s3://fixture/observation/{mode}");
        io_cache::note_data_file(&path, B);
        let generation = io_cache::test_generation(&path).unwrap();
        let k = (Arc::<str>::from(format!("store-a\n{path}")), B, generation);
        obs.update(|s| {
            s.receipt.tables[0].partitions = 1;
            Some(())
        });
        scope(&obs, || {
            range(Some(&k), || auth, 1, 1);
            group(&[0], &[0], Some(generation));
            let key = if mode == 1 {
                Arc::from("store-b")
            } else {
                k.0.clone()
            };
            let other = io_cache::scope(&StorageConfig::new().with_prop("s3.region", "other"));
            block(
                &key,
                Some(generation),
                if mode == 2 { other } else { auth },
                B,
                false,
            );
            if mode != 3 {
                completed(B as usize)
            }
            aligned(Some(generation), B, 0, B);
            if mode == 4 {
                range(Some(&k), || auth, 1, 1)
            }
        });
        if mode == 5 {
            io_cache::evict_file(&path);
            io_cache::note_data_file(&path, B)
        }
        assert_eq!(obs.finish().is_some(), mode == 0);
        io_cache::evict_file(&path);
    }
}

#[test]
fn wrong_snapshot_requires_specific_rejection_and_complete_peer() {
    use crate::{
        descriptor::{ScanPartition, ScanWork},
        io_cache,
    };
    use iceberg::io::StorageConfig;
    let (_, mut desc) = binding();
    desc.names_stable = true;
    let direct = [ScanWork::default()];
    desc.partitions.push(ScanPartition {
        work: direct.to_vec(),
        ..Default::default()
    });
    let id = desc.table.as_ref().unwrap().table_uuid.clone();
    let peer = "00000000-0000-0000-0000-000000000002".to_owned();
    let path = "s3://fixture/pin-control/peer";
    io_cache::note_data_file(path, B);
    let g = io_cache::test_generation(path).unwrap();
    for mode in 0..8 {
        let obs = Observe::new(0, &[(id.clone(), 18), (peer.clone(), 17)]).unwrap();
        let mut d = desc.clone();
        if mode == 1 {
            d.table.as_mut().unwrap().table_uuid.clear();
        }
        if mode == 2 {
            d.table.as_mut().unwrap().snapshot_id = 18;
        }
        let input = Box::pin(RecordBatchStreamAdapter::new(
            Arc::new(Schema::empty()),
            stream::empty(),
        ));
        drop(checked(obs.clone(), &d, 0, &direct, true, input));
        // Only the peer's counters are synthetic. The rejection comes from checked.
        if mode != 3 {
            obs.update(|s| {
                s.files.push((
                    g,
                    Arc::from(format!("store\n{path}")),
                    B,
                    io_cache::scope(&StorageConfig::new()),
                    1,
                ));
                let v = &mut s.receipt.tables[1];
                v.partitions = 1;
                v.kept = 1;
                v.ranges = 1;
                v.planned = 1;
                s.receipt.groups.push(Group {
                    table: 1,
                    generation: g,
                    projected: 1,
                    ..Group::default()
                });
                Some(())
            });
        }
        if mode == 4 {
            obs.update(|_| None);
        }
        if mode == 5 {
            assert!(obs.finish().is_none());
            continue;
        }
        let retained = (mode == 6).then(|| obs.clone());
        let expected = if mode == 7 { [3, 1] } else { [1, 1] };
        assert_eq!(obs.rejected_wrong_snapshot(&expected), mode == 0);
        drop(retained);
    }
    io_cache::evict_file(path);
}
