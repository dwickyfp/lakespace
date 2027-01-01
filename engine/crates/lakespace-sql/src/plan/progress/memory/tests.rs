use super::*;
use crate::plan::progress::TrackedMemory;
use datafusion::execution::memory_pool::{FairSpillPool, MemoryConsumer, MemoryPool};

fn query(pool: &Arc<dyn MemoryPool>) -> (Arc<MemoryProfile>, Arc<dyn MemoryPool>) {
    let mut tracked = TrackedMemory::new(pool.clone());
    let profile = Arc::new(MemoryProfile::default());
    tracked.profile = Some(profile.clone());
    (profile, Arc::new(tracked))
}

#[test]
fn a_spillable_share_can_refuse_without_exhausting_the_pool() {
    let pool: Arc<dyn MemoryPool> = Arc::new(FairSpillPool::new(100));
    let (a, first) = query(&pool);
    let (b, second) = query(&pool);
    let x = MemoryConsumer::new("ExternalSorter[2]")
        .with_can_spill(true)
        .register(&first);
    let y = MemoryConsumer::new("GroupedHashAggregateStream[0] (private)")
        .with_can_spill(true)
        .register(&second);
    x.try_grow(24).unwrap();
    y.try_grow(40).unwrap();
    let err = y.try_grow(11).unwrap_err();
    assert!(matches!(err, DataFusionError::ResourcesExhausted(_)));
    assert_eq!(pool.reserved(), 64);
    assert!(b.snapshot().failure.is_none());
    assert_eq!(a.snapshot().operators["sort"].refusals, 0);
    let op = &b.snapshot().operators["aggregate"];
    assert_eq!(
        (
            op.attempts,
            op.requested_bytes,
            op.refusals,
            op.refused_bytes
        ),
        (2, 51, 1, 11)
    );
    assert_eq!((op.held_bytes, op.peak_bytes), (40, 40));
    // A spill and a successful retry must never become a terminal failure.
    y.shrink(10);
    y.try_grow(11).unwrap();
    drop(y);
    assert!(b.snapshot().failure.is_none());
    assert_eq!((b.snapshot().held_bytes, b.snapshot().peak_bytes), (0, 41));
    assert_eq!(pool.reserved(), 24);
    drop(x);
    assert_eq!(a.snapshot().held_bytes, 0);
    assert_eq!(pool.reserved(), 0);
}

#[test]
fn correlate_the_escaping_error_even_if_a_later_reservation_was_refused() {
    let pool: Arc<dyn MemoryPool> = Arc::new(FairSpillPool::new(100));
    let (profile, tracked) = query(&pool);
    let build = MemoryConsumer::new("HashJoinInput[4]").register(&tracked);
    build.grow(70);
    let err = build.try_grow(31).unwrap_err();
    let other = MemoryConsumer::new("private query /secret").register(&tracked);
    other.try_grow(100).unwrap_err();
    profile.failed(&err.context("private context"));
    drop(build);
    let s = profile.snapshot();
    let text = serde_json::to_string(&s).unwrap();
    assert!(
        !text.contains("private") && !text.contains("secret") && !text.contains("HashJoinInput")
    );
    assert_eq!(s.held_bytes, 0);
    let failure = s.failure.unwrap();
    assert_eq!(failure.stage, "reservation");
    let d = failure.reservation.unwrap();
    assert_eq!((d.operator, d.can_spill), ("hash_join", false));
    assert_eq!(
        (
            d.reservation_bytes,
            d.additional_bytes,
            d.query_held_bytes,
            d.pool_sample_bytes
        ),
        (70, 31, 70, 70)
    );
}

#[test]
fn spill_sort_context_is_distinct_and_ambiguous_errors_are_unattributed() {
    let pool: Arc<dyn MemoryPool> = Arc::new(FairSpillPool::new(100));
    let (profile, tracked) = query(&pool);
    let op = MemoryConsumer::new("GroupedHashAggregateStream[3]").register(&tracked);
    let err = op.try_grow(101).unwrap_err();
    let wrapped = DataFusionError::ResourcesExhausted(format!(
        "Failed to reserve memory for sort during spill: {err}"
    ));
    profile.failed(&wrapped);
    let failure = profile.snapshot().failure.unwrap();
    assert_eq!(failure.stage, "aggregate_spill_sort");
    assert_eq!(failure.reservation.unwrap().operator, "aggregate");
    op.try_grow(101).unwrap_err();
    profile.failed(&err);
    assert!(profile.snapshot().failure.unwrap().reservation.is_none());
    for i in 1..=HISTORY {
        op.try_grow(200 + i).unwrap_err();
    }
    assert_eq!(profile.events().recent.len(), HISTORY);
    profile.failed(&err);
    assert!(profile.snapshot().failure.unwrap().reservation.is_none());
    profile.failed(&DataFusionError::ResourcesExhausted("sensitive".into()));
    let s = profile.snapshot();
    assert!(!serde_json::to_string(&s).unwrap().contains("sensitive"));
    assert_eq!(s.failure.unwrap().stage, "unknown");
}

#[tokio::test]
async fn statement_scope_never_crosses_query_ids_or_reused_tasks() {
    let p = Arc::new(MemoryProfile::default());
    p.scope("one", async {
        assert!(MemoryProfile::current("two").is_none());
        assert!(Arc::ptr_eq(&MemoryProfile::current("one").unwrap(), &p));
    })
    .await;
    assert!(MemoryProfile::current("one").is_none());
}

#[test]
fn observing_a_live_stream_does_not_extend_the_plan_lifetime() {
    use arrow::datatypes::Schema;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::stream::EmptyRecordBatchStream;

    let schema = Arc::new(Schema::empty());
    let plan = Arc::new(EmptyExec::new(schema.clone()));
    let weak = Arc::downgrade(&plan);
    let profile = Arc::new(MemoryProfile::default());
    let rows = Box::pin(EmptyRecordBatchStream::new(schema));
    let observed = profile.observe(plan.as_ref(), Ok(rows)).unwrap();
    drop(plan);
    assert!(weak.upgrade().is_none());
    drop(observed);
}
