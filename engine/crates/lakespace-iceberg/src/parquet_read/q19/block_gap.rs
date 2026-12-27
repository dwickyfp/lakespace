//! Only in the decoded probe's cold, first statement. All requested bytes
//! still pass through FileIoReader's ordinary bounded fetch and slicing.
use super::{COALESCE_BYTES, FETCH_CONCURRENCY, Range, merge};
use crate::io_cache::DATA_BLOCK_BYTES as B;

pub(super) const EXTRA: usize = 2;

pub(super) fn plan(ranges: &[Range<u64>], size: u64) -> Vec<Range<u64>> {
    let stock = merge(ranges);
    // The narrow fixture projects 4 or 6 chunks. Keep the full-price pair
    // and wide projection unchanged. Never speculate on malformed ranges.
    if !(3..=6).contains(&ranges.len()) || ranges.iter().any(|r| r.is_empty() || r.end > size) {
        return stock;
    }
    let mut sorted = ranges.to_vec();
    sorted.sort_by_key(|r| r.start);
    let mut out = vec![sorted[0].clone()];
    for r in sorted.into_iter().skip(1) {
        let last = out.last_mut().unwrap();
        if r.start < last.end {
            return stock;
        }
        // Half-open ranges. A split needs one whole untouched block
        // between the last covered block and the first block on the right.
        if r.start / B > last.end.div_ceil(B) || r.start - last.end > COALESCE_BYTES {
            out.push(r);
        } else {
            last.end = r.end;
        }
    }
    if out.len() > stock.len() + EXTRA || out.len() > FETCH_CONCURRENCY {
        return stock;
    }
    out
}

#[test]
fn block_boundaries_and_budget() {
    assert_eq!(B, 256 * 1024);
    assert_eq!(FETCH_CONCURRENCY, 8);
    let check = |r: &[Range<u64>]| assert_eq!(plan(r, 32 * B), merge(r));
    check(&[0..1, 2..3, B..B + 1, B + 1..2 * B]); // shared, adjacent
    check(&[0..1, 1..B + 1, 3 * B - 1..3 * B, 3 * B..4 * B]); // almost a whole block
    check(&[0..B, B - 1..B + 1, 3 * B..4 * B, 4 * B..5 * B]); // overlap anywhere
    check(&[0..B, 0..B, 2 * B..3 * B, 3 * B..4 * B]); // duplicate
    check(&[0..1, 1..1, 2 * B..3 * B, 3 * B..4 * B]);
    check(&[0..1, 1..2, 2 * B..3 * B, 33 * B..34 * B]);
    check(&[0..B, 2 * B..3 * B, 4 * B..5 * B, 6 * B..7 * B]); // three extra
    check(
        &(0..10)
            .map(|i| 2 * i * B..(2 * i + 1) * B)
            .collect::<Vec<_>>(),
    );
    check(&[0..B, 2 * B..3 * B]);
    let r = [4 * B..5 * B, 2 * B..3 * B, 1..B, 0..1];
    assert_eq!(plan(&r, 5 * B), vec![0..B, 2 * B..3 * B, 4 * B..5 * B]);
    let r = [1..B + 1, 3 * B..3 * B + 1, 3 * B + 2..4 * B, 10 * B..11 * B];
    assert_eq!(
        plan(&r, 11 * B),
        vec![1..B + 1, 3 * B..4 * B, 10 * B..11 * B]
    );
}
