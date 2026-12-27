//! Small pressure fixture, not TPC-H results. Deliberate duplicates, a
//! crossed part/supplier pair, a non-green part and a NULL part key.
use super::*;
pub(super) const TABLES: [(&str, &str); 7] = [
    (
        "lineitem",
        "l_orderkey BIGINT,l_partkey BIGINT,l_suppkey BIGINT,l_quantity DECIMAL(15,2),l_extendedprice DECIMAL(15,2),l_discount DECIMAL(15,2),l_shipdate DATE,l_commitdate DATE,l_receiptdate DATE,l_shipmode VARCHAR",
    ),
    (
        "orders",
        "o_orderkey BIGINT,o_custkey BIGINT,o_orderdate DATE,o_orderpriority VARCHAR,o_shippriority BIGINT",
    ),
    ("part", "p_partkey BIGINT,p_name VARCHAR"),
    ("supplier", "s_suppkey BIGINT,s_nationkey BIGINT"),
    (
        "partsupp",
        "ps_partkey BIGINT,ps_suppkey BIGINT,ps_supplycost DECIMAL(15,2)",
    ),
    ("nation", "n_nationkey BIGINT,n_name VARCHAR"),
    ("customer", "c_custkey BIGINT,c_mktsegment VARCHAR"),
];
const COPIES: i64 = 512;
pub(super) async fn seed(client: &mut Client) {
    for (name, cols) in TABLES {
        run(client, &format!("CREATE TABLE {name} ({cols})")).await;
    }
    for (table, values) in [
        (
            "orders",
            "(1,1,DATE '1995-03-14','1-URGENT',0),(2,2,DATE '1994-01-01','2-HIGH',0),(3,2,DATE '1994-01-01','3-MEDIUM',0)",
        ),
        ("part", "(1,'light green'),(2,'red')"),
        ("supplier", "(1,1),(2,2)"),
        ("partsupp", "(1,1,3.00),(2,2,5.00)"),
        ("nation", "(1,'AX'),(2,'BX')"),
        ("customer", "(1,'BUILDING'),(2,'HOUSEHOLD')"),
    ] {
        run(client, &format!("INSERT INTO {table} VALUES {values}")).await;
    }
    let rows =
        "(1,1,1,2.00,100.00,0.10,DATE '1995-03-16',DATE '1995-03-17',DATE '1995-03-18','AIR'),
        (2,1,2,2.00,60.00,0.00,DATE '1994-03-01',DATE '1994-03-02',DATE '1994-03-03','MAIL'),
        (3,2,2,1.00,10.00,0.05,DATE '1994-04-01',DATE '1994-04-02',DATE '1994-04-03','MAIL'),
        (2,NULL,2,2.00,6.00,0.00,DATE '1994-05-01',DATE '1994-05-03',DATE '1994-05-02','SHIP')";
    let values = [rows; 64].join(",");
    for _ in 0..COPIES / 64 {
        run(client, &format!("INSERT INTO lineitem VALUES {values}")).await;
    }
}
pub(super) struct Case {
    pub q: u8,
    pub tables: &'static [usize],
    pub sql: &'static str,
}
const Q9: Case = Case {
    q: 9,
    tables: &[0, 1, 2, 3, 4, 5],
    sql:
        "SELECT n_name, CAST(EXTRACT(YEAR FROM o_orderdate) AS BIGINT) AS yr,
CAST(SUM(l_extendedprice*(1-l_discount)-ps_supplycost*l_quantity) AS DECIMAL(38,4)) AS profit
FROM part JOIN lineitem ON p_partkey=l_partkey JOIN supplier ON s_suppkey=l_suppkey
JOIN partsupp ON ps_suppkey=l_suppkey AND ps_partkey=l_partkey
JOIN orders ON o_orderkey=l_orderkey JOIN nation ON s_nationkey=n_nationkey
WHERE p_name LIKE '%green%' GROUP BY n_name,EXTRACT(YEAR FROM o_orderdate) ORDER BY n_name, yr DESC",
};
const Q12: Case = Case {
    q: 12,
    tables: &[0, 1],
    sql: "SELECT l_shipmode,
SUM(CASE WHEN o_orderpriority IN ('1-URGENT','2-HIGH') THEN 1 ELSE 0 END),
SUM(CASE WHEN o_orderpriority NOT IN ('1-URGENT','2-HIGH') THEN 1 ELSE 0 END)
FROM orders JOIN lineitem ON o_orderkey=l_orderkey WHERE l_shipmode IN ('MAIL','SHIP')
AND l_commitdate<l_receiptdate AND l_shipdate<l_commitdate
AND l_receiptdate>=DATE '1994-01-01' AND l_receiptdate<DATE '1995-01-01'
GROUP BY l_shipmode ORDER BY l_shipmode",
};
const Q3:Case=Case{q:3,tables:&[0,1,6],sql:"SELECT l_orderkey,CAST(SUM(l_extendedprice*(1-l_discount)) AS DECIMAL(38,4)) AS revenue,o_orderdate,o_shippriority
FROM customer JOIN orders ON c_custkey=o_custkey JOIN lineitem ON l_orderkey=o_orderkey
WHERE c_mktsegment='BUILDING' AND o_orderdate<DATE '1995-03-15' AND l_shipdate>DATE '1995-03-15'
GROUP BY l_orderkey,o_orderdate,o_shippriority ORDER BY revenue DESC,o_orderdate LIMIT 10"};
pub(super) const CASES: [Case; 6] = [Q9, Q9, Q12, Q9, Q3, Q9];

pub(super) fn oracle(rows: &[RecordBatch], q: u8) {
    use arrow::{array::Date32Array, datatypes::DataType};
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    let b = rows.iter().find(|b| b.num_rows() == 1).unwrap();
    assert_eq!(b.num_columns(), if q == 3 { 4 } else { 3 });
    assert!(b.columns().iter().all(|a| a.is_valid(0)));
    let int = |i| {
        b.column(i)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0)
    };
    let decimal = |i, scale| {
        assert_eq!(b.column(i).data_type(), &DataType::Decimal128(38, scale));
        b.column(i)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap()
            .value(0)
    };
    if q == 3 {
        assert!(int(0) == 1 && decimal(1, 4) == 900_000 * i128::from(COPIES) && int(3) == 0);
        let day = b
            .column(2)
            .as_any()
            .downcast_ref::<Date32Array>()
            .unwrap()
            .value_as_date(0);
        assert!(day == chrono::NaiveDate::from_ymd_opt(1995, 3, 14));
    } else {
        assert!(matches!(
            b.column(0).data_type(),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        ));
        let text = arrow::compute::cast(b.column(0), &DataType::Utf8).unwrap();
        let name = text
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0);
        if q == 9 {
            // Only (1,1) survives. 100 * .90 - 3 * 2 = 84 per copy.
            assert!(
                name == "AX" && int(1) == 1995 && decimal(2, 4) == 840_000 * i128::from(COPIES)
            );
        } else {
            // LakeSpace widens each integer SUM(CASE ...) to DECIMAL(38,0).
            assert!(q == 12 && name == "MAIL");
            assert_eq!(decimal(1, 0), i128::from(COPIES));
            assert_eq!(decimal(2, 0), i128::from(COPIES));
        }
    }
}
