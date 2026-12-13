//! Zero-copy clones (grammar/ddl.md §3, NSQL-DDL-029) against the catalog
//! stack, as the writer principal and the maintenance principal.
//!
//! For format v2 and v3, a source table `s` takes rows 0..3 (snapshot s1).
//! A clone `c` is written with [`write_clone`] the way the gateway does it:
//! a placeholder table at the clone's location whose `write.data.path` is
//! the source's data folder (the catalog vends it credentials for both),
//! the clone's metadata written with them, the placeholder dropped, and the
//! clone registered from that metadata.
//! - `c` reads 0..3 with its own table UUID and location; its data folder is
//!   the source's.
//! - Rows written to `c` land in the source's data folder; rows written to
//!   `s` do not reach `c`, nor `c`'s reach `s`.
//! - The source's orphan sweep without the share group would delete the
//!   clone's new file (the danger the group exists for); with `c` in the
//!   group it keeps every file `c` references, and `c` still reads them.
//!   A recorded member the sweep cannot read aborts it before any deletion.
//! - A clone at s1 reads s1's rows.
//! - `c` reads its rows after the source is dropped.
//!
//! Run with `cargo test -p lakespace-iceberg-write --test it -- --ignored clones::`
//! after setting up `engine/catalog-stack/` (its bootstrap sets the catalog
//! settings clones need).

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use iceberg::spec::{FormatVersion, NestedField, PrimitiveType, Schema, Type};
use iceberg::table::Table;
use iceberg::{Catalog, NamespaceIdent, TableCreation, TableIdent};
use lakespace_iceberg::{StorageProfiles, catalog};
use lakespace_iceberg_write::clone::{CloneSpec, DATA_PATH, data_home, write_clone};
use lakespace_iceberg_write::intent::{IntentStore, TxnState};
use lakespace_iceberg_write::orphan::{
    ORPHAN_ABORTED, OrphanOptions, ShareMember, SharedFiles, remove_orphans,
};
use lakespace_iceberg_write::producer::Change;
use lakespace_iceberg_write::rest::RestCommitPort;
use lakespace_iceberg_write::txn::Coordinator;
use lakespace_testkit::catalog_stack::{CatalogStack, MAINTENANCE, WRITER};
use lakespace_testkit::write_support::*;

const LAKE_WRITE: &str = "lake_write";

/// A share group named outright.
struct Members(Vec<ShareMember>);

#[async_trait::async_trait]
impl SharedFiles for Members {
    async fn members(&self, _: &str, _: &str) -> iceberg::Result<Vec<ShareMember>> {
        Ok(self.0.clone())
    }
}

async fn append(c: &Coordinator, table: &str, ids: std::ops::Range<i64>) -> (i64, Vec<String>) {
    let mut txn = c.begin(table, "append").await.unwrap();
    let files = c
        .write_local(&txn, "a", false, vec![orders(ids)])
        .await
        .unwrap();
    let paths = files
        .iter()
        .map(|f| f.file.file_path().to_owned())
        .collect();
    let r = c
        .commit(
            &mut txn,
            Change {
                added_data: files,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(r.state, TxnState::Done);
    (r.snapshot_id.unwrap(), paths)
}

/// The ids `t` reads now, sorted.
async fn ids(t: &Table) -> Vec<i64> {
    use datafusion::arrow::array::AsArray;
    use datafusion::arrow::datatypes::Int64Type;
    let scan = t.scan().select(["id"]).build().unwrap();
    let batches: Vec<datafusion::arrow::record_batch::RecordBatch> =
        futures::TryStreamExt::try_collect(
            scan.to_arrow(iceberg::arrow::ArrowReaderOptions::builder().build())
                .await
                .unwrap(),
        )
        .await
        .unwrap();
    let mut out: Vec<i64> = batches
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec())
        .collect();
    out.sort_unstable();
    out
}

/// Clones `source` as `name` the way the gateway does; returns its ident.
async fn clone_as(
    writer: &iceberg_catalog_rest::RestCatalog,
    c: &Coordinator,
    source: &Table,
    name: &str,
    snapshot_id: Option<i64>,
) -> TableIdent {
    let ns = NamespaceIdent::new(WRITE_NS.into());
    let parent = source
        .metadata()
        .location()
        .trim_end_matches('/')
        .rsplit_once('/')
        .unwrap()
        .0
        .to_owned();
    let location = format!("{parent}/{name}_{}", uuid::Uuid::now_v7().simple());
    let staged = format!("{name}_lakespace_cloning");
    let placeholder = TableCreation::builder()
        .name(staged.clone())
        .location(location.clone())
        .schema(
            Schema::builder()
                .with_fields(vec![
                    NestedField::optional(1, "x", Type::Primitive(PrimitiveType::Long)).into(),
                ])
                .build()
                .unwrap(),
        )
        .properties(HashMap::from([(
            DATA_PATH.to_owned(),
            data_home(source.metadata()),
        )]))
        .build();
    writer.create_table(&ns, placeholder).await.unwrap();
    // The placeholder's vended credentials cover both folders.
    let io = c
        .file_io(&format!("{WRITE_NS}.{staged}"), &location)
        .await
        .unwrap();
    let written = write_clone(
        source,
        &io,
        &CloneSpec {
            snapshot_id,
            snapshot_schema: snapshot_id.is_some(),
            location,
            properties: BTreeMap::from([("owner".to_owned(), Some("tester".to_owned()))]),
        },
    )
    .await
    .unwrap();
    writer
        .drop_table(&TableIdent::new(ns.clone(), staged))
        .await
        .unwrap();
    let ident = TableIdent::new(ns, name.to_owned());
    let t = writer
        .register_table(&ident, written.metadata_location.clone())
        .await
        .unwrap();
    assert_eq!(t.metadata().uuid(), written.table_uuid);
    ident
}

async fn clones_share_files_and_change_independently(fv: FormatVersion) {
    let stack = CatalogStack::load();
    let writer = catalog::connect(&stack.catalog_config(WRITER))
        .await
        .unwrap();
    let ns = NamespaceIdent::new(WRITE_NS.into());
    // The two format versions run at once: either may make the namespace.
    if !writer.namespace_exists(&ns).await.unwrap()
        && let Err(e) = writer.create_namespace(&ns, Default::default()).await
    {
        assert_eq!(e.kind(), iceberg::ErrorKind::NamespaceAlreadyExists, "{e}");
    }
    let store = IntentStore::postgres(&stack.engine_db_config())
        .await
        .unwrap();
    let pins = store.snapshot_pins().unwrap();
    let coordinator = |principal: &'static str| {
        let store = store.clone();
        let config = stack.catalog_config(principal);
        let profile = stack.vended_profile(principal, None);
        async move {
            Coordinator {
                port: Arc::new(RestCommitPort::connect(&config).await.unwrap()),
                store,
                profiles: StorageProfiles::new().with_profile(LAKE_WRITE, profile),
                profile: LAKE_WRITE.into(),
            }
        }
    };
    let c = coordinator(WRITER).await;
    let m = coordinator(MAINTENANCE).await;

    let s_name = format!("clone_src_{}", uuid::Uuid::now_v7().simple());
    let s_ident = fresh_table(&writer, &s_name, fv).await;
    let s = format!("{WRITE_NS}.{s_name}");
    let (s1, _) = append(&c, &s, 0..3).await;
    let source = c.load(&s_ident).await.unwrap();
    let home = data_home(source.metadata());

    // The clone reads the source's rows from the source's files.
    let c_name = format!("{s_name}_c");
    let c_ident = clone_as(&writer, &c, &source, &c_name, None).await;
    let cloned = c.load(&c_ident).await.unwrap();
    assert_ne!(cloned.metadata().uuid(), source.metadata().uuid());
    assert_ne!(cloned.metadata().location(), source.metadata().location());
    assert_eq!(data_home(cloned.metadata()), home);
    assert_eq!(cloned.metadata().format_version(), fv);
    assert_eq!(cloned.metadata().current_snapshot_id(), Some(s1));
    assert_eq!(
        cloned
            .metadata()
            .properties()
            .get("owner")
            .map(String::as_str),
        Some("tester")
    );
    assert_eq!(ids(&cloned).await, [0, 1, 2]);

    // Each side changes on its own; the clone's new file is in the shared
    // data folder.
    let cl = format!("{WRITE_NS}.{c_name}");
    let (_, clone_files) = append(&c, &cl, 100..101).await;
    assert!(
        clone_files
            .iter()
            .all(|f| f.starts_with(&format!("{home}/"))),
        "{clone_files:?}"
    );
    append(&c, &s, 200..201).await;
    assert_eq!(ids(&c.load(&c_ident).await.unwrap()).await, [0, 1, 2, 100]);
    assert_eq!(ids(&c.load(&s_ident).await.unwrap()).await, [0, 1, 2, 200]);

    // A clone of the source as of s1.
    let old_name = format!("{s_name}_s1");
    let source = c.load(&s_ident).await.unwrap();
    let old = clone_as(&writer, &c, &source, &old_name, Some(s1)).await;
    assert_eq!(ids(&c.load(&old).await.unwrap()).await, [0, 1, 2]);

    // The source's sweep: without the group the clone's file is a candidate.
    let now = OrphanOptions {
        grace: Duration::ZERO,
        dry_run: true,
        ..Default::default()
    };
    let alone = remove_orphans(&m, &pins, None, &s, &now).await.unwrap();
    assert!(
        clone_files.iter().all(|f| alone.candidates.contains(f)),
        "{alone:?}"
    );
    let member = |table: &str, uuid: String| ShareMember {
        table: table.to_owned(),
        table_uuid: uuid,
        recorded: true,
    };
    let group = Members(vec![
        member(
            &format!("{WRITE_NS}.{c_name}"),
            c.load(&c_ident)
                .await
                .unwrap()
                .metadata()
                .uuid()
                .to_string(),
        ),
        member(
            &format!("{WRITE_NS}.{old_name}"),
            c.load(&old).await.unwrap().metadata().uuid().to_string(),
        ),
    ]);
    let grouped = remove_orphans(&m, &pins, Some(&group), &s, &now)
        .await
        .unwrap();
    assert!(
        clone_files.iter().all(|f| !grouped.candidates.contains(f)),
        "{grouped:?}"
    );
    // A recorded member the sweep cannot read stops it before it deletes.
    let unreadable = Members(vec![member(
        &format!("{WRITE_NS}.{s_name}_gone"),
        uuid::Uuid::now_v7().to_string(),
    )]);
    let e = remove_orphans(
        &m,
        &pins,
        Some(&unreadable),
        &s,
        &OrphanOptions {
            dry_run: false,
            ..now.clone()
        },
    )
    .await
    .unwrap_err();
    assert!(e.to_string().contains(ORPHAN_ABORTED), "{e}");
    // The real sweep with the group: both clones still read every row.
    remove_orphans(
        &m,
        &pins,
        Some(&group),
        &s,
        &OrphanOptions {
            dry_run: false,
            ..now.clone()
        },
    )
    .await
    .unwrap();
    assert_eq!(ids(&c.load(&c_ident).await.unwrap()).await, [0, 1, 2, 100]);
    assert_eq!(ids(&c.load(&old).await.unwrap()).await, [0, 1, 2]);

    // The source goes (its files stay); the clones read on.
    writer.drop_table(&s_ident).await.unwrap();
    assert_eq!(ids(&c.load(&c_ident).await.unwrap()).await, [0, 1, 2, 100]);
    assert_eq!(ids(&c.load(&old).await.unwrap()).await, [0, 1, 2]);
    for t in [c_ident, old] {
        writer.drop_table(&t).await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the catalog stack (engine/catalog-stack)"]
async fn v2_clones_share_files_and_change_independently() {
    clones_share_files_and_change_independently(FormatVersion::V2).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the catalog stack (engine/catalog-stack)"]
async fn v3_clones_share_files_and_change_independently() {
    clones_share_files_and_change_independently(FormatVersion::V3).await;
}
