//! Zero-copy clones (grammar/ddl.md §3, NSQL-DDL-029).
//!
//! A clone is a new table whose first snapshot holds the source's data
//! files where they are. Only metadata is written:
//!
//! - the source snapshot's manifests, copied byte for byte under the
//!   clone's own `metadata/` (a manifest does not name its own location);
//! - a manifest list for those copies, with the snapshot's ID, sequence
//!   number and first row ID;
//! - the clone's metadata file: the source's schemas, partition specs, sort
//!   orders and properties, a new table UUID, the clone's location and the
//!   one snapshot.
//!
//! The data files stay in the source's data home ([`data_home`]), which the
//! clone records as its own `write.data.path`: the catalog vends the clone
//! credentials for it, and every later write of the clone lands there too.
//! The tables sharing a data home are one share group; the orphan sweep of
//! the table that owns the folder keeps what any member references
//! ([`crate::orphan::SharedFiles`]).
//!
//! A clone starts without history: its one snapshot has no parent, and its
//! metadata log, statistics files and change records are empty. A source
//! whose live files are not all under its data home is refused: the clone
//! could not read them.

use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

use iceberg::io::FileIO;
use iceberg::spec::{FormatVersion, Manifest, ManifestListWriter, TableMetadata};
use iceberg::table::Table;
use iceberg::{Error, ErrorKind, Result};
use serde_json::{Value, json};

use crate::changes::CHANGES_PROPERTY;

/// The table property naming where new data files go.
pub const DATA_PATH: &str = "write.data.path";
/// The table property naming where new metadata files go; a clone keeps
/// its metadata in its own location, so it never inherits one.
const METADATA_PATH: &str = "write.metadata.path";

/// Where `md`'s data files go: `write.data.path`, else `<location>/data`,
/// without a trailing slash.
pub fn data_home(md: &TableMetadata) -> String {
    match md.properties().get(DATA_PATH) {
        Some(path) if !path.trim().is_empty() => path.trim_end_matches('/').to_owned(),
        _ => format!("{}/data", md.location().trim_end_matches('/')),
    }
}

/// What the clone is made of.
#[derive(Debug, Clone, Default)]
pub struct CloneSpec {
    /// The source snapshot the clone starts from; `None` for its current
    /// one (a source without snapshots makes an empty clone).
    pub snapshot_id: Option<i64>,
    /// With `snapshot_id`: read the snapshot with the schema it was written
    /// with, as time travel does. Otherwise the current schema.
    pub snapshot_schema: bool,
    /// The clone's location, without a trailing slash.
    pub location: String,
    /// Properties set (`Some`) or removed (`None`) on the clone.
    pub properties: BTreeMap<String, Option<String>>,
}

/// The clone [`write_clone`] wrote.
#[derive(Debug, Clone)]
pub struct WrittenClone {
    /// The clone's metadata file, to register under its name.
    pub metadata_location: String,
    pub table_uuid: uuid::Uuid,
    /// The data home the clone shares with its source.
    pub data_home: String,
    /// The snapshot the clone starts from.
    pub snapshot_id: Option<i64>,
    /// Every file `write_clone` wrote, for removal when the clone is not
    /// registered.
    pub written: Vec<String>,
}

fn unsupported(msg: impl Into<String>) -> Error {
    Error::new(ErrorKind::FeatureUnsupported, msg.into())
}

fn invalid(msg: impl Into<String>) -> Error {
    Error::new(ErrorKind::DataInvalid, msg.into())
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or_default()
}

/// Writes a zero-copy clone of `source` under `spec.location` with `io`,
/// which must write there. Nothing is registered: the caller registers
/// [`WrittenClone::metadata_location`] and removes
/// [`WrittenClone::written`] when it does not.
pub async fn write_clone(source: &Table, io: &FileIO, spec: &CloneSpec) -> Result<WrittenClone> {
    let md = source.metadata();
    let home = data_home(md);
    let location = spec.location.trim_end_matches('/').to_owned();
    if location.is_empty() {
        return Err(invalid("a clone needs a location"));
    }
    let snapshot = match spec.snapshot_id {
        Some(id) => Some(
            md.snapshot_by_id(id)
                .cloned()
                .ok_or_else(|| invalid(format!("the source holds no snapshot {id}")))?,
        ),
        None => md.current_snapshot().cloned(),
    };
    let mut clone = WrittenClone {
        metadata_location: String::new(),
        table_uuid: uuid::Uuid::now_v7(),
        data_home: home.clone(),
        snapshot_id: snapshot.as_ref().map(|s| s.snapshot_id()),
        written: vec![],
    };
    let result = write(source, io, spec, &location, snapshot.as_ref(), &mut clone).await;
    if result.is_err() {
        remove_written(io, &clone.written).await;
    }
    result.map(|()| clone)
}

/// Removes what a clone wrote; what is gone already is fine.
pub async fn remove_written(io: &FileIO, written: &[String]) {
    for path in written {
        if let Err(e) = io.delete(path).await {
            log::warn!("a clone's file could not be removed ({:?})", e.kind());
        }
    }
}

async fn write(
    source: &Table,
    io: &FileIO,
    spec: &CloneSpec,
    location: &str,
    snapshot: Option<&iceberg::spec::SnapshotRef>,
    clone: &mut WrittenClone,
) -> Result<()> {
    let md = source.metadata();
    let home = format!("{}/", clone.data_home);
    let mut manifest_list = None;
    if let Some(snapshot) = snapshot {
        let list = source.manifest_list_reader(snapshot).load().await?;
        let mut copies = Vec::with_capacity(list.entries().len());
        for (i, entry) in list.entries().iter().enumerate() {
            let bytes = source
                .file_io()
                .new_input(&entry.manifest_path)?
                .read()
                .await?;
            let manifest = Manifest::parse_avro(&bytes)?;
            for e in manifest.entries() {
                let path = e.data_file().file_path();
                if e.is_alive() && !same_store_prefix(path, &home) {
                    return Err(unsupported(format!(
                        "the table holds a file outside its data folder ({}), which a \
                         clone cannot read",
                        file_name(path)
                    )));
                }
            }
            let copy = format!("{location}/metadata/{}-m{i}.avro", uuid::Uuid::now_v7());
            io.new_output(&copy)?.write(bytes).await?;
            clone.written.push(copy.clone());
            let mut copied = entry.clone();
            copied.manifest_path = copy;
            copies.push(copied);
        }
        let path = format!(
            "{location}/metadata/snap-{}-1-{}.avro",
            snapshot.snapshot_id(),
            uuid::Uuid::now_v7()
        );
        let out = io.new_output(&path)?.writer().await?;
        let mut writer = match md.format_version() {
            FormatVersion::V1 => ManifestListWriter::v1(out, snapshot.snapshot_id(), None),
            FormatVersion::V2 => ManifestListWriter::v2(
                out,
                snapshot.snapshot_id(),
                None,
                snapshot.sequence_number(),
            ),
            FormatVersion::V3 => ManifestListWriter::v3(
                out,
                snapshot.snapshot_id(),
                None,
                snapshot.sequence_number(),
                snapshot.first_row_id(),
            ),
        };
        clone.written.push(path.clone());
        writer.add_manifests(copies.into_iter())?;
        writer.close().await?;
        manifest_list = Some(path);
    }

    let mut v = serde_json::to_value(md).map_err(|e| invalid(e.to_string()))?;
    let obj = v
        .as_object_mut()
        .ok_or_else(|| invalid("table metadata is not an object"))?;
    obj.insert("table-uuid".into(), json!(clone.table_uuid.to_string()));
    obj.insert("location".into(), json!(location));
    obj.insert("last-updated-ms".into(), json!(now_ms()));
    obj.insert("metadata-log".into(), json!([]));
    obj.insert("statistics".into(), json!([]));
    obj.insert("partition-statistics".into(), json!([]));
    match (snapshot, manifest_list) {
        (Some(snapshot), Some(list)) => {
            let mut s = snapshot_json(obj, snapshot.snapshot_id())?;
            let so = s
                .as_object_mut()
                .ok_or_else(|| invalid("a snapshot is not an object"))?;
            so.insert("manifest-list".into(), json!(list));
            so.remove("parent-snapshot-id");
            if let Some(Value::Object(summary)) = so.get_mut("summary") {
                summary.remove(CHANGES_PROPERTY);
            }
            obj.insert("snapshots".into(), json!([s]));
            obj.insert("current-snapshot-id".into(), json!(snapshot.snapshot_id()));
            obj.insert(
                "refs".into(),
                json!({"main": {"snapshot-id": snapshot.snapshot_id(), "type": "branch"}}),
            );
            obj.insert(
                "snapshot-log".into(),
                json!([{"snapshot-id": snapshot.snapshot_id(), "timestamp-ms": snapshot.timestamp_ms()}]),
            );
            if spec.snapshot_schema
                && let Some(schema_id) = snapshot.schema_id()
            {
                obj.insert("current-schema-id".into(), json!(schema_id));
            }
        }
        _ => {
            obj.insert("snapshots".into(), json!([]));
            obj.insert("refs".into(), json!({}));
            obj.insert("snapshot-log".into(), json!([]));
            obj.remove("current-snapshot-id");
        }
    }
    let props = obj
        .entry("properties")
        .or_insert_with(|| json!({}))
        .as_object_mut()
        .ok_or_else(|| invalid("table properties are not an object"))?;
    props.remove(METADATA_PATH);
    props.insert(DATA_PATH.into(), json!(clone.data_home));
    for (k, value) in &spec.properties {
        match value {
            Some(value) => props.insert(k.clone(), json!(value)),
            None => props.remove(k),
        };
    }
    // The catalog parses it as this: refuse what it would refuse.
    serde_json::from_value::<TableMetadata>(v.clone())
        .map_err(|e| invalid(format!("the clone's metadata is not valid: {e}")))?;
    let path = format!(
        "{location}/metadata/00000-{}.metadata.json",
        uuid::Uuid::now_v7()
    );
    let bytes = serde_json::to_vec(&v).map_err(|e| invalid(e.to_string()))?;
    io.new_output(&path)?.write(bytes.into()).await?;
    clone.written.push(path.clone());
    clone.metadata_location = path;
    Ok(())
}

/// The snapshot `id` of the serialized metadata.
fn snapshot_json(md: &serde_json::Map<String, Value>, id: i64) -> Result<Value> {
    md.get("snapshots")
        .and_then(Value::as_array)
        .and_then(|all| {
            all.iter()
                .find(|s| s.get("snapshot-id").and_then(Value::as_i64) == Some(id))
        })
        .cloned()
        .ok_or_else(|| invalid(format!("the source holds no snapshot {id}")))
}

/// `path` is under `prefix`, counting `s3a://` and `s3n://` as `s3://`.
fn same_store_prefix(path: &str, prefix: &str) -> bool {
    let n = |l: &str| {
        for alias in ["s3a://", "s3n://"] {
            if let Some(rest) = l.strip_prefix(alias) {
                return format!("s3://{rest}");
            }
        }
        l.to_owned()
    };
    n(path).starts_with(&n(prefix))
}

/// The last part of a path: errors never quote a storage location.
fn file_name(path: &str) -> &str {
    path.rsplit('/').next().unwrap_or(path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefixes_compare_across_s3_spellings() {
        assert!(same_store_prefix(
            "s3a://b/t/data/f.parquet",
            "s3://b/t/data/"
        ));
        assert!(same_store_prefix(
            "s3://b/t/data/x/f.parquet",
            "s3n://b/t/data/"
        ));
        assert!(!same_store_prefix(
            "s3://b/t/database/f.parquet",
            "s3://b/t/data/"
        ));
        assert!(!same_store_prefix(
            "s3://b/other/data/f.parquet",
            "s3://b/t/data/"
        ));
        assert_eq!(file_name("s3://b/t/data/f.parquet"), "f.parquet");
    }
}
