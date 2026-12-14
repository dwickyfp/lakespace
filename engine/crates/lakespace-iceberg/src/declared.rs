//! LakeSpace column declarations stored by Iceberg field ID.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, FieldRef, Fields, Schema as ArrowSchema};
use datafusion::parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use iceberg::{Error, ErrorKind, Result};

/// The table property holding [`DeclaredTypes`] as a JSON object from field
/// ID to type name, for example `{"3":"SMALLINT","4":"VARCHAR(20)"}`.
pub const DECLARED_TYPES: &str = "lakespace.declared-types";

/// A type narrower than the Iceberg type that stores it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Declared {
    /// Stored as `int`.
    SmallInt,
    /// Stored as `string`; at most this many characters.
    Varchar(u32),
}

impl fmt::Display for Declared {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Declared::SmallInt => f.write_str("SMALLINT"),
            Declared::Varchar(n) => write!(f, "VARCHAR({n})"),
        }
    }
}

impl Declared {
    fn parse(text: &str) -> Option<Self> {
        if text == "SMALLINT" {
            return Some(Declared::SmallInt);
        }
        let n = text.strip_prefix("VARCHAR(")?.strip_suffix(')')?;
        n.parse().ok().filter(|n| *n > 0).map(Declared::Varchar)
    }
}

/// Declared types by field ID.
pub type DeclaredTypes = BTreeMap<i32, Declared>;

/// The declared types of a table's properties. A property that does not
/// parse fails, so no write skips a check it should make.
pub fn declared_types(props: &HashMap<String, String>) -> Result<DeclaredTypes> {
    let Some(text) = crate::legacy::get(props, DECLARED_TYPES) else {
        return Ok(DeclaredTypes::new());
    };
    let bad = || {
        Error::new(
            ErrorKind::DataInvalid,
            format!("table property {DECLARED_TYPES} is not valid"),
        )
    };
    let raw: BTreeMap<String, String> = serde_json::from_str(text).map_err(|_| bad())?;
    raw.into_iter()
        .map(|(id, t)| {
            Ok((
                id.parse().map_err(|_| bad())?,
                Declared::parse(&t).ok_or_else(bad)?,
            ))
        })
        .collect()
}

/// The property value of `declared`; `None` when nothing is declared.
pub fn declared_property(declared: &DeclaredTypes) -> Option<String> {
    if declared.is_empty() {
        return None;
    }
    let raw: BTreeMap<String, String> = declared
        .iter()
        .map(|(id, t)| (id.to_string(), t.to_string()))
        .collect();
    serde_json::to_string(&raw).ok()
}

/// Read schema for a table: narrower SQL column declarations applied, and
/// top-level string columns read as `Utf8View`, LakeSpace's type for
/// `VARCHAR` (ADR-002), which filters, joins and groups faster than `Utf8`.
/// Strings inside nested types keep Iceberg's `Utf8`.
pub fn read_schema(
    schema: &iceberg::spec::Schema,
    properties: &HashMap<String, String>,
) -> Result<ArrowSchema> {
    let arrow = iceberg::arrow::schema_to_arrow_schema(schema)?;
    let types = declared_types(properties)?;
    let fields: Fields = arrow
        .fields()
        .iter()
        .map(|f| string_view(read_field(f, &types)))
        .collect();
    Ok(ArrowSchema::new_with_metadata(
        fields,
        arrow.metadata().clone(),
    ))
}

/// A top-level string column as `Utf8View`; any other column unchanged.
pub fn string_view(field: FieldRef) -> FieldRef {
    match field.data_type() {
        DataType::Utf8 | DataType::LargeUtf8 => {
            Arc::new(field.as_ref().clone().with_data_type(DataType::Utf8View))
        }
        _ => field,
    }
}

fn read_field(field: &FieldRef, types: &DeclaredTypes) -> FieldRef {
    let id = field
        .metadata()
        .get(PARQUET_FIELD_ID_META_KEY)
        .and_then(|v| v.parse::<i32>().ok());
    let declared = id.and_then(|id| types.get(&id));
    let data_type = match (field.data_type(), declared) {
        (DataType::Int32, Some(Declared::SmallInt)) => DataType::Int16,
        (DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View, Some(Declared::Varchar(n))) => {
            let mut field = field.as_ref().clone();
            field
                .metadata_mut()
                .insert("lakespace.varchar-length", n.to_string());
            return Arc::new(field);
        }
        (DataType::Struct(fields), _) => {
            DataType::Struct(fields.iter().map(|f| read_field(f, types)).collect())
        }
        (DataType::List(child), _) => DataType::List(read_field(child, types)),
        (DataType::LargeList(child), _) => DataType::LargeList(read_field(child, types)),
        (DataType::Map(child, ordered), _) => DataType::Map(read_field(child, types), *ordered),
        _ => return field.clone(),
    };
    Arc::new(field.as_ref().clone().with_data_type(data_type))
}

#[cfg(test)]
mod tests {
    use iceberg::spec::{ListType, NestedField, PrimitiveType, Schema, Type};

    use super::*;

    /// Top-level strings read as `Utf8View`, declared `VARCHAR(n)` too with
    /// its length kept; strings inside a list keep `Utf8`; other types and
    /// `SMALLINT` declarations are unchanged.
    #[test]
    fn top_level_strings_read_as_views() {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::optional(2, "name", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::optional(3, "code", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::optional(4, "small", Type::Primitive(PrimitiveType::Int)).into(),
                NestedField::optional(
                    5,
                    "tags",
                    Type::List(ListType::new(
                        NestedField::list_element(6, Type::Primitive(PrimitiveType::String), false)
                            .into(),
                    )),
                )
                .into(),
            ])
            .build()
            .unwrap();
        let properties = HashMap::from([(
            DECLARED_TYPES.to_string(),
            r#"{"3":"VARCHAR(4)","4":"SMALLINT"}"#.to_string(),
        )]);
        let read = read_schema(&schema, &properties).unwrap();
        let ty = |n: &str| read.field_with_name(n).unwrap().data_type().clone();
        assert_eq!(ty("id"), DataType::Int64);
        assert_eq!(ty("name"), DataType::Utf8View);
        assert_eq!(ty("code"), DataType::Utf8View);
        assert_eq!(
            read.field_with_name("code")
                .unwrap()
                .metadata()
                .get("lakespace.varchar-length")
                .map(String::as_str),
            Some("4")
        );
        assert_eq!(ty("small"), DataType::Int16);
        let DataType::List(item) = ty("tags") else {
            panic!("tags is a list")
        };
        assert_eq!(item.data_type(), &DataType::Utf8);
    }
}
