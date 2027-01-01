//! The semantic model as the app builds it from Ossie metadata: only what
//! compilation reads. The app owns the model (parsing, member metadata,
//! distribution metrics such as `median_of_revenue`); it sends every metric a
//! plan can name already resolved, so the engine never invents one.

use serde::Deserialize;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Model {
    pub fingerprint: String,
    pub datasets: Vec<Dataset>,
    #[serde(default)]
    pub metrics: Vec<Metric>,
    #[serde(default)]
    pub relationships: Vec<Relationship>,
    #[serde(default)]
    pub named_filters: Vec<NamedFilter>,
    #[serde(default)]
    pub conformed_dimensions: Vec<Vec<String>>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Dataset {
    pub name: String,
    pub source: String,
    #[serde(default)]
    pub fields: Vec<Field>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FieldKind {
    Fact,
    Dimension,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Field {
    pub name: String,
    pub dataset: String,
    pub expression: String,
    pub kind: FieldKind,
    #[serde(default)]
    pub is_time: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Additivity {
    Additive,
    SemiAdditive,
    NonAdditive,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Metric {
    pub name: String,
    pub expression: String,
    pub base_dataset: String,
    #[serde(default)]
    pub datatype: Option<String>,
    pub additivity: Additivity,
    #[serde(default)]
    pub default_time_dimension: Option<String>,
    #[serde(default)]
    pub allowed_dimensions: Vec<String>,
    #[serde(default)]
    pub non_additive_dimensions: Vec<String>,
    #[serde(default)]
    pub dependencies: Vec<String>,
    #[serde(default)]
    pub filters: Vec<String>,
    #[serde(default)]
    pub preferred_relationship_path: Vec<String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Relationship {
    pub name: String,
    pub from_dataset: String,
    pub to_dataset: String,
    pub from_columns: Vec<String>,
    pub to_columns: Vec<String>,
    pub cardinality: String,
    #[serde(default)]
    pub preferred: bool,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NamedFilter {
    pub name: String,
    pub expression: String,
    #[serde(default)]
    pub dataset: Option<String>,
}

impl Dataset {
    pub fn field(&self, name: &str) -> Option<&Field> {
        self.fields.iter().find(|f| f.name == name)
    }
}

impl Model {
    pub fn dataset(&self, name: &str) -> Option<&Dataset> {
        self.datasets.iter().find(|d| d.name == name)
    }

    pub fn metric(&self, name: &str) -> Option<&Metric> {
        self.metrics.iter().find(|m| m.name == name)
    }

    /// `dataset.field`, or a bare name that exactly one dataset declares.
    pub fn field(&self, name: &str) -> Option<&Field> {
        if let Some((dataset, bare)) = name.split_once('.') {
            return self.dataset(dataset).and_then(|d| d.field(bare));
        }
        let mut matches = self
            .datasets
            .iter()
            .flat_map(|d| d.fields.iter())
            .filter(|f| f.name == name);
        let first = matches.next()?;
        matches.next().is_none().then_some(first)
    }

    pub fn named_filter(&self, name: &str) -> Option<&NamedFilter> {
        self.named_filters.iter().find(|f| f.name == name)
    }
}
