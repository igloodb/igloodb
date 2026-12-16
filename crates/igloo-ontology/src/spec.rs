use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// Names are TOML table keys; ordered maps keep graph operations deterministic.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct OntologySpec {
    #[serde(default)]
    pub objects: BTreeMap<String, ObjectType>,
    #[serde(default)]
    pub links: BTreeMap<String, LinkType>,
    #[serde(default)]
    pub metrics: BTreeMap<String, MetricSpec>,
    #[serde(default)]
    pub taxonomies: BTreeMap<String, TaxonomySpec>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectType {
    /// Fully qualified physical table name.
    pub table: String,
    /// Name of a property, not a physical column.
    pub primary_key: PrimaryKey,
    pub properties: BTreeMap<String, PropertySpec>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(untagged)]
pub enum PrimaryKey {
    Single(String),
    Composite(Vec<String>),
}

impl PrimaryKey {
    pub fn properties(&self) -> &[String] {
        match self {
            Self::Single(name) => std::slice::from_ref(name),
            Self::Composite(names) => names,
        }
    }
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PropertySpec {
    pub column: Option<String>,
    pub expr: Option<String>,
    pub concept: Option<String>,
    pub unit: Option<String>,
    #[serde(default)]
    pub sensitivity: Sensitivity,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Sensitivity {
    #[default]
    Public,
    Internal,
    Pii,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LinkType {
    pub from: String,
    pub to: String,
    pub join_keys: Vec<JoinKey>,
    pub cardinality: Cardinality,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct JoinKey {
    /// Property names on the from and to objects respectively.
    pub from: String,
    pub to: String,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Cardinality {
    OneToOne,
    OneToMany,
    ManyToOne,
    ManyToMany,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MetricSpec {
    pub object: String,
    pub expr: String,
    pub description: Option<String>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaxonomySpec {
    #[serde(default)]
    pub nodes: BTreeMap<String, TaxonomyNode>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaxonomyNode {
    pub parent: Option<String>,
    #[serde(default)]
    pub members: Vec<String>,
}
