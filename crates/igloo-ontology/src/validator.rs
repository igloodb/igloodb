use std::collections::BTreeSet;

use thiserror::Error;

use crate::spec::OntologySpec;

#[derive(Debug, Error)]
pub enum OntologyError {
    #[error("invalid ontology TOML: {0}")]
    Parse(#[from] toml::de::Error),
    #[error("invalid ontology: {0}")]
    Invalid(String),
    #[error("unknown concept: {0}")]
    UnknownConcept(String),
    #[error("unknown object: {0}")]
    UnknownObject(String),
    #[error("invalid path: {0}")]
    InvalidPath(String),
}

pub type Result<T> = std::result::Result<T, OntologyError>;

impl OntologySpec {
    pub fn from_toml(input: &str) -> Result<Self> {
        let spec = toml::from_str(input)?;
        validate(&spec)?;
        Ok(spec)
    }
}

fn invalid(message: impl Into<String>) -> OntologyError {
    OntologyError::Invalid(message.into())
}

fn nonempty(value: &str, what: &str) -> Result<()> {
    if value.trim().is_empty() {
        return Err(invalid(format!("{what} must not be empty")));
    }
    Ok(())
}

/// Validate structural integrity before the graph is made available to callers.
pub fn validate(spec: &OntologySpec) -> Result<()> {
    for (name, object) in &spec.objects {
        nonempty(name, "object name")?;
        nonempty(&object.table, "physical table")?;
        let keys = object.primary_key.properties();
        if keys.is_empty() {
            return Err(invalid(format!("object {name}: primary key is empty")));
        }
        let mut seen = BTreeSet::new();
        for key in keys {
            nonempty(key, "primary key")?;
            if !seen.insert(key) {
                return Err(invalid(format!(
                    "object {name}: duplicate primary key property {key}"
                )));
            }
            let pk = object.properties.get(key).ok_or_else(|| {
                invalid(format!(
                    "object {name}: primary key property {key} is missing"
                ))
            })?;
            if pk.column.as_deref().is_none_or(|c| c.trim().is_empty()) || pk.expr.is_some() {
                return Err(invalid(format!(
                    "object {name}: primary key must be column-backed"
                )));
            }
        }
        for (property, definition) in &object.properties {
            nonempty(property, "property name")?;
            match (&definition.column, &definition.expr) {
                (Some(column), None) => nonempty(column, "property column")?,
                (None, Some(expr)) => nonempty(expr, "property expression")?,
                _ => {
                    return Err(invalid(format!(
                    "object {name}, property {property}: exactly one of column or expr is required"
                )))
                }
            }
        }
    }
    for (name, link) in &spec.links {
        nonempty(name, "link name")?;
        let from = spec
            .objects
            .get(&link.from)
            .ok_or_else(|| invalid(format!("link {name}: unknown source object {}", link.from)))?;
        let to = spec
            .objects
            .get(&link.to)
            .ok_or_else(|| invalid(format!("link {name}: unknown target object {}", link.to)))?;
        if link.join_keys.is_empty() {
            return Err(invalid(format!("link {name}: join keys are required")));
        }
        let mut pairs = BTreeSet::new();
        for key in &link.join_keys {
            if !pairs.insert((&key.from, &key.to)) {
                return Err(invalid(format!("link {name}: duplicate join key")));
            }
            for (object, property) in [(from, &key.from), (to, &key.to)] {
                if !object
                    .properties
                    .get(property)
                    .is_some_and(|p| p.column.is_some() && p.expr.is_none())
                {
                    return Err(invalid(format!(
                        "link {name}: join key {property} must be a column-backed property"
                    )));
                }
            }
        }
        // Claimed unique sides must include their declared primary key.
        use crate::spec::Cardinality::*;
        if matches!(link.cardinality, OneToOne | OneToMany)
            && !from
                .primary_key
                .properties()
                .iter()
                .all(|pk| link.join_keys.iter().any(|k| &k.from == pk))
        {
            return Err(invalid(format!(
                "link {name}: unique source side must join its primary key"
            )));
        }
        if matches!(link.cardinality, OneToOne | ManyToOne)
            && !to
                .primary_key
                .properties()
                .iter()
                .all(|pk| link.join_keys.iter().any(|k| &k.to == pk))
        {
            return Err(invalid(format!(
                "link {name}: unique target side must join its primary key"
            )));
        }
    }
    for (name, metric) in &spec.metrics {
        nonempty(name, "metric name")?;
        nonempty(&metric.expr, "metric expression")?;
        if !spec.objects.contains_key(&metric.object) {
            return Err(invalid(format!(
                "metric {name}: unknown object {}",
                metric.object
            )));
        }
    }
    let mut names = BTreeSet::new();
    for (name, taxonomy) in &spec.taxonomies {
        nonempty(name, "taxonomy name")?;
        for (node_name, node) in &taxonomy.nodes {
            nonempty(node_name, "taxonomy node name")?;
            if !names.insert(node_name) {
                return Err(invalid(format!("duplicate taxonomy node {node_name}")));
            }
            for member in &node.members {
                nonempty(member, "taxonomy member")?;
            }
        }
        let mut completed = BTreeSet::new();
        for node_name in taxonomy.nodes.keys() {
            let mut path = Vec::new();
            let mut current = node_name.as_str();
            let mut active = BTreeSet::new();
            loop {
                if completed.contains(current) {
                    break;
                }
                if !active.insert(current) {
                    return Err(invalid(format!("taxonomy {name}: cycle at {current}")));
                }
                path.push(current);
                let entry = taxonomy
                    .nodes
                    .get(current)
                    .ok_or_else(|| invalid(format!("taxonomy {name}: unknown parent {current}")))?;
                match entry.parent.as_deref() {
                    Some(parent) => current = parent,
                    None => break,
                }
            }
            completed.extend(path);
        }
    }
    Ok(())
}
