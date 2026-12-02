use std::collections::{BTreeMap, BTreeSet, VecDeque};

use serde::Serialize;

use crate::{validate, LinkType, OntologyError, OntologySpec, Result};

pub const MAX_PATH_DEPTH: usize = 4;

#[derive(Clone, Debug)]
pub struct OntologyGraph {
    spec: OntologySpec,
    children: BTreeMap<String, Vec<String>>,
}

#[derive(Clone, Debug)]
pub struct ResolvedLink<'a> {
    pub name: &'a str,
    pub link: &'a LinkType,
}

impl OntologyGraph {
    pub fn new(spec: OntologySpec) -> Result<Self> {
        validate(&spec)?;
        let mut children: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for taxonomy in spec.taxonomies.values() {
            for (name, node) in &taxonomy.nodes {
                if let Some(parent) = &node.parent {
                    children
                        .entry(parent.clone())
                        .or_default()
                        .push(name.clone());
                }
            }
        }
        Ok(Self { spec, children })
    }
    pub fn spec(&self) -> &OntologySpec {
        &self.spec
    }

    /// Expand a taxonomy node into its literal members and all descendants' members.
    pub fn expand_concept(&self, concept: &str) -> Result<Vec<String>> {
        let taxonomy = self
            .spec
            .taxonomies
            .values()
            .find(|t| t.nodes.contains_key(concept))
            .ok_or_else(|| OntologyError::UnknownConcept(concept.to_owned()))?;
        let mut pending = vec![concept];
        let mut result = BTreeSet::new();
        while let Some(current) = pending.pop() {
            if let Some(node) = taxonomy.nodes.get(current) {
                result.extend(node.members.iter().cloned());
                if let Some(children) = self.children.get(current) {
                    pending.extend(children.iter().map(String::as_str));
                }
            }
        }
        Ok(result.into_iter().collect())
    }

    /// Resolve an explicit directed path, rejecting disconnected links and long paths.
    pub fn resolve_path<'a>(
        &'a self,
        from: &str,
        links: &'a [String],
    ) -> Result<Vec<ResolvedLink<'a>>> {
        if !self.spec.objects.contains_key(from) {
            return Err(OntologyError::UnknownObject(from.to_owned()));
        }
        if links.len() > MAX_PATH_DEPTH {
            return Err(OntologyError::InvalidPath(format!(
                "maximum depth is {MAX_PATH_DEPTH}"
            )));
        }
        let mut current = from;
        let mut result = Vec::with_capacity(links.len());
        for name in links {
            let link = self
                .spec
                .links
                .get(name)
                .ok_or_else(|| OntologyError::InvalidPath(format!("unknown link {name}")))?;
            if link.from != current {
                return Err(OntologyError::InvalidPath(format!(
                    "link {name} does not originate at {current}"
                )));
            }
            current = &link.to;
            result.push(ResolvedLink { name, link });
        }
        Ok(result)
    }

    /// Find a shortest directed path within the configured depth bound.
    pub fn shortest_path(&self, from: &str, to: &str) -> Result<Vec<String>> {
        if !self.spec.objects.contains_key(from) {
            return Err(OntologyError::UnknownObject(from.to_owned()));
        }
        if !self.spec.objects.contains_key(to) {
            return Err(OntologyError::UnknownObject(to.to_owned()));
        }
        let mut queue = VecDeque::from([(from, Vec::<String>::new())]);
        let mut visited = BTreeSet::from([from]);
        while let Some((current, path)) = queue.pop_front() {
            if current == to {
                return Ok(path);
            }
            if path.len() == MAX_PATH_DEPTH {
                continue;
            }
            for (name, link) in &self.spec.links {
                if link.from == current && visited.insert(link.to.as_str()) {
                    let mut next = path.clone();
                    next.push(name.clone());
                    queue.push_back((&link.to, next));
                }
            }
        }
        Err(OntologyError::InvalidPath(format!(
            "no path from {from} to {to} within depth {MAX_PATH_DEPTH}"
        )))
    }

    /// Return physical tables whose properties declare this concept.
    pub fn physical_tables_for_concept(&self, concept: &str) -> Vec<String> {
        self.spec
            .objects
            .values()
            .filter(|o| {
                o.properties
                    .values()
                    .any(|p| p.concept.as_deref() == Some(concept))
            })
            .map(|o| o.table.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    /// A discovery summary: names and graph shape only, never SQL, table names or metadata.
    pub fn compact_summary(&self) -> serde_json::Value {
        #[derive(Serialize)]
        struct Edge<'a> {
            name: &'a str,
            from: &'a str,
            to: &'a str,
        }
        serde_json::json!({
            "objects": self.spec.objects.keys().collect::<Vec<_>>(),
            "links": self.spec.links.iter().map(|(name, link)| Edge { name, from: &link.from, to: &link.to }).collect::<Vec<_>>(),
            "metrics": self.spec.metrics.iter().map(|(name, metric)| serde_json::json!({"name": name, "object": metric.object})).collect::<Vec<_>>(),
            "concepts": self.spec.taxonomies.values().flat_map(|t| t.nodes.iter()).map(|(name, node)| (name, &node.parent)).collect::<BTreeMap<_, _>>()
        })
    }
}
