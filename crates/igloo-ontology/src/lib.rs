//! Declarative ontology models and validated graph operations.
pub mod graph;
pub mod spec;
pub mod validator;

pub use graph::{OntologyGraph, ResolvedLink, MAX_PATH_DEPTH};
pub use spec::*;
pub use validator::{validate, OntologyError, Result};

#[cfg(test)]
mod tests {
    use super::*;

    const EXAMPLE: &str = r#"
[objects.Asset]
table = "demo.public.assets"
primary_key = "symbol"
[objects.Asset.properties.symbol]
column = "symbol"
concept = "AssetClass"
[objects.Candle]
table = "demo.public.candles"
primary_key = "id"
[objects.Candle.properties.id]
column = "id"
[objects.Candle.properties.symbol]
column = "asset_symbol"
[links.candles]
from = "Asset"
to = "Candle"
cardinality = "one_to_many"
[[links.candles.join_keys]]
from = "symbol"
to = "symbol"
[metrics.count]
object = "Asset"
expr = "count(*)"
[taxonomies.assets.nodes.AssetClass]
members = ["BTC"]
[taxonomies.assets.nodes.Platform]
parent = "AssetClass"
members = ["SOL", "ETH"]
[taxonomies.assets.nodes.Child]
parent = "Platform"
members = ["ETH", "AVAX"]
"#;

    #[test]
    fn valid_graph_expands_and_resolves_lineage() -> Result<()> {
        let graph = OntologyGraph::new(OntologySpec::from_toml(EXAMPLE)?)?;
        assert_eq!(graph.expand_concept("Platform")?, ["AVAX", "ETH", "SOL"]);
        assert_eq!(
            graph.physical_tables_for_concept("AssetClass"),
            ["demo.public.assets"]
        );
        let hops = vec!["candles".to_owned()];
        let path = graph.resolve_path("Asset", &hops)?;
        assert_eq!(path[0].link.to, "Candle");
        assert!(graph.resolve_path("Candle", &hops).is_err());
        assert!(graph
            .resolve_path("Asset", &vec!["candles".into(); 5])
            .is_err());
        let summary = graph.compact_summary().to_string();
        assert!(!summary.contains("demo.public"));
        assert!(!summary.contains("count(*)"));
        Ok(())
    }

    #[test]
    fn rejects_cycles_missing_keys_and_invalid_targets() -> Result<()> {
        let mut spec = OntologySpec::from_toml(EXAMPLE)?;
        spec.taxonomies
            .get_mut("assets")
            .ok_or_else(|| OntologyError::Invalid("fixture".into()))?
            .nodes
            .get_mut("AssetClass")
            .ok_or_else(|| OntologyError::Invalid("fixture".into()))?
            .parent = Some("Child".into());
        assert!(validate(&spec).is_err());
        let mut spec = OntologySpec::from_toml(EXAMPLE)?;
        spec.objects
            .get_mut("Asset")
            .ok_or_else(|| OntologyError::Invalid("fixture".into()))?
            .primary_key = PrimaryKey::Single("absent".into());
        assert!(validate(&spec).is_err());
        let mut spec = OntologySpec::from_toml(EXAMPLE)?;
        spec.links
            .get_mut("candles")
            .ok_or_else(|| OntologyError::Invalid("fixture".into()))?
            .join_keys[0]
            .to = "absent".into();
        assert!(validate(&spec).is_err());
        let mut spec = OntologySpec::from_toml(EXAMPLE)?;
        spec.metrics
            .get_mut("count")
            .ok_or_else(|| OntologyError::Invalid("fixture".into()))?
            .object = "absent".into();
        assert!(validate(&spec).is_err());
        assert!(
            OntologySpec::from_toml(&format!("{EXAMPLE}\n[objects.Asset]\ntable = 'x'\n")).is_err()
        );
        Ok(())
    }
    #[test]
    fn composite_keys_paths_and_summary() -> Result<()> {
        let input = EXAMPLE
            .replace(
                "primary_key = \"symbol\"",
                "primary_key = [\"symbol\", \"region\"]",
            )
            .replace(
                "[objects.Candle]",
                "[objects.Asset.properties.region]\ncolumn = \"region\"\n[objects.Candle]",
            )
            .replace(
                "[metrics.count]",
                "[[links.candles.join_keys]]\nfrom = \"region\"\nto = \"symbol\"\n[metrics.count]",
            );
        let spec = OntologySpec::from_toml(&input)?;
        assert_eq!(
            spec.objects["Asset"].primary_key.properties(),
            ["symbol", "region"]
        );
        let graph = OntologyGraph::new(spec.clone())?;
        assert_eq!(graph.shortest_path("Asset", "Candle")?, ["candles"]);
        assert!(graph.shortest_path("Candle", "Asset").is_err());
        let summary = graph.compact_summary();
        assert_eq!(summary["metrics"][0]["object"], "Asset");
        assert_eq!(summary["concepts"]["Platform"], "AssetClass");
        let mut incomplete = spec.clone();
        if let Some(link) = incomplete.links.get_mut("candles") {
            link.join_keys.pop();
        }
        assert!(validate(&incomplete).is_err());
        let mut duplicate = spec;
        if let Some(object) = duplicate.objects.get_mut("Asset") {
            object.primary_key = PrimaryKey::Composite(vec!["symbol".into(), "symbol".into()]);
        }
        assert!(validate(&duplicate).is_err());
        Ok(())
    }
}
