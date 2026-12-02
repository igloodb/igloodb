use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{
    lit, ColumnarValue, Expr, ExprSchemable, LogicalPlan, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, TypeSignature, Volatility,
};
use datafusion::optimizer::analyzer::AnalyzerRule;
use igloo_ontology::OntologyGraph;

#[derive(Debug)]
pub(crate) struct TaxonomyExpandRule(pub Arc<OntologyGraph>);

impl AnalyzerRule for TaxonomyExpandRule {
    fn name(&self) -> &str {
        "ontology_taxonomy_expand"
    }
    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> Result<LogicalPlan> {
        Ok(plan
            .transform_up_with_subqueries(|plan| {
                let inputs = plan.inputs();
                let mut schema = inputs
                    .first()
                    .map(|p| p.schema().as_ref().clone())
                    .unwrap_or_else(|| plan.schema().as_ref().clone());
                for input in inputs.iter().skip(1) {
                    schema.merge(input.schema());
                }
                plan.map_expressions(|expr| {
                    expr.transform_up(|expr| {
                        if let Expr::ScalarFunction(fun) = &expr {
                            if fun.name() == "is_a" {
                                let [value, Expr::Literal(
                                    datafusion::scalar::ScalarValue::Utf8(Some(concept)),
                                    _,
                                )] = fun.args.as_slice()
                                else {
                                    return Err(DataFusionError::Plan(
                                        "is_a requires a value and a literal concept name".into(),
                                    ));
                                };
                                let members = self
                                    .0
                                    .expand_concept(concept)
                                    .map_err(|e| DataFusionError::Plan(e.to_string()))?;
                                let replacement = if members.is_empty() {
                                    lit(false)
                                } else {
                                    let data_type = value.get_type(&schema)?;
                                    let list = members
                                        .into_iter()
                                        .map(|member| match data_type {
                                            DataType::Utf8View => {
                                                lit(datafusion::scalar::ScalarValue::Utf8View(
                                                    Some(member),
                                                ))
                                            }
                                            DataType::LargeUtf8 => {
                                                lit(datafusion::scalar::ScalarValue::LargeUtf8(
                                                    Some(member),
                                                ))
                                            }
                                            _ => lit(member),
                                        })
                                        .collect();
                                    value.clone().in_list(list, false)
                                };
                                return Ok(Transformed::yes(replacement));
                            }
                        }
                        Ok(Transformed::no(expr))
                    })
                })
            })?
            .data)
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct IsA {
    signature: Signature,
}
impl ScalarUDFImpl for IsA {
    fn name(&self) -> &str {
        "is_a"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }
    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> {
        Err(DataFusionError::Execution(
            "is_a must be rewritten by the ontology analyzer".into(),
        ))
    }
}
pub(crate) fn placeholder() -> ScalarUDF {
    let signature = Signature::one_of(
        vec![DataType::Utf8, DataType::Utf8View, DataType::LargeUtf8]
            .into_iter()
            .map(|t| TypeSignature::Exact(vec![t, DataType::Utf8]))
            .collect(),
        Volatility::Immutable,
    );
    ScalarUDF::from(IsA { signature })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::datafusion_engine::DataFusionEngine;
    use datafusion::arrow::array::StringArray;
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::catalog::memory::{MemoryCatalogProvider, MemorySchemaProvider};
    use datafusion::catalog::{CatalogProvider, SchemaProvider};
    use datafusion::datasource::MemTable;
    use datafusion::prelude::SessionContext;

    const SPEC: &str = r#"
[objects.Asset]
table = "demo.public.assets"
primary_key = "symbol"
[objects.Asset.properties.symbol]
column = "symbol"
concept = "Platform"
sensitivity = "pii"
[taxonomies.assets.nodes.Platform]
members = ["ETH", "SOL"]
[taxonomies.assets.nodes.Empty]
members = []
"#;

    #[tokio::test]
    async fn views_metadata_taxonomy_and_cache() -> crate::errors::Result<()> {
        let ctx = SessionContext::new();
        let source = Arc::new(MemoryCatalogProvider::new());
        let schema = Arc::new(MemorySchemaProvider::new());
        let arrow_schema = Arc::new(Schema::new(vec![Field::new(
            "symbol",
            DataType::Utf8,
            false,
        )]));
        let batch = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![Arc::new(StringArray::from(vec!["ETH", "BTC", "SOL"]))],
        )?;
        schema.register_table(
            "assets".into(),
            Arc::new(MemTable::try_new(arrow_schema, vec![vec![batch]])?),
        )?;
        source.register_schema("public", schema)?;
        ctx.register_catalog("demo", source);
        let engine = DataFusionEngine { ctx };
        engine.install_ontology(SPEC).await?;
        let frame = engine.ontology_object("Asset").await?;
        assert_eq!(
            frame
                .schema()
                .field(0)
                .metadata()
                .get("igloo.ontology.sensitivity")
                .map(String::as_str),
            Some("pii")
        );
        let rows = engine
            .query("SELECT symbol FROM ontology.Asset WHERE is_a(symbol, 'Platform')")
            .await?;
        assert_eq!(rows.iter().map(|b| b.num_rows()).sum::<usize>(), 2);
        assert_eq!(
            rows[0]
                .schema()
                .field(0)
                .metadata()
                .get("igloo.ontology.sensitivity")
                .map(String::as_str),
            Some("pii")
        );
        let plan = engine
            .ctx
            .sql("SELECT symbol FROM ontology.asset WHERE is_a(symbol, 'Platform')")
            .await?
            .into_optimized_plan()?;
        assert!(plan.display_indent().to_string().contains("ETH"));
        let empty = engine
            .query("SELECT symbol FROM ontology.public.\"Asset\" WHERE is_a(symbol, 'Empty')")
            .await?;
        assert_eq!(empty.iter().map(|b| b.num_rows()).sum::<usize>(), 0);
        assert!(engine
            .plan_read_query("SELECT * FROM ontology.asset")
            .await?
            .cache_key
            .is_none());
        assert!(engine.install_ontology(SPEC).await.is_err());
        Ok(())
    }
    #[tokio::test]
    async fn parquet_taxonomy_plan_keeps_pruning_filter() -> crate::errors::Result<()> {
        use datafusion::parquet::arrow::ArrowWriter;
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("assets.parquet");
        let arrow_schema = Arc::new(Schema::new(vec![Field::new(
            "symbol",
            DataType::Utf8,
            false,
        )]));
        let batch = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![Arc::new(StringArray::from(vec!["ETH", "BTC", "SOL"]))],
        )?;
        let mut writer = ArrowWriter::try_new(std::fs::File::create(&path)?, arrow_schema, None)?;
        writer.write(&batch)?;
        writer.close()?;
        let ctx = SessionContext::new();
        ctx.register_parquet("raw", path.to_string_lossy().as_ref(), Default::default())
            .await?;
        let source = Arc::new(MemoryCatalogProvider::new());
        let schema = Arc::new(MemorySchemaProvider::new());
        schema.register_table("assets".into(), ctx.table_provider("raw").await?)?;
        source.register_schema("public", schema)?;
        ctx.register_catalog("demo", source);
        let engine = DataFusionEngine { ctx };
        engine.install_ontology(SPEC).await?;
        let rows = engine
            .query("SELECT symbol FROM ontology.asset WHERE is_a(symbol, 'Platform')")
            .await?;
        assert_eq!(rows.iter().map(|batch| batch.num_rows()).sum::<usize>(), 2);
        let explain = engine
            .ctx
            .sql("EXPLAIN SELECT symbol FROM ontology.asset WHERE is_a(symbol, 'Platform')")
            .await?
            .collect()
            .await?;
        let text = datafusion::arrow::util::pretty::pretty_format_batches(&explain)?.to_string();
        assert!(text.contains("predicate="), "{text}");
        assert!(text.contains("pruning_predicate"), "{text}");
        Ok(())
    }
}
