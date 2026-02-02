use std::{collections::HashMap, fmt, hash::Hash, sync::Arc};

use datafusion::{
    arrow::datatypes::{DataType, Field},
    common::{self, DFSchema, DFSchemaRef},
    logical_expr::{Expr, LogicalPlan, UserDefinedLogicalNodeCore},
};
use datafusion_iceberg::DataFusionTable;

#[derive(Debug, Clone)]
pub struct MergeIntoSink {
    pub input: Arc<LogicalPlan>,
    pub target: DataFusionTable,
    pub schema: DFSchemaRef,
}

impl MergeIntoSink {
    pub fn new(input: Arc<LogicalPlan>, target: DataFusionTable) -> common::Result<Self> {
        let field = Field::new("Rows upserted", DataType::Int64, false);
        let schema = DFSchema::new_with_metadata(vec![(None, Arc::new(field))], HashMap::new())?;

        Ok(Self {
            input,
            target,
            schema: Arc::new(schema),
        })
    }
}

impl UserDefinedLogicalNodeCore for MergeIntoSink {
    fn name(&self) -> &str {
        "MergeIntoSink"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "MergeIntoSink")
    }

    fn with_exprs_and_inputs(
        &self,
        _exprs: Vec<Expr>,
        mut inputs: Vec<LogicalPlan>,
    ) -> common::Result<Self> {
        Ok(Self {
            input: Arc::new(inputs.remove(0)),
            target: self.target.clone(),
            schema: self.schema.clone(),
        })
    }
}

impl Hash for MergeIntoSink {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        "MergeIntoSink".hash(state);
        self.input.hash(state);
        self.target.schema.hash(state);
    }
}

impl PartialEq for MergeIntoSink {
    fn eq(&self, other: &Self) -> bool {
        self.input == other.input && self.target.schema == other.target.schema
    }
}

impl Eq for MergeIntoSink {}

impl PartialOrd for MergeIntoSink {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        match self.input.partial_cmp(&other.input) {
            Some(core::cmp::Ordering::Equal) => {}
            ord => return ord,
        }
        self.target
            .schema
            .fields
            .partial_cmp(&other.target.schema.fields)
    }
}
