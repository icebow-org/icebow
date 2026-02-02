use std::sync::Arc;

use datafusion::{
    common::DFSchemaRef,
    physical_expr::EquivalenceProperties,
    physical_plan::{
        DisplayAs, ExecutionPlan, Partitioning, PlanProperties,
        execution_plan::{Boundedness, EmissionType},
    },
};
use datafusion_iceberg::DataFusionTable;

#[derive(Debug)]
pub struct MergeIntoSinkExec {
    input: Arc<dyn ExecutionPlan>,
    target: DataFusionTable,
    schema: DFSchemaRef,
    properties: PlanProperties,
}

impl MergeIntoSinkExec {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        target: DataFusionTable,
        schema: DFSchemaRef,
    ) -> Self {
        let eq_properties = EquivalenceProperties::new(Arc::new((*schema.as_arrow()).clone()));
        let partitioning = Partitioning::UnknownPartitioning(1);
        let emission_type = EmissionType::Final;
        let boundedness = Boundedness::Bounded;

        let properties =
            PlanProperties::new(eq_properties, partitioning, emission_type, boundedness);
        Self {
            schema,
            input,
            target,
            properties,
        }
    }
}

impl ExecutionPlan for MergeIntoSinkExec {
    fn name(&self) -> &str {
        "MergeIntoSinkExec"
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn properties(&self) -> &PlanProperties {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self {
            input: children.into_iter().next().unwrap(),
            target: self.target.clone(),
            schema: self.schema.clone(),
            properties: self.properties.clone(),
        }))
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<datafusion::execution::TaskContext>,
    ) -> datafusion::error::Result<datafusion::execution::SendableRecordBatchStream> {
        todo!()
    }
}

impl DisplayAs for MergeIntoSinkExec {
    fn fmt_as(
        &self,
        _t: datafusion::physical_plan::DisplayFormatType,
        f: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        f.write_str("MergeIntoSinkExec")
    }
}
