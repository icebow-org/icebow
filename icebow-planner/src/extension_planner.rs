use std::sync::Arc;

use async_trait::async_trait;
use datafusion::{
    error::DataFusionError,
    execution::SessionState,
    logical_expr::{LogicalPlan, UserDefinedLogicalNode},
    physical_plan::ExecutionPlan,
    physical_planner::{ExtensionPlanner, PhysicalPlanner},
};

use crate::{logical_plan::merge::MergeIntoSink, physical_plan::MergeIntoSinkExec};

#[derive(Debug, Default)]
pub struct IcebowExtensionPlanner {}

#[async_trait]
impl ExtensionPlanner for IcebowExtensionPlanner {
    async fn plan_extension(
        &self,
        planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        _logical_inputs: &[&LogicalPlan],
        _physical_inputs: &[Arc<dyn ExecutionPlan>],
        session_state: &SessionState,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>, DataFusionError> {
        if let Some(plan) = node.as_any().downcast_ref::<MergeIntoSink>() {
            let input = planner
                .create_physical_plan(&plan.input, session_state)
                .await?;
            Ok(Some(Arc::new(MergeIntoSinkExec::new(
                input,
                plan.target.clone(),
                plan.schema.clone(),
            ))))
        } else {
            Ok(None)
        }
    }
}
