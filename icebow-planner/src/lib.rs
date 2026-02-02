use std::{fmt::Debug, sync::Arc};

use async_trait::async_trait;
use datafusion::{
    common::tree_node::Transformed,
    error::DataFusionError,
    execution::{SessionState, context::QueryPlanner},
    logical_expr::{DdlStatement, Extension, LogicalPlan},
    physical_plan::ExecutionPlan,
    physical_planner::{DefaultPhysicalPlanner, PhysicalPlanner},
};
use datafusion_iceberg::planner::{
    CreateIcebergNamespace, CreateIcebergTable, CreateIcebergView, DropIcebergNamespace,
    DropIcebergTable, IcebergExtensionPlanner,
};

use crate::extension_planner::IcebowExtensionPlanner;

pub(crate) mod extension_planner;
pub(crate) mod logical_plan;
pub(crate) mod physical_plan;

pub struct IcebowQueryPlanner(DefaultPhysicalPlanner);

impl Debug for IcebowQueryPlanner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "IcebergQueryPlanner")
    }
}

impl Default for IcebowQueryPlanner {
    fn default() -> Self {
        Self::new()
    }
}

impl IcebowQueryPlanner {
    pub fn new() -> Self {
        IcebowQueryPlanner(DefaultPhysicalPlanner::with_extension_planners(vec![
            Arc::new(IcebergExtensionPlanner {}),
            Arc::new(IcebowExtensionPlanner {}),
        ]))
    }
}

#[async_trait]
impl QueryPlanner for IcebowQueryPlanner {
    async fn create_physical_plan(
        &self,
        logical_plan: &LogicalPlan,
        session_state: &SessionState,
    ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        self.0
            .create_physical_plan(logical_plan, session_state)
            .await
    }
}

pub fn transform_icebow_plan(
    node: LogicalPlan,
) -> Result<Transformed<LogicalPlan>, DataFusionError> {
    match node {
        LogicalPlan::Ddl(DdlStatement::CreateExternalTable(table)) => {
            if table.file_type.to_lowercase() == "iceberg" {
                Ok(Transformed::yes(LogicalPlan::Extension(Extension {
                    node: Arc::new(CreateIcebergTable(table)),
                })))
            } else {
                Ok(Transformed::no(LogicalPlan::Ddl(
                    DdlStatement::CreateExternalTable(table),
                )))
            }
        }
        LogicalPlan::Ddl(DdlStatement::CreateView(view)) => {
            Ok(Transformed::yes(LogicalPlan::Extension(Extension {
                node: Arc::new(CreateIcebergView(view)),
            })))
        }
        LogicalPlan::Ddl(DdlStatement::CreateCatalogSchema(schema)) => {
            Ok(Transformed::yes(LogicalPlan::Extension(Extension {
                node: Arc::new(CreateIcebergNamespace(schema)),
            })))
        }
        LogicalPlan::Ddl(DdlStatement::DropTable(table)) => {
            Ok(Transformed::yes(LogicalPlan::Extension(Extension {
                node: Arc::new(DropIcebergTable(table)),
            })))
        }
        LogicalPlan::Ddl(DdlStatement::DropCatalogSchema(schema)) => {
            Ok(Transformed::yes(LogicalPlan::Extension(Extension {
                node: Arc::new(DropIcebergNamespace(schema)),
            })))
        }
        _ => Ok(Transformed::no(node)),
    }
}
