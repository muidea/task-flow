use crate::messages::{
    MigrationExecuteMsg, NodeHealthChangedEvent, TaskPendingEvent, extract_payload,
};
use modorch::{prelude::*, *};
use std::sync::Arc;
use taskflow_proto::{
    MigrateTaskRequest, MigrationMode, NodeAdminStatus, NodeHealthStatus, TaskListQuery,
    topics::{MIGRATION_EXECUTE, NODE_HEALTH_CHANGED, TASK_PENDING},
};
use taskflow_storage::TaskFlowRepo;

pub fn auto_scheduler_descriptor() -> ComponentDescriptor {
    let mut desc = ComponentDescriptor::new(ComponentRef::module("auto-scheduler"));
    desc.requires = vec![ComponentRef::initiator("storage")];
    desc.optional = vec![
        ComponentRef::module("node-registry"),
        ComponentRef::module("migration-orchestrator"),
    ];
    desc.execution = ExecutionPolicy::Serial;
    desc
}

pub struct AutoSchedulerFactory;

impl ModuleFactory for AutoSchedulerFactory {
    fn descriptor(&self) -> ComponentDescriptor {
        auto_scheduler_descriptor()
    }

    fn create(&self, _config: &ComponentConfig) -> FrameworkResult<Box<dyn Module>> {
        Ok(Box::new(AutoSchedulerModule { repo_handle: None }))
    }
}

pub struct AutoSchedulerModule {
    repo_handle: Option<ServiceHandle<TaskFlowRepo>>,
}

#[async_trait]
impl Lifecycle for AutoSchedulerModule {
    async fn setup(&mut self, ctx: &SetupContext) -> FrameworkResult<()> {
        let repo = ctx
            .services
            .get::<TaskFlowRepo>(&ComponentRef::initiator("storage"), "repo")?;
        self.repo_handle = Some(repo);
        Ok(())
    }

    async fn teardown(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        self.repo_handle.take();
        Ok(())
    }
}

#[async_trait]
impl Module for AutoSchedulerModule {
    fn descriptor(&self) -> ComponentDescriptor {
        auto_scheduler_descriptor()
    }

    fn handlers(&mut self) -> FrameworkResult<Option<HandlerRegistration>> {
        let repo_handle = self.repo_handle.clone().ok_or_else(|| {
            FrameworkError::ServiceUnavailable("storage repo handle missing".into())
        })?;
        let target = ComponentRef::module("auto-scheduler");
        Ok(Some(HandlerRegistration::Serial {
            handler: Box::new(AutoSchedulerHandler { repo_handle }),
            subscriptions: vec![
                SubscriptionSpec::new(400, target.clone(), TASK_PENDING),
                SubscriptionSpec::new(401, target, NODE_HEALTH_CHANGED),
            ],
        }))
    }
}

struct AutoSchedulerHandler {
    repo_handle: ServiceHandle<TaskFlowRepo>,
}

#[async_trait]
impl SerialHandler for AutoSchedulerHandler {
    async fn handle(
        &mut self,
        ctx: &HandlerContext,
        message: MessageEnvelope,
    ) -> FrameworkResult<HandlerReply> {
        let lease = self.repo_handle.acquire()?;
        match message.topic.as_str() {
            TASK_PENDING => {
                let ev = extract_payload::<TaskPendingEvent>(&message)?;
                if let Ok(nodes) = lease.list_nodes().await {
                    let best = nodes
                        .into_iter()
                        .filter(|n| {
                            n.node.admin_status == NodeAdminStatus::Online
                                && n.node.health_status == NodeHealthStatus::Healthy
                                && n.available_slots >= ev.required_slots
                                && n.disk_free_mb >= ev.disk_quota_mb as i64
                        })
                        .max_by_key(|n| {
                            let tag_hits = ev
                                .affinity_tags
                                .iter()
                                .filter(|t| n.node.capability_tags.contains(t))
                                .count();
                            (tag_hits, n.available_slots)
                        });
                    if let Some(target) = best {
                        let _ = ctx.event_hub.command(
                            MIGRATION_EXECUTE,
                            Destination::Component(ComponentRef::module("migration-orchestrator")),
                            MigrationExecuteMsg {
                                task_id: ev.task_id.clone(),
                                req: MigrateTaskRequest {
                                    target_node_id: Some(target.node.node_id),
                                    mode: MigrationMode::LiveCheckpoint,
                                    operator: "auto-scheduler".into(),
                                    reason: "Phase-2 automated initial dispatch".into(),
                                    force_takeover: false,
                                },
                            },
                            MessageOptions {
                                lane_key: Some(ev.task_id.clone()),
                                ..Default::default()
                            },
                        );
                    }
                }
            }
            NODE_HEALTH_CHANGED => {
                let ev = extract_payload::<NodeHealthChangedEvent>(&message)?;
                if ev.new_health == NodeHealthStatus::Unreachable {
                    if let Ok(hosted) = lease
                        .list_tasks(&TaskListQuery {
                            node_id: Some(ev.node_id.clone()),
                            ..Default::default()
                        })
                        .await
                    {
                        if let Ok(nodes) = lease.list_nodes().await {
                            for task in hosted {
                                if task.status.is_terminal() {
                                    continue;
                                }
                                if let Some(target) = nodes.iter().find(|n| {
                                    n.node.node_id != ev.node_id
                                        && n.node.admin_status == NodeAdminStatus::Online
                                        && n.node.health_status == NodeHealthStatus::Healthy
                                        && n.available_slots >= task.required_slots
                                        && n.disk_free_mb >= task.disk_quota_mb as i64
                                }) {
                                    let _ = ctx.event_hub.command(
                                        MIGRATION_EXECUTE,
                                        Destination::Component(ComponentRef::module(
                                            "migration-orchestrator",
                                        )),
                                        MigrationExecuteMsg {
                                            task_id: task.task_id.clone(),
                                            req: MigrateTaskRequest {
                                                target_node_id: Some(target.node.node_id.clone()),
                                                mode: MigrationMode::LiveCheckpoint,
                                                operator: "auto-scheduler".into(),
                                                reason: format!(
                                                    "Failover from unreachable node {}",
                                                    ev.node_id
                                                ),
                                                force_takeover: true,
                                            },
                                        },
                                        MessageOptions {
                                            lane_key: Some(task.task_id.clone()),
                                            ..Default::default()
                                        },
                                    );
                                }
                            }
                        }
                    }
                }
            }
            _ => {}
        }
        Ok(Arc::new(()))
    }
}
