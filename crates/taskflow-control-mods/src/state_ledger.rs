use crate::messages::{
    MigrationExecuteMsg, TaskActionMsg, TaskCreateMsg, TaskDeleteMsg, TaskHandoverMsg,
    TaskPendingEvent, TaskReportMsg, TaskStateCommitMsg, extract_payload, reply_result,
};
use modorch::{prelude::*, *};
use std::{num::NonZeroUsize, time::Duration};
use taskflow_proto::{
    AgentTaskActionRequest, MigrateTaskRequest, MigrationMode, NodeHealthStatus, TaskAction,
    TaskLifecycleStatus, TaskRuntimeSpec,
    topics::{
        CONTROL_TASKS_ACTION, CONTROL_TASKS_CREATE, CONTROL_TASKS_DELETE, CONTROL_TASKS_HANDOVER,
        CONTROL_TASKS_REPORT, CONTROL_TASKS_STATE_COMMIT, MIGRATION_EXECUTE, TASK_PENDING,
    },
};
use taskflow_storage::TaskFlowRepo;

pub fn state_ledger_descriptor() -> ComponentDescriptor {
    let mut desc = ComponentDescriptor::new(ComponentRef::module("state-ledger"));
    desc.requires = vec![ComponentRef::initiator("storage")];
    desc.execution = ExecutionPolicy::Dynamic {
        max_lanes: NonZeroUsize::new(2048).expect("non-zero"),
        idle_timeout: Duration::from_secs(300),
    };
    desc.failure = FailurePolicy::StopDependents;
    desc
}

pub struct StateLedgerFactory;

impl ModuleFactory for StateLedgerFactory {
    fn descriptor(&self) -> ComponentDescriptor {
        state_ledger_descriptor()
    }

    fn create(&self, _config: &ComponentConfig) -> FrameworkResult<Box<dyn Module>> {
        Ok(Box::new(StateLedgerModule {
            repo_handle: None,
            tasks: None,
            http: reqwest::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(15))
                .build()
                .map_err(|e| FrameworkError::InvalidConfig(e.to_string()))?,
        }))
    }
}

pub struct StateLedgerModule {
    repo_handle: Option<ServiceHandle<TaskFlowRepo>>,
    tasks: Option<TaskScheduler>,
    http: reqwest::Client,
}

#[async_trait]
impl Lifecycle for StateLedgerModule {
    async fn setup(&mut self, ctx: &SetupContext) -> FrameworkResult<()> {
        let repo = ctx
            .services
            .get::<TaskFlowRepo>(&ComponentRef::initiator("storage"), "repo")?;
        self.repo_handle = Some(repo);
        self.tasks = Some(ctx.tasks.clone());
        Ok(())
    }

    async fn quiesce(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        // Dynamic lanes drain through EventHub before teardown.
        Ok(())
    }

    async fn teardown(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        self.repo_handle.take();
        self.tasks.take();
        Ok(())
    }
}

#[async_trait]
impl Module for StateLedgerModule {
    fn descriptor(&self) -> ComponentDescriptor {
        state_ledger_descriptor()
    }

    fn handlers(&mut self) -> FrameworkResult<Option<HandlerRegistration>> {
        let repo_handle = self.repo_handle.clone().ok_or_else(|| {
            FrameworkError::ServiceUnavailable("storage repo handle missing".into())
        })?;
        let tasks = self
            .tasks
            .clone()
            .ok_or_else(|| FrameworkError::ServiceUnavailable("scheduler missing".into()))?;
        let http = self.http.clone();
        let target = ComponentRef::module("state-ledger");
        Ok(Some(HandlerRegistration::Dynamic {
            max_lanes: NonZeroUsize::new(2048).expect("non-zero"),
            idle_timeout: Duration::from_secs(300),
            factory: Box::new(move |_lane| {
                Ok(Box::new(StateLedgerHandler {
                    repo_handle: repo_handle.clone(),
                    tasks: tasks.clone(),
                    http: http.clone(),
                }) as Box<dyn SerialHandler>)
            }),
            subscriptions: vec![
                SubscriptionSpec::new(200, target.clone(), CONTROL_TASKS_CREATE),
                SubscriptionSpec::new(201, target.clone(), CONTROL_TASKS_ACTION),
                SubscriptionSpec::new(202, target.clone(), CONTROL_TASKS_STATE_COMMIT),
                SubscriptionSpec::new(203, target.clone(), CONTROL_TASKS_HANDOVER),
                SubscriptionSpec::new(204, target.clone(), CONTROL_TASKS_DELETE),
                SubscriptionSpec::new(205, target, CONTROL_TASKS_REPORT),
            ],
        }))
    }
}

struct StateLedgerHandler {
    repo_handle: ServiceHandle<TaskFlowRepo>,
    tasks: TaskScheduler,
    http: reqwest::Client,
}

#[async_trait]
impl SerialHandler for StateLedgerHandler {
    async fn handle(
        &mut self,
        ctx: &HandlerContext,
        message: MessageEnvelope,
    ) -> FrameworkResult<HandlerReply> {
        let lease = self.repo_handle.acquire()?;
        match message.topic.as_str() {
            CONTROL_TASKS_CREATE => {
                let msg = extract_payload::<TaskCreateMsg>(&message)?;
                let assigned_node = msg.req.assigned_node_id.clone();
                let res = lease
                    .create_task(msg.req.clone(), msg.idempotency_key.as_deref())
                    .await;
                match res {
                    Ok((task, created)) => {
                        if created {
                            if let Some(target_node) = assigned_node {
                                // Dispatch immediately through migration-orchestrator.
                                let _ = ctx.event_hub.command(
                                    MIGRATION_EXECUTE,
                                    Destination::Component(ComponentRef::module(
                                        "migration-orchestrator",
                                    )),
                                    MigrationExecuteMsg {
                                        task_id: task.task_id.clone(),
                                        req: MigrateTaskRequest {
                                            target_node_id: Some(target_node),
                                            mode: MigrationMode::LiveCheckpoint,
                                            operator: "system".into(),
                                            reason: "initial dispatch on create".into(),
                                            force_takeover: false,
                                        },
                                    },
                                    MessageOptions {
                                        lane_key: Some(task.task_id.clone()),
                                        ..Default::default()
                                    },
                                );
                            } else {
                                // Publish pending event for optional Phase 2 auto-scheduler.
                                let _ = ctx.event_hub.publish(
                                    TASK_PENDING,
                                    Destination::Broadcast,
                                    TaskPendingEvent {
                                        task_id: task.task_id.clone(),
                                        required_slots: task.required_slots,
                                        disk_quota_mb: task.disk_quota_mb,
                                        affinity_tags: task.affinity_tags.clone(),
                                    },
                                    MessageOptions::default(),
                                    PublishPolicy::DropNewest,
                                );
                            }
                        }
                        reply_result(Ok(task))
                    }
                    Err(e) => reply_result::<serde_json::Value>(Err(e)),
                }
            }
            CONTROL_TASKS_ACTION => {
                let msg = extract_payload::<TaskActionMsg>(&message)?;
                let task_before = match lease.get_task(&msg.task_id).await {
                    Ok(t) => t,
                    Err(e) => return reply_result::<serde_json::Value>(Err(e)),
                };
                // Validate state transition synchronously in LaneKey(task_id), then invoke Agent RPC
                // asynchronously via ctx.tasks so the agent's callback to /states never self-deadlocks!
                let updated = match lease
                    .apply_task_action(&msg.task_id, msg.req.action, msg.req.expected_version, None)
                    .await
                {
                    Ok(t) => t,
                    Err(e) => return reply_result::<serde_json::Value>(Err(e)),
                };

                if let Some(ref node_id) = task_before.assigned_node_id {
                    if let Ok(node_view) = lease.get_node(node_id).await {
                        let ep = node_view.node.endpoint.trim_end_matches('/').to_string();
                        if !ep.starts_with("sim://")
                            && node_view.node.health_status != NodeHealthStatus::Unreachable
                        {
                            let head_sha = match task_before.head_state_id.as_deref() {
                                Some(sid) => {
                                    lease.get_state(sid).await.ok().map(|s| s.git_commit_sha)
                                }
                                None => None,
                            };
                            let rpc_req = AgentTaskActionRequest {
                                task_id: updated.task_id.clone(),
                                epoch: updated.current_epoch,
                                instance_token: updated.instance_token.clone().unwrap_or_default(),
                                action: msg.req.action,
                                head_commit_sha: head_sha,
                                runtime_spec: Some(TaskRuntimeSpec {
                                    name: updated.name.clone(),
                                    exec_type: updated.exec_type.as_str().to_string(),
                                    exec_command: updated.exec_command.clone(),
                                    env_config: updated.env_config.clone(),
                                    git_repo_url: updated.git_repo_url.clone(),
                                    git_base_ref: updated.git_base_ref.clone(),
                                    disk_quota_mb: updated.disk_quota_mb,
                                }),
                                scoped_git_token: None,
                            };
                            let http = self.http.clone();
                            let repo_handle = self.repo_handle.clone();
                            let task_id = updated.task_id.clone();
                            let action = msg.req.action;
                            let _ = self.tasks.spawn(move |_cancel| async move {
                                let url = format!("{ep}/agent/v1/tasks/action");
                                let err_detail = match http.post(&url).json(&rpc_req).send().await {
                                    Ok(resp) if resp.status().is_success() => None,
                                    Ok(resp) => {
                                        let st = resp.status();
                                        let body = resp.text().await.unwrap_or_default();
                                        Some(format!("agent action returned {st}: {body}"))
                                    }
                                    Err(err) => Some(format!("agent action RPC failed: {err}")),
                                };
                                if let Some(msg) = err_detail {
                                    tracing::warn!(
                                        task_id = %task_id,
                                        action = ?action,
                                        error = %msg,
                                        "async agent task action failed"
                                    );
                                    if matches!(
                                        action,
                                        TaskAction::Start | TaskAction::Resume | TaskAction::Retry
                                    ) {
                                        if let Ok(lease) = repo_handle.acquire() {
                                            let _ = lease
                                                .set_task_status(
                                                    &task_id,
                                                    TaskLifecycleStatus::Failed,
                                                    Some(&msg),
                                                )
                                                .await;
                                        }
                                    }
                                }
                                Ok(())
                            });
                        }
                    }
                }
                reply_result(Ok(updated))
            }
            CONTROL_TASKS_REPORT => {
                let msg = extract_payload::<TaskReportMsg>(&message)?;
                let res = lease
                    .report_task_status(&msg.task_id, msg.req.clone())
                    .await;
                reply_result(res)
            }
            CONTROL_TASKS_STATE_COMMIT => {
                let msg = extract_payload::<TaskStateCommitMsg>(&message)?;
                let res = lease
                    .commit_authoritative_state(&msg.task_id, msg.req.clone())
                    .await;
                reply_result(res)
            }
            CONTROL_TASKS_HANDOVER => {
                let msg = extract_payload::<TaskHandoverMsg>(&message)?;
                let res = lease
                    .atomic_handover_epoch(
                        &msg.task_id,
                        &msg.order_id,
                        msg.target_node_id.as_deref(),
                        msg.target_status,
                        msg.reset_progress,
                    )
                    .await;
                reply_result(res)
            }
            CONTROL_TASKS_DELETE => {
                let msg = extract_payload::<TaskDeleteMsg>(&message)?;
                let res = lease.delete_task(&msg.task_id).await;
                reply_result(res.map(|_| serde_json::json!({ "deleted": msg.task_id })))
            }
            other => Err(FrameworkError::Unroutable(other.to_string())),
        }
    }
}
