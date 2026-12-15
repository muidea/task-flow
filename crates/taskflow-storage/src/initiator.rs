use crate::repo::TaskFlowRepo;
use modorch::{prelude::*, *};
use serde::Deserialize;
use std::{num::NonZeroUsize, sync::Arc};

#[derive(Debug, Clone, Deserialize)]
pub struct StorageConfig {
    #[serde(default = "default_db_url")]
    pub database_url: String,
}

fn default_db_url() -> String {
    "sqlite://./data/taskflow.db".to_string()
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            database_url: default_db_url(),
        }
    }
}

pub fn storage_descriptor() -> ComponentDescriptor {
    let mut desc = ComponentDescriptor::new(ComponentRef::initiator("storage"));
    desc.execution = ExecutionPolicy::Concurrent {
        max_in_flight: NonZeroUsize::new(64).expect("non-zero"),
    };
    desc.failure = FailurePolicy::FailFast;
    desc
}

pub struct StorageFactory;

impl InitiatorFactory for StorageFactory {
    fn descriptor(&self) -> ComponentDescriptor {
        storage_descriptor()
    }

    fn validate_config(&self, config: &ComponentConfig) -> FrameworkResult<()> {
        if config.is_null() {
            return Ok(());
        }
        let parsed: StorageConfig = serde_json::from_value(config.clone())
            .map_err(|e| FrameworkError::InvalidConfig(format!("invalid storage config: {e}")))?;
        if parsed.database_url.trim().is_empty() {
            return Err(FrameworkError::InvalidConfig(
                "database_url cannot be empty".into(),
            ));
        }
        Ok(())
    }

    fn create(&self, config: &ComponentConfig) -> FrameworkResult<Box<dyn Initiator>> {
        let cfg = if config.is_null() {
            StorageConfig::default()
        } else {
            serde_json::from_value(config.clone()).map_err(|e| {
                FrameworkError::InvalidConfig(format!("invalid storage config: {e}"))
            })?
        };
        Ok(Box::new(StorageInitiator {
            config: cfg,
            repo: None,
        }))
    }
}

pub struct StorageInitiator {
    config: StorageConfig,
    repo: Option<Arc<TaskFlowRepo>>,
}

#[async_trait]
impl Lifecycle for StorageInitiator {
    async fn setup(&mut self, _ctx: &SetupContext) -> FrameworkResult<()> {
        let repo = TaskFlowRepo::connect(&self.config.database_url)
            .await
            .map_err(|e| FrameworkError::InvalidConfig(e.to_string()))?;
        let recovered = repo
            .recover_dispatching_workspace_queued_turns()
            .await
            .map_err(|e| FrameworkError::InvalidConfig(e.to_string()))?;
        if recovered > 0 {
            tracing::warn!(
                recovered_queued_turns = recovered,
                "recovered stale DISPATCHING workspace queued turns back to QUEUED on control startup"
            );
        }
        self.repo = Some(Arc::new(repo));
        Ok(())
    }

    async fn teardown(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        if let Some(repo) = self.repo.take() {
            repo.close().await;
        }
        Ok(())
    }
}

impl Initiator for StorageInitiator {
    fn descriptor(&self) -> ComponentDescriptor {
        storage_descriptor()
    }

    fn export_services(&self, publisher: &mut ServicePublisher) -> FrameworkResult<()> {
        let repo = self.repo.as_ref().ok_or_else(|| {
            FrameworkError::ServiceUnavailable("storage repo not initialized".into())
        })?;
        publisher.publish("repo", repo.clone())
    }
}
