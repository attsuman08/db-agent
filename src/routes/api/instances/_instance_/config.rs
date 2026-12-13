use super::State;
use utoipa_axum::{router::OpenApiRouter, routes};

use crate::instance::{DatabaseType, Instance, resources::ContainerState, user_config};
use serde::Serialize;
use utoipa::ToSchema;

#[derive(ToSchema, Serialize)]
pub struct InstanceConfig {
    #[schema(inline)]
    r#type: DatabaseType,
    #[schema(inline)]
    format: user_config::ConfigFormat,
    /// Name of the settings file, for display.
    file_name: &'static str,
    /// The stored settings, empty when none were saved yet.
    content: String,
    /// The settings that were replaced by the last save.
    previous: Option<String>,
    /// Settings that are managed by the agent and cannot be changed.
    protected: &'static [&'static str],
    /// Largest accepted file in bytes.
    max_size: usize,
    /// The instance is running with other settings than the stored ones.
    restart_required: bool,
    /// Why the settings cannot be applied with the template of this instance.
    incompatible: Option<String>,
}

async fn load(instance: &Instance) -> Result<InstanceConfig, anyhow::Error> {
    let data = instance.data.read().await.clone();
    let spec = user_config::spec(data.database_type);
    let stored =
        user_config::read(&instance.app_state.config, data.uuid, data.database_type).await?;

    let running = instance.resource_usage().state != ContainerState::Offline;

    Ok(InstanceConfig {
        r#type: data.database_type,
        format: spec.format,
        file_name: spec.file_name,
        restart_required: running
            && user_config::differs_from_applied(data.uuid, stored.content.as_deref())
                .unwrap_or(false),
        content: stored.content.unwrap_or_default(),
        previous: stored.previous,
        protected: spec.protected,
        max_size: user_config::MAX_CONFIG_SIZE,
        incompatible: user_config::check_compatible(&data).err(),
    })
}

mod get {
    use super::InstanceConfig;
    use crate::{
        response::{ApiResponse, ApiResponseResult},
        routes::{ApiError, api::instances::_instance_::GetInstance},
    };
    use serde::Serialize;
    use utoipa::ToSchema;

    #[derive(ToSchema, Serialize)]
    struct Response {
        config: InstanceConfig,
    }

    #[utoipa::path(get, path = "/", responses(
        (status = OK, body = inline(Response)),
        (status = NOT_FOUND, body = ApiError),
    ), params(
        (
            "instance" = uuid::Uuid,
            description = "The instance uuid",
            example = "123e4567-e89b-12d3-a456-426614174000",
        ),
    ))]
    pub async fn route(instance: GetInstance) -> ApiResponseResult {
        ApiResponse::new_serialized(Response {
            config: super::load(&instance).await?,
        })
        .ok()
    }
}

mod put {
    use super::InstanceConfig;
    use crate::{
        instance::{resources::ContainerState, user_config},
        response::{ApiResponse, ApiResponseResult},
        routes::{ApiError, api::instances::_instance_::GetInstance},
    };
    use axum::http::StatusCode;
    use serde::{Deserialize, Serialize};
    use utoipa::ToSchema;

    #[derive(ToSchema, Deserialize)]
    pub struct Payload {
        /// The full settings file. An empty file removes all settings.
        content: String,
        /// Restart the instance when it is running, so the settings take effect.
        #[serde(default)]
        restart: bool,
    }

    #[derive(ToSchema, Serialize)]
    struct Response {
        config: InstanceConfig,
    }

    #[utoipa::path(put, path = "/", responses(
        (status = OK, body = inline(Response)),
        (status = BAD_REQUEST, body = ApiError),
        (status = NOT_FOUND, body = ApiError),
        (status = EXPECTATION_FAILED, body = ApiError),
    ), params(
        (
            "instance" = uuid::Uuid,
            description = "The instance uuid",
            example = "123e4567-e89b-12d3-a456-426614174000",
        ),
    ), request_body = inline(Payload))]
    pub async fn route(
        instance: GetInstance,
        crate::Payload(data): crate::Payload<Payload>,
    ) -> ApiResponseResult {
        let stored = instance.data.read().await.clone();

        if let Err(errors) = user_config::validate(stored.database_type, &data.content) {
            return ApiResponse::error(&errors.join("\n"))
                .with_status(StatusCode::BAD_REQUEST)
                .ok();
        }

        if !user_config::is_effectively_empty(&data.content)
            && let Err(err) = user_config::check_compatible(&stored)
        {
            return ApiResponse::error(&format!(
                "the settings cannot be applied to this database: {err}"
            ))
            .with_status(StatusCode::BAD_REQUEST)
            .ok();
        }

        user_config::write(
            &instance.app_state.config,
            stored.uuid,
            stored.database_type,
            &data.content,
        )
        .await?;

        if data.restart && instance.resource_usage().state != ContainerState::Offline {
            let result = match instance.stop().await {
                Ok(()) => instance.start().await,
                Err(err) => Err(err),
            };

            if let Err(err) = result {
                tracing::error!(instance = %instance.uuid, "failed to restart after saving settings: {err}");

                return ApiResponse::error(&format!(
                    "the settings were saved, but restarting the instance failed: {err}"
                ))
                .with_status(StatusCode::EXPECTATION_FAILED)
                .ok();
            }
        }

        ApiResponse::new_serialized(Response {
            config: super::load(&instance).await?,
        })
        .ok()
    }
}

pub fn router(state: &State) -> OpenApiRouter<State> {
    OpenApiRouter::new()
        .routes(routes!(get::route))
        .routes(routes!(put::route))
        .with_state(state.clone())
}
