//! 能力服务的基础设施：外部适配器、PostgreSQL 写 / 读仓储。

pub mod adapters;
#[cfg(test)]
mod plugin_state_pg_tests;
pub mod postgres_read;
pub mod postgres_write;
