//! 应用层：仅 **`commands`** / **`handlers`** / **`queries`** 三包。
//!
//! - **commands**：写模型入口。
//! - **queries**：读模型与静态目录。
//! - **handlers**：跨端口编排，**业务规则在 [`crate::domain`]**（如 [`crate::domain::capability::execute_capability_dispatch`]）。

pub mod commands;
pub mod handlers;
pub mod queries;

pub use handlers::{HookQueryHandler, dispatch_capability_command};
