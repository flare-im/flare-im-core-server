//! 应用层 **Handler**：用例编排（委托领域规则 / 端口），不包含具体插件、Hook 执行细节。
//!
//! - [`command`]：写路径与后台 worker（分发、卡片、共享状态、收敛、outbox 投递、保留期清理）。
//! - [`query`]：读路径（Hook 执行统计与记录、客户端目录选择）。

pub mod command;
pub mod query;
