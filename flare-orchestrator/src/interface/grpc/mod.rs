//! gRPC 接口层：协议适配，将请求转为 application 命令，响应由领域结果映射为 proto。

mod action_handler;
mod convert;
mod event_execute_handler;

pub use action_handler::MessageActionGrpcHandler;
pub use event_execute_handler::MessageEventExecuteGrpcHandler;
