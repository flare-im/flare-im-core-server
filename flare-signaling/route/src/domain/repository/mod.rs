//! 领域仓储接口

pub mod route_repository;

pub use route_repository::{DefaultRouteRepository, NoopRouteRepository, RouteRepository};
