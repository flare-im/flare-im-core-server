/// 下行推送的连接过滤：空表示不限。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConnectionFilter {
    pub device_ids: Vec<String>,
    pub platforms: Vec<String>,
}
