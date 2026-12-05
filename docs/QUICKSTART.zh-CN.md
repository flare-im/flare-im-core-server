# 五分钟跑通

[English](./QUICKSTART.md) · **中文**

目标：**不写一行代码、不搭用户体系**，把开源栈跑起来并用一个真实 token 调通接口。

## 先说清楚你会拿到什么

开源部分是**通信基础设施**，不含账号体系（没有注册登录、好友、群治理、朋友圈）。
所以这份快速上手不会让你「注册一个账号然后登录」—— 那条路在商业部分。

开发环境可用应用凭据交换 Alice 的 Core 应用令牌。网关用 Capability 发布的公钥验签。

## 1. 起依赖

```bash
docker compose -f deploy/docker-compose.yml -f deploy/docker-compose.nats.yml up -d \
  consul redis postgres nats rustfs
```

只需要这五个。Kafka 在 `docker-compose.kafka.yml`，Grafana、Loki、Prometheus、
Tempo 在 `docker-compose.observability.yml`——真正跑起来之后它们有用，但只为评估核心
就把它们拉下来，白白多花几分钟和几 GB。

## 2. 初始化并启动 Core

按[初始建库指南](../initial/README.md)初始化独立数据库。用 Core 运行角色的连接串设置
`FLARE_CORE_POSTGRES_URL` 后启动服务。按[应用配置指南](./MANAGEMENT-INTEGRATION.md#4-provision-an-application-through-capability)
登记签发方，并通过 Capability 投影活动的开发应用 `0`。

```bash
./scripts/start_server_core.sh
./scripts/check_services.sh
```

## 3. 交换应用令牌

开发启动器为应用 `0` 生成交换凭据。通过标准输入把凭据提交给本机网关。

```bash
TOKEN=$(
  jq -n --rawfile secret logs/.dev-application-tokens/exchange \
    '{app_id: "0", user_id: "alice", app_secret: ($secret | rtrimstr("\n"))}' |
    curl -fsS -H "Content-Type: application/json" --data-binary @- \
      http://127.0.0.1:50050/api/v1/auth/tokens |
    jq -er '.data.token'
)
```

## 4. 调接口

```bash
printf "Authorization: Bearer %s\n" "$TOKEN" |
  curl -fsS --header @- http://127.0.0.1:50050/api/v1/conversations
```

跑通到这里，说明**传输、验签、服务链路全通**。

## 5. 一条命令自证（推荐先跑这个）

```bash
./scripts/smoke_opensource.sh
```

它会跑 6 个真实端到端用例（发消息落库、事件总线、全事件面、全量操作面、
未读回归、端到端加密），**全程不碰任何商业组件**，退出码 0 即全通过：

```
✓ 开源栈自足：6/6 通过（全程未用到任何商业组件）
```

> RTC 房间加入不在这 6 项之列：它由 SFU 能力插件提供，而那个插件不在开源仓里。
> 插件没在跑时，示例会明确跳过这一步而不是让整例变红——否则只克隆公开仓的人
> 会以为核心链路坏了。

示例从本地开发启动器生成的交换凭据领取应用令牌。

`capability_link_preview.rs` 是一个能力插件。核心只转发控制面授权过的插件调用（平台签名、
带租约的投影），所以在开源栈上要和 `capability_dev_control.rs` 一起跑——它在本机扮演控制面。
完整步骤就是 `scripts/smoke_plugin_lifecycle.sh`（说明见 `scripts/README.md`）。

---

## 从 demo 走向生产

业务后端校验自己的会话，再为指定应用与用户交换 Core 应用令牌。交换凭据和签名私钥留在服务端。
参见[应用令牌合同](./AUTH-TOKEN-ISSUANCE.md)。

### 接入你的业务规则

`crates/flare-im-core-hooks` 运行 `message.pre_send` Hook：消息落库之前放行、拒绝或改写。敏感词校验、
发送权限都在这一层，见 [Hook 合同](HOOK-PLUGIN-CONTRACT.md)。

---

## 卡住了

| 现象 | 原因 |
|---|---|
| 接口返回 401 | 检查应用、签发者和令牌用途，确认令牌尚未过期 |
| 启动脚本报 `✗ Consul 未运行 (端口 28500)` | 见下方「放置一周后再启动」 |
| 服务起不来 | 依赖没起齐，先跑 `check_services.sh` 看缺哪个 |
| token 立刻失效 | 检查机器时钟；验签带 60 秒时钟偏移宽限，漂移过大会失败 |

### 放置一周后再启动：Consul 拒绝启动

容器显示 `running`，但端口 28500 不通，启动脚本判定基础设施未就绪并中止。
`docker compose logs consul` 里会看到：

```
refusing to rejoin cluster because server has been offline for more than
the configured server_rejoin_age_max (168h0m0s) - consider wiping your data dir
```

Consul 的数据目录是 bind mount（`deploy/data/consul`），离线超过 168 小时就会
拒绝重新加入集群。全新环境不会遇到，但**跑过一次、搁置一周再回来必然遇到**。

本地开发的服务发现数据可以安全清空：

```bash
docker compose -f deploy/docker-compose.yml stop consul
rm -rf deploy/data/consul && mkdir -p deploy/data/consul
docker compose -f deploy/docker-compose.yml up -d consul
```

等它选出 leader 再起服务：

```bash
curl -s http://127.0.0.1:28500/v1/status/leader
```

---

跑通之后，接进自己的业务看 [INTEGRATION.md](./INTEGRATION.zh-CN.md)：
用户体系怎么接、各端客户端怎么用、生产要改哪三件事、哪些部分需要你自己实现。
