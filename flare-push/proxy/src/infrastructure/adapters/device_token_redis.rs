//! Conditional binding, revoke-before-PUT tombstones and read-back, in one Redis authority.
use flare_im_core_contracts::domain::push_binding::*;
use flare_im_core_contracts::{
    DevicePushToken, device_push_token_registry_field, device_push_token_registry_key,
};
use sha2::{Digest, Sha256};
use std::time::Duration;

use crate::domain::aggregate::device_binding::{BindingError, BindingView, RevocationScope};
use crate::domain::aggregate::test_push::BoundDevice;
const BUDGET: Duration = Duration::from_secs(3);
/// Registries one app-wide revocation step walks (SSCAN COUNT hint).
const APP_REVOCATION_PAGE: usize = 256;
// A binding stores the prior account's index/command keys. These bounded
// writes follow those authority-owned references atomically. Dragonfly must
// acquire the global transaction lock; Redis ignores the comment. Never add
// disable-atomicity: a late PUT must not survive its revocation tombstone.
const UNDECLARED_KEYS: &str = "--!df flags=allow-undeclared-keys\n";
const REGISTER: &str = r#"--!df flags=allow-undeclared-keys
local time=redis.call('TIME'); local now=tonumber(time[1])*1000+math.floor(tonumber(time[2])/1000)
local deadline=tonumber(ARGV[4])
if not deadline or deadline<now or deadline>now+600000 then return -3 end
local oldcmd=redis.call('GET',KEYS[3])
if oldcmd then
 local cmd=cjson.decode(oldcmd)
 if cmd.revoked then return -2 end
 if cmd.digest~=ARGV[3] then return -1 end
 local current=redis.call('GET',KEYS[1])
 if current and cjson.decode(current).binding_id==ARGV[2] then return 1 end
 return -1
end
local oldraw=redis.call('GET',KEYS[1]); local old=nil
if oldraw then old=cjson.decode(oldraw) end
local version=old and old.binding_id or ''
if version~=ARGV[1] then return -1 end
if redis.call('HEXISTS',KEYS[2],ARGV[5])==0 and redis.call('HLEN',KEYS[2])>=128 then return -4 end
if old and old.registry then
 local prior=redis.call('HGET',old.registry,old.field)
 if prior and cjson.decode(prior).registration_id==old.binding_id then redis.call('HDEL',old.registry,old.field) end
 redis.call('EXPIRE',old.command,86400)
end
local value=cjson.decode(ARGV[6]);value.registered_at_ms=now
local slot={binding_id=ARGV[2],user_id=value.user_id,registry=KEYS[2],field=ARGV[5],command=KEYS[3]}
redis.call('SET',KEYS[3],cjson.encode({digest=ARGV[3],slot=KEYS[1],registry=KEYS[2],field=ARGV[5]}))
redis.call('SET',KEYS[1],cjson.encode(slot))
redis.call('HSET',KEYS[2],ARGV[5],cjson.encode(value))
redis.call('SADD',KEYS[4],KEYS[2])
return 1
"#;
// The one removal of a binding: detach its slot (kept 24h as the CAS version),
// drop its registry row, and leave the command key as a 24h tombstone. Both
// revocations below end here, so a later inspect or CAS registration cannot
// tell which of them ran.
const REVOKE_BINDING_FN: &str = r#"local function revoke_binding(command_key,id,cmd)
 if cmd and cmd.slot then
  local slotraw=redis.call('GET',cmd.slot)
  if slotraw then
   local slot=cjson.decode(slotraw)
   if slot.binding_id==id then slot.registry=nil;redis.call('SET',cmd.slot,cjson.encode(slot),'EX',86400) end
  end
  local value=redis.call('HGET',cmd.registry,cmd.field)
  if value and cjson.decode(value).registration_id==id then redis.call('HDEL',cmd.registry,cmd.field) end
 end
 redis.call('SET',command_key,'{"revoked":true}','EX',86400)
end
"#;
// Client revocation: the holder of the revocation secret names one binding.
const REVOKE: &str = r#"local raw=redis.call('GET',KEYS[1]);local cmd=nil
if raw then cmd=cjson.decode(raw) end
if not raw then
 local time=redis.call('TIME');local now=tonumber(time[1])*1000+math.floor(tonumber(time[2])/1000)
 local expired=redis.call('ZRANGEBYSCORE',KEYS[2],'-inf',now-86400000,'LIMIT',0,64)
 if #expired>0 then redis.call('ZREM',KEYS[2],unpack(expired)) end
 if redis.call('ZCARD',KEYS[2])>=4096 then return -1 end
 redis.call('ZADD',KEYS[2],now,ARGV[1]);redis.call('EXPIRE',KEYS[2],86400)
end
revoke_binding(KEYS[1],ARGV[1],cmd)
return 1
"#;
// Server revocation of one registry (one user in one app, at most 128 rows): the
// rows of `device` ('' = every device) on every provider that were registered at
// or before `before`. `registered_at_ms` is this authority's own clock at
// registration, so a binding registered after the revoking event survives a
// revocation that arrives late. With `sessions`, a row registered under one of
// those identity sessions goes whenever it was registered (the session is dead),
// and a row without a session falls back to `before`. The trailing HDEL only
// matters when a row has lost its command key: it must not outlive the revocation.
const REVOKE_ROWS_FN: &str = r#"local function revoke_rows(registry,prefix,device,before,sessions)
 local revoked=0
 local rows=redis.call('HGETALL',registry)
 for i=1,#rows,2 do
  local ok,value=pcall(cjson.decode,rows[i+1])
  if ok and type(value)=='table' and (device=='' or value.device_id==device) then
   local sid=value.identity_session_id
   local covered
   if sessions and type(sid)=='string' and sid~='' then covered=sessions[sid]==true
   else covered=(tonumber(value.registered_at_ms) or 0)<=before end
   if covered then
    local id=value.registration_id
    if type(id)=='string' and id~='' then
     local command_key=prefix..id
     local raw=redis.call('GET',command_key);local cmd=nil
     if raw then cmd=cjson.decode(raw) end
     revoke_binding(command_key,id,cmd)
    end
    redis.call('HDEL',registry,rows[i])
    revoked=revoked+1
   end
  end
 end
 return revoked
end
"#;
// One user's registry: ARGV[2] is the device ('' = every device), ARGV[3] the
// bound, ARGV[4..] the revoked identity sessions (none = no session rule).
const REVOKE_BINDINGS: &str = r#"local before=tonumber(ARGV[3])
if not before or before<=0 then return -1 end
local sessions=nil
if #ARGV>3 then sessions={};for i=4,#ARGV do sessions[ARGV[i]]=true end end
return revoke_rows(KEYS[1],ARGV[1],ARGV[2],before,sessions)
"#;
// One page of an app: KEYS[1] is the app's registry index, KEYS[2..] registries
// listed in it. A registry left empty leaves the index; a later registration
// adds it back atomically with its row.
const REVOKE_APP_PAGE: &str = r#"local before=tonumber(ARGV[2])
if not before or before<=0 then return -1 end
local revoked=0
for i=2,#KEYS do
 revoked=revoked+revoke_rows(KEYS[i],ARGV[1],'',before,nil)
 if redis.call('HLEN',KEYS[i])==0 then redis.call('SREM',KEYS[1],KEYS[i]) end
end
return revoked
"#;
/// A revocation script: the shared removal followed by its own entry point.
fn revocation_script(entry: &str) -> redis::Script {
    redis::Script::new(&format!(
        "{UNDECLARED_KEYS}{REVOKE_BINDING_FN}{REVOKE_ROWS_FN}{entry}"
    ))
}
/// Every user registry of one app that has held a binding, so an app-wide
/// revocation reaches devices no session index knows (parked, offline).
fn push_binding_app_index(prefix: &str, app_id: &str) -> String {
    format!(
        "{}:binding-app:{}",
        prefix.trim_end_matches(':'),
        binding_hash(&[app_id])
    )
}
// Read-back by the binding's owner. The client does this on every return to the
// foreground, so an owner who finds its own current binding also refreshes that
// row's `last_seen_ms` (Redis time): a binding nobody has inspected for the
// inactivity window is treated as gone by the router and the worker. The row is
// reached through the slot's own registry/field, hence the undeclared keys.
const INSPECT: &str = r#"--!df flags=allow-undeclared-keys
local raw=redis.call('GET',KEYS[1]);local version='';local own='';local slot=nil
if raw then slot=cjson.decode(raw);version=slot.binding_id;if slot.registry and slot.user_id==ARGV[1] then own=version end end
local state='absent'
if ARGV[2]~='' then
 local cmd=redis.call('GET',KEYS[2]);if cmd and cjson.decode(cmd).revoked then state='revoked' elseif own==ARGV[2] then state='active' else state='notCurrent' end
elseif own~='' then state='active' end
if state=='active' and slot.field then
 local row=redis.call('HGET',slot.registry,slot.field)
 if row then
  local ok,value=pcall(cjson.decode,row)
  if ok and type(value)=='table' and value.registration_id==own then
   local time=redis.call('TIME')
   value.last_seen_ms=tonumber(time[1])*1000+math.floor(tonumber(time[2])/1000)
   redis.call('HSET',slot.registry,slot.field,cjson.encode(value))
  end
 end
end
return {version,own,state}
"#;
/// Identity of one registration attempt under a binding id: the whole serialized
/// record (token and every binding attribute) plus the CAS version and deadline.
/// A repeat with the same content is idempotent; any changed field conflicts and
/// needs a new binding id, so a binding id always names one set of attributes and
/// per-binding receipts stay valid.
fn registration_digest(value: &str, expected: &str, expires: i64) -> String {
    format!(
        "{:x}",
        Sha256::digest(format!("{value}|{expected}|{expires}"))
    )
}
pub struct RedisDeviceTokenRegistry {
    client: redis::Client,
    key_prefix: String,
}
impl RedisDeviceTokenRegistry {
    pub fn new(
        redis_url: &str,
        key_prefix: String,
    ) -> flare_im_server_runtime::error::Result<Self> {
        Ok(Self {
            client: redis::Client::open(redis_url)?,
            key_prefix,
        })
    }
    pub async fn register(
        &self,
        token: &DevicePushToken,
        expected: &str,
        expires: i64,
    ) -> Result<(), BindingError> {
        if !binding_id_valid(&token.registration_id)
            || (!expected.is_empty() && !binding_id_valid(expected))
        {
            return Err(BindingError::Invalid);
        }
        let key = device_push_token_registry_key(&self.key_prefix, &token.app_id, &token.user_id);
        let field = device_push_token_registry_field(&token.provider, &token.device_id);
        let value = serde_json::to_string(token).map_err(|_| BindingError::Invalid)?;
        let digest = registration_digest(&value, expected, expires);
        let result = tokio::time::timeout(BUDGET, async {
            let mut conn = self.client.get_multiplexed_tokio_connection().await?;
            redis::Script::new(REGISTER)
                .key(push_binding_slot(
                    &self.key_prefix,
                    &token.app_id,
                    &token.provider,
                    &token.device_id,
                ))
                .key(key)
                .key(push_binding_command(
                    &self.key_prefix,
                    &token.registration_id,
                ))
                .key(push_binding_app_index(&self.key_prefix, &token.app_id))
                .arg(expected)
                .arg(&token.registration_id)
                .arg(digest)
                .arg(expires)
                .arg(field)
                .arg(value)
                .invoke_async::<i64>(&mut conn)
                .await
        })
        .await
        .map_err(|_| BindingError::Unavailable)?
        .map_err(|_| BindingError::Unavailable)?;
        match result {
            1 => Ok(()),
            -1 => Err(BindingError::Conflict),
            -2 => Err(BindingError::Revoked),
            -3 => Err(BindingError::Invalid),
            -4 => Err(BindingError::Limit),
            _ => Err(BindingError::Unavailable),
        }
    }
    pub async fn revoke(&self, secret: &str) -> Result<(), BindingError> {
        let id = binding_id(secret).ok_or(BindingError::Invalid)?;
        let result = tokio::time::timeout(BUDGET, async {
            let mut conn = self.client.get_multiplexed_tokio_connection().await?;
            revocation_script(REVOKE)
                .key(push_binding_command(&self.key_prefix, &id))
                .key(format!(
                    "{}:unbound-revocations",
                    self.key_prefix.trim_end_matches(':')
                ))
                .arg(id)
                .invoke_async::<i64>(&mut conn)
                .await
        })
        .await
        .map_err(|_| BindingError::Unavailable)?
        .map_err(|_| BindingError::Unavailable)?;
        if result != 1 {
            return Err(BindingError::Unavailable);
        }
        Ok(())
    }
    /// Server-initiated revocation of the bindings in `scope`, on every provider.
    /// Only bindings registered at or before `registered_before` (ms) go, except
    /// that a binding registered under a revoked identity session goes whenever it
    /// was registered. Returns how many were revoked; none is not an error, and a
    /// repeat finds none.
    pub async fn revoke_bindings(
        &self,
        app_id: &str,
        scope: &RevocationScope,
        registered_before: i64,
    ) -> Result<u32, BindingError> {
        if registered_before <= 0 {
            return Err(BindingError::Invalid);
        }
        let (user_id, device_id, sessions): (&str, &str, &[String]) = match scope {
            RevocationScope::Device { user_id, device_id } => (user_id, device_id, &[]),
            RevocationScope::User { user_id } => (user_id, "", &[]),
            RevocationScope::IdentitySessions {
                user_id,
                session_ids,
            } => (user_id, "", session_ids),
            RevocationScope::App => {
                return self.revoke_app_bindings(app_id, registered_before).await;
            }
        };
        let revoked = tokio::time::timeout(BUDGET, async {
            let mut conn = self.client.get_multiplexed_tokio_connection().await?;
            revocation_script(REVOKE_BINDINGS)
                .key(device_push_token_registry_key(
                    &self.key_prefix,
                    app_id,
                    user_id,
                ))
                .arg(push_binding_command_prefix(&self.key_prefix))
                .arg(device_id)
                .arg(registered_before)
                .arg(sessions)
                .invoke_async::<i64>(&mut conn)
                .await
        })
        .await
        .map_err(|_| BindingError::Unavailable)?
        .map_err(|_| BindingError::Unavailable)?;
        u32::try_from(revoked).map_err(|_| BindingError::Invalid)
    }
    /// Every binding of the app, one page of the app's registry index at a time;
    /// each page is one atomic script under its own budget.
    // shortcut: runs inside the caller's RPC deadline; a cut-off call resumes on
    // retry from what is left (emptied registries leave the index). Move to a
    // proxy-side job if an app outgrows a few retries.
    async fn revoke_app_bindings(
        &self,
        app_id: &str,
        registered_before: i64,
    ) -> Result<u32, BindingError> {
        let index = push_binding_app_index(&self.key_prefix, app_id);
        let prefix = push_binding_command_prefix(&self.key_prefix);
        let script = revocation_script(REVOKE_APP_PAGE);
        let mut conn = tokio::time::timeout(BUDGET, self.client.get_multiplexed_tokio_connection())
            .await
            .map_err(|_| BindingError::Unavailable)?
            .map_err(|_| BindingError::Unavailable)?;
        let mut cursor = 0u64;
        let mut revoked = 0u32;
        loop {
            let (next, registries): (u64, Vec<String>) = tokio::time::timeout(
                BUDGET,
                redis::cmd("SSCAN")
                    .arg(&index)
                    .arg(cursor)
                    .arg("COUNT")
                    .arg(APP_REVOCATION_PAGE)
                    .query_async(&mut conn),
            )
            .await
            .map_err(|_| BindingError::Unavailable)?
            .map_err(|_| BindingError::Unavailable)?;
            if !registries.is_empty() {
                let mut page = script.key(&index);
                for registry in &registries {
                    page.key(registry);
                }
                let count = tokio::time::timeout(
                    BUDGET,
                    page.arg(&prefix)
                        .arg(registered_before)
                        .invoke_async::<i64>(&mut conn),
                )
                .await
                .map_err(|_| BindingError::Unavailable)?
                .map_err(|_| BindingError::Unavailable)?;
                let count = u32::try_from(count).map_err(|_| BindingError::Invalid)?;
                revoked = revoked.saturating_add(count);
            }
            if next == 0 {
                return Ok(revoked);
            }
            cursor = next;
        }
    }
    pub async fn inspect(
        &self,
        app: &str,
        user: &str,
        provider: &str,
        device: &str,
        id: &str,
    ) -> Result<BindingView, BindingError> {
        if !id.is_empty() && !binding_id_valid(id) {
            return Err(BindingError::Invalid);
        }
        let (version, current_binding_id, state) = tokio::time::timeout(BUDGET, async {
            let mut conn = self.client.get_multiplexed_tokio_connection().await?;
            redis::Script::new(INSPECT)
                .key(push_binding_slot(&self.key_prefix, app, provider, device))
                .key(push_binding_command(&self.key_prefix, id))
                .arg(user)
                .arg(id)
                .invoke_async::<(String, String, String)>(&mut conn)
                .await
        })
        .await
        .map_err(|_| BindingError::Unavailable)?
        .map_err(|_| BindingError::Unavailable)?;
        Ok(BindingView {
            version,
            current_binding_id,
            state,
        })
    }
}

#[async_trait::async_trait]
impl crate::domain::ports::DeviceBindingRegistry for RedisDeviceTokenRegistry {
    async fn register(
        &self,
        token: &DevicePushToken,
        expected: &str,
        expires: i64,
    ) -> Result<(), BindingError> {
        RedisDeviceTokenRegistry::register(self, token, expected, expires).await
    }
    async fn revoke(&self, secret: &str) -> Result<(), BindingError> {
        RedisDeviceTokenRegistry::revoke(self, secret).await
    }
    async fn revoke_bindings(
        &self,
        app_id: &str,
        scope: &RevocationScope,
        registered_before: i64,
    ) -> Result<u32, BindingError> {
        RedisDeviceTokenRegistry::revoke_bindings(self, app_id, scope, registered_before).await
    }
    async fn inspect(
        &self,
        app: &str,
        user: &str,
        provider: &str,
        device: &str,
        id: &str,
    ) -> Result<BindingView, BindingError> {
        RedisDeviceTokenRegistry::inspect(self, app, user, provider, device, id).await
    }
}

/// 登记行里测试推送要的那几个字段：令牌等其余字段不解析、不留在内存里。
#[derive(serde::Deserialize)]
struct BoundRow {
    app_id: String,
    user_id: String,
    device_id: String,
    provider: String,
}

/// 一个用户登记行里的设备：只认本应用本用户的行，按设备去重（同一台设备的多个厂商取先出现的）。
fn bound_devices_of(app: &str, user: &str, rows: &[String]) -> Vec<BoundDevice> {
    let mut devices: Vec<BoundDevice> = Vec::new();
    for row in rows {
        let Ok(row) = serde_json::from_str::<BoundRow>(row) else {
            continue;
        };
        if row.app_id != app
            || row.user_id != user
            || row.device_id.is_empty()
            || devices
                .iter()
                .any(|device| device.device_id == row.device_id)
        {
            continue;
        }
        devices.push(BoundDevice {
            device_id: row.device_id,
            provider: row.provider,
        });
    }
    devices.sort_by(|a, b| a.device_id.cmp(&b.device_id));
    devices
}

#[async_trait::async_trait]
impl crate::domain::ports::DeviceBindingDirectory for RedisDeviceTokenRegistry {
    async fn bound_devices(&self, app: &str, user: &str) -> Result<Vec<BoundDevice>, BindingError> {
        let key = device_push_token_registry_key(&self.key_prefix, app, user);
        let rows: Vec<String> = tokio::time::timeout(BUDGET, async {
            let mut conn = self.client.get_multiplexed_tokio_connection().await?;
            redis::cmd("HVALS")
                .arg(&key)
                .query_async::<Vec<String>>(&mut conn)
                .await
        })
        .await
        .map_err(|_| BindingError::Unavailable)?
        .map_err(|_| BindingError::Unavailable)?;
        Ok(bound_devices_of(app, user, &rows))
    }
}

#[cfg(test)]
mod tests;
