use std::{
    collections::{BTreeMap, HashSet},
    env,
    ffi::OsString,
    fs,
    os::unix::fs::PermissionsExt,
    path::Path,
};

use crate::error::{Context, FlareError, Result, ensure, fail};
use serde::Deserialize;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Manifest {
    version: u32,
    #[serde(default)]
    pub(crate) shared_env: Vec<String>,
    #[serde(default)]
    pub(crate) shared_env_prefixes: Vec<String>,
    #[serde(default)]
    pub(crate) required_env: Vec<String>,
    #[serde(default)]
    required_env_unless: Vec<RequiredEnvUnless>,
    #[serde(default)]
    pub(crate) forbidden_env: Vec<String>,
    #[serde(default)]
    pub(crate) restart: Restart,
    pub(crate) services: Vec<Service>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RequiredEnvUnless {
    name: String,
    when_env: String,
    equals: String,
}

/// Values a child receives only while the parent environment selects one mode,
/// and only for variables the parent does not set at all. A value the parent
/// sets, even an empty one, reaches the child unchanged.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EnvironmentDefaults {
    when_env: String,
    equals: String,
    values: BTreeMap<String, String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Restart {
    #[serde(default = "default_min_delay")]
    pub(crate) min_delay_ms: u64,
    #[serde(default = "default_max_delay")]
    pub(crate) max_delay_ms: u64,
    #[serde(default = "default_reset_after")]
    pub(crate) reset_after_secs: u64,
    #[serde(default = "default_stop_grace")]
    pub(crate) stop_grace_secs: u64,
}

impl Default for Restart {
    fn default() -> Self {
        Self {
            min_delay_ms: default_min_delay(),
            max_delay_ms: default_max_delay(),
            reset_after_secs: default_reset_after(),
            stop_grace_secs: default_stop_grace(),
        }
    }
}

const fn default_min_delay() -> u64 {
    500
}
const fn default_max_delay() -> u64 {
    30_000
}
const fn default_reset_after() -> u64 {
    60
}
const fn default_stop_grace() -> u64 {
    20
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Service {
    pub(crate) name: String,
    pub(crate) command: String,
    #[serde(default)]
    pub(crate) args: Vec<String>,
    #[serde(default)]
    pub(crate) inherit_env: Vec<String>,
    #[serde(default)]
    pub(crate) inherit_env_prefixes: Vec<String>,
    #[serde(default)]
    pub(crate) required_env: Vec<String>,
    #[serde(default)]
    required_env_unless: Vec<RequiredEnvUnless>,
    #[serde(default)]
    pub(crate) enabled_if_env: Option<String>,
    #[serde(default)]
    pub(crate) environment: BTreeMap<String, String>,
    /// Destination -> parent variable NAME. Values stay in the private parent
    /// environment, not this manifest; only the destination reaches the child.
    #[serde(default)]
    pub(crate) environment_bindings: BTreeMap<String, String>,
    #[serde(default)]
    pub(crate) environment_defaults: Vec<EnvironmentDefaults>,
    #[serde(default)]
    pub(crate) tcp_health: Option<String>,
}

impl Manifest {
    pub(crate) fn load(path: &Path) -> Result<Self> {
        let source = fs::read_to_string(path)
            .with_context(|| format!("read supervisor manifest {}", path.display()))?;
        // A malformed manifest may contain a mistakenly pasted secret. TOML's
        // original error includes the source line; never put that in diagnostics.
        let manifest: Self = toml::from_str(&source)
            .map_err(|_| FlareError::system("invalid supervisor manifest syntax"))?;
        manifest.validate()?;
        Ok(manifest)
    }

    fn validate(&self) -> Result<()> {
        ensure!(self.version == 1, "supervisor manifest version must be 1");
        ensure!(
            !self.services.is_empty(),
            "supervisor manifest has no services"
        );
        ensure!(
            self.restart.min_delay_ms > 0,
            "restart.min_delay_ms must be positive"
        );
        ensure!(
            self.restart.max_delay_ms >= self.restart.min_delay_ms,
            "restart.max_delay_ms must be >= min_delay_ms"
        );
        ensure!(
            self.restart.reset_after_secs > 0,
            "restart.reset_after_secs must be positive"
        );
        ensure!(
            self.restart.stop_grace_secs > 0,
            "restart.stop_grace_secs must be positive"
        );
        for name in self
            .shared_env
            .iter()
            .chain(&self.required_env)
            .chain(&self.forbidden_env)
        {
            validate_env_name(name)?;
        }
        for prefix in &self.shared_env_prefixes {
            validate_env_name(prefix)?;
        }
        validate_required_env_unless(
            "global",
            &self.required_env_unless,
            &self.required_env,
            |name| self.shared_env.iter().any(|shared| shared == name),
        )?;
        for forbidden in &self.forbidden_env {
            ensure!(
                !self.shared_env.iter().any(|shared| shared == forbidden),
                "forbidden environment variable is shared: {forbidden}"
            );
        }
        let mut names = HashSet::new();
        for service in &self.services {
            ensure!(
                valid_service_name(&service.name),
                "invalid service name: {}",
                service.name
            );
            ensure!(
                names.insert(service.name.as_str()),
                "duplicate service: {}",
                service.name
            );
            ensure!(
                Path::new(&service.command).is_absolute(),
                "{} command must be absolute",
                service.name
            );
            for name in service.inherit_env.iter().chain(&service.required_env) {
                validate_env_name(name)?;
            }
            for prefix in &service.inherit_env_prefixes {
                validate_env_name(prefix)?;
            }
            validate_required_env_unless(
                &service.name,
                &service.required_env_unless,
                &service.required_env,
                |name| self.env_allowed(service, name),
            )?;
            for name in service.environment.keys() {
                validate_env_name(name)?;
                ensure!(
                    !self.forbidden_env.iter().any(|forbidden| forbidden == name),
                    "{} injects forbidden environment variable {name}",
                    service.name
                );
            }
            for condition in self
                .required_env_unless
                .iter()
                .chain(&service.required_env_unless)
            {
                ensure!(
                    !service.environment.contains_key(&condition.when_env),
                    "{} overrides conditional mode {}",
                    service.name,
                    condition.when_env
                );
            }
            self.validate_environment_defaults(service)?;
            for (target, source) in &service.environment_bindings {
                validate_env_name(target)
                    .map_err(|_| FlareError::system("invalid binding variable name"))?;
                validate_env_name(source)
                    .map_err(|_| FlareError::system("invalid binding variable name"))?;
                ensure!(
                    target != source && self.env_allowed(service, target),
                    "{} binding destination must be explicitly inherited",
                    service.name
                );
                ensure!(
                    !self.forbidden_env.contains(source)
                        && !self.env_allowed(service, source)
                        && !service.environment.contains_key(source)
                        && !service
                            .environment_defaults
                            .iter()
                            .any(|defaults| defaults.values.contains_key(source)),
                    "{} binding source is forbidden or already inherited",
                    service.name
                );
                ensure!(
                    !service.environment.contains_key(target)
                        && !service
                            .environment_defaults
                            .iter()
                            .any(|defaults| defaults.values.contains_key(target)),
                    "{} binding destination conflicts with a literal/default",
                    service.name
                );
                ensure!(
                    !self
                        .required_env_unless
                        .iter()
                        .chain(&service.required_env_unless)
                        .any(|condition| &condition.when_env == target)
                        && service.enabled_if_env.as_ref() != Some(target)
                        && !service
                            .environment_defaults
                            .iter()
                            .any(|defaults| &defaults.when_env == target),
                    "{} binding destination cannot select a mode",
                    service.name
                );
            }
            if let Some(name) = &service.enabled_if_env {
                validate_env_name(name)?;
            }
            if let Some(address) = &service.tcp_health {
                ensure!(
                    address.parse::<std::net::SocketAddr>().is_ok(),
                    "{} tcp_health must be numeric host:port",
                    service.name
                );
            }
            for name in self.required_env.iter().chain(&service.required_env) {
                ensure!(
                    self.env_allowed(service, name) || service.environment.contains_key(name),
                    "{} required env {} is not allowed to child",
                    service.name,
                    name
                );
            }
        }
        Ok(())
    }

    pub(crate) fn select(&self, selector: &str) -> Result<Vec<Service>> {
        self.select_with_env(selector, |name| env::var(name).ok())
    }

    fn select_with_env(
        &self,
        selector: &str,
        env_value: impl Fn(&str) -> Option<String>,
    ) -> Result<Vec<Service>> {
        for forbidden in &self.forbidden_env {
            ensure!(
                !env_is_set(env_value(forbidden).as_deref()),
                "forbidden control-plane credential present in supervisor environment: {forbidden}"
            );
        }
        let names: Vec<&str> = if selector == "all" {
            self.services
                .iter()
                .map(|service| service.name.as_str())
                .collect()
        } else {
            selector.split(',').collect()
        };
        ensure!(!names.is_empty(), "empty service selection");
        let mut seen = HashSet::new();
        let mut selected = Vec::new();
        for name in names {
            ensure!(
                valid_service_name(name),
                "invalid service selection: {name}"
            );
            ensure!(seen.insert(name), "duplicate service selection: {name}");
            let service = self
                .services
                .iter()
                .find(|service| service.name == name)
                .with_context(|| format!("unknown service: {name}"))?;
            if let Some(condition) = &service.enabled_if_env
                && !env_is_set(env_value(condition).as_deref())
            {
                if selector == "all" {
                    continue;
                }
                fail!("{} requires nonempty {}", service.name, condition);
            }
            for (target, source) in &service.environment_bindings {
                ensure!(
                    !env_is_set(env_value(target).as_deref()),
                    "{} bound destination must not be set in parent",
                    service.name
                );
                ensure!(
                    env_is_set(env_value(source).as_deref()),
                    "{} requires nonempty binding source",
                    service.name
                );
            }
            let require_present = |required: &String| -> Result<()> {
                let parent_name = service
                    .environment_bindings
                    .get(required)
                    .unwrap_or(required);
                let present = service
                    .environment
                    .get(required)
                    .map(|value| !value.is_empty())
                    .unwrap_or_else(|| env_is_set(env_value(parent_name).as_deref()));
                ensure!(present, "{} requires nonempty {}", service.name, required);
                Ok(())
            };
            for required in &self.required_env {
                if requirement_exempt(&self.required_env_unless, required, &env_value) {
                    continue;
                }
                require_present(required)?;
            }
            for required in &service.required_env {
                if requirement_exempt(&service.required_env_unless, required, &env_value) {
                    continue;
                }
                require_present(required)?;
            }
            let meta = fs::metadata(&service.command).with_context(|| {
                format!("{} binary unavailable: {}", service.name, service.command)
            })?;
            ensure!(
                meta.is_file() && meta.permissions().mode() & 0o111 != 0,
                "{} command is not executable: {}",
                service.name,
                service.command
            );
            selected.push(service.clone());
        }
        ensure!(!selected.is_empty(), "no services selected");
        Ok(selected)
    }

    pub(crate) fn env_allowed(&self, service: &Service, name: &str) -> bool {
        if self.forbidden_env.iter().any(|forbidden| forbidden == name) {
            return false;
        }
        self.shared_env.iter().any(|allowed| allowed == name)
            || self
                .shared_env_prefixes
                .iter()
                .any(|prefix| name.starts_with(prefix))
            || service.inherit_env.iter().any(|allowed| allowed == name)
            || service
                .inherit_env_prefixes
                .iter()
                .any(|prefix| name.starts_with(prefix))
    }

    /// A default must stay overridable by the parent (so it names an inherited
    /// variable), and its mode must be the one the child sees.
    fn validate_environment_defaults(&self, service: &Service) -> Result<()> {
        let mut names = HashSet::new();
        for defaults in &service.environment_defaults {
            validate_env_name(&defaults.when_env)?;
            ensure!(
                self.env_allowed(service, &defaults.when_env),
                "{} environment defaults check an env not inherited by the child: {}",
                service.name,
                defaults.when_env
            );
            ensure!(
                !service.environment.contains_key(&defaults.when_env),
                "{} overrides the mode of its environment defaults: {}",
                service.name,
                defaults.when_env
            );
            ensure!(
                !defaults.equals.is_empty() && defaults.equals.trim() == defaults.equals,
                "{} environment defaults for {} have an empty or padded mode value",
                service.name,
                defaults.when_env
            );
            ensure!(
                !defaults.values.is_empty(),
                "{} environment defaults for {} are empty",
                service.name,
                defaults.when_env
            );
            for (name, value) in &defaults.values {
                validate_env_name(name)?;
                ensure!(
                    !service
                        .environment_defaults
                        .iter()
                        .any(|other| &other.when_env == name),
                    "{} environment default sets a mode its defaults depend on: {name}",
                    service.name
                );
                ensure!(
                    self.env_allowed(service, name),
                    "{} environment default {name} is not inherited by the child, so the parent could not override it",
                    service.name
                );
                ensure!(
                    !service.environment.contains_key(name),
                    "{} sets {name} both as a literal and as an environment default",
                    service.name
                );
                ensure!(
                    !value.is_empty() && value.trim() == value,
                    "{} environment default {name} is empty or padded",
                    service.name
                );
                ensure!(
                    names.insert(name.as_str()),
                    "{} duplicate environment default: {name}",
                    service.name
                );
            }
        }
        Ok(())
    }

    /// The child's environment: the parent variables it may inherit, then the
    /// defaults of the selected mode for variables the parent does not set,
    /// then the service's `environment` literals, which override everything.
    pub(crate) fn child_environment(
        &self,
        service: &Service,
        parent: impl IntoIterator<Item = (OsString, OsString)>,
    ) -> Vec<(OsString, OsString)> {
        let parent: BTreeMap<OsString, OsString> = parent.into_iter().collect();
        let mut child: BTreeMap<OsString, OsString> = parent
            .iter()
            .filter(|(key, _)| {
                key.to_str().is_some_and(|name| {
                    self.env_allowed(service, name)
                        && !service.environment_bindings.contains_key(name)
                })
            })
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        for (target, source) in &service.environment_bindings {
            if let Some(value) = parent.get(&OsString::from(source)) {
                child.insert(OsString::from(target), value.clone());
            }
        }
        for defaults in &service.environment_defaults {
            let selected = child
                .get(&OsString::from(&defaults.when_env))
                .is_some_and(|mode| mode.to_str() == Some(defaults.equals.as_str()));
            if !selected {
                continue;
            }
            for (name, value) in &defaults.values {
                child
                    .entry(OsString::from(name))
                    .or_insert_with(|| OsString::from(value));
            }
        }
        for (name, value) in &service.environment {
            child.insert(OsString::from(name), OsString::from(value));
        }
        child.into_iter().collect()
    }
}

fn requirement_exempt(
    conditions: &[RequiredEnvUnless],
    required: &str,
    env_value: &impl Fn(&str) -> Option<String>,
) -> bool {
    conditions.iter().any(|condition| {
        condition.name == required
            && env_value(&condition.when_env).as_deref() == Some(condition.equals.as_str())
    })
}

fn validate_required_env_unless(
    scope: &str,
    conditions: &[RequiredEnvUnless],
    required_env: &[String],
    mode_allowed: impl Fn(&str) -> bool,
) -> Result<()> {
    let mut conditional_names = HashSet::new();
    for condition in conditions {
        validate_env_name(&condition.name)?;
        validate_env_name(&condition.when_env)?;
        ensure!(
            required_env.contains(&condition.name),
            "{scope} conditional requirement {} is not required in its own scope",
            condition.name
        );
        ensure!(
            mode_allowed(&condition.when_env),
            "{scope} conditional requirement {} checks an env not inherited by the child: {}",
            condition.name,
            condition.when_env
        );
        ensure!(
            !condition.equals.is_empty() && condition.equals.trim() == condition.equals,
            "{scope} conditional requirement {} has an empty or padded value",
            condition.name
        );
        ensure!(
            conditional_names.insert(condition.name.as_str()),
            "{scope} duplicate conditional requirement: {}",
            condition.name
        );
    }
    Ok(())
}

fn env_is_set(value: Option<&str>) -> bool {
    value.is_some_and(|value| !value.trim().is_empty())
}

fn valid_service_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-')
}

fn validate_env_name(name: &str) -> Result<()> {
    ensure!(
        !name.is_empty()
            && name
                .bytes()
                .next()
                .is_some_and(|c| c.is_ascii_alphabetic() || c == b'_')
            && name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_'),
        "invalid environment variable name: {name}"
    );
    Ok(())
}

#[cfg(test)]
mod tests;
