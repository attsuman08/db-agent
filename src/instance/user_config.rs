//! User editable performance and behavior settings of an instance.
//!
//! Every instance has one settings file, stored next to its data at
//! `<data_dir>/<uuid>/config/<file>`. It is applied each time the container is created, which
//! happens on every start:
//!
//! - MariaDB and ClickHouse: the file is mounted into the directory the image already reads
//!   (`/etc/mysql/conf.d`, `/etc/clickhouse-server/config.d`).
//! - MongoDB: the file is mounted and passed with `--config`.
//! - PostgreSQL and Redis: the settings are turned into command line options (`-c key=value`,
//!   `--key value`).
//!
//! Options of the template command are placed after the user's settings, so the template wins
//! wherever both set the same thing. Settings the agent depends on (sockets, ports,
//! authentication, data and log paths) and settings that load code or run commands are refused
//! when the file is saved.

use super::DatabaseType;
use crate::database::data::StoredInstance;
use serde::Serialize;
use std::{
    collections::HashMap,
    hash::{Hash, Hasher},
    path::{Path, PathBuf},
    sync::LazyLock,
};
use utoipa::ToSchema;

pub const MAX_CONFIG_SIZE: usize = 64 * 1024;
const CONFIG_DIR: &str = "config";
const PREVIOUS_SUFFIX: &str = ".prev";

const MARIADB_TARGET: &str = "/etc/mysql/conf.d/zz-calagopus-user.cnf";
const CLICKHOUSE_TARGET: &str = "/etc/clickhouse-server/config.d/zz-calagopus-user.xml";
const MONGODB_TARGET: &str = "/etc/calagopus/mongod.conf";

#[derive(ToSchema, Serialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ConfigFormat {
    /// MariaDB option file (`my.cnf` syntax), server sections only.
    MariadbCnf,
    /// PostgreSQL `postgresql.conf` syntax.
    PostgresConf,
    /// Redis `redis.conf` syntax.
    RedisConf,
    /// MongoDB `mongod.conf`, YAML.
    MongodbYaml,
    /// ClickHouse server configuration, XML with a `<clickhouse>` root.
    ClickhouseXml,
}

pub struct ConfigSpec {
    pub format: ConfigFormat,
    pub file_name: &'static str,
    pub protected: &'static [&'static str],
}

const MARIADB_PROTECTED: &[&str] = &[
    "socket",
    "port",
    "bind_address",
    "networking",
    "grant_tables",
    "datadir",
    "basedir",
    "user",
    "pid_file",
    "init_file",
    "plugin_dir",
    "plugin_load",
    "plugin_load_add",
    "plugin_maturity",
    "unix_socket",
    "log_error",
    "secure_file_priv",
    "tmpdir",
    "super_read_only",
    "character_sets_dir",
    "lc_messages_dir",
];

const POSTGRES_PROTECTED: &[&str] = &[
    "listen_addresses",
    "port",
    "unix_socket_directories",
    "unix_socket_group",
    "unix_socket_permissions",
    "data_directory",
    "config_file",
    "hba_file",
    "ident_file",
    "external_pid_file",
    "include",
    "include_dir",
    "include_if_exists",
    "password_encryption",
    "shared_preload_libraries",
    "local_preload_libraries",
    "session_preload_libraries",
    "dynamic_library_path",
    "archive_command",
    "archive_library",
    "restore_command",
    "archive_cleanup_command",
    "recovery_end_command",
    "ssl_passphrase_command",
    "logging_collector",
    "log_destination",
];

const REDIS_PROTECTED: &[&str] = &[
    "bind",
    "bind-source-addr",
    "port",
    "tls-port",
    "unixsocket",
    "unixsocketperm",
    "unixsocketgroup",
    "protected-mode",
    "requirepass",
    "masterauth",
    "masteruser",
    "user",
    "aclfile",
    "rename-command",
    "dir",
    "dbfilename",
    "appenddirname",
    "appendfilename",
    "logfile",
    "pidfile",
    "include",
    "loadmodule",
    "enable-protected-configs",
    "enable-debug-command",
    "enable-module-command",
    "daemonize",
    "supervised",
    "replicaof",
    "slaveof",
    "cluster-enabled",
    "cluster-config-file",
];

const MONGODB_PROTECTED: &[&str] = &[
    "net.port",
    "net.bindIp",
    "net.bindIpAll",
    "net.unixDomainSocket",
    "net.tls",
    "net.ssl",
    "net.ipv6",
    "security",
    "storage.dbPath",
    "storage.directoryPerDB",
    "storage.engine",
    "systemLog.destination",
    "systemLog.path",
    "processManagement",
    "replication",
    "sharding",
    "setParameter.authenticationMechanisms",
    "setParameter.enableLocalhostAuthBypass",
];

const CLICKHOUSE_PROTECTED: &[&str] = &[
    "listen_host",
    "listen_try",
    "listen_reuse_port",
    "tcp_port",
    "tcp_port_secure",
    "tcp_with_proxy_port",
    "http_port",
    "https_port",
    "mysql_port",
    "postgresql_port",
    "grpc_port",
    "interserver_http_port",
    "interserver_https_port",
    "interserver_http_host",
    "interserver_http_credentials",
    "prometheus",
    "path",
    "tmp_path",
    "user_files_path",
    "format_schema_path",
    "access_control_path",
    "user_scripts_path",
    "user_defined_executable_functions_config",
    "dictionaries_config",
    "users_config",
    "user_directories",
    "users",
    "quotas",
    "include_from",
    "zookeeper",
    "keeper_server",
    "logger",
    "openSSL",
    "storage_configuration",
    "backups",
];

/// attributes that pull values from outside the file (environment, ZooKeeper, include files)
const CLICKHOUSE_FORBIDDEN_ATTRIBUTES: &[&str] = &["from_env", "from_zk", "incl"];

pub fn spec(database_type: DatabaseType) -> ConfigSpec {
    match database_type {
        DatabaseType::Mariadb => ConfigSpec {
            format: ConfigFormat::MariadbCnf,
            file_name: "my.cnf",
            protected: MARIADB_PROTECTED,
        },
        DatabaseType::Postgres => ConfigSpec {
            format: ConfigFormat::PostgresConf,
            file_name: "postgresql.conf",
            protected: POSTGRES_PROTECTED,
        },
        DatabaseType::Redis => ConfigSpec {
            format: ConfigFormat::RedisConf,
            file_name: "redis.conf",
            protected: REDIS_PROTECTED,
        },
        DatabaseType::Mongodb => ConfigSpec {
            format: ConfigFormat::MongodbYaml,
            file_name: "mongod.conf",
            protected: MONGODB_PROTECTED,
        },
        DatabaseType::Clickhouse => ConfigSpec {
            format: ConfigFormat::ClickhouseXml,
            file_name: "config.xml",
            protected: CLICKHOUSE_PROTECTED,
        },
    }
}

// ---------------------------------------------------------------------------------------------
// storage
// ---------------------------------------------------------------------------------------------

pub fn config_path(
    config: &crate::config::Config,
    uuid: uuid::Uuid,
    database_type: DatabaseType,
) -> PathBuf {
    config
        .data_path(uuid)
        .join(CONFIG_DIR)
        .join(spec(database_type).file_name)
}

fn previous_path(path: &Path) -> PathBuf {
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(PREVIOUS_SUFFIX);
    path.with_file_name(name)
}

async fn read_optional(path: &Path) -> std::io::Result<Option<String>> {
    match tokio::fs::read(path).await {
        Ok(bytes) => Ok(Some(String::from_utf8_lossy(&bytes).into_owned())),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err),
    }
}

pub struct StoredConfig {
    pub content: Option<String>,
    pub previous: Option<String>,
}

pub async fn read(
    config: &crate::config::Config,
    uuid: uuid::Uuid,
    database_type: DatabaseType,
) -> std::io::Result<StoredConfig> {
    let path = config_path(config, uuid, database_type);

    Ok(StoredConfig {
        content: read_optional(&path).await?,
        previous: read_optional(&previous_path(&path)).await?,
    })
}

/// writes the file atomically, keeping the content it replaces as the previous version
pub async fn write(
    config: &crate::config::Config,
    uuid: uuid::Uuid,
    database_type: DatabaseType,
    content: &str,
) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;

    let path = config_path(config, uuid, database_type);
    if let Some(parent) = path.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }

    if let Some(current) = read_optional(&path).await?
        && current != content
    {
        let previous = previous_path(&path);
        tokio::fs::write(&previous, current).await?;
        tokio::fs::set_permissions(&previous, std::fs::Permissions::from_mode(0o600)).await?;
    }

    let mut temporary = path.as_os_str().to_os_string();
    temporary.push(".tmp");
    let temporary = PathBuf::from(temporary);

    tokio::fs::write(&temporary, content).await?;
    // the database reads it from inside the container as its own user, and MariaDB ignores
    // option files that are writable by everyone
    tokio::fs::set_permissions(&temporary, std::fs::Permissions::from_mode(0o644)).await?;
    tokio::fs::rename(&temporary, &path).await?;

    Ok(())
}

// ---------------------------------------------------------------------------------------------
// tracking what the running container was created with
// ---------------------------------------------------------------------------------------------

static APPLIED: LazyLock<parking_lot::Mutex<HashMap<uuid::Uuid, u64>>> =
    LazyLock::new(Default::default);

fn content_hash(content: Option<&str>) -> u64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    content
        .filter(|content| !is_effectively_empty(content))
        .hash(&mut hasher);
    hasher.finish()
}

fn record_applied(uuid: uuid::Uuid, content: Option<&str>) {
    APPLIED.lock().insert(uuid, content_hash(content));
}

fn forget_applied(uuid: uuid::Uuid) {
    APPLIED.lock().remove(&uuid);
}

/// whether the container was created with different settings than the ones stored now,
/// `None` when unknown (the container was created before the agent last started)
pub fn differs_from_applied(uuid: uuid::Uuid, content: Option<&str>) -> Option<bool> {
    APPLIED
        .lock()
        .get(&uuid)
        .map(|applied| *applied != content_hash(content))
}

// ---------------------------------------------------------------------------------------------
// validation
// ---------------------------------------------------------------------------------------------

/// a file holding nothing but whitespace and comments
pub fn is_effectively_empty(content: &str) -> bool {
    content.lines().all(|line| {
        let line = line.trim();
        line.is_empty() || line.starts_with('#') || line.starts_with(';')
    }) && !content.contains('<')
}

pub enum ParsedConfig {
    /// the file is used as is
    File,
    /// the settings are passed on the command line
    Args(Vec<String>),
}

/// checks the file, returning one message per problem found
pub fn validate(database_type: DatabaseType, content: &str) -> Result<ParsedConfig, Vec<String>> {
    if content.len() > MAX_CONFIG_SIZE {
        return Err(vec![format!(
            "the file is too large, at most {} KiB are allowed",
            MAX_CONFIG_SIZE / 1024
        )]);
    }

    if content.contains('\0') {
        return Err(vec!["the file must not contain NUL bytes".to_string()]);
    }

    match database_type {
        DatabaseType::Mariadb => parse_mariadb(content).map(|()| ParsedConfig::File),
        DatabaseType::Postgres => parse_postgres(content).map(|settings| {
            ParsedConfig::Args(
                settings
                    .into_iter()
                    .flat_map(|(key, value)| ["-c".to_string(), format!("{key}={value}")])
                    .collect(),
            )
        }),
        DatabaseType::Redis => parse_redis(content).map(|directives| {
            ParsedConfig::Args(
                directives
                    .into_iter()
                    .flat_map(|mut directive| {
                        if let Some(name) = directive.first_mut() {
                            *name = format!("--{name}");
                        }
                        directive
                    })
                    .collect(),
            )
        }),
        DatabaseType::Mongodb => parse_mongodb(content).map(|()| ParsedConfig::File),
        DatabaseType::Clickhouse => parse_clickhouse(content).map(|()| ParsedConfig::File),
    }
}

fn protected_message(line: usize, key: &str) -> String {
    format!("line {line}: `{key}` is managed by the database agent and cannot be changed")
}

fn is_valid_key(key: &str, extra: &[char]) -> bool {
    !key.is_empty()
        && key
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || extra.contains(&c))
}

fn mariadb_section_allowed(section: &str) -> bool {
    let (base, version) = match section.split_once('-') {
        Some((base, version)) => (base, Some(version)),
        None => (section, None),
    };

    matches!(base, "mysqld" | "mariadb" | "mariadbd" | "server")
        && version.is_none_or(|version| {
            !version.is_empty()
                && version
                    .split('.')
                    .all(|part| !part.is_empty() && part.chars().all(|c| c.is_ascii_digit()))
        })
}

/// strips the prefixes MariaDB accepts in front of option names
fn mariadb_option_bases(name: &str) -> Vec<&str> {
    let mut bases = vec![name];
    let mut current = name;

    for prefix in ["loose_", "maximum_"] {
        if let Some(rest) = current.strip_prefix(prefix) {
            current = rest;
            bases.push(current);
        }
    }

    for prefix in ["skip_", "disable_", "enable_"] {
        if let Some(rest) = current.strip_prefix(prefix) {
            bases.push(rest);
        }
    }

    bases
}

fn parse_mariadb(content: &str) -> Result<(), Vec<String>> {
    #[derive(PartialEq)]
    enum Section {
        None,
        Allowed,
        Rejected,
    }

    let mut errors = Vec::new();
    let mut section = Section::None;

    for (index, raw) in content.lines().enumerate() {
        let line_no = index + 1;
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
            continue;
        }

        if line.starts_with('!') {
            errors.push(format!(
                "line {line_no}: include directives (`!include`, `!includedir`) are not allowed"
            ));
            continue;
        }

        if let Some(header) = line.strip_prefix('[') {
            let Some(name) = header
                .split(['#', ';'])
                .next()
                .unwrap_or("")
                .trim()
                .strip_suffix(']')
            else {
                errors.push(format!("line {line_no}: unterminated section header"));
                section = Section::Rejected;
                continue;
            };

            let name = name.trim().to_ascii_lowercase();
            if mariadb_section_allowed(&name) {
                section = Section::Allowed;
            } else {
                errors.push(format!(
                    "line {line_no}: section [{name}] is not allowed, use [mysqld], [mariadb], [mariadbd] or [server]"
                ));
                section = Section::Rejected;
            }
            continue;
        }

        match section {
            Section::Allowed => {}
            // already reported at the section header
            Section::Rejected => continue,
            Section::None => {
                errors.push(format!(
                    "line {line_no}: options must be inside a server section such as [mysqld]"
                ));
                section = Section::Rejected;
                continue;
            }
        }

        let key = line.split('=').next().unwrap_or("").trim();
        let normalized = key.to_ascii_lowercase().replace('-', "_");
        if !is_valid_key(&normalized, &['.']) {
            errors.push(format!("line {line_no}: invalid option name `{key}`"));
            continue;
        }

        if mariadb_option_bases(&normalized)
            .iter()
            .any(|base| MARIADB_PROTECTED.contains(base))
        {
            errors.push(protected_message(line_no, key));
        }
    }

    errors.is_empty().then_some(()).ok_or(errors)
}

fn parse_postgres(content: &str) -> Result<Vec<(String, String)>, Vec<String>> {
    let mut errors = Vec::new();
    let mut settings = Vec::new();

    for (index, raw) in content.lines().enumerate() {
        let line_no = index + 1;
        match parse_postgres_line(raw) {
            Ok(None) => {}
            Ok(Some((key, value))) => {
                if POSTGRES_PROTECTED.contains(&key.as_str()) {
                    errors.push(protected_message(line_no, &key));
                } else {
                    settings.push((key, value));
                }
            }
            Err(err) => errors.push(format!("line {line_no}: {err}")),
        }
    }

    errors.is_empty().then_some(settings).ok_or(errors)
}

fn parse_postgres_line(raw: &str) -> Result<Option<(String, String)>, String> {
    let line = raw.trim_start();
    if line.is_empty() || line.starts_with('#') {
        return Ok(None);
    }

    let key_len = line
        .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '.'))
        .unwrap_or(line.len());
    let (key, rest) = line.split_at_checked(key_len).unwrap_or((line, ""));
    if key.is_empty() || key.starts_with(|c: char| c.is_ascii_digit() || c == '.') {
        return Err("expected a setting name".to_string());
    }

    let mut rest = rest.trim_start();
    if let Some(after) = rest.strip_prefix('=') {
        rest = after.trim_start();
    }

    let mut value = String::new();
    let remainder;

    if let Some(quoted) = rest.strip_prefix('\'') {
        let mut chars = quoted.char_indices().peekable();
        let mut end = None;

        while let Some((i, c)) = chars.next() {
            match c {
                '\'' => {
                    if let Some((_, '\'')) = chars.peek() {
                        chars.next();
                        value.push('\'');
                    } else {
                        end = Some(i + 1);
                        break;
                    }
                }
                '\\' => match chars.next() {
                    Some((_, 'n')) => value.push('\n'),
                    Some((_, 't')) => value.push('\t'),
                    Some((_, 'r')) => value.push('\r'),
                    Some((_, 'b')) => value.push('\u{8}'),
                    Some((_, 'f')) => value.push('\u{c}'),
                    Some((_, other)) => value.push(other),
                    None => return Err("unterminated quoted value".to_string()),
                },
                c => value.push(c),
            }
        }

        let Some(end) = end else {
            return Err("unterminated quoted value".to_string());
        };
        remainder = quoted.get(end..).unwrap_or("");
    } else {
        let end = rest
            .find(|c: char| c.is_whitespace() || c == '#')
            .unwrap_or(rest.len());
        if end == 0 {
            return Err(format!("missing value for `{key}`"));
        }
        let (token, after) = rest.split_at_checked(end).unwrap_or((rest, ""));
        value.push_str(token);
        remainder = after;
    }

    let remainder = remainder.trim_start();
    if !remainder.is_empty() && !remainder.starts_with('#') {
        return Err(format!("unexpected text after the value of `{key}`"));
    }

    Ok(Some((key.to_ascii_lowercase(), value)))
}

/// splits a line the way Redis does (`sdssplitargs`)
fn split_redis_args(line: &str) -> Result<Vec<String>, String> {
    let mut args = Vec::new();
    let mut chars = line.chars().peekable();

    loop {
        while chars.next_if(|c| c.is_whitespace()).is_some() {}
        if chars.peek().is_none() {
            return Ok(args);
        }

        let mut current = String::new();
        let mut in_double = false;
        let mut in_single = false;

        loop {
            if in_double {
                match chars.next() {
                    None => return Err("unbalanced quotes".to_string()),
                    Some('\\') => match chars.next() {
                        Some('x') => {
                            let hex: String =
                                [chars.next(), chars.next()].into_iter().flatten().collect();
                            match u8::from_str_radix(&hex, 16) {
                                Ok(byte) if hex.len() == 2 => current.push(byte as char),
                                _ => {
                                    current.push('x');
                                    current.push_str(&hex);
                                }
                            }
                        }
                        Some('n') => current.push('\n'),
                        Some('r') => current.push('\r'),
                        Some('t') => current.push('\t'),
                        Some('b') => current.push('\u{8}'),
                        Some('a') => current.push('\u{7}'),
                        Some(other) => current.push(other),
                        None => return Err("unbalanced quotes".to_string()),
                    },
                    Some('"') => {
                        if chars.peek().is_some_and(|c| !c.is_whitespace()) {
                            return Err("a closing quote must be followed by a space".to_string());
                        }
                        break;
                    }
                    Some(c) => current.push(c),
                }
            } else if in_single {
                match chars.next() {
                    None => return Err("unbalanced quotes".to_string()),
                    Some('\\') if chars.peek() == Some(&'\'') => {
                        chars.next();
                        current.push('\'');
                    }
                    Some('\'') => {
                        if chars.peek().is_some_and(|c| !c.is_whitespace()) {
                            return Err("a closing quote must be followed by a space".to_string());
                        }
                        break;
                    }
                    Some(c) => current.push(c),
                }
            } else {
                match chars.peek() {
                    None => break,
                    Some(c) if c.is_whitespace() => break,
                    Some('"') => {
                        chars.next();
                        in_double = true;
                    }
                    Some('\'') => {
                        chars.next();
                        in_single = true;
                    }
                    Some(_) => current.push(chars.next().unwrap_or_default()),
                }
            }
        }

        args.push(current);
    }
}

fn parse_redis(content: &str) -> Result<Vec<Vec<String>>, Vec<String>> {
    let mut errors = Vec::new();
    let mut directives = Vec::new();

    for (index, raw) in content.lines().enumerate() {
        let line_no = index + 1;
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }

        let args = match split_redis_args(line) {
            Ok(args) => args,
            Err(err) => {
                errors.push(format!("line {line_no}: {err}"));
                continue;
            }
        };
        let Some((raw_name, values)) = args.split_first() else {
            continue;
        };

        let name = raw_name.to_ascii_lowercase();
        if !is_valid_key(&name, &['-']) {
            errors.push(format!("line {line_no}: invalid directive `{raw_name}`"));
            continue;
        }

        if REDIS_PROTECTED.contains(&name.as_str()) {
            errors.push(protected_message(line_no, &name));
            continue;
        }

        if values.is_empty() {
            errors.push(format!("line {line_no}: `{name}` needs a value"));
            continue;
        }

        // on the command line an argument starting with `--` would begin a new directive
        if values.iter().any(|arg| arg.starts_with("--")) {
            errors.push(format!("line {line_no}: values must not start with `--`"));
            continue;
        }

        let mut directive = Vec::with_capacity(args.len());
        directive.push(name);
        directive.extend_from_slice(values);
        directives.push(directive);
    }

    errors.is_empty().then_some(directives).ok_or(errors)
}

fn flatten_yaml(prefix: &str, value: &serde_json::Value, out: &mut Vec<String>) {
    match value {
        serde_json::Value::Object(map) if !map.is_empty() => {
            for (key, value) in map {
                let path = if prefix.is_empty() {
                    key.clone()
                } else {
                    format!("{prefix}.{key}")
                };
                flatten_yaml(&path, value, out);
            }
        }
        _ => out.push(prefix.to_string()),
    }
}

/// whether one dotted path is the other or lies below it
fn paths_overlap(a: &str, b: &str) -> bool {
    let a: Vec<String> = a.split('.').map(str::to_ascii_lowercase).collect();
    let b: Vec<String> = b.split('.').map(str::to_ascii_lowercase).collect();
    a.iter().zip(b.iter()).all(|(a, b)| a == b)
}

fn parse_mongodb(content: &str) -> Result<(), Vec<String>> {
    if is_effectively_empty(content) {
        return Ok(());
    }

    let value: serde_json::Value =
        serde_saphyr::from_str(content).map_err(|err| vec![format!("invalid YAML: {err}")])?;

    let serde_json::Value::Object(_) = value else {
        return Err(vec![
            "the file must be a YAML mapping, such as `storage:` and `operationProfiling:` sections"
                .to_string(),
        ]);
    };

    let mut paths = Vec::new();
    flatten_yaml("", &value, &mut paths);

    let errors: Vec<String> = paths
        .iter()
        .filter(|path| {
            MONGODB_PROTECTED
                .iter()
                .any(|protected| paths_overlap(path, protected))
        })
        .map(|path| format!("`{path}` is managed by the database agent and cannot be changed"))
        .collect();

    errors.is_empty().then_some(()).ok_or(errors)
}

fn parse_clickhouse(content: &str) -> Result<(), Vec<String>> {
    if content.trim().is_empty() {
        return Ok(());
    }

    let document =
        roxmltree::Document::parse(content).map_err(|err| vec![format!("invalid XML: {err}")])?;
    let root = document.root_element();

    if !matches!(root.tag_name().name(), "clickhouse" | "yandex") {
        return Err(vec![format!(
            "the root element must be <clickhouse>, found <{}>",
            root.tag_name().name()
        )]);
    }

    let line = |node: roxmltree::Node| document.text_pos_at(node.range().start).row;
    let mut errors = Vec::new();

    for node in root.descendants().filter(|node| node.is_element()) {
        for attribute in node.attributes() {
            if CLICKHOUSE_FORBIDDEN_ATTRIBUTES.contains(&attribute.name()) {
                errors.push(format!(
                    "line {}: the `{}` attribute is not allowed",
                    line(node),
                    attribute.name()
                ));
            }
        }
    }

    for node in root.children().filter(|node| node.is_element()) {
        let name = node.tag_name().name();
        if CLICKHOUSE_PROTECTED
            .iter()
            .any(|protected| protected.eq_ignore_ascii_case(name))
        {
            errors.push(protected_message(line(node) as usize, &format!("<{name}>")));
        }
    }

    errors.is_empty().then_some(()).ok_or(errors)
}

// ---------------------------------------------------------------------------------------------
// applying to the container
// ---------------------------------------------------------------------------------------------

pub struct ConfigMount {
    pub source: PathBuf,
    pub target: &'static str,
}

#[derive(Default)]
pub struct Injection {
    pub mounts: Vec<ConfigMount>,
    /// replaces the command of the container when set
    pub cmd: Option<Vec<String>>,
}

fn known_programs(database_type: DatabaseType) -> &'static [&'static str] {
    match database_type {
        DatabaseType::Postgres => &["postgres", "postmaster"],
        DatabaseType::Redis => &["redis-server", "valkey-server", "keydb-server"],
        DatabaseType::Mongodb => &["mongod"],
        DatabaseType::Mariadb => &["mariadbd", "mysqld"],
        DatabaseType::Clickhouse => &["clickhouse-server", "clickhouse"],
    }
}

fn basename(arg: &str) -> &str {
    arg.rsplit('/').next().unwrap_or(arg)
}

fn is_entrypoint(arg: &str) -> bool {
    basename(arg).contains("entrypoint")
}

/// finds where settings go in the template command: after the relay wrapper, the image
/// entrypoint script, the server program and (for Redis) its config file argument, and before
/// the template's own options. `None` for the command means the image default, whose
/// entrypoint starts the server when the first argument is an option.
fn insertion_point(database_type: DatabaseType, cmd: &[String]) -> Result<usize, String> {
    let mut index = 0;

    if cmd.first().map(String::as_str) == Some(crate::bins::RELAY_CONTAINER_PATH) {
        index = cmd
            .iter()
            .position(|arg| arg == "--")
            .map(|position| position + 1)
            .ok_or_else(|| {
                "the template command starts the relay without a database command".to_string()
            })?;

        if index == cmd.len() {
            return Err(
                "the template command starts the relay without a database command".to_string(),
            );
        }
    }

    while cmd.get(index).is_some_and(|arg| is_entrypoint(arg)) {
        index += 1;
    }

    if let Some(program) = cmd.get(index)
        && !program.starts_with('-')
    {
        if !known_programs(database_type).contains(&basename(program)) {
            return Err(format!(
                "the template command runs `{program}`, settings can only be passed to {}",
                known_programs(database_type).join(", ")
            ));
        }
        index += 1;

        if database_type == DatabaseType::Redis
            && cmd.get(index).is_some_and(|arg| !arg.starts_with('-'))
        {
            // redis-server <config file> [options]
            index += 1;
        }
    }

    Ok(index)
}

fn insert_args(
    database_type: DatabaseType,
    cmd: Option<&[String]>,
    args: Vec<String>,
) -> Result<Vec<String>, String> {
    let Some(cmd) = cmd.filter(|cmd| !cmd.is_empty()) else {
        return Ok(args);
    };

    let index = insertion_point(database_type, cmd)?;

    let (before, after) = cmd.split_at_checked(index).unwrap_or((cmd, &[]));

    let mut result = Vec::with_capacity(cmd.len() + args.len());
    result.extend_from_slice(before);
    result.extend(args);
    result.extend_from_slice(after);

    Ok(result)
}

/// checks that settings can be applied with the template command of the instance
pub fn check_compatible(data: &StoredInstance) -> Result<(), String> {
    let cmd = data.cmd.as_deref().filter(|cmd| !cmd.is_empty());

    match data.database_type {
        DatabaseType::Mariadb | DatabaseType::Clickhouse => Ok(()),
        DatabaseType::Postgres | DatabaseType::Redis => cmd.map_or(Ok(()), |cmd| {
            insertion_point(data.database_type, cmd).map(|_| ())
        }),
        DatabaseType::Mongodb => {
            let Some(cmd) = cmd else { return Ok(()) };
            insertion_point(data.database_type, cmd)?;

            if cmd
                .iter()
                .any(|arg| arg == "--config" || arg == "-f" || arg.starts_with("--config="))
            {
                return Err("the template command already passes its own --config file".to_string());
            }

            Ok(())
        }
    }
}

/// builds the mounts and command for the stored settings
pub fn plan(data: &StoredInstance, path: &Path, content: &str) -> Result<Injection, Vec<String>> {
    if is_effectively_empty(content) {
        return Ok(Injection::default());
    }

    let parsed = validate(data.database_type, content)?;
    check_compatible(data).map_err(|err| vec![err])?;

    let cmd = data.cmd.as_deref();
    let mount = |target| ConfigMount {
        source: path.to_path_buf(),
        target,
    };

    Ok(match (data.database_type, parsed) {
        (DatabaseType::Mariadb, _) => Injection {
            mounts: vec![mount(MARIADB_TARGET)],
            cmd: None,
        },
        (DatabaseType::Clickhouse, _) => Injection {
            mounts: vec![mount(CLICKHOUSE_TARGET)],
            cmd: None,
        },
        (DatabaseType::Mongodb, _) => Injection {
            mounts: vec![mount(MONGODB_TARGET)],
            cmd: Some(
                insert_args(
                    data.database_type,
                    cmd,
                    vec!["--config".to_string(), MONGODB_TARGET.to_string()],
                )
                .map_err(|err| vec![err])?,
            ),
        },
        (DatabaseType::Postgres | DatabaseType::Redis, ParsedConfig::Args(args)) => {
            if args.is_empty() {
                Injection::default()
            } else {
                Injection {
                    mounts: Vec::new(),
                    cmd: Some(insert_args(data.database_type, cmd, args).map_err(|err| vec![err])?),
                }
            }
        }
        (DatabaseType::Postgres | DatabaseType::Redis, ParsedConfig::File) => Injection::default(),
    })
}

/// reads the stored settings while the container is created. Problems are logged and the
/// container is created without them, a broken file must not keep the database from starting.
pub async fn prepare(config: &crate::config::Config, data: &StoredInstance) -> Injection {
    let path = config_path(config, data.uuid, data.database_type);

    let content = match read_optional(&path).await {
        Ok(content) => content,
        Err(err) => {
            tracing::warn!(instance = %data.uuid, "failed to read the database settings file: {err}");
            forget_applied(data.uuid);
            return Injection::default();
        }
    };

    let Some(content) = content else {
        record_applied(data.uuid, None);
        return Injection::default();
    };

    match plan(data, &path, &content) {
        Ok(injection) => {
            record_applied(data.uuid, Some(&content));
            injection
        }
        Err(errors) => {
            tracing::warn!(
                instance = %data.uuid,
                "not applying the database settings file: {}",
                errors.join("; ")
            );
            forget_applied(data.uuid);
            Injection::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn strings(args: &[&str]) -> Vec<String> {
        args.iter().map(|arg| arg.to_string()).collect()
    }

    #[test]
    fn mariadb_accepts_server_sections() {
        let content = "# tuning\n[mysqld]\ninnodb_buffer_pool_size = 256M\nmax-connections=200\nskip-name-resolve\n\n[mariadb-11.4]\nquery_cache_type=0\n";
        assert!(parse_mariadb(content).is_ok());
    }

    #[test]
    fn mariadb_rejects_protected_and_client_sections() {
        let errors = parse_mariadb(
            "[mysqld]\nsocket=/tmp/x.sock\nskip-grant-tables\nloose-skip-networking\n[client]\npassword=x\n!includedir /etc\n",
        )
        .unwrap_err();
        assert_eq!(errors.len(), 5, "{errors:?}");
        assert!(parse_mariadb("max_connections=1\n").is_err());
    }

    #[test]
    fn postgres_parses_values() {
        let settings = parse_postgres(
            "shared_buffers = 256MB  # comment\nwork_mem 16MB\nsearch_path = '\"$user\", public'\nlog_line_prefix = 'it''s %m '\n",
        )
        .unwrap();
        assert_eq!(
            settings,
            vec![
                ("shared_buffers".into(), "256MB".into()),
                ("work_mem".into(), "16MB".into()),
                ("search_path".into(), "\"$user\", public".into()),
                ("log_line_prefix".into(), "it's %m ".into()),
            ]
        );
    }

    #[test]
    fn postgres_rejects_protected_and_garbage() {
        let errors = parse_postgres(
            "unix_socket_directories = '/tmp'\nInclude = 'x'\nwork_mem = 1MB extra\nbroken = 'x\nempty =\n",
        )
        .unwrap_err();
        assert_eq!(errors.len(), 5, "{errors:?}");
    }

    #[test]
    fn redis_parses_directives() {
        let directives =
            parse_redis("maxmemory 256mb\nsave 900 1\nsave \"\"\nnotify-keyspace-events 'Ex'\n")
                .unwrap();
        assert_eq!(
            directives,
            vec![
                strings(&["maxmemory", "256mb"]),
                strings(&["save", "900", "1"]),
                strings(&["save", ""]),
                strings(&["notify-keyspace-events", "Ex"]),
            ]
        );
    }

    #[test]
    fn redis_rejects_protected() {
        let errors = parse_redis(
            "requirepass x\nRENAME-COMMAND FLUSHALL \"\"\ndir /\nmaxmemory\nlatency-tracking --x\n",
        )
        .unwrap_err();
        assert_eq!(errors.len(), 5, "{errors:?}");
    }

    #[test]
    fn mongodb_checks_paths() {
        assert!(parse_mongodb("storage:\n  wiredTiger:\n    engineConfig:\n      cacheSizeGB: 0.5\noperationProfiling:\n  mode: slowOp\n").is_ok());
        assert!(parse_mongodb("# nothing\n").is_ok());

        let errors =
            parse_mongodb("net:\n  maxIncomingConnections: 100\n  port: 1\nsecurity:\n  authorization: disabled\n")
                .unwrap_err();
        assert_eq!(errors.len(), 2, "{errors:?}");
        assert!(parse_mongodb("- a\n- b\n").is_err());
        assert!(parse_mongodb("storage: [\n").is_err());
    }

    #[test]
    fn clickhouse_checks_elements() {
        assert!(parse_clickhouse("<clickhouse><max_server_memory_usage_to_ram_ratio>0.8</max_server_memory_usage_to_ram_ratio></clickhouse>").is_ok());

        let errors = parse_clickhouse(
            "<clickhouse>\n<tcp_port>1</tcp_port>\n<Users/>\n<x from_env=\"PASSWORD\"/>\n</clickhouse>",
        )
        .unwrap_err();
        assert_eq!(errors.len(), 3, "{errors:?}");
        assert!(parse_clickhouse("<config/>").is_err());
        assert!(parse_clickhouse("<clickhouse>").is_err());
        assert!(
            parse_clickhouse("<!DOCTYPE x [<!ENTITY e SYSTEM \"file:///etc/passwd\">]><clickhouse>&e;</clickhouse>")
                .is_err()
        );
    }

    #[test]
    fn inserts_before_template_options() {
        let args = strings(&["-c", "work_mem=16MB"]);

        assert_eq!(
            insert_args(DatabaseType::Postgres, None, args.clone()).unwrap(),
            args
        );
        assert_eq!(
            insert_args(
                DatabaseType::Postgres,
                Some(&strings(&[
                    "postgres",
                    "-c",
                    "unix_socket_directories=/run/db"
                ])),
                args.clone()
            )
            .unwrap(),
            strings(&[
                "postgres",
                "-c",
                "work_mem=16MB",
                "-c",
                "unix_socket_directories=/run/db"
            ])
        );
        assert_eq!(
            insert_args(
                DatabaseType::Postgres,
                Some(&strings(&["-c", "port=1"])),
                args.clone()
            )
            .unwrap(),
            strings(&["-c", "work_mem=16MB", "-c", "port=1"])
        );
        assert_eq!(
            insert_args(
                DatabaseType::Redis,
                Some(&strings(&[
                    crate::bins::RELAY_CONTAINER_PATH,
                    "--forward",
                    "/run/a.sock=127.0.0.1:6379",
                    "--",
                    "docker-entrypoint.sh",
                    "redis-server",
                    "/etc/redis.conf",
                    "--unixsocket",
                    "/run/db/redis.sock",
                ])),
                strings(&["--maxmemory", "1gb"])
            )
            .unwrap(),
            strings(&[
                crate::bins::RELAY_CONTAINER_PATH,
                "--forward",
                "/run/a.sock=127.0.0.1:6379",
                "--",
                "docker-entrypoint.sh",
                "redis-server",
                "/etc/redis.conf",
                "--maxmemory",
                "1gb",
                "--unixsocket",
                "/run/db/redis.sock",
            ])
        );
    }

    #[test]
    fn refuses_unknown_commands() {
        assert!(
            insertion_point(
                DatabaseType::Postgres,
                &strings(&["bash", "-c", "postgres"])
            )
            .is_err()
        );
        assert!(
            insertion_point(
                DatabaseType::Redis,
                &strings(&[crate::bins::RELAY_CONTAINER_PATH, "--forward", "a=b"])
            )
            .is_err()
        );
    }

    #[test]
    fn effectively_empty() {
        assert!(is_effectively_empty("\n# a\n  ; b\n"));
        assert!(!is_effectively_empty("maxmemory 1mb\n"));
        assert!(!is_effectively_empty("<!-- x --><clickhouse/>"));
    }
}
