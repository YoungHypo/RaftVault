use std::env;
use std::str::FromStr;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeRole {
    Coordinator,
    Shard,
}

impl NodeRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Coordinator => "coordinator",
            Self::Shard => "shard",
        }
    }
}

impl FromStr for NodeRole {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "coordinator" => Ok(Self::Coordinator),
            "shard" => Ok(Self::Shard),
            other => Err(format!("unsupported NODE_ROLE value: {other}")),
        }
    }
}

#[derive(Debug, Clone)]
pub struct NodeConfig {
    pub node_id: u64,
    pub dc_id: u64,
    pub host: String,
    pub port: u16,
    pub role: NodeRole,
    pub election_timeout_ms: u64,
    pub heartbeat_interval_ms: u64,
}

impl NodeConfig {
    pub fn from_env(default_role: NodeRole) -> Result<Self, String> {
        let node_id = read_u64("NODE_ID", 1)?;
        let dc_id = read_u64("DC_ID", 1)?;
        let host = env::var("BIND_HOST").unwrap_or_else(|_| "127.0.0.1".to_string());
        let port = read_u16(
            "PORT",
            match default_role {
                NodeRole::Coordinator => 50051,
                NodeRole::Shard => 50061,
            },
        )?;
        let role = env::var("NODE_ROLE")
            .ok()
            .map(|v| NodeRole::from_str(v.as_str()))
            .transpose()?
            .unwrap_or(default_role);
        let election_timeout_ms = read_u64("ELECTION_TIMEOUT_MS", 300)?;
        let heartbeat_interval_ms = read_u64("HEARTBEAT_INTERVAL_MS", 100)?;

        Ok(Self {
            node_id,
            dc_id,
            host,
            port,
            role,
            election_timeout_ms,
            heartbeat_interval_ms,
        })
    }

    pub fn addr(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }
}

fn read_u64(key: &str, default: u64) -> Result<u64, String> {
    match env::var(key) {
        Ok(raw) => raw
            .parse::<u64>()
            .map_err(|e| format!("invalid {key}='{raw}': {e}")),
        Err(_) => Ok(default),
    }
}

fn read_u16(key: &str, default: u16) -> Result<u16, String> {
    match env::var(key) {
        Ok(raw) => raw
            .parse::<u16>()
            .map_err(|e| format!("invalid {key}='{raw}': {e}")),
        Err(_) => Ok(default),
    }
}
