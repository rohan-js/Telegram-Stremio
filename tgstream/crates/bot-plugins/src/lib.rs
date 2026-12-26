//! Registry for all 13 Telegram bot plugins migrated from `Backend/pyrofork/plugins/`.
//!
//! Coexistence safety:
//! - `BOT_POLLING_ENABLED` defaults to `false` so the Rust binary never steals updates
//!   from the live Python bot while running side-by-side.
//! - Only `scanner` is assigned to `PoolAssignment::LazyUserbotPool`; all other 12
//!   plugins run on `PoolAssignment::BotPool`.
//! - `BACKGROUND_JOB_LOCK` serializes heavy background ingestion/scanning jobs.

use std::sync::LazyLock;
use tokio::sync::Mutex;

/// Default coexistence flag: bot polling is OFF unless explicitly enabled.
pub const BOT_POLLING_ENABLED: bool = false;

/// Process-wide mutex serializing heavy background bot plugin jobs (scanner, fix_metadata, etc.).
pub static BACKGROUND_JOB_LOCK: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

/// Telegram client pool assigned to a plugin.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PoolAssignment {
    /// Standard bot-token MTProto pool (12 plugins).
    BotPool,
    /// Lazily-initialized userbot session pool (used strictly by `scanner`).
    LazyUserbotPool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PluginDescriptor {
    pub name: &'static str,
    pub pool: PoolAssignment,
    pub requires_owner: bool,
    pub uses_background_lock: bool,
    pub description: &'static str,
}

/// Complete registry of all 13 bot plugins (preserving upstream `reciever` spelling).
pub const PLUGIN_REGISTRY: [PluginDescriptor; 13] = [
    PluginDescriptor {
        name: "announce",
        pool: PoolAssignment::BotPool,
        requires_owner: true,
        uses_background_lock: true,
        description: "Broadcast announcements to users/channels.",
    },
    PluginDescriptor {
        name: "channels",
        pool: PoolAssignment::BotPool,
        requires_owner: true,
        uses_background_lock: false,
        description: "Manage authorized ingestion channels.",
    },
    PluginDescriptor {
        name: "fix_metadata",
        pool: PoolAssignment::BotPool,
        requires_owner: true,
        uses_background_lock: true,
        description: "Repair or re-match media metadata entries.",
    },
    PluginDescriptor {
        name: "group_security",
        pool: PoolAssignment::BotPool,
        requires_owner: true,
        uses_background_lock: false,
        description: "Enforce group authorization and security guards.",
    },
    PluginDescriptor {
        name: "help",
        pool: PoolAssignment::BotPool,
        requires_owner: false,
        uses_background_lock: false,
        description: "Display bot command help text.",
    },
    PluginDescriptor {
        name: "log",
        pool: PoolAssignment::BotPool,
        requires_owner: true,
        uses_background_lock: false,
        description: "Fetch redacted recent application logs.",
    },
    PluginDescriptor {
        name: "manual",
        pool: PoolAssignment::BotPool,
        requires_owner: true,
        uses_background_lock: true,
        description: "Manually ingest or override a specific media entry.",
    },
    PluginDescriptor {
        name: "reciever",
        pool: PoolAssignment::BotPool,
        requires_owner: false,
        uses_background_lock: false,
        description: "Channel message listener & ingestion queue producer.",
    },
    PluginDescriptor {
        name: "restart",
        pool: PoolAssignment::BotPool,
        requires_owner: true,
        uses_background_lock: false,
        description: "Controlled service restart command.",
    },
    PluginDescriptor {
        name: "scanner",
        pool: PoolAssignment::LazyUserbotPool,
        requires_owner: true,
        uses_background_lock: true,
        description: "Backfill historical channel messages via lazy userbot session.",
    },
    PluginDescriptor {
        name: "start",
        pool: PoolAssignment::BotPool,
        requires_owner: false,
        uses_background_lock: false,
        description: "Onboarding welcome message and addon links.",
    },
    PluginDescriptor {
        name: "subscription",
        pool: PoolAssignment::BotPool,
        requires_owner: false,
        uses_background_lock: false,
        description: "Private-beta token and subscription status commands.",
    },
    PluginDescriptor {
        name: "utilities",
        pool: PoolAssignment::BotPool,
        requires_owner: true,
        uses_background_lock: false,
        description: "Operational utility commands for admins.",
    },
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PluginConfig {
    pub bot_polling_enabled: bool,
}

impl Default for PluginConfig {
    fn default() -> Self {
        Self {
            bot_polling_enabled: BOT_POLLING_ENABLED,
        }
    }
}

/// Look up a plugin descriptor by name.
pub fn find_plugin(name: &str) -> Option<&'static PluginDescriptor> {
    PLUGIN_REGISTRY.iter().find(|p| p.name == name)
}

/// Return all plugins assigned to a given MTProto client pool.
pub fn plugins_for_pool(pool: PoolAssignment) -> Vec<&'static PluginDescriptor> {
    PLUGIN_REGISTRY.iter().filter(|p| p.pool == pool).collect()
}

/// Return the full plugin registry slice.
pub fn all_plugins() -> &'static [PluginDescriptor; 13] {
    &PLUGIN_REGISTRY
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn bot_polling_defaults_to_false_for_coexistence() {
        assert!(!BOT_POLLING_ENABLED);
        assert!(!PluginConfig::default().bot_polling_enabled);
    }

    #[test]
    fn registers_all_13_plugins_uniquely() {
        let expected = [
            "announce",
            "channels",
            "fix_metadata",
            "group_security",
            "help",
            "log",
            "manual",
            "reciever",
            "restart",
            "scanner",
            "start",
            "subscription",
            "utilities",
        ];
        assert_eq!(PLUGIN_REGISTRY.len(), 13);
        let names: HashSet<&str> = PLUGIN_REGISTRY.iter().map(|p| p.name).collect();
        assert_eq!(names.len(), 13);
        for name in expected {
            assert!(find_plugin(name).is_some(), "missing plugin {name}");
        }
    }

    #[test]
    fn only_scanner_uses_lazy_userbot_pool() {
        let userbot = plugins_for_pool(PoolAssignment::LazyUserbotPool);
        assert_eq!(userbot.len(), 1);
        assert_eq!(userbot[0].name, "scanner");

        let bot_pool = plugins_for_pool(PoolAssignment::BotPool);
        assert_eq!(bot_pool.len(), 12);
    }

    #[tokio::test]
    async fn background_job_lock_is_mutually_exclusive() {
        let guard = BACKGROUND_JOB_LOCK.try_lock();
        assert!(guard.is_ok());
        assert!(BACKGROUND_JOB_LOCK.try_lock().is_err());
        drop(guard);
        assert!(BACKGROUND_JOB_LOCK.try_lock().is_ok());
    }
}
