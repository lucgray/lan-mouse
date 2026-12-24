//! User-visible Mouskip branding.
//!
//! Keep product branding here rather than scattering it through UI,
//! packaging, and platform integration code. Compatibility identifiers
//! such as the `lan-mouse` executable, config directory, IPC socket,
//! protocol, and service names intentionally remain unchanged so this
//! fork can interoperate with existing Lan Mouse installations.

pub const APP_NAME: &str = "Mouskip";
pub const APP_NAME_ZH: &str = "跳鼠";
pub const APP_DESCRIPTION: &str = "Share your mouse and keyboard across computers";
pub const APP_ID: &str = "io.github.lucgray.Mouskip";
pub const APP_ICON_NAME: &str = APP_ID;
pub const REPOSITORY_URL: &str = "https://github.com/lucgray/mouskip";
pub const ISSUES_URL: &str = "https://github.com/lucgray/mouskip/issues";

pub const RESOURCE_PREFIX: &str = "/io/github/lucgray/Mouskip";
pub const RESOURCE_ICON_PREFIX: &str = "/io/github/lucgray/Mouskip/icons";
pub const RESOURCE_STYLE_PATH: &str = "/io/github/lucgray/Mouskip/style.css";
pub const APP_ICON_RESOURCE: &str =
    "/io/github/lucgray/Mouskip/icons/256x256/apps/io.github.lucgray.Mouskip.png";
pub const APP_ICON_RESOURCE_128: &str =
    "/io/github/lucgray/Mouskip/icons/128x128/apps/io.github.lucgray.Mouskip.png";

pub const LAYER_SHELL_NAMESPACE: &str = "Mouskip Sharing";
pub const CLI_ABOUT: &str = "Mouskip CLI interface";

pub const COMPAT_BINARY_NAME: &str = "lan-mouse";
pub const COMPAT_CONFIG_DIR: &str = "lan-mouse";
