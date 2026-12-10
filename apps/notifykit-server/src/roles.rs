//! Execution roles: one binary, deployed whole or split by job.
//!
//! | Role | Serves | Scales on |
//! |---|---|---|
//! | `api` | publishing, inbox, devices, delivery reports, gRPC `Publish` | requests, CPU |
//! | `gateway` | SSE, WebSocket, gRPC `Subscribe` | open connections |
//! | `worker` | the outbox relay, channel deliveries, retention | queue lag |
//! | `all` | everything (the default) | |

use std::fmt;

use notifykit::push::PushCheck;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct RoleSet {
    pub api: bool,
    pub gateway: bool,
    pub worker: bool,
}

impl RoleSet {
    pub const ALL: Self = Self {
        api: true,
        gateway: true,
        worker: true,
    };

    pub fn is_all(self) -> bool {
        self == Self::ALL
    }

    /// `all`, or a comma-separated list of `api`, `gateway`, `worker`.
    pub fn parse(text: &str) -> Result<Self, String> {
        let mut roles = Self {
            api: false,
            gateway: false,
            worker: false,
        };
        for role in text.split(',').map(str::trim).filter(|r| !r.is_empty()) {
            match role {
                "all" => roles = Self::ALL,
                "api" => roles.api = true,
                "gateway" => roles.gateway = true,
                "worker" => roles.worker = true,
                other => {
                    return Err(format!(
                        "unknown role {other:?}: use all, or any of api, gateway, worker"
                    ));
                }
            }
        }
        if roles
            == (Self {
                api: false,
                gateway: false,
                worker: false,
            })
        {
            return Err("no role given: use all, or any of api, gateway, worker".into());
        }
        Ok(roles)
    }

    pub fn names(self) -> Vec<&'static str> {
        [
            (self.api, "api"),
            (self.gateway, "gateway"),
            (self.worker, "worker"),
        ]
        .into_iter()
        .filter_map(|(on, name)| on.then_some(name))
        .collect()
    }
}

impl Default for RoleSet {
    fn default() -> Self {
        Self::ALL
    }
}

impl fmt::Debug for RoleSet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.is_all() {
            f.write_str("all")
        } else {
            f.write_str(&self.names().join(","))
        }
    }
}

impl Serialize for RoleSet {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&format!("{self:?}"))
    }
}

impl<'de> Deserialize<'de> for RoleSet {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        Self::parse(&text).map_err(serde::de::Error::custom)
    }
}

/// What the command line asked for.
#[derive(Debug, PartialEq, Eq)]
pub enum Command {
    Serve {
        role: Option<RoleSet>,
    },
    /// Try the configured push credentials against FCM and APNs.
    CheckPush(PushCheck),
    Help,
    Version,
}

pub const USAGE: &str = "\
notifykit-server: notifications over HTTP, SSE, WebSocket and gRPC

Usage: notifykit-server [serve] [--role <roles>]
       notifykit-server check-push [--fcm-token <token> [--send]] [--apns-token <token>]

  --role <roles>  all (default), or any of api, gateway, worker, comma-separated.
                  Overrides `role` in the config file and NOTIFYKIT_ROLE.
  -h, --help      This text.
  -V, --version   The version.

check-push tries the configured push credentials ([channels.fcm], [channels.apns])
against Google and Apple, then exits: 0 if every provider accepted them.
Without tokens nothing is delivered: FCM validates a message to the topic
\"notifykit-check\" and APNs gets a placeholder device token.

  --fcm-token <token>   Have FCM validate a message to this device instead.
  --send                And deliver it: a test notification shows up.
  --apns-token <token>  Send a test notification to this Apple device (APNs
                        has no dry run).

Configuration: notifykit.toml (or $NOTIFYKIT_CONFIG) and NOTIFYKIT_* variables.";

/// Parses `notifykit-server [serve] [--role X]` and
/// `notifykit-server check-push …` (the program name excluded).
pub fn parse_args<I: IntoIterator<Item = String>>(args: I) -> Result<Command, String> {
    let mut role = None;
    let mut args = args.into_iter().peekable();
    match args.peek().map(String::as_str) {
        Some("serve") => {
            args.next();
        }
        Some("check-push") => {
            args.next();
            return parse_check_push(args);
        }
        _ => {}
    }
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-h" | "--help" | "help" => return Ok(Command::Help),
            "-V" | "--version" => return Ok(Command::Version),
            "--role" => {
                let value = args.next().ok_or("--role needs a value")?;
                role = Some(RoleSet::parse(&value)?);
            }
            other => match other.strip_prefix("--role=") {
                Some(value) => role = Some(RoleSet::parse(value)?),
                None => return Err(format!("unexpected argument {other:?}\n\n{USAGE}")),
            },
        }
    }
    Ok(Command::Serve { role })
}

fn parse_check_push(mut args: impl Iterator<Item = String>) -> Result<Command, String> {
    let mut check = PushCheck::default();
    while let Some(arg) = args.next() {
        let (flag, inline) = match arg.split_once('=') {
            Some((flag, value)) => (flag.to_owned(), Some(value.to_owned())),
            None => (arg, None),
        };
        let mut value = |flag: &str| {
            inline
                .clone()
                .or_else(|| args.next())
                .filter(|value| !value.is_empty())
                .ok_or_else(|| format!("{flag} needs a value"))
        };
        match flag.as_str() {
            "-h" | "--help" => return Ok(Command::Help),
            "--fcm-token" => check.fcm_device = Some(value("--fcm-token")?),
            "--apns-token" => check.apns_device = Some(value("--apns-token")?),
            "--send" if inline.is_none() => check.fcm_send = true,
            other => return Err(format!("unexpected argument {other:?}\n\n{USAGE}")),
        }
    }
    if check.fcm_send && check.fcm_device.is_none() {
        return Err("--send needs --fcm-token: FCM delivers to a device".into());
    }
    Ok(Command::CheckPush(check))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(list: &[&str]) -> Result<Command, String> {
        parse_args(list.iter().map(|s| (*s).to_owned()))
    }

    #[test]
    fn roles_parse() {
        assert_eq!(RoleSet::parse("all").unwrap(), RoleSet::ALL);
        let split = RoleSet::parse("api, gateway").unwrap();
        assert!(split.api && split.gateway && !split.worker);
        assert_eq!(format!("{split:?}"), "api,gateway");
        assert_eq!(
            format!("{:?}", RoleSet::parse("worker,api,gateway").unwrap()),
            "all"
        );
        assert!(RoleSet::parse("relay").is_err());
        assert!(RoleSet::parse(" , ").is_err());
    }

    #[test]
    fn command_line() {
        assert_eq!(args(&[]).unwrap(), Command::Serve { role: None });
        let gateway = RoleSet::parse("gateway").unwrap();
        assert_eq!(
            args(&["serve", "--role", "gateway"]).unwrap(),
            Command::Serve {
                role: Some(gateway)
            }
        );
        assert_eq!(
            args(&["--role=gateway"]).unwrap(),
            Command::Serve {
                role: Some(gateway)
            }
        );
        assert_eq!(args(&["--help"]).unwrap(), Command::Help);
        assert_eq!(args(&["-V"]).unwrap(), Command::Version);
        assert!(args(&["--role"]).is_err());
        assert!(args(&["--role", "nope"]).is_err());
        assert!(args(&["--port", "80"]).is_err());
    }

    #[test]
    fn check_push_command_line() {
        assert_eq!(
            args(&["check-push"]).unwrap(),
            Command::CheckPush(PushCheck::default())
        );
        assert_eq!(
            args(&[
                "check-push",
                "--fcm-token",
                "f1",
                "--send",
                "--apns-token=a1"
            ])
            .unwrap(),
            Command::CheckPush(PushCheck {
                fcm_device: Some("f1".into()),
                fcm_send: true,
                apns_device: Some("a1".into()),
            })
        );
        assert_eq!(args(&["check-push", "--help"]).unwrap(), Command::Help);
        assert!(
            args(&["check-push", "--send"]).is_err(),
            "--send needs a device"
        );
        assert!(args(&["check-push", "--fcm-token"]).is_err());
        assert!(args(&["check-push", "--fcm-token="]).is_err());
        assert!(args(&["check-push", "--send=yes", "--fcm-token", "f"]).is_err());
        assert!(args(&["check-push", "--role", "api"]).is_err());
        // Only first: `serve check-push` isn't the subcommand.
        assert!(args(&["serve", "check-push"]).is_err());
    }
}
