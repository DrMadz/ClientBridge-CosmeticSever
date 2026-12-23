//! Reads, validates, and resolves player appearances at startup.

use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap},
    fs, io,
    path::Path,
};
use uuid::Uuid;

// Equipped items map each cosmetic folder to one ID.
type Cosmetics = BTreeMap<String, String>;
// Ownership groups each player's owned IDs by cosmetic folder.
type Ownership = HashMap<Uuid, HashMap<String, Vec<String>>>;

// Editable player entry from tiers.json.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Profile {
    #[serde(default = "default_tier")]
    tier: String,
    badge_color: Option<String>,
    cape_id: Option<String>,
    #[serde(default)]
    cosmetics: Cosmetics,
}

// Badge texture ID and tint used in tier definitions and client replies.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Badge {
    id: String,
    color: String,
}

// Resolved appearance sent to the client.
#[derive(Serialize)]
pub struct Appearance {
    tier: String,
    badge: Badge,
    cosmetics: Cosmetics,
}

// In-memory profiles and the fallback for players without one.
pub struct PlayerData {
    players: HashMap<Uuid, Appearance>,
    default: Appearance,
}

impl PlayerData {
    pub fn load(directory: &Path) -> io::Result<Self> {
        // Read the tier definitions, profiles, and inventories at startup.
        let tiers: HashMap<String, Badge> = read_json(&directory.join("badge_tiers.json"))?;
        let profiles: HashMap<Uuid, Profile> = read_json(&directory.join("tiers.json"))?;
        let ownership: Ownership = read_json(&directory.join("ownership.json"))?;

        // Check badge IDs and colors before resolving profiles.
        for (tier, badge) in &tiers {
            if !valid_id(tier) || !valid_id(&badge.id) || !valid_color(&badge.color) {
                return Err(invalid(format!(
                    "Invalid badge definition for tier {tier:?}"
                )));
            }
        }
        let fallback = tiers
            .get("default")
            .ok_or_else(|| invalid("Missing default tier"))?;
        let mut players = HashMap::with_capacity(profiles.len());
        for (uuid, profile) in profiles {
            // Use the tier's tint unless the player has a color override.
            let tier_badge = tiers
                .get(&profile.tier)
                .ok_or_else(|| invalid(format!("{uuid}: unknown tier {:?}", profile.tier)))?;
            let color = profile
                .badge_color
                .unwrap_or_else(|| tier_badge.color.clone());
            if !valid_color(&color) {
                return Err(invalid(format!("{uuid}: expected a #RRGGBB badge color")));
            }

            // Fold the original cape_id field into the cosmetic map.
            let mut cosmetics = profile.cosmetics;
            if let Some(cape_id) = profile.cape_id {
                if cosmetics.insert("capes".into(), cape_id).is_some() {
                    return Err(invalid(format!("{uuid}: cape is equipped twice")));
                }
            }
            // Check the equipment limit, folder names, and ownership.
            if cosmetics.len() > 16 {
                return Err(invalid(format!(
                    "{uuid}: at most 16 cosmetics may be equipped"
                )));
            }
            for (kind, id) in &cosmetics {
                if matches!(kind.as_str(), "badges" | "Bages") || !valid_id(kind) || !valid_id(id) {
                    return Err(invalid(format!("{uuid}: invalid cosmetic {kind:?}/{id:?}")));
                }
                let owns_cosmetic = ownership
                    .get(&uuid)
                    .and_then(|inventory| inventory.get(kind))
                    .is_some_and(|ids| ids.contains(id));
                if !owns_cosmetic {
                    return Err(invalid(format!(
                        "{uuid}: equipped cosmetic {kind}/{id} is not owned"
                    )));
                }
            }

            // Keep the resolved appearance ready for WebSocket lookups.
            players.insert(
                uuid,
                Appearance {
                    tier: profile.tier,
                    badge: Badge {
                        id: tier_badge.id.clone(),
                        color,
                    },
                    cosmetics,
                },
            );
        }

        // Only equipped appearances are needed once the ownership check is complete.
        Ok(Self {
            players,
            default: Appearance {
                tier: default_tier(),
                badge: Badge {
                    id: fallback.id.clone(),
                    color: fallback.color.clone(),
                },
                cosmetics: Cosmetics::new(),
            },
        })
    }

    // Return the default badge for UUIDs without a saved profile.
    pub fn appearance(&self, uuid: &Uuid) -> &Appearance {
        self.players.get(uuid).unwrap_or(&self.default)
    }
}

fn default_tier() -> String {
    "default".into()
}

// Read a data file and include its path in any error.
fn read_json<T: DeserializeOwned>(path: &Path) -> io::Result<T> {
    let bytes = fs::read(path)
        .map_err(|err| io::Error::new(err.kind(), format!("{}: {err}", path.display())))?;
    // Windows editors may prepend a UTF-8 BOM.
    serde_json::from_slice(bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&bytes))
        .map_err(|err| invalid(format!("{}: {err}", path.display())))
}

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

// Restrict asset folder names and IDs to simple filename characters.
fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 48
        && id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
}

// Badge colors use six hexadecimal digits after #.
fn valid_color(color: &str) -> bool {
    color.len() == 7
        && color.starts_with('#')
        && color.as_bytes()[1..].iter().all(u8::is_ascii_hexdigit)
}
