//! Resolves player appearances and saves first-time profiles.

use dashmap::DashSet;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap},
    fs, io,
    io::{BufWriter, Write},
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::{mpsc, oneshot};
use uuid::Uuid;

const PROFILE_FILE: &str = "equpieded.json";
const STANDARD_TIER: &str = "standard";
const REGISTRATION_BATCH: usize = 1024;
const REGISTRATION_DELAY: Duration = Duration::from_millis(25);

// Equipped items map each cosmetic folder to one ID.
type Cosmetics = BTreeMap<String, String>;
// Ownership groups each player's owned IDs by cosmetic folder.
type Ownership = HashMap<Uuid, HashMap<String, Vec<String>>>;

// Editable player entry from equpieded.json.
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
    standard: Appearance,
    registered: Arc<DashSet<Uuid>>,
    registrations: mpsc::Sender<Registration>,
}

// A first-time join waits for the profile file to be saved.
struct Registration {
    uuid: Uuid,
    saved: oneshot::Sender<bool>,
}

impl PlayerData {
    pub fn load(directory: &Path) -> io::Result<Self> {
        // Read the tier definitions, profiles, and inventories at startup.
        let tiers: HashMap<String, Badge> = read_json(&directory.join("badge_tiers.json"))?;
        let profile_path = directory.join(PROFILE_FILE);
        let profiles: HashMap<Uuid, Profile> = read_json(&profile_path)?;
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
            .get(STANDARD_TIER)
            .ok_or_else(|| invalid("Missing standard tier"))?;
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

        // Keep resolved appearances in memory and queue writes for first-time joins.
        let registered = Arc::new(DashSet::new());
        let (registrations, pending) = mpsc::channel(REGISTRATION_BATCH);
        tokio::spawn(save_registrations(
            profile_path,
            registered.clone(),
            pending,
        ));
        Ok(Self {
            players,
            standard: Appearance {
                tier: default_tier(),
                badge: Badge {
                    id: fallback.id.clone(),
                    color: fallback.color.clone(),
                },
                cosmetics: Cosmetics::new(),
            },
            registered,
            registrations,
        })
    }

    // New accounts share the standard appearance until profiles are reloaded.
    pub fn appearance(&self, uuid: &Uuid) -> &Appearance {
        self.players.get(uuid).unwrap_or(&self.standard)
    }

    // Returning players can skip the profile writer.
    pub async fn register(&self, uuid: Uuid) -> bool {
        if self.players.contains_key(&uuid) || self.registered.contains(&uuid) {
            return true;
        }
        let (saved, result) = oneshot::channel();
        self.registrations
            .send(Registration { uuid, saved })
            .await
            .is_ok()
            && result.await.unwrap_or(false)
    }
}

fn default_tier() -> String {
    STANDARD_TIER.into()
}

// Batch first-time joins so a wave of new players shares one disk write.
async fn save_registrations(
    path: PathBuf,
    registered: Arc<DashSet<Uuid>>,
    mut pending: mpsc::Receiver<Registration>,
) {
    let mut batch = Vec::new();
    while pending.recv_many(&mut batch, REGISTRATION_BATCH).await != 0 {
        tokio::time::sleep(REGISTRATION_DELAY).await;
        while batch.len() < REGISTRATION_BATCH {
            let Ok(registration) = pending.try_recv() else {
                break;
            };
            batch.push(registration);
        }

        let uuids: Vec<_> = batch
            .iter()
            .map(|registration| registration.uuid)
            .filter(|uuid| !registered.contains(uuid))
            .collect();
        let saved = if uuids.is_empty() {
            true
        } else {
            let destination = path.clone();
            match tokio::task::spawn_blocking(move || add_profiles(&destination, &uuids)).await {
                Ok(Ok(())) => true,
                Ok(Err(err)) => {
                    eprintln!("Failed to save {}: {err}", path.display());
                    false
                }
                Err(err) => {
                    eprintln!("Profile writer failed: {err}");
                    false
                }
            }
        };
        for registration in batch.drain(..) {
            if saved {
                registered.insert(registration.uuid);
            }
            let _ = registration.saved.send(saved);
        }
    }
}

// Preserve existing entries and replace the JSON only after its new copy is complete.
fn add_profiles(path: &Path, uuids: &[Uuid]) -> io::Result<()> {
    let mut profiles: BTreeMap<Uuid, serde_json::Value> = read_json(path)?;
    let mut changed = false;
    for uuid in uuids {
        profiles.entry(*uuid).or_insert_with(|| {
            changed = true;
            serde_json::json!({ "tier": STANDARD_TIER })
        });
    }
    if !changed {
        return Ok(());
    }

    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let temporary = path.with_extension(format!("{}.{}.tmp", std::process::id(), timestamp));
    let file = fs::File::options()
        .write(true)
        .create_new(true)
        .open(&temporary)?;
    let mut writer = BufWriter::new(file);
    let result = (|| {
        serde_json::to_writer_pretty(&mut writer, &profiles)?;
        writer.write_all(b"\n")?;
        writer.flush()?;
        writer.get_ref().sync_all()
    })();
    drop(writer);
    let result = result.and_then(|()| fs::rename(&temporary, path));
    if result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    result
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
