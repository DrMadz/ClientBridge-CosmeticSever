# Minecraft cosmetics server

Run `cargo run --release --locked` from the repository root. The server listens on `127.0.0.1:8080` by default. Set `COSMETICS_BIND` to override the listen address. Run the service from this directory so it can locate `Users` and `assets`.

## Player data

| File | Contents |
| --- | --- |
| `Users/tiers.json` | Profiles keyed by Minecraft UUID. Each profile can set a tier, a `#RRGGBB` badge color override, and its equipped cosmetics. |
| `Users/badge_tiers.json` | Badge texture ID and default color for each tier. Includes default, paid, media, staff, and founder. Add new tier names here before assigning them. |
| `Users/ownership.json` | Owned cosmetics only. Each UUID maps to cosmetic folders and compact arrays of owned IDs. Omit players with no owned cosmetics. |

A profile can equip one item per cosmetic folder. The original `cape_id` field is supported as an alternative to the `capes` entry in `cosmetics`. An equipped item must be present in the same player's ownership record.

```json
{
  "98d3a04d-ea6a-426e-b7c6-d68f0385796f": {
    "tier": "founder",
    "badge_color": "#FFAA00",
    "cosmetics": {
      "capes": "founder_cape",
      "hats": "party_hat"
    }
  }
}
```

For that example, the ownership entry would be `{"capes":["founder_cape"],"hats":["party_hat"]}`. Supply the hat texture at `assets/hats/party_hat.png`. Use lowercase ASCII letters, digits, underscores, and hyphens for tier names, cosmetic folder names, and IDs, with a maximum of 48 characters. Badge textures come from the tier definition.

The three JSON files are read once at startup. The server validates the equipped items against ownership, then releases the ownership data from memory. Edit the files locally or with the separate management app and restart the server to apply changes. Give the service account read-only access to `Users` and write access to the separate editor account.

## Client protocol

Connect to `/ws` and send a text frame within 10 seconds.

```json
{"type":"hello","uuid":"98d3a04d-ea6a-426e-b7c6-d68f0385796f"}
```

After `{"type":"ready"}`, send a batched query for UUIDs visible in the Minecraft client. Include the local player's UUID to load their own appearance.

```json
{"type":"query_players","uuids":["98d3a04d-ea6a-426e-b7c6-d68f0385796f"]}
```

The response includes requested UUIDs with an active session. Players without a profile get the default badge and an empty cosmetics map.

```json
{
  "type": "player_list",
  "players": [
    {
      "uuid": "98d3a04d-ea6a-426e-b7c6-d68f0385796f",
      "tier": "founder",
      "badge": {"id":"bage","color":"#FFAA00"},
      "cosmetics": {"capes":"founder_cape"}
    }
  ]
}
```

The client supplies its UUID in `hello`. Treat the resulting presence as self-reported and match each appearance to the UUID already known by Minecraft. The server derives all displayed tiers, badge colors, and equipped cosmetics from its local data.

Texture requests use HTTP GET and are cacheable for one hour. Badge IDs resolve to `/assets/badges/{id}.png` and are tinted by the client. This route serves the existing `assets/Bages` folder. Other cosmetics resolve to `/assets/{folder}/{id}.png`. Each tier initially shares the existing badge PNG with a different default tint. Set a tier's badge ID to the filename stem of a new PNG in `assets/Bages` to give it distinct artwork.

Requests are capped at 8 KiB and 128 UUIDs per query. Send queries at least 500 ms apart. The server returns `too_many_players` or `invalid_request` as error codes. Sending text too quickly produces `rate_limited` and disconnects the session. Send a WebSocket ping around every 30 seconds while idle. Sessions expire after 90 seconds without a frame.

## Hosting

The server caps WebSockets at 6,000 to leave room above the 5,000-player target. Each connection keeps a small presence record and performs batched lookups against a shared in-memory snapshot. Clients should query when their visible players change and cache textures locally. Use a reverse proxy for public HTTPS and WSS, and account for the simultaneous sockets in both the service and proxy file descriptor limits. On a two-core VM, start with two Tokio workers and size the host using measurements from the expected query and texture workload. Oracle currently lists 2 Ampere A1 OCPUs and 12 GB of RAM for the Always Free allowance. [Oracle Always Free resources](https://docs.oracle.com/en-us/iaas/Content/FreeTier/freetier_topic-Always_Free_Resources.htm)
