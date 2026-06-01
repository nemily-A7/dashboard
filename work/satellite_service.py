"""
MICA Center — Service d'Imagerie Satellite
==========================================
Providers :
  Primaire  → Sentinel-2 L2A (optique 10m/px) } Copernicus Data Space
              Sentinel-1 SAR-VV  (radar 20m/px) }  Ecosystem (OAuth2)
  Fallback  → Esri World Imagery tiles           (fond cartographique, DEMO)

Configuration — fichier .env à la racine :
  COPERNICUS_CLIENT_ID=<client_id>
  COPERNICUS_CLIENT_SECRET=<client_secret>
  COPERNICUS_INSTANCE_ID=<instance_id>

Sans credentials, le service bascule en MODE DÉMONSTRATION :
  - Imagerie fond cartographique Esri (composite, non datée)
  - Métadonnées simulées avec horodatage plausible
  - Bandeau "ENVIRONNEMENT DÉMONSTRATION" visible sur chaque image
"""

import sqlite3
import json
import math
import os
import time
import random
import threading
import urllib.request
import urllib.parse
from datetime import datetime, timezone, timedelta

# ── Configuration ────────────────────────────────────────────────────────────
COPERNICUS_TOKEN_URL = (
    "https://identity.dataspace.copernicus.eu"
    "/auth/realms/CDSE/protocol/openid-connect/token"
)
COPERNICUS_WMS_BASE = "https://sh.dataspace.copernicus.eu/ogc/wms"
ESRI_TILE_URL = (
    "https://server.arcgisonline.com/ArcGIS/rest/services"
    "/World_Imagery/MapServer/tile/{z}/{y}/{x}"
)

CACHE_TTL_S = 24 * 3600   # 24 heures
TOKEN_MARGIN_S = 60        # renouvelle le token 60 s avant expiration

# ── Capteurs disponibles ──────────────────────────────────────────────────────
SENSORS = {
    "s2": {
        "layer":      "TRUE_COLOR_S2L2A",
        "label":      "Sentinel-2 L2A",
        "resolution": 10,
        "revisit_d":  5,
    },
    "s1": {
        "layer":      "SAR_VV_DB",
        "label":      "Sentinel-1 SAR-VV",
        "resolution": 20,
        "revisit_d":  6,
    },
}


# ════════════════════════════════════════════════════════════════════════════
class SatelliteService:
    """Service central d'imagerie satellite pour MICA Center."""

    def __init__(self, cache_path: str,
                 client_id: str | None = None,
                 client_secret: str | None = None,
                 instance_id: str | None = None):
        self.client_id     = client_id
        self.client_secret = client_secret
        self.instance_id   = instance_id
        self.demo_mode     = not (client_id and client_secret and instance_id)

        self._token:     str | None = None
        self._token_exp: float      = 0.0
        self._lock = threading.Lock()

        self._cache_path = cache_path
        self._init_cache()

        status = "⚠  MODE DÉMONSTRATION — Esri fallback" if self.demo_mode else \
                 "✅ Copernicus Data Space connecté"
        print(f"[Satellite] {status}")

    # ── Cache SQLite ─────────────────────────────────────────────────────────

    def _init_cache(self):
        with sqlite3.connect(self._cache_path) as c:
            c.execute("""
                CREATE TABLE IF NOT EXISTS sat_cache (
                    key  TEXT PRIMARY KEY,
                    data TEXT NOT NULL,
                    ts   REAL NOT NULL
                )""")
            c.execute("""
                CREATE TABLE IF NOT EXISTS tile_cache (
                    key  TEXT PRIMARY KEY,
                    data BLOB NOT NULL,
                    ts   REAL NOT NULL
                )""")

    def _cache_get(self, key: str) -> dict | None:
        try:
            with sqlite3.connect(self._cache_path) as c:
                row = c.execute(
                    "SELECT data, ts FROM sat_cache WHERE key=?", (key,)
                ).fetchone()
            if row and (time.time() - row[1]) < CACHE_TTL_S:
                return json.loads(row[0])
        except Exception:
            pass
        return None

    def _cache_set(self, key: str, data: dict):
        try:
            with sqlite3.connect(self._cache_path) as c:
                c.execute(
                    "INSERT OR REPLACE INTO sat_cache VALUES (?,?,?)",
                    (key, json.dumps(data, ensure_ascii=False), time.time())
                )
        except Exception:
            pass

    def tile_cache_get(self, z, y, x) -> bytes | None:
        key = f"{z}/{y}/{x}"
        try:
            with sqlite3.connect(self._cache_path) as c:
                row = c.execute(
                    "SELECT data, ts FROM tile_cache WHERE key=?", (key,)
                ).fetchone()
            if row and (time.time() - row[1]) < CACHE_TTL_S:
                return row[0]
        except Exception:
            pass
        return None

    def tile_cache_set(self, z, y, x, data: bytes):
        key = f"{z}/{y}/{x}"
        try:
            with sqlite3.connect(self._cache_path) as c:
                c.execute(
                    "INSERT OR REPLACE INTO tile_cache VALUES (?,?,?)",
                    (key, data, time.time())
                )
        except Exception:
            pass

    # ── Conversion géographique ───────────────────────────────────────────────

    @staticmethod
    def latlon_to_tile(lat: float, lon: float, zoom: int) -> tuple[int, int]:
        """Retourne (x, y) dans la convention slippy-map (OSM/Esri)."""
        n   = 2 ** zoom
        x   = int((lon + 180.0) / 360.0 * n)
        lat_r = math.radians(lat)
        y   = int((1.0 - math.log(math.tan(lat_r) + 1.0 / math.cos(lat_r))
                   / math.pi) / 2.0 * n)
        return x, max(0, y)

    @staticmethod
    def _bbox_for(lat: float, lon: float, delta: float = 0.05) -> list[float]:
        return [
            round(lat - delta, 6), round(lon - delta, 6),
            round(lat + delta, 6), round(lon + delta, 6),
        ]

    @staticmethod
    def _haversine_km(lat1, lon1, lat2, lon2) -> float:
        R, r = 6371.0, math.pi / 180.0
        dLat = (lat2 - lat1) * r
        dLon = (lon2 - lon1) * r
        a    = math.sin(dLat/2)**2 + \
               math.cos(lat1*r) * math.cos(lat2*r) * math.sin(dLon/2)**2
        return R * 2 * math.atan2(math.sqrt(a), math.sqrt(1-a))

    # ── Authentification Copernicus (OAuth2 client credentials) ──────────────

    def _get_token(self) -> str:
        with self._lock:
            if self._token and time.time() < self._token_exp - TOKEN_MARGIN_S:
                return self._token
            data = urllib.parse.urlencode({
                "grant_type":    "client_credentials",
                "client_id":     self.client_id,
                "client_secret": self.client_secret,
            }).encode()
            req = urllib.request.Request(
                COPERNICUS_TOKEN_URL,
                data=data,
                headers={"Content-Type": "application/x-www-form-urlencoded"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=10) as resp:
                payload = json.loads(resp.read())
            self._token     = payload["access_token"]
            self._token_exp = time.time() + payload.get("expires_in", 3600)
            return self._token

    # ── Endpoint principal : snapshot ─────────────────────────────────────────

    def get_snapshot(self, lat: float, lon: float,
                     sensor: str = "s2",
                     date_max: str | None = None) -> dict:
        """
        Retourne les métadonnées + URL de la dernière acquisition disponible.
        En mode démo : génère des métadonnées plausibles + tile Esri.
        """
        sensor = sensor if sensor in SENSORS else "s2"
        cache_key = f"snap_{lat:.4f}_{lon:.4f}_{sensor}"
        cached = self._cache_get(cache_key)
        if cached:
            return cached

        if self.demo_mode:
            result = self._mock_snapshot(lat, lon, sensor)
        else:
            try:
                result = self._copernicus_snapshot(lat, lon, sensor, date_max)
            except Exception as e:
                print(f"[Satellite] Copernicus error: {e} — fallback mock")
                result = self._mock_snapshot(lat, lon, sensor)

        self._cache_set(cache_key, result)
        return result

    def _mock_snapshot(self, lat: float, lon: float, sensor: str) -> dict:
        """Génère une réponse plausible avec tuile Esri en fond."""
        info    = SENSORS[sensor]
        age_h   = random.uniform(18, 5 * 24)
        acq_dt  = datetime.utcnow() - timedelta(hours=age_h)
        age_d   = age_h / 24
        cloud   = round(random.uniform(3, 28), 1)
        zoom    = 16
        x, y    = self.latlon_to_tile(lat, lon, zoom)
        bbox    = self._bbox_for(lat, lon, 0.008)

        # Fraîcheur
        if age_d < 2:
            freshness = "fresh"
        elif age_d <= 7:
            freshness = "recent"
        else:
            freshness = "old"

        return {
            "demo_mode":      True,
            "demo_note":      (
                "ENVIRONNEMENT DÉMONSTRATION — Fond cartographique Esri "
                "(composite, non daté). Configurez les credentials "
                "Copernicus pour l'imagerie Sentinel réelle."
            ),
            "sensor":         info["label"],
            "sensor_key":     sensor,
            "resolution_m":   info["resolution"],
            "acquired_at":    acq_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "age_days":       round(age_d, 1),
            "cloud_cover_pct": cloud,
            "bbox":           bbox,
            "freshness":      freshness,
            "image_url":      f"/api/satellite/tile/{zoom}/{y}/{x}",
            "tile":           {"z": zoom, "y": y, "x": x},
            "lat":            lat,
            "lon":            lon,
        }

    def _copernicus_snapshot(self, lat: float, lon: float,
                              sensor: str, date_max: str | None) -> dict:
        """Requête WMS vers Sentinel Hub (Copernicus Data Space Ecosystem)."""
        info   = SENSORS[sensor]
        token  = self._get_token()
        now    = datetime.utcnow()
        d_to   = date_max or now.strftime("%Y-%m-%d")
        d_from = (now - timedelta(days=10)).strftime("%Y-%m-%d")

        bbox  = self._bbox_for(lat, lon, 0.05)
        bbox_str = f"{bbox[1]},{bbox[0]},{bbox[3]},{bbox[2]}"  # lon_min,lat_min,lon_max,lat_max

        params = urllib.parse.urlencode({
            "SERVICE":     "WMS",
            "REQUEST":     "GetMap",
            "VERSION":     "1.3.0",
            "LAYERS":      info["layer"],
            "STYLES":      "",
            "CRS":         "EPSG:4326",
            "BBOX":        f"{bbox[0]},{bbox[1]},{bbox[2]},{bbox[3]}",
            "WIDTH":       512,
            "HEIGHT":      512,
            "FORMAT":      "image/png",
            "TIME":        f"{d_from}/{d_to}",
            "MAXCC":       30,
        })
        wms_url = f"{COPERNICUS_WMS_BASE}/{self.instance_id}?{params}"

        # On proxifie l'image via notre propre endpoint pour y ajouter le header
        cache_key_img = f"img_{lat:.4f}_{lon:.4f}_{sensor}"
        # Téléchargement et cache de l'image brute
        req = urllib.request.Request(
            wms_url,
            headers={"Authorization": f"Bearer {token}"},
        )
        with urllib.request.urlopen(req, timeout=20) as resp:
            img_bytes = resp.read()
            # Métadonnées headers Sentinel Hub
            acq_at    = resp.headers.get("X-Temporal-Extent", "")
            clouds    = float(resp.headers.get("X-CloudCoveragePercentage", -1))

        # Stocke l'image en cache tile
        self.tile_cache_set(0, 0, hash(cache_key_img) % 100000, img_bytes)

        acq_dt = datetime.utcnow()
        if acq_at:
            try:
                acq_dt = datetime.fromisoformat(acq_at.split("/")[1].rstrip("Z"))
            except Exception:
                pass

        age_d = (datetime.utcnow() - acq_dt).total_seconds() / 86400
        return {
            "demo_mode":      False,
            "sensor":         info["label"],
            "sensor_key":     sensor,
            "resolution_m":   info["resolution"],
            "acquired_at":    acq_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "age_days":       round(age_d, 1),
            "cloud_cover_pct": round(clouds, 1) if clouds >= 0 else None,
            "bbox":           bbox,
            "freshness":      "fresh" if age_d < 2 else "recent" if age_d <= 7 else "old",
            "image_url":      f"/api/satellite/image?key={cache_key_img}",
            "lat":            lat,
            "lon":            lon,
        }

    # ── Endpoint : timelapse ─────────────────────────────────────────────────

    def get_timelapse(self, lat: float, lon: float,
                      days_back: int = 30) -> list[dict]:
        """Retourne la liste des acquisitions disponibles sur la zone (mock ou réel)."""
        cache_key = f"tl_{lat:.4f}_{lon:.4f}_{days_back}"
        cached = self._cache_get(cache_key)
        if cached:
            return cached

        if self.demo_mode:
            result = self._mock_timelapse(lat, lon, days_back)
        else:
            result = self._mock_timelapse(lat, lon, days_back)  # real API à implémenter

        self._cache_set(cache_key, result)
        return result

    def _mock_timelapse(self, lat: float, lon: float,
                        days_back: int) -> list[dict]:
        """Génère 8 acquisitions fictives réparties sur la période."""
        entries = []
        now = datetime.utcnow()
        sensors_pool = ["s2", "s2", "s2", "s1", "s2", "s2", "s1", "s2"]
        # Espacements irréguliers (revisite réaliste : ~5 jours S2, ~6 jours S1)
        gaps = [4.8, 5.2, 6.1, 4.9, 5.5, 6.3, 5.0, 5.8]
        offset = 0.0
        for i, gap in enumerate(gaps):
            offset += gap * (1 + random.uniform(-0.1, 0.1))
            if offset > days_back:
                break
            acq_dt  = now - timedelta(days=offset)
            sensor  = sensors_pool[i]
            info    = SENSORS[sensor]
            cloud   = round(random.uniform(2, 35), 1)
            zoom    = 16
            x, y    = self.latlon_to_tile(lat, lon, zoom)
            entries.append({
                "index":          i,
                "sensor":         info["label"],
                "sensor_key":     sensor,
                "resolution_m":   info["resolution"],
                "acquired_at":    acq_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "age_days":       round(offset, 1),
                "cloud_cover_pct": cloud,
                "image_url":      f"/api/satellite/tile/{zoom}/{y}/{x}",
                "demo_mode":      True,
            })
        return entries

    # ── Endpoint : navires à proximité ────────────────────────────────────────

    def get_nearby_vessels(self, lat: float, lon: float,
                           radius_km: float,
                           position_history: dict) -> list[dict]:
        """Croisement base AIS + bbox satellite — navires dans le rayon."""
        results = []
        for mmsi, pos in position_history.items():
            vlat = pos.get("lat")
            vlon = pos.get("lon")
            if vlat is None or vlon is None:
                continue
            dist = self._haversine_km(lat, lon, vlat, vlon)
            if dist <= radius_km:
                ts   = pos.get("ts")
                sog  = pos.get("sog", 0.0)
                cog  = pos.get("cog", 0.0)
                dist_nm = round(dist / 1.852, 1)
                results.append({
                    "mmsi":     mmsi,
                    "lat":      vlat,
                    "lon":      vlon,
                    "dist_km":  round(dist, 2),
                    "dist_nm":  dist_nm,
                    "sog_kt":   round(sog, 1) if sog else 0.0,
                    "cog_deg":  round(cog, 0) if cog else 0.0,
                    "last_seen": ts.isoformat() if hasattr(ts, "isoformat") else str(ts),
                })
        # Tri par distance croissante, max 20
        results.sort(key=lambda v: v["dist_km"])
        return results[:20]

    # ── Proxy tile Esri (fetch + cache) ───────────────────────────────────────

    def fetch_esri_tile(self, z: int, y: int, x: int) -> bytes | None:
        cached = self.tile_cache_get(z, y, x)
        if cached:
            return cached
        url = ESRI_TILE_URL.format(z=z, y=y, x=x)
        try:
            req = urllib.request.Request(
                url,
                headers={"User-Agent": "MICA-Center/2.4 (maritime-demo)"},
            )
            with urllib.request.urlopen(req, timeout=10) as resp:
                data = resp.read()
            self.tile_cache_set(z, y, x, data)
            return data
        except Exception as e:
            print(f"[Satellite] tile fetch error z={z} y={y} x={x}: {e}")
            return None
