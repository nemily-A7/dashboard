# MICA Center — Module Imagerie Satellite

## Architecture

```
satellite_service.py   Service Python (SatelliteService)
satellite_cache.db     Cache SQLite 24h (tuiles + métadonnées)
.env                   Credentials Copernicus (à créer depuis .env.example)
```

## Providers

| Provider | Couche | Résolution | Revisite | Auth |
|---|---|---|---|---|
| Sentinel-2 L2A | Optique (TRUE_COLOR) | 10 m/px | ~5 jours | OAuth2 |
| Sentinel-1 SAR-VV | Radar (pénètre nuages) | 20 m/px | ~6 jours | OAuth2 |
| Esri World Imagery | Fond cartographique composite | variable | non daté | aucune |

> **IMPORTANT** : L'imagerie satellite n'est PAS temps réel. Chaque image
> affichée porte son timestamp d'acquisition. Aucune interface du dashboard
> ne doit mentionner "temps réel" sur de l'imagerie Sentinel.

## Endpoints

```
GET /api/satellite/snapshot?lat=&lon=&sensor=s2|s1
    → { acquired_at, sensor, resolution_m, cloud_cover_pct, age_days,
        freshness, image_url, bbox, demo_mode }

GET /api/satellite/timelapse?lat=&lon=&days_back=30
    → [ { index, acquired_at, sensor, cloud_cover_pct, image_url }, ... ]

GET /api/satellite/nearby_vessels?lat=&lon=&radius_km=25
    → [ { mmsi, lat, lon, dist_km, dist_nm, sog_kt, cog_deg, last_seen }, ... ]

GET /api/satellite/tile/{z}/{y}/{x}
    → image/jpeg  (tuile Esri World Imagery, cachée 24h)
```

## Configuration Copernicus (compte gratuit, 30 000 req/mois)

### 1. Créer le compte
→ https://dataspace.copernicus.eu/ → "Register"

### 2. Générer les credentials OAuth2
1. Se connecter → **Dashboard** → **User Settings**
2. Onglet **OAuth Clients** → **Create new OAuth Client**
3. Nom : `mica-center`, Grant Type : `client_credentials`
4. Copier `client_id` et `client_secret`

### 3. Créer une configuration Sentinel Hub
1. **Dashboard** → **Configuration Utility** → **+ New Configuration**
2. Ajouter les layers :
   - `TRUE_COLOR_S2L2A` (Sentinel-2, optique)
   - `SAR_VV_DB` (Sentinel-1, radar)
3. Copier l'**Instance ID** affiché dans l'URL

### 4. Configurer le .env
```bash
cp .env.example .env
# Éditer .env avec les 3 valeurs récupérées ci-dessus
```

### 5. Redémarrer le serveur
```bash
py -3 -X utf8 dashboard.py
# Le log affiche : ✅ Copernicus Data Space connecté
```

## Mode démonstration (sans credentials)

Sans `.env` configuré, le service affiche :
- Fond cartographique **Esri World Imagery** (composite, non daté)
- Métadonnées simulées (date d'acquisition, couverture nuageuse)
- Bandeau `ENVIRONNEMENT DÉMONSTRATION` sur chaque vignette
- Toutes les fonctionnalités UI sont fonctionnelles

Ce mode est suffisant pour une présentation état-major.

## Imagerie haute résolution (Planet / BlackSky / Capella)

Non intégrée — bouton "DEMANDER ACQUISITION HD" disponible dans l'UI.
Déclenche une modale de tasking simulée.
Contact PREMAR pour autorisation avant commande réelle.
