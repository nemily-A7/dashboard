"""
MICA Center — Moteur de Corrélation Multi-Événements
=====================================================
Scanne alerts.db toutes les 30 secondes.
Détecte 7 patterns comportementaux et écrit dans correlations.db.
"""

import sqlite3, json, math, time, hashlib, threading, os
from datetime import datetime, timezone, timedelta
from collections import defaultdict

BASE = os.path.dirname(os.path.abspath(__file__))
SCAN_INTERVAL_S = 30

# ── Paramètres patterns ───────────────────────────────────────────────────────
PATTERN_A_WINDOW_H   = 4
PATTERN_A_RADIUS_NM  = 100
PATTERN_B_RADIUS_NM  = 5
PATTERN_B_MIN_DARK_H = 1
PATTERN_C_RADIUS_NM  = 30
PATTERN_C_MIN_SHIPS  = 3
PATTERN_F_RADIUS_NM  = 100
PATTERN_F_WINDOW_H   = 12
PATTERN_F_MIN_ALERTS = 3

# ── Géographie ───────────────────────────────────────────────────────────────
HIGH_RISK_ZONES = [
    ("Mer Noire",           40.0, 47.0, 27.0, 42.0),
    ("Bab-el-Mandeb",       11.0, 14.0, 41.0, 45.0),
    ("Détroit d'Ormuz",     23.0, 27.0, 55.0, 60.0),
    ("Golfe de Guinée",     -5.0,  5.0,  0.0, 15.0),
    ("Méditerranée Est",    30.0, 42.0, 25.0, 37.0),
    ("Mer d'Arabie",        15.0, 25.0, 55.0, 68.0),
    ("Détroit de Malacca",   1.0,  6.5, 99.0,105.0),
]
LOW_CONF_ZONES = [
    ("Canal de Suez", 29.0, 32.0, 31.0, 33.0),
    ("Gibraltar",     35.0, 37.0, -7.0, -3.0),
    ("Bosphore",      40.5, 42.0, 28.5, 30.0),
]
HIGH_RISK_FLAGS = {'RU', 'IR', 'KP', 'SY', 'VE', 'MM'}

PATTERN_META = {
    'DARK_TO_DARK_PROXIMITY':       ('Rendez-vous AIS coupé',        'critical'),
    'DARK_REAPPEARANCE_NEAR_OTHER': ('Réapparition proximale',       'critical'),
    'COORDINATED_LOITERING':        ('Loitering coordonné',          'warning'),
    'FLOTTILLE_FANTOME':            ('Flottille fantôme',            'critical'),
    'ROUTE_ABERRANTE':              ('Route aberrante',              'warning'),
    'CASCADE_TEMPORELLE':           ('Cascade temporelle',           'warning'),
    'SPOOFING_RING':                ('Anneau de spoofing',           'critical'),
}


# ── Utilitaires ───────────────────────────────────────────────────────────────
def haversine_nm(lat1, lon1, lat2, lon2) -> float:
    R = 3440.065
    r = math.pi / 180
    dLat = (lat2 - lat1) * r
    dLon = (lon2 - lon1) * r
    a = math.sin(dLat/2)**2 + math.cos(lat1*r)*math.cos(lat2*r)*math.sin(dLon/2)**2
    return R * 2 * math.atan2(math.sqrt(a), math.sqrt(1-a))


def centroid(pts):
    if not pts: return 0.0, 0.0
    return sum(p[0] for p in pts)/len(pts), sum(p[1] for p in pts)/len(pts)


def zone_modifier(lat, lon):
    for name, la, lb, loa, lob in HIGH_RISK_ZONES:
        if la <= lat <= lb and loa <= lon <= lob:
            return +15, name
    for name, la, lb, loa, lob in LOW_CONF_ZONES:
        if la <= lat <= lb and loa <= lon <= lob:
            return -20, name
    return 0, None


def flag_modifier(flags):
    risk = sum(1 for f in flags if str(f).upper()[:2] in HIGH_RISK_FLAGS)
    return 10 if risk >= 2 else 0


def sig(*args):
    return hashlib.sha256("|".join(str(a) for a in args).encode()).hexdigest()[:16]


def parse_ts(s):
    try:
        return datetime.fromisoformat(str(s).replace('Z', '+00:00'))
    except Exception:
        return None


# ════════════════════════════════════════════════════════════════════════════
class CorrelationEngine:

    def __init__(self, alerts_db: str, correl_db: str, watchlist: set = None):
        self.alerts_db = alerts_db
        self.correl_db = correl_db
        self.watchlist = watchlist or set()
        self._running  = False
        self._thread   = None
        self._init_db()
        print("[Corrélation] Moteur initialisé — 7 patterns actifs")

    # ── Schéma ───────────────────────────────────────────────────────────────
    def _init_db(self):
        with sqlite3.connect(self.correl_db) as c:
            c.execute("""
                CREATE TABLE IF NOT EXISTS correlations (
                    id              INTEGER PRIMARY KEY AUTOINCREMENT,
                    pattern_code    TEXT    NOT NULL,
                    pattern_label   TEXT    NOT NULL,
                    pattern_severity TEXT   NOT NULL DEFAULT 'warning',
                    confidence_pct  REAL    NOT NULL,
                    involved_mmsi   TEXT    NOT NULL,
                    event_ids       TEXT,
                    zone_name       TEXT,
                    lat_centroid    REAL,
                    lon_centroid    REAL,
                    ts_first        TEXT    NOT NULL,
                    ts_last         TEXT    NOT NULL,
                    status          TEXT    NOT NULL DEFAULT 'new',
                    details_json    TEXT,
                    sig_hash        TEXT    UNIQUE,
                    created_at      REAL    NOT NULL,
                    updated_at      REAL    NOT NULL
                )""")
            c.execute("CREATE INDEX IF NOT EXISTS idx_pat  ON correlations(pattern_code)")
            c.execute("CREATE INDEX IF NOT EXISTS idx_stat ON correlations(status)")
            c.execute("CREATE INDEX IF NOT EXISTS idx_conf ON correlations(confidence_pct DESC)")
            c.execute("CREATE INDEX IF NOT EXISTS idx_time ON correlations(ts_last DESC)")

    # ── Lifecycle ────────────────────────────────────────────────────────────
    def start(self):
        self._running = True
        self._thread  = threading.Thread(target=self._loop, daemon=True, name="corr-engine")
        self._thread.start()
        print("[Corrélation] Thread de scan démarré (intervalle 30 s)")

    def stop(self):
        self._running = False

    def _loop(self):
        # Premier scan immédiat
        try:
            self._scan()
        except Exception as e:
            print(f"[Corrélation] Erreur scan initial : {e}")
        while self._running:
            time.sleep(SCAN_INTERVAL_S)
            try:
                self._scan()
            except Exception as e:
                print(f"[Corrélation] Erreur scan : {e}")

    # ── Lecture alertes ───────────────────────────────────────────────────────
    def _fetch_events(self, hours_back=24):
        since = (datetime.now(timezone.utc) - timedelta(hours=hours_back)).isoformat()
        try:
            with sqlite3.connect(self.alerts_db) as c:
                c.row_factory = sqlite3.Row
                rows = c.execute("""
                    SELECT id, mmsi, name, alert_level, alert_codes,
                           alerts_json, alert_details_json, lat, lon, ts
                    FROM events WHERE ts >= ? ORDER BY ts DESC
                """, (since,)).fetchall()
            events = []
            for r in rows:
                d = dict(r)
                try:    d['alert_codes']   = json.loads(d['alert_codes']   or '[]')
                except: d['alert_codes']   = []
                try:    d['alert_details'] = json.loads(d['alert_details_json'] or '[]')
                except: d['alert_details'] = []
                d['lat'] = float(d['lat'] or 0)
                d['lon'] = float(d['lon'] or 0)
                events.append(d)
            return events
        except Exception as e:
            print(f"[Corrélation] Lecture DB : {e}")
            return []

    # ── Sauvegarde ────────────────────────────────────────────────────────────
    def _save(self, code, conf, mmsi_list, evt_ids, lat_c, lon_c,
              ts_first, ts_last, zone, details, sig_extra=""):
        label, severity = PATTERN_META.get(code, (code, 'warning'))
        conf = round(max(0.0, min(100.0, conf)), 1)
        mmsi_sorted = sorted(str(m) for m in mmsi_list)
        hour_bucket = str(ts_first)[:13]
        h = sig(code, ",".join(mmsi_sorted), hour_bucket, sig_extra)
        now = time.time()
        try:
            with sqlite3.connect(self.correl_db) as c:
                c.execute("""
                    INSERT OR IGNORE INTO correlations
                    (pattern_code, pattern_label, pattern_severity, confidence_pct,
                     involved_mmsi, event_ids, zone_name, lat_centroid, lon_centroid,
                     ts_first, ts_last, details_json, sig_hash, created_at, updated_at)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """, (code, label, severity, conf,
                      json.dumps(mmsi_sorted), json.dumps(list(evt_ids)),
                      zone, round(lat_c, 4), round(lon_c, 4),
                      ts_first, ts_last,
                      json.dumps(details, ensure_ascii=False),
                      h, now, now))
        except Exception as e:
            print(f"[Corrélation] Sauvegarde : {e}")

    # ── Dispatch ─────────────────────────────────────────────────────────────
    def _scan(self):
        evts   = self._fetch_events(24)
        if not evts:
            return
        dark   = [e for e in evts if 'DARK_SHIPPING' in e['alert_codes'] or e['alert_level'] == 'dark']
        loiter = [e for e in evts if 'LOITERING_ZONE' in e['alert_codes']]
        self._pattern_a(dark)
        self._pattern_b(dark, evts)
        self._pattern_c(loiter)
        self._pattern_d(evts)
        self._pattern_e(evts)
        self._pattern_f(evts)
        self._pattern_g(evts)

    # ── Pattern A — DARK_TO_DARK_PROXIMITY ───────────────────────────────────
    def _pattern_a(self, dark):
        if len(dark) < 2:
            return
        evts = sorted(dark, key=lambda e: e['ts'])
        win  = PATTERN_A_WINDOW_H * 3600
        for i, e1 in enumerate(evts):
            for e2 in evts[i+1:]:
                if e1['mmsi'] == e2['mmsi']:
                    continue
                t1, t2 = parse_ts(e1['ts']), parse_ts(e2['ts'])
                if not t1 or not t2:
                    continue
                dt = abs((t2 - t1).total_seconds())
                if dt > win:
                    break
                dist = haversine_nm(e1['lat'], e1['lon'], e2['lat'], e2['lon'])
                if dist > PATTERN_A_RADIUS_NM:
                    continue
                lat_c, lon_c = centroid([(e1['lat'],e1['lon']),(e2['lat'],e2['lon'])])
                mod, zone    = zone_modifier(lat_c, lon_c)
                conf = 60 + mod + flag_modifier([e1.get('name',''), e2.get('name','')])
                if str(e1['mmsi']) in self.watchlist or str(e2['mmsi']) in self.watchlist:
                    conf += 15
                details = {
                    'navire_1':   {'mmsi': e1['mmsi'], 'name': e1['name'] or '—', 'ts': e1['ts'], 'lat': e1['lat'], 'lon': e1['lon']},
                    'navire_2':   {'mmsi': e2['mmsi'], 'name': e2['name'] or '—', 'ts': e2['ts'], 'lat': e2['lat'], 'lon': e2['lon']},
                    'dist_nm':    round(dist, 1),
                    'delta_min':  round(dt / 60),
                    'description': f"Deux navires ont coupé leur AIS à {round(dist,1)} NM l'un de l'autre en {round(dt/60)} min — rendez-vous STS probable.",
                }
                self._save('DARK_TO_DARK_PROXIMITY', conf,
                           [e1['mmsi'], e2['mmsi']], [e1['id'], e2['id']],
                           lat_c, lon_c, min(e1['ts'],e2['ts']), max(e1['ts'],e2['ts']),
                           zone, details)

    # ── Pattern B — DARK_REAPPEARANCE_NEAR_OTHER ─────────────────────────────
    def _pattern_b(self, dark, all_evts):
        silent = {e['mmsi']: e for e in dark}
        loiter = {e['mmsi']: e for e in all_evts if 'LOITERING_ZONE' in e['alert_codes']}
        by_mmsi = defaultdict(list)
        for e in all_evts:
            by_mmsi[e['mmsi']].append(e)

        for mmsi, evts in by_mmsi.items():
            d_evts = [e for e in evts if 'DARK_SHIPPING' in e['alert_codes']]
            o_evts = [e for e in evts if 'DARK_SHIPPING' not in e['alert_codes']]
            if not d_evts or not o_evts:
                continue
            ld = max(d_evts, key=lambda e: e['ts'])
            lo = max(o_evts, key=lambda e: e['ts'])
            if lo['ts'] <= ld['ts']:
                continue
            t_d, t_o = parse_ts(ld['ts']), parse_ts(lo['ts'])
            if not t_d or not t_o:
                continue
            silence_h = (t_o - t_d).total_seconds() / 3600
            if silence_h < PATTERN_B_MIN_DARK_H:
                continue
            candidates = {**silent, **loiter}
            for mmsi2, e2 in candidates.items():
                if mmsi2 == mmsi:
                    continue
                dist = haversine_nm(lo['lat'], lo['lon'], e2['lat'], e2['lon'])
                if dist > PATTERN_B_RADIUS_NM:
                    continue
                lat_c, lon_c = centroid([(lo['lat'],lo['lon']),(e2['lat'],e2['lon'])])
                mod, zone    = zone_modifier(lat_c, lon_c)
                conf = 75 + mod
                if str(mmsi) in self.watchlist or str(mmsi2) in self.watchlist:
                    conf += 15
                details = {
                    'navire_revenu': {'mmsi': mmsi, 'silence_h': round(silence_h,1), 'lat': lo['lat'], 'lon': lo['lon']},
                    'navire_proche': {'mmsi': mmsi2, 'name': e2.get('name','—'), 'dist_nm': round(dist,1)},
                    'description': f"MMSI {mmsi} réapparaît après {round(silence_h,1)}h de silence à {round(dist,1)} NM de {e2.get('name','—')}.",
                }
                self._save('DARK_REAPPEARANCE_NEAR_OTHER', conf,
                           [mmsi, mmsi2], [ld['id'], e2['id']],
                           lat_c, lon_c, ld['ts'], lo['ts'], zone, details)

    # ── Pattern C — COORDINATED_LOITERING ────────────────────────────────────
    def _pattern_c(self, loiter):
        if len(loiter) < PATTERN_C_MIN_SHIPS:
            return
        evts = sorted(loiter, key=lambda e: e['ts'])
        win  = 2 * 3600
        n = len(evts)
        used_groups = set()
        for i in range(n):
            group = [evts[i]]
            t0 = parse_ts(evts[i]['ts'])
            if not t0:
                continue
            for j in range(i+1, n):
                if evts[j]['mmsi'] in [e['mmsi'] for e in group]:
                    continue
                tj = parse_ts(evts[j]['ts'])
                if not tj or abs((tj-t0).total_seconds()) > win:
                    break
                clat, clon = centroid([(e['lat'],e['lon']) for e in group])
                if haversine_nm(clat, clon, evts[j]['lat'], evts[j]['lon']) <= PATTERN_C_RADIUS_NM:
                    group.append(evts[j])
            if len(group) < PATTERN_C_MIN_SHIPS:
                continue
            key = frozenset(e['mmsi'] for e in group)
            if key in used_groups:
                continue
            used_groups.add(key)
            lat_c, lon_c = centroid([(e['lat'],e['lon']) for e in group])
            mod, zone    = zone_modifier(lat_c, lon_c)
            conf = 55 + mod
            if any(e.get('alert_level') == 'red' for e in group):
                conf += 20
            details = {
                'navires': [{'mmsi':e['mmsi'],'name':e.get('name','—'),'lat':e['lat'],'lon':e['lon']} for e in group],
                'rayon_nm': PATTERN_C_RADIUS_NM,
                'description': f"{len(group)} navires en loitering simultané dans un rayon de {PATTERN_C_RADIUS_NM} NM.",
            }
            self._save('COORDINATED_LOITERING', conf,
                       [e['mmsi'] for e in group], [e['id'] for e in group],
                       lat_c, lon_c,
                       min(e['ts'] for e in group), max(e['ts'] for e in group),
                       zone, details, sig_extra=",".join(sorted(str(e['mmsi']) for e in group)))

    # ── Pattern D — FLOTTILLE_FANTOME ────────────────────────────────────────
    def _pattern_d(self, evts):
        """Vessels with sequential MMSIs (same operator batch) that have recent
        flag changes or suspicious ownership shifts."""
        # Group events by MMSI (keep latest per MMSI)
        by_mmsi = {}
        for e in evts:
            m = str(e['mmsi'])
            if m not in by_mmsi or e['ts'] > by_mmsi[m]['ts']:
                by_mmsi[m] = e
        vessels = list(by_mmsi.values())
        if len(vessels) < 3:
            return

        # Sort numerically, look for runs of sequential MMSIs (diff ≤ 10)
        def mmsi_int(e):
            try: return int(e['mmsi'])
            except: return 0
        vessels.sort(key=mmsi_int)

        i = 0
        while i < len(vessels):
            group = [vessels[i]]
            for j in range(i + 1, len(vessels)):
                prev = mmsi_int(vessels[j - 1])
                curr = mmsi_int(vessels[j])
                if 1 <= curr - prev <= 10:
                    group.append(vessels[j])
                else:
                    break
            if len(group) >= 3:
                # Score based on flag changes and high-risk flags in the group
                flag_codes = [str(e.get('name', '') or '')[:2].upper() for e in group]
                flag_hit   = flag_modifier(flag_codes)
                has_flag_change = any(
                    any('FLAG' in str(d.get('code', '')).upper()
                        for d in e.get('alert_details', []))
                    for e in group
                )
                lat_c, lon_c = centroid([(e['lat'], e['lon']) for e in group])
                mod, zone    = zone_modifier(lat_c, lon_c)
                conf = 80 + mod + flag_hit
                if has_flag_change:
                    conf += 10
                if any(str(e['mmsi']) in self.watchlist for e in group):
                    conf += 15
                mmsi_run = [str(mmsi_int(e)) for e in group]
                details = {
                    'navires': [{'mmsi': e['mmsi'], 'name': e.get('name', '—')} for e in group],
                    'mmsi_sequence': mmsi_run,
                    'flag_change_detected': has_flag_change,
                    'description': (
                        f"{len(group)} navires avec MMSIs séquentiels ({mmsi_run[0]}…{mmsi_run[-1]}) "
                        f"— opérateur commun probable, flottille fantôme suspectée."
                    ),
                }
                self._save('FLOTTILLE_FANTOME', conf,
                           [e['mmsi'] for e in group], [e['id'] for e in group],
                           lat_c, lon_c,
                           min(e['ts'] for e in group), max(e['ts'] for e in group),
                           zone, details,
                           sig_extra=",".join(sorted(mmsi_run)))
            i += max(1, len(group))

    # ── Pattern E — ROUTE_ABERRANTE ───────────────────────────────────────────
    def _pattern_e(self, evts):
        """Vessels deviating significantly from declared AIS destination or
        lingering in a high-risk zone well beyond normal transit time."""
        PATTERN_E_MIN_LINGER_H = 6
        PATTERN_E_MIN_DEVIAT_NM = 200

        for e in evts:
            codes   = e.get('alert_codes', [])
            details = e.get('alert_details', [])

            # Check for explicit deviation / destination mismatch codes
            has_deviation = any(
                any(k in str(d.get('code', '')).upper()
                    for k in ('DEVIATION', 'DESTINATION', 'ROUTE', 'COURSE'))
                for d in details
            )

            # Check for prolonged loitering in a high-risk zone
            in_risk_zone = False
            zone_name    = None
            mod, zn = zone_modifier(e['lat'], e['lon'])
            if mod > 0:
                in_risk_zone = True
                zone_name    = zn

            if not has_deviation and not in_risk_zone:
                continue

            # Estimate loiter/silence duration from events on same MMSI
            same_mmsi = [x for x in evts if x['mmsi'] == e['mmsi']]
            if len(same_mmsi) < 2:
                continue
            same_mmsi.sort(key=lambda x: x['ts'])
            t_first = parse_ts(same_mmsi[0]['ts'])
            t_last  = parse_ts(same_mmsi[-1]['ts'])
            if not t_first or not t_last:
                continue
            span_h = (t_last - t_first).total_seconds() / 3600

            if span_h < PATTERN_E_MIN_LINGER_H and not has_deviation:
                continue

            # Estimate displacement
            pts   = [(x['lat'], x['lon']) for x in same_mmsi if x['lat'] and x['lon']]
            if len(pts) < 2:
                continue
            disp_nm = haversine_nm(pts[0][0], pts[0][1], pts[-1][0], pts[-1][1])

            lat_c, lon_c = centroid(pts)
            modz, zone   = zone_modifier(lat_c, lon_c)
            conf = 65 + modz
            if has_deviation:   conf += 10
            if in_risk_zone:    conf += 10
            if span_h >= 12:    conf += 5
            if str(e['mmsi']) in self.watchlist:
                conf += 15

            details_out = {
                'mmsi':            e['mmsi'],
                'name':            e.get('name', '—'),
                'span_h':          round(span_h, 1),
                'displacement_nm': round(disp_nm, 1),
                'in_risk_zone':    in_risk_zone,
                'has_deviation':   has_deviation,
                'description': (
                    f"Navire {e.get('name','MMSI '+str(e['mmsi']))} en zone {zone or 'inconnue'} "
                    f"depuis {round(span_h,1)}h — déplacement {round(disp_nm,1)} NM, "
                    f"{'déviation de route détectée' if has_deviation else 'stationnement prolongé'}"
                    f"{' zone à risque' if in_risk_zone else ''}."
                ),
            }
            mmsi_str = str(e['mmsi'])
            hour_bucket = str(same_mmsi[0]['ts'])[:13]
            self._save('ROUTE_ABERRANTE', conf,
                       [e['mmsi']], [x['id'] for x in same_mmsi],
                       lat_c, lon_c,
                       same_mmsi[0]['ts'], same_mmsi[-1]['ts'],
                       zone, details_out,
                       sig_extra=mmsi_str + hour_bucket)

    # ── Pattern F — CASCADE_TEMPORELLE ───────────────────────────────────────
    def _pattern_f(self, evts):
        by_code = defaultdict(list)
        for e in evts:
            for code in e.get('alert_codes', []):
                by_code[code].append(e)
        win = PATTERN_F_WINDOW_H * 3600
        for code, ces in by_code.items():
            if len(ces) < PATTERN_F_MIN_ALERTS:
                continue
            ces_s = sorted(ces, key=lambda e: e['ts'])
            used  = set()
            for i, anchor in enumerate(ces_s):
                if i in used:
                    continue
                t0 = parse_ts(anchor['ts'])
                if not t0:
                    continue
                window = [anchor]
                for j in range(i+1, len(ces_s)):
                    if ces_s[j]['mmsi'] == anchor['mmsi'] or j in used:
                        continue
                    tj = parse_ts(ces_s[j]['ts'])
                    if not tj or (tj-t0).total_seconds() > win:
                        break
                    clat, clon = centroid([(e['lat'],e['lon']) for e in window])
                    if haversine_nm(clat, clon, ces_s[j]['lat'], ces_s[j]['lon']) <= PATTERN_F_RADIUS_NM:
                        window.append(ces_s[j])
                        used.add(j)
                if len(window) < PATTERN_F_MIN_ALERTS:
                    continue
                used.add(i)
                lat_c, lon_c = centroid([(e['lat'],e['lon']) for e in window])
                mod, zone    = zone_modifier(lat_c, lon_c)
                conf = 50 + mod + 15 * (len(window) - PATTERN_F_MIN_ALERTS)
                details = {
                    'code_alerte': code,
                    'nb_evenements': len(window),
                    'navires': [{'mmsi':e['mmsi'],'name':e.get('name','—')} for e in window],
                    'description': f"Cascade de {len(window)} alertes '{code}' dans {PATTERN_F_RADIUS_NM} NM / {PATTERN_F_WINDOW_H}h — possible campagne coordonnée.",
                }
                self._save('CASCADE_TEMPORELLE', conf,
                           [e['mmsi'] for e in window], [e['id'] for e in window],
                           lat_c, lon_c,
                           min(e['ts'] for e in window), max(e['ts'] for e in window),
                           zone, details, sig_extra=code)

    # ── Pattern G — SPOOFING_RING ─────────────────────────────────────────────
    def _pattern_g(self, evts):
        candidates = []
        for e in evts:
            for d in e.get('alert_details', []):
                if any(k in str(d.get('code','')).upper()
                       for k in ('SPOOF','CFO','RADIO','FINGERPRINT')):
                    candidates.append(e)
                    break
        if len(candidates) < 2:
            return
        used = set()
        for i, e1 in enumerate(candidates):
            if i in used:
                continue
            group = [e1]
            for j, e2 in enumerate(candidates[i+1:], i+1):
                if j in used or e2['mmsi'] == e1['mmsi']:
                    continue
                if haversine_nm(e1['lat'],e1['lon'],e2['lat'],e2['lon']) < 50:
                    group.append(e2)
                    used.add(j)
            if len(group) < 2:
                continue
            used.add(i)
            lat_c, lon_c = centroid([(e['lat'],e['lon']) for e in group])
            mod, zone    = zone_modifier(lat_c, lon_c)
            conf = 85 + mod
            details = {
                'navires': [{'mmsi':e['mmsi'],'name':e.get('name','—')} for e in group],
                'description': f"{len(group)} navires avec anomalie d'empreinte radio dans la même zone — spoofing coordonné probable.",
            }
            mmsi_s = sorted(str(e['mmsi']) for e in group)
            self._save('SPOOFING_RING', conf,
                       [e['mmsi'] for e in group], [e['id'] for e in group],
                       lat_c, lon_c,
                       min(e['ts'] for e in group), max(e['ts'] for e in group),
                       zone, details, sig_extra=",".join(mmsi_s))

    # ── API ───────────────────────────────────────────────────────────────────
    def get_correlations(self, limit=100, status=None, min_conf=0,
                         pattern=None) -> list[dict]:
        try:
            with sqlite3.connect(self.correl_db) as c:
                c.row_factory = sqlite3.Row
                q = "SELECT * FROM correlations WHERE confidence_pct >= ?"
                p = [min_conf]
                if status:  q += " AND status=?";       p.append(status)
                if pattern: q += " AND pattern_code=?"; p.append(pattern)
                q += " ORDER BY confidence_pct DESC, created_at DESC LIMIT ?"
                p.append(limit)
                rows = c.execute(q, p).fetchall()
            out = []
            for r in rows:
                d = dict(r)
                d['involved_mmsi'] = json.loads(d['involved_mmsi'] or '[]')
                d['event_ids']     = json.loads(d['event_ids']     or '[]')
                d['details']       = json.loads(d['details_json']  or '{}')
                del d['details_json']
                out.append(d)
            return out
        except Exception as e:
            print(f"[Corrélation] get_correlations : {e}")
            return []

    def update_status(self, corr_id: int, new_status: str) -> bool:
        if new_status not in {'new','reviewed','confirmed','dismissed'}:
            return False
        try:
            with sqlite3.connect(self.correl_db) as c:
                c.execute("UPDATE correlations SET status=?, updated_at=? WHERE id=?",
                          (new_status, time.time(), corr_id))
            return True
        except Exception:
            return False

    def get_stats(self) -> dict:
        try:
            with sqlite3.connect(self.correl_db) as c:
                total   = c.execute("SELECT COUNT(*) FROM correlations").fetchone()[0]
                new_cnt = c.execute("SELECT COUNT(*) FROM correlations WHERE status='new'").fetchone()[0]
                high    = c.execute("SELECT COUNT(*) FROM correlations WHERE confidence_pct>=75").fetchone()[0]
                by_pat  = c.execute("SELECT pattern_code,COUNT(*) FROM correlations GROUP BY pattern_code ORDER BY COUNT(*) DESC").fetchall()
            return {'total': total, 'new': new_cnt, 'high_confidence': high,
                    'by_pattern': {r[0]: r[1] for r in by_pat}}
        except Exception:
            return {'total':0,'new':0,'high_confidence':0,'by_pattern':{}}
