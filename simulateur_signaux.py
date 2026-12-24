"""
Simulateur de signaux : rejoue les signaux archivés sur les bougies M1
exportées depuis MT5 (ExportSimData.mq5) et compare plusieurs façons de les
exécuter, dont une reproduction du bundle SCOUT/MAIN/RECOVERY de BCPG1.7_v5.

Le but : choisir la stratégie d'exécution (et la taille de risque) sur des
chiffres, et mesurer la qualité de chaque source de signaux (SRC).

Usage :
    python simulateur_signaux.py --data "C:\\...\\MQL5\\Files\\sim_data" ^
        --signals "C:\\...\\MQL5\\Files\\archives\\archive_signaux_EA.txt"

    # Signaux du bot (un fichier par groupe : SRC déduit du nom de fichier),
    # horodatés à l'heure locale du VPS : décalage vers l'heure serveur MT5.
    python simulateur_signaux.py --data ...\\sim_data ^
        --signals C:\\copy\\archives\\archive_signaux_BC.txt C:\\copy\\archives\\archive_signaux_BC1.txt ^
        --bot-offset-hours -1

Options utiles : --risk-pct 1 (taille de lot = % du capital risqué par
signal), --main-runner, --max-days, --out sim_results.csv. Voir --help.

LIMITES (à garder en tête en lisant les résultats) :
  - Bougies M1 : l'ordre des prix à l'intérieur d'une minute est inconnu.
    Deux scénarios sont calculés : "heuristique" (bougie haussière :
    ouverture -> plus bas -> plus haut -> clôture ; baissière : l'inverse)
    et "pessimiste" (le prix va d'abord contre la position). La vérité est
    entre les deux ; si une stratégie ne gagne qu'en heuristique, méfiance.
  - Entrée à l'ouverture de la première bougie M1 qui commence après le
    signal + latence (jusqu'à ~1 min de retard), au prix ask pour un achat.
  - Signaux simulés indépendamment : pas de MaxOpenTrades, pas de régime,
    pas de sizing ATR, pas de coupe-circuit, pas de lot minimum / pas de lot.
  - Glissement (slippage) non modélisé au-delà du spread de la bougie.
"""
import argparse
import bisect
import math
import os
import re
import sys
from collections import defaultdict
from datetime import datetime, timedelta

EPOCH = datetime(1970, 1, 1)


def to_epoch(dt):
    """Secondes depuis 1970 d'une date naïve en heure serveur, SANS passer par
    le fuseau horaire de la machine (datetime.timestamp() l'utiliserait)."""
    return int((dt - EPOCH).total_seconds())

try:
    import numpy as np
    import pandas as pd
except ImportError:
    sys.exit("Ce script a besoin de pandas et numpy : pip install pandas numpy")


# ---------------------------------------------------------------------------
# Paramètres de l'EA reproduits (valeurs par défaut de BCPG1.7_v5)
# ---------------------------------------------------------------------------
EA = dict(
    main_lot=3.50,
    scout_lot=0.50,
    recovery_lot=1.00,
    single_lot=3.50,          # lot des stratégies à 1 position (même exposition que MAIN)
    sl_factor=2.0,            # InpSLx2Factor : SL SCOUT / RECOVERY = 2 x distance
    min_gain_pts=50,          # InpMinGainPts : breakeven + 50 points
    stage1=0.30, stage2=0.40, stage3=0.20,  # paliers MAIN (en % du lot initial)
    recovery_tp1=0.50,        # InpRecoveryPartialClosePercTP1
    ma_period=50,             # InpMaPeriod (EMA, M5)
    trail_pts=10,             # InpTrailingMADistancePts
    dup_guard_sec=5,          # InpDuplicateSignalGuardSec
    tp1_fallback_r=1.0,       # InpFallbackTP1RMultiple
    tp2_fallback_r=2.0,       # InpFallbackTP2RMultiple
)

STRATEGIES = [
    # nom, description
    ("TP1_FULL",        "1 position, tout clôturé à TP1"),
    ("TP2_FULL",        "1 position, tout clôturé à TP2"),
    ("HALF_BE",         "1 position : 50% à TP1 + SL au breakeven, reste à TP2"),
    ("MAIN_ONLY",       "MAIN seule (3 paliers de l'EA)"),
    ("BUNDLE_NO_RECOV", "SCOUT + MAIN, sans RECOVERY"),
    ("BUNDLE_NO_SCOUT", "MAIN + RECOVERY, sans SCOUT"),
    ("BUNDLE_EA",       "SCOUT + MAIN + RECOVERY (= EA v1.91/v1.92)"),
]


# ---------------------------------------------------------------------------
# Chargement des données
# ---------------------------------------------------------------------------
def symbol_file_key(symbol):
    return re.sub(r"[^A-Za-z0-9]+", "_", symbol).strip("_")


class SymbolData:
    def __init__(self, symbol, df, meta):
        self.symbol = symbol
        self.t = df["time"].values.astype("datetime64[s]").astype("int64")  # secondes epoch (heure serveur)
        self.o = df["open"].values.astype(float)
        self.h = df["high"].values.astype(float)
        self.l = df["low"].values.astype(float)
        self.c = df["close"].values.astype(float)
        self.spread_pts = df["spread"].values.astype(float) if "spread" in df else np.zeros(len(df))
        self.point = float(meta.get("point", 0.0)) or 0.01
        ts = float(meta.get("tick_size", 0.0) or 0.0)
        tv = float(meta.get("tick_value", 0.0) or 0.0)
        self.value_per_unit = (tv / ts) if ts > 0 and tv > 0 else 1.0  # argent par 1.0 de prix et par lot
        self.ema = self._ema_m5_now()

    def _ema_m5_now(self):
        """EMA(50) M5 telle que l'EA la lit (CopyBuffer index 0 = barre M5 en
        cours) : pour chaque bougie M1, EMA des M5 terminées, mise à jour avec
        la clôture M1 courante comme clôture provisoire de la M5 en cours."""
        n = len(self.t)
        out = np.full(n, np.nan)
        if n == 0:
            return out
        alpha = 2.0 / (EA["ma_period"] + 1.0)
        bucket = self.t // 300
        ema_done = None   # EMA après la dernière M5 terminée
        cur_bucket = bucket[0]
        last_close = self.c[0]
        for i in range(n):
            if bucket[i] != cur_bucket:
                # la M5 précédente est terminée : sa clôture = dernière clôture M1 vue
                ema_done = last_close if ema_done is None else alpha * last_close + (1 - alpha) * ema_done
                cur_bucket = bucket[i]
            last_close = self.c[i]
            out[i] = last_close if ema_done is None else alpha * last_close + (1 - alpha) * ema_done
        return out


def load_data(data_dir):
    meta_path = os.path.join(data_dir, "symbols_meta.csv")
    metas = {}
    if os.path.exists(meta_path):
        m = pd.read_csv(meta_path, sep=";", encoding="cp1252")
        for r in m.to_dict("records"):
            metas[str(r["symbol"]).strip()] = r
    data = {}
    for fname in os.listdir(data_dir):
        if not fname.endswith("_M1.csv"):
            continue
        key = fname[:-len("_M1.csv")]
        sym = next((s for s in metas if symbol_file_key(s) == key), key.replace("_", " "))
        df = pd.read_csv(os.path.join(data_dir, fname), sep=";", encoding="cp1252")
        df["time"] = pd.to_datetime(df["time"], format="%Y.%m.%d %H:%M:%S")
        df = df.sort_values("time").drop_duplicates("time")
        data[sym.lower()] = SymbolData(sym, df, metas.get(sym, {}))
    if not data:
        sys.exit(f"Aucun fichier *_M1.csv dans {data_dir} (lancer d'abord le script MT5 ExportSimData)")
    return data


SIG_RE = re.compile(r"(?i)^\s*(buy|sell)\s*\|")
EA_LINE_RE = re.compile(r"^\s*(\d{4}\.\d{2}\.\d{2} \d{2}:\d{2}:\d{2})\s*\|\s*(.+)$")
BOT_LINE_RE = re.compile(r"^\s*\[(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})\]\s*(.+)$")


def normalize_symbol(raw):
    s = " ".join(raw.split())
    m = re.match(r"(?i)^(boom|crash)\s*(\d+)(\s*index)?$", s)
    if m:
        return f"{m.group(1).capitalize()} {m.group(2)} Index"
    m = re.match(r"(?i)^(pain|gain)\s*x\s*(\d+)(\s*index)?$", s)
    if m:
        return f"{m.group(1).capitalize()}X {m.group(2)}"
    return s


def parse_signal(text):
    parts = [p.strip() for p in text.split("|")]
    if len(parts) < 3 or not SIG_RE.match(text):
        return None
    sig = dict(direction=parts[0].upper(), symbol=normalize_symbol(parts[1]),
               tp1=0.0, tp2=0.0, sl=0.0, tf="", src="")
    for p in parts[2:]:
        if "=" not in p:
            continue
        k, v = p.split("=", 1)
        k = k.strip().upper()
        v = v.strip()
        try:
            num = float(v.replace(",", "."))
        except ValueError:
            num = 0.0
        if k == "TF":
            sig["tf"] = v
        elif k == "SRC":
            sig["src"] = v
        elif "TP1" in k or ("TP" in k and "TP2" not in k and sig["tp1"] == 0.0):
            sig["tp1"] = num
        elif "TP2" in k:
            sig["tp2"] = num
        elif "SL" in k:
            sig["sl"] = num
    # signature identique à l'EA v1.92 (TF / SRC retirés)
    sig["signature"] = "|".join(p for i, p in enumerate(text.split("|"))
                                if not (i >= 2 and re.match(r"(?i)^\s*(TF|SRC)=", p)))
    sig["signature"] = " ".join(sig["signature"].split())
    return sig


def load_signals(paths, bot_offset_hours):
    out = []
    for path in paths:
        m = re.search(r"archive_signaux_(\w+)\.txt$", os.path.basename(path), re.I)
        file_src = m.group(1) if m and m.group(1).upper() != "EA" else ""
        with open(path, encoding="utf-8", errors="replace") as f:
            for line in f:
                mm = EA_LINE_RE.match(line)
                offset = 0.0
                if mm:
                    ts = datetime.strptime(mm.group(1), "%Y.%m.%d %H:%M:%S")
                else:
                    mm = BOT_LINE_RE.match(line)
                    if not mm:
                        continue
                    ts = datetime.strptime(mm.group(1), "%Y-%m-%d %H:%M:%S")
                    offset = bot_offset_hours
                sig = parse_signal(mm.group(2).strip())
                if not sig:
                    continue
                sig["time"] = ts + timedelta(hours=offset)
                sig["src"] = sig["src"] or file_src or "inconnu"
                out.append(sig)
    out.sort(key=lambda s: s["time"])
    # anti-doublon de l'EA : même signature dans les 5 s -> ignoré
    kept, last = [], {}
    for s in out:
        prev = last.get(s["signature"])
        if prev is not None and (s["time"] - prev).total_seconds() < EA["dup_guard_sec"]:
            continue
        last[s["signature"]] = s["time"]
        kept.append(s)
    return kept


# ---------------------------------------------------------------------------
# Moteur : tout est exprimé en coordonnée "favorable" f (f = prix pour un
# BUY, f = -prix pour un SELL). Monter = aller vers les TP pour les deux sens.
# Le chemin de prix suivi est le côté de sortie (bid pour un BUY, ask pour un
# SELL) ; une entrée coûte +spread en f.
# ---------------------------------------------------------------------------
class Leg:
    def __init__(self, role, lots, entry, sl, tp, schedule, trail_after=False):
        self.role = role
        self.lots0 = lots          # lot initial
        self.lots = lots           # lot encore ouvert
        self.entry = entry
        self.sl = sl
        self.tp = tp               # TP broker (None = aucun)
        # schedule : liste de dict(level, pct (du lot initial), new_sl, trail, clear_tp)
        self.schedule = sorted(schedule, key=lambda x: x["level"])
        self.trailing = trail_after is True
        self.pnl_units = 0.0       # somme lots x (sortie - entrée) en unités de prix
        self.closed = False
        self.reasons = []

    def close(self, lots, price, reason):
        lots = min(lots, self.lots)
        if lots <= 1e-12:
            return
        self.pnl_units += lots * (price - self.entry)
        self.lots -= lots
        self.reasons.append(reason)
        if self.lots <= 1e-9:
            self.lots = 0.0
            self.closed = True


class Bundle:
    """Un signal exécuté selon une stratégie."""

    def __init__(self, strat, e, s, t1, t2, spread_f, be, main_runner, recovery_deadline):
        self.legs = []
        self.d = e - s
        self.t1, self.t2, self.be = t1, t2, be
        self.recovery_armed = False
        self.recovery_level = s
        self.recovery_deadline = recovery_deadline
        self.spread_f = spread_f
        self.main_leg = None
        mk = lambda level, pct, new_sl=None, trail=False, clear_tp=False: dict(
            level=level, pct=pct, new_sl=new_sl, trail=trail, clear_tp=clear_tp, done=False)

        if strat in ("TP1_FULL", "TP2_FULL", "HALF_BE"):
            if strat == "TP1_FULL":
                self.legs.append(Leg("SINGLE", EA["single_lot"], e, s, t1, []))
            elif strat == "TP2_FULL":
                self.legs.append(Leg("SINGLE", EA["single_lot"], e, s, t2, []))
            else:
                self.legs.append(Leg("SINGLE", EA["single_lot"], e, s, t2, [mk(t1, 0.5, e + be)]))
            return

        with_scout = strat in ("BUNDLE_EA", "BUNDLE_NO_RECOV")
        with_recov = strat in ("BUNDLE_EA", "BUNDLE_NO_SCOUT")
        if with_scout:
            self.legs.append(Leg("SCOUT", EA["scout_lot"], e, e - EA["sl_factor"] * self.d, t2,
                                 [mk(t1, 0.0, e + be)]))
        sched = [mk(e + (t2 - e) / 3.0, EA["stage1"]), mk(t1, EA["stage2"], e + be)]
        if main_runner:
            # palier 3 exécuté par l'EA avant le TP broker : 20%, SL -> TP1, reliquat en trailing MA
            sched.append(mk(t2, EA["stage3"], t1, trail=True, clear_tp=True))
        main = Leg("MAIN", EA["main_lot"], e, s, t2, sched)
        self.legs.append(main)
        self.main_leg = main
        self.recovery_armed = with_recov

    # --- événements ---------------------------------------------------------
    def _open_recovery(self, f_now, t_now):
        self.recovery_armed = False
        if self.recovery_deadline is not None and t_now >= self.recovery_deadline:
            return  # un nouveau signal a réinitialisé g_bundle avant le déclenchement
        e = f_now + self.spread_f
        sl = e - EA["sl_factor"] * self.d
        mk = dict(level=self.t1, pct=EA["recovery_tp1"], new_sl=e + self.be, trail=True, clear_tp=False, done=False)
        # TP broker neutralisé après TP1, mais l'EA clôture lui-même tout à TP2 : sortie à TP2 dans les deux cas
        self.legs.append(Leg("RECOVERY", EA["recovery_lot"], e, sl, self.t2, [mk]))

    def active(self):
        return any(not l.closed for l in self.legs) or self.recovery_armed

    def walk(self, a, b, t_now, fill=None):
        """Parcourt un segment monotone du chemin de prix, de a vers b (f).
        fill : prix d'exécution forcé (gap entre deux bougies : tout ce qui
        est franchi s'exécute au prix d'ouverture, pas au niveau)."""
        cur = a
        guard = 0
        while guard < 1000:
            guard += 1
            if b > cur:  # montée : paliers et TP
                best = None
                for leg in self.legs:
                    if leg.closed:
                        continue
                    for it in leg.schedule:
                        if not it["done"] and cur < it["level"] <= b and (best is None or it["level"] < best[0]):
                            best = (it["level"],)
                    if leg.tp is not None and cur < leg.tp <= b and (best is None or leg.tp < best[0]):
                        best = (leg.tp,)
                if best is None:
                    return
                lvl = best[0]
                px = lvl if fill is None else fill
                for leg in self.legs:      # paliers d'abord (ils peuvent retirer le TP broker)
                    if leg.closed:
                        continue
                    for it in leg.schedule:
                        if not it["done"] and abs(it["level"] - lvl) < 1e-12:
                            it["done"] = True
                            if it["pct"] > 0:
                                leg.close(min(leg.lots, leg.lots0 * it["pct"]), px, "PARTIAL")
                            if it["new_sl"] is not None and it["new_sl"] < px and it["new_sl"] > leg.sl:
                                leg.sl = it["new_sl"]
                            if it["clear_tp"]:
                                leg.tp = None
                            if it["trail"]:
                                leg.trailing = True
                for leg in self.legs:
                    if not leg.closed and leg.tp is not None and abs(leg.tp - lvl) < 1e-12:
                        leg.close(leg.lots, px, "TP")
                cur = lvl
            elif b < cur:  # descente : SL puis déclenchement RECOVERY
                cands = [leg.sl for leg in self.legs if not leg.closed and b <= leg.sl < cur]
                rec_lvl = None
                if self.recovery_armed and b <= self.recovery_level < cur:
                    rec_lvl = self.recovery_level
                    cands.append(rec_lvl)
                if not cands:
                    return
                lvl = max(cands)
                px = lvl if fill is None else fill
                for leg in self.legs:
                    if not leg.closed and abs(leg.sl - lvl) < 1e-12:
                        leg.close(leg.lots, px, "SL")
                main_closed = self.main_leg is None or self.main_leg.closed
                # RECOVERY : niveau SL du signal touché ET MAIN clôturée (le SL de MAIN est
                # sur ce même niveau, donc clôturée juste avant). Sinon (MAIN encore
                # ouverte, SL remonté au-dessus... impossible : elle aurait été clôturée
                # plus haut) on retentera au prochain passage, comme l'EA.
                if rec_lvl is not None and abs(rec_lvl - lvl) < 1e-12 and main_closed:
                    self._open_recovery(px, t_now)
                cur = lvl
                if cur <= b:
                    return
            else:
                return

    def trail(self, f_close, ema_f, trail_off):
        for leg in self.legs:
            if leg.closed or not leg.trailing or math.isnan(ema_f):
                continue
            new_sl = ema_f - trail_off
            if new_sl > leg.sl and new_sl < f_close:
                leg.sl = new_sl

    def force_close(self, f_price):
        for leg in self.legs:
            if not leg.closed:
                leg.close(leg.lots, f_price, "TIMEOUT")
        self.recovery_armed = False


def bar_path(o, h, l, c, mode):
    if mode == "pessimistic":
        return [o, l, h, c]           # f : défavorable (bas) d'abord
    return [o, l, h, c] if c >= o else [o, h, l, c]


def simulate_signal(sig, sd, strat, mode, args, next_signal_time):
    buy = sig["direction"] == "BUY"
    sign = 1.0 if buy else -1.0
    t0 = to_epoch(sig["time"] + timedelta(seconds=args.latency_sec))
    i0 = bisect.bisect_right(sd.t, t0 - 1)  # première bougie qui commence à t0 ou après
    while i0 < len(sd.t) and sd.t[i0] < t0:
        i0 += 1
    if i0 >= len(sd.t):
        return None, "NO_DATA"

    point = sd.point
    spr = sd.spread_pts[i0] * point

    def f_of(price, i):
        # côté de sortie : bid (BUY) ou ask = bid + spread (SELL)
        return price if buy else -(price + sd.spread_pts[i] * point)

    e = f_of(sd.o[i0], i0) + spr          # entrée : ask (BUY) / bid (SELL)
    entry_price = e * sign
    s = sig["sl"] * sign
    t1 = sig["tp1"] * sign if sig["tp1"] > 0 else 0.0
    t2 = sig["tp2"] * sign if sig["tp2"] > 0 else 0.0
    if sig["sl"] <= 0:
        return None, "NO_SL"
    d = e - s
    if d <= 0:
        return None, "SL_BEYOND_ENTRY"
    if sig["tp1"] <= 0:
        t1 = e + EA["tp1_fallback_r"] * d
    if sig["tp2"] <= 0:
        t2 = e + max(EA["tp2_fallback_r"] * d, (t1 - e) + d)
    if t2 <= e:
        return None, "TP2_BEHIND_ENTRY"   # DIRECTIONAL_LEVELS_INVALID dans l'EA

    be = EA["min_gain_pts"] * point
    deadline = None
    if args.ea_reset and next_signal_time is not None:
        deadline = to_epoch(next_signal_time)
    b = Bundle(strat, e, s, t1, t2, spr, be, args.main_runner, deadline)

    max_t = t0 + int(args.max_days * 86400)
    i = i0
    trail_off = EA["trail_pts"] * point
    prev_f = None
    while i < len(sd.t) and b.active():
        if sd.t[i] > max_t:
            b.force_close(f_of(sd.o[i], i))
            break
        if buy:
            pts = bar_path(sd.o[i], sd.h[i], sd.l[i], sd.c[i], mode)
        else:
            # pour un SELL, f = -ask : le "haut" en f est le plus bas du prix
            fo, fh, fl, fc = f_of(sd.o[i], i), f_of(sd.l[i], i), f_of(sd.h[i], i), f_of(sd.c[i], i)
            pts = bar_path(fo, fh, fl, fc, mode)
        if i == i0:
            pts[0] = e - spr  # la bougie d'entrée démarre au prix d'entrée (côté sortie)
        elif prev_f is not None and pts[0] != prev_f:
            b.walk(prev_f, pts[0], int(sd.t[i]), fill=pts[0])   # gap entre bougies
            if not b.active():
                break
        prev_f = pts[-1]
        for k in range(len(pts) - 1):
            b.walk(pts[k], pts[k + 1], int(sd.t[i]))
            if not b.active():
                break
        if b.active():
            ema_f = sd.ema[i] if buy else -(sd.ema[i] + sd.spread_pts[i] * point)
            b.trail(pts[-1], ema_f, trail_off)
        i += 1
    else:
        if b.active() and len(sd.t):
            b.force_close(f_of(sd.c[-1], len(sd.t) - 1))

    pnl_units = sum(l.pnl_units for l in b.legs)
    vpu = sd.value_per_unit
    # perte maximale possible du plan de jambes (toutes les jambes au SL), en unités de prix x lot
    worst_units = 0.0
    if strat in ("TP1_FULL", "TP2_FULL", "HALF_BE"):
        worst_units = EA["single_lot"] * d
    else:
        worst_units = EA["main_lot"] * d
        if strat in ("BUNDLE_EA", "BUNDLE_NO_RECOV"):
            worst_units += EA["scout_lot"] * EA["sl_factor"] * d
        if strat in ("BUNDLE_EA", "BUNDLE_NO_SCOUT"):
            worst_units += EA["recovery_lot"] * EA["sl_factor"] * d
    end_t = int(sd.t[min(i, len(sd.t) - 1)])
    res = dict(
        net=pnl_units * vpu,
        worst=worst_units * vpu,
        r_main=(pnl_units / (EA["main_lot"] * d)) if d > 0 else 0.0,
        legs="+".join(l.role for l in b.legs),
        recovery_opened=any(l.role == "RECOVERY" for l in b.legs),
        entry=entry_price,
        end_time=EPOCH + timedelta(seconds=end_t),
    )
    return res, "OK"


# ---------------------------------------------------------------------------
# Statistiques
# ---------------------------------------------------------------------------
def max_drawdown(nets_in_order):
    peak = cum = 0.0
    mdd = 0.0
    for x in nets_in_order:
        cum += x
        peak = max(peak, cum)
        mdd = max(mdd, peak - cum)
    return mdd


def worst_streak(nets):
    best = cur = 0
    for x in nets:
        cur = cur + 1 if x < 0 else 0
        best = max(best, cur)
    return best


def summarize(rows, key_net="net"):
    nets = [r[key_net] for r in rows]
    if not nets:
        return None
    gains = sum(x for x in nets if x > 0)
    losses = -sum(x for x in nets if x < 0)
    ordered = [r[key_net] for r in sorted(rows, key=lambda r: r["end_time"])]
    return dict(
        signaux=len(nets),
        net=sum(nets),
        moyen=sum(nets) / len(nets),
        win=sum(1 for x in nets if x > 0) / len(nets),
        pf=(gains / losses) if losses > 0 else float("inf"),
        mdd=max_drawdown(ordered),
        serie=worst_streak(ordered),
        r_moy=sum(r["r_main"] for r in rows) / len(rows),
    )


def risk_scaled(rows, risk_pct, equity0):
    """Rejoue les résultats avec un lot proportionnel : perte maximale du plan
    = risk_pct % du capital courant (capital mis à jour à chaque clôture)."""
    events = sorted(rows, key=lambda r: r["open_time"])
    closes = []   # (end_time, net_scaled)
    eq = equity0
    out = []
    for r in events:
        # capital = initial + résultats des signaux déjà clôturés à l'ouverture de celui-ci
        realized = sum(n for (t, n) in closes if t <= r["open_time"])
        eq = equity0 + realized
        k = (eq * risk_pct / 100.0) / r["worst"] if r["worst"] > 0 else 0.0
        n = r["net"] * k
        closes.append((r["end_time"], n))
        out.append(dict(r, net_scaled=n))
    return out


def fmt_table(header, rows):
    widths = [max(len(str(h)), *(len(str(r[i])) for r in rows)) for i, h in enumerate(header)]
    line = "  ".join(str(h).rjust(w) for h, w in zip(header, widths))
    print(line)
    print("-" * len(line))
    for r in rows:
        print("  ".join(str(v).rjust(w) for v, w in zip(r, widths)))


def main():
    ap = argparse.ArgumentParser(description="Rejoue les signaux archivés et compare les stratégies d'exécution.")
    ap.add_argument("--data", required=True, help="Dossier sim_data exporté par ExportSimData.mq5")
    ap.add_argument("--signals", required=True, nargs="+", help="archive_signaux_EA.txt et/ou archive_signaux_<GROUPE>.txt du bot")
    ap.add_argument("--bot-offset-hours", type=float, default=0.0,
                    help="Heures à ajouter aux horodatages du bot (heure VPS) pour obtenir l'heure serveur MT5")
    ap.add_argument("--latency-sec", type=float, default=2.0, help="Délai signal -> ordre (s)")
    ap.add_argument("--max-days", type=float, default=7.0, help="Clôture forcée après N jours")
    ap.add_argument("--main-runner", action="store_true",
                    help="MAIN : palier 3 exécuté par l'EA à TP2 (20%% + reliquat en trailing). "
                         "Par défaut le TP broker à TP2 ferme tout le reste (cas le plus probable en réel).")
    ap.add_argument("--no-ea-reset", dest="ea_reset", action="store_false",
                    help="Ne pas reproduire l'annulation de la RECOVERY armée à l'arrivée du signal suivant")
    ap.add_argument("--risk-pct", type=float, default=0.0, help="Simule aussi un lot à risque fixe (%% du capital par signal)")
    ap.add_argument("--equity", type=float, default=1000.0, help="Capital de départ pour --risk-pct")
    ap.add_argument("--strategy-detail", default="BUNDLE_EA", help="Stratégie détaillée par source / symbole")
    ap.add_argument("--since", default=None, help="AAAA-MM-JJ")
    ap.add_argument("--until", default=None, help="AAAA-MM-JJ")
    ap.add_argument("--out", default="sim_results.csv", help="CSV détaillé (une ligne par signal et stratégie)")
    args = ap.parse_args()

    data = load_data(args.data)
    signals = load_signals(args.signals, args.bot_offset_hours)
    if args.since:
        signals = [s for s in signals if s["time"] >= datetime.fromisoformat(args.since)]
    if args.until:
        signals = [s for s in signals if s["time"] < datetime.fromisoformat(args.until)]
    if not signals:
        sys.exit("Aucun signal exploitable dans les fichiers donnés.")

    print(f"{len(signals)} signaux chargés ({signals[0]['time']} -> {signals[-1]['time']}), "
          f"{len(data)} symbole(s) de données : {', '.join(sorted(d.symbol for d in data.values()))}")

    all_rows = []
    skipped = defaultdict(int)
    for idx, sig in enumerate(signals):
        if idx and idx % 100 == 0:
            print(f"  ... {idx}/{len(signals)} signaux simulés", flush=True)
        sd = data.get(sig["symbol"].lower())
        if sd is None:
            skipped["SYMBOLE_SANS_DONNEES:" + sig["symbol"]] += 1
            continue
        nxt = signals[idx + 1]["time"] if idx + 1 < len(signals) else None
        for strat, _ in STRATEGIES:
            for mode in ("heuristic", "pessimistic"):
                res, status = simulate_signal(sig, sd, strat, mode, args, nxt)
                if res is None:
                    if strat == STRATEGIES[0][0] and mode == "heuristic":
                        skipped[status] += 1
                    continue
                res.update(strategy=strat, mode=mode, signal_time=sig["time"], open_time=sig["time"],
                           symbol=sig["symbol"], direction=sig["direction"], src=sig["src"],
                           sl=sig["sl"], tp1=sig["tp1"], tp2=sig["tp2"], signature=sig["signature"])
                all_rows.append(res)

    if skipped:
        print("Signaux non simulés : " + ", ".join(f"{k}={v}" for k, v in sorted(skipped.items())))
    if not all_rows:
        sys.exit("Aucun signal simulé (vérifier les noms de symboles et la période des données).")

    by = defaultdict(list)
    for r in all_rows:
        by[(r["strategy"], r["mode"])].append(r)

    print("\n=== Comparaison des stratégies (lots fixes de l'EA ; argent en devise du compte) ===")
    print("heur = scénario heuristique dans la bougie M1 ; pess = pessimiste. "
          "MDD = drawdown max ; série = pire série de pertes ; R = résultat / risque de MAIN.")
    table = []
    for strat, desc in STRATEGIES:
        h = summarize(by[(strat, "heuristic")])
        p = summarize(by[(strat, "pessimistic")])
        if not h:
            continue
        table.append([strat, h["signaux"], f"{h['net']:.0f}", f"{p['net']:.0f}", f"{h['moyen']:.2f}",
                      f"{h['win']:.0%}", f"{h['pf']:.2f}", f"{h['mdd']:.0f}", f"{p['mdd']:.0f}",
                      h["serie"], f"{h['r_moy']:+.3f}", f"{p['r_moy']:+.3f}"])
    fmt_table(["stratégie", "n", "net heur", "net pess", "moy/sig", "gagnants", "PF", "MDD heur", "MDD pess",
               "série", "R heur", "R pess"], table)
    for strat, desc in STRATEGIES:
        print(f"  {strat:16s} {desc}")

    if args.risk_pct > 0:
        print(f"\n=== Même comparaison à risque fixe : {args.risk_pct:g}% du capital par signal "
              f"(perte max du plan de jambes), capital initial {args.equity:g} ===")
        table = []
        for strat, _ in STRATEGIES:
            line = [strat]
            for mode in ("heuristic", "pessimistic"):
                rows = risk_scaled(by[(strat, mode)], args.risk_pct, args.equity)
                s = summarize(rows, "net_scaled")
                line += [f"{args.equity + s['net']:.0f}", f"{s['mdd']:.0f}"]
            table.append(line)
        fmt_table(["stratégie", "capital final heur", "MDD heur", "capital final pess", "MDD pess"], table)

    det = args.strategy_detail
    for label, keyf in (("source (SRC)", lambda r: r["src"]), ("symbole", lambda r: r["symbol"]),
                        ("direction", lambda r: r["direction"])):
        groups = defaultdict(list)
        for r in by[(det, "heuristic")]:
            groups[keyf(r)].append(r)
        tp1 = defaultdict(list)
        for r in by[("TP1_FULL", "pessimistic")]:
            tp1[keyf(r)].append(r)
        print(f"\n=== {det} par {label} (heuristique) + qualité brute du signal (TP1 avant SL, pessimiste) ===")
        table = []
        for k in sorted(groups, key=lambda k: -len(groups[k])):
            s = summarize(groups[k])
            q = tp1.get(k, [])
            hit = sum(1 for r in q if r["net"] > 0) / len(q) if q else float("nan")
            table.append([k, s["signaux"], f"{s['net']:.0f}", f"{s['moyen']:.2f}", f"{s['pf']:.2f}",
                          f"{s['mdd']:.0f}", f"{hit:.0%}", f"{s['r_moy']:+.3f}"])
        fmt_table([label, "n", "net", "moy/sig", "PF", "MDD", "TP1 avant SL", "R moy"], table)

    rec = [r for r in by[("BUNDLE_EA", "heuristic")] if r["recovery_opened"]]
    if rec:
        base = {(r["signal_time"], r["symbol"]): r["net"] for r in by[("BUNDLE_NO_RECOV", "heuristic")]}
        gain = sum(r["net"] - base.get((r["signal_time"], r["symbol"]), 0.0) for r in rec)
        print(f"\nRECOVERY ouverte sur {len(rec)} signal(aux) ; apport net de RECOVERY sur ces signaux "
              f"(BUNDLE_EA - BUNDLE_NO_RECOV, heuristique) : {gain:.0f}")

    df = pd.DataFrame(all_rows)
    df.to_csv(args.out, sep=";", index=False)
    print(f"\nDétail écrit dans {args.out}")


if __name__ == "__main__":
    main()
