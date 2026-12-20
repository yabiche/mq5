"""
Analyse du module de confluence (BCPG1.7_v5.mq5 v1.92).

Joint archives\\confluence_log.csv (1 ligne par signal évalué) avec
archives\\history_pnl.csv (1 ligne par clôture totale/partielle) via les
tickets SCOUT/MAIN (= position_id), et confluence_recovery_link.csv pour la
jambe RECOVERY (ouverte plus tard). Compare ensuite le P&L par décision
FULL / REDUCED / REJECT / DATA_NOT_READY, par outil aligné, et le suivi
virtuel (confluence_virtual.csv) quand il existe.

Usage (depuis le dossier MQL5\\Files du terminal, ou en donnant le dossier) :
    python analyse_confluence.py "C:\\...\\MQL5\\Files"
    python analyse_confluence.py "C:\\...\\MQL5\\Files" --since 2026-12-21

Dépendance : pandas (pip install pandas).
"""
import argparse
import os
import sys

import pandas as pd


def read_csv(path, **kw):
    # Fichiers écrits par MT5 en FILE_ANSI avec ';' comme séparateur.
    return pd.read_csv(path, sep=";", encoding="cp1252", **kw)


def profit_factor(s):
    gains = s[s > 0].sum()
    losses = -s[s < 0].sum()
    if losses <= 0:
        return float("inf") if gains > 0 else float("nan")
    return gains / losses


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("files_dir", nargs="?", default=".", help="Dossier MQL5\\Files du terminal")
    ap.add_argument("--since", default=None, help="Ignore les signaux avant cette date (AAAA-MM-JJ)")
    args = ap.parse_args()

    arch = os.path.join(args.files_dir, "archives")
    log_path = os.path.join(arch, "confluence_log.csv")
    pnl_path = os.path.join(arch, "history_pnl.csv")
    rec_path = os.path.join(arch, "confluence_recovery_link.csv")
    virt_path = os.path.join(arch, "confluence_virtual.csv")

    for p in (log_path, pnl_path):
        if not os.path.exists(p):
            sys.exit(f"Fichier introuvable : {p}")

    log = read_csv(log_path, dtype={"scout_ticket": "int64", "main_ticket": "int64"})
    log["timestamp"] = pd.to_datetime(log["timestamp"], format="%Y.%m.%d %H:%M:%S")
    if args.since:
        log = log[log["timestamp"] >= pd.Timestamp(args.since)]
    log = log.reset_index(drop=True)
    log["signal_id"] = log.index  # clé unique (un même uid peut revenir plus tard)

    pnl = read_csv(pnl_path, dtype={"position_id": "int64"})
    pnl = pnl[pnl["role"] != "MANUAL"]
    net_by_pos = pnl.groupby("position_id")["net"].sum()

    # Tickets de chaque signal : SCOUT, MAIN, et RECOVERY si elle a été ouverte.
    legs = []
    for _, row in log.iterrows():
        for col, role in (("scout_ticket", "SCOUT"), ("main_ticket", "MAIN")):
            if row[col] > 0:
                legs.append((row["signal_id"], role, int(row[col])))

    if os.path.exists(rec_path):
        rec = read_csv(rec_path, dtype={"recovery_ticket": "int64", "main_ticket": "int64"})
        main_to_signal = {int(r.main_ticket): int(r.signal_id) for r in log.itertuples() if r.main_ticket > 0}
        for r in rec.itertuples():
            sid = main_to_signal.get(int(r.main_ticket))
            if sid is not None:
                legs.append((sid, "RECOVERY", int(r.recovery_ticket)))

    legs = pd.DataFrame(legs, columns=["signal_id", "role", "position_id"])
    legs["net"] = legs["position_id"].map(net_by_pos).fillna(0.0)
    legs["closed"] = legs["position_id"].isin(net_by_pos.index)

    per_signal = legs.groupby("signal_id").agg(net=("net", "sum"), legs=("role", "count"),
                                              closed_legs=("closed", "sum"))
    df = log.merge(per_signal, left_on="signal_id", right_index=True, how="left")
    df["net"] = df["net"].fillna(0.0)
    df["legs"] = df["legs"].fillna(0).astype(int)

    pd.set_option("display.width", 200)
    pd.set_option("display.max_columns", 30)

    print("=" * 100)
    print(f"Signaux évalués : {len(df)}  |  période : {df['timestamp'].min()} -> {df['timestamp'].max()}")
    print(f"Mode ombre : {int(df['shadow'].sum())} signaux  |  mode actif : {int((df['shadow'] == 0).sum())}")
    print("=" * 100)

    opened = df[df["bundle_status"] == "OPENED"]
    print("\n--- P&L réel par décision (bundles ouverts uniquement, SCOUT+MAIN+RECOVERY) ---")
    by_dec = opened.groupby("decision").agg(
        signaux=("signal_id", "count"),
        net_total=("net", "sum"),
        net_moyen=("net", "mean"),
        win_rate=("net", lambda s: (s > 0).mean()),
        pf=("net", profit_factor),
    )
    print(by_dec.round(3).to_string())

    print("\n--- Décision x statut du bundle ---")
    print(pd.crosstab(df["decision"], df["bundle_status"], margins=True).to_string())

    print("\n--- P&L réel par outil aligné (bundles ouverts) ---")
    rows = []
    for tool in ("zone", "qm", "obfvg", "fibo", "sl_protege", "opposee"):
        for flag in (1, 0):
            sub = opened[opened[tool] == flag]
            if len(sub):
                rows.append((tool, flag, len(sub), sub["net"].sum(), sub["net"].mean(), (sub["net"] > 0).mean()))
    print(pd.DataFrame(rows, columns=["outil", "aligné", "signaux", "net_total", "net_moyen", "win_rate"])
          .round(3).to_string(index=False))

    print("\n--- P&L réel par score (bundles ouverts) ---")
    print(opened.groupby("score").agg(signaux=("signal_id", "count"), net_total=("net", "sum"),
                                      net_moyen=("net", "mean")).round(3).to_string())

    print("\n--- Simulation : P&L si le filtre avait été ACTIF (à partir des données du mode ombre) ---")
    shadow_open = opened[opened["shadow"] == 1]
    if len(shadow_open):
        net_all = shadow_open["net"].sum()
        net_wo_reject = shadow_open.loc[shadow_open["decision"] != "REJECT", "net"].sum()
        print(f"Net réel (tout pris)                         : {net_all:10.2f}")
        print(f"Net sans les REJECT (IGNORE)                 : {net_wo_reject:10.2f}")
        print("(Approximation : REDUCED à lot réduit non simulé, car les clôtures partielles dépendent du lot.)")
    else:
        print("Aucun bundle ouvert en mode ombre.")

    if os.path.exists(virt_path):
        virt = read_csv(virt_path)
        print("\n--- Suivi virtuel (TP1 ou SL touché en premier) par décision ---")
        print(pd.crosstab([virt["decision"], virt["shadow"]], virt["outcome"], margins=True).to_string())

    out = os.path.join(arch, "confluence_analysis_per_signal.csv")
    df.to_csv(out, sep=";", index=False, encoding="cp1252")
    print(f"\nDétail par signal écrit dans : {out}")


if __name__ == "__main__":
    main()
