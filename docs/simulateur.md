# Simulateur de stratégies d'exécution

Rejoue tes signaux archivés sur l'historique M1 réel et compare 7 façons de les exécuter, dont le bundle actuel de l'EA. Il n'ouvre aucun ordre.

| Stratégie | Description |
|---|---|
| `TP1_FULL` | 1 position (3,50 lots), tout clôturé à TP1 |
| `TP2_FULL` | 1 position, tout clôturé à TP2 |
| `HALF_BE` | 1 position : 50 % à TP1 + SL au point d'entrée, reste à TP2 |
| `MAIN_ONLY` | MAIN seule, avec les 3 paliers de l'EA |
| `BUNDLE_NO_RECOV` | SCOUT + MAIN |
| `BUNDLE_NO_SCOUT` | MAIN + RECOVERY |
| `BUNDLE_EA` | SCOUT + MAIN + RECOVERY, comme l'EA v1.91/v1.92 |

## 1. Exporter les données depuis MT5 (sur chaque terminal)

1. Outils → Options → Graphiques → **Barres max dans le graphique : Illimité**, puis redémarre MT5.
2. Copie `ExportSimData.mq5` dans `MQL5\Scripts\`, compile (F7).
3. Glisse le script sur n'importe quel graphique. Inputs :
   - `InpSymbols` : tes symboles séparés par des virgules (vide = tous ceux du Market Watch) ;
   - `InpFrom` : la date de ton plus vieux signal archivé.
4. Résultat dans `MQL5\Files\sim_data\` : un `<Symbole>_M1.csv` par symbole et `symbols_meta.csv`.

## 2. Lancer le simulateur

```
pip install pandas numpy
python simulateur_signaux.py --data "...\MQL5\Files\sim_data" --signals "...\MQL5\Files\archives\archive_signaux_EA.txt" --risk-pct 1 --equity 1000
```

Sources de signaux possibles (`--signals` en accepte plusieurs) :

- `archive_signaux_EA.txt` (MQL5\Files\archives) : à l'heure serveur MT5, déjà au bon fuseau. Contient `SRC=` seulement pour les signaux reçus depuis le bot v1.92.
- `archive_signaux_BC.txt`, `..._BC1.txt`, etc. du bot : la source est déduite du nom du fichier, donc utilisable sur tout ton historique. Ils sont à l'heure locale du VPS : ajoute `--bot-offset-hours` pour ramener à l'heure serveur (serveur Deriv en UTC, VPS en UTC+1 → `--bot-offset-hours -1`). Vérifie en comparant un même signal dans les deux archives.

Ne donne pas les deux pour la même période : les signaux seraient comptés deux fois.

Options : `--since/--until AAAA-MM-JJ`, `--latency-sec` (2 par défaut), `--max-days` (clôture forcée, 7), `--main-runner` (voir limites), `--no-ea-reset`, `--strategy-detail` (stratégie détaillée par source/symbole/direction), `--out` (CSV détaillé, une ligne par signal × stratégie × scénario).

## 3. Lire les résultats

- **Comparaison des stratégies** : net, moyenne par signal, % de gagnants, profit factor, drawdown max (MDD), pire série de pertes, et R moyen (résultat / risque de MAIN, indépendant de la distance du SL).
- **Risque fixe** (`--risk-pct`) : même comparaison, mais le lot de chaque signal est calculé pour que la perte maximale du plan de jambes soit X % du capital courant. C'est la réponse à « que donnerait un sizing par risque ».
- **Par source / symbole / direction** : résultat du bundle et **qualité brute du signal** (% de TP1 atteint avant le SL). Une source sous ~40 % de TP1 avant SL avec TP1 = 1R n'a pas d'avantage.
- **Apport de RECOVERY** : gain ou perte nette ajoutée par la jambe RECOVERY sur les signaux où elle s'est ouverte.

Les deux scénarios « heur » et « pess » encadrent l'incertitude des bougies M1 : si une stratégie n'est gagnante qu'en heuristique, elle n'est pas fiable.

## Limites

- Ordre des prix inconnu dans une minute (d'où les 2 scénarios). Les gaps entre bougies s'exécutent au prix d'ouverture.
- Entrée à l'ouverture de la première bougie M1 après signal + latence (jusqu'à 1 min de retard sur l'EA réel).
- Signaux simulés indépendamment : pas de MaxOpenTrades, ni régime, ni sizing ATR, ni coupe-circuit, ni arrondi de lot.
- MAIN : par défaut le TP broker à TP2 ferme tout le reste (ce qui arrive presque toujours en réel). `--main-runner` simule l'autre cas : palier 3 exécuté par l'EA, 10 % en trailing EMA.
- RECOVERY reste armée jusqu'au signal suivant (même symbole ou non), comme `g_bundle` dans l'EA.
