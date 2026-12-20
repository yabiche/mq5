//+------------------------------------------------------------------+
//|                                                        BCPG V4   |
//| Adaptation marchés : Boom/Crash + GainX/PainX                    |
//| Refactor : qualité / structure / robustesse / perf               |
//| NOTE : logique de consommation du signal strictement conservée   |
//| v1.76 : fix signal invalide non consommé (ThreeLegEntry),        |
//|         fix formule SL RECOVERY + cooldown/armed-once,           |
//|         anti-spam (tentatives+cooldown) sur les clôtures         |
//|         partielles TP1/TP2                                       |
//| v1.77 : lots SCOUT=0.50 / RECOVERY=1.00 (MAIN inchangé, 3.50),   |
//|         MaxOpenTrades=6, catégorisation TOP/MEDIUM/WEAK/OTHER    |
//|         remplacée par le seul détecteur de régime (N derniers   |
//|         trades du symbole, sans heure/direction, upgrade ET     |
//|         downgrade possibles), OFF ne bloque plus le trade mais  |
//|         force un lot réduit (InpRegimeOffLot)                   |
//| v1.78 : coupe-circuit de perte journalier/hebdomadaire (bloque   |
//|         toute nouvelle ouverture SCOUT/MAIN/RECOVERY, positions  |
//|         déjà ouvertes gérées normalement), sizing des lots       |
//|         ajusté par la volatilité récente (ATR courant vs         |
//|         moyenne) sur les 3 jambes                                |
//| v1.79 : SL/TP1/TP2 manquants ou =0 ne rejettent plus le signal   |
//|         (seul rejet restant : direction/symbole introuvables).   |
//|         SL de secours = ATR x facteur, TP1/TP2 de secours en     |
//|         multiples de R, avec garde-fous d'ordre TP1 < TP2        |
//| v1.80 : export temps réel de l'historique P&L (OnTradeTransaction|
//|         -> archives\history_pnl.csv) à chaque clôture totale ou  |
//|         partielle d'une position de l'EA, pour base de rapport   |
//|         de rentabilité (à croiser avec archive_signaux_EA.txt)   |
//| v1.81 : colonne "reason" dans history_pnl.csv (TP1_PARTIAL /     |
//|         TP2_PARTIAL / TP2_FULL / SL_INITIAL / SL_BREAKEVEN /     |
//|         TRAILING_STOP) : identifie quelle cible a été atteinte   |
//|         sur chaque clôture, pour savoir quelle jambe performe    |
//| v1.82 : protection du SL au TP1 étendue au SCOUT (breakeven,     |
//|         sans clôture partielle) + retry sur les 3 jambes :       |
//|         palier 1 breakeven (N tentatives), palier 2 repli sur    |
//|         la distance mini broker, palier 3 clôture de secours si  |
//|         les 2 paliers échouent (TryProtectPositionSL)            |
//| v1.83 : coupe-circuit perte ignoré si solde=0 (faux déclenchement|
//|         observé juste après OnInit, solde pas encore resync par  |
//|         le terminal) ; restauration du rôle SCOUT/MAIN/RECOVERY  |
//|         des positions déjà ouvertes au redémarrage (via le       |
//|         commentaire broker), pour ne plus perdre l'attribution   |
//|         dans history_pnl.csv (mesuré : ~60% de clôtures UNKNOWN  |
//|         avant ce correctif) ; blocage total (au lieu du lot      |
//|         réduit) d'un symbole en régime OFF quand 100% des trades |
//|         de la fenêtre analysée sont perdants, avec cooldown      |
//|         (InpRegimeBlockFullWipeout / InpRegimeWipeoutCooldownMin)|
//| v1.84 : file d'attente des signaux (InpUseSignalQueue,           |
//|         InpSignalQueueDir) : signal_all_merged.py écrit chaque   |
//|         signal dans un fichier distinct horodaté au lieu         |
//|         d'écraser signal.txt ; l'EA dépile le plus ancien fichier|
//|         vers signal.txt dès qu'il est vide, ce qui élimine la    |
//|         perte par écrasement quand plusieurs signaux arrivent    |
//|         dans la même seconde. Logique de consommation en aval    |
//|         (ConsumeSignalFile, bundle SCOUT/MAIN/RECOVERY, archivage|
//|         ) strictement inchangée.                                 |
//| v1.85 : coupe-circuit de perte (journalier/hebdo) ne rejette plus|
//|         les signaux : les 3 jambes s'ouvrent au lot minimum      |
//|         imposé par le broker le temps qu'il reste actif (même    |
//|         logique que le régime OFF), au lieu de bloquer entièrement|
//|         les nouvelles ouvertures ; garde-fou anti-doublon         |
//|         (InpDuplicateSignalGuardSec) qui ignore un signal          |
//|         identique au dernier déjà consommé s'il revient dans ce  |
//|         délai (évite l'ouverture d'un second bundle complet pour |
//|         le même signal resoumis, observé sur Crash 600 Index) ;  |
//|         suppression du log de debug "Symbole brut" qui s'imprimait|
//|         à chaque tick sans filtre                                |
//| v1.86 : fix boucle infinie de retry sur signal devenu invalide   |
//|         (ex. DIRECTIONAL_LEVELS_INVALID quand le prix dépasse le |
//|         TP2 pendant l'attente) : les échecs d'ouverture SCOUT/   |
//|         MAIN/RECOVERY dans BuildThreeLegBundleFromSignal()       |
//|         consomment désormais le fichier signal (ConsumeSignalFile|
//|         ), comme les autres branches d'échec de la même fonction.|
//|         Avant ce correctif, un signal rejeté à ce stade n'était  |
//|         jamais supprimé : il était retenté à l'identique à       |
//|         chaque tick/OnTimer indéfiniment (observé : des centaines|
//|         de tentatives sur 7+ minutes pour le même signal GainX   |
//|         800), et bloquait toute la file d'attente des signaux    |
//|         suivants (PopOldestQueuedSignalInto ne dépile que si le  |
//|         mailbox signal.txt est vide)                             |
//| v1.87 : fix mauvaise classification des clôtures RECOVERY dans   |
//|         history_pnl.csv : le TP broker de RECOVERY n'était       |
//|         jamais neutralisé après le partiel TP1 (contrairement à  |
//|         MAIN), donc le TP2 était presque toujours exécuté par le |
//|         broker avant que l'EA ne pose pending_close_reason=      |
//|         "TP2_FULL" elle-même — la clôture retombait alors sur le |
//|         fallback générique et s'affichait à tort en              |
//|         TRAILING_STOP (ou SL_INITIAL) au lieu de TP2_FULL. Le TP |
//|         broker est maintenant neutralisé juste après le partiel  |
//|         TP1 de RECOVERY, comme pour MAIN. Egalement : la clôture |
//|         de secours du palier 2 de TryProtectPositionSL (les 2    |
//|         paliers de protection SL ont échoué) pose désormais une  |
//|         raison dédiée "SL_PROTECT_FORCED_CLOSE" au lieu de       |
//|         retomber sur le fallback générique par rôle.             |
//| v1.88 : refonte des clôtures partielles MAIN en 3 paliers, tous  |
//|         exprimés en % du volume INITIAL de la jambe (et non plus |
//|         du volume restant, cascadé, comme avant) :               |
//|           palier 1 = 1/3 de la distance entrée->TP2 -> 30%, SL   |
//|           inchangé ; palier 2 = TP1 -> 40%, SL -> breakeven ;    |
//|           palier 3 = TP2 -> 20%, SL -> TP1 ; le reliquat (~10%)  |
//|           suit le trailing MA jusqu'à sa propre clôture.         |
//|         InpMainPartialClosePercTP1/TP2 remplacés par             |
//|         InpMainPartialClosePercStage1/2/3. Chaque jambe retient  |
//|         désormais son volume d'ouverture (ManagedPosition.       |
//|         initial_volume) comme référence fixe pour ces %.         |
//| v1.89 : 3 correctifs issus de l'audit ouverture/clôture, plus un |
//|         ajustement RECOVERY :                                    |
//|         1) ClassifyCloseReason distingue désormais, pour MAIN    |
//|         après le palier 3, "SL_AT_TP1" (arrêtée pile sur le SL   |
//|         fixé au niveau TP1) de "TRAILING_STOP" (réellement       |
//|         rattrapée par le trailing MA) — nouveau champ            |
//|         ManagedPosition.trailing_sl_advanced, positionné par     |
//|         UpdateTrailingStopWithMATicket (retourne désormais un    |
//|         bool indiquant si le SL a été avancé) ;                  |
//|         2) CheckAndTriggerRecoveryLeg() n'ouvre plus RECOVERY tant|
//|         que le ticket MAIN n'est pas confirmé clôturé (Position  |
//|         SelectByTicket échoue) : élimine le risque de            |
//|         surexposition transitoire SCOUT+MAIN+RECOVERY quand le   |
//|         SL broker de MAIN (même niveau que le trigger RECOVERY)  |
//|         n'a pas encore été exécuté au moment où l'EA détecte le  |
//|         niveau touché ;                                          |
//|         3) ArmRecoveryLeg() passé en void (ne pouvait jamais      |
//|         échouer) : suppression de la branche RECOVERY_ARM_FAILED |
//|         devenue morte dans BuildThreeLegBundleFromSignal().      |
//|         RECOVERY : aucun changement de code — TryProtectPositionSL|
//|         déplaçait déjà son SL au breakeven dès TP1 atteint (même |
//|         mécanisme que SCOUT/MAIN depuis v1.82), confirmé lors de |
//|         cet audit.                                                |
//| v1.90 : BUG MAJEUR trouvé en analysant history_pnl.csv (60% de    |
//|         clôtures en role=UNKNOWN sur 07-03->08-09, net -708 sur   |
//|         ces lignes) : ArrayRemove(g_positions, i) dans            |
//|         ManageOpenPositions() sans 3e argument "count" = par      |
//|         défaut WHOLE_ARRAY (comportement MQL5, pas 1 seul élément)|
//|         -> la clôture de N'IMPORTE QUELLE position non-dernière   |
//|         du tableau supprimait aussi le tracking de TOUTES les     |
//|         positions encore ouvertes enregistrées après elle (plus   |
//|         aucune clôture partielle/protection SL/trailing MA        |
//|         appliquée dessus ensuite). Fix : count=1 explicite ici et |
//|         dans IsRegimeWipeoutBlocked() (même bug, moindre impact). |
//| v1.91 : les ordres placés manuellement (ou par un autre EA/magic)|
//|         sont désormais aussi journalisés dans history_pnl.csv,   |
//|         avec role="MANUAL" / reason="MANUAL_OR_EXTERNAL" — avant |
//|         ce correctif ils étaient soit silencieusement ignorés    |
//|         (filtre magic dans OnTradeTransaction), soit auraient pu |
//|         se confondre avec un vrai role=UNKNOWN (jambe à nous dont|
//|         le tracking a été perdu). Désormais UNKNOWN ne désigne   |
//|         plus que ce 2e cas (magic == InpMagic mais jambe          |
//|         introuvable dans g_positions[]) : un signal d'anomalie   |
//|         propre, plus un mélange bug+trades manuels.              |
//+------------------------------------------------------------------+
#property copyright   "Parfait JABEA"
#property version     "1.91"
#property strict

#include <Trade/Trade.mqh>
CTrade trade;

//=========================
//== INPUTS UTILISATEUR ===
//=========================
input string           InpSignalFileName        = "signal.txt";                        // Fichier signal (MQL5\Files)
input string           InpArchiveFileName       = "archives\\archive_signaux_EA.txt";  // Archive (MQL5\Files)
// File d'attente (voir signal_all_merged.py côté bot) : chaque signal reçu
// est écrit dans un fichier distinct et horodaté sous InpSignalQueueDir au
// lieu d'écraser signal.txt directement. Ça élimine la perte par écrasement
// quand 2+ signaux arrivent dans la même seconde (mesuré : jusqu'à 4 signaux
// dans la même seconde le 07-05, 3 perdus avec l'ancien signal.txt direct).
// L'EA dépile le plus ancien fichier de la file vers InpSignalFileName dès
// que celui-ci est vide/consommé : toute la logique de traitement en aval
// (ConsumeSignalFile, archivage, bundle SCOUT/MAIN/RECOVERY...) reste
// inchangée, elle continue de lire InpSignalFileName comme avant.
input bool             InpUseSignalQueue        = true;                                // Active la file d'attente (sinon signal.txt direct, comportement historique)
input string           InpSignalQueueDir        = "signal_queue";                      // Dossier de la file (MQL5\Files)
input double           InpLot                   = 3.50;                               // Volume principal
input int              InpSlippage              = 50;                                 // Slippage (points)
input int              InpTimerSeconds          = 2;                                  // Fréquence lecture (sec)
input int              MaxOpenTrades            = 6;                                  // Max positions par symbole
input int              InpMinGainPts            = 50;                                 // Breakeven+ (points)
input double           InpPartialClosePerc      = 50.0;                               // % clôture partielle TP1
input ulong            InpMagic                 = 7735001;                            // Magic number

// --- Trailing MA ---
input bool             InpTrailingMAEnable      = true;                               // Activer trailing MA
input ENUM_TIMEFRAMES  InpMaTimeframe           = PERIOD_M5;                          // TF MA
input int              InpMaPeriod              = 50;                                 // Période MA
input ENUM_MA_METHOD   InpMaMethod              = MODE_EMA;                           // Méthode MA
input int              InpTrailingMADistancePts = 10;                                 // Distance MA->SL (points)

// --- Scout / SL zone ---
input double           InpScoutLot              = 0.50;
input double           InpSLZoneBufferPts       = 15;
input double           InpSLx2Factor            = 2.0;


// --- Catégorisation par régime de performance : filtrage symbole + régime ---
// InpLot reste le lot fallback si le filtre est désactivé.
// Le classement TOP/MEDIUM/WEAK/OTHER/OFF ne dépend plus de l'heure ni du
// sens (BUY/SELL) : il est calculé uniquement à partir des N derniers
// trades clôturés de chaque symbole (voir bloc "Détecteur de régime").
input bool             InpUseTradeMatrixFilter    = true;    // Active le filtre de catégorisation par régime
input double           InpTopLot                  = 3.50;    // Lot des symboles top
input double           InpMediumLot               = 2.00;    // Lot des symboles moyens
input double           InpWeakLot                 = 0.90;    // Lot des symboles faibles
input double           InpOtherLot                = 0.50;    // Lot des autres symboles
input bool             InpAllowTopSlots           = true;    // Autorise la catégorie top
input bool             InpAllowMediumSlots        = true;    // Autorise la catégorie medium
input bool             InpAllowWeakSlots          = true;    // Autorise la catégorie weak
input bool             InpAllowOtherSlots         = true;    // Autorise la catégorie other (sinon OFF)
input bool             InpApplyTieredLotsToScout  = false;   // false = scout garde InpScoutLot, true = scout suit les lots de catégorie
input bool             InpConsumeBlockedSignal    = true;    // Archive/supprime le signal bloqué
input bool             InpEnableSymbolFilter      = false;   // Active le filtre par symbole
input string           InpEnabledSymbols          = "";      // CSV exact des symboles autorisés; vide = tous
input bool             InpMatrixVerboseLog        = true;    // Journal détaillé des décisions de catégorisation
input bool             InpLogBlockedTradesToFile  = true;    // Écrit aussi les refus dans un fichier CSV
input string           InpBlockedTradesLogFile    = "archives\\matrix_blocked_trades.csv"; // Journal des refus

// --- Détecteur de régime par symbole ---
input bool             InpUseRegimeDetector        = true;    // Seule source de catégorisation (remplace l'ancienne table horaire)
input bool             InpRegimeMagicOnly          = true;    // Ne tient compte que des deals du magic de l'EA
input int              InpRegimeLookbackDays       = 45;      // Fenêtre historique max (jours)
input int              InpRegimeRecentTrades       = 9;       // Nombre de trades clôturés récents par symbole à analyser
input int              InpRegimeMinClosedTrades    = 4;       // Minimum de trades pour prendre une décision
input double           InpRegimePfToMedium         = 1.15;    // Sous ce PF => medium
input double           InpRegimePfToWeak           = 0.95;    // Sous ce PF => weak
input double           InpRegimePfToOther          = 0.75;    // Sous ce PF => other
input double           InpRegimePfToOff            = 0.55;    // Sous ce PF => OFF
input int              InpRegimeLossStreakToMedium = 2;       // Série de pertes => medium
input int              InpRegimeLossStreakToWeak   = 3;       // Série de pertes => weak
input int              InpRegimeLossStreakToOther  = 4;       // Série de pertes => other
input int              InpRegimeLossStreakToOff    = 10;      // Série de pertes => OFF
input double           InpRegimeOffLot             = 0.25;    // Lot forcé quand le symbole est en régime OFF (au lieu de bloquer le trade)
input bool             InpRegimeBlockFullWipeout   = true;     // Bloque totalement (au lieu du lot réduit) si TOUS les trades de la fenêtre analysée sont perdants
input int              InpRegimeWipeoutCooldownMin = 240;      // Durée du blocage total (minutes) avant réévaluation

// --- Three-leg entry / compatibilité contrôlée ---
input bool             InpEnableThreeLegEntry      = true;    // Active l'orchestrateur SCOUT + MAIN + RECOVERY
input bool             InpDisableLegacyFGSROpening = true;    // Neutralise l'ouverture legacy FGSR/A/B quand le bundle 3 jambes est actif
input bool             InpCountOnlyOwnMagic        = true;    // Compte uniquement les positions du magic de cet EA si actif

input double           InpScoutLotOverride         = 0.50;    // Lot SCOUT si matrice non utilisée
input double           InpRecoveryLotOverride      = 1.00;    // Lot RECOVERY si matrice non utilisée
// Clôtures partielles MAIN en 3 paliers, en % du lot INITIAL de la jambe
// (pas du volume restant) : 30% + 40% + 20% = 90%, le reliquat (~10%) suit
// le trailing MA jusqu'à sa propre clôture.
input double           InpMainPartialClosePercStage1 = 30.0;   // % (lot initial) clôturé à 1/3 de la distance entrée->TP2, sans déplacement de SL
input double           InpMainPartialClosePercStage2 = 40.0;   // % (lot initial) clôturé à TP1, SL -> breakeven
input double           InpMainPartialClosePercStage3 = 20.0;   // % (lot initial) clôturé à TP2, SL -> TP1 (reliquat en trailing MA)
input double           InpRecoveryPartialClosePercTP1 = 50.0; // % clôture partielle RECOVERY au TP1
input bool             InpUseMatrixLotForMain      = true;    // MAIN suit la matrice/régime si true
input bool             InpUseMatrixLotForScout     = false;   // SCOUT suit la matrice/régime si true
input bool             InpUseMatrixLotForRecovery  = false;   // RECOVERY suit la matrice/régime si true

// --- Anti-spam : cooldown / tentatives max (RECOVERY + clôtures partielles) ---
input int              InpRecoveryMaxAttempts      = 5;       // Tentatives max d'ouverture RECOVERY avant abandon
input int              InpRecoveryRetryCooldownSec = 5;       // Cooldown entre 2 tentatives RECOVERY (sec)
input int              InpPartialCloseMaxAttempts  = 5;       // Tentatives max de clôture partielle avant abandon
input int              InpPartialCloseCooldownSec  = 5;       // Cooldown entre 2 tentatives de clôture partielle (sec)
input int              InpDuplicateSignalGuardSec  = 5;       // Ignore un signal identique au dernier déjà traité s'il revient dans ce délai (sec)

// --- Protection du SL au TP1 (breakeven), SCOUT/MAIN/RECOVERY ---
// Dès que TP1 est atteint, l'EA tente de déplacer le SL au breakeven+buffer.
// SCOUT n'a PAS de clôture partielle (contrairement à MAIN/RECOVERY) : seul
// son SL se déplace. En cas d'échec répété : repli sur la distance minimale
// imposée par le broker ; si ça échoue aussi, la position est clôturée
// plutôt que laissée sans aucune protection.
input int              InpSLProtectMaxAttempts     = 5;       // Tentatives max par palier (breakeven, puis distance mini broker)
input int              InpSLProtectCooldownSec     = 5;       // Cooldown entre 2 tentatives de déplacement SL (sec)

// --- Coupe-circuit de perte (journalier / hebdomadaire) ---
// Bloque toute NOUVELLE ouverture (SCOUT/MAIN/RECOVERY) quand la perte
// réalisée + flottante (positions de cet EA) dépasse le seuil. Les
// positions déjà ouvertes continuent d'être gérées normalement (TP/SL,
// clôtures partielles, trailing) : seules les nouvelles entrées s'arrêtent.
input bool             InpUseDailyLossLimit        = true;    // Active le coupe-circuit journalier
input double           InpDailyLossLimitPct        = 5.0;     // % du solde : perte journalière max avant arrêt
input bool             InpUseWeeklyLossLimit       = true;    // Active le coupe-circuit hebdomadaire
input double           InpWeeklyLossLimitPct       = 12.0;    // % du solde : perte hebdomadaire max avant arrêt
input bool             InpLossLimitMagicOnly       = true;    // Ne compte que les trades de cet EA (magic) dans le calcul

// --- Sizing par volatilité récente (ATR) ---
// Ajuste (à la baisse en régime volatil, à la hausse en régime calme) le
// lot final de chaque jambe, quelle que soit sa source (override fixe ou
// catégorie de régime), en comparant l'ATR courant à sa moyenne récente.
input bool             InpUseVolatilitySizing      = true;       // Active l'ajustement de lot par volatilité
input ENUM_TIMEFRAMES  InpVolSizingTimeframe       = PERIOD_M5;  // Timeframe de l'ATR
input int              InpVolSizingATRPeriod       = 14;         // Période ATR
input int              InpVolSizingLookbackBars    = 50;         // Nb de barres pour la moyenne ATR de référence
input double           InpVolSizingMinFactor       = 0.50;       // Facteur mini appliqué au lot (volatilité forte)
input double           InpVolSizingMaxFactor       = 1.50;       // Facteur maxi appliqué au lot (volatilité faible)

// --- Comblement des niveaux manquants (SL/TP1/TP2) ---
// Seule condition de rejet d'un signal : direction ou symbole introuvable
// (= aucune donnée exploitable). SL/TP1/TP2 manquants ou =0 sont comblés
// par un calcul dérivé plutôt que de rejeter le trade.
input bool             InpFillMissingLevels        = true;    // Active le comblement (sinon, retour au rejet strict)
input double           InpFallbackSLAtrMultiplier  = 3.0;      // SL de secours = ATR courant x ce facteur
input double           InpFallbackTP1RMultiple     = 1.0;      // TP1 de secours = R x ce facteur (R = distance entrée-SL)
input double           InpFallbackTP2RMultiple     = 2.0;      // TP2 de secours = R x ce facteur

// --- Historique P&L (export automatique) ---
// A chaque clôture (totale ou partielle) d'une position de cet EA, une
// ligne est ajoutée à un CSV avec le profit réel (via l'historique des
// deals) : sert de base au rapport de rentabilité, à croiser avec
// InpArchiveFileName (signaux reçus/consommés) pour comparer ordres
// passés vs ordres clôturés.
input bool             InpLogClosedTradesToCsv     = true;      // Active l'export CSV des clôtures
input string           InpHistoryPnLFile           = "archives\\history_pnl.csv"; // Fichier CSV d'historique P&L

//=========================
//== ETAT / VARIABLES    ==
//=========================
string  g_signal_raw          = "";
bool    g_signal_consumed     = false;

string  g_symbol              = "";
string  g_direction           = "";    // "BUY"/"SELL"
double  g_tp1                 = 0.0;
double  g_tp2                 = 0.0;
double  g_stop                = 0.0;

long    g_ticket              = -1;
bool    g_opening_in_progress = false;
double  g_entry_price         = 0.0;

bool g_sl_zone_touched  = false;
bool g_positionA_opened = false;
bool g_positionB_opened = false;
bool g_signal_processing_lock = false;
bool g_loss_halt_active       = false;

string  g_last_signal_signature  = "";
string  g_last_consumed_signature = "";
datetime g_last_new_signal_at    = 0; // horodatage du dernier signal traité comme "nouveau" (anti-doublon)

// -----------------------
// Multi-trades support
// -----------------------
enum PositionRole
{
   ROLE_UNKNOWN  = -1,
   ROLE_SCOUT    = 0,
   ROLE_MAIN     = 1,
   ROLE_RECOVERY = 2
};

struct ManagedPosition
{
   ulong        ticket;
   string       symbol;
   string       direction;
   double       tp1;
   double       tp2;
   double       stop;
   double       sl_real;
   bool         partial_done;
   bool         sl_moved_after_tp1;
   double       entry_price;
   double       initial_volume;       // volume de la jambe à l'ouverture (référence fixe pour les % de clôture partielle par palier)
   PositionRole role;
   bool         tp1_done;
   bool         tp2_partial_done;
   bool         trailing_ma_only;
   bool         broker_tp_cleared;
   bool         lifecycle_closed;
   bool         stage1_done;          // MAIN uniquement : palier 1/3 TP2 (30% du lot initial, pas de déplacement SL)
   int          stage1_attempts;
   datetime     stage1_last_attempt;
   bool         sl_moved_to_tp1;      // MAIN uniquement : SL déplacé vers TP1 après le palier TP2 (palier 3)
   int          sl_tp1_attempts;
   datetime     sl_tp1_last_attempt;
   bool         trailing_sl_advanced; // MAIN uniquement : le trailing MA a réellement avancé le SL au-delà de TP1 (distingue SL_AT_TP1 de TRAILING_STOP)
   int          tp1_attempts;
   datetime     tp1_last_attempt;
   int          tp2_attempts;
   datetime     tp2_last_attempt;
   string       pending_close_reason; // posé juste avant un appel de clôture EA (TP1_PARTIAL/TP2_PARTIAL/TP2_FULL),
                                       // consommé par LogClosedTradeToHistoryCsv() sur le deal qui suit
   int          sl_protect_attempts;
   datetime     sl_protect_last_attempt;
   int          sl_protect_stage;     // 0=breakeven en cours, 1=repli distance mini broker, 2=terminé (protégé ou clôturé)
};

struct SignalBundleState
{
   bool     active;
   string   raw_signal;
   string   signal_uid;
   string   symbol;
   string   direction;
   double   tp1;
   double   tp2;
   double   sl_real;
   double   recovery_trigger_price;
   double   recovery_distance;
   bool     scout_opened;
   bool     main_opened;
   bool     recovery_armed;
   bool     recovery_opened;
   bool     main_tp1_done;
   bool     main_tp2_partial_done;
   bool     recovery_tp1_done;
   bool     signal_consumed;
   datetime created_at;
   ulong    scout_ticket;
   ulong    main_ticket;
   ulong    recovery_ticket;
   int      recovery_attempts;
   datetime recovery_last_attempt;
};
ManagedPosition   g_positions[];
SignalBundleState g_bundle;

//=========================
//== OUTILS / HELPERS    ==
//=========================
#define EPS 1e-10

string Trim(const string s)
{
   if(StringLen(s) == 0) return "";
   int start = 0, end = StringLen(s) - 1;

   while(start <= end)
   {
      int c = StringGetCharacter(s, start);
      if(c == 32 || c == 9 || c == 10 || c == 13) start++;
      else break;
   }
   while(end >= start)
   {
      int c = StringGetCharacter(s, end);
      if(c == 32 || c == 9 || c == 10 || c == 13) end--;
      else break;
   }
   if(end < start) return "";
   return StringSubstr(s, start, end - start + 1);
}

string ToUpperCopy(const string s)
{
   string t = s;
   StringToUpper(t);
   return t;
}

bool IsBuy(const string direction)  { return (direction == "BUY");  }
bool IsSell(const string direction) { return (direction == "SELL"); }

double SymbolPointSafe(const string sym)
{
   double p = 0.0;
   SymbolInfoDouble(sym, SYMBOL_POINT, p);
   if(p <= 0.0)
   {
      SymbolInfoDouble(_Symbol, SYMBOL_POINT, p); // fallback symbol actif
      if(p <= 0.0) p = 0.00001;
   }
   return p;
}

int SymbolStopsLevelSafe(const string sym)
{
   long v = 0;
   if(!SymbolInfoInteger(sym, SYMBOL_TRADE_STOPS_LEVEL, v)) v = 0;
   return (int)v;
}

double GetBid(const string sym) { return SymbolInfoDouble(sym, SYMBOL_BID); }
double GetAsk(const string sym) { return SymbolInfoDouble(sym, SYMBOL_ASK); }

double PointsToPrice(const int pts)
{
   // comportement conservé : basé sur g_symbol
   double point = SymbolPointSafe(g_symbol);
   return (double)pts * point;
}

bool HasValidSignalContext()
{
   if(g_direction != "BUY" && g_direction != "SELL") return false;
   if(StringLen(Trim(g_symbol)) == 0)                return false;
   if(g_tp1 <= 0.0 || g_stop <= 0.0)                 return false;
   return true;
}

int GetServerHour()
{
   MqlDateTime dt;
   TimeToStruct(TimeCurrent(), dt);
   return dt.hour;
}

int VolumeDigitsFromStep(double step)
{
   int digits = 0;
   while(digits < 8 && step < 1.0 && MathAbs(step - MathRound(step)) > EPS)
   {
      step *= 10.0;
      digits++;
   }
   return digits;
}

double GetBrokerMinLot(const string sym)
{
   double vol_min = 0.0;
   if(!SymbolInfoDouble(sym, SYMBOL_VOLUME_MIN, vol_min) || vol_min <= 0.0)
      vol_min = 0.01;
   return vol_min;
}

double NormalizeVolumeForSymbol(const string sym, const double requested)
{
   double vol_min  = 0.0;
   double vol_max  = 0.0;
   double vol_step = 0.0;

   if(!SymbolInfoDouble(sym, SYMBOL_VOLUME_MIN,  vol_min))  vol_min  = 0.01;
   if(!SymbolInfoDouble(sym, SYMBOL_VOLUME_MAX,  vol_max))  vol_max  = requested;
   if(!SymbolInfoDouble(sym, SYMBOL_VOLUME_STEP, vol_step)) vol_step = 0.01;

   if(requested < vol_min - EPS)
      return 0.0;

   if(vol_step <= 0.0)
      vol_step = vol_min;

   double capped = MathMin(requested, vol_max);
   double steps  = MathFloor((capped - vol_min) / vol_step + EPS);
   double vol    = vol_min + steps * vol_step;

   if(vol < vol_min - EPS)
      vol = vol_min;

   int digits = VolumeDigitsFromStep(vol_step);
   return NormalizeDouble(vol, digits);
}

double NormalizePriceForSymbol(const string sym, const double price)
{
   int digits = (int)SymbolInfoInteger(sym, SYMBOL_DIGITS);
   if(digits < 0) digits = _Digits;
   return NormalizeDouble(price, digits);
}

string MakeSignalSignature(const string raw)
{
   string s = CollapseSpaces(Trim(raw));
   if(StringLen(s) == 0) return "";
   return s;
}

string RoleToString(const PositionRole role)
{
   if(role == ROLE_SCOUT)    return "SCOUT";
   if(role == ROLE_MAIN)     return "MAIN";
   if(role == ROLE_RECOVERY) return "RECOVERY";
   return "UNKNOWN";
}

void ResetSignalStateForNewSignal()
{
   if(g_bundle.active)
   {
      PrintFormat("♻️ Reset bundle précédent | uid=%s | symbol=%s | scout=%s | main=%s | recovery_armed=%s | recovery_opened=%s",
                  g_bundle.signal_uid,
                  g_bundle.symbol,
                  (g_bundle.scout_opened ? "true" : "false"),
                  (g_bundle.main_opened ? "true" : "false"),
                  (g_bundle.recovery_armed ? "true" : "false"),
                  (g_bundle.recovery_opened ? "true" : "false"));
   }
   else
   {
      Print("♻️ Reset état signal / bundle");
   }

   g_signal_consumed       = false;
   g_opening_in_progress   = false;

   g_symbol     = "";
   g_direction  = "";
   g_tp1        = 0.0;
   g_tp2        = 0.0;
   g_stop       = 0.0;
   g_ticket     = -1;
   g_entry_price = 0.0;

   g_sl_zone_touched  = false;
   g_positionA_opened = false;
   g_positionB_opened = false;

   g_bundle.active               = false;
   g_bundle.raw_signal           = "";
   g_bundle.signal_uid           = "";
   g_bundle.symbol               = "";
   g_bundle.direction            = "";
   g_bundle.tp1                  = 0.0;
   g_bundle.tp2                  = 0.0;
   g_bundle.sl_real              = 0.0;
   g_bundle.recovery_trigger_price = 0.0;
   g_bundle.recovery_distance    = 0.0;
   g_bundle.scout_opened         = false;
   g_bundle.main_opened          = false;
   g_bundle.recovery_armed       = false;
   g_bundle.recovery_opened      = false;
   g_bundle.main_tp1_done        = false;
   g_bundle.main_tp2_partial_done = false;
   g_bundle.recovery_tp1_done    = false;
   g_bundle.signal_consumed      = false;
   g_bundle.created_at           = 0;
   g_bundle.scout_ticket         = 0;
   g_bundle.main_ticket          = 0;
   g_bundle.recovery_ticket      = 0;
   g_bundle.recovery_attempts    = 0;
   g_bundle.recovery_last_attempt = 0;
}

double ComputeExpandedSLFromRealSignalSL(const string symbol,
                                         const bool isBuy,
                                         const double entryPrice,
                                         const double realSignalSL,
                                         const double factor)
{
   double distance = (isBuy ? (entryPrice - realSignalSL) : (realSignalSL - entryPrice));
   if(distance <= 0.0)
      return 0.0;

   double scoutSL = (isBuy ? entryPrice - (factor * distance)
                           : entryPrice + (factor * distance));
   return NormalizePriceForSymbol(symbol, scoutSL);
}

bool IsValidDirectionalStops(const bool isBuy,
                             const double price,
                             const double sl,
                             const double tp)
{
   if(isBuy)
   {
      if(sl >= price) return false;
      if(tp > 0.0 && tp <= price) return false;
      return true;
   }

   if(sl <= price) return false;
   if(tp > 0.0 && tp >= price) return false;
   return true;
}

bool RespectStopsLevel(const string symbol,
                       const bool isBuy,
                       const double price,
                       const double sl,
                       const double tp,
                       string &reason)
{
   double point    = SymbolPointSafe(symbol);
   int    stops    = SymbolStopsLevelSafe(symbol);
   double min_dist = (double)stops * point;

   if(sl > 0.0 && MathAbs(price - sl) < min_dist - EPS)
   {
      reason = StringFormat("SL_TOO_CLOSE|min_dist=%.8f", min_dist);
      return false;
   }

   if(tp > 0.0 && MathAbs(tp - price) < min_dist - EPS)
   {
      reason = StringFormat("TP_TOO_CLOSE|min_dist=%.8f", min_dist);
      return false;
   }

   reason = "";
   return true;
}

double NormalizeVolumeByBrokerRules(const string sym, const double requested)
{
   return NormalizeVolumeForSymbol(sym, requested);
}

double ComputeSafePartialCloseVolume(const string symbol, const double currentVolume, const double percent)
{
   double volMin  = 0.0;
   double volMax  = 0.0;
   double volStep = 0.0;

   if(!SymbolInfoDouble(symbol, SYMBOL_VOLUME_MIN, volMin))  volMin  = 0.01;
   if(!SymbolInfoDouble(symbol, SYMBOL_VOLUME_MAX, volMax))  volMax  = currentVolume;
   if(!SymbolInfoDouble(symbol, SYMBOL_VOLUME_STEP, volStep)) volStep = volMin;

   if(currentVolume <= 0.0 || percent <= 0.0)
      return 0.0;

   if(volStep <= 0.0)
      volStep = volMin;

   double target    = currentVolume * (percent / 100.0);
   double normalized = NormalizeVolumeByBrokerRules(symbol, target);

   if(normalized <= 0.0 || normalized > currentVolume + EPS)
      return 0.0;

   double remaining = NormalizeVolumeByBrokerRules(symbol, currentVolume - normalized);

   if(remaining > EPS && remaining + EPS < volMin)
   {
      double adjusted = currentVolume - volMin;
      adjusted = NormalizeVolumeByBrokerRules(symbol, adjusted);
      if(adjusted >= volMin - EPS && adjusted < currentVolume - EPS)
         normalized = adjusted;
      else
         return 0.0;
   }

   if(normalized > volMax)
      normalized = volMax;

   if(normalized > currentVolume)
      normalized = currentVolume;

   return normalized;
}

// Variante utilisée par les paliers de clôture partielle MAIN (v1.88+) : le
// pourcentage s'applique au volume INITIAL de la jambe (référence fixe),
// pas au volume restant courant — contrairement à ComputeSafePartialCloseVolume.
// La protection anti-dust (jamais laisser un reliquat non nul sous le lot
// minimum broker) est, elle, calculée sur liveVolume (le volume réellement
// présent sur la position à cet instant), pas sur initialVolume.
double ComputeStagedPartialCloseVolume(const string symbol, const double initialVolume, const double percent, const double liveVolume)
{
   if(initialVolume <= 0.0 || percent <= 0.0 || liveVolume <= 0.0)
      return 0.0;

   double volMin = GetBrokerMinLot(symbol);

   double target = NormalizeVolumeByBrokerRules(symbol, initialVolume * (percent / 100.0));
   if(target <= 0.0)
      return 0.0;

   // Jamais plus que ce qu'il reste réellement sur la position (paliers
   // précédents déjà exécutés, ou reliquat plus petit que prévu après
   // arrondis broker successifs).
   if(target > liveVolume - EPS)
      target = NormalizeVolumeByBrokerRules(symbol, liveVolume);

   if(target <= 0.0 || target > liveVolume + EPS)
      return 0.0;

   // Si cette clôture laisserait un reliquat non nul mais sous le lot
   // minimum broker, on clôture tout le volume restant plutôt que de
   // laisser un reliquat inexploitable (jamais fermable ensuite).
   double remaining = NormalizeVolumeByBrokerRules(symbol, liveVolume - target);
   if(remaining > EPS && remaining + EPS < volMin)
      target = NormalizeVolumeByBrokerRules(symbol, liveVolume);

   return target;
}

// Anti-spam clôtures partielles : autorise une tentative seulement si le nombre max n'est
// pas atteint et que le cooldown depuis la dernière tentative est écoulé. Consomme la
// tentative (compteur + horodatage) dès qu'elle est autorisée, qu'elle réussisse ou non,
// pour éviter le retry en boucle serrée observé en logs (plusieurs milliers d'échecs/jour).
bool PartialCloseAttemptAllowed(int &attempts, datetime &lastAttempt)
{
   if(attempts >= InpPartialCloseMaxAttempts)
      return false;

   datetime now = TimeCurrent();
   if(lastAttempt != 0 && (now - lastAttempt) < InpPartialCloseCooldownSec)
      return false;

   lastAttempt = now;
   attempts++;
   return true;
}

// Même logique que PartialCloseAttemptAllowed mais avec un quota/cooldown
// paramétrables : réutilisée par la protection du SL (2 paliers distincts,
// chacun avec son propre quota de tentatives).
bool AttemptAllowed(int &attempts, datetime &lastAttempt, const int maxAttempts, const int cooldownSec)
{
   if(attempts >= maxAttempts)
      return false;

   datetime now = TimeCurrent();
   if(lastAttempt != 0 && (now - lastAttempt) < cooldownSec)
      return false;

   lastAttempt = now;
   attempts++;
   return true;
}

int FindManagedPositionIndexByTicket(const ulong ticket)
{
   for(int i = 0; i < ArraySize(g_positions); i++)
   {
      if(g_positions[i].ticket == ticket)
         return i;
   }
   return -1;
}

void RegisterManagedPosition(const ulong ticket,
                             const string symbol,
                             const string direction,
                             const double entryPrice,
                             const double sl,
                             const double tp1,
                             const double tp2,
                             const double slReal,
                             const PositionRole role,
                             const double initialVolume = 0.0)
{
   ManagedPosition mp;
   mp.ticket               = ticket;
   mp.symbol               = symbol;
   mp.direction            = direction;
   mp.tp1                  = tp1;
   mp.tp2                  = tp2;
   mp.stop                 = sl;
   mp.sl_real              = slReal;
   mp.partial_done         = false;
   mp.sl_moved_after_tp1   = false;
   mp.entry_price          = entryPrice;
   mp.initial_volume       = initialVolume;
   mp.role                 = role;
   mp.tp1_done             = false;
   mp.tp2_partial_done     = false;
   mp.trailing_ma_only     = false;
   mp.broker_tp_cleared    = false;
   mp.lifecycle_closed     = false;
   mp.stage1_done          = false;
   mp.stage1_attempts      = 0;
   mp.stage1_last_attempt  = 0;
   mp.sl_moved_to_tp1      = false;
   mp.sl_tp1_attempts      = 0;
   mp.sl_tp1_last_attempt  = 0;
   mp.trailing_sl_advanced = false;
   mp.tp1_attempts         = 0;
   mp.tp1_last_attempt     = 0;
   mp.tp2_attempts         = 0;
   mp.tp2_last_attempt     = 0;
   mp.pending_close_reason = "";
   mp.sl_protect_attempts  = 0;
   mp.sl_protect_last_attempt = 0;
   mp.sl_protect_stage     = 0;

   int idx = FindManagedPositionIndexByTicket(ticket);
   if(idx >= 0)
      g_positions[idx] = mp;
   else
   {
      int n = ArraySize(g_positions);
      ArrayResize(g_positions, n + 1);
      g_positions[n] = mp;
   }
}

ulong FindLatestPositionTicket(const string symbol, const string direction)
{
   ulong bestTicket = 0;
   long bestTimeMsc = -1;

   int total = PositionsTotal();
   for(int i = 0; i < total; i++)
   {
      ulong ticket = PositionGetTicket(i);
      if(ticket == 0 || !PositionSelectByTicket(ticket))
         continue;

      string sym = PositionGetString(POSITION_SYMBOL);
      if(StringCompare(sym, symbol, false) != 0)
         continue;

      long magic = PositionGetInteger(POSITION_MAGIC);
      if((ulong)magic != InpMagic)
         continue;

      long posType = PositionGetInteger(POSITION_TYPE);
      string posDir = (posType == POSITION_TYPE_BUY ? "BUY" : "SELL");
      if(StringCompare(posDir, direction, false) != 0)
         continue;

      long timeMsc = PositionGetInteger(POSITION_TIME_MSC);
      if(timeMsc > bestTimeMsc)
      {
         bestTimeMsc = timeMsc;
         bestTicket  = ticket;
      }
   }

   return bestTicket;
}

bool NeutralizeBrokerTPByTicket(const ulong ticket)
{
   if(!PositionSelectByTicket(ticket))
      return false;

   double curSL = PositionGetDouble(POSITION_SL);
   if(trade.PositionModify(ticket, curSL, 0.0))
      return true;

   PrintFormat("⚠️ Neutralisation TP broker échouée #%I64u : %s", ticket, trade.ResultRetcodeDescription());
   return false;
}

bool ClosePartialByTicket(const ulong ticket, const double lots)
{
   if(lots <= 0.0)
      return false;
   return trade.PositionClosePartial(ticket, lots);
}

double ResolveLegLot(const string symbol,
                     const string direction,
                     const double fallbackLot,
                     const bool useMatrix,
                     const bool isScout,
                     bool &allowed,
                     string &slotLabel)
{
   allowed   = true;
   slotLabel = "DIRECT";

   // Coupe-circuit de perte actif : lot minimum broker sur cette jambe,
   // quelle que soit la source normalement utilisée (override fixe ou
   // matrice/régime) — on ne bloque jamais le signal, on réduit le risque
   // au minimum possible le temps que le coupe-circuit reste actif.
   if(g_loss_halt_active)
   {
      slotLabel = "LOSS_HALT_MIN_LOT";
      return GetBrokerMinLot(symbol);
   }

   double lot = NormalizeVolumeByBrokerRules(symbol, fallbackLot);

   if(useMatrix)
   {
      double matrixLot = 0.0;
      if(!EvaluateTradeMatrix(symbol, direction, fallbackLot, isScout, matrixLot, slotLabel))
      {
         allowed = false;
         return 0.0;
      }
      lot = NormalizeVolumeByBrokerRules(symbol, matrixLot);
   }

   // Ajustement par volatilité récente : s'applique quelle que soit la
   // source du lot (override fixe SCOUT/RECOVERY ou catégorie de régime
   // pour MAIN), donc uniformément sur les 3 jambes.
   if(InpUseVolatilitySizing)
   {
      double adjusted = AdjustLotForVolatility(symbol, lot);
      if(adjusted > 0.0 && MathAbs(adjusted - lot) > EPS)
      {
         slotLabel += StringFormat("|VOL(x%.2f)", adjusted / lot);
         lot = adjusted;
      }
   }

   return lot;
}

int CountOpenTradesForEA(const string symb)
{
   int total = 0;
   int pos_total = PositionsTotal();

   for(int i = 0; i < pos_total; i++)
   {
      ulong t = PositionGetTicket(i);
      if(t == 0 || !PositionSelectByTicket(t))
         continue;

      string s = PositionGetString(POSITION_SYMBOL);
      if(StringLen(s) == 0)
         continue;

      if(StringCompare(s, symb, false) != 0)
         continue;

      if(InpCountOnlyOwnMagic)
      {
         long magic = PositionGetInteger(POSITION_MAGIC);
         if((ulong)magic != InpMagic)
            continue;
      }

      total++;
   }
   return total;
}

#define MATRIX_CAT_TOP     1
#define MATRIX_CAT_MEDIUM  2
#define MATRIX_CAT_WEAK    3
#define MATRIX_CAT_OTHER   4

struct RegimeStats
{
   int      trades;
   double   netProfit;
   double   grossProfit;
   double   grossLoss;
   double   avgTrade;
   double   profitFactor;
   int      lossStreak;
   int      winStreak;
   datetime newestDealTime;
   datetime oldestDealTime;
};

// Suivi du blocage total "wipeout" par symbole+direction (régime OFF où 100%
// des trades de la fenêtre analysée sont perdants). Voir IsRegimeWipeoutBlocked().
struct RegimeWipeoutState
{
   string   key;
   datetime lastBlockedAt;
};
RegimeWipeoutState g_regimeWipeout[];

int FindRegimeWipeoutIndex(const string key)
{
   for(int i = 0; i < ArraySize(g_regimeWipeout); i++)
      if(g_regimeWipeout[i].key == key)
         return i;
   return -1;
}

// Retourne true si le symbole/direction doit être bloqué totalement (fenêtre
// 100% perdante détectée récemment, cooldown pas encore écoulé). Une fois le
// cooldown écoulé, l'état est effacé pour laisser passer un nouvel essai à
// lot réduit — s'il perd encore, l'appelant remarque immédiatement le blocage
// via MarkRegimeWipeoutBlocked() pour repartir sur un nouveau cooldown.
bool IsRegimeWipeoutBlocked(const string symbol, const string direction)
{
   string key = symbol + "|" + direction;
   int idx = FindRegimeWipeoutIndex(key);
   if(idx < 0)
      return false;

   long elapsedSec = (long)(TimeCurrent() - g_regimeWipeout[idx].lastBlockedAt);
   if(elapsedSec < (long)InpRegimeWipeoutCooldownMin * 60)
      return true;

   ArrayRemove(g_regimeWipeout, idx, 1); // count explicite (voir commentaire dans ManageOpenPositions)
   return false;
}

void MarkRegimeWipeoutBlocked(const string symbol, const string direction)
{
   string key = symbol + "|" + direction;
   int idx = FindRegimeWipeoutIndex(key);
   if(idx < 0)
   {
      int n = ArraySize(g_regimeWipeout);
      ArrayResize(g_regimeWipeout, n + 1);
      idx = n;
      g_regimeWipeout[idx].key = key;
   }
   g_regimeWipeout[idx].lastBlockedAt = TimeCurrent();
}

bool CsvContainsTextExact(const string csv, const string value)
{
   string items[];
   int n = StringSplit(csv, ',', items);
   string needle = CollapseSpaces(Trim(value));
   for(int i = 0; i < n; i++)
   {
      string token = CollapseSpaces(Trim(items[i]));
      if(StringLen(token) == 0)
         continue;
      if(StringCompare(token, needle, false) == 0)
         return true;
   }
   return false;
}

bool IsSymbolEnabledByInputs(const string symbol)
{
   if(!InpEnableSymbolFilter)
      return true;

   string allowed = CollapseSpaces(Trim(InpEnabledSymbols));
   if(StringLen(allowed) == 0)
      return true;

   return CsvContainsTextExact(allowed, symbol);
}

bool IsMatrixCategoryEnabled(const int category)
{
   if(category == MATRIX_CAT_TOP)    return InpAllowTopSlots;
   if(category == MATRIX_CAT_MEDIUM) return InpAllowMediumSlots;
   if(category == MATRIX_CAT_WEAK)   return InpAllowWeakSlots;
   if(category == MATRIX_CAT_OTHER)  return InpAllowOtherSlots;
   return false;
}

string MatrixCategoryLabel(const int category)
{
   if(category == MATRIX_CAT_TOP)    return "TOP";
   if(category == MATRIX_CAT_MEDIUM) return "MEDIUM";
   if(category == MATRIX_CAT_WEAK)   return "WEAK";
   if(category == MATRIX_CAT_OTHER)  return "OTHER";
   return "OFF";
}

double GetDealNetResult(const ulong deal_ticket)
{
   double profit     = HistoryDealGetDouble(deal_ticket, DEAL_PROFIT);
   double swap       = HistoryDealGetDouble(deal_ticket, DEAL_SWAP);
   double commission = HistoryDealGetDouble(deal_ticket, DEAL_COMMISSION);
   return (profit + swap + commission);
}

bool ComputeRecentSymbolRegimeStats(const string symbol, RegimeStats &stats)
{
   stats.trades         = 0;
   stats.netProfit      = 0.0;
   stats.grossProfit    = 0.0;
   stats.grossLoss      = 0.0;
   stats.avgTrade       = 0.0;
   stats.profitFactor   = 0.0;
   stats.lossStreak     = 0;
   stats.winStreak      = 0;
   stats.newestDealTime = 0;
   stats.oldestDealTime = 0;

   datetime from_time = TimeCurrent() - (InpRegimeLookbackDays * 86400);
   datetime to_time   = TimeCurrent();

   if(!HistorySelect(from_time, to_time))
      return false;

   int total = HistoryDealsTotal();
   if(total <= 0)
      return false;

   bool loss_streak_active = true;
   bool win_streak_active  = true;

   for(int i = total - 1; i >= 0 && stats.trades < InpRegimeRecentTrades; i--)
   {
      ulong deal_ticket = HistoryDealGetTicket(i);
      if(deal_ticket == 0)
         continue;

      string deal_symbol = HistoryDealGetString(deal_ticket, DEAL_SYMBOL);
      if(StringCompare(deal_symbol, symbol, false) != 0)
         continue;

      if(InpRegimeMagicOnly)
      {
         long deal_magic = (long)HistoryDealGetInteger(deal_ticket, DEAL_MAGIC);
         if((ulong)deal_magic != InpMagic)
            continue;
      }

      long entry_type = HistoryDealGetInteger(deal_ticket, DEAL_ENTRY);
      if(entry_type != DEAL_ENTRY_OUT && entry_type != DEAL_ENTRY_OUT_BY && entry_type != DEAL_ENTRY_INOUT)
         continue;

      double net      = GetDealNetResult(deal_ticket);
      datetime d_time = (datetime)HistoryDealGetInteger(deal_ticket, DEAL_TIME);

      if(stats.newestDealTime == 0)
         stats.newestDealTime = d_time;
      stats.oldestDealTime = d_time;

      stats.trades++;
      stats.netProfit += net;

      if(net > 0.0)
      {
         stats.grossProfit += net;
         if(win_streak_active)
            stats.winStreak++;
         loss_streak_active = false;
      }
      else if(net < 0.0)
      {
         stats.grossLoss += MathAbs(net);
         if(loss_streak_active)
            stats.lossStreak++;
         win_streak_active = false;
      }
      else
      {
         loss_streak_active = false;
         win_streak_active  = false;
      }
   }

   if(stats.trades <= 0)
      return false;

   stats.avgTrade = stats.netProfit / (double)stats.trades;
   if(stats.grossLoss > EPS)
      stats.profitFactor = stats.grossProfit / stats.grossLoss;
   else
      stats.profitFactor = (stats.grossProfit > EPS ? 9999.0 : 0.0);

   return true;
}

int EvaluateRegimeCapCategory(const RegimeStats &stats, string &reason)
{
   if(stats.trades < InpRegimeMinClosedTrades)
   {
      reason = "REGIME_LOW_SAMPLE";
      return MATRIX_CAT_TOP;
   }

   if(stats.lossStreak >= InpRegimeLossStreakToOff || stats.profitFactor < InpRegimePfToOff)
   {
      reason = "REGIME_OFF";
      return 0;
   }

   if(stats.lossStreak >= InpRegimeLossStreakToOther || stats.profitFactor < InpRegimePfToOther || stats.avgTrade < 0.0)
   {
      reason = "REGIME_OTHER";
      return MATRIX_CAT_OTHER;
   }

   if(stats.lossStreak >= InpRegimeLossStreakToWeak || stats.profitFactor < InpRegimePfToWeak)
   {
      reason = "REGIME_WEAK";
      return MATRIX_CAT_WEAK;
   }

   if(stats.lossStreak >= InpRegimeLossStreakToMedium || stats.profitFactor < InpRegimePfToMedium)
   {
      reason = "REGIME_MEDIUM";
      return MATRIX_CAT_MEDIUM;
   }

   reason = "REGIME_TOP";
   return MATRIX_CAT_TOP;
}

double GetConfiguredCategoryLot(const int category, const double baseLot, const bool isScout)
{
   if(isScout && !InpApplyTieredLotsToScout)
      return baseLot;

   if(category == MATRIX_CAT_TOP)    return InpTopLot;
   if(category == MATRIX_CAT_MEDIUM) return InpMediumLot;
   if(category == MATRIX_CAT_WEAK)   return InpWeakLot;
   if(category == MATRIX_CAT_OTHER)  return InpOtherLot;

   return baseLot;
}

void LogBlockedTradeToFile(const string symbol,
                           const string direction,
                           const int hour,
                           const string slotLabel,
                           const double requestedLot,
                           const double allowedLot)
{
   if(!InpLogBlockedTradesToFile)
      return;

   int handle = FileOpen(InpBlockedTradesLogFile, FILE_READ | FILE_WRITE | FILE_CSV | FILE_ANSI, ';');
   if(handle == INVALID_HANDLE)
      handle = FileOpen(InpBlockedTradesLogFile, FILE_WRITE | FILE_CSV | FILE_ANSI, ';');

   if(handle == INVALID_HANDLE)
   {
      PrintFormat("⚠️ Impossible d'ouvrir le journal des refus: %s", InpBlockedTradesLogFile);
      return;
   }

   if(FileSize(handle) == 0)
      FileWrite(handle, "timestamp", "hour", "symbol", "direction", "slot", "requested_lot", "allowed_lot", "signal_raw");

   FileSeek(handle, 0, SEEK_END);
   FileWrite(handle,
             TimeToString(TimeCurrent(), TIME_DATE | TIME_SECONDS),
             IntegerToString(hour),
             symbol,
             direction,
             slotLabel,
             DoubleToString(requestedLot, 2),
             DoubleToString(allowedLot, 2),
             g_signal_raw);
   FileClose(handle);
}

bool EvaluateTradeMatrix(const string symbol,
                         const string direction,
                         const double baseLot,
                         const bool isScout,
                         double &allowedLot,
                         string &slotLabel)
{
   allowedLot = NormalizeVolumeForSymbol(symbol, baseLot);
   slotLabel  = "FILTER_OFF";

   if(!InpUseTradeMatrixFilter)
      return (allowedLot > 0.0);

   if(!IsSymbolEnabledByInputs(symbol))
   {
      allowedLot = 0.0;
      slotLabel  = "SYMBOL_DISABLED";
      return false;
   }

   // Catégorisation basée uniquement sur les N derniers trades clôturés de
   // CE symbole (aucune notion d'heure ni de direction) : profit factor +
   // série de pertes glissante. Peut aussi bien dégrader qu'améliorer la
   // catégorie d'un appel à l'autre (pas de simple plafonnement).
   int category = MATRIX_CAT_TOP;
   string regimeLabel = "REGIME_DISABLED";
   RegimeStats stats;
   stats.trades     = 0;
   stats.lossStreak = 0;

   if(InpUseRegimeDetector)
   {
      if(ComputeRecentSymbolRegimeStats(symbol, stats))
      {
         category = EvaluateRegimeCapCategory(stats, regimeLabel);

         if(InpMatrixVerboseLog)
         {
            PrintFormat("🧠 Régime %s %s | trades=%d PF=%.2f avg=%.2f loss_streak=%d | catégorie=%s | note=%s",
                        direction, symbol, stats.trades, stats.profitFactor, stats.avgTrade,
                        stats.lossStreak, (category == 0 ? "OFF" : MatrixCategoryLabel(category)), regimeLabel);
         }
      }
      else
      {
         regimeLabel = "REGIME_NO_DATA";
         if(InpMatrixVerboseLog)
            PrintFormat("🧠 Régime sans données pour %s %s | catégorie=TOP (défaut)", direction, symbol);
      }
   }

   // OFF : au lieu de bloquer le signal, on laisse passer le trade avec un
   // lot minimal dédié plutôt que de couper complètement le symbole — SAUF
   // si 100% des trades de la fenêtre analysée sont perdants ("wipeout").
   // Dans ce cas précis, le lot réduit ne change rien au taux de perte
   // (observé : Crash 600 Index, loss_streak=9/9 en continu sur 5 jours,
   // -538 net) : on bloque totalement, avec un cooldown pour laisser passer
   // un essai périodique et sortir du blocage dès qu'un trade casse la série.
   if(category == 0)
   {
      bool fullWipeout = (stats.trades > 0
                           && stats.trades >= InpRegimeMinClosedTrades
                           && stats.lossStreak >= stats.trades);

      if(InpRegimeBlockFullWipeout && fullWipeout)
      {
         if(IsRegimeWipeoutBlocked(symbol, direction))
         {
            allowedLot = 0.0;
            slotLabel  = "REGIME_WIPEOUT_BLOCKED|" + regimeLabel;
            return false;
         }
         MarkRegimeWipeoutBlocked(symbol, direction);
      }

      allowedLot = NormalizeVolumeForSymbol(symbol, InpRegimeOffLot);
      slotLabel  = "REGIME_OFF|" + regimeLabel;
      return (allowedLot > 0.0);
   }

   if(!IsMatrixCategoryEnabled(category))
   {
      allowedLot = 0.0;
      slotLabel  = MatrixCategoryLabel(category) + "_OFF";
      return false;
   }

   double configuredLot = GetConfiguredCategoryLot(category, baseLot, isScout);
   allowedLot = NormalizeVolumeForSymbol(symbol, configuredLot);

   slotLabel = MatrixCategoryLabel(category);
   if(InpUseRegimeDetector)
      slotLabel += "|" + regimeLabel;

   return (allowedLot > 0.0);
}

void BlockSignalByMatrix(const string symbol,
                         const string direction,
                         const string slotLabel,
                         const double requestedLot,
                         const double allowedLot)
{
   int hour = GetServerHour();

   if(InpMatrixVerboseLog)
   {
      PrintFormat("🛑 Catégorie régime bloque le trade: %s %s | raison=%s | heure=%02d | lot_demande=%.2f | lot_autorise=%.2f",
                  direction, symbol, slotLabel, hour, requestedLot, allowedLot);
      if(InpEnableSymbolFilter)
         PrintFormat("ℹ️ Filtre symboles actif. Liste autorisée: %s",
                     (StringLen(Trim(InpEnabledSymbols)) > 0 ? InpEnabledSymbols : "<vide=tous>"));
   }
   else
   {
      PrintFormat("🛑 Catégorie régime bloque le trade: %s %s (%s, heure serveur=%02d)",
                  direction, symbol, slotLabel, hour);
   }

   LogBlockedTradeToFile(symbol, direction, hour, slotLabel, requestedLot, allowedLot);

   if(InpConsumeBlockedSignal)
      ConsumeSignalFile();
}

//=========================
//== COUPE-CIRCUIT DE PERTE ==
//=========================
datetime GetDayStart()
{
   MqlDateTime dt;
   TimeToStruct(TimeCurrent(), dt);
   dt.hour = 0; dt.min = 0; dt.sec = 0;
   return StructToTime(dt);
}

datetime GetWeekStart()
{
   MqlDateTime dt;
   TimeToStruct(TimeCurrent(), dt);
   dt.hour = 0; dt.min = 0; dt.sec = 0;
   datetime today = StructToTime(dt);
   // day_of_week: 0=dimanche..6=samedi ; on ramène au lundi de la semaine en cours.
   int daysSinceMonday = (dt.day_of_week == 0) ? 6 : (dt.day_of_week - 1);
   return today - (datetime)daysSinceMonday * 86400;
}

double ComputeOwnMagicRealizedPnLSince(const datetime from_time)
{
   double total = 0.0;
   if(!HistorySelect(from_time, TimeCurrent()))
      return 0.0;

   int deals = HistoryDealsTotal();
   for(int i = 0; i < deals; i++)
   {
      ulong deal_ticket = HistoryDealGetTicket(i);
      if(deal_ticket == 0)
         continue;

      if(InpLossLimitMagicOnly)
      {
         long deal_magic = (long)HistoryDealGetInteger(deal_ticket, DEAL_MAGIC);
         if((ulong)deal_magic != InpMagic)
            continue;
      }

      long entry_type = HistoryDealGetInteger(deal_ticket, DEAL_ENTRY);
      if(entry_type != DEAL_ENTRY_OUT && entry_type != DEAL_ENTRY_OUT_BY && entry_type != DEAL_ENTRY_INOUT)
         continue;

      total += GetDealNetResult(deal_ticket);
   }
   return total;
}

double ComputeOwnMagicFloatingPnL()
{
   double total = 0.0;
   int pos_total = PositionsTotal();
   for(int i = 0; i < pos_total; i++)
   {
      ulong ticket = PositionGetTicket(i);
      if(ticket == 0 || !PositionSelectByTicket(ticket))
         continue;

      if(InpLossLimitMagicOnly)
      {
         long magic = PositionGetInteger(POSITION_MAGIC);
         if((ulong)magic != InpMagic)
            continue;
      }

      total += PositionGetDouble(POSITION_PROFIT) + PositionGetDouble(POSITION_SWAP);
   }
   return total;
}

// Note: le seuil est calculé en % du solde COURANT (pas du solde en début
// de journée) pour rester simple et sans état à persister ; en pratique la
// différence est mineure tant que la perte du jour reste sous le seuil.
bool IsTradingHaltedByLossLimit(string &reason)
{
   reason = "";
   if(!InpUseDailyLossLimit && !InpUseWeeklyLossLimit)
      return false;

   double balance  = AccountInfoDouble(ACCOUNT_BALANCE);

   // Juste après OnInit() (démarrage/reconnexion), le terminal peut renvoyer
   // un solde à 0 pendant quelques centaines de ms le temps de resynchroniser
   // le compte avec le serveur — observé en pratique (weekly=-0.00 déclenché
   // 2s après un redémarrage). Un solde <= 0 est de toute façon inexploitable
   // pour calculer un seuil en %, donc on ignore le contrôle plutôt que de
   // déclencher un faux coupe-circuit.
   if(balance <= 0.0)
      return false;

   double floating = ComputeOwnMagicFloatingPnL();

   if(InpUseDailyLossLimit)
   {
      double dayPnL   = ComputeOwnMagicRealizedPnLSince(GetDayStart()) + floating;
      double dayLimit = -MathAbs(balance * InpDailyLossLimitPct / 100.0);
      if(dayPnL <= dayLimit)
      {
         reason = StringFormat("DAILY_LOSS_LIMIT|pnl=%.2f|limit=%.2f", dayPnL, dayLimit);
         return true;
      }
   }

   if(InpUseWeeklyLossLimit)
   {
      double weekPnL   = ComputeOwnMagicRealizedPnLSince(GetWeekStart()) + floating;
      double weekLimit = -MathAbs(balance * InpWeeklyLossLimitPct / 100.0);
      if(weekPnL <= weekLimit)
      {
         reason = StringFormat("WEEKLY_LOSS_LIMIT|pnl=%.2f|limit=%.2f", weekPnL, weekLimit);
         return true;
      }
   }

   return false;
}

// Recalcule l'état du coupe-circuit et ne journalise qu'au changement d'état
// (évite le spam à chaque tick tant que l'état reste inchangé).
void UpdateTradingHaltState()
{
   string reason = "";
   bool halted = IsTradingHaltedByLossLimit(reason);

   if(halted && !g_loss_halt_active)
      PrintFormat("🛑 Coupe-circuit de perte activé — nouvelles ouvertures suspendues | %s", reason);
   else if(!halted && g_loss_halt_active)
      Print("✅ Coupe-circuit de perte levé — nouvelles ouvertures autorisées");

   g_loss_halt_active = halted;
}

string CollapseSpaces(const string s)
{
   // Remplace suites d'espaces par un espace (sans regex)
   string out = Trim(s);
   while(StringFind(out, "  ") != -1)
      StringReplace(out, "  ", " ");
   return out;
}

string InsertSpaceBeforeFirstDigit(const string s)
{
   // ex: "GainX400" -> "GainX 400", "Boom600" -> "Boom 600"
   int len = StringLen(s);
   for(int i = 0; i < len; i++)
   {
      int c = StringGetCharacter(s, i);
      if(c >= 48 && c <= 57)
      {
         if(i > 0 && StringGetCharacter(s, i-1) != 32)
            return StringSubstr(s, 0, i) + " " + StringSubstr(s, i);
         break;
      }
   }
   return s;
}

//=========================
//== FICHIERS            ==
//=========================
bool ReadFileToString(const string filename, string &out)
{
   int h = FileOpen(filename, FILE_READ | FILE_TXT | FILE_ANSI);
   if(h == INVALID_HANDLE) return false;

   string buf = "";
   while(!FileIsEnding(h))
   {
      string line = FileReadString(h);
      buf += line;
      if(!FileIsEnding(h)) buf += "\n";
   }
   FileClose(h);
   out = buf;
   return true;
}

// Dépile le plus ancien fichier de InpSignalQueueDir vers destFile (copie du
// contenu + suppression du fichier de la file). Les fichiers sont nommés par
// signal_all_merged.py sous la forme "<nanosecondes_epoch>_<compteur>.txt" :
// un tri lexicographique de chaînes de même longueur donne exactement l'ordre
// chronologique d'arrivée, donc on cherche simplement le nom le plus petit.
bool PopOldestQueuedSignalInto(const string destFile)
{
   string oldestName = "";
   string fname;
   long   searchHandle = FileFindFirst(InpSignalQueueDir + "\\*.txt", fname);
   if(searchHandle == INVALID_HANDLE)
      return false;

   do
   {
      if(oldestName == "" || fname < oldestName)
         oldestName = fname;
   }
   while(FileFindNext(searchHandle, fname));
   FileFindClose(searchHandle);

   if(oldestName == "")
      return false;

   string fullPath = InpSignalQueueDir + "\\" + oldestName;

   string content = "";
   if(!ReadFileToString(fullPath, content))
   {
      PrintFormat("⚠️ Fichier en file illisible, suppression : %s", fullPath);
      FileDelete(fullPath);
      return false;
   }

   int handleOut = FileOpen(destFile, FILE_WRITE | FILE_TXT | FILE_ANSI);
   if(handleOut == INVALID_HANDLE)
   {
      PrintFormat("⚠️ Impossible d'écrire %s depuis la file (%s conservé)", destFile, fullPath);
      return false;
   }
   FileWriteString(handleOut, content);
   FileClose(handleOut);

   if(!FileDelete(fullPath))
      PrintFormat("⚠️ Échec suppression fichier en file : %s", fullPath);

   return true;
}

void ArchiveSignal(const string originalContent)
{
   int handle = FileOpen(InpArchiveFileName, FILE_READ | FILE_WRITE | FILE_TXT | FILE_ANSI);
   if(handle == INVALID_HANDLE)
      handle = FileOpen(InpArchiveFileName, FILE_WRITE | FILE_TXT | FILE_ANSI);

   if(handle == INVALID_HANDLE)
   {
      PrintFormat("⚠️ Impossible d'ouvrir/créer le fichier d'archive: %s", InpArchiveFileName);
      return;
   }

   FileSeek(handle, 0, SEEK_END);
   string stamp = TimeToString(TimeCurrent(), TIME_DATE | TIME_SECONDS);
   FileWrite(handle, stamp + " | " + originalContent);
   FileClose(handle);
}

void ConsumeSignalFile()
{
   if(g_signal_raw != "")
      ArchiveSignal(g_signal_raw);

   if(FileIsExist(InpSignalFileName))
   {
      if(!FileDelete(InpSignalFileName))
         PrintFormat("⚠️ Échec suppression fichier signal : %s", InpSignalFileName);
      else
         PrintFormat("🗑️ Fichier signal supprimé : %s", InpSignalFileName);
   }
   g_signal_consumed = true;
   if(g_bundle.active)
      g_bundle.signal_consumed = true;
}

// Détermine pourquoi une jambe s'est clôturée (TP1/TP2 partiel ou total,
// SL initial, SL breakeven après TP1, ou trailing stop) :
// 1) si l'EA a elle-même déclenché la clôture (partiel TP1/TP2, ou clôture
//    totale RECOVERY au TP2), pos.pending_close_reason porte déjà la bonne
//    valeur (posée juste avant l'appel ClosePartialByTicket/PositionClose) ;
// 2) sinon, c'est le broker qui a exécuté un SL/TP posé sur l'ordre, sans
//    appel explicite de l'EA : on déduit la raison de l'état déjà suivi
//    (tp1_done / tp2_partial_done) — et, pour SCOUT qui n'a aucune gestion
//    active, en comparant le prix de clôture à son SL/TP2 d'origine.
string ClassifyCloseReason(const ManagedPosition &pos, const double closePrice)
{
   if(pos.pending_close_reason != "")
      return pos.pending_close_reason;

   if(pos.role == ROLE_SCOUT)
   {
      bool hasTp2 = (pos.tp2 > 0.0);
      bool hasSl  = (pos.stop > 0.0);
      if(hasTp2 && hasSl)
      {
         double distToTp2 = MathAbs(closePrice - pos.tp2);
         double distToSl  = MathAbs(closePrice - pos.stop);
         return (distToTp2 <= distToSl) ? "TP2_FULL" : "SL_INITIAL";
      }
      if(hasTp2) return "TP2_FULL";
      if(hasSl)  return "SL_INITIAL";
      return "UNKNOWN";
   }

   if(pos.role == ROLE_RECOVERY)
      return pos.tp1_done ? "TRAILING_STOP" : "SL_INITIAL";

   // MAIN
   if(pos.tp2_partial_done)
      // Palier 3 déplace le SL sur TP1 ; tant que le trailing MA n'a pas
      // réellement avancé ce SL au-delà, une clôture ici touche encore le
      // niveau TP1 lui-même, pas un vrai trailing-stop.
      return pos.trailing_sl_advanced ? "TRAILING_STOP" : "SL_AT_TP1";
   if(pos.tp1_done)
      return "SL_BREAKEVEN";
   return "SL_INITIAL";
}

// Ajoute une ligne au CSV d'historique P&L pour un deal de clôture (totale
// ou partielle) déjà sélectionné dans l'historique. Le rôle/direction/prix
// d'entrée sont récupérés depuis g_positions[] quand la position est encore
// suivie par l'EA (cas normal). role="MANUAL" pour tout deal dont le magic
// ne correspond pas à cet EA (ordre placé à la main ou par un autre EA) ;
// role="UNKNOWN" reste réservé aux deals de CET EA (magic correspondant)
// dont la jambe n'a pas été retrouvée dans g_positions[] — un vrai signal
// d'anomalie plutôt qu'un fourre-tout mêlant bug et trades manuels.
void LogClosedTradeToHistoryCsv(const ulong deal_ticket)
{
   if(!InpLogClosedTradesToCsv)
      return;

   ulong  position_id = (ulong)HistoryDealGetInteger(deal_ticket, DEAL_POSITION_ID);
   long   dealMagic   = (long)HistoryDealGetInteger(deal_ticket, DEAL_MAGIC);
   long   dealType    = HistoryDealGetInteger(deal_ticket, DEAL_TYPE);
   string symbol      = HistoryDealGetString(deal_ticket, DEAL_SYMBOL);
   double volume      = HistoryDealGetDouble(deal_ticket, DEAL_VOLUME);
   double closePrice  = HistoryDealGetDouble(deal_ticket, DEAL_PRICE);
   double profit      = HistoryDealGetDouble(deal_ticket, DEAL_PROFIT);
   double swap        = HistoryDealGetDouble(deal_ticket, DEAL_SWAP);
   double commission  = HistoryDealGetDouble(deal_ticket, DEAL_COMMISSION);
   double net         = profit + swap + commission;
   datetime dealTime  = (datetime)HistoryDealGetInteger(deal_ticket, DEAL_TIME);

   string role       = "UNKNOWN";
   string direction  = "UNKNOWN";
   double entryPrice = 0.0;
   string reason     = "UNKNOWN";

   if((ulong)dealMagic != InpMagic)
   {
      // Ordre placé manuellement (ou par un autre EA/magic) : ni ouvert ni
      // suivi par BCPG. On le journalise quand même pour une vue complète du
      // compte, mais avec un tag distinct — jamais confondu avec un
      // SCOUT/MAIN/RECOVERY, et jamais confondu non plus avec un vrai
      // UNKNOWN (= une jambe *à nous* dont le tracking a été perdu, ce qui
      // ne devrait plus arriver après le correctif ArrayRemove de v1.90 :
      // un UNKNOWN qui réapparaît est donc désormais un signal d'alerte
      // légitime, plus un bruit de fond mélangé aux trades manuels).
      role   = "MANUAL";
      reason = "MANUAL_OR_EXTERNAL";
      if(PositionSelectByTicket(position_id))
      {
         long posType = PositionGetInteger(POSITION_TYPE);
         direction    = (posType == POSITION_TYPE_BUY ? "BUY" : "SELL");
      }
      else
      {
         // Position déjà totalement clôturée : la direction du deal de
         // clôture est l'inverse de la direction d'origine de la position.
         direction = (dealType == DEAL_TYPE_BUY ? "SELL" : "BUY");
      }
   }
   else
   {
      int idx = FindManagedPositionIndexByTicket(position_id);
      if(idx >= 0)
      {
         role       = RoleToString(g_positions[idx].role);
         direction  = g_positions[idx].direction;
         entryPrice = g_positions[idx].entry_price;
         reason     = ClassifyCloseReason(g_positions[idx], closePrice);
         g_positions[idx].pending_close_reason = ""; // consommé, prêt pour la prochaine clôture sur la même position
      }
   }

   int handle = FileOpen(InpHistoryPnLFile, FILE_READ | FILE_WRITE | FILE_CSV | FILE_ANSI, ';');
   if(handle == INVALID_HANDLE)
      handle = FileOpen(InpHistoryPnLFile, FILE_WRITE | FILE_CSV | FILE_ANSI, ';');

   if(handle == INVALID_HANDLE)
   {
      PrintFormat("⚠️ Impossible d'ouvrir l'historique P&L: %s", InpHistoryPnLFile);
      return;
   }

   if(FileSize(handle) == 0)
      FileWrite(handle, "timestamp", "position_id", "deal_ticket", "role", "symbol", "direction",
                "volume", "entry", "close", "reason", "profit", "swap", "commission", "net");

   FileSeek(handle, 0, SEEK_END);
   FileWrite(handle,
             TimeToString(dealTime, TIME_DATE | TIME_SECONDS),
             IntegerToString((long)position_id),
             IntegerToString((long)deal_ticket),
             role,
             symbol,
             direction,
             DoubleToString(volume, 2),
             DoubleToString(entryPrice, _Digits),
             DoubleToString(closePrice, _Digits),
             reason,
             DoubleToString(profit, 2),
             DoubleToString(swap, 2),
             DoubleToString(commission, 2),
             DoubleToString(net, 2));
   FileClose(handle);
}

//=========================
//== PARSING / SYMBOLS    ==
//=========================
double ExtractFirstNumber(const string s)
{
   int len   = StringLen(s);
   int start = -1;

   for(int i = 0; i < len; i++)
   {
      int c = StringGetCharacter(s, i);
      if((c >= 48 && c <= 57) || c == 44 || c == 46) { start = i; break; }
   }
   if(start == -1) return 0.0;

   int j = start;
   while(j < len)
   {
      int c = StringGetCharacter(s, j);
      if((c >= 48 && c <= 57) || c == 44 || c == 46) j++;
      else break;
   }

   string num = StringSubstr(s, start, j - start);
   StringReplace(num, ",", ".");
   return StringToDouble(num);
}

// Normalisation multi-marchés : Boom/Crash + GainX/PainX
// - Boom 600  -> "Boom 600 Index"
// - Crash 500 -> "Crash 500 Index"
// - GainX 400 -> "GainX 400"
// - PainX 600 -> "PainX 600"
// - Pain X 800 -> "PainX 800"
// - GainX400 -> "GainX 400" (insertion espace)
string NormalizeMarketSymbol(string raw_symbol)
{
   string s = CollapseSpaces(raw_symbol);
   if(StringLen(s) == 0) return "";

   // Tenter d'aider si aucun espace (ex: GainX400/Boom600)
   s = InsertSpaceBeforeFirstDigit(s);
   s = CollapseSpaces(s);

   string parts[];
   int n = StringSplit(s, ' ', parts);

   if(n == 1)
   {
      // Incomplet si seulement la famille
      if(StringCompare(parts[0], "Boom",  false) == 0 ||
         StringCompare(parts[0], "Crash", false) == 0 ||
         StringCompare(parts[0], "GainX", false) == 0 ||
         StringCompare(parts[0], "PainX", false) == 0)
      {
         PrintFormat("⚠️ Signal incomplet pour le symbole : %s", raw_symbol);
         return "";
      }
      return s;
   }

   // Cas "Pain X 800" / "Gain X 999" (observé chez certains brokers)
   if(n == 3 && (StringCompare(parts[1], "X", false) == 0))
   {
      string fam = parts[0] + "X";
      if(StringCompare(fam, "PainX", false) == 0 || StringCompare(fam, "GainX", false) == 0)
         return fam + " " + parts[2];
   }

   // Cas 2 tokens: "Boom 600" / "Crash 500" / "GainX 400" / "PainX 600"
   if(n == 2)
   {
      if(StringCompare(parts[0], "Boom", false) == 0)
         return "Boom " + parts[1] + " Index";
      if(StringCompare(parts[0], "Crash", false) == 0)
         return "Crash " + parts[1] + " Index";

      if(StringCompare(parts[0], "GainX", false) == 0)
         return "GainX " + parts[1];
      if(StringCompare(parts[0], "PainX", false) == 0)
         return "PainX " + parts[1];

      return s;
   }

   // Cas 3 tokens: Boom/Crash complet (ex "Boom 600 Index") -> tel quel
   if(n == 3)
   {
      // GainX 400 Index -> on ramène vers "GainX 400" (souvent le nom réel sur MT5)
      if((StringCompare(parts[0], "GainX", false) == 0 || StringCompare(parts[0], "PainX", false) == 0) &&
         StringCompare(parts[2], "Index", false) == 0)
      {
         return parts[0] + " " + parts[1];
      }
      return s;
   }

   return s;
}

bool ResolveAndSelectSymbol(const string raw_in, string &out_symbol)
{
   string mapped = NormalizeMarketSymbol(raw_in);
   if(mapped == "")
   {
      PrintFormat("❌ Symbole invalide ou incomplet : %s", raw_in);
      return false;
   }

   if(SymbolSelect(mapped, true)) { out_symbol = mapped; return true; }
   if(SymbolSelect(raw_in, true)) { out_symbol = raw_in; return true; }

   PrintFormat("❌ Impossible d’activer le symbole: %s (brut: %s)", mapped, raw_in);
   return false;
}

// Parsing robuste (pipe ou multi-lignes Telegram) - logique conservée + détection GainX/PainX
bool ParseSignalLine(const string raw)
{
   g_direction = "";
   g_symbol    = "";
   g_tp1 = g_tp2 = g_stop = 0.0;

   string content = raw;
   if(StringLen(Trim(content)) == 0) return false;

   // 1) Format pipe
   string parts[];
   int cnt = StringSplit(content, '|', parts);

   if(cnt >= 3)
   {
      string tmp = Trim(parts[0]);
      tmp = ToUpperCopy(tmp);
      g_direction = tmp;

      g_symbol = Trim(parts[1]);

      for(int i = 2; i < cnt; i++)
      {
         string key = "", val = "";
         string kv[];
         int k = StringSplit(parts[i], '=', kv);

         if(k >= 2)
         {
            key = ToUpperCopy(Trim(kv[0]));
            val = Trim(kv[1]);
         }
         else
         {
            string s = Trim(parts[i]);
            int p = StringFind(s, ":");
            if(p != -1)
            {
               key = ToUpperCopy(Trim(StringSubstr(s, 0, p)));
               val = Trim(StringSubstr(s, p + 1));
            }
            else continue;
         }

         StringReplace(val, "\r", "");
         StringReplace(val, "\n", "");
         double num = StringToDouble(val);

         PrintFormat("DEBUG parsing | key=%s | val=[%s] | num=%f", key, val, num);

         if(StringFind(key, "TP1") != -1 || StringFind(key, "TP 1") != -1 ||
            (StringFind(key, "TP") != -1 && g_tp1 == 0.0 && StringFind(key, "TP2") == -1))
            g_tp1 = num;
         else if(StringFind(key, "TP2") != -1 || StringFind(key, "TP 2") != -1)
            g_tp2 = num;
         else if(StringFind(key, "SL") != -1)
            g_stop = num;
      }
   }
   else
   {
      // 2) Format multiline Telegram
      string lines[];
      int nlines = StringSplit(content, '\n', lines);

      for(int i = 0; i < nlines; i++)
      {
         string s  = Trim(lines[i]);
         string up = ToUpperCopy(s);

         if(g_direction == "")
         {
            if(StringFind(up, "BUY")  != -1) g_direction = "BUY";
            else if(StringFind(up, "SELL") != -1) g_direction = "SELL";
         }

         // symbole (BOOM/CRASH/GAINX/PAINX)
         if(g_symbol == "" &&
            (StringFind(up, "BOOM")  != -1 ||
             StringFind(up, "CRASH") != -1 ||
             StringFind(up, "GAINX") != -1 ||
             StringFind(up, "PAINX") != -1 ||
             StringFind(up, "GAIN X") != -1 ||
             StringFind(up, "PAIN X") != -1))
         {
            int p = StringFind(up, "BOOM");
            if(p == -1) p = StringFind(up, "CRASH");
            if(p == -1) p = StringFind(up, "GAINX");
            if(p == -1) p = StringFind(up, "PAINX");
            if(p == -1) p = StringFind(up, "GAIN X");
            if(p == -1) p = StringFind(up, "PAIN X");

            if(p != -1)
            {
               string candidate  = Trim(StringSubstr(s, p)); // case-preserving
               string normalized = NormalizeMarketSymbol(candidate);
               if(StringLen(normalized) > 0) g_symbol = normalized;
               else g_symbol = candidate;
            }
         }

         // TP1 / TP2 / SL
         if(g_tp1 == 0.0 && (StringFind(up, "TP1") != -1 || StringFind(up, "TP 1") != -1 ||
                             (StringFind(up, "TP") != -1 && StringFind(up, "TP2") == -1)))
         {
            g_tp1 = ExtractFirstNumber(s);
            PrintFormat("DEBUG parsing (multi) | key=TP1 | line=[%s] | num=%f", s, g_tp1);
         }
         if(g_tp2 == 0.0 && (StringFind(up, "TP2") != -1 || StringFind(up, "TP 2") != -1))
         {
            g_tp2 = ExtractFirstNumber(s);
            PrintFormat("DEBUG parsing (multi) | key=TP2 | line=[%s] | num=%f", s, g_tp2);
         }
         if(g_stop == 0.0 && StringFind(up, "SL") != -1)
         {
            g_stop = ExtractFirstNumber(s);
            PrintFormat("DEBUG parsing (multi) | key=SL | line=[%s] | num=%f", s, g_stop);
         }
      }
   }

   // Normalisations finales (conservées)
   if(g_direction != "BUY" && g_direction != "SELL")
   {
      PrintFormat("⚠️ Direction inconnue: %s | Signal brut: %s", g_direction, raw);
      return false;
   }
   if(StringLen(Trim(g_symbol)) == 0)
   {
      PrintFormat("⚠️ Symbole introuvable dans le signal: %s", raw);
      return false;
   }

   // SL/TP1/TP2 manquants ou =0 ne sont plus une raison de rejet : ils sont
   // comblés par FillMissingSignalLevels() (appelée après résolution du
   // symbole, une fois qu'un prix de marché est disponible). Seule
   // l'absence de direction/symbole (= aucune donnée exploitable) rejette
   // le signal.
   if(g_tp1 == 0.0 || g_tp2 == 0.0 || g_stop == 0.0)
   {
      PrintFormat("ℹ️ Signal partiel (comblement prévu) | Direction=%s | Symbole=%s | TP1=%s | TP2=%s | SL=%s",
                  g_direction, g_symbol,
                  (g_tp1 > 0 ? DoubleToString(g_tp1, _Digits) : "manquant"),
                  (g_tp2 > 0 ? DoubleToString(g_tp2, _Digits) : "manquant"),
                  (g_stop > 0 ? DoubleToString(g_stop, _Digits) : "manquant"));
   }
   else
   {
      PrintFormat("✅ Signal OK | Direction=%s | Symbole=%s | TP1=%s | TP2=%s | SL=%s",
                  g_direction, g_symbol,
                  DoubleToString(g_tp1, _Digits), DoubleToString(g_tp2, _Digits), DoubleToString(g_stop, _Digits));
   }
   return true;
}

// Comble SL/TP1/TP2 manquants ou =0 par un calcul dérivé, à partir du prix
// de marché courant du symbole déjà résolu. Modifie g_stop/g_tp1/g_tp2 en
// place. Seule condition de rejet en amont (ParseSignalLine) : direction ou
// symbole introuvables ; ici on ne fait que compléter des niveaux, jamais
// rejeter.
void FillMissingSignalLevels(const string symbol)
{
   if(!InpFillMissingLevels)
      return;

   bool needSL  = (g_stop <= 0.0);
   bool needTP1 = (g_tp1  <= 0.0);
   bool needTP2 = (g_tp2  <= 0.0);

   if(!needSL && !needTP1 && !needTP2)
      return;

   bool buy = IsBuy(g_direction);
   double entry = (buy ? GetAsk(symbol) : GetBid(symbol));
   if(entry <= 0.0)
      return;

   if(needSL)
   {
      double atr = 0.0;
      int h = GetOrCreateATRHandle(symbol);
      if(h != INVALID_HANDLE)
      {
         double buf[];
         ArraySetAsSeries(buf, true);
         if(CopyBuffer(h, 0, 0, 1, buf) == 1)
            atr = buf[0];
      }

      // ATR indisponible (handle tout juste créé, historique insuffisant) :
      // g_stop reste à 0, le signal sera proprement rejeté juste après par
      // l'appelant (pas de R exploitable pour dériver TP1/TP2 non plus).
      if(atr > EPS)
      {
         double dist = atr * InpFallbackSLAtrMultiplier;
         g_stop = NormalizePriceForSymbol(symbol, buy ? entry - dist : entry + dist);
      }
   }

   if(g_stop <= 0.0)
      return;

   double R = MathAbs(entry - g_stop);
   if(R <= EPS)
      return;

   if(needTP1)
   {
      double dist = R * InpFallbackTP1RMultiple;

      // Garde-fou : ne jamais dépasser un TP2 réel déjà fourni par le signal.
      if(!needTP2 && g_tp2 > 0.0)
         dist = MathMin(dist, MathAbs(g_tp2 - entry) * 0.5);

      g_tp1 = NormalizePriceForSymbol(symbol, buy ? entry + dist : entry - dist);
   }

   if(needTP2)
   {
      double dist       = R * InpFallbackTP2RMultiple;
      double minDist    = MathAbs(g_tp1 - entry) + R; // toujours >= 1R au-delà de TP1
      dist = MathMax(dist, minDist);

      g_tp2 = NormalizePriceForSymbol(symbol, buy ? entry + dist : entry - dist);
   }

   PrintFormat("🧩 Niveaux comblés | %s %s | SL=%.5f(%s) | TP1=%.5f(%s) | TP2=%.5f(%s)",
               g_direction, symbol,
               g_stop, (needSL  ? "ATRx" + DoubleToString(InpFallbackSLAtrMultiplier, 1) : "signal"),
               g_tp1,  (needTP1 ? "Rx" + DoubleToString(InpFallbackTP1RMultiple, 1)      : "signal"),
               g_tp2,  (needTP2 ? "Rx" + DoubleToString(InpFallbackTP2RMultiple, 1)      : "signal"));
}

//=========================
//== CACHE INDICATEURS    ==
//=========================
struct MaHandleCacheItem
{
   string symbol;
   int    handle;
};
MaHandleCacheItem g_ma_handles[];

int GetOrCreateMAHandle(const string symbol)
{
   for(int i = 0; i < ArraySize(g_ma_handles); i++)
   {
      if(StringCompare(g_ma_handles[i].symbol, symbol, false) == 0)
         return g_ma_handles[i].handle;
   }

   int h = iMA(symbol, InpMaTimeframe, InpMaPeriod, 0, InpMaMethod, PRICE_CLOSE);
   if(h == INVALID_HANDLE)
   {
      PrintFormat("⚠️ iMA handle invalide pour %s", symbol);
      return INVALID_HANDLE;
   }

   int n = ArraySize(g_ma_handles);
   ArrayResize(g_ma_handles, n + 1);
   g_ma_handles[n].symbol = symbol;
   g_ma_handles[n].handle = h;
   return h;
}

bool GetMAValue(const string symbol, double &out_ma)
{
   int h = GetOrCreateMAHandle(symbol);
   if(h == INVALID_HANDLE) return false;

   double buffer[];
   if(CopyBuffer(h, 0, 0, 1, buffer) != 1)
   {
      PrintFormat("⚠️ CopyBuffer(MA) échec pour %s", symbol);
      return false;
   }
   out_ma = buffer[0];
   return true;
}

void ReleaseMAHandles()
{
   for(int i = 0; i < ArraySize(g_ma_handles); i++)
   {
      if(g_ma_handles[i].handle != INVALID_HANDLE)
         IndicatorRelease(g_ma_handles[i].handle);
   }
   ArrayResize(g_ma_handles, 0);
}

//=========================
//== SIZING PAR VOLATILITE (ATR) ==
//=========================
struct AtrHandleCacheItem
{
   string symbol;
   int    handle;
};
AtrHandleCacheItem g_atr_handles[];

int GetOrCreateATRHandle(const string symbol)
{
   for(int i = 0; i < ArraySize(g_atr_handles); i++)
   {
      if(StringCompare(g_atr_handles[i].symbol, symbol, false) == 0)
         return g_atr_handles[i].handle;
   }

   int h = iATR(symbol, InpVolSizingTimeframe, InpVolSizingATRPeriod);
   if(h == INVALID_HANDLE)
   {
      PrintFormat("⚠️ iATR handle invalide pour %s", symbol);
      return INVALID_HANDLE;
   }

   int n = ArraySize(g_atr_handles);
   ArrayResize(g_atr_handles, n + 1);
   g_atr_handles[n].symbol = symbol;
   g_atr_handles[n].handle = h;
   return h;
}

// Compare l'ATR courant du symbole à sa moyenne récente : lot réduit en
// régime volatil (ATR courant > moyenne), lot augmenté en régime calme
// (ATR courant < moyenne), borné à [InpVolSizingMinFactor, InpVolSizingMaxFactor]
// pour éviter tout effet extrême. Retourne `lot` inchangé si l'ATR n'est
// pas disponible (symbole tout juste sélectionné, historique insuffisant).
double AdjustLotForVolatility(const string symbol, const double lot)
{
   if(lot <= 0.0)
      return lot;

   int h = GetOrCreateATRHandle(symbol);
   if(h == INVALID_HANDLE)
      return lot;

   int need = InpVolSizingLookbackBars + 1;
   double buf[];
   ArraySetAsSeries(buf, true);
   if(CopyBuffer(h, 0, 0, need, buf) < need)
      return lot;

   double currentATR = buf[0];
   if(currentATR <= EPS)
      return lot;

   double sumATR = 0.0;
   for(int i = 1; i <= InpVolSizingLookbackBars; i++)
      sumATR += buf[i];
   double avgATR = sumATR / InpVolSizingLookbackBars;
   if(avgATR <= EPS)
      return lot;

   double ratio = avgATR / currentATR;
   ratio = MathMax(InpVolSizingMinFactor, MathMin(InpVolSizingMaxFactor, ratio));

   return NormalizeVolumeForSymbol(symbol, lot * ratio);
}

void ReleaseATRHandles()
{
   for(int i = 0; i < ArraySize(g_atr_handles); i++)
   {
      if(g_atr_handles[i].handle != INVALID_HANDLE)
         IndicatorRelease(g_atr_handles[i].handle);
   }
   ArrayResize(g_atr_handles, 0);
}

//=========================
//== TRADING / OUVERTURE  ==
//=========================

int CountOpenTrades(const string symb)
{
   return CountOpenTradesForEA(symb);
}

bool ValidateEntryContextForLeg(const string symbol,
                                const string direction,
                                const double price,
                                const double sl,
                                const double tp,
                                string &reason)
{
   const bool isBuy = IsBuy(direction);

   if(!IsValidDirectionalStops(isBuy, price, sl, tp))
   {
      reason = "DIRECTIONAL_LEVELS_INVALID";
      return false;
   }

   if(!RespectStopsLevel(symbol, isBuy, price, sl, tp, reason))
      return false;

   return true;
}

bool OpenManagedMarketPosition(const string symbol,
                               const string direction,
                               const double volume,
                               const double sl,
                               const double tp,
                               const double tp1,
                               const double tp2,
                               const double slReal,
                               const PositionRole role,
                               const string comment,
                               ulong &outTicket,
                               double &outEntryPrice)
{
   outTicket     = 0;
   outEntryPrice = 0.0;

   if(volume <= 0.0)
   {
      PrintFormat("⛔ Lot invalide pour %s %s role=%s", direction, symbol, RoleToString(role));
      return false;
   }

   string selectedSymbol = "";
   if(!ResolveAndSelectSymbol(symbol, selectedSymbol))
      return false;

   const bool buy = IsBuy(direction);
   double price = (buy ? GetAsk(symbol) : GetBid(symbol));
   string reason = "";

   if(!ValidateEntryContextForLeg(symbol, direction, price, sl, tp, reason))
   {
      PrintFormat("⛔ Validation entrée refusée role=%s %s %s | reason=%s | price=%.5f SL=%.5f TP=%.5f",
                  RoleToString(role), direction, symbol, reason, price, sl, tp);
      return false;
   }

   trade.SetExpertMagicNumber(InpMagic);
   trade.SetDeviationInPoints(InpSlippage);

   bool res = false;
   if(buy)
      res = trade.Buy(volume, symbol, price, sl, tp, comment);
   else
      res = trade.Sell(volume, symbol, price, sl, tp, comment);

   if(!res)
   {
      PrintFormat("❌ Ouverture %s échouée %s %s : %s",
                  RoleToString(role), direction, symbol, trade.ResultRetcodeDescription());
      return false;
   }

   outTicket = FindLatestPositionTicket(symbol, direction);
   if(outTicket == 0)
      outTicket = trade.ResultOrder();

   outEntryPrice = price;
   if(outTicket != 0 && PositionSelectByTicket(outTicket))
      outEntryPrice = PositionGetDouble(POSITION_PRICE_OPEN);

   RegisterManagedPosition(outTicket, symbol, direction, outEntryPrice, sl, tp1, tp2, slReal, role, volume);
   PrintFormat("✅ %s ouvert | ticket=%I64u | %s %s | lot=%.2f | entry=%.5f | SL=%.5f | TP=%.5f",
               RoleToString(role), outTicket, direction, symbol, volume, outEntryPrice, sl, tp);
   return true;
}

bool OpenScoutLeg(SignalBundleState &bundle)
{
   if(bundle.scout_opened)
      return true;

   bool allowed = true;
   string slotLabel = "";
   double baseLot = InpScoutLotOverride;
   if(baseLot <= 0.0)
      baseLot = InpScoutLot;

   double volume = ResolveLegLot(bundle.symbol, bundle.direction, baseLot, InpUseMatrixLotForScout, true, allowed, slotLabel);
   if(!allowed || volume <= 0.0)
   {
      BlockSignalByMatrix(bundle.symbol, bundle.direction, slotLabel, baseLot, volume);
      return false;
   }

   bool buy = IsBuy(bundle.direction);
   double entryPrice = (buy ? GetAsk(bundle.symbol) : GetBid(bundle.symbol));
   double scoutSL = ComputeExpandedSLFromRealSignalSL(bundle.symbol, buy, entryPrice, bundle.sl_real, InpSLx2Factor);
   if(scoutSL <= 0.0)
   {
      PrintFormat("❌ SCOUT SL étendu invalide %s %s | entry=%.5f sl_real=%.5f", bundle.direction, bundle.symbol, entryPrice, bundle.sl_real);
      return false;
   }

   ulong ticket = 0;
   double finalEntry = 0.0;
   if(!OpenManagedMarketPosition(bundle.symbol, bundle.direction, volume, scoutSL, bundle.tp2, bundle.tp1, bundle.tp2, bundle.sl_real, ROLE_SCOUT, "ThreeLeg Scout", ticket, finalEntry))
      return false;

   bundle.scout_opened = true;
   bundle.scout_ticket = ticket;
   PrintFormat("🟢 Ouverture SCOUT réussie | ticket=%I64u | slot=%s", ticket, slotLabel);
   return true;
}

bool OpenMainLeg(SignalBundleState &bundle)
{
   if(bundle.main_opened)
      return true;

   bool allowed = true;
   string slotLabel = "";
   double baseLot = InpLot;
   double volume = ResolveLegLot(bundle.symbol, bundle.direction, baseLot, InpUseMatrixLotForMain, false, allowed, slotLabel);
   if(!allowed || volume <= 0.0)
   {
      BlockSignalByMatrix(bundle.symbol, bundle.direction, slotLabel, baseLot, volume);
      return false;
   }

   ulong ticket = 0;
   double entry = 0.0;
   if(!OpenManagedMarketPosition(bundle.symbol, bundle.direction, volume, bundle.sl_real, bundle.tp2, bundle.tp1, bundle.tp2, bundle.sl_real, ROLE_MAIN, "ThreeLeg Main", ticket, entry))
      return false;

   bundle.main_opened      = true;
   bundle.main_ticket      = ticket;
   bundle.recovery_distance = MathAbs(entry - bundle.sl_real);
   PrintFormat("🟡 Ouverture MAIN réussie | ticket=%I64u | slot=%s", ticket, slotLabel);
   return true;
}

// Armement : ne fait qu'enregistrer l'état, ne peut pas échouer (pas d'appel
// broker ici) — d'où le type void plutôt qu'un bool toujours vrai.
void ArmRecoveryLeg(SignalBundleState &bundle)
{
   bundle.recovery_armed         = true;
   bundle.recovery_trigger_price = bundle.sl_real;
   PrintFormat("🧷 RECOVERY armée | symbol=%s | direction=%s | trigger=%.5f | TP2=%.5f",
               bundle.symbol, bundle.direction, bundle.recovery_trigger_price, bundle.tp2);
}

bool OpenRecoveryLeg(SignalBundleState &bundle)
{
   if(bundle.recovery_opened)
      return true;

   bool allowed = true;
   string slotLabel = "";
   double baseLot = InpRecoveryLotOverride;
   if(baseLot <= 0.0)
      baseLot = InpScoutLotOverride;

   double volume = ResolveLegLot(bundle.symbol, bundle.direction, baseLot, InpUseMatrixLotForRecovery, false, allowed, slotLabel);
   if(!allowed || volume <= 0.0)
   {
      PrintFormat("⛔ RECOVERY bloquée par matrice/régime | %s %s | reason=%s | lot_demande=%.2f | lot=%.2f",
                  bundle.direction, bundle.symbol, slotLabel, baseLot, volume);
      return false;
   }

   bool buy = IsBuy(bundle.direction);
   double entryPrice = (buy ? GetAsk(bundle.symbol) : GetBid(bundle.symbol));

   // NOTE : à cet instant, le prix a déjà franchi bundle.sl_real (c'est le déclencheur du
   // RECOVERY). Calculer la distance via entryPrice-sl_real donnerait donc une distance
   // négative/nulle par construction (ancien bug). On repart de la distance d'origine du
   // signal (entrée MAIN <-> sl_real), figée une fois pour toutes à l'ouverture du MAIN,
   // pour étendre le SL RECOVERY depuis le NOUVEAU prix d'entrée.
   double distance = bundle.recovery_distance;
   if(distance <= 0.0)
      distance = MathAbs(bundle.tp1 - bundle.sl_real);

   if(distance <= 0.0)
   {
      PrintFormat("❌ RECOVERY SL étendu invalide (distance de référence nulle) %s %s | entry=%.5f sl_real=%.5f",
                  bundle.direction, bundle.symbol, entryPrice, bundle.sl_real);
      return false;
   }

   double recoverySL = NormalizePriceForSymbol(bundle.symbol,
                           buy ? entryPrice - (InpSLx2Factor * distance)
                               : entryPrice + (InpSLx2Factor * distance));
   if(recoverySL <= 0.0)
   {
      PrintFormat("❌ RECOVERY SL étendu invalide %s %s | entry=%.5f sl_real=%.5f | distance=%.5f", bundle.direction, bundle.symbol, entryPrice, bundle.sl_real, distance);
      return false;
   }

   ulong ticket = 0;
   double finalEntry = 0.0;
   if(!OpenManagedMarketPosition(bundle.symbol, bundle.direction, volume, recoverySL, bundle.tp2, bundle.tp1, bundle.tp2, bundle.sl_real, ROLE_RECOVERY, "ThreeLeg Recovery", ticket, finalEntry))
      return false;

   bundle.recovery_opened = true;
   bundle.recovery_ticket = ticket;
   PrintFormat("🔵 RECOVERY déclenchée | ticket=%I64u | slot=%s", ticket, slotLabel);
   return true;
}

bool CheckAndTriggerRecoveryLeg()
{
   if(!InpEnableThreeLegEntry)
      return false;

   if(!g_bundle.active || !g_bundle.recovery_armed || g_bundle.recovery_opened)
      return false;

   if(StringLen(g_bundle.symbol) == 0 || !ResolveAndSelectSymbol(g_bundle.symbol, g_bundle.symbol))
      return false;

   double price = (IsBuy(g_bundle.direction) ? GetBid(g_bundle.symbol) : GetAsk(g_bundle.symbol));
   bool touched = (IsBuy(g_bundle.direction) ? (price <= g_bundle.recovery_trigger_price + EPS)
                                             : (price >= g_bundle.recovery_trigger_price - EPS));

   if(!touched)
      return false;

   // Ne déclenche RECOVERY qu'une fois que MAIN est réellement clôturée.
   // MAIN a son SL broker posé exactement sur ce même niveau (bundle.sl_real
   // == recovery_trigger_price) : ce SL est exécuté côté serveur, indépendamment
   // de cette boucle EA. Sans ce garde-fou, RECOVERY pourrait s'ouvrir dès que
   // le prix touche le niveau, avant même que l'ordre SL de MAIN n'ait
   // effectivement fermé la position — surexposition transitoire
   // (SCOUT+MAIN+RECOVERY simultanément). Retour anticipé, sans consommer de
   // tentative : ce n'est pas un échec, juste "pas encore le moment".
   if(g_bundle.main_ticket != 0 && PositionSelectByTicket(g_bundle.main_ticket))
      return false;

   // Coupe-circuit de perte actif : RECOVERY se déclenche quand même, au lot
   // minimum broker (voir ResolveLegLot), plutôt que d'être bloquée.

   // Anti-spam : au-delà du nombre max de tentatives, on abandonne définitivement (armed-once)
   // plutôt que de retenter à chaque tick.
   if(g_bundle.recovery_attempts >= InpRecoveryMaxAttempts)
      return false;

   // Cooldown entre deux tentatives pour éviter le retry en rafale (plusieurs fois/seconde).
   datetime now = TimeCurrent();
   if(g_bundle.recovery_last_attempt != 0 && (now - g_bundle.recovery_last_attempt) < InpRecoveryRetryCooldownSec)
      return false;

   g_bundle.recovery_last_attempt = now;
   g_bundle.recovery_attempts++;

   PrintFormat("🔥 Niveau SL réel touché pour RECOVERY | symbol=%s | direction=%s | price=%.5f | trigger=%.5f | tentative=%d/%d",
               g_bundle.symbol, g_bundle.direction, price, g_bundle.recovery_trigger_price,
               g_bundle.recovery_attempts, InpRecoveryMaxAttempts);

   bool opened = OpenRecoveryLeg(g_bundle);
   if(!opened && g_bundle.recovery_attempts >= InpRecoveryMaxAttempts)
   {
      g_bundle.recovery_armed = false;
      PrintFormat("🛑 RECOVERY abandonnée après %d tentative(s) | symbol=%s | direction=%s",
                  g_bundle.recovery_attempts, g_bundle.symbol, g_bundle.direction);
   }
   return opened;
}

bool RollbackBundleEntries(SignalBundleState &bundle, const string reason)
{
   PrintFormat("↩️ Rollback bundle | reason=%s | symbol=%s", reason, bundle.symbol);

   ulong tickets[3];
   tickets[0] = bundle.scout_ticket;
   tickets[1] = bundle.main_ticket;
   tickets[2] = bundle.recovery_ticket;

   for(int i = 0; i < 3; i++)
   {
      ulong ticket = tickets[i];
      if(ticket == 0)
         continue;

      if(!PositionSelectByTicket(ticket))
         continue;

      if(trade.PositionClose(ticket))
         PrintFormat("↩️ Position rollback fermée | ticket=%I64u", ticket);
      else
         PrintFormat("⚠️ Échec rollback ticket=%I64u : %s", ticket, trade.ResultRetcodeDescription());
   }

   bundle.scout_opened    = false;
   bundle.main_opened     = false;
   bundle.recovery_opened = false;
   bundle.recovery_armed  = false;
   return true;
}

bool BuildThreeLegBundleFromSignal(const string rawSignal)
{
   ResetSignalStateForNewSignal();

   g_signal_raw = rawSignal;

   // Coupe-circuit de perte actif : au lieu de rejeter le signal, on laisse
   // le bundle s'ouvrir avec le lot minimum imposé par le broker sur les 3
   // jambes (voir ResolveLegLot) — même logique que le régime OFF : jamais
   // couper complètement, réduire au minimum plutôt que manquer le signal.

   if(!ParseSignalLine(g_signal_raw))
   {
      // Signal structurellement invalide (direction/symbole introuvables =
      // aucune donnée exploitable) : il ne deviendra jamais valide tout seul.
      // Le consommer évite qu'il soit reparsé en boucle à chaque tick/OnTimer
      // (c'était la cause des dizaines de milliers de retries observés en
      // logs pour le même signal invalide).
      ConsumeSignalFile();
      return false;
   }

   if(!ResolveAndSelectSymbol(g_symbol, g_symbol))
   {
      // Symbole introuvable/non activable côté broker : pas de raison que ça change
      // pour ce même signal, on le consomme pour éviter la même boucle infinie.
      ConsumeSignalFile();
      return false;
   }

   // Comble SL/TP1/TP2 manquants (voir FillMissingSignalLevels). Si, malgré
   // ça, aucun SL exploitable n'a pu être établi (ATR indisponible), on
   // rejette proprement : c'est le seul cas résiduel où on ne peut vraiment
   // rien construire.
   FillMissingSignalLevels(g_symbol);
   if(g_stop <= 0.0 || g_tp1 <= 0.0 || g_tp2 <= 0.0)
   {
      PrintFormat("⚠️ Niveaux insuffisants même après comblement (ATR indisponible ?) | TP1=%s TP2=%s SL=%s | Signal: %s",
                  (g_tp1 > 0 ? DoubleToString(g_tp1, _Digits) : "manquant"),
                  (g_tp2 > 0 ? DoubleToString(g_tp2, _Digits) : "manquant"),
                  (g_stop > 0 ? DoubleToString(g_stop, _Digits) : "manquant"),
                  g_signal_raw);
      ConsumeSignalFile();
      return false;
   }

   SignalBundleState bundle;
   bundle.active                 = true;
   bundle.raw_signal             = g_signal_raw;
   bundle.signal_uid             = MakeSignalSignature(g_signal_raw);
   bundle.symbol                 = g_symbol;
   bundle.direction              = g_direction;
   bundle.tp1                    = g_tp1;
   bundle.tp2                    = g_tp2;
   bundle.sl_real                = g_stop;
   bundle.recovery_trigger_price = g_stop;
   bundle.recovery_distance      = 0.0;
   bundle.scout_opened           = false;
   bundle.main_opened            = false;
   bundle.recovery_armed         = false;
   bundle.recovery_opened        = false;
   bundle.main_tp1_done          = false;
   bundle.main_tp2_partial_done  = false;
   bundle.recovery_tp1_done      = false;
   bundle.signal_consumed        = false;
   bundle.created_at             = TimeCurrent();
   bundle.scout_ticket           = 0;
   bundle.main_ticket            = 0;
   bundle.recovery_ticket        = 0;
   bundle.recovery_attempts      = 0;
   bundle.recovery_last_attempt  = 0;

   int open_count = CountOpenTradesForEA(bundle.symbol);
   int requiredImmediateSlots = 2;
   if(MaxOpenTrades > 0 && (open_count + requiredImmediateSlots) > MaxOpenTrades)
   {
      PrintFormat("⚠️ MaxOpenTrades bloque le bundle pour %s | count=%d | requis=%d | max=%d | mode_magic_only=%s",
                  bundle.symbol, open_count, requiredImmediateSlots, MaxOpenTrades,
                  (InpCountOnlyOwnMagic ? "true" : "false"));
      ConsumeSignalFile();
      return false;
   }

   g_bundle = bundle;

   if(!OpenScoutLeg(g_bundle))
   {
      // Echec SCOUT (validation refusée, matrice bloque, SL étendu invalide,
      // rejet broker...) : ce signal ne redeviendra pas valable tout seul
      // pour ce contexte de prix. Sans consommation ici, le fichier reste en
      // place et est retenté à l'identique à chaque tick/OnTimer — boucle
      // infinie observée en logs (DIRECTIONAL_LEVELS_INVALID répété ~1s
      // pendant 7+ minutes) qui, en plus, bloque toute la file d'attente
      // (PopOldestQueuedSignalInto ne dépile que si le mailbox est vide).
      g_last_signal_signature   = g_bundle.signal_uid;
      g_last_consumed_signature = g_bundle.signal_uid;
      ConsumeSignalFile();
      return false;
   }

   if(!OpenMainLeg(g_bundle))
   {
      RollbackBundleEntries(g_bundle, "MAIN_OPEN_FAILED");
      g_last_signal_signature   = g_bundle.signal_uid;
      g_last_consumed_signature = g_bundle.signal_uid;
      ConsumeSignalFile(); // supprime réellement le fichier + marque g_signal_consumed (sinon retraitement en boucle)
      return false;
   }

   ArmRecoveryLeg(g_bundle);

   g_last_signal_signature = g_bundle.signal_uid;
   g_last_consumed_signature = g_bundle.signal_uid;
   g_bundle.signal_consumed = true;

   ConsumeSignalFile();
   PrintFormat("📦 Bundle 3 jambes prêt | uid=%s | symbol=%s | scout=%I64u | main=%I64u | recovery_armed=%s",
               g_bundle.signal_uid, g_bundle.symbol, g_bundle.scout_ticket, g_bundle.main_ticket,
               (g_bundle.recovery_armed ? "true" : "false"));
   return true;
}

void HandleScoutRoleLifecycle(ManagedPosition &pos, const double price)
{
   // SCOUT : pas de clôture partielle (lot conservé en entier), TP broker
   // conservé à TP2, pas de trailing dédié. Seule différence avec avant :
   // dès que TP1 est atteint, le SL se déplace en breakeven+buffer (même
   // mécanisme de protection que MAIN/RECOVERY), sans jamais rien clôturer.
   if(!pos.tp1_done && pos.tp1 > 0.0)
   {
      bool hitTP1 = (IsBuy(pos.direction)  && price >= pos.tp1) ||
                    (IsSell(pos.direction) && price <= pos.tp1);
      if(hitTP1)
      {
         pos.tp1_done = true;
         PrintFormat("🎯 TP1 atteint sur SCOUT (sans clôture partielle) | ticket=%I64u", pos.ticket);
      }
   }

   if(pos.tp1_done && pos.sl_protect_stage < 2)
      TryProtectPositionSL(pos);
}

// MAIN en 3 paliers de clôture partielle (v1.88), chaque % s'appliquant au
// volume INITIAL de la jambe (pos.initial_volume), pas au volume restant :
//   Palier 1 : 1/3 de la distance entrée->TP2 -> 30%, SL inchangé
//   Palier 2 : TP1                            -> 40%, SL -> breakeven
//   Palier 3 : TP2                            -> 20%, SL -> TP1
//   Reliquat (~10%) : trailing MA jusqu'à sa propre clôture
// Chaque palier est indépendant (pas de dépendance stricte à l'ordre des
// niveaux) : si un signal fournit un TP1 très proche de l'entrée (plus
// proche que le 1/3 de TP2), les paliers 1 et 2 peuvent se déclencher dans
// l'ordre inverse sans casser la logique — seul le palier 3 dépend de
// pos.tp1_done (le SL ne peut être avancé vers TP1 que si TP1 est connu/acté).
void HandleMainRoleLifecycle(ManagedPosition &pos, const double price)
{
   double vol = PositionGetDouble(POSITION_VOLUME);
   bool   buy = IsBuy(pos.direction);

   // Palier 1 : 1/3 de la distance entrée -> TP2, 30% du lot initial, pas de déplacement de SL.
   if(!pos.stage1_done && pos.tp2 > 0.0 && pos.entry_price > 0.0)
   {
      double level1 = pos.entry_price + (pos.tp2 - pos.entry_price) / 3.0;
      bool hitStage1 = (buy ? price >= level1 : price <= level1);

      if(hitStage1 && PartialCloseAttemptAllowed(pos.stage1_attempts, pos.stage1_last_attempt))
      {
         double closeLots = ComputeStagedPartialCloseVolume(pos.symbol, pos.initial_volume, InpMainPartialClosePercStage1, vol);
         if(closeLots > 0.0)
         {
            pos.pending_close_reason = "STAGE1_PARTIAL_1_3_TP2";
            if(ClosePartialByTicket(pos.ticket, closeLots))
            {
               pos.stage1_done = true;
               PrintFormat("✅ Palier 1 MAIN (1/3 TP2) effectué | ticket=%I64u | partial=%.2f", pos.ticket, closeLots);
            }
            else
            {
               PrintFormat("⚠️ Échec clôture palier 1 MAIN (1/3 TP2) #%I64u (tentative %d/%d) : %s",
                           pos.ticket, pos.stage1_attempts, InpPartialCloseMaxAttempts, trade.ResultRetcodeDescription());
               if(pos.stage1_attempts >= InpPartialCloseMaxAttempts)
               {
                  pos.pending_close_reason = ""; // abandon : ce partiel n'a jamais eu lieu
                  pos.stage1_done = true;
                  PrintFormat("🛑 Palier 1 MAIN (1/3 TP2) abandonné après %d tentative(s) | ticket=%I64u",
                              pos.stage1_attempts, pos.ticket);
               }
            }
         }
         else
         {
            pos.stage1_done = true;
            PrintFormat("ℹ️ Palier 1 MAIN (1/3 TP2) sans partiel valide (lot trop petit ?) | ticket=%I64u | volume=%.2f", pos.ticket, vol);
         }
      }
   }

   vol = PositionGetDouble(POSITION_VOLUME);

   // Palier 2 : TP1, 40% du lot initial, SL -> breakeven.
   if(!pos.tp1_done && pos.tp1 > 0.0)
   {
      bool hitTP1 = (buy && price >= pos.tp1) || (!buy && price <= pos.tp1);

      if(hitTP1 && PartialCloseAttemptAllowed(pos.tp1_attempts, pos.tp1_last_attempt))
      {
         double closeLots = ComputeStagedPartialCloseVolume(pos.symbol, pos.initial_volume, InpMainPartialClosePercStage2, vol);
         if(closeLots > 0.0)
         {
            pos.pending_close_reason = "TP1_PARTIAL"; // lu par LogClosedTradeToHistoryCsv() sur le deal qui suit
            if(ClosePartialByTicket(pos.ticket, closeLots))
            {
               pos.partial_done       = true;
               pos.tp1_done           = true;
               pos.sl_moved_after_tp1 = true;
               PrintFormat("✅ Palier 2 MAIN (TP1) effectué | ticket=%I64u | partial=%.2f", pos.ticket, closeLots);
            }
            else
            {
               PrintFormat("⚠️ Échec clôture palier 2 MAIN (TP1) #%I64u (tentative %d/%d) : %s",
                           pos.ticket, pos.tp1_attempts, InpPartialCloseMaxAttempts, trade.ResultRetcodeDescription());

               if(pos.tp1_attempts >= InpPartialCloseMaxAttempts)
               {
                  pos.pending_close_reason = ""; // abandon : ce partiel n'a jamais eu lieu, ne pas taguer la clôture suivante
                  pos.tp1_done           = true;
                  pos.sl_moved_after_tp1 = true;
                  PrintFormat("🛑 Palier 2 MAIN (TP1) abandonné après %d tentative(s) | ticket=%I64u",
                              pos.tp1_attempts, pos.ticket);
               }
            }
         }
         else
         {
            pos.tp1_done           = true;
            pos.sl_moved_after_tp1 = true;
            PrintFormat("ℹ️ Palier 2 MAIN (TP1) sans partiel valide | ticket=%I64u | volume=%.2f", pos.ticket, vol);
         }

         if(g_bundle.active && g_bundle.main_ticket == pos.ticket)
            g_bundle.main_tp1_done = pos.tp1_done;
      }
   }

   // Protection du SL vers le breakeven (palier 2) : retentée à chaque tick
   // tant qu'elle n'a pas abouti (même mécanisme 2-paliers que SCOUT/RECOVERY).
   if(pos.tp1_done && pos.sl_protect_stage < 2)
      TryProtectPositionSL(pos);

   vol = PositionGetDouble(POSITION_VOLUME);

   // Palier 3 : TP2, 20% du lot initial, SL -> TP1. Le reliquat (~10%) passe en trailing MA.
   if(pos.tp1_done && !pos.tp2_partial_done && pos.tp2 > 0.0)
   {
      double preTriggerBand = 2.0 * SymbolPointSafe(pos.symbol);
      bool hitTP2 = (buy && price >= (pos.tp2 - preTriggerBand)) ||
                    (!buy && price <= (pos.tp2 + preTriggerBand));

      if(hitTP2 && PartialCloseAttemptAllowed(pos.tp2_attempts, pos.tp2_last_attempt))
      {
         double closeLots = ComputeStagedPartialCloseVolume(pos.symbol, pos.initial_volume, InpMainPartialClosePercStage3, vol);
         bool partialDone = false;
         bool giveUp       = false;

         if(closeLots > 0.0)
         {
            pos.pending_close_reason = "TP2_PARTIAL";
            if(ClosePartialByTicket(pos.ticket, closeLots))
            {
               partialDone = true;
               PrintFormat("✅ Palier 3 MAIN (TP2) effectué | ticket=%I64u | partial=%.2f", pos.ticket, closeLots);
            }
            else
            {
               PrintFormat("⚠️ Échec clôture palier 3 MAIN (TP2) #%I64u (tentative %d/%d) : %s",
                           pos.ticket, pos.tp2_attempts, InpPartialCloseMaxAttempts, trade.ResultRetcodeDescription());
               giveUp = (pos.tp2_attempts >= InpPartialCloseMaxAttempts);
               if(giveUp)
               {
                  pos.pending_close_reason = ""; // abandon : ce partiel n'a jamais eu lieu
                  PrintFormat("🛑 Palier 3 MAIN (TP2) abandonné après %d tentative(s) | ticket=%I64u",
                              pos.tp2_attempts, pos.ticket);
               }
            }
         }
         else
         {
            giveUp = true;
            PrintFormat("ℹ️ Palier 3 MAIN (TP2) sans partiel valide | ticket=%I64u | volume=%.2f", pos.ticket, vol);
         }

         if(partialDone || giveUp)
         {
            pos.tp2_partial_done = true;
            pos.trailing_ma_only = true;

            if(NeutralizeBrokerTPByTicket(pos.ticket))
            {
               pos.broker_tp_cleared = true;
               PrintFormat("🧹 Neutralisation du TP broker après palier 3 MAIN (TP2) | ticket=%I64u", pos.ticket);
            }
            PrintFormat("🏁 MAIN passe en mode runner MA only (reliquat ~10%%) | ticket=%I64u", pos.ticket);

            if(g_bundle.active && g_bundle.main_ticket == pos.ticket)
               g_bundle.main_tp2_partial_done = true;

            if(partialDone)
               pos.partial_done = true;
         }
      }
   }

   // SL -> TP1 dès que le palier 3 est acté (remplace le breakeven du palier
   // 2) : retenté chaque tick jusqu'à succès (respecte la distance minimale
   // broker par rapport au prix courant, quasi toujours triviale ici puisque
   // le prix est déjà proche de TP2, donc loin au-delà de TP1).
   if(pos.tp2_partial_done && !pos.sl_moved_to_tp1)
   {
      if(AttemptAllowed(pos.sl_tp1_attempts, pos.sl_tp1_last_attempt, InpSLProtectMaxAttempts, InpSLProtectCooldownSec))
      {
         if(MoveSLToPriceForTicket(pos.ticket, pos.direction, pos.tp1))
            pos.sl_moved_to_tp1 = true;
      }
   }

   if(pos.trailing_ma_only && InpTrailingMAEnable)
   {
      if(UpdateTrailingStopWithMATicket(pos.ticket, pos.symbol, pos.direction))
         pos.trailing_sl_advanced = true;
   }
}

void HandleRecoveryRoleLifecycle(ManagedPosition &pos, const double price)
{
   double vol = PositionGetDouble(POSITION_VOLUME);

   if(!pos.tp1_done && pos.tp1 > 0.0)
   {
      bool hitTP1 = (IsBuy(pos.direction)  && price >= pos.tp1) ||
                    (IsSell(pos.direction) && price <= pos.tp1);

      if(hitTP1 && PartialCloseAttemptAllowed(pos.tp1_attempts, pos.tp1_last_attempt))
      {
         double closeLots = ComputeSafePartialCloseVolume(pos.symbol, vol, InpRecoveryPartialClosePercTP1);
         bool partialDone = false;
         bool giveUp       = false;

         if(closeLots > 0.0)
         {
            pos.pending_close_reason = "TP1_PARTIAL";
            if(ClosePartialByTicket(pos.ticket, closeLots))
            {
               partialDone      = true;
               pos.partial_done = true;
               pos.tp1_done     = true;
               PrintFormat("✅ TP1 RECOVERY effectué | ticket=%I64u | partial=%.2f", pos.ticket, closeLots);
            }
            else
            {
               PrintFormat("⚠️ Échec clôture partielle TP1 RECOVERY #%I64u (tentative %d/%d) : %s",
                           pos.ticket, pos.tp1_attempts, InpPartialCloseMaxAttempts, trade.ResultRetcodeDescription());

               giveUp = (pos.tp1_attempts >= InpPartialCloseMaxAttempts);
               if(giveUp)
               {
                  pos.pending_close_reason = ""; // abandon : ce partiel n'a jamais eu lieu
                  pos.tp1_done = true;
                  PrintFormat("🛑 Clôture partielle TP1 RECOVERY abandonnée après %d tentative(s) | ticket=%I64u",
                              pos.tp1_attempts, pos.ticket);
               }
            }
         }
         else
         {
            giveUp       = true;
            pos.tp1_done = true;
            PrintFormat("ℹ️ Fallback TP1 RECOVERY sans partiel valide | ticket=%I64u | volume=%.2f", pos.ticket, vol);
         }

         // v1.87 : contrairement à MAIN, RECOVERY ne neutralisait jamais son
         // TP broker après le partiel TP1 — le TP2 était donc presque
         // toujours exécuté par le broker (ordre resting) avant que le check
         // hitTP2 plus bas n'ait la main pour poser pending_close_reason=
         // "TP2_FULL". Résultat observé dans history_pnl.csv : ces clôtures
         // (souvent gagnantes) retombaient sur le fallback générique de
         // ClassifyCloseReason() et s'affichaient en TRAILING_STOP/SL_INITIAL
         // au lieu de TP2_FULL. On neutralise donc le TP broker ici aussi,
         // dès que TP1 est acté (partiel réussi ou abandonné) : seule la
         // logique EA (SL/trailing ou son propre check TP2 plus bas) peut
         // ensuite fermer la position, comme pour MAIN.
         if((partialDone || giveUp) && NeutralizeBrokerTPByTicket(pos.ticket))
            PrintFormat("🧹 Neutralisation du TP broker après TP1 RECOVERY | ticket=%I64u", pos.ticket);

         if(g_bundle.active && g_bundle.recovery_ticket == pos.ticket)
            g_bundle.recovery_tp1_done = pos.tp1_done;
      }
   }

   // Protection du SL (breakeven -> repli distance mini broker -> clôture de
   // secours), retentée chaque tick, avant que le trailing ne prenne le relais.
   if(pos.tp1_done && pos.sl_protect_stage < 2)
      TryProtectPositionSL(pos);

   if(pos.tp1_done && InpTrailingMAEnable)
      UpdateTrailingStopWithMATicket(pos.ticket, pos.symbol, pos.direction);

   if(pos.tp2 > 0.0)
   {
      bool hitTP2 = (IsBuy(pos.direction)  && price >= pos.tp2) ||
                    (IsSell(pos.direction) && price <= pos.tp2);

      if(hitTP2)
      {
         pos.pending_close_reason = "TP2_FULL";
         if(trade.PositionClose(pos.ticket))
         {
            pos.lifecycle_closed = true;
            PrintFormat("✅ RECOVERY clôturée sur TP2 | ticket=%I64u", pos.ticket);
         }
         else
         {
            pos.pending_close_reason = ""; // échec : rien n'a été clôturé, ne pas taguer la clôture suivante
            PrintFormat("⚠️ Échec clôture TP2 RECOVERY #%I64u : %s",
                        pos.ticket, trade.ResultRetcodeDescription());
         }
      }
   }
}

// Scout
bool OpenScoutPosition()
{
   if(!HasValidSignalContext()) return false;
   if(!ResolveAndSelectSymbol(g_symbol, g_symbol)) return false;

   double matrixLot = 0.0;
   string slotLabel = "";
   if(!EvaluateTradeMatrix(g_symbol, g_direction, InpScoutLot, true, matrixLot, slotLabel))
   {
      BlockSignalByMatrix(g_symbol, g_direction, slotLabel, InpScoutLot, matrixLot);
      return false;
   }

   double price = (IsBuy(g_direction) ? GetAsk(g_symbol) : GetBid(g_symbol));
   double dist  = MathAbs(price - g_stop);
   double slx2  = (IsBuy(g_direction) ? price - dist * InpSLx2Factor
                                      : price + dist * InpSLx2Factor);

   trade.SetExpertMagicNumber(InpMagic);
   trade.SetDeviationInPoints(InpSlippage);

   bool res = false;
   if(IsBuy(g_direction))
      res = trade.Buy(matrixLot, g_symbol, price, slx2, g_tp2, "Scout");
   else
      res = trade.Sell(matrixLot, g_symbol, price, slx2, g_tp2, "Scout");

   if(!res)
   {
      PrintFormat("❌ Scout OrderSend échec: %s", trade.ResultRetcodeDescription());
      return false;
   }

   ulong ticket = FindLatestPositionTicket(g_symbol, g_direction);
   if(ticket == 0) ticket = trade.ResultOrder();

   RegisterManagedPosition(ticket, g_symbol, g_direction, price, slx2, g_tp1, g_tp2, g_stop, ROLE_SCOUT, matrixLot);

   PrintFormat("🟢 Scout ouvert %s %s lot=%.2f slot=%s ticket=%I64u", g_direction, g_symbol, matrixLot, slotLabel, ticket);
   return true;
}

// OpenPosition (logique conservée)
bool OpenPosition()
{
   if(!ResolveAndSelectSymbol(g_symbol, g_symbol))
      return false;

   if(g_opening_in_progress)
   {
      PrintFormat("⚠️ OpenPosition déjà en cours pour %s — skipping", g_symbol);
      return false;
   }

   int open_count = CountOpenTrades(g_symbol);
   if(open_count >= MaxOpenTrades)
   {
      PrintFormat("⚠️ Nombre maximum de trades (%d) atteint pour %s (actuels=%d). Signal archivé et ignoré.",
                  MaxOpenTrades, g_symbol, open_count);
      ConsumeSignalFile();
      return false;
   }

   g_opening_in_progress = true;

   double matrixLot = 0.0;
   string slotLabel = "";
   if(!EvaluateTradeMatrix(g_symbol, g_direction, InpLot, false, matrixLot, slotLabel))
   {
      BlockSignalByMatrix(g_symbol, g_direction, slotLabel, InpLot, matrixLot);
      g_opening_in_progress = false;
      return false;
   }

   trade.SetExpertMagicNumber(InpMagic);
   trade.SetDeviationInPoints(InpSlippage);

   double price = 0.0, sl = g_stop, tp = g_tp2;
   bool buy = IsBuy(g_direction);

   price = (buy ? GetAsk(g_symbol) : GetBid(g_symbol));

   if(buy)
   {
      if(sl >= price || (tp > 0 && tp <= price))
      {
         PrintFormat("⚠️ SL/TP incohérents pour BUY: price=%.5f SL=%.5f TP=%.5f", price, sl, tp);
         ConsumeSignalFile();
         g_opening_in_progress = false;
         return false;
      }
   }
   else
   {
      if(sl <= price || (tp > 0 && tp >= price))
      {
         PrintFormat("⚠️ SL/TP incohérents pour SELL: price=%.5f SL=%.5f TP=%.5f", price, sl, tp);
         ConsumeSignalFile();
         g_opening_in_progress = false;
         return false;
      }
   }

   int stops_level = SymbolStopsLevelSafe(g_symbol);
   double point    = SymbolPointSafe(g_symbol);
   double min_dist = stops_level * point;

   if(MathAbs(price - sl) < min_dist || (tp > 0 && MathAbs(tp - price) < min_dist))
   {
      PrintFormat("⚠️ SL/TP trop proches du prix pour %s. min_dist=%.8f price=%.5f SL=%.5f TP=%.5f",
                  g_symbol, min_dist, price, sl, tp);
      ConsumeSignalFile();
      g_opening_in_progress = false;
      return false;
   }

   bool res = false;
   if(buy)
      res = trade.Buy(matrixLot, g_symbol, price, sl, tp, "EA BC partial TP");
   else
      res = trade.Sell(matrixLot, g_symbol, price, sl, tp, "EA BC partial TP");

   if(!res)
   {
      PrintFormat("❌ OrderSend échec: %s", trade.ResultRetcodeDescription());
      ConsumeSignalFile();
      g_opening_in_progress = false;
      return false;
   }

   g_ticket      = (long)trade.ResultOrder();
   g_entry_price = price; // conservé

   ulong openTicket = FindLatestPositionTicket(g_symbol, g_direction);
   if(openTicket == 0) openTicket = trade.ResultOrder();

   RegisterManagedPosition(openTicket, g_symbol, g_direction, g_entry_price, g_stop, g_tp1, g_tp2, g_stop, ROLE_UNKNOWN, matrixLot);

   PrintFormat("✅ Position ouverte #%d %s %s lot=%.2f slot=%s SL=%s TP2=%s",
               g_ticket, g_direction, g_symbol, matrixLot, slotLabel,
               (g_stop > 0 ? DoubleToString(g_stop, _Digits) : "-"),
               (g_tp2  > 0 ? DoubleToString(g_tp2,  _Digits) : "-"));

   ConsumeSignalFile();
   g_opening_in_progress = false;
   return true;
}

void OpenPositionA()
{
   if(g_positionA_opened) return;
   if(!HasValidSignalContext()) return;

   if(OpenPosition())
   {
      g_positionA_opened = true;
      g_positions[ArraySize(g_positions) - 1].role = ROLE_MAIN;
      Print("🟡 Position A ouverte");
   }
}

void OpenPositionB()
{
   if(g_positionB_opened) return;
   if(!HasValidSignalContext()) return;

   if(OpenPosition())
   {
      g_positionB_opened = true;
      g_positions[ArraySize(g_positions) - 1].role = ROLE_RECOVERY;
      Print("🔵 Position B ouverte");
   }
}

//=========================
//== SL BREAKEVEN+        ==
//=========================
// Retourne true si le SL a effectivement été déplacé au breakeven+buffer,
// false s'il faut retenter (distance mini broker non respectée à cet
// instant, ou échec de PositionModify).
bool MoveSLToMinGainForTicket(ulong ticket, string direction, double entry_price)
{
   if(!PositionSelectByTicket(ticket)) return false;

   string sym   = PositionGetString(POSITION_SYMBOL);
   double breakeven_offset = (double)InpMinGainPts * SymbolPointSafe(sym);
   double newSL = (IsBuy(direction) ? entry_price + breakeven_offset
                                   : entry_price - breakeven_offset);

   double curTP = PositionGetDouble(POSITION_TP);

   double point    = SymbolPointSafe(sym);
   int stops_level = SymbolStopsLevelSafe(sym);
   double min_dist = stops_level * point;

   double price = (IsBuy(direction) ? GetBid(sym) : GetAsk(sym));

   if((IsBuy(direction)  && newSL <= price - min_dist) ||
      (IsSell(direction) && newSL >= price + min_dist))
   {
      if(!trade.PositionModify(ticket, newSL, curTP))
      {
         PrintFormat("⚠️ Échec Move SL pour position #%d : %s", ticket, trade.ResultRetcodeDescription());
         return false;
      }
      PrintFormat("🔒 Position #%d SL déplacé pour gain min", ticket);
      return true;
   }
   return false; // distance mini broker non respectée pour l'instant : à retenter
}

// Palier de repli : au lieu du breakeven+buffer, replie le SL sur la
// distance minimale strictement imposée par le broker (protection moindre
// mais mieux que rien). Retourne true si le déplacement a réussi.
bool MoveSLToBrokerMinDistance(const ulong ticket, const string direction)
{
   if(!PositionSelectByTicket(ticket)) return false;

   string sym      = PositionGetString(POSITION_SYMBOL);
   double point    = SymbolPointSafe(sym);
   int stops_level = SymbolStopsLevelSafe(sym);
   double min_dist = MathMax((double)stops_level * point, point);

   double curTP = PositionGetDouble(POSITION_TP);
   double price = (IsBuy(direction) ? GetBid(sym) : GetAsk(sym));
   double newSL = NormalizePriceForSymbol(sym, IsBuy(direction) ? price - min_dist : price + min_dist);

   if(!trade.PositionModify(ticket, newSL, curTP))
   {
      PrintFormat("⚠️ Échec repli SL (distance mini broker) #%I64u : %s", ticket, trade.ResultRetcodeDescription());
      return false;
   }
   PrintFormat("🔒 Position #%I64u SL replié à la distance minimale broker (%.5f)", ticket, newSL);
   return true;
}

// Déplace le SL vers un prix cible arbitraire (utilisé par le palier 3 MAIN :
// SL -> TP1 une fois TP2 atteint). Ne recule jamais le SL par rapport à sa
// position actuelle (protection déjà acquise au palier précédent), et
// respecte la distance minimale imposée par le broker par rapport au prix
// courant — sinon la tentative est simplement différée (retentée par
// l'appelant au tick suivant).
bool MoveSLToPriceForTicket(const ulong ticket, const string direction, const double targetPrice)
{
   if(targetPrice <= 0.0) return false;
   if(!PositionSelectByTicket(ticket)) return false;

   string sym   = PositionGetString(POSITION_SYMBOL);
   double curTP = PositionGetDouble(POSITION_TP);
   double curSL = PositionGetDouble(POSITION_SL);
   double newSL = NormalizePriceForSymbol(sym, targetPrice);

   if(IsBuy(direction)  && newSL <= curSL + EPS) return false;
   if(IsSell(direction) && newSL >= curSL - EPS) return false;

   double point    = SymbolPointSafe(sym);
   int stops_level = SymbolStopsLevelSafe(sym);
   double min_dist = (double)stops_level * point;
   double price    = (IsBuy(direction) ? GetBid(sym) : GetAsk(sym));

   if((IsBuy(direction)  && newSL > price - min_dist) ||
      (IsSell(direction) && newSL < price + min_dist))
      return false; // trop proche du prix courant pour l'instant : à retenter

   if(!trade.PositionModify(ticket, newSL, curTP))
   {
      PrintFormat("⚠️ Échec déplacement SL vers TP1 #%I64u : %s", ticket, trade.ResultRetcodeDescription());
      return false;
   }
   PrintFormat("🔒 Position #%I64u SL déplacé vers TP1 (%.5f)", ticket, newSL);
   return true;
}

// Orchestre la protection du SL une fois TP1 atteint, en 2 paliers :
// 0) breakeven+buffer (InpSLProtectMaxAttempts tentatives, cooldown
//    InpSLProtectCooldownSec) ; si épuisé sans succès ->
// 1) distance minimale imposée par le broker (même quota) ; si épuisé
//    sans succès -> la position est clôturée plutôt que laissée sans
//    aucune protection de SL.
void TryProtectPositionSL(ManagedPosition &pos)
{
   if(pos.sl_protect_stage >= 2)
      return;

   if(!AttemptAllowed(pos.sl_protect_attempts, pos.sl_protect_last_attempt, InpSLProtectMaxAttempts, InpSLProtectCooldownSec))
      return;

   bool moved = (pos.sl_protect_stage == 0)
                ? MoveSLToMinGainForTicket(pos.ticket, pos.direction, pos.entry_price)
                : MoveSLToBrokerMinDistance(pos.ticket, pos.direction);

   if(moved)
   {
      pos.sl_protect_stage = 2;
      return;
   }

   if(pos.sl_protect_attempts < InpSLProtectMaxAttempts)
      return;

   if(pos.sl_protect_stage == 0)
   {
      PrintFormat("🔁 Protection SL : palier breakeven épuisé après %d tentative(s), repli distance mini broker | ticket=%I64u",
                  pos.sl_protect_attempts, pos.ticket);
      pos.sl_protect_stage        = 1;
      pos.sl_protect_attempts     = 0;
      pos.sl_protect_last_attempt = 0;
   }
   else
   {
      pos.sl_protect_stage = 2;
      pos.pending_close_reason = "SL_PROTECT_FORCED_CLOSE"; // v1.87 : raison dédiée au lieu du fallback générique par rôle
      if(trade.PositionClose(pos.ticket))
         PrintFormat("🛑 Position #%I64u clôturée : SL impossible à protéger après échec des 2 paliers", pos.ticket);
      else
      {
         pos.pending_close_reason = ""; // échec : rien n'a été clôturé, ne pas taguer la clôture suivante
         PrintFormat("⚠️ Échec de la clôture de secours #%I64u : %s", pos.ticket, trade.ResultRetcodeDescription());
      }
   }
}

//=========================
//== TRAILING MA (TICKET)  ==
//=========================
// Retourne true si le SL a effectivement été avancé (modify réussi) — utilisé
// par MAIN pour distinguer, dans ClassifyCloseReason, une clôture réellement
// rattrapée par le trailing (TRAILING_STOP) d'une clôture sur le SL encore
// pinné à TP1 par le palier 3 (SL_AT_TP1).
bool UpdateTrailingStopWithMATicket(ulong ticket, string symbol, string direction)
{
   if(!InpTrailingMAEnable) return false;
   if(!PositionSelectByTicket(ticket)) return false;

   double ma = 0.0;
   if(!GetMAValue(symbol, ma)) return false;

   double point          = SymbolPointSafe(symbol);
   double desired_offset = (double)InpTrailingMADistancePts * point;

   double price = (IsBuy(direction) ? GetBid(symbol) : GetAsk(symbol));
   double curTP = PositionGetDouble(POSITION_TP);
   double curSL = PositionGetDouble(POSITION_SL);

   int stops_level = SymbolStopsLevelSafe(symbol);
   double min_dist = stops_level * point;

   if(IsBuy(direction))
   {
      double newSL = ma - desired_offset;
      if(newSL > curSL + EPS && newSL <= price - min_dist)
      {
         if(!trade.PositionModify(ticket, newSL, curTP))
         {
            PrintFormat("⚠️ TrailingMA BUY échec #%d: %s", ticket, trade.ResultRetcodeDescription());
            return false;
         }
         return true;
      }
   }
   else
   {
      double newSL = ma + desired_offset;
      if(newSL < curSL - EPS && newSL >= price + min_dist)
      {
         if(!trade.PositionModify(ticket, newSL, curTP))
         {
            PrintFormat("⚠️ TrailingMA SELL échec #%d: %s", ticket, trade.ResultRetcodeDescription());
            return false;
         }
         return true;
      }
   }
   return false;
}

//=========================
//== ENGINE FGSR20         ==
//=========================
void FGSR20Engine()
{
   if(InpEnableThreeLegEntry && InpDisableLegacyFGSROpening)
      return;

   if(g_signal_consumed) return;
   if(!HasValidSignalContext()) return;

   if(!g_positionA_opened && !g_positionB_opened)
      OpenScoutPosition();

   if(g_sl_zone_touched && !g_positionB_opened)
      OpenPositionB();

   if(g_sl_zone_touched && !g_positionA_opened)
      OpenPositionA();
}

//=========================
//== GESTION POSITIONS     ==
//=========================
// v1.90 : ArrayRemove(array, start) SANS 3e argument utilise count=WHOLE_ARRAY
// par défaut (doc MQL5) : ça supprime tout de "start" jusqu'à la fin du
// tableau, pas seulement l'élément à "start". Comme la boucle ci-dessous va
// du plus récent (index le plus haut) vers le plus ancien, dès qu'UNE
// position qui n'est pas la dernière du tableau se clôturait, TOUTES les
// positions enregistrées après elle (donc toujours ouvertes, en cours de
// gestion) étaient silencieusement retirées de g_positions[] — plus aucune
// clôture partielle, protection SL ou trailing MA n'était plus appliquée
// dessus, et leur clôture finale s'enregistrait en role=UNKNOWN dans
// history_pnl.csv. C'est la cause principale du ~60% de lignes UNKNOWN
// observé sur l'historique complet (07-03 au 08-09), bien plus large que le
// cas de perte de tracking au redémarrage déjà corrigé en v1.83. Corrigé en
// passant count=1 explicitement (ici et dans IsRegimeWipeoutBlocked()).
void ManageOpenPositions()
{
   for(int i = ArraySize(g_positions) - 1; i >= 0; i--)
   {
      ManagedPosition pos = g_positions[i];

      if(!PositionSelectByTicket(pos.ticket))
      {
         ArrayRemove(g_positions, i, 1);
         continue;
      }

      double bid   = GetBid(pos.symbol);
      double ask   = GetAsk(pos.symbol);
      double price = (IsBuy(pos.direction) ? bid : ask);

      if(pos.role == ROLE_MAIN)
         HandleMainRoleLifecycle(pos, price);
      else if(pos.role == ROLE_RECOVERY)
         HandleRecoveryRoleLifecycle(pos, price);
      else
         HandleScoutRoleLifecycle(pos, price);

      g_positions[i] = pos;
   }
}

//=========================
//== EVENEMENTS MT5        ==
//=========================
// Reconstruit g_positions[] à partir des positions déjà ouvertes au démarrage
// (redémarrage EA en cours de session, terminal relancé, etc.). Sans ça,
// toute position ouverte avant le redémarrage perd son rôle SCOUT/MAIN/
// RECOVERY : ses clôtures sont journalisées en role=UNKNOWN dans le CSV
// d'historique. Mesuré sur données réelles : 57 à 60% des clôtures UNKNOWN
// sur la semaine du 07-03 au 07-07, corrélé au nombre de redémarrages EA.
// Le commentaire posé à l'ouverture ("ThreeLeg Scout/Main/Recovery"),
// conservé par le broker, permet de retrouver le rôle. tp1/tp2/stop sont
// reconstruits au mieux à partir de POSITION_SL/POSITION_TP courants
// (imprécis si un TP1 partiel a déjà eu lieu avant le redémarrage, mais
// suffisant pour restaurer l'attribution de rôle et laisser TryProtectPositionSL
// reprendre la protection SL sans risque : elle ne fait que resserrer un SL,
// jamais le reculer).
void RestoreManagedPositionsFromBroker()
{
   int restored = 0;
   int total = PositionsTotal();
   for(int i = 0; i < total; i++)
   {
      ulong ticket = PositionGetTicket(i);
      if(ticket == 0 || !PositionSelectByTicket(ticket))
         continue;

      long magic = PositionGetInteger(POSITION_MAGIC);
      if((ulong)magic != InpMagic)
         continue;

      if(FindManagedPositionIndexByTicket(ticket) >= 0)
         continue;

      string comment = PositionGetString(POSITION_COMMENT);
      PositionRole role = ROLE_UNKNOWN;
      if(StringFind(comment, "Scout") >= 0)
         role = ROLE_SCOUT;
      else if(StringFind(comment, "Main") >= 0)
         role = ROLE_MAIN;
      else if(StringFind(comment, "Recovery") >= 0)
         role = ROLE_RECOVERY;

      if(role == ROLE_UNKNOWN)
         continue; // commentaire non reconnu (position hors ThreeLeg) : on ne devine pas

      string symbol     = PositionGetString(POSITION_SYMBOL);
      long   posType    = PositionGetInteger(POSITION_TYPE);
      string direction  = (posType == POSITION_TYPE_BUY ? "BUY" : "SELL");
      double entryPrice = PositionGetDouble(POSITION_PRICE_OPEN);
      double sl         = PositionGetDouble(POSITION_SL);
      double tp         = PositionGetDouble(POSITION_TP);
      double curVolume  = PositionGetDouble(POSITION_VOLUME); // best effort : le volume initial exact n'est plus connu après redémarrage

      RegisterManagedPosition(ticket, symbol, direction, entryPrice, sl, tp, tp, sl, role, curVolume);

      restored++;
      PrintFormat("♻️ Position restaurée après redémarrage | ticket=%I64u | role=%s | %s %s | SL=%.5f TP=%.5f",
                  ticket, RoleToString(role), direction, symbol, sl, tp);
   }

   if(restored > 0)
      PrintFormat("♻️ %d position(s) réattachée(s) au tracking interne au démarrage", restored);
}

int OnInit()
{
   PrintFormat("🚀 EA démarré. Lecture du fichier: %s", InpSignalFileName);
   RestoreManagedPositionsFromBroker();
   if(InpUseTradeMatrixFilter)
      PrintFormat("🧭 Catégorisation par régime active | filtre symboles=%s | top=%s(%.2f) | medium=%s(%.2f) | weak=%s(%.2f) | other=%s(%.2f) | off_lot=%.2f | scout_tiered=%s | regime=%s(N=%d,min=%d) | wipeout_block=%s(cooldown=%dmin)",
                  (InpEnableSymbolFilter ? "ON" : "OFF"),
                  (InpAllowTopSlots ? "ON" : "OFF"), InpTopLot,
                  (InpAllowMediumSlots ? "ON" : "OFF"), InpMediumLot,
                  (InpAllowWeakSlots ? "ON" : "OFF"), InpWeakLot,
                  (InpAllowOtherSlots ? "ON" : "OFF"), InpOtherLot,
                  InpRegimeOffLot,
                  (InpApplyTieredLotsToScout ? "ON" : "OFF"),
                  (InpUseRegimeDetector ? "ON" : "OFF"), InpRegimeRecentTrades, InpRegimeMinClosedTrades,
                  (InpRegimeBlockFullWipeout ? "ON" : "OFF"), InpRegimeWipeoutCooldownMin);
   PrintFormat("🧩 ThreeLegEntry=%s | LegacyFGSRDisabled=%s | CountOnlyOwnMagic=%s | MainMatrix=%s | ScoutMatrix=%s | RecoveryMatrix=%s",
               (InpEnableThreeLegEntry ? "ON" : "OFF"),
               (InpDisableLegacyFGSROpening ? "ON" : "OFF"),
               (InpCountOnlyOwnMagic ? "ON" : "OFF"),
               (InpUseMatrixLotForMain ? "ON" : "OFF"),
               (InpUseMatrixLotForScout ? "ON" : "OFF"),
               (InpUseMatrixLotForRecovery ? "ON" : "OFF"));
   PrintFormat("🛡️ Coupe-circuit perte | daily=%s(%.1f%%) | weekly=%s(%.1f%%) | magic_only=%s || 📈 Sizing volatilité=%s | ATR(%d) TF=%d | lookback=%d | facteur=[%.2f;%.2f]",
               (InpUseDailyLossLimit ? "ON" : "OFF"), InpDailyLossLimitPct,
               (InpUseWeeklyLossLimit ? "ON" : "OFF"), InpWeeklyLossLimitPct,
               (InpLossLimitMagicOnly ? "ON" : "OFF"),
               (InpUseVolatilitySizing ? "ON" : "OFF"), InpVolSizingATRPeriod, (int)InpVolSizingTimeframe,
               InpVolSizingLookbackBars, InpVolSizingMinFactor, InpVolSizingMaxFactor);
   PrintFormat("🧾 Historique P&L CSV=%s | fichier=%s", (InpLogClosedTradesToCsv ? "ON" : "OFF"), InpHistoryPnLFile);
   PrintFormat("📬 File d'attente signaux=%s | dossier=%s", (InpUseSignalQueue ? "ON" : "OFF"), InpSignalQueueDir);
   EventSetTimer(MathMax(1, InpTimerSeconds));
   return INIT_SUCCEEDED;
}

void OnDeinit(const int reason)
{
   EventKillTimer();
   ReleaseMAHandles();
   ReleaseATRHandles();
}

// Déclenché par le terminal à chaque transaction de trading. On ne s'intéresse
// qu'aux deals de SORTIE (clôture totale ou partielle) de cet EA : chacun est
// immédiatement journalisé dans le CSV d'historique P&L (temps réel, pas
// besoin d'export programmé séparé).
void OnTradeTransaction(const MqlTradeTransaction &trans,
                        const MqlTradeRequest &request,
                        const MqlTradeResult &result)
{
   if(trans.type != TRADE_TRANSACTION_DEAL_ADD)
      return;

   if(!HistoryDealSelect(trans.deal))
      return;

   // v1.91 : ne filtre plus par magic ici — les clôtures d'ordres placés
   // manuellement (ou par un autre EA) sont désormais aussi journalisées
   // dans history_pnl.csv, taguées role=MANUAL par LogClosedTradeToHistoryCsv()
   // pour rester clairement distinguables des jambes SCOUT/MAIN/RECOVERY de
   // cet EA (voir cette fonction pour le détail du tag).

   long entry_type = HistoryDealGetInteger(trans.deal, DEAL_ENTRY);
   if(entry_type != DEAL_ENTRY_OUT && entry_type != DEAL_ENTRY_OUT_BY && entry_type != DEAL_ENTRY_INOUT)
      return;

   LogClosedTradeToHistoryCsv(trans.deal);
}

void ProcessSignalFileIfAny()
{
   if(g_signal_processing_lock)
      return;

   string content = "";
   ReadFileToString(InpSignalFileName, content); // absent/illisible -> content reste ""
   content = Trim(content);

   if(StringLen(content) == 0)
   {
      // signal.txt vide/absent : rien n'est en cours (déjà consommé, ou
      // jamais reçu). On dépile le plus ancien fichier de la file d'attente
      // s'il y en a un, pour respecter l'ordre d'arrivée exact.
      if(!InpUseSignalQueue || !PopOldestQueuedSignalInto(InpSignalFileName))
         return;

      ReadFileToString(InpSignalFileName, content);
      content = Trim(content);
      if(StringLen(content) == 0)
         return;
   }

   string signature = MakeSignalSignature(content);
   if(StringLen(signature) == 0)
      return;

   // Anti-doublon : un signal déjà consommé (bundle ouvert/rejeté) dont le
   // contenu réapparaît à l'identique quelques secondes plus tard est très
   // probablement une resoumission (même alerte relayée deux fois côté bot)
   // plutôt qu'une nouvelle occurrence légitime des mêmes niveaux. Sans ce
   // garde-fou, le doublon rouvre un second bundle complet et double
   // l'exposition — observé en pratique (Crash 600 Index, 2 bundles ouverts
   // à 2ms d'intervalle le 07-09). On ne touche ce cas QUE si le signal
   // précédent a déjà été pleinement consommé (g_signal_consumed) : un
   // signal encore actif (RECOVERY armée, etc.) doit continuer normalement.
   if(g_signal_consumed
      && signature == g_last_signal_signature
      && g_last_new_signal_at != 0
      && (TimeCurrent() - g_last_new_signal_at) < InpDuplicateSignalGuardSec)
   {
      PrintFormat("⏭️ Signal doublon ignoré (identique il y a <%ds) : %s", InpDuplicateSignalGuardSec, signature);
      ConsumeSignalFile();
      return;
   }

   g_signal_processing_lock = true;

   if(signature != g_last_signal_signature || g_signal_consumed)
   {
      ResetSignalStateForNewSignal();
      g_signal_raw = content;
      g_last_signal_signature = signature;
      g_last_new_signal_at    = TimeCurrent();
      PrintFormat("📨 Nouveau signal détecté | signature=%s", signature);
   }
   else
   {
      g_signal_raw = content;
   }

   bool earlyExit = false;

   if(InpEnableThreeLegEntry)
   {
      // BuildThreeLegBundleFromSignal fait son propre parse + resolve en interne
      bool opened = BuildThreeLegBundleFromSignal(g_signal_raw);
      if(!opened)
         PrintFormat("❌ Impossible d'ouvrir la séquence pour: %s", g_signal_raw);
      if(g_signal_consumed)
         g_last_consumed_signature = signature;
   }
   else
   {
      // Mode legacy : parse + resolve nécessaires avant OpenPosition
      if(!ParseSignalLine(g_signal_raw))
      {
         PrintFormat("⚠️ Signal invalide: %s", g_signal_raw);
         ConsumeSignalFile();
         g_last_consumed_signature = signature;
         earlyExit = true;
      }

      if(!earlyExit && !ResolveAndSelectSymbol(g_symbol, g_symbol))
      {
         PrintFormat("❌ Symbole introuvable pour signal: %s", g_signal_raw);
         ConsumeSignalFile();
         g_last_consumed_signature = signature;
         earlyExit = true;
      }

      if(!earlyExit)
      {
         bool opened = OpenPosition();
         if(!opened)
            PrintFormat("❌ Impossible d'ouvrir la séquence pour: %s", g_symbol);
         if(g_signal_consumed)
            g_last_consumed_signature = signature;
      }
   }

   g_signal_processing_lock = false;
}


void OnTimer()
{
   // Recalculé ici uniquement (cadence InpTimerSeconds) plutôt qu'à chaque
   // OnTick : suffisant pour un coupe-circuit de perte, et évite de
   // relire l'historique des deals plusieurs fois par seconde.
   UpdateTradingHaltState();
   CheckAndTriggerRecoveryLeg();
   ManageOpenPositions();
   ProcessSignalFileIfAny();
}

void OnTick()
{
   if(HasValidSignalContext())
   {
      double price  = (IsBuy(g_direction) ? GetBid(g_symbol) : GetAsk(g_symbol));
      double buffer = InpSLZoneBufferPts * SymbolPointSafe(g_symbol);

      if(!g_sl_zone_touched && MathAbs(price - g_stop) <= buffer)
      {
         g_sl_zone_touched = true;
         Print("🔥 SL zone touchée");
      }
   }

   CheckAndTriggerRecoveryLeg();
   FGSR20Engine();
   ManageOpenPositions();
   ProcessSignalFileIfAny();
}
//+------------------------------------------------------------------+
