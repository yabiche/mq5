import re
import os
import time
import asyncio
import socket
import logging
from logging.handlers import TimedRotatingFileHandler
from telethon import TelegramClient, events
from telethon.errors import AuthKeyDuplicatedError
from datetime import datetime
from playsound import playsound  # pip install playsound==1.2.2

# =====================================================================
# Fusion de signal_BC.py / signal_BC1.py / signal_BC2.py / signal_PG.py
#
# Les 4 scripts d'origine tournaient en 4 process Telethon séparés :
#   - BC / BC1 / BC2 écoutaient chacun un groupe Boom/Crash et écrivaient
#     tous les 3 dans le signal.txt du terminal Boom/Crash.
#   - PG écoutait le groupe PainX/GainX et écrivait dans le signal.txt
#     d'un AUTRE terminal MT5 (dossier Terminal\ différent), sans verrou
#     ni écriture atomique (open(...,"w") direct).
#
# Deux signaux reçus à quelques centaines de ms d'écart (même groupe ou
# groupes différents visant le même signal.txt) pouvaient s'écraser
# silencieusement : dernier écrivain gagne, rien n'est loggé côté perdant.
# Confirmé sur données réelles : 4 signaux perdus sur la semaine du
# 07-03 au 07-07 côté PG, tous lors de rafales multi-signaux dans la
# même seconde.
#
# Ici, un seul TelegramClient s'abonne aux 4 groupes. Chaque groupe est
# routé vers le dossier de SON terminal (les chemins Boom/Crash et
# PainX/GainX restent différents), et un seul asyncio.Lock sérialise
# toutes les écritures avec remplacement atomique (tmp + os.replace) pour
# qu'aucun lecteur EA ne voie jamais un fichier tronqué en cours d'écriture.
#
# File d'attente (résout la limite qui subsistait jusqu'ici) : au lieu
# d'écraser un signal.txt partagé, chaque signal est écrit dans SON PROPRE
# fichier horodaté sous <terminal>\signal_queue\. Même si 2+ signaux
# distincts arrivent dans la même seconde pour le même terminal (observé :
# 4 signaux dans la même seconde le 07-05), chacun obtient son fichier —
# plus aucune perte par écrasement. Côté EA (BCPG1.7_v5.mq5 v1.84+),
# ProcessSignalFileIfAny() dépile le plus ancien fichier de la file vers
# signal.txt dès que celui-ci est vide, dans l'ordre exact d'arrivée.
#
# v1.92 (module de confluence côté EA, BCPG1.7_v5.mq5 v1.92+) : chaque
# signal porte en plus "|TF=<timeframe>|SRC=<groupe>" (TF omis s'il n'est
# pas détecté dans le message), ex. :
#   Buy|Boom 1000 Index|TP1=10371|TP2=10400|SL=10340|TF=M5|SRC=BC
# Côté EA, ces 2 clés sont seulement lues pour archives\confluence_log.csv :
# elles ne contiennent ni "TP" ni "SL" (aucun impact sur le parsing des
# niveaux) et sont retirées de la signature anti-doublon (un même signal
# relayé par 2 groupes reste reconnu comme doublon, comme avant).
# DÉPLOIEMENT : mettre à jour l'EA AVANT ce script (un EA v1.91 lirait le
# nouveau format sans erreur, mais son anti-doublon verrait SRC différent).
#
# Identifiants Telegram : lus dans les variables d'environnement
# TG_API_ID / TG_API_HASH (plus jamais en clair dans le code), par ex. :
#   setx TG_API_ID "123456"
#   setx TG_API_HASH "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"
# (rouvrir la console après setx pour que les variables soient visibles).
# =====================================================================

# =============================
# CONFIGURATION
# =============================
def _require_env(name):
    value = os.environ.get(name, "").strip()
    if not value:
        raise SystemExit(
            f"❌ Variable d'environnement {name} absente : définis TG_API_ID et "
            f"TG_API_HASH (voir l'en-tête de ce script) puis relance."
        )
    return value

try:
    api_id = int(_require_env("TG_API_ID"))
except ValueError:
    raise SystemExit("❌ TG_API_ID doit être un entier (identifiant d'application Telegram).")
api_hash = _require_env("TG_API_HASH")
session_name = 'signal_all_merged'

alert_sound_path = r"C:\copy\pomo-stop.mp3"  # Mets un fichier son ici
admin_user_id = 2076908442  # Ton ID Telegram perso pour recevoir l'alerte

# Dossier "Files" de chaque terminal MT5 concerné. Boom/Crash et PainX/
# GainX tournent sur deux instances de terminal différentes sur la même
# machine (VPS) : chaque groupe doit écrire dans le dossier de SON
# terminal, jamais dans celui de l'autre.
BC_BASE_PATH = r"C:\Users\SVR-VPS\AppData\Roaming\MetaQuotes\Terminal\BCEF3407BBF131B442A8FC1AD8407C61\MQL5\Files"
PG_BASE_PATH = r"C:\Users\SVR-VPS\AppData\Roaming\MetaQuotes\Terminal\CF89AB30ACB6DA0DBA14DA647C3517F8\MQL5\Files"

# Groupes surveillés -> (label, dossier terminal cible)
SOURCE_GROUPS = {
    -1001370693955: ("BC",  BC_BASE_PATH),
    -1001227400722: ("BC1", BC_BASE_PATH),
    -1001388765421: ("BC2", BC_BASE_PATH),
    -1002489845991: ("PG",  PG_BASE_PATH),
}

# =============================
# CONFIGURATION LOGS
# (on garde les deux fichiers de logs historiques, un par terminal, pour
# ne pas casser les habitudes de récupération : logs_BC_merged.txt pour
# le suivi Boom/Crash, logs.txt pour le suivi PainX/GainX. Chaque
# évènement est écrit dans les deux car un seul process gère tout.)
# =============================
def make_logger(name, base_path, filename):
    logs_dir = os.path.join(base_path, "logs")
    if not os.path.exists(logs_dir):
        os.makedirs(logs_dir)

    log_file = os.path.join(logs_dir, filename)

    logger = logging.getLogger(name)
    logger.setLevel(logging.INFO)
    logger.propagate = False

    file_handler = TimedRotatingFileHandler(
        log_file, when="midnight", interval=1, backupCount=7, encoding="utf-8"
    )
    file_handler.suffix = "%Y-%m-%d"

    formatter = logging.Formatter("[%(asctime)s] %(message)s", "%Y-%m-%d %H:%M:%S")
    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)

    return logger

console_handler = logging.StreamHandler()
console_handler.setLevel(logging.INFO)
console_handler.setFormatter(logging.Formatter("[%(asctime)s] %(message)s", "%Y-%m-%d %H:%M:%S"))
logging.getLogger().addHandler(console_handler)

bc_logger = make_logger("BCLogger", BC_BASE_PATH, "logs_BC_merged.txt")
pg_logger = make_logger("PGLogger", PG_BASE_PATH, "logs.txt")

def log(msg):
    """Log dans les deux fichiers (console + logs_BC_merged.txt + logs.txt)
    pour préserver les deux emplacements que tu récupères habituellement."""
    console_handler.emit(logging.LogRecord("root", logging.INFO, "", 0, msg, None, None))
    bc_logger.info(msg)
    pg_logger.info(msg)

# =============================
# TESTE LA CONNEXION INTERNET
# =============================
async def wait_for_network(host="8.8.8.8", port=53, timeout=3):
    """
    Attend indéfiniment que la connexion réseau soit disponible en testant
    la connexion au DNS Google (8.8.8.8).
    """
    while True:
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(timeout)
            sock.connect((host, port))
            sock.close()
            log("✅ Réseau disponible, démarrage du bot...")
            return
        except Exception:
            log("⚠️ Réseau indisponible, nouvelle tentative dans 5s...")
            await asyncio.sleep(5)

# =============================
# CHEMINS DES FICHIERS PAR TERMINAL
# =============================
def queue_dir_for(base_path):
    # Doit correspondre à InpSignalQueueDir côté EA ("signal_queue").
    queue_dir = os.path.join(base_path, "signal_queue")
    if not os.path.exists(queue_dir):
        os.makedirs(queue_dir)
    return queue_dir

def archive_dir_for(base_path):
    archive_dir = os.path.join(base_path, "archives")
    if not os.path.exists(archive_dir):
        os.makedirs(archive_dir)
    return archive_dir

def archive_file_for(base_path, group_label):
    # Un fichier d'archive par groupe source, comme avant la fusion.
    return os.path.join(archive_dir_for(base_path), f"archive_signaux_{group_label}.txt")

valid_symbols = ["Boom", "Crash", "PainX", "GainX"]

def normalize_symbol(symbol_raw):
    for name in valid_symbols:
        pattern = re.compile(rf'\b{name}\s*\d+', re.IGNORECASE)
        match = pattern.search(symbol_raw)
        if match:
            number = re.findall(r'\d+', match.group())[0]

            # Si c'est Boom ou Crash, on ajoute "Index"
            if name.lower() in ["boom", "crash"]:
                return f"{name} {number} Index"
            else:
                return f"{name} {number}"

    # Si aucun match trouvé, retour brut
    return symbol_raw.strip()

# =============================
# PARSING ROBUSTE DES SIGNAUX
# (supporte ancien + nouveau format)
# =============================
TF_RE = re.compile(r'\b(M\d+|H\d+|D1|W1|MN1)\b', re.IGNORECASE)
DIR_RE = re.compile(r'\b(Buy|Sell)\b', re.IGNORECASE)

# Ex: "Crash 150 Index", "Boom 1000", "PainX 200"
SYMBOL_RE = re.compile(r'\b(?:Boom|Crash|PainX|GainX)\s*\d+\b(?:\s*Index)?', re.IGNORECASE)

# Ex: "TP 1: 10371", "TP1: 10371"
TP_RE = re.compile(r'\bTP\s*([12])\s*:\s*([0-9]+(?:\.[0-9]+)?)', re.IGNORECASE)

# Ex: "⚪️ SL: 10389" ou "SL: 10389"
SL_RE = re.compile(r'\bSL\s*:\s*([0-9]+(?:\.[0-9]+)?)', re.IGNORECASE)

def parse_signal_message(message: str):
    """
    Retourne (direction, symbol_raw, tp1, tp2, sl, timeframe) ou None
    Supporte:
      - Ancien format avec emojis 📈/📉 et 🎯
      - Nouveau format "GOLDEN SPIKES DETECTOR" en multi-lignes
    """
    if not message:
        return None

    txt = message.replace("\r\n", "\n").replace("\r", "\n")
    txt = re.sub(r'[​‌‍﻿]', '', txt).strip()  # nettoie caractères invisibles

    dir_m = DIR_RE.search(txt)
    sym_m = SYMBOL_RE.search(txt)

    tps = {k: v for (k, v) in TP_RE.findall(txt)}
    sl_m = SL_RE.search(txt)
    tf_m = TF_RE.search(txt)

    # Minimum requis
    if not (dir_m and sym_m and ("1" in tps) and sl_m):
        return None

    direction = dir_m.group(1).capitalize()
    symbol_raw = sym_m.group(0).strip()

    tp1 = tps.get("1", "").strip().rstrip(".")
    tp2 = tps.get("2", "0").strip().rstrip(".")  # TP2 optionnel -> "0" si absent
    sl = sl_m.group(1).strip().rstrip(".")

    timeframe = tf_m.group(1).upper() if tf_m else None

    return direction, symbol_raw, tp1, tp2, sl, timeframe

# =============================
# DÉMARRAGE CLIENT
# =============================
client = TelegramClient(session_name, api_id, api_hash)

# Sérialise TOUTES les écritures (Boom/Crash et PainX/GainX confondus).
# Un seul verrou global suffit : le volume de signaux est faible (quelques
# uns par heure), la légère sérialisation entre les deux terminaux est
# sans conséquence et évite tout risque d'interblocage à gérer.
signal_write_lock = asyncio.Lock()

def write_signal_atomic(path, content):
    """Écrit `content` de façon atomique (fichier temporaire + remplacement
    sur le même volume) pour que l'EA MT5, qui relit signal.txt en continu,
    ne puisse jamais voir un fichier tronqué en cours d'écriture."""
    tmp_path = f"{path}.tmp_{os.getpid()}"
    with open(tmp_path, "w", encoding="utf-8") as f:
        f.write(content)
    os.replace(tmp_path, path)

# Compteur en mémoire, protégé par signal_write_lock (donc jamais accédé en
# concurrence) : sert uniquement de départage si time.time_ns() renvoyait
# deux fois la même valeur (peu probable en pratique, mais gratuit à couvrir).
_queue_seq = 0

def enqueue_signal(base_path, content):
    """Écrit `content` dans un nouveau fichier horodaté de la file d'attente
    (jamais d'écrasement d'un fichier existant : un signal = un fichier)."""
    global _queue_seq
    _queue_seq += 1
    fname = f"{time.time_ns():020d}_{_queue_seq:04d}.txt"
    path = os.path.join(queue_dir_for(base_path), fname)
    write_signal_atomic(path, content)
    return fname

async def play_alert_sound():
    """playsound() est un appel bloquant ; on le sort de la boucle asyncio
    pour ne pas geler la réception des messages des autres groupes pendant
    la lecture du son d'alerte."""
    loop = asyncio.get_event_loop()
    try:
        await loop.run_in_executor(None, playsound, alert_sound_path)
    except Exception as err:
        log(f"⚠️ Impossible de jouer le son : {err}")

# =============================
# VÉRIFICATION GROUPES + ALERTE
# =============================
async def check_group_availability():
    while True:
        if not client.is_connected():
            log("⚠️ Client déconnecté — tentative de reconnexion...")
            try:
                await client.connect()
                if not await client.is_user_authorized():
                    await client.start()
                log("✅ Reconnexion réussie")
            except AuthKeyDuplicatedError:
                log("⚠️ Clé de session invalide — suppression et recréation...")
                try:
                    await client.disconnect()
                except Exception:
                    pass
                session_path = f"{session_name}.session"
                if os.path.exists(session_path):
                    os.remove(session_path)
                    log(f"🗑️ Fichier {session_path} supprimé")
                await client.start()
                log("✅ Nouvelle session créée après duplication")
            except Exception as err:
                log(f"❌ Échec de la reconnexion : {err}")
                await asyncio.sleep(10)
                continue  # On retente plus tard

        # Vérifier l'accès à chacun des 4 groupes
        for group_id, (label, _base_path) in SOURCE_GROUPS.items():
            try:
                chat = await client.get_entity(group_id)
                log(f"📢 Groupe '{chat.title}' ({label}) : ✅ Disponible")
            except Exception as e:
                log(f"📢 Groupe {label} : ❌ Indisponible ({e})")
                log(f"🔄 {label} sera retesté dans 30s...")

                # 🔔 Alerte sonore locale
                await play_alert_sound()

                # 📩 Alerte Telegram
                try:
                    if client.is_connected():
                        await client.send_message(admin_user_id, f"⚠️ ALERTE : Le groupe {label} est indisponible ({e})")
                except Exception as err:
                    log(f"⚠️ Impossible d'envoyer l'alerte Telegram : {err}")

        await asyncio.sleep(30)  # Vérification toutes les 30s

# =============================
# GESTION DES NOUVEAUX MESSAGES
# =============================
@client.on(events.NewMessage(chats=list(SOURCE_GROUPS.keys())))
async def handle_new_message(event):
    group_label, base_path = SOURCE_GROUPS.get(event.chat_id, ("?", None))
    try:
        # event.get_chat() réutilise l'entité déjà livrée avec l'event : pas
        # d'appel réseau get_entity() supplémentaire sur le chemin critique
        # (chaque ms compte pour un signal qui vient d'arriver).
        chat = await event.get_chat()
        chat_title = getattr(chat, "title", group_label)

        message = event.message.message
        log(f"\n📩 Signal reçu dans '{chat_title}' ({group_label}) :\n{message}")

        parsed = parse_signal_message(message)

        if not parsed:
            log("⚠️ Aucun format de signal reconnu")
            return

        direction, symbol_raw, tp1, tp2, sl, timeframe = parsed

        # ✅ Normalisation du symbole
        symbol = normalize_symbol(symbol_raw)

        # (Optionnel) Log du timeframe détecté, sans impacter le fichier consommé par l'EA
        if timeframe:
            log(f"🕒 Timeframe détecté : {timeframe}")

        # Format mono-ligne (compat EA). v1.92 : métadonnées TF (si détecté)
        # et SRC (groupe source) en fin de ligne, lues par l'EA uniquement
        # pour son journal de confluence.
        signal = f"{direction}|{symbol}|TP1={tp1}|TP2={tp2}|SL={sl}"
        if timeframe:
            signal += f"|TF={timeframe}"
        signal += f"|SRC={group_label}"

        archive_file = archive_file_for(base_path, group_label)

        async with signal_write_lock:
            try:
                # Mise en file (un fichier horodaté par signal, jamais
                # d'écrasement) dans le terminal cible du groupe
                fname = enqueue_signal(base_path, signal)
                log(f"✅ Signal mis en file ({fname}) (source={group_label})")

                # Archivage (un fichier par groupe source, comme avant la fusion)
                timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                archive_line = f"[{timestamp}] {signal}\n"
                with open(archive_file, "a", encoding="utf-8") as arch:
                    arch.write(archive_line)
                log(f"📁 Signal archivé dans archive_signaux_{group_label}.txt")

            except Exception as e:
                log(f"❌ ERREUR : Impossible d'écrire le fichier : {e}")

    except Exception as e:
        log(f"❌ ERREUR handler message ({group_label}) : {e}")

# =============================
# LANCEMENT DU BOT
# =============================
async def main():
    while True:
        await wait_for_network()

        try:
            await client.start()
            log(f"🚀 Bot Boom/Crash/PainX/GainX (fusion BC/BC1/BC2/PG) démarré - {len(SOURCE_GROUPS)} groupes surveillés")
            for group_id, (label, _base_path) in SOURCE_GROUPS.items():
                try:
                    chat = await client.get_entity(group_id)
                    log(f"   - {label} : '{chat.title}'")
                except Exception as e:
                    log(f"   - {label} : indisponible au démarrage ({e})")

            # Lancer la vérification des groupes en tâche de fond
            asyncio.create_task(check_group_availability())

            # Attendre la déconnexion
            await client.run_until_disconnected()

        except OSError as e:
            # Gestion spécifique de l'erreur réseau WinError 1232
            if "WinError 1232" in str(e) or "L’emplacement réseau ne peut pas être atteint" in str(e):
                log(f"⚠️ Erreur réseau détectée : {e} - Nouvelle tentative dans 10s...")
                await asyncio.sleep(10)
                continue
            else:
                log(f"❌ Erreur OSError inattendue : {e}")
                await asyncio.sleep(10)
                continue

        except AuthKeyDuplicatedError:
            log("⚠️ Clé de session invalide. Suppression et reconnexion...")
            try:
                await client.disconnect()
            except Exception:
                pass
            session_path = f"{session_name}.session"
            if os.path.exists(session_path):
                os.remove(session_path)
                log(f"🗑️ Fichier session supprimé : {session_path}")
            await asyncio.sleep(5)
            continue

        except Exception as e:
            log(f"❌ Erreur inattendue : {e} - Redémarrage dans 10s...")
            await asyncio.sleep(10)
            continue

if __name__ == "__main__":
    asyncio.run(main())
