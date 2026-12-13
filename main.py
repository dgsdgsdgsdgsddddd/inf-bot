import discord
from discord import app_commands
from discord.ext import tasks, commands
import asyncio
import random
from datetime import datetime, timedelta, time as dtime
import re
import pytz
import os
import json
import io
import copy as _copy
import contextvars as _contextvars

# ==========================================
# CONFIGURATION
# ==========================================
TOKEN = os.environ.get('DISCORD_TOKEN', '')

# Mapa za lokalne datoteke (settings.json, bonus.json). Za trajnost: postavi DATABASE_URL (Postgres) ili DATA_DIR na putanju volumea.
DATA_DIR = os.environ.get('DATA_DIR', '.')
try:
    os.makedirs(DATA_DIR, exist_ok=True)
except Exception as _e:
    print(f"⚠️ DATA_DIR ({DATA_DIR}) nije moguće napraviti: {_e}")

# ==========================================
# TRAJNO SPREMANJE
#  - ako postoji DATABASE_URL (Postgres)  -> sve se sprema u bazu (preživljava restart/redeploy)
#  - inače                                -> JSON datoteke u DATA_DIR (treba volume da preživi redeploy)
# ==========================================
DATABASE_URL = os.environ.get('DATABASE_URL', '').strip()
STORAGE_DURABLE = bool(DATABASE_URL) or ('DATA_DIR' in os.environ)
_psycopg2 = None
_db_conn = None
_db_ready = False
if DATABASE_URL:
    try:
        import psycopg2 as _psycopg2
    except ImportError:
        print("⚠️ DATABASE_URL je postavljen, ali psycopg2 nije instaliran (dodaj psycopg2-binary u requirements.txt). Koristim datoteke.")
        DATABASE_URL = ''
        STORAGE_DURABLE = 'DATA_DIR' in os.environ

import threading as _threading
import time as _time
import atexit as _atexit
_db_lock = _threading.RLock()

def _db_run(sql, params=(), fetch=False):
    """Izvrši SQL na trajnoj konekciji; jednom ponovo pokuša ako je konekcija pala."""
    global _db_conn
    last_err = None
    with _db_lock:
        for _ in range(2):
            try:
                if _db_conn is None or _db_conn.closed:
                    _db_conn = _psycopg2.connect(DATABASE_URL, connect_timeout=10)
                with _db_conn.cursor() as cur:
                    cur.execute(sql, params)
                    row = cur.fetchone() if fetch else None
                _db_conn.commit()
                return row
            except Exception as e:
                last_err = e
                try:
                    if _db_conn is not None:
                        _db_conn.close()
                except Exception:
                    pass
                _db_conn = None
    raise last_err

# Upis u bazu ide u pozadinskoj niti (write-behind): komande i gumbi ne čekaju mrežu,
# pa Discord ne javlja "didn't respond in time" ni kad je baza spora. Datoteka u DATA_DIR piše se odmah.
_db_pending = {}
_db_pending_lock = _threading.Lock()
_db_wakeup = _threading.Event()
_db_thread = None
_DB_UPSERT = ("INSERT INTO bot_storage (key, value, updated_at) VALUES (%s, %s, now()) "
              "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()")

def _db_drain_once() -> bool:
    """Upiši jednu čekajuću vrijednost. Vraća False ako je red prazan."""
    with _db_pending_lock:
        if not _db_pending:
            return False
        name = next(iter(_db_pending))
        text = _db_pending.pop(name)
    try:
        _db_ensure_table()
        _db_run(_DB_UPSERT, (name, text))
    except Exception as e:
        print(f"⚠️ Storage: pisanje '{name}' u bazu nije uspjelo: {e} (ponavljam za 5 s)")
        with _db_pending_lock:
            _db_pending.setdefault(name, text)   # novija vrijednost, ako postoji, ima prednost
        _time.sleep(5)
    return True

def _db_writer_loop():
    while True:
        _db_wakeup.wait()
        _db_wakeup.clear()
        while _db_drain_once():
            pass

def _db_flush(max_seconds: float = 8.0):
    """Pri gašenju: pokušaj upisati sve što još čeka."""
    end = _time.time() + max_seconds
    while _time.time() < end:
        with _db_pending_lock:
            if not _db_pending:
                return
        _db_drain_once()

_atexit.register(_db_flush)

def _db_ensure_table():
    global _db_ready
    if _db_ready:
        return
    _db_run("CREATE TABLE IF NOT EXISTS bot_storage ("
            "key TEXT PRIMARY KEY, value TEXT NOT NULL, "
            "updated_at TIMESTAMPTZ NOT NULL DEFAULT now())")
    _db_ready = True

def storage_write(name: str, data) -> bool:
    """Sprema JSON-serijalizabilan objekt pod imenom `name`. Vraća True ako je trajno spremište uspjelo."""
    text = json.dumps(data, indent=2, ensure_ascii=False)
    file_ok = False
    try:
        path = os.path.join(DATA_DIR, name)
        tmp = path + '.tmp'
        with open(tmp, 'w', encoding='utf-8') as f:
            f.write(text)
        os.replace(tmp, path)
        file_ok = True
    except Exception as e:
        print(f"⚠️ Storage: pisanje datoteke '{name}' nije uspjelo: {e}")
    if not DATABASE_URL:
        return file_ok
    global _db_thread
    with _db_pending_lock:
        _db_pending[name] = text
        if _db_thread is None or not _db_thread.is_alive():
            _db_thread = _threading.Thread(target=_db_writer_loop, name="db-writer", daemon=True)
            _db_thread.start()
    _db_wakeup.set()
    return True

def storage_read(name: str):
    """Vraća spremljeni objekt ili None. Baza ima prednost; ako je u bazi prazno a postoji lokalna datoteka, prebaci je u bazu."""
    if DATABASE_URL:
        try:
            _db_ensure_table()
            row = _db_run("SELECT value FROM bot_storage WHERE key = %s", (name,), fetch=True)
            if row:
                return json.loads(row[0])
        except Exception as e:
            print(f"⚠️ Storage: čitanje '{name}' iz baze nije uspjelo: {e}")
    path = os.path.join(DATA_DIR, name)
    if os.path.exists(path):
        try:
            with open(path, 'r', encoding='utf-8') as f:
                data = json.load(f)
        except Exception as e:
            print(f"⚠️ Storage: čitanje datoteke '{name}' nije uspjelo: {e}")
            return None
        if DATABASE_URL:
            storage_write(name, data)  # jednokratna selidba datoteka -> baza
        return data
    return None

SETTINGS_KEY = 'settings.json'
DEFAULT_SETTINGS = {
    'FAMILY_NAME': 'Nighthawk',  # ime familije, zasebno za svaki server
    'SFERE_PANEL_MESSAGES': [],  # sačuvane lokacije panela za promenu imena
    # INF event
    'CHANNEL_ID': 0,
    'MAX_SLOTS': 10,
    'START_MINUTE': 25,
    'DRAW_MINUTE': 30,
    'END_MINUTE': 40,
    'PRIORITY_ROLE_ID': None,
    'VC_REMIND_MINUTE': 38,
    'MONITOR_VC_ID': None,
    # RP event (3x per day)
    'RP_CHANNEL_ID': 0,
    'RP_MAX_SLOTS': 25,
    'RP_START_MINUTE': 00,
    'RP_DRAW_MINUTE': 25,
    'RP_END_MINUTE': 40,
    'RP_PRIORITY_ROLE_ID': None,
    'RP_VC_REMIND_MINUTE': None,
    'RP_MONITOR_VC_ID': None,
    'RP_HOURS': [],
    'RP_BLOCKS_INF': False,
    # BIZ event (2x per day)
    'BIZ_CHANNEL_ID': 0,
    'BIZ_MAX_SLOTS': 25,
    'BIZ_START_MINUTE': 55,
    'BIZ_DRAW_MINUTE': 30,
    'BIZ_END_MINUTE': 40,
    'BIZ_PRIORITY_ROLE_ID': None,
    'BIZ_VC_REMIND_MINUTE': None,
    'BIZ_MONITOR_VC_ID': None,
    'BIZ_HOURS': [],
}

# ==========================================
# PO SERVERU: svaki Discord server ima SVOJE postavke i stanje (GuildState)
#  - u bazi/datotekama svaki server ima vlastite zapise: g<ID_SERVERA>_settings.json, g<ID>_state.json,
#    g<ID>_archive.json, g<ID>_bonus.json, g<ID>_sfere.json, g<ID>_sfere_settings.json
#  - u kodu se postavke i stanje čitaju/pišu preko `_G.IME` (npr. `_G.CHANNEL_ID`) i uvijek se odnose
#    na server u kojem se trenutno izvršava komanda / gumb / scheduler (contextvar `_cur_gid`)
# ==========================================
STATE_KEY = 'state.json'
LEGACY_MIGRATION_MARKER = 'legacy_guild_migration.json'

_cur_gid = _contextvars.ContextVar('cur_gid', default=0)
_GUILD_STATES = {}


def _gkey(gid, base: str) -> str:
    return f"g{int(gid)}_{base}"


def _gread(base: str, gid=None):
    """Pročitaj zapis `base` za server `gid` (zadano: trenutni server). Bez servera (DM) nema spremanja."""
    gid = int(_cur_gid.get() if gid is None else gid)
    if not gid:
        return None
    return storage_read(_gkey(gid, base))


def _gwrite(base: str, data, gid=None) -> bool:
    gid = int(_cur_gid.get() if gid is None else gid)
    if not gid:
        return True   # DM / nema servera: ništa se ne sprema
    return storage_write(_gkey(gid, base), data)


class GuildState:
    """Sve postavke i stanje jednog servera. Ništa se ne dijeli s drugim serverima."""

    def __init__(self, gid):
        self.gid = int(gid)
        # --- postavke (INF / RP / BIZ)
        for k, v in DEFAULT_SETTINGS.items():
            setattr(self, k, _copy.deepcopy(v))
        saved = _gread(SETTINGS_KEY, self.gid)
        if isinstance(saved, dict):
            for k in DEFAULT_SETTINGS:
                if k in saved:
                    setattr(self, k, saved[k])
        # --- stanje INF
        self.last_winner_id = None
        self.winner_history = []
        self.current_participants = []
        self.participant_names = {}
        self.event_active = False
        self.join_button_locked = False
        self.current_event_message = None
        self.inf_bot_online = None
        self.inf_event_msg_ids = []
        self.inf_event_msg_channels = {}
        self.inf_cleanup_jobs = []
        self.list_event_messages = {}  # RP/BIZ: vrsta -> {id poruke: kanal}
        # --- stanje RP
        self.rp_last_winner_id = None
        self.rp_winner_history = []
        self.rp_current_participants = []
        self.rp_participant_names = {}
        self.rp_event_active = False
        self.rp_join_button_locked = False
        self.rp_current_event_message = None
        # --- stanje BIZ
        self.biz_last_winner_id = None
        self.biz_winner_history = []
        self.biz_current_participants = []
        self.biz_participant_names = {}
        self.biz_event_active = False
        self.biz_join_button_locked = False
        self.biz_current_event_message = None
        # --- ban lista / blacklist
        self.BAN_USERS = set()
        self.BLACKLIST_USERS = set()
        # --- bonus, arhiva, sfere
        self._bonus_hint_msgs = {}
        self.sfere_events = {}
        self.ARCHIVE = _load_archive_for(self.gid)
        self.BONUS = _load_bonus_for(self.gid)
        cfg = _gread(SFERE_SETTINGS_KEY, self.gid)
        self.SFERE_PRIORITY_ROLE_ID = cfg.get('priority_role_id') if isinstance(cfg, dict) else None
        self.SFERE_KICK_ROLE_IDS = [int(x) for x in (cfg.get('kick_role_ids') or [])] if isinstance(cfg, dict) else []
        # --- trajno stanje (ban, blacklist, pobjednici)
        self._load_state()
        self._state_last_saved = json.dumps(self.state_snapshot(), sort_keys=True, default=str)

    # ---- postavke
    def save_settings(self):
        data = {k: getattr(self, k) for k in DEFAULT_SETTINGS}
        _gwrite(SETTINGS_KEY, data, self.gid)

    # ---- trajno stanje: ban lista, blacklist i zadnji pobjednici
    def state_snapshot(self) -> dict:
        return {
            'ban_users': sorted(self.BAN_USERS), 'blacklist_users': sorted(self.BLACKLIST_USERS),
            'last_winner_id': self.last_winner_id, 'winner_history': self.winner_history,
            'rp_last_winner_id': self.rp_last_winner_id, 'rp_winner_history': self.rp_winner_history,
            'biz_last_winner_id': self.biz_last_winner_id, 'biz_winner_history': self.biz_winner_history,
            'inf_bot_online': self.inf_bot_online,
            'inf_event_msg_ids': list(self.inf_event_msg_ids),
            'inf_event_msg_channels': dict(self.inf_event_msg_channels),
            'inf_cleanup_jobs': _copy.deepcopy(self.inf_cleanup_jobs),
            'list_event_messages': _copy.deepcopy(self.list_event_messages),
        }

    def _load_state(self):
        saved = _gread(STATE_KEY, self.gid)
        if not isinstance(saved, dict):
            return
        self.BAN_USERS.update(int(x) for x in saved.get('ban_users', []))
        self.BLACKLIST_USERS.update(int(x) for x in saved.get('blacklist_users', []))
        self.inf_event_msg_ids = [int(x) for x in saved.get('inf_event_msg_ids', [])]
        self.inf_event_msg_channels = {int(k): int(v) for k, v in saved.get('inf_event_msg_channels', {}).items()}
        self.inf_cleanup_jobs = list(saved.get('inf_cleanup_jobs') or [])
        self.list_event_messages = {kind: {int(mid): int(cid) for mid, cid in messages.items()}
                                    for kind, messages in saved.get('list_event_messages', {}).items()}
        self.last_winner_id = saved.get('last_winner_id')
        self.winner_history = list(saved.get('winner_history') or [])
        self.rp_last_winner_id = saved.get('rp_last_winner_id')
        self.rp_winner_history = list(saved.get('rp_winner_history') or [])
        self.biz_last_winner_id = saved.get('biz_last_winner_id')
        self.biz_winner_history = list(saved.get('biz_winner_history') or [])
        if saved.get('inf_bot_online') in (True, False):
            self.inf_bot_online = saved['inf_bot_online']


def _gs(gid=None) -> GuildState:
    """Stanje servera `gid` (zadano: server trenutne komande/gumba/schedulera)."""
    gid = int((_cur_gid.get() if gid is None else gid) or 0)
    st = _GUILD_STATES.get(gid)
    if st is None:
        st = GuildState(gid)
        _GUILD_STATES[gid] = st
    return st


class _GuildProxy:
    """`_G.CHANNEL_ID` = postavka trenutnog servera. Čitanje i pisanje idu u GuildState tog servera."""
    __slots__ = ()

    def __getattr__(self, name):
        return getattr(_gs(), name)

    def __setattr__(self, name, value):
        setattr(_gs(), name, value)

    def __delattr__(self, name):
        delattr(_gs(), name)


_G = _GuildProxy()


def save_settings():
    _gs().save_settings()


# Timezone (Croatia = Europe/Zagreb)
TIMEZONE = pytz.timezone('Europe/Zagreb')

# ==========================================
# THEME — NIGHTHAWK (tamna podloga, krem + crveno oko)
# ==========================================
def family_name(gid=None):
    """Ime familije trenutnog servera; stari serveri zadržavaju Nighthawk."""
    value = _gs(gid).FAMILY_NAME
    return value.strip() if isinstance(value, str) and value.strip() else 'Nighthawk'


def validate_family_name(value):
    value = value.strip()
    if not 1 <= len(value) <= 32 or any(ord(c) < 32 or ord(c) == 127 for c in value):
        raise ValueError("Ime familije mora imati 1–32 znaka, bez novih redova i kontrolnih znakova.")
    return value


def save_family_name(gid, value):
    value = validate_family_name(value)
    st = _gs(gid)
    data = {k: getattr(st, k) for k in DEFAULT_SETTINGS}
    data['FAMILY_NAME'] = value
    if not _gwrite(SETTINGS_KEY, data, gid):
        raise OSError("Ime nije spremljeno. Provjeri spremište bota i pokušaj ponovo.")
    st.FAMILY_NAME = value
    return value


def rebrand_message_embeds(message, old_name, new_name):
    """Menja samo brend; učesnici, vremena, opis i dugmad ostaju netaknuti."""
    aliases = {old_name.casefold(), 'nighthawk'}
    result = []
    changed = False
    for original in message.embeds:
        data = original.to_dict()
        title = data.get('title', '')
        prefix, separator, rest = title.partition(' — ')
        if separator and prefix.removeprefix('⚙️ ').casefold() in aliases:
            icon = '⚙️ ' if prefix.startswith('⚙️ ') else ''
            data['title'] = f'{icon}{new_name} — {rest}'
            footer = data.get('footer', {})
            text = footer.get('text', '')
            note, sep, brand = text.rpartition(' · ')
            if text.casefold() in aliases:
                footer['text'] = new_name
            elif sep and brand.casefold() in aliases:
                footer['text'] = f'{note} · {new_name}'
            data['footer'] = footer
            changed = changed or data != original.to_dict()
        result.append(discord.Embed.from_dict(data))
    return result if changed else None


async def refresh_family_messages(gid, old_name, current_channel=None):
    """Poznate poruke + zadnjih 100 poruka u relevantnim kanalima, bez pretrage celog servera."""
    token = _cur_gid.set(gid)
    updated = failed = 0
    seen = set()
    st = _gs(gid)
    channels = {}
    known = []

    async def refresh(message):
        nonlocal updated, failed
        if message.id in seen:
            return
        seen.add(message.id)
        # Nikad ne menjaj tuđe poruke ili poruke drugog servera.
        if (not bot.user or message.author.id != bot.user.id or
                getattr(message.guild, 'id', None) != gid):
            return
        embeds = rebrand_message_embeds(message, old_name, family_name(gid))
        if embeds is not None:
            try:
                await message.edit(embeds=embeds)  # izostavi view da postojeća dugmad ostanu ista
                updated += 1
            except discord.HTTPException:
                failed += 1

    try:
        for message in (st.current_event_message, st.rp_current_event_message, st.biz_current_event_message):
            if message is not None:
                known.append(message)
                channels[message.channel.id] = message.channel
        if current_channel is not None and getattr(current_channel.guild, 'id', None) == gid:
            channels[current_channel.id] = current_channel
        references = [(ev['channel_id'], ev['id']) for ev in st.sfere_events.values()]
        references += [(ref['channel_id'], ref['message_id']) for ref in st.SFERE_PANEL_MESSAGES]
        for cid in (st.CHANNEL_ID, st.RP_CHANNEL_ID, st.BIZ_CHANNEL_ID, st.BONUS.get('channel_id')):
            if cid:
                channel = await _get_channel(cid)
                if channel is not None and getattr(channel.guild, 'id', None) == gid:
                    channels[cid] = channel
        for cid, mid in references:
            channel = channels.get(cid) or await _get_channel(cid)
            if channel is None or getattr(channel.guild, 'id', None) != gid:
                failed += 1
                continue
            channels[cid] = channel
            try:
                known.append(await channel.fetch_message(mid))
            except discord.NotFound:
                pass  # već obrisano
            except discord.HTTPException:
                failed += 1
        for message in known:
            await refresh(message)
        for channel in channels.values():
            try:
                async for message in channel.history(limit=100):
                    await refresh(message)
            except discord.HTTPException:
                failed += 1
    finally:
        _cur_gid.reset(token)
    return updated, failed


NH_CREAM = 0xE8DCC4   # krem iz natpisa (zadana boja svih embeda)
NH_RED   = 0xC0392B   # crveno oko (zaključano / upozorenje)
NH_GREY  = 0x4B4F54   # neaktivno
LOGO_URL = os.environ.get('LOGO_URL', '').strip() or None  # opcionalno: link na logo -> ikona u footeru svakog embeda

class NHEmbed(discord.Embed):
    """Embed u Nighthawk stilu: krem boja, footer s brendom."""
    def __init__(self, *args, **kwargs):
        kwargs.setdefault('color', NH_CREAM)
        super().__init__(*args, **kwargs)
        self._family_footer = family_name()
        self.set_footer(text=self._family_footer)

    def set_footer(self, *, text=None, icon_url=None):
        brand = self._family_footer
        if text and text != brand and not text.endswith(f" · {brand}"):
            text = f"{text} · {brand}"
        return super().set_footer(text=text, icon_url=icon_url or LOGO_URL)

# ==========================================
# POKRETANJE KODA U KONTEKSTU SERVERA + SELIDBA STARIH PODATAKA
# ==========================================
async def _preload_guild_states(guilds):
    """Učitaj postavke servera u pozadinskoj niti: baza može biti spora i ne smije zamrznuti bota."""
    for g in list(guilds):
        if g.id in _GUILD_STATES:
            continue
        try:
            st = await asyncio.to_thread(GuildState, g.id)
            _GUILD_STATES.setdefault(g.id, st)
        except Exception as e:
            print(f"⚠️ Učitavanje postavki servera {getattr(g, 'name', g)} nije uspjelo: {e}")


async def _run_in_guild(gid, fn, *args):
    """Izvrši `fn(*args)` tako da se `_G.*` odnosi na server `gid`."""
    token = _cur_gid.set(int(gid))
    try:
        return await fn(*args)
    finally:
        try:
            _cur_gid.reset(token)
        except Exception:
            pass


async def _for_each_guild(fn):
    """Pokreni `fn()` zasebno za svaki server (paralelno, greška jednog servera ne ruši ostale)."""
    async def _one(g):
        try:
            await _run_in_guild(g.id, fn)
        except Exception as e:
            print(f"❌ {getattr(fn, '__name__', fn)} ({g.name}): {e}")
    guilds = list(bot.guilds)
    if guilds:
        await asyncio.gather(*(_one(g) for g in guilds))


_legacy_migration_done = False
_LEGACY_BASES = ['settings.json', 'state.json', 'archive.json', 'bonus.json', 'sfere.json', 'sfere_settings.json']


def _legacy_owner_guild_id():
    """Kojem serveru pripadaju stari (zajednički) podaci? Env LEGACY_GUILD_ID, inače po kanalima/rolama iz starih postavki."""
    env = os.environ.get('LEGACY_GUILD_ID', '').strip()
    if env.isdigit() and bot.get_guild(int(env)):
        return int(env)
    s = storage_read('settings.json')
    s = s if isinstance(s, dict) else {}
    b = storage_read('bonus.json')
    b = b if isinstance(b, dict) else {}
    sf = storage_read('sfere.json')
    sf = sf if isinstance(sf, dict) else {}
    chan_ids = [s.get(k) for k in ('CHANNEL_ID', 'RP_CHANNEL_ID', 'BIZ_CHANNEL_ID',
                                   'MONITOR_VC_ID', 'RP_MONITOR_VC_ID', 'BIZ_MONITOR_VC_ID')]
    chan_ids.append(b.get('channel_id'))
    chan_ids += [ev.get('channel_id') for ev in (sf.get('events') or []) if isinstance(ev, dict)]
    for cid in chan_ids:
        try:
            ch = bot.get_channel(int(cid)) if cid else None
        except (TypeError, ValueError):
            ch = None
        if ch is not None and getattr(ch, 'guild', None) is not None:
            return ch.guild.id
    role_ids = [s.get(k) for k in ('PRIORITY_ROLE_ID', 'RP_PRIORITY_ROLE_ID', 'BIZ_PRIORITY_ROLE_ID')]
    role_ids += [x for x in (b.get('role_ids') or [])]
    for rid in role_ids:
        try:
            rid = int(rid) if rid else 0
        except (TypeError, ValueError):
            continue
        if rid:
            for g in bot.guilds:
                if g.get_role(rid) is not None:
                    return g.id
    if len(bot.guilds) == 1:
        return bot.guilds[0].id
    return None


def _migrate_legacy_storage():
    """Jednokratno: stari zajednički zapisi (settings.json, state.json, ...) prebacuju se serveru kojem pripadaju.
    Stari zapisi ostaju netaknuti kao sigurnosna kopija."""
    global _legacy_migration_done
    if _legacy_migration_done:
        return
    try:
        if storage_read(LEGACY_MIGRATION_MARKER) is not None:
            _legacy_migration_done = True
            return
        if not any(storage_read(base) is not None for base in _LEGACY_BASES):
            storage_write(LEGACY_MIGRATION_MARKER, {'guild': None, 'note': 'nema starih podataka'})
            _legacy_migration_done = True
            return
        gid = _legacy_owner_guild_id()
        if gid is None:
            print("⚠️ Selidba starih podataka: ne mogu odrediti kojem serveru pripadaju. "
                  "Postavi env LEGACY_GUILD_ID na ID servera na kojem je bot dosad radio i restartaj bota.")
            return
        for base in _LEGACY_BASES:
            data = storage_read(base)
            if data is not None and storage_read(_gkey(gid, base)) is None:
                storage_write(_gkey(gid, base), data)
        storage_write(LEGACY_MIGRATION_MARKER, {'guild': gid})
        _GUILD_STATES.pop(gid, None)
        _legacy_migration_done = True
        g = bot.get_guild(gid)
        print(f"♻️ Stari podaci preneseni na server {g.name if g else gid} ({gid}). Ostali serveri kreću s praznim postavkama.")
    except Exception as e:
        print(f"⚠️ Selidba starih podataka nije uspjela: {e}")


@tasks.loop(seconds=15)
async def state_autosave():
    """Svakih 15 s provjeri je li se ban/blacklist/pobjednici nekog servera promijenio i spremi ako jest."""
    for gid, st in list(_GUILD_STATES.items()):
        if not gid:
            continue
        try:
            snap = st.state_snapshot()
            text = json.dumps(snap, sort_keys=True, default=str)
            if text != st._state_last_saved and storage_write(_gkey(gid, STATE_KEY), snap):
                st._state_last_saved = text
        except Exception as e:
            print(f"⚠️ state autosave ({gid}): {e}")

intents = discord.Intents.default()
intents.message_content = True
intents.members = True
intents.voice_states = True
bot = commands.Bot(command_prefix='!', intents=intents, help_command=None)

# Svaka interakcija (slash komanda, gumb, select, modal, autocomplete) postavlja "trenutni server",
# pa `_G.*` u njezinom handleru uvijek znači postavke servera u kojem je pokrenuta.
_orig_interaction_init = discord.Interaction.__init__

def _interaction_init_with_guild(self, *args, **kwargs):
    _orig_interaction_init(self, *args, **kwargs)
    try:
        _cur_gid.set(int(getattr(self, 'guild_id', None) or 0))
    except Exception:
        pass

discord.Interaction.__init__ = _interaction_init_with_guild

# ==========================================
# HELPERS
# ==========================================
def _is_admin(guild: discord.Guild, user_id: int) -> bool:
    if guild is None:
        return False
    member = guild.get_member(user_id)
    return bool(member and member.guild_permissions.administrator)

async def _get_channel(channel_id: int):
    """Get a channel from cache, falling back to fetch if not cached."""
    if not channel_id:
        return None
    ch = bot.get_channel(channel_id)
    if ch is None:
        try:
            ch = await bot.fetch_channel(channel_id)
        except Exception as e:
            print(f"⚠️ fetch_channel({channel_id}) failed: {e}")
    return ch

INF_DELETE_AFTER_MIN = 10   # poruke INF liste brišu se ovoliko minuta NAKON kraja

def _inf_persist_cleanup():
    """Spremi lokacije poruka i rokove odmah, ne tek pri periodičnom spremanju."""
    st = _gs()
    _gwrite(STATE_KEY, st.state_snapshot())


async def _inf_send(channel, *args, **kwargs):
    """Zapamti i stvarni kanal svake poruke INF liste."""
    msg = await channel.send(*args, **kwargs)
    _G.inf_event_msg_ids.append(msg.id)
    _G.inf_event_msg_channels[msg.id] = channel.id
    _inf_persist_cleanup()
    return msg


def _inf_schedule_cleanup(channel_id):
    """Trajno zakaži brisanje 10 minuta nakon kraja; svaka poruka ima svoj kanal."""
    ids = list(_G.inf_event_msg_ids)
    if not ids:
        return
    by_channel = {}
    for mid in ids:
        cid = _G.inf_event_msg_channels.get(mid, channel_id)
        by_channel.setdefault(cid, []).append(mid)
    delete_ts = (datetime.now(TIMEZONE) + timedelta(minutes=INF_DELETE_AFTER_MIN)).timestamp()
    for cid, message_ids in by_channel.items():
        _G.inf_cleanup_jobs.append({
            'channel_id': cid, 'message_ids': message_ids, 'delete_ts': delete_ts,
        })
    _G.inf_event_msg_ids.clear()
    _G.inf_event_msg_channels.clear()
    _inf_persist_cleanup()


async def _list_send(kind, channel, *args, **kwargs):
    """Prati RP/BIZ poruke u stvarnom kanalu i odmah spremi njihove lokacije."""
    msg = await channel.send(*args, **kwargs)
    _G.list_event_messages.setdefault(kind, {})[msg.id] = channel.id
    _inf_persist_cleanup()
    return msg


def _list_schedule_cleanup(kind):
    """RP/BIZ koriste isti trajni red brisanja kao INF, deset minuta nakon kraja."""
    messages = _G.list_event_messages.pop(kind, {})
    by_channel = {}
    for mid, cid in messages.items():
        by_channel.setdefault(cid, []).append(mid)
    delete_ts = (datetime.now(TIMEZONE) + timedelta(minutes=INF_DELETE_AFTER_MIN)).timestamp()
    for cid, ids in by_channel.items():
        _G.inf_cleanup_jobs.append({'channel_id': cid, 'message_ids': ids, 'delete_ts': delete_ts})
    _inf_persist_cleanup()


async def _inf_cleanup_once():
    """Obriši dospjele poruke; nedostupan kanal ili greška ne gube raspored."""
    now_ts = datetime.now(TIMEZONE).timestamp()
    for job in list(_G.inf_cleanup_jobs):
        if now_ts < max(float(job['delete_ts']), float(job.get('retry_ts', 0))):
            continue
        ch = await _get_channel(int(job['channel_id']))
        if ch is None:
            job['retry_ts'] = now_ts + 60
            _inf_persist_cleanup()
            continue
        # Nikad ne briši poruke drugog servera.
        if getattr(getattr(ch, 'guild', None), 'id', None) != _cur_gid.get():
            print(f"⚠️ INF brisanje: kanal {ch.id} ne pripada trenutnom serveru.")
            job['retry_ts'] = now_ts + 60
            _inf_persist_cleanup()
            continue
        deleted = 0
        for mid in list(job['message_ids']):
            try:
                await ch.get_partial_message(int(mid)).delete()
            except discord.NotFound:
                pass  # poruka je već obrisana
            except Exception as e:
                print(f"⚠️ INF brisanje poruke {mid} u kanalu {ch.id} nije uspjelo: {e}; ponavljam za 60 s.")
                continue
            job['message_ids'].remove(mid)
            deleted += 1
            _inf_persist_cleanup()
        if not job['message_ids']:
            _G.inf_cleanup_jobs.remove(job)
        else:
            job['retry_ts'] = now_ts + 60
        _inf_persist_cleanup()
        print(f"🗑️ INF očišćene poruke: {deleted}; na čekanju: {len(job['message_ids'])}")


@tasks.loop(seconds=10)
async def inf_cleanup_scheduler():
    await _for_each_guild(_inf_cleanup_once)

async def _disable_event_message():
    """Disable the join/leave buttons on the current event message."""
    pass  # (postavke i stanje su sada po serveru: _G)
    if _G.current_event_message:
        try:
            disabled_view = discord.ui.View()
            btn_join = discord.ui.Button(label="Udi na listu", style=discord.ButtonStyle.success, disabled=True)
            btn_leave = discord.ui.Button(label="Izađi s liste", style=discord.ButtonStyle.danger, disabled=True)
            disabled_view.add_item(btn_join)
            disabled_view.add_item(btn_leave)
            await _G.current_event_message.edit(view=disabled_view)
        except Exception as e:
            print(f"⚠️ _disable_event_message: {e}")
        _G.current_event_message = None

# ==========================================
# UI: BUTTON + EMBED
# ==========================================
# ==========================================
# ZAJEDNIČKI IZGLED LISTI (INF / RP / BIZ / Sfere)
# ==========================================
def _nh_bar(n, total, width=10):
    """Traka popunjenosti: ▰▰▰▱▱▱▱▱▱▱"""
    total = max(int(total or 0), 1)
    filled = max(0, min(width, round(width * n / total)))
    return "▰" * filled + "▱" * (width - filled)

def _nh_columns(lines, per_field_limit=1000):
    """Popis u jednoj koloni. Samo ako prijeđe limit polja (1024 znaka) nastavlja se u idućem polju ispod."""
    if not lines:
        return []
    parts, cur, cur_len = [], [], 0
    for ln in lines:
        if cur and cur_len + len(ln) + 1 > per_field_limit:
            parts.append(cur); cur, cur_len = [], 0
        cur.append(ln); cur_len += len(ln) + 1
    if cur:
        parts.append(cur)
    return ["\n".join(c)[:1024] for c in parts[:4]]

def build_nh_list_embed(*, title, subtitle, lines, count, max_slots, locked,
                        info, footer, legend=None, empty_text="*Nitko se još nije prijavio*"):
    """
    Minimalistički izgled svih lista: Mjesta | Status | Vrijeme, ispod toga popis.
    lines  – već formatirane stavke popisa (bez rednog broja, on se dodaje ovdje)
    info   – lista (naziv, vrijednost) dodatnih polja (obično samo "Vrijeme")
    """
    embed = NHEmbed(title=title, description=subtitle, color=NH_RED if locked else NH_CREAM)
    embed.add_field(name="Mjesta", value=f"**{count}/{max_slots}**\n`{_nh_bar(count, max_slots)}`", inline=True)
    embed.add_field(name="Status", value=("Zaključano" if locked else "Otvoreno"), inline=True)
    for name, value in info:
        embed.add_field(name=name, value=value, inline=True)

    numbered = [f"`{i:>2}` {ln}" for i, ln in enumerate(lines, start=1)]
    cols = _nh_columns(numbered)
    if not cols:
        embed.add_field(name="Sudionici", value=empty_text, inline=False)
    else:
        for i, col in enumerate(cols):
            embed.add_field(name=("Sudionici" if i == 0 else "\u200b"), value=col, inline=False)
    if legend:
        embed.add_field(name="\u200b", value=legend, inline=False)
    embed.set_footer(text=footer)
    return embed

def _nh_lines(participants, names, guild, max_slots, prio_role_id, vc_ids, monitor_vc):
    """Retci popisa: [lampica] [⭐] ime  (zajedničko za INF/RP/BIZ)."""
    out = []
    for uid in participants[:max_slots]:
        name = names.get(uid)
        member = guild.get_member(uid) if guild else None
        if name is None:
            name = member.display_name if member else f"<@{uid}>"
            if name:
                names[uid] = name
        has_prio = bool(prio_role_id and member and any(r.id == prio_role_id for r in member.roles))
        star = "⭐ " if has_prio else ""
        lamp = ("🟢 " if uid in vc_ids else "🔴 ") if monitor_vc else ""
        out.append(f"{lamp}{star}{name}")
    return out

_VC_LEGEND = "🟢 u VC-u · 🔴 nije · ⭐ priority"
_PRIO_LEGEND = "⭐ priority"

def build_embed():
    channel = bot.get_channel(_G.CHANNEL_ID)
    guild = channel.guild if channel else None
    vc_ids = set()
    if _G.MONITOR_VC_ID and guild:
        vc_channel = guild.get_channel(_G.MONITOR_VC_ID)
        if vc_channel and isinstance(vc_channel, discord.VoiceChannel):
            vc_ids = {m.id for m in vc_channel.members[:40]}
    lines = _nh_lines(_G.current_participants, _G.participant_names, guild, _G.MAX_SLOTS,
                      _G.PRIORITY_ROLE_ID, vc_ids, _G.MONITOR_VC_ID)
    info = [("Vrijeme", f":{str(_G.START_MINUTE).zfill(2)} → :{str(_G.END_MINUTE).zfill(2)}\nizvlačenje :{str(_G.DRAW_MINUTE).zfill(2)}")]
    return build_nh_list_embed(
        title=f"{family_name()} — INF Lista",
        subtitle=f"Prvih **{_G.MAX_SLOTS}** ulazi na listu — nasumični pobjednik vozi **Ammo Car**.",
        lines=lines, count=len(_G.current_participants), max_slots=_G.MAX_SLOTS,
        locked=_G.join_button_locked, info=info,
        footer="Klikni gumb ispod i uđi na listu",
        legend=_VC_LEGEND if _G.MONITOR_VC_ID else _PRIO_LEGEND)


# ==========================================
# SETUP WIZARD: MODALS + VIEW
# ==========================================
class SetupModal(discord.ui.Modal, title="⚙️ INF Konfiguracija"):
    def __init__(self, guild_id: int):
        super().__init__(title=f"⚙️ {family_name(guild_id)} — INF"[:45])
        self.guild_id = guild_id
        self.kanal_id = discord.ui.TextInput(
            label="Kanal ID (desni klik na kanal → Kopiraj ID)",
            placeholder="npr. 123456789012345678",
            default=str(_G.CHANNEL_ID) if _G.CHANNEL_ID != 0 else "",
            required=False,
            max_length=25,
        )
        self.vremena = discord.ui.TextInput(
            label="Start i kraj (dvije minute, razmak između)",
            placeholder="npr. 25 40",
            default=f"{_G.START_MINUTE} {_G.END_MINUTE}",
            required=False,
            max_length=10,
        )
        self.izvlacenje = discord.ui.TextInput(
            label="Izvlačenje (minuta između starta i kraja)",
            placeholder="npr. 35",
            default=str(_G.DRAW_MINUTE),
            required=False,
            max_length=3,
        )
        self.slotovi = discord.ui.TextInput(
            label="Max slotova (1–100)",
            placeholder="npr. 10",
            default=str(_G.MAX_SLOTS),
            required=False,
            max_length=3,
        )
        self.vc_remind = discord.ui.TextInput(
            label="VC podsjetnik (minuta) — prazno = isključeno",
            placeholder="npr. 32 — ili ostavi prazno za isključiti",
            default=str(_G.VC_REMIND_MINUTE) if _G.VC_REMIND_MINUTE is not None else "",
            required=False,
            max_length=3,
        )
        self.add_item(self.kanal_id)
        self.add_item(self.vremena)
        self.add_item(self.izvlacenje)
        self.add_item(self.slotovi)
        self.add_item(self.vc_remind)

    async def on_submit(self, interaction: discord.Interaction):
        pass  # (postavke i stanje su sada po serveru: _G)

        guild = bot.get_guild(self.guild_id)
        errors = []

        new_channel_id = None
        raw_ch = self.kanal_id.value.strip()
        if raw_ch:
            try:
                cid = int(raw_ch)
                ch = guild.get_channel(cid) if guild else None
                if ch is None:
                    errors.append("❌ Kanal s tim ID-om nije pronađen.")
                else:
                    new_channel_id = cid
            except ValueError:
                errors.append("❌ Kanal ID mora biti broj.")

        new_start = new_end = None
        raw_vr = self.vremena.value.strip()
        if raw_vr:
            parts = raw_vr.split()
            if len(parts) != 2:
                errors.append("❌ Vremena: upiši dva broja razdvojena razmakom (npr. `25 40`).")
            else:
                try:
                    s, e = int(parts[0]), int(parts[1])
                    if not (0 <= s <= 59 and 0 <= e <= 59):
                        errors.append("❌ Vremena: minute moraju biti 0–59.")
                    elif s == e:
                        errors.append("❌ Vremena: start i kraj ne mogu biti isti.")
                    elif _G.event_active:
                        errors.append("⚠️ Vremena: ne možeš mijenjati dok event traje (`/inf_force_end` prvo).")
                    else:
                        new_start, new_end = s, e
                except ValueError:
                    errors.append("❌ Vremena: upiši dva broja (npr. `25 40`).")

        eff_start = new_start if new_start is not None else _G.START_MINUTE
        eff_end   = new_end   if new_end   is not None else _G.END_MINUTE

        new_draw = None
        raw_dr = self.izvlacenje.value.strip()
        if raw_dr:
            try:
                d = int(raw_dr)
                if not (0 <= d <= 59):
                    errors.append("❌ Izvlačenje: minuta mora biti 0–59.")
                else:
                    # Cross-hour support: if end < start, event spans hour boundary
                    if eff_end > eff_start:
                        valid_draw = eff_start < d < eff_end
                    else:
                        valid_draw = d > eff_start or d < eff_end
                    if not valid_draw:
                        errors.append(f"❌ Izvlačenje mora biti između :{str(eff_start).zfill(2)} i :{str(eff_end).zfill(2)}.")
                    elif _G.event_active:
                        errors.append("⚠️ Izvlačenje: ne možeš mijenjati dok event traje.")
                    else:
                        new_draw = d
            except ValueError:
                errors.append("❌ Izvlačenje: upiši broj (npr. `35`).")

        new_slots = None
        raw_sl = self.slotovi.value.strip()
        if raw_sl:
            try:
                sl = int(raw_sl)
                if not (1 <= sl <= 100):
                    errors.append("❌ Slotovi: broj mora biti 1–100.")
                elif _G.event_active:
                    errors.append("⚠️ Slotovi: ne možeš mijenjati dok event traje.")
                else:
                    new_slots = sl
            except ValueError:
                errors.append("❌ Slotovi: upiši broj (npr. `10`).")

        new_vc: int | None = -1  # -1 = not changed; None = disable; int = new value
        raw_vc = self.vc_remind.value.strip()
        if raw_vc:
            try:
                vr = int(raw_vc)
                if not (0 <= vr <= 59):
                    errors.append("❌ VC podsjetnik: minuta mora biti 0–59.")
                else:
                    new_vc = vr
            except ValueError:
                errors.append("❌ VC podsjetnik: upiši broj ili ostavi prazno.")
        else:
            new_vc = None  # explicit clear

        if errors:
            await interaction.response.send_message(
                "⚠️ **Greške — ništa nije spremljeno:**\n" + "\n".join(errors),
                ephemeral=True,
            )
            return

        applied = []

        if new_channel_id is not None:
            _G.CHANNEL_ID = new_channel_id
            applied.append(f"📡 Kanal: <#{_G.CHANNEL_ID}>")

        if new_start is not None:
            _G.START_MINUTE, _G.END_MINUTE = new_start, new_end
            applied.append(f"⏰ Start/kraj: :{str(new_start).zfill(2)} → :{str(new_end).zfill(2)}")

        if new_draw is not None:
            _G.DRAW_MINUTE = new_draw
            applied.append(f"🎲 Izvlačenje: :{str(new_draw).zfill(2)}")

        if new_slots is not None:
            _G.MAX_SLOTS = new_slots
            applied.append(f"👥 Max slotova: {new_slots}")

        if new_vc != -1:
            if new_vc is None and _G.VC_REMIND_MINUTE is not None:
                _G.VC_REMIND_MINUTE = None
                applied.append("🎙️ VC podsjetnik: isključen")
            elif new_vc is not None:
                _G.VC_REMIND_MINUTE = new_vc
                applied.append(f"🎙️ VC podsjetnik: :{str(new_vc).zfill(2)}")

        if applied:
            save_settings()

        await interaction.response.send_message(
            ("✅ **Primijenjeno:**\n" + "\n".join(applied)) if applied else "Nije promijenjeno ništa.",
            ephemeral=True,
        )


class MonitorVCModal(discord.ui.Modal, title="🎙️ VC Lampice — Praćeni Kanal"):
    def __init__(self, guild_id: int):
        super().__init__()
        self.guild_id = guild_id
        self.vc_id = discord.ui.TextInput(
            label="Voice kanal ID — prazno = isključi lampice",
            placeholder="Desni klik na voice kanal → Kopiraj ID — prazno za isključiti",
            default=str(_G.MONITOR_VC_ID) if _G.MONITOR_VC_ID else "",
            required=False,
            max_length=25,
        )
        self.add_item(self.vc_id)

    async def on_submit(self, interaction: discord.Interaction):
        pass  # (postavke i stanje su sada po serveru: _G)
        guild = bot.get_guild(self.guild_id)
        raw = self.vc_id.value.strip()
        if not raw:
            _G.MONITOR_VC_ID = None
            save_settings()
            await interaction.response.send_message("✅ VC lampice isključene.", ephemeral=True)
            return
        try:
            vid = int(raw)
            vc = guild.get_channel(vid) if guild else None
            if vc is None or not isinstance(vc, discord.VoiceChannel):
                await interaction.response.send_message(
                    "❌ Voice kanal s tim ID-om nije pronađen.\n"
                    "Desni klik na voice kanal u listi kanala → Kopiraj ID.",
                    ephemeral=True,
                )
                return
            _G.MONITOR_VC_ID = vid
            save_settings()
            await interaction.response.send_message(
                f"✅ VC lampice postavljene na: **{vc.name}**\n🟢 = u kanalu  🔴 = nije u kanalu",
                ephemeral=True,
            )
        except ValueError:
            await interaction.response.send_message(
                "❌ ID mora biti broj. Desni klik na voice kanal → Kopiraj ID.", ephemeral=True
            )


class PriorityRoleModal(discord.ui.Modal, title="⭐ Priority Rola"):
    def __init__(self, guild_id: int):
        super().__init__()
        self.guild_id = guild_id
        self.role_id = discord.ui.TextInput(
            label="ID priority role — prazno = ukloni",
            placeholder="Desni klik na rolu → Kopiraj ID — prazno za ukloniti",
            default=str(_G.PRIORITY_ROLE_ID) if _G.PRIORITY_ROLE_ID else "",
            required=False,
            max_length=25,
        )
        self.add_item(self.role_id)

    async def on_submit(self, interaction: discord.Interaction):
        pass  # (postavke i stanje su sada po serveru: _G)
        guild = bot.get_guild(self.guild_id)
        raw = self.role_id.value.strip()
        if not raw:
            _G.PRIORITY_ROLE_ID = None
            save_settings()
            await interaction.response.send_message("✅ Priority rola uklonjena.", ephemeral=True)
            return
        try:
            rid = int(raw)
            role = guild.get_role(rid) if guild else None
            if role is None:
                await interaction.response.send_message(
                    "❌ Rola s tim ID-om nije pronađena.\n"
                    "Desni klik na rolu u Server Settings → Kopiraj ID.",
                    ephemeral=True,
                )
                return
            _G.PRIORITY_ROLE_ID = rid
            save_settings()
            await interaction.response.send_message(
                f"✅ Priority rola postavljena: **{role.name}**", ephemeral=True
            )
        except ValueError:
            await interaction.response.send_message(
                "❌ ID mora biti broj. Desni klik na rolu → Kopiraj ID.", ephemeral=True
            )


class SetupView(discord.ui.View):
    def __init__(self, guild_id: int, author_id: int):
        super().__init__(timeout=600)  # 10 minutes
        self.guild_id = guild_id
        self.author_id = author_id

    def _check_author(self, interaction: discord.Interaction) -> bool:
        return interaction.user.id == self.author_id

    @discord.ui.button(label="🔧 Postavi konfiguraciju", style=discord.ButtonStyle.primary)
    async def open_setup_modal(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not self._check_author(interaction):
            await interaction.response.send_message("❌ Samo osoba koja je pokrenula /inf_setup može koristiti ovu formu.", ephemeral=True)
            return
        await interaction.response.send_modal(SetupModal(self.guild_id))

    @discord.ui.button(label="⭐ Priority rola", style=discord.ButtonStyle.secondary)
    async def open_priority_modal(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not self._check_author(interaction):
            await interaction.response.send_message("❌ Samo osoba koja je pokrenula /inf_setup može koristiti ovu formu.", ephemeral=True)
            return
        await interaction.response.send_modal(PriorityRoleModal(self.guild_id))

    @discord.ui.button(label="🎙️ VC lampice", style=discord.ButtonStyle.secondary)
    async def open_monitor_vc_modal(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not self._check_author(interaction):
            await interaction.response.send_message("❌ Samo osoba koja je pokrenula /inf_setup može koristiti ovu formu.", ephemeral=True)
            return
        await interaction.response.send_modal(MonitorVCModal(self.guild_id))

    @discord.ui.select(
        placeholder="🔛 INF Bot status — odaberi...",
        options=[
            discord.SelectOption(label="✅ INF Bot ON", value="on", description="Bot šalje: INF bot uključen budite spremni."),
            discord.SelectOption(label="❌ INF Bot OFF", value="off", description="Bot šalje: Nažalost izgubili smo neformalnu..."),
        ]
    )
    async def inf_status_select(self, interaction: discord.Interaction, select: discord.ui.Select):
        pass  # (postavke i stanje su sada po serveru: _G)
        if not self._check_author(interaction):
            await interaction.response.send_message("❌ Samo osoba koja je pokrenula /inf_setup može koristiti ovu formu.", ephemeral=True)
            return
        await interaction.response.defer(ephemeral=True)
        channel = await _get_channel(_G.CHANNEL_ID) or interaction.channel
        if select.values[0] == "on":
            _G.inf_bot_online = True
            await channel.send("INF bot uključen budite spremni.")
            await interaction.followup.send("✅ Poruka poslana u kanal.", ephemeral=True)
        else:
            _G.inf_bot_online = False
            await channel.send("Nažalost izgubili smo neformalnu bot neradi dok ne dobijemo neformalnu nazad")
            await interaction.followup.send("✅ Poruka poslana u kanal.", ephemeral=True)


class JoinButtonView(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    @discord.ui.button(label="Udi na listu", style=discord.ButtonStyle.success, custom_id="ammo_join")
    async def join_callback(self, interaction: discord.Interaction, button: discord.ui.Button):
        pass  # (postavke i stanje su sada po serveru: _G)

        try:
            if not _G.event_active:
                await interaction.response.send_message(f"❌ Event nije aktivan! Sljedeći kreće u :{str(_G.START_MINUTE).zfill(2)}.", ephemeral=True)
                return

            if _G.join_button_locked:
                await interaction.response.send_message("🔒 Lista je zaključana!", ephemeral=True)
                return

            if interaction.user.id in _G.BAN_USERS:
                await interaction.response.send_message("🚫 Baniran/a si i ne možeš ući na listu.", ephemeral=True)
                return

            if interaction.user.id in _G.current_participants:
                await interaction.response.send_message("⚠️ Već si na listi!", ephemeral=True)
                return

            guild = interaction.guild
            member = guild.get_member(interaction.user.id) if guild else None
            nick = member.display_name if member else interaction.user.display_name
            has_priority = bool(_G.PRIORITY_ROLE_ID and member and any(r.id == _G.PRIORITY_ROLE_ID for r in member.roles))

            if len(_G.current_participants) >= _G.MAX_SLOTS:
                if has_priority:
                    bumped_uid = None
                    for uid in reversed(_G.current_participants):
                        m = guild.get_member(uid) if guild else None
                        if not m or not any(r.id == _G.PRIORITY_ROLE_ID for r in m.roles):
                            bumped_uid = uid
                            break

                    if bumped_uid is None:
                        await interaction.response.send_message("❌ Lista je puna i svi imaju priority rol. Nema mjesta.", ephemeral=True)
                        return

                    _G.current_participants.remove(bumped_uid)
                    _G.current_participants.append(interaction.user.id)
                    _G.participant_names[interaction.user.id] = nick
                    bumped_member = guild.get_member(bumped_uid) if guild else None
                    bumped_name = bumped_member.display_name if bumped_member else _G.participant_names.get(bumped_uid, f"<@{bumped_uid}>")
                    await interaction.response.send_message(f"⭐ Ušao/la priority rolom! **{bumped_name}** je izbačen/a.", ephemeral=True)
                    await update_message()
                    ch = bot.get_channel(_G.CHANNEL_ID)
                    if ch:
                        await _inf_send(ch, f"⭐ **{nick}** je ušao/la priority rolom i izbacio/la **{bumped_name}** s liste!")
                else:
                    await interaction.response.send_message(f"❌ Lista je puna ({_G.MAX_SLOTS}/{_G.MAX_SLOTS}). Pričekaj do :{str(_G.END_MINUTE).zfill(2)}, možda neko izađe!", ephemeral=True)
                return

            _G.current_participants.append(interaction.user.id)
            _G.participant_names[interaction.user.id] = nick
            prefix = "⭐ " if has_priority else ""
            await interaction.response.send_message(f"✅ **{prefix}{nick}** na listi! ({len(_G.current_participants)}/{_G.MAX_SLOTS})", ephemeral=True)
            await update_message()

        except Exception as e:
            print(f"❌ Greška u join_callback: {e}")
            try:
                await interaction.response.send_message("❌ Došlo je do greške. Pokušaj ponovo.", ephemeral=True)
            except Exception:
                pass

    @discord.ui.button(label="Izađi s liste", style=discord.ButtonStyle.danger, custom_id="ammo_leave")
    async def leave_callback(self, interaction: discord.Interaction, button: discord.ui.Button):
        pass  # (postavke i stanje su sada po serveru: _G)

        try:
            if not _G.event_active:
                await interaction.response.send_message("❌ Nema aktivnog eventa.", ephemeral=True)
                return

            if _G.join_button_locked:
                await interaction.response.send_message("🔒 Lista je zaključana, ne možeš izaći.", ephemeral=True)
                return

            if interaction.user.id not in _G.current_participants:
                await interaction.response.send_message("⚠️ Nisi na listi!", ephemeral=True)
                return

            _G.current_participants.remove(interaction.user.id)
            guild = interaction.guild
            member = guild.get_member(interaction.user.id) if guild else None
            nick = member.display_name if member else interaction.user.display_name
            await interaction.response.send_message(f"✅ **{nick}** skinut/a s liste.", ephemeral=True)
            await update_message()

        except Exception as e:
            print(f"❌ Greška u leave_callback: {e}")
            try:
                await interaction.response.send_message("❌ Došlo je do greške. Pokušaj ponovo.", ephemeral=True)
            except Exception:
                pass


async def update_message():
    if _G.current_event_message:
        embed = build_embed()
        view = JoinButtonView()
        await _G.current_event_message.edit(embed=embed, view=view)


async def send_vc_reminders():
    """DM every current participant reminding them to join the INF VC."""
    if not _G.current_participants:
        return 0, 0
    deadline = str(_G.DRAW_MINUTE).zfill(2)
    sent = 0
    failed = 0
    for uid in list(_G.current_participants):
        user = bot.get_user(uid)
        if user is None:
            try:
                user = await bot.fetch_user(uid)
            except Exception:
                failed += 1
                continue
        try:
            await user.send(
                f"🎙️ **INF podsjetnik** — moraš biti u **INF VC** do **:{deadline}** ili gubiš mjesto na listi! 🚛"
            )
            sent += 1
        except discord.Forbidden:
            failed += 1
        except Exception:
            failed += 1
    print(f"📨 VC reminders sent: {sent} ok, {failed} failed")
    return sent, failed


# ==========================================
# SCHEDULER: RUNS EVERY MINUTE
# ==========================================
async def _vc_status_refresh_once():
    """Refresh the embed every second while event is active so VC lampice stay current."""
    if _G.event_active and _G.MONITOR_VC_ID and _G.current_event_message:
        await update_message()


@tasks.loop(seconds=1)
async def vc_status_refresh():
    await _for_each_guild(_vc_status_refresh_once)


async def _event_scheduler_once():
    pass  # (postavke i stanje su sada po serveru: _G)
    try:
        now = datetime.now(TIMEZONE)
        minute = now.minute

        if _G.CHANNEL_ID == 0:
            return

        # RP blokira INF: preskoči ovaj sat ako je RP_BLOCKS_INF uključen i ovaj sat je RP sat
        if _G.RP_BLOCKS_INF and now.hour in _G.RP_HOURS:
            return

        # REMINDER 5 MINUTES BEFORE START
        reminder_minute = (_G.START_MINUTE - 5) % 60
        if minute == reminder_minute and not _G.event_active:
            channel = await _get_channel(_G.CHANNEL_ID)
            if channel:
                await _inf_send(channel, "⏳ **INF - lista pocinje za 5 minuta.**")

        # START AT CONFIGURED MINUTE
        if minute == _G.START_MINUTE and not _G.event_active:
            _G.event_active = True
            _G.join_button_locked = False
            _archive_event('inf', _G.current_participants, _G.participant_names)
            _G.current_participants = []
            _G.participant_names.clear()

            channel = await _get_channel(_G.CHANNEL_ID)
            if not channel:
                print(f"❌ INF Channel {_G.CHANNEL_ID} not found! Check ID and bot permissions.")
                _G.event_active = False
                return

            embed = build_embed()
            view = JoinButtonView()
            msg = await _inf_send(channel, embed=embed, view=view)
            _G.current_event_message = msg
            await _inf_send(channel, "@everyone 🚨 INF lista je pocela! Prvih 10 ulazi, bira se ko vozi AMMO CAR! 🚛")
            print(f"✅ INF Event started at {now.strftime('%H:%M')}")

        # VC REMINDER AT CONFIGURED MINUTE
        if _G.VC_REMIND_MINUTE is not None and minute == _G.VC_REMIND_MINUTE and _G.event_active:
            await send_vc_reminders()

        # DRAW AT DRAW_MINUTE
        if minute == _G.DRAW_MINUTE and _G.event_active:
            channel = await _get_channel(_G.CHANNEL_ID)

            if not channel:
                print(f"❌ INF Channel {_G.CHANNEL_ID} not found during draw!")
            elif len(_G.current_participants) == 0:
                await _inf_send(channel, "😢 **Nitko nije na listi. Ajmo se aktivirat malo.**")
            else:
                eligible = [uid for uid in _G.current_participants if uid not in _G.BLACKLIST_USERS]
                if not eligible:
                    await _inf_send(channel, "⚠️ **Nitko od prijavljenih nije prihvatljiv za izvlačenje.** Svi sudionici su na blacklisti.")
                else:
                    pass  # (postavke i stanje su sada po serveru: _G)
                    winner_id = random.choice(eligible)
                    _G.last_winner_id = winner_id
                    _G.winner_history.append({"id": winner_id, "time": datetime.now(TIMEZONE).strftime("%d.%m. %H:%M")})
                    if len(_G.winner_history) > 5:
                        _G.winner_history.pop(0)
                    winner = bot.get_user(winner_id)
                    winner_mention = winner.mention if winner else f"<@{winner_id}>"
                    await _inf_send(channel, f"🚗💨 **Ammo car vozi {winner_mention}!** 🚗💨")

            print(f"🎲 INF Draw done at {now.strftime('%H:%M')}")

        # LOCK & CLOSE EVENT AT END_MINUTE
        if minute == _G.END_MINUTE and _G.event_active:
            _G.join_button_locked = True
            await update_message()

            channel = await _get_channel(_G.CHANNEL_ID)
            if channel and _G.current_participants:
                guild = channel.guild if channel else None
                name_parts = []
                for uid in _G.current_participants[:_G.MAX_SLOTS]:
                    name = _G.participant_names.get(uid)
                    if name is None:
                        member = guild.get_member(uid) if guild else None
                        name = member.display_name if member else f"<@{uid}>"
                    member = guild.get_member(uid) if guild else None
                    has_priority = _G.PRIORITY_ROLE_ID and member and any(r.id == _G.PRIORITY_ROLE_ID for r in member.roles)
                    star = "⭐ " if has_priority else ""
                    name_parts.append(f"{star}{name}")
                list_text = ", ".join(name_parts)
                await _inf_send(channel, f"**Lista je:**\n{list_text}")

            _G.event_active = False
            _G.join_button_locked = False
            _archive_event('inf', _G.current_participants, _G.participant_names)
            _G.current_participants = []
            _G.participant_names.clear()

            await _disable_event_message()
            _inf_schedule_cleanup(_G.CHANNEL_ID)
            print(f"🏁 INF Event finished at {now.strftime('%H:%M')}")

    except Exception as e:
        print(f"❌ event_scheduler error: {e}")


@tasks.loop(minutes=1)
async def event_scheduler():
    await _for_each_guild(_event_scheduler_once)


# ==========================================
# RP EVENT — HELPERS
# ==========================================
def _get_vc_member_ids(guild, vc_id):
    if not vc_id or not guild:
        return set()
    vc = guild.get_channel(vc_id)
    if vc and isinstance(vc, discord.VoiceChannel):
        return {m.id for m in vc.members[:40]}
    return set()

async def _disable_rp_event_message():
    pass  # (postavke i stanje su sada po serveru: _G)
    if _G.rp_current_event_message:
        try:
            v = discord.ui.View()
            v.add_item(discord.ui.Button(label="Udi na RP listu", style=discord.ButtonStyle.success, disabled=True))
            v.add_item(discord.ui.Button(label="Izađi s RP liste", style=discord.ButtonStyle.danger, disabled=True))
            await _G.rp_current_event_message.edit(view=v)
        except Exception as e:
            print(f"⚠️ _disable_rp_event_message: {e}")
        _G.rp_current_event_message = None

async def _disable_biz_event_message():
    pass  # (postavke i stanje su sada po serveru: _G)
    if _G.biz_current_event_message:
        try:
            v = discord.ui.View()
            v.add_item(discord.ui.Button(label="Udi na BIZ listu", style=discord.ButtonStyle.success, disabled=True))
            v.add_item(discord.ui.Button(label="Izađi s BIZ liste", style=discord.ButtonStyle.danger, disabled=True))
            await _G.biz_current_event_message.edit(view=v)
        except Exception as e:
            print(f"⚠️ _disable_biz_event_message: {e}")
        _G.biz_current_event_message = None

def build_rp_embed():
    channel = bot.get_channel(_G.RP_CHANNEL_ID)
    guild = channel.guild if channel else None
    vc_ids = _get_vc_member_ids(guild, _G.RP_MONITOR_VC_ID)
    lines = _nh_lines(_G.rp_current_participants, _G.rp_participant_names, guild, _G.RP_MAX_SLOTS,
                      _G.RP_PRIORITY_ROLE_ID, vc_ids, _G.RP_MONITOR_VC_ID)
    hours_str = ", ".join(f"{h:02d}:XX" for h in sorted(_G.RP_HOURS)) if _G.RP_HOURS else "*nije postavljeno*"
    info = [("Vrijeme", f":{str(_G.RP_START_MINUTE).zfill(2)} → :{str(_G.RP_END_MINUTE).zfill(2)}\nizvlačenje :{str(_G.RP_DRAW_MINUTE).zfill(2)}")]
    return build_nh_list_embed(
        title=f"{family_name()} — RP Lista",
        subtitle=f"Roleplay event — prvih **{_G.RP_MAX_SLOTS}** dobiva ulaznicu. Sati: {hours_str}",
        lines=lines, count=len(_G.rp_current_participants), max_slots=_G.RP_MAX_SLOTS,
        locked=_G.rp_join_button_locked, info=info,
        footer="Klikni gumb ispod i uzmi ulaznicu",
        legend=_VC_LEGEND if _G.RP_MONITOR_VC_ID else _PRIO_LEGEND)

def build_biz_embed():
    channel = bot.get_channel(_G.BIZ_CHANNEL_ID)
    guild = channel.guild if channel else None
    vc_ids = _get_vc_member_ids(guild, _G.BIZ_MONITOR_VC_ID)
    lines = _nh_lines(_G.biz_current_participants, _G.biz_participant_names, guild, _G.BIZ_MAX_SLOTS,
                      _G.BIZ_PRIORITY_ROLE_ID, vc_ids, _G.BIZ_MONITOR_VC_ID)
    info = [("Vrijeme", f"{format_biz_time_range()}\nizvlačenje :{str(_G.BIZ_DRAW_MINUTE).zfill(2)}")]
    return build_nh_list_embed(
        title=f"{family_name()} — BIZ Lista",
        subtitle=f"Business event — prvih **{_G.BIZ_MAX_SLOTS}** dobiva mjesto.",
        lines=lines, count=len(_G.biz_current_participants), max_slots=_G.BIZ_MAX_SLOTS,
        locked=_G.biz_join_button_locked, info=info,
        footer="Klikni gumb ispod i osiguraj mjesto",
        legend=_VC_LEGEND if _G.BIZ_MONITOR_VC_ID else _PRIO_LEGEND)


def format_biz_time_range():
    """Show the configured BIZ interval with its scheduled clock hours."""
    if not _G.BIZ_HOURS:
        return f":{_G.BIZ_START_MINUTE:02d} → :{_G.BIZ_END_MINUTE:02d}"

    duration = (_G.BIZ_END_MINUTE - _G.BIZ_START_MINUTE) % 60
    ranges = []
    for start_hour in sorted(_G.BIZ_HOURS):
        start_total = start_hour * 60 + _G.BIZ_START_MINUTE
        end_total = start_total + duration
        end_hour = (end_total // 60) % 24
        ranges.append(
            f"{start_hour:02d}:{_G.BIZ_START_MINUTE:02d} → "
            f"{end_hour:02d}:{_G.BIZ_END_MINUTE:02d}"
        )
    return " | ".join(ranges)


async def update_rp_message():
    if _G.rp_current_event_message:
        await _G.rp_current_event_message.edit(embed=build_rp_embed(), view=RPJoinButtonView())

async def update_biz_message():
    if _G.biz_current_event_message:
        await _G.biz_current_event_message.edit(embed=build_biz_embed(), view=BIZJoinButtonView())

async def send_rp_vc_reminders():
    if not _G.rp_current_participants:
        return 0, 0
    deadline = str(_G.RP_DRAW_MINUTE).zfill(2)
    sent = failed = 0
    for uid in list(_G.rp_current_participants):
        user = bot.get_user(uid)
        if user is None:
            try:
                user = await bot.fetch_user(uid)
            except Exception:
                failed += 1
                continue
        try:
            await user.send(f"🎙️ **RP podsjetnik** — moraš biti u **RP VC** do **:{deadline}** ili gubiš mjesto na listi! 🎭")
            sent += 1
        except Exception:
            failed += 1
    print(f"📨 RP VC reminders: {sent} ok, {failed} failed")
    return sent, failed

async def send_biz_vc_reminders():
    if not _G.biz_current_participants:
        return 0, 0
    deadline = str(_G.BIZ_DRAW_MINUTE).zfill(2)
    sent = failed = 0
    for uid in list(_G.biz_current_participants):
        user = bot.get_user(uid)
        if user is None:
            try:
                user = await bot.fetch_user(uid)
            except Exception:
                failed += 1
                continue
        try:
            await user.send(f"🎙️ **BIZ podsjetnik** — moraš biti u **BIZ VC** do **:{deadline}** ili gubiš mjesto na listi! 💼")
            sent += 1
        except Exception:
            failed += 1
    print(f"📨 BIZ VC reminders: {sent} ok, {failed} failed")
    return sent, failed

# ==========================================
# RP & BIZ JOIN BUTTON VIEWS
# ==========================================
def _priority_bump(guild, participants, priority_role_id, new_uid):
    """Try to bump a non-priority user; return bumped uid or None if no room."""
    for uid in reversed(participants):
        m = guild.get_member(uid) if guild else None
        if not m or not any(r.id == priority_role_id for r in m.roles):
            return uid
    return None

class RPJoinButtonView(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    @discord.ui.button(label="Udi na RP listu", style=discord.ButtonStyle.primary, custom_id="rp_join")
    async def join(self, interaction: discord.Interaction, button: discord.ui.Button):
        pass  # (postavke i stanje su sada po serveru: _G)
        try:
            if not _G.rp_event_active:
                await interaction.response.send_message("❌ RP event nije aktivan!", ephemeral=True); return
            if _G.rp_join_button_locked:
                await interaction.response.send_message("🔒 Lista je zaključana!", ephemeral=True); return
            if interaction.user.id in _G.BAN_USERS:
                await interaction.response.send_message("🚫 Baniran/a si.", ephemeral=True); return
            if interaction.user.id in _G.rp_current_participants:
                await interaction.response.send_message("⚠️ Već si na listi!", ephemeral=True); return

            guild = interaction.guild
            member = guild.get_member(interaction.user.id) if guild else None
            nick = member.display_name if member else interaction.user.display_name
            has_priority = bool(_G.RP_PRIORITY_ROLE_ID and member and any(r.id == _G.RP_PRIORITY_ROLE_ID for r in member.roles))

            if len(_G.rp_current_participants) >= _G.RP_MAX_SLOTS:
                if has_priority:
                    bumped = _priority_bump(guild, _G.rp_current_participants, _G.RP_PRIORITY_ROLE_ID, interaction.user.id)
                    if bumped is None:
                        await interaction.response.send_message("❌ Lista je puna i svi imaju priority rol.", ephemeral=True); return
                    _G.rp_current_participants.remove(bumped)
                    _G.rp_current_participants.append(interaction.user.id)
                    _G.rp_participant_names[interaction.user.id] = nick
                    bm = guild.get_member(bumped) if guild else None
                    bn = bm.display_name if bm else _G.rp_participant_names.get(bumped, f"<@{bumped}>")
                    await interaction.response.send_message(f"⭐ Ušao/la priority rolom! **{bn}** izbačen/a.", ephemeral=True)
                    await update_rp_message()
                    ch = bot.get_channel(_G.RP_CHANNEL_ID)
                    if ch: await _list_send('rp', ch, f"⭐ **{nick}** ušao/la priority rolom i izbacio/la **{bn}** s RP liste!")
                else:
                    await interaction.response.send_message(f"❌ Lista je puna ({_G.RP_MAX_SLOTS}/{_G.RP_MAX_SLOTS}).", ephemeral=True)
                return

            _G.rp_current_participants.append(interaction.user.id)
            _G.rp_participant_names[interaction.user.id] = nick
            prefix = "⭐ " if has_priority else ""
            await interaction.response.send_message(f"✅ **{prefix}{nick}** na RP listi! ({len(_G.rp_current_participants)}/{_G.RP_MAX_SLOTS})", ephemeral=True)
            await update_rp_message()
        except Exception as e:
            print(f"❌ rp_join: {e}")
            try: await interaction.response.send_message("❌ Greška. Pokušaj ponovo.", ephemeral=True)
            except Exception: pass

    @discord.ui.button(label="Izađi s RP liste", style=discord.ButtonStyle.danger, custom_id="rp_leave")
    async def leave(self, interaction: discord.Interaction, button: discord.ui.Button):
        pass  # (postavke i stanje su sada po serveru: _G)
        try:
            if not _G.rp_event_active:
                await interaction.response.send_message("❌ Nema aktivnog RP eventa.", ephemeral=True); return
            if _G.rp_join_button_locked:
                await interaction.response.send_message("🔒 Lista je zaključana.", ephemeral=True); return
            if interaction.user.id not in _G.rp_current_participants:
                await interaction.response.send_message("⚠️ Nisi na RP listi!", ephemeral=True); return
            _G.rp_current_participants.remove(interaction.user.id)
            guild = interaction.guild
            member = guild.get_member(interaction.user.id) if guild else None
            nick = member.display_name if member else interaction.user.display_name
            await interaction.response.send_message(f"✅ **{nick}** skinut/a s RP liste.", ephemeral=True)
            await update_rp_message()
        except Exception as e:
            print(f"❌ rp_leave: {e}")
            try: await interaction.response.send_message("❌ Greška.", ephemeral=True)
            except Exception: pass


class BIZJoinButtonView(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    @discord.ui.button(label="Udi na BIZ listu", style=discord.ButtonStyle.success, custom_id="biz_join")
    async def join(self, interaction: discord.Interaction, button: discord.ui.Button):
        pass  # (postavke i stanje su sada po serveru: _G)
        try:
            if not _G.biz_event_active:
                await interaction.response.send_message("❌ BIZ event nije aktivan!", ephemeral=True); return
            if _G.biz_join_button_locked:
                await interaction.response.send_message("🔒 Lista je zaključana!", ephemeral=True); return
            if interaction.user.id in _G.BAN_USERS:
                await interaction.response.send_message("🚫 Baniran/a si.", ephemeral=True); return
            if interaction.user.id in _G.biz_current_participants:
                await interaction.response.send_message("⚠️ Već si na listi!", ephemeral=True); return

            guild = interaction.guild
            member = guild.get_member(interaction.user.id) if guild else None
            nick = member.display_name if member else interaction.user.display_name
            has_priority = bool(_G.BIZ_PRIORITY_ROLE_ID and member and any(r.id == _G.BIZ_PRIORITY_ROLE_ID for r in member.roles))

            if len(_G.biz_current_participants) >= _G.BIZ_MAX_SLOTS:
                if has_priority:
                    bumped = _priority_bump(guild, _G.biz_current_participants, _G.BIZ_PRIORITY_ROLE_ID, interaction.user.id)
                    if bumped is None:
                        await interaction.response.send_message("❌ Lista je puna i svi imaju priority rol.", ephemeral=True); return
                    _G.biz_current_participants.remove(bumped)
                    _G.biz_current_participants.append(interaction.user.id)
                    _G.biz_participant_names[interaction.user.id] = nick
                    bm = guild.get_member(bumped) if guild else None
                    bn = bm.display_name if bm else _G.biz_participant_names.get(bumped, f"<@{bumped}>")
                    await interaction.response.send_message(f"⭐ Ušao/la priority rolom! **{bn}** izbačen/a.", ephemeral=True)
                    await update_biz_message()
                    ch = bot.get_channel(_G.BIZ_CHANNEL_ID)
                    if ch: await _list_send('biz', ch, f"⭐ **{nick}** ušao/la priority rolom i izbacio/la **{bn}** s BIZ liste!")
                else:
                    await interaction.response.send_message(f"❌ Lista je puna ({_G.BIZ_MAX_SLOTS}/{_G.BIZ_MAX_SLOTS}).", ephemeral=True)
                return

            _G.biz_current_participants.append(interaction.user.id)
            _G.biz_participant_names[interaction.user.id] = nick
            prefix = "⭐ " if has_priority else ""
            await interaction.response.send_message(f"✅ **{prefix}{nick}** na BIZ listi! ({len(_G.biz_current_participants)}/{_G.BIZ_MAX_SLOTS})", ephemeral=True)
            await update_biz_message()
        except Exception as e:
            print(f"❌ biz_join: {e}")
            try: await interaction.response.send_message("❌ Greška. Pokušaj ponovo.", ephemeral=True)
            except Exception: pass

    @discord.ui.button(label="Izađi s BIZ liste", style=discord.ButtonStyle.danger, custom_id="biz_leave")
    async def leave(self, interaction: discord.Interaction, button: discord.ui.Button):
        pass  # (postavke i stanje su sada po serveru: _G)
        try:
            if not _G.biz_event_active:
                await interaction.response.send_message("❌ Nema aktivnog BIZ eventa.", ephemeral=True); return
            if _G.biz_join_button_locked:
                await interaction.response.send_message("🔒 Lista je zaključana.", ephemeral=True); return
            if interaction.user.id not in _G.biz_current_participants:
                await interaction.response.send_message("⚠️ Nisi na BIZ listi!", ephemeral=True); return
            _G.biz_current_participants.remove(interaction.user.id)
            guild = interaction.guild
            member = guild.get_member(interaction.user.id) if guild else None
            nick = member.display_name if member else interaction.user.display_name
            await interaction.response.send_message(f"✅ **{nick}** skinut/a s BIZ liste.", ephemeral=True)
            await update_biz_message()
        except Exception as e:
            print(f"❌ biz_leave: {e}")
            try: await interaction.response.send_message("❌ Greška.", ephemeral=True)
            except Exception: pass


# ==========================================
# RP & BIZ SCHEDULERS
# ==========================================
async def _rp_vc_status_refresh_once():
    if _G.rp_event_active and _G.RP_MONITOR_VC_ID and _G.rp_current_event_message:
        await update_rp_message()


@tasks.loop(seconds=1)
async def rp_vc_status_refresh():
    await _for_each_guild(_rp_vc_status_refresh_once)

async def _biz_vc_status_refresh_once():
    if _G.biz_event_active and _G.BIZ_MONITOR_VC_ID and _G.biz_current_event_message:
        await update_biz_message()


@tasks.loop(seconds=1)
async def biz_vc_status_refresh():
    await _for_each_guild(_biz_vc_status_refresh_once)

def _draw_winner(participants, history, blacklist):
    """Pick a random eligible winner. Returns (winner_id, winner_history)."""
    eligible = [uid for uid in participants if uid not in blacklist]
    if not eligible:
        return None, history
    winner_id = random.choice(eligible)
    history.append({"id": winner_id, "time": datetime.now(TIMEZONE).strftime("%d.%m. %H:%M")})
    if len(history) > 5:
        history.pop(0)
    return winner_id, history

async def _run_rp_event(channel):
    """Full RP event flow: start → draw → end (called by scheduler)."""
    pass  # (postavke i stanje su sada po serveru: _G)
    now = datetime.now(TIMEZONE)
    minute = now.minute

    # START
    if minute == _G.RP_START_MINUTE and not _G.rp_event_active:
        _G.rp_event_active = True
        _G.rp_join_button_locked = False
        _archive_event('rp', _G.rp_current_participants, _G.rp_participant_names)
        _G.rp_current_participants = []
        _G.rp_participant_names.clear()
        embed = build_rp_embed()
        view = RPJoinButtonView()
        msg = await _list_send('rp', channel, embed=embed, view=view)
        _G.rp_current_event_message = msg
        await _list_send('rp', channel, f"@everyone 🎭 **RP lista je počela! Prvih {_G.RP_MAX_SLOTS} ulaze na listu! 🎭**")
        print(f"✅ RP Event started at {now.strftime('%H:%M')}")

    # VC REMINDER
    if _G.RP_VC_REMIND_MINUTE is not None and minute == _G.RP_VC_REMIND_MINUTE and _G.rp_event_active:
        await send_rp_vc_reminders()

    # DRAW
    if minute == _G.RP_DRAW_MINUTE and _G.rp_event_active:
        if len(_G.rp_current_participants) == 0:
            await _list_send('rp', channel, "😢 **Nitko nije na RP listi.**")
        else:
            winner_id, _G.rp_winner_history = _draw_winner(_G.rp_current_participants, _G.rp_winner_history, _G.BLACKLIST_USERS)
            if winner_id is None:
                await _list_send('rp', channel, "⚠️ **Nitko nije prihvatljiv za izvlačenje** — svi na blacklisti.")
            else:
                _G.rp_last_winner_id = winner_id
                w = bot.get_user(winner_id)
                wm = w.mention if w else f"<@{winner_id}>"
                await _list_send('rp', channel, f"🎭🎉 **RP pobjednik: {wm}!** 🎭")
        print(f"🎲 RP Draw done at {now.strftime('%H:%M')}")

    # END
    if minute == _G.RP_END_MINUTE and _G.rp_event_active:
        _G.rp_join_button_locked = True
        await update_rp_message()
        guild = channel.guild
        if _G.rp_current_participants:
            name_parts = []
            for uid in _G.rp_current_participants[:_G.RP_MAX_SLOTS]:
                name = _G.rp_participant_names.get(uid)
                if name is None:
                    m = guild.get_member(uid) if guild else None
                    name = m.display_name if m else f"<@{uid}>"
                m = guild.get_member(uid) if guild else None
                star = "⭐ " if (_G.RP_PRIORITY_ROLE_ID and m and any(r.id == _G.RP_PRIORITY_ROLE_ID for r in m.roles)) else ""
                name_parts.append(f"{star}{name}")
            await _list_send('rp', channel, f"**RP Lista je:**\n{', '.join(name_parts)}")
        _G.rp_event_active = False
        _G.rp_join_button_locked = False
        _archive_event('rp', _G.rp_current_participants, _G.rp_participant_names)
        _G.rp_current_participants = []
        _G.rp_participant_names.clear()
        await _disable_rp_event_message()
        _list_schedule_cleanup('rp')
        print(f"🏁 RP Event finished at {now.strftime('%H:%M')}")

async def _run_biz_event(channel):
    """Full BIZ event flow."""
    pass  # (postavke i stanje su sada po serveru: _G)
    now = datetime.now(TIMEZONE)
    minute = now.minute

    if minute == _G.BIZ_START_MINUTE and not _G.biz_event_active:
        _G.biz_event_active = True
        _G.biz_join_button_locked = False
        _archive_event('biz', _G.biz_current_participants, _G.biz_participant_names)
        _G.biz_current_participants = []
        _G.biz_participant_names.clear()
        embed = build_biz_embed()
        view = BIZJoinButtonView()
        msg = await _list_send('biz', channel, embed=embed, view=view)
        _G.biz_current_event_message = msg
        await _list_send('biz', channel, f"@everyone 💼 **BIZ lista je počela! Prvih {_G.BIZ_MAX_SLOTS} ulaze! 💼**")
        print(f"✅ BIZ Event started at {now.strftime('%H:%M')}")

    if _G.BIZ_VC_REMIND_MINUTE is not None and minute == _G.BIZ_VC_REMIND_MINUTE and _G.biz_event_active:
        await send_biz_vc_reminders()

    if minute == _G.BIZ_DRAW_MINUTE and _G.biz_event_active:
        if len(_G.biz_current_participants) == 0:
            await _list_send('biz', channel, "😢 **Nitko nije na BIZ listi.**")
        else:
            winner_id, _G.biz_winner_history = _draw_winner(_G.biz_current_participants, _G.biz_winner_history, _G.BLACKLIST_USERS)
            if winner_id is None:
                await _list_send('biz', channel, "⚠️ **Nitko nije prihvatljiv za izvlačenje** — svi na blacklisti.")
            else:
                _G.biz_last_winner_id = winner_id
                w = bot.get_user(winner_id)
                wm = w.mention if w else f"<@{winner_id}>"
                await _list_send('biz', channel, f"💼🎉 **BIZ pobjednik: {wm}!** 💼")
        print(f"🎲 BIZ Draw done at {now.strftime('%H:%M')}")

    if minute == _G.BIZ_END_MINUTE and _G.biz_event_active:
        _G.biz_join_button_locked = True
        await update_biz_message()
        guild = channel.guild
        if _G.biz_current_participants:
            name_parts = []
            for uid in _G.biz_current_participants[:_G.BIZ_MAX_SLOTS]:
                name = _G.biz_participant_names.get(uid)
                if name is None:
                    m = guild.get_member(uid) if guild else None
                    name = m.display_name if m else f"<@{uid}>"
                m = guild.get_member(uid) if guild else None
                star = "⭐ " if (_G.BIZ_PRIORITY_ROLE_ID and m and any(r.id == _G.BIZ_PRIORITY_ROLE_ID for r in m.roles)) else ""
                name_parts.append(f"{star}{name}")
            await _list_send('biz', channel, f"**BIZ Lista je:**\n{', '.join(name_parts)}")
        _G.biz_event_active = False
        _G.biz_join_button_locked = False
        _archive_event('biz', _G.biz_current_participants, _G.biz_participant_names)
        _G.biz_current_participants = []
        _G.biz_participant_names.clear()
        await _disable_biz_event_message()
        _list_schedule_cleanup('biz')
        print(f"🏁 BIZ Event finished at {now.strftime('%H:%M')}")

async def _rp_event_scheduler_once():
    try:
        if _G.RP_CHANNEL_ID == 0:
            return
        now = datetime.now(TIMEZONE)
        hour, minute = now.hour, now.minute
        channel = await _get_channel(_G.RP_CHANNEL_ID)
        if not channel:
            print(f"❌ RP Channel {_G.RP_CHANNEL_ID} not found!")
            return
        # Ako event već traje, nastavi ga pratiti čak i ako sat više nije u RP_HOURS
        if _G.rp_event_active:
            await _run_rp_event(channel)
            return
        if not _G.RP_HOURS or hour not in _G.RP_HOURS:
            return
        # 5-min reminder before start
        reminder_minute = (_G.RP_START_MINUTE - 5) % 60
        if minute == reminder_minute:
            await _list_send('rp', channel, "⏳ **RP lista počinje za 5 minuta — budite spremni! 🎭**")
        await _run_rp_event(channel)
    except Exception as e:
        print(f"❌ rp_event_scheduler error: {e}")


@tasks.loop(minutes=1)
async def rp_event_scheduler():
    await _for_each_guild(_rp_event_scheduler_once)

async def _biz_event_scheduler_once():
    try:
        if _G.BIZ_CHANNEL_ID == 0:
            return
        now = datetime.now(TIMEZONE)
        hour, minute = now.hour, now.minute
        channel = await _get_channel(_G.BIZ_CHANNEL_ID)
        if not channel:
            print(f"❌ BIZ Channel {_G.BIZ_CHANNEL_ID} not found!")
            return
        # Ako event već traje, nastavi ga pratiti čak i ako sat više nije u BIZ_HOURS
        if _G.biz_event_active:
            await _run_biz_event(channel)
            return
        if not _G.BIZ_HOURS or hour not in _G.BIZ_HOURS:
            return
        reminder_minute = (_G.BIZ_START_MINUTE - 5) % 60
        if minute == reminder_minute:
            await _list_send('biz', channel, "⏳ **BIZ lista počinje za 5 minuta — budite spremni! 💼**")
        await _run_biz_event(channel)
    except Exception as e:
        print(f"❌ biz_event_scheduler error: {e}")


@tasks.loop(minutes=1)
async def biz_event_scheduler():
    await _for_each_guild(_biz_event_scheduler_once)


# ==========================================
# RP SETUP — MODALS & VIEW
# ==========================================
class RPSetupModal(discord.ui.Modal, title="⚙️ RP Konfiguracija"):
    def __init__(self, guild_id: int):
        super().__init__(title=f"⚙️ {family_name(guild_id)} — RP"[:45])
        self.guild_id = guild_id
        self.kanal_id = discord.ui.TextInput(
            label="Kanal ID za RP event",
            placeholder="Desni klik na kanal → Kopiraj ID",
            default=str(_G.RP_CHANNEL_ID) if _G.RP_CHANNEL_ID != 0 else "",
            required=False, max_length=25,
        )
        self.vremena = discord.ui.TextInput(
            label="Start i kraj (dvije minute, razmak)",
            placeholder="npr. 25 40",
            default=f"{_G.RP_START_MINUTE} {_G.RP_END_MINUTE}",
            required=False, max_length=10,
        )
        self.izvlacenje = discord.ui.TextInput(
            label="Izvlačenje (minuta između starta i kraja)",
            placeholder="npr. 35",
            default=str(_G.RP_DRAW_MINUTE),
            required=False, max_length=3,
        )
        self.slotovi = discord.ui.TextInput(
            label="Max slotova (1–100)",
            placeholder="npr. 10",
            default=str(_G.RP_MAX_SLOTS),
            required=False, max_length=3,
        )
        self.vc_remind = discord.ui.TextInput(
            label="VC podsjetnik (minuta) — prazno = isključeno",
            placeholder="npr. 32 — prazno za isključiti",
            default=str(_G.RP_VC_REMIND_MINUTE) if _G.RP_VC_REMIND_MINUTE is not None else "",
            required=False, max_length=3,
        )
        for item in [self.kanal_id, self.vremena, self.izvlacenje, self.slotovi, self.vc_remind]:
            self.add_item(item)

    async def on_submit(self, interaction: discord.Interaction):
        pass  # (postavke i stanje su sada po serveru: _G)
        guild = bot.get_guild(self.guild_id)
        errors, applied = [], []

        raw_ch = self.kanal_id.value.strip()
        new_channel_id = None
        if raw_ch:
            try:
                cid = int(raw_ch)
                ch = guild.get_channel(cid) if guild else None
                if ch is None: errors.append("❌ Kanal s tim ID-om nije pronađen.")
                else: new_channel_id = cid
            except ValueError: errors.append("❌ Kanal ID mora biti broj.")

        new_start = new_end = None
        raw_vr = self.vremena.value.strip()
        if raw_vr:
            parts = raw_vr.split()
            if len(parts) != 2: errors.append("❌ Vremena: upiši dva broja (npr. `25 40`).")
            else:
                try:
                    s, e = int(parts[0]), int(parts[1])
                    if not (0 <= s <= 59 and 0 <= e <= 59): errors.append("❌ Vremena: minute moraju biti 0–59.")
                    elif s == e: errors.append("❌ Vremena: start i kraj ne mogu biti isti.")
                    elif _G.rp_event_active: errors.append("⚠️ Ne možeš mijenjati dok event traje.")
                    else: new_start, new_end = s, e
                except ValueError: errors.append("❌ Vremena: upiši dva broja.")

        eff_start = new_start if new_start is not None else _G.RP_START_MINUTE
        eff_end   = new_end   if new_end   is not None else _G.RP_END_MINUTE

        new_draw = None
        raw_dr = self.izvlacenje.value.strip()
        if raw_dr:
            try:
                d = int(raw_dr)
                if not (0 <= d <= 59): errors.append("❌ Izvlačenje: minuta mora biti 0–59.")
                else:
                    # Cross-hour support: if end < start, event spans midnight/hour boundary
                    if eff_end > eff_start:
                        valid_draw = eff_start < d < eff_end
                    else:
                        valid_draw = d > eff_start or d < eff_end
                    if not valid_draw:
                        errors.append(f"❌ Izvlačenje mora biti između :{str(eff_start).zfill(2)} i :{str(eff_end).zfill(2)}.")
                    elif _G.rp_event_active: errors.append("⚠️ Ne možeš mijenjati dok event traje.")
                    else: new_draw = d
            except ValueError: errors.append("❌ Izvlačenje: upiši broj.")

        new_slots = None
        raw_sl = self.slotovi.value.strip()
        if raw_sl:
            try:
                sl = int(raw_sl)
                if not (1 <= sl <= 100): errors.append("❌ Slotovi: 1–100.")
                elif _G.rp_event_active: errors.append("⚠️ Ne možeš mijenjati dok event traje.")
                else: new_slots = sl
            except ValueError: errors.append("❌ Slotovi: upiši broj.")

        new_vc = -1
        raw_vc = self.vc_remind.value.strip()
        if raw_vc:
            try:
                vr = int(raw_vc)
                if not (0 <= vr <= 59): errors.append("❌ VC podsjetnik: 0–59.")
                else: new_vc = vr
            except ValueError: errors.append("❌ VC podsjetnik: upiši broj ili ostavi prazno.")
        else:
            new_vc = None

        if errors:
            await interaction.response.send_message("⚠️ **Greške:**\n" + "\n".join(errors), ephemeral=True)
            return

        if new_channel_id is not None:
            _G.RP_CHANNEL_ID = new_channel_id; applied.append(f"📡 Kanal: <#{_G.RP_CHANNEL_ID}>")
        if new_start is not None:
            _G.RP_START_MINUTE, _G.RP_END_MINUTE = new_start, new_end
            applied.append(f"⏰ Start/kraj: :{str(new_start).zfill(2)} → :{str(new_end).zfill(2)}")
        if new_draw is not None:
            _G.RP_DRAW_MINUTE = new_draw; applied.append(f"🎲 Izvlačenje: :{str(new_draw).zfill(2)}")
        if new_slots is not None:
            _G.RP_MAX_SLOTS = new_slots; applied.append(f"👥 Max slotova: {new_slots}")
        if new_vc != -1:
            if new_vc is None and _G.RP_VC_REMIND_MINUTE is not None:
                _G.RP_VC_REMIND_MINUTE = None; applied.append("🎙️ VC podsjetnik: isključen")
            elif new_vc is not None:
                _G.RP_VC_REMIND_MINUTE = new_vc; applied.append(f"🎙️ VC podsjetnik: :{str(new_vc).zfill(2)}")
        if applied:
            save_settings()

        await interaction.response.send_message(
            ("✅ **Primijenjeno:**\n" + "\n".join(applied)) if applied else "Nije promijenjeno ništa.",
            ephemeral=True,
        )

class RPHoursModal(discord.ui.Modal, title="📅 RP Event — Sati (max 3 puta/dan)"):
    def __init__(self):
        super().__init__()
        current = " ".join(str(h) for h in sorted(_G.RP_HOURS)) if _G.RP_HOURS else ""
        self.sati = discord.ui.TextInput(
            label="Sati (24h format, razmak između, max 3)",
            placeholder="npr. 12 18 22 — prazno za isključiti sve",
            default=current,
            required=False, max_length=15,
        )
        self.add_item(self.sati)

    async def on_submit(self, interaction: discord.Interaction):
        pass  # (postavke i stanje su sada po serveru: _G)
        raw = self.sati.value.strip()
        if not raw:
            _G.RP_HOURS = []
            save_settings()
            await interaction.response.send_message("✅ RP sati obrisani — event neće se pokretati automatski.", ephemeral=True)
            return
        parts = raw.split()
        if len(parts) > 3:
            await interaction.response.send_message("❌ Maksimalno 3 sata za RP event.", ephemeral=True); return
        try:
            hours = [int(h) for h in parts]
            if not all(0 <= h <= 23 for h in hours):
                await interaction.response.send_message("❌ Sati moraju biti 0–23.", ephemeral=True); return
            if len(hours) != len(set(hours)):
                await interaction.response.send_message("❌ Sati se ne smiju ponavljati.", ephemeral=True); return
            _G.RP_HOURS = hours
            save_settings()
            hrs = ", ".join(f"**{h:02d}:XX**" for h in sorted(_G.RP_HOURS))
            await interaction.response.send_message(f"✅ RP sati postavljeni: {hrs}", ephemeral=True)
        except ValueError:
            await interaction.response.send_message("❌ Upiši samo brojeve (npr. `12 18 22`).", ephemeral=True)

class RPPriorityRoleModal(discord.ui.Modal, title="⭐ RP Priority Rola"):
    def __init__(self, guild_id: int):
        super().__init__()
        self.guild_id = guild_id
        self.role_id = discord.ui.TextInput(
            label="ID priority role — prazno = ukloni",
            placeholder="Desni klik na rolu → Kopiraj ID",
            default=str(_G.RP_PRIORITY_ROLE_ID) if _G.RP_PRIORITY_ROLE_ID else "",
            required=False, max_length=25,
        )
        self.add_item(self.role_id)

    async def on_submit(self, interaction: discord.Interaction):
        pass  # (postavke i stanje su sada po serveru: _G)
        guild = bot.get_guild(self.guild_id)
        raw = self.role_id.value.strip()
        if not raw:
            _G.RP_PRIORITY_ROLE_ID = None; save_settings()
            await interaction.response.send_message("✅ RP priority rola uklonjena.", ephemeral=True); return
        try:
            rid = int(raw)
            role = guild.get_role(rid) if guild else None
            if role is None:
                await interaction.response.send_message("❌ Rola nije pronađena.", ephemeral=True); return
            _G.RP_PRIORITY_ROLE_ID = rid; save_settings()
            await interaction.response.send_message(f"✅ RP priority rola: **{role.name}**", ephemeral=True)
        except ValueError:
            await interaction.response.send_message("❌ ID mora biti broj.", ephemeral=True)

class RPMonitorVCModal(discord.ui.Modal, title="🎙️ RP VC Lampice"):
    def __init__(self, guild_id: int):
        super().__init__()
        self.guild_id = guild_id
        self.vc_id = discord.ui.TextInput(
            label="Voice kanal ID — prazno = isključi",
            placeholder="Desni klik na voice kanal → Kopiraj ID",
            default=str(_G.RP_MONITOR_VC_ID) if _G.RP_MONITOR_VC_ID else "",
            required=False, max_length=25,
        )
        self.add_item(self.vc_id)

    async def on_submit(self, interaction: discord.Interaction):
        pass  # (postavke i stanje su sada po serveru: _G)
        guild = bot.get_guild(self.guild_id)
        raw = self.vc_id.value.strip()
        if not raw:
            _G.RP_MONITOR_VC_ID = None; save_settings()
            await interaction.response.send_message("✅ RP VC lampice isključene.", ephemeral=True); return
        try:
            vid = int(raw)
            vc = guild.get_channel(vid) if guild else None
            if vc is None or not isinstance(vc, discord.VoiceChannel):
                await interaction.response.send_message("❌ Voice kanal nije pronađen.", ephemeral=True); return
            _G.RP_MONITOR_VC_ID = vid; save_settings()
            await interaction.response.send_message(f"✅ RP VC lampice: **{vc.name}**  🟢 = u kanalu  🔴 = nije", ephemeral=True)
        except ValueError:
            await interaction.response.send_message("❌ ID mora biti broj.", ephemeral=True)

class RPSetupView(discord.ui.View):
    def __init__(self, guild_id: int, author_id: int):
        super().__init__(timeout=600)
        self.guild_id = guild_id
        self.author_id = author_id

    def _check(self, interaction: discord.Interaction) -> bool:
        return interaction.user.id == self.author_id

    @discord.ui.button(label="🔧 Konfiguracija", style=discord.ButtonStyle.primary)
    async def config(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not self._check(interaction):
            await interaction.response.send_message("❌ Samo pokretač /rp_setup može koristiti ovo.", ephemeral=True); return
        await interaction.response.send_modal(RPSetupModal(self.guild_id))

    @discord.ui.button(label="📅 Sati", style=discord.ButtonStyle.primary)
    async def hours(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not self._check(interaction):
            await interaction.response.send_message("❌ Samo pokretač /rp_setup može koristiti ovo.", ephemeral=True); return
        await interaction.response.send_modal(RPHoursModal())

    @discord.ui.button(label="⭐ Priority rola", style=discord.ButtonStyle.secondary)
    async def priority(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not self._check(interaction):
            await interaction.response.send_message("❌ Samo pokretač /rp_setup može koristiti ovo.", ephemeral=True); return
        await interaction.response.send_modal(RPPriorityRoleModal(self.guild_id))

    @discord.ui.button(label="🎙️ VC lampice", style=discord.ButtonStyle.secondary)
    async def vc(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not self._check(interaction):
            await interaction.response.send_message("❌ Samo pokretač /rp_setup može koristiti ovo.", ephemeral=True); return
        await interaction.response.send_modal(RPMonitorVCModal(self.guild_id))


# ==========================================
# BIZ SETUP — MODALS & VIEW
# ==========================================
def _parse_biz_time_token(token):
    """Return (hour, minute, is_full_time); accepts HH:MM, HHMM, or MM."""
    token = token.strip()
    if ":" in token:
        parts = token.split(":")
        if len(parts) != 2:
            raise ValueError
        hour, minute = map(int, parts)
        if not (0 <= hour <= 23 and 0 <= minute <= 59):
            raise ValueError
        return hour, minute, True
    if len(token) == 4 and token.isdigit():
        hour, minute = int(token[:2]), int(token[2:])
        if not (0 <= hour <= 23 and 0 <= minute <= 59):
            raise ValueError
        return hour, minute, True
    minute = int(token)
    if not 0 <= minute <= 59:
        raise ValueError
    return None, minute, False


class BIZSetupModal(discord.ui.Modal, title="⚙️ BIZ Konfiguracija"):
    def __init__(self, guild_id: int):
        super().__init__(title=f"⚙️ {family_name(guild_id)} — BIZ"[:45])
        self.guild_id = guild_id
        self.initial_draw = str(_G.BIZ_DRAW_MINUTE)
        self.kanal_id = discord.ui.TextInput(
            label="Kanal ID za BIZ event",
            placeholder="Desni klik na kanal → Kopiraj ID",
            default=str(_G.BIZ_CHANNEL_ID) if _G.BIZ_CHANNEL_ID != 0 else "",
            required=False, max_length=25,
        )
        self.vremena = discord.ui.TextInput(
            label="Start i kraj (MM MM ili HH:MM HH:MM)",
            placeholder="npr. 00:50 01:05 (ili 50 5)",
            default=f"{_G.BIZ_START_MINUTE} {_G.BIZ_END_MINUTE}",
            required=False, max_length=20,
        )
        self.izvlacenje = discord.ui.TextInput(
            label="Izvlačenje (minuta između starta i kraja)",
            placeholder="npr. 35",
            default=str(_G.BIZ_DRAW_MINUTE),
            required=False, max_length=3,
        )
        self.slotovi = discord.ui.TextInput(
            label="Max slotova (1–100)",
            placeholder="npr. 10",
            default=str(_G.BIZ_MAX_SLOTS),
            required=False, max_length=3,
        )
        self.vc_remind = discord.ui.TextInput(
            label="VC podsjetnik (minuta) — prazno = isključeno",
            placeholder="npr. 32 — prazno za isključiti",
            default=str(_G.BIZ_VC_REMIND_MINUTE) if _G.BIZ_VC_REMIND_MINUTE is not None else "",
            required=False, max_length=3,
        )
        for item in [self.kanal_id, self.vremena, self.izvlacenje, self.slotovi, self.vc_remind]:
            self.add_item(item)

    async def on_submit(self, interaction: discord.Interaction):
        pass  # (postavke i stanje su sada po serveru: _G)
        guild = bot.get_guild(self.guild_id)
        errors, applied = [], []

        raw_ch = self.kanal_id.value.strip()
        new_channel_id = None
        if raw_ch:
            try:
                cid = int(raw_ch)
                ch = guild.get_channel(cid) if guild else None
                if ch is None: errors.append("❌ Kanal s tim ID-om nije pronađen.")
                else: new_channel_id = cid
            except ValueError: errors.append("❌ Kanal ID mora biti broj.")

        new_start = new_end = None
        new_start_hour = None
        new_biz_hours = None
        new_duration = None
        raw_vr = self.vremena.value.strip()
        if raw_vr:
            normalized_vr = (
                raw_vr.replace("→", " ")
                .replace("—", " ")
                .replace("–", " ")
                .replace("-", " ")
            )
            parts = normalized_vr.split()
            if len(parts) == 3 and parts[1].lower() in ("do", "to"):
                parts = [parts[0], parts[2]]
            if len(parts) != 2:
                errors.append("❌ Vremena: upiši `MM MM` ili `HH:MM HH:MM` (npr. `00:50 01:05`).")
            else:
                try:
                    start_hour, s, start_is_clock = _parse_biz_time_token(parts[0])
                    end_hour, e, end_is_clock = _parse_biz_time_token(parts[1])
                    if start_is_clock != end_is_clock:
                        errors.append("❌ Upiši oba vremena kao `HH:MM` ili obje minute kao `MM MM`.")
                    else:
                        if start_is_clock:
                            duration = (end_hour * 60 + e - (start_hour * 60 + s)) % (24 * 60)
                            if not (2 <= duration <= 59):
                                errors.append("❌ BIZ raspon mora trajati 2–59 minuta.")
                            else:
                                new_start_hour = start_hour
                                new_duration = duration
                        else:
                            duration = (e - s) % 60
                            if not (2 <= duration <= 59):
                                errors.append("❌ BIZ raspon mora trajati 2–59 minuta.")
                            else:
                                new_duration = duration

                        if not errors:
                            if _G.biz_event_active:
                                errors.append("⚠️ Ne možeš mijenjati dok event traje.")
                            else:
                                new_start, new_end = s, e
                                if new_start_hour is not None and new_start_hour not in _G.BIZ_HOURS:
                                    if len(_G.BIZ_HOURS) >= 2:
                                        hours_text = ", ".join(f"{h:02d}:XX" for h in sorted(_G.BIZ_HOURS))
                                        errors.append(
                                            f"❌ Već su postavljena dva BIZ sata ({hours_text}). "
                                            "Ukloni jedan preko gumba za sate pa ponovi."
                                        )
                                    else:
                                        new_biz_hours = list(_G.BIZ_HOURS) + [new_start_hour]
                except (ValueError, TypeError):
                    errors.append("❌ Neispravno vrijeme. Koristi `00:50 01:05`, `0050 0105` ili `50 5`.")

        eff_start = new_start if new_start is not None else _G.BIZ_START_MINUTE
        eff_end   = new_end   if new_end   is not None else _G.BIZ_END_MINUTE
        eff_duration = new_duration if new_duration is not None else (eff_end - eff_start) % 60

        new_draw = None
        draw_auto_adjusted = False
        raw_dr = self.izvlacenje.value.strip()
        if raw_dr:
            try:
                d = int(raw_dr)
                if not (0 <= d <= 59): errors.append("❌ Izvlačenje: 0–59.")
                else:
                    draw_offset = (d - eff_start) % 60
                    valid_draw = 0 < draw_offset < eff_duration
                    if not valid_draw:
                        if new_start is not None and raw_dr == self.initial_draw:
                            new_draw = (eff_start + eff_duration // 2) % 60
                            draw_auto_adjusted = True
                        else:
                            errors.append(
                                f"❌ Izvlačenje mora biti unutar raspona :{eff_start:02d}–:{eff_end:02d}."
                            )
                    elif _G.biz_event_active: errors.append("⚠️ Ne možeš mijenjati dok event traje.")
                    else: new_draw = d
            except ValueError: errors.append("❌ Upiši broj.")
        elif new_start is not None and not (0 < (_G.BIZ_DRAW_MINUTE - eff_start) % 60 < eff_duration):
            new_draw = (eff_start + eff_duration // 2) % 60
            draw_auto_adjusted = True

        new_slots = None
        raw_sl = self.slotovi.value.strip()
        if raw_sl:
            try:
                sl = int(raw_sl)
                if not (1 <= sl <= 100): errors.append("❌ Slotovi: 1–100.")
                elif _G.biz_event_active: errors.append("⚠️ Ne možeš mijenjati dok event traje.")
                else: new_slots = sl
            except ValueError: errors.append("❌ Upiši broj.")

        new_vc = -1
        raw_vc = self.vc_remind.value.strip()
        if raw_vc:
            try:
                vr = int(raw_vc)
                if not (0 <= vr <= 59): errors.append("❌ VC podsjetnik: 0–59.")
                else: new_vc = vr
            except ValueError: errors.append("❌ Upiši broj ili ostavi prazno.")
        else:
            new_vc = None

        if errors:
            await interaction.response.send_message("⚠️ **Greške:**\n" + "\n".join(errors), ephemeral=True)
            return

        if new_channel_id is not None:
            _G.BIZ_CHANNEL_ID = new_channel_id; applied.append(f"📡 Kanal: <#{_G.BIZ_CHANNEL_ID}>")
        if new_start is not None:
            _G.BIZ_START_MINUTE, _G.BIZ_END_MINUTE = new_start, new_end
            if new_start_hour is not None:
                end_hour = (new_start_hour * 60 + new_start + new_duration) // 60 % 24
                applied.append(
                    f"⏰ Start/kraj: {new_start_hour:02d}:{new_start:02d} → {end_hour:02d}:{new_end:02d}"
                )
            else:
                applied.append(f"⏰ Start/kraj: :{new_start:02d} → :{new_end:02d}")
        if new_biz_hours is not None:
            _G.BIZ_HOURS = new_biz_hours
            hours_text = ", ".join(f"{h:02d}:XX" for h in sorted(_G.BIZ_HOURS))
            applied.append(f"📅 Sat početka dodan u BIZ raspored: {hours_text}")
        if new_draw is not None:
            _G.BIZ_DRAW_MINUTE = new_draw
            suffix = " (automatski prilagođeno rasponu)" if draw_auto_adjusted else ""
            applied.append(f"🎲 Izvlačenje: :{new_draw:02d}{suffix}")
        if new_slots is not None:
            _G.BIZ_MAX_SLOTS = new_slots; applied.append(f"👥 Max slotova: {new_slots}")
        if new_vc != -1:
            if new_vc is None and _G.BIZ_VC_REMIND_MINUTE is not None:
                _G.BIZ_VC_REMIND_MINUTE = None; applied.append("🎙️ VC podsjetnik: isključen")
            elif new_vc is not None:
                _G.BIZ_VC_REMIND_MINUTE = new_vc; applied.append(f"🎙️ VC podsjetnik: :{str(new_vc).zfill(2)}")
        if applied:
            save_settings()

        await interaction.response.send_message(
            ("✅ **Primijenjeno:**\n" + "\n".join(applied)) if applied else "Nije promijenjeno ništa.",
            ephemeral=True,
        )

class BIZHoursModal(discord.ui.Modal, title="📅 BIZ Event — Sati (max 2 puta/dan)"):
    def __init__(self):
        super().__init__()
        current = " ".join(str(h) for h in sorted(_G.BIZ_HOURS)) if _G.BIZ_HOURS else ""
        self.sati = discord.ui.TextInput(
            label="Sati (24h format, razmak između, max 2)",
            placeholder="npr. 14 20 — prazno za isključiti",
            default=current,
            required=False, max_length=10,
        )
        self.add_item(self.sati)

    async def on_submit(self, interaction: discord.Interaction):
        pass  # (postavke i stanje su sada po serveru: _G)
        raw = self.sati.value.strip()
        if not raw:
            _G.BIZ_HOURS = []; save_settings()
            await interaction.response.send_message("✅ BIZ sati obrisani — event neće se pokretati automatski.", ephemeral=True); return
        parts = raw.split()
        if len(parts) > 2:
            await interaction.response.send_message("❌ Maksimalno 2 sata za BIZ event.", ephemeral=True); return
        try:
            hours = [int(h) for h in parts]
            if not all(0 <= h <= 23 for h in hours):
                await interaction.response.send_message("❌ Sati moraju biti 0–23.", ephemeral=True); return
            if len(hours) != len(set(hours)):
                await interaction.response.send_message("❌ Sati se ne smiju ponavljati.", ephemeral=True); return
            _G.BIZ_HOURS = hours; save_settings()
            hrs = ", ".join(f"**{h:02d}:XX**" for h in sorted(_G.BIZ_HOURS))
            await interaction.response.send_message(f"✅ BIZ sati postavljeni: {hrs}", ephemeral=True)
        except ValueError:
            await interaction.response.send_message("❌ Upiši samo brojeve (npr. `14 20`).", ephemeral=True)

class BIZPriorityRoleModal(discord.ui.Modal, title="⭐ BIZ Priority Rola"):
    def __init__(self, guild_id: int):
        super().__init__()
        self.guild_id = guild_id
        self.role_id = discord.ui.TextInput(
            label="ID priority role — prazno = ukloni",
            placeholder="Desni klik na rolu → Kopiraj ID",
            default=str(_G.BIZ_PRIORITY_ROLE_ID) if _G.BIZ_PRIORITY_ROLE_ID else "",
            required=False, max_length=25,
        )
        self.add_item(self.role_id)

    async def on_submit(self, interaction: discord.Interaction):
        pass  # (postavke i stanje su sada po serveru: _G)
        guild = bot.get_guild(self.guild_id)
        raw = self.role_id.value.strip()
        if not raw:
            _G.BIZ_PRIORITY_ROLE_ID = None; save_settings()
            await interaction.response.send_message("✅ BIZ priority rola uklonjena.", ephemeral=True); return
        try:
            rid = int(raw)
            role = guild.get_role(rid) if guild else None
            if role is None:
                await interaction.response.send_message("❌ Rola nije pronađena.", ephemeral=True); return
            _G.BIZ_PRIORITY_ROLE_ID = rid; save_settings()
            await interaction.response.send_message(f"✅ BIZ priority rola: **{role.name}**", ephemeral=True)
        except ValueError:
            await interaction.response.send_message("❌ ID mora biti broj.", ephemeral=True)

class BIZMonitorVCModal(discord.ui.Modal, title="🎙️ BIZ VC Lampice"):
    def __init__(self, guild_id: int):
        super().__init__()
        self.guild_id = guild_id
        self.vc_id = discord.ui.TextInput(
            label="Voice kanal ID — prazno = isključi",
            placeholder="Desni klik na voice kanal → Kopiraj ID",
            default=str(_G.BIZ_MONITOR_VC_ID) if _G.BIZ_MONITOR_VC_ID else "",
            required=False, max_length=25,
        )
        self.add_item(self.vc_id)

    async def on_submit(self, interaction: discord.Interaction):
        pass  # (postavke i stanje su sada po serveru: _G)
        guild = bot.get_guild(self.guild_id)
        raw = self.vc_id.value.strip()
        if not raw:
            _G.BIZ_MONITOR_VC_ID = None; save_settings()
            await interaction.response.send_message("✅ BIZ VC lampice isključene.", ephemeral=True); return
        try:
            vid = int(raw)
            vc = guild.get_channel(vid) if guild else None
            if vc is None or not isinstance(vc, discord.VoiceChannel):
                await interaction.response.send_message("❌ Voice kanal nije pronađen.", ephemeral=True); return
            _G.BIZ_MONITOR_VC_ID = vid; save_settings()
            await interaction.response.send_message(f"✅ BIZ VC lampice: **{vc.name}**  🟢 = u kanalu  🔴 = nije", ephemeral=True)
        except ValueError:
            await interaction.response.send_message("❌ ID mora biti broj.", ephemeral=True)

class BIZSetupView(discord.ui.View):
    def __init__(self, guild_id: int, author_id: int):
        super().__init__(timeout=600)
        self.guild_id = guild_id
        self.author_id = author_id

    def _check(self, interaction: discord.Interaction) -> bool:
        return interaction.user.id == self.author_id

    @discord.ui.button(label="🔧 Konfiguracija", style=discord.ButtonStyle.primary)
    async def config(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not self._check(interaction):
            await interaction.response.send_message("❌ Samo pokretač /biz_setup može koristiti ovo.", ephemeral=True); return
        await interaction.response.send_modal(BIZSetupModal(self.guild_id))

    @discord.ui.button(label="📅 Sati", style=discord.ButtonStyle.primary)
    async def hours(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not self._check(interaction):
            await interaction.response.send_message("❌ Samo pokretač /biz_setup može koristiti ovo.", ephemeral=True); return
        await interaction.response.send_modal(BIZHoursModal())

    @discord.ui.button(label="⭐ Priority rola", style=discord.ButtonStyle.secondary)
    async def priority(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not self._check(interaction):
            await interaction.response.send_message("❌ Samo pokretač /biz_setup može koristiti ovo.", ephemeral=True); return
        await interaction.response.send_modal(BIZPriorityRoleModal(self.guild_id))

    @discord.ui.button(label="🎙️ VC lampice", style=discord.ButtonStyle.secondary)
    async def vc(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not self._check(interaction):
            await interaction.response.send_message("❌ Samo pokretač /biz_setup može koristiti ovo.", ephemeral=True); return
        await interaction.response.send_modal(BIZMonitorVCModal(self.guild_id))


# ==========================================
# RP & BIZ SLASH COMMANDS
# ==========================================

@bot.tree.command(name="rp_setup", description="Interaktivni setup wizard za RP event (3x/dan).")
@app_commands.default_permissions(administrator=True)
async def setuprp(interaction: discord.Interaction):
    ch = bot.get_channel(_G.RP_CHANNEL_ID)
    ch_val = ch.mention if ch else "❌ Nije postavljen"
    pr = interaction.guild.get_role(_G.RP_PRIORITY_ROLE_ID) if _G.RP_PRIORITY_ROLE_ID else None
    pr_val = pr.mention if pr else "*nije postavljen*"
    mvc = interaction.guild.get_channel(_G.RP_MONITOR_VC_ID) if _G.RP_MONITOR_VC_ID else None
    mvc_val = f"**{mvc.name}**" if mvc else "*isključeno*"
    vc_val = f":{str(_G.RP_VC_REMIND_MINUTE).zfill(2)}" if _G.RP_VC_REMIND_MINUTE is not None else "*isključen*"
    hrs_val = ", ".join(f"{h:02d}:XX" for h in sorted(_G.RP_HOURS)) if _G.RP_HOURS else "*nije postavljeno*"

    embed = NHEmbed(title=f"⚙️ {family_name()} — RP Setup", color=NH_CREAM,
        description="Klikni gumbe ispod za postavljanje RP eventa.")
    embed.add_field(name="📡 Kanal", value=ch_val, inline=True)
    embed.add_field(name="⏰ Start/kraj", value=f":{str(_G.RP_START_MINUTE).zfill(2)} → :{str(_G.RP_END_MINUTE).zfill(2)}", inline=True)
    embed.add_field(name="🎲 Izvlačenje", value=f":{str(_G.RP_DRAW_MINUTE).zfill(2)}", inline=True)
    embed.add_field(name="👥 Max slotova", value=str(_G.RP_MAX_SLOTS), inline=True)
    embed.add_field(name="📅 Sati (3x/dan)", value=hrs_val, inline=True)
    embed.add_field(name="🎙️ VC podsjetnik", value=vc_val, inline=True)
    embed.add_field(name="⭐ Priority rola", value=pr_val, inline=True)
    embed.add_field(name="🎙️ VC lampice", value=mvc_val, inline=True)
    embed.set_footer(text="Vidljivo samo tebi")
    await interaction.response.send_message(embed=embed, view=RPSetupView(interaction.guild.id, interaction.user.id), ephemeral=True)

@bot.tree.command(name="biz_setup", description="Interaktivni setup wizard za BIZ event (2x/dan).")
@app_commands.default_permissions(administrator=True)
async def setupbiz(interaction: discord.Interaction):
    ch = bot.get_channel(_G.BIZ_CHANNEL_ID)
    ch_val = ch.mention if ch else "❌ Nije postavljen"
    pr = interaction.guild.get_role(_G.BIZ_PRIORITY_ROLE_ID) if _G.BIZ_PRIORITY_ROLE_ID else None
    pr_val = pr.mention if pr else "*nije postavljen*"
    mvc = interaction.guild.get_channel(_G.BIZ_MONITOR_VC_ID) if _G.BIZ_MONITOR_VC_ID else None
    mvc_val = f"**{mvc.name}**" if mvc else "*isključeno*"
    vc_val = f":{str(_G.BIZ_VC_REMIND_MINUTE).zfill(2)}" if _G.BIZ_VC_REMIND_MINUTE is not None else "*isključen*"
    hrs_val = ", ".join(f"{h:02d}:XX" for h in sorted(_G.BIZ_HOURS)) if _G.BIZ_HOURS else "*nije postavljeno*"

    embed = NHEmbed(title=f"⚙️ {family_name()} — BIZ Setup", color=NH_CREAM,
        description="Klikni gumbe ispod za postavljanje BIZ eventa.")
    embed.add_field(name="📡 Kanal", value=ch_val, inline=True)
    embed.add_field(name="⏰ Start/kraj", value=format_biz_time_range(), inline=True)
    embed.add_field(name="🎲 Izvlačenje", value=f":{str(_G.BIZ_DRAW_MINUTE).zfill(2)}", inline=True)
    embed.add_field(name="👥 Max slotova", value=str(_G.BIZ_MAX_SLOTS), inline=True)
    embed.add_field(name="📅 Sati (2x/dan)", value=hrs_val, inline=True)
    embed.add_field(name="🎙️ VC podsjetnik", value=vc_val, inline=True)
    embed.add_field(name="⭐ Priority rola", value=pr_val, inline=True)
    embed.add_field(name="🎙️ VC lampice", value=mvc_val, inline=True)
    embed.set_footer(text="Vidljivo samo tebi")
    await interaction.response.send_message(embed=embed, view=BIZSetupView(interaction.guild.id, interaction.user.id), ephemeral=True)

@bot.tree.command(name="rp_force_start", description="Ručno pokreće RP event odmah.")
@app_commands.default_permissions(administrator=True)
async def force_start_rp(interaction: discord.Interaction):
    pass  # (postavke i stanje su sada po serveru: _G)
    if _G.rp_event_active:
        await interaction.response.send_message("⚠️ RP event već traje! Koristi /rp_force_end.", ephemeral=True); return
    if _G.RP_CHANNEL_ID == 0:
        await interaction.response.send_message("❌ RP kanal nije postavljen. Koristi /rp_setup.", ephemeral=True); return
    await interaction.response.defer(ephemeral=True)
    _G.rp_event_active = True
    _G.rp_join_button_locked = False
    _archive_event('rp', _G.rp_current_participants, _G.rp_participant_names)
    _G.rp_current_participants = []
    _G.rp_participant_names.clear()
    ch = await _get_channel(_G.RP_CHANNEL_ID) or interaction.channel
    embed = build_rp_embed()
    view = RPJoinButtonView()
    msg = await _list_send('rp', ch, embed=embed, view=view)
    _G.rp_current_event_message = msg
    await _list_send('rp', ch, f"@everyone 🎭 **RP lista je počela! Prvih {_G.RP_MAX_SLOTS} ulaze! 🎭**")
    await interaction.followup.send("✅ RP event pokrenut.", ephemeral=True)

    async def _auto_end_rp():
        pass  # (postavke i stanje su sada po serveru: _G)
        await asyncio.sleep(900)
        if not _G.rp_event_active: return
        _G.rp_join_button_locked = True
        await update_rp_message()
        if not _G.rp_current_participants:
            await _list_send('rp', ch, "😢 Nitko nije na RP listi. Event završen.")
        else:
            winner_id, _G.rp_winner_history = _draw_winner(_G.rp_current_participants, _G.rp_winner_history, _G.BLACKLIST_USERS)
            if winner_id:
                _G.rp_last_winner_id = winner_id
                w = bot.get_user(winner_id)
                await _list_send('rp', ch, f"🎭🎉 **RP pobjednik: {w.mention if w else f'<@{winner_id}>'}!**")
        _G.rp_event_active = False
        _G.rp_join_button_locked = False
        _archive_event('rp', _G.rp_current_participants, _G.rp_participant_names)
        _G.rp_current_participants = []
        _G.rp_participant_names.clear()
        await _disable_rp_event_message()
        _list_schedule_cleanup('rp')
    asyncio.create_task(_auto_end_rp())

@bot.tree.command(name="rp_force_end", description="Zaustavlja RP event bez izvlačenja.")
@app_commands.default_permissions(administrator=True)
async def force_end_rp(interaction: discord.Interaction):
    pass  # (postavke i stanje su sada po serveru: _G)
    if not _G.rp_event_active:
        await interaction.response.send_message("❌ Nema aktivnog RP eventa.", ephemeral=True); return
    await interaction.response.defer(ephemeral=True)
    _G.rp_event_active = False
    _G.rp_join_button_locked = False
    _archive_event('rp', _G.rp_current_participants, _G.rp_participant_names)
    _G.rp_current_participants = []
    _G.rp_participant_names.clear()
    await _disable_rp_event_message()
    _list_schedule_cleanup('rp')
    await interaction.followup.send("⏹️ RP event force-stopan.", ephemeral=True)

@bot.tree.command(name="biz_force_start", description="Ručno pokreće BIZ event odmah.")
@app_commands.default_permissions(administrator=True)
async def force_start_biz(interaction: discord.Interaction):
    pass  # (postavke i stanje su sada po serveru: _G)
    if _G.biz_event_active:
        await interaction.response.send_message("⚠️ BIZ event već traje! Koristi /biz_force_end.", ephemeral=True); return
    if _G.BIZ_CHANNEL_ID == 0:
        await interaction.response.send_message("❌ BIZ kanal nije postavljen. Koristi /biz_setup.", ephemeral=True); return
    await interaction.response.defer(ephemeral=True)
    _G.biz_event_active = True
    _G.biz_join_button_locked = False
    _archive_event('biz', _G.biz_current_participants, _G.biz_participant_names)
    _G.biz_current_participants = []
    _G.biz_participant_names.clear()
    ch = await _get_channel(_G.BIZ_CHANNEL_ID) or interaction.channel
    embed = build_biz_embed()
    view = BIZJoinButtonView()
    msg = await _list_send('biz', ch, embed=embed, view=view)
    _G.biz_current_event_message = msg
    await _list_send('biz', ch, f"@everyone 💼 **BIZ lista je počela! Prvih {_G.BIZ_MAX_SLOTS} ulaze! 💼**")
    await interaction.followup.send("✅ BIZ event pokrenut.", ephemeral=True)

    async def _auto_end_biz():
        pass  # (postavke i stanje su sada po serveru: _G)
        await asyncio.sleep(900)
        if not _G.biz_event_active: return
        _G.biz_join_button_locked = True
        await update_biz_message()
        if not _G.biz_current_participants:
            await _list_send('biz', ch, "😢 Nitko nije na BIZ listi. Event završen.")
        else:
            winner_id, _G.biz_winner_history = _draw_winner(_G.biz_current_participants, _G.biz_winner_history, _G.BLACKLIST_USERS)
            if winner_id:
                _G.biz_last_winner_id = winner_id
                w = bot.get_user(winner_id)
                await _list_send('biz', ch, f"💼🎉 **BIZ pobjednik: {w.mention if w else f'<@{winner_id}>'}!**")
        _G.biz_event_active = False
        _G.biz_join_button_locked = False
        _archive_event('biz', _G.biz_current_participants, _G.biz_participant_names)
        _G.biz_current_participants = []
        _G.biz_participant_names.clear()
        await _disable_biz_event_message()
        _list_schedule_cleanup('biz')
    asyncio.create_task(_auto_end_biz())

@bot.tree.command(name="biz_force_end", description="Zaustavlja BIZ event bez izvlačenja.")
@app_commands.default_permissions(administrator=True)
async def force_end_biz(interaction: discord.Interaction):
    pass  # (postavke i stanje su sada po serveru: _G)
    if not _G.biz_event_active:
        await interaction.response.send_message("❌ Nema aktivnog BIZ eventa.", ephemeral=True); return
    await interaction.response.defer(ephemeral=True)
    _G.biz_event_active = False
    _G.biz_join_button_locked = False
    _archive_event('biz', _G.biz_current_participants, _G.biz_participant_names)
    _G.biz_current_participants = []
    _G.biz_participant_names.clear()
    await _disable_biz_event_message()
    _list_schedule_cleanup('biz')
    await interaction.followup.send("⏹️ BIZ event force-stopan.", ephemeral=True)

@bot.tree.command(name="rp_reroll", description="Bira novog RP pobjednika — lista ostaje ista.")
@app_commands.default_permissions(administrator=True)
async def reroll_rp(interaction: discord.Interaction):
    pass  # (postavke i stanje su sada po serveru: _G)
    if not _G.rp_current_participants:
        await interaction.response.send_message("😢 RP lista je prazna.", ephemeral=True); return
    winner_id, _G.rp_winner_history = _draw_winner(_G.rp_current_participants, _G.rp_winner_history, _G.BLACKLIST_USERS)
    if winner_id is None:
        await interaction.response.send_message("⚠️ Nitko nije prihvatljiv.", ephemeral=True); return
    _G.rp_last_winner_id = winner_id
    w = bot.get_user(winner_id)
    wm = w.mention if w else f"<@{winner_id}>"
    await interaction.response.send_message(f"✅ RP reroll — pobjednik: {wm}", ephemeral=True)
    ch = bot.get_channel(_G.RP_CHANNEL_ID)
    if ch: await ch.send(f"🔁 **RP REROLL!** Novi pobjednik: {wm} 🎭🎉")

@bot.tree.command(name="biz_reroll", description="Bira novog BIZ pobjednika — lista ostaje ista.")
@app_commands.default_permissions(administrator=True)
async def reroll_biz(interaction: discord.Interaction):
    pass  # (postavke i stanje su sada po serveru: _G)
    if not _G.biz_current_participants:
        await interaction.response.send_message("😢 BIZ lista je prazna.", ephemeral=True); return
    winner_id, _G.biz_winner_history = _draw_winner(_G.biz_current_participants, _G.biz_winner_history, _G.BLACKLIST_USERS)
    if winner_id is None:
        await interaction.response.send_message("⚠️ Nitko nije prihvatljiv.", ephemeral=True); return
    _G.biz_last_winner_id = winner_id
    w = bot.get_user(winner_id)
    wm = w.mention if w else f"<@{winner_id}>"
    await interaction.response.send_message(f"✅ BIZ reroll — pobjednik: {wm}", ephemeral=True)
    ch = bot.get_channel(_G.BIZ_CHANNEL_ID)
    if ch: await ch.send(f"🔁 **BIZ REROLL!** Novi pobjednik: {wm} 💼🎉")

@bot.tree.command(name="rp_winner", description="Ponovo objavljuje zadnjeg RP pobjednika.")
@app_commands.default_permissions(administrator=True)
async def winner_rp(interaction: discord.Interaction):
    if _G.rp_last_winner_id is None:
        await interaction.response.send_message("❌ Nema zabilježenog RP pobjednika.", ephemeral=True); return
    w = bot.get_user(_G.rp_last_winner_id)
    wm = w.mention if w else f"<@{_G.rp_last_winner_id}>"
    ch = bot.get_channel(_G.RP_CHANNEL_ID)
    if not ch:
        await interaction.response.send_message("❌ RP kanal nije pronađen.", ephemeral=True); return
    await interaction.response.send_message(f"✅ Objavljeno: {wm}", ephemeral=True)
    await ch.send(f"🏆 **Zadnji RP pobjednik:** {wm} 🎭")

@bot.tree.command(name="biz_winner", description="Ponovo objavljuje zadnjeg BIZ pobjednika.")
@app_commands.default_permissions(administrator=True)
async def winner_biz(interaction: discord.Interaction):
    if _G.biz_last_winner_id is None:
        await interaction.response.send_message("❌ Nema zabilježenog BIZ pobjednika.", ephemeral=True); return
    w = bot.get_user(_G.biz_last_winner_id)
    wm = w.mention if w else f"<@{_G.biz_last_winner_id}>"
    ch = bot.get_channel(_G.BIZ_CHANNEL_ID)
    if not ch:
        await interaction.response.send_message("❌ BIZ kanal nije pronađen.", ephemeral=True); return
    await interaction.response.send_message(f"✅ Objavljeno: {wm}", ephemeral=True)
    await ch.send(f"🏆 **Zadnji BIZ pobjednik:** {wm} 💼")

@bot.tree.command(name="rp_history", description="Zadnjih 5 RP pobjednika.")
@app_commands.default_permissions(administrator=True)
async def history_rp(interaction: discord.Interaction):
    if not _G.rp_winner_history:
        await interaction.response.send_message("ℹ️ Nema RP pobjednika od pokretanja bota.", ephemeral=True); return
    embed = NHEmbed(title="🏆 RP — Zadnjih 5 pobjednika", color=NH_CREAM)
    lines = []
    for i, entry in enumerate(reversed(_G.rp_winner_history), 1):
        u = bot.get_user(entry["id"])
        name = u.display_name if u else f"ID {entry['id']}"
        lines.append(f"`{i}.` **{name}** — {entry['time']}")
    embed.description = "\n".join(lines)
    await interaction.response.send_message(embed=embed, ephemeral=True)

@bot.tree.command(name="biz_history", description="Zadnjih 5 BIZ pobjednika.")
@app_commands.default_permissions(administrator=True)
async def history_biz(interaction: discord.Interaction):
    if not _G.biz_winner_history:
        await interaction.response.send_message("ℹ️ Nema BIZ pobjednika od pokretanja bota.", ephemeral=True); return
    embed = NHEmbed(title="🏆 BIZ — Zadnjih 5 pobjednika", color=NH_CREAM)
    lines = []
    for i, entry in enumerate(reversed(_G.biz_winner_history), 1):
        u = bot.get_user(entry["id"])
        name = u.display_name if u else f"ID {entry['id']}"
        lines.append(f"`{i}.` **{name}** — {entry['time']}")
    embed.description = "\n".join(lines)
    await interaction.response.send_message(embed=embed, ephemeral=True)

@bot.tree.command(name="rp_add", description="Dodaj korisnika na RP listu dok je event aktivan.")
@app_commands.describe(member="Korisnik kojeg dodaješ")
@app_commands.default_permissions(administrator=True)
async def add_rp(interaction: discord.Interaction, member: discord.Member):
    pass  # (postavke i stanje su sada po serveru: _G)
    if not _G.rp_event_active:
        await interaction.response.send_message("❌ Nema aktivnog RP eventa.", ephemeral=True); return
    if _G.rp_join_button_locked:
        await interaction.response.send_message("🔒 Lista je zaključana.", ephemeral=True); return
    if member.id in _G.BAN_USERS:
        await interaction.response.send_message(f"🚫 **{member.display_name}** je baniran/a.", ephemeral=True); return
    if member.id in _G.rp_current_participants:
        await interaction.response.send_message(f"⚠️ **{member.display_name}** već je na RP listi.", ephemeral=True); return
    guild = interaction.guild
    m = guild.get_member(member.id) if guild else None
    has_priority = bool(_G.RP_PRIORITY_ROLE_ID and m and any(r.id == _G.RP_PRIORITY_ROLE_ID for r in m.roles))
    if len(_G.rp_current_participants) >= _G.RP_MAX_SLOTS:
        if has_priority:
            bumped = _priority_bump(guild, _G.rp_current_participants, _G.RP_PRIORITY_ROLE_ID, member.id)
            if bumped is None:
                await interaction.response.send_message("❌ Lista puna, svi imaju priority rol.", ephemeral=True); return
            _G.rp_current_participants.remove(bumped)
            _G.rp_current_participants.append(member.id)
            _G.rp_participant_names[member.id] = member.display_name
            bm = guild.get_member(bumped) if guild else None
            bn = bm.display_name if bm else f"<@{bumped}>"
            await interaction.response.send_message(f"⭐ **{member.display_name}** dodan! **{bn}** izbačen.", ephemeral=True)
            await update_rp_message(); return
        else:
            await interaction.response.send_message(f"❌ RP lista je puna ({_G.RP_MAX_SLOTS}/{_G.RP_MAX_SLOTS}).", ephemeral=True); return
    _G.rp_current_participants.append(member.id)
    _G.rp_participant_names[member.id] = member.display_name
    prefix = "⭐ " if has_priority else ""
    await interaction.response.send_message(f"✅ **{prefix}{member.display_name}** dodan na RP listu!", ephemeral=True)
    await update_rp_message()

@bot.tree.command(name="rp_kick", description="Makni korisnika s RP liste.")
@app_commands.describe(member="Korisnik kojeg makneš")
@app_commands.default_permissions(administrator=True)
async def kick_rp(interaction: discord.Interaction, member: discord.Member):
    pass  # (postavke i stanje su sada po serveru: _G)
    if not _G.rp_event_active:
        await interaction.response.send_message("❌ Nema aktivnog RP eventa.", ephemeral=True); return
    if member.id not in _G.rp_current_participants:
        await interaction.response.send_message(f"⚠️ **{member.display_name}** nije na RP listi.", ephemeral=True); return
    _G.rp_current_participants.remove(member.id)
    await interaction.response.send_message(f"✅ **{member.display_name}** maknut/a s RP liste.", ephemeral=True)
    await update_rp_message()

@bot.tree.command(name="biz_add", description="Dodaj korisnika na BIZ listu dok je event aktivan.")
@app_commands.describe(member="Korisnik kojeg dodaješ")
@app_commands.default_permissions(administrator=True)
async def add_biz(interaction: discord.Interaction, member: discord.Member):
    pass  # (postavke i stanje su sada po serveru: _G)
    if not _G.biz_event_active:
        await interaction.response.send_message("❌ Nema aktivnog BIZ eventa.", ephemeral=True); return
    if _G.biz_join_button_locked:
        await interaction.response.send_message("🔒 Lista je zaključana.", ephemeral=True); return
    if member.id in _G.BAN_USERS:
        await interaction.response.send_message(f"🚫 **{member.display_name}** je baniran/a.", ephemeral=True); return
    if member.id in _G.biz_current_participants:
        await interaction.response.send_message(f"⚠️ **{member.display_name}** već je na BIZ listi.", ephemeral=True); return
    guild = interaction.guild
    m = guild.get_member(member.id) if guild else None
    has_priority = bool(_G.BIZ_PRIORITY_ROLE_ID and m and any(r.id == _G.BIZ_PRIORITY_ROLE_ID for r in m.roles))
    if len(_G.biz_current_participants) >= _G.BIZ_MAX_SLOTS:
        if has_priority:
            bumped = _priority_bump(guild, _G.biz_current_participants, _G.BIZ_PRIORITY_ROLE_ID, member.id)
            if bumped is None:
                await interaction.response.send_message("❌ Lista puna, svi imaju priority rol.", ephemeral=True); return
            _G.biz_current_participants.remove(bumped)
            _G.biz_current_participants.append(member.id)
            _G.biz_participant_names[member.id] = member.display_name
            bm = guild.get_member(bumped) if guild else None
            bn = bm.display_name if bm else f"<@{bumped}>"
            await interaction.response.send_message(f"⭐ **{member.display_name}** dodan! **{bn}** izbačen.", ephemeral=True)
            await update_biz_message(); return
        else:
            await interaction.response.send_message(f"❌ BIZ lista je puna ({_G.BIZ_MAX_SLOTS}/{_G.BIZ_MAX_SLOTS}).", ephemeral=True); return
    _G.biz_current_participants.append(member.id)
    _G.biz_participant_names[member.id] = member.display_name
    prefix = "⭐ " if has_priority else ""
    await interaction.response.send_message(f"✅ **{prefix}{member.display_name}** dodan na BIZ listu!", ephemeral=True)
    await update_biz_message()

@bot.tree.command(name="biz_kick", description="Makni korisnika s BIZ liste.")
@app_commands.describe(member="Korisnik kojeg makneš")
@app_commands.default_permissions(administrator=True)
async def kick_biz(interaction: discord.Interaction, member: discord.Member):
    pass  # (postavke i stanje su sada po serveru: _G)
    if not _G.biz_event_active:
        await interaction.response.send_message("❌ Nema aktivnog BIZ eventa.", ephemeral=True); return
    if member.id not in _G.biz_current_participants:
        await interaction.response.send_message(f"⚠️ **{member.display_name}** nije na BIZ listi.", ephemeral=True); return
    _G.biz_current_participants.remove(member.id)
    await interaction.response.send_message(f"✅ **{member.display_name}** maknut/a s BIZ liste.", ephemeral=True)
    await update_biz_message()

@bot.tree.command(name="rp_blokira_inf", description="Uključi/isključi: kad je RP lista aktivan sat, INF lista se ne pokreće.")
@app_commands.default_permissions(administrator=True)
async def rp_blokira_inf(interaction: discord.Interaction):
    pass  # (postavke i stanje su sada po serveru: _G)
    _G.RP_BLOCKS_INF = not _G.RP_BLOCKS_INF
    save_settings()
    if _G.RP_BLOCKS_INF:
        hrs = ", ".join(f"{h:02d}:XX" for h in sorted(_G.RP_HOURS)) if _G.RP_HOURS else "*nema postavljenih sati*"
        await interaction.response.send_message(
            f"✅ **RP blokira INF: UKLJUČENO**\n"
            f"U satima kad ide RP lista ({hrs}), INF lista se **neće** pokrenuti.",
            ephemeral=True,
        )
    else:
        await interaction.response.send_message(
            "❌ **RP blokira INF: ISKLJUČENO**\n"
            "INF lista se pokreće svaki sat normalno, neovisno o RP eventu.",
            ephemeral=True,
        )

@bot.tree.command(name="rp_remind", description="Ručno šalje podsjetnik za RP event.")
@app_commands.default_permissions(administrator=True)
async def remind_rp(interaction: discord.Interaction):
    ch = bot.get_channel(_G.RP_CHANNEL_ID)
    if not ch:
        await interaction.response.send_message("❌ RP kanal nije pronađen.", ephemeral=True); return
    await interaction.response.send_message("✅ Podsjetnik poslan.", ephemeral=True)
    await _list_send('rp', ch, f"⏳ **RP lista počinje za malo — :{str(_G.RP_START_MINUTE).zfill(2)}! Budite spremni! 🎭**")

@bot.tree.command(name="biz_remind", description="Ručno šalje podsjetnik za BIZ event.")
@app_commands.default_permissions(administrator=True)
async def remind_biz(interaction: discord.Interaction):
    ch = bot.get_channel(_G.BIZ_CHANNEL_ID)
    if not ch:
        await interaction.response.send_message("❌ BIZ kanal nije pronađen.", ephemeral=True); return
    await interaction.response.send_message("✅ Podsjetnik poslan.", ephemeral=True)
    await _list_send('biz', ch, f"⏳ **BIZ lista počinje za malo — :{str(_G.BIZ_START_MINUTE).zfill(2)}! Budite spremni! 💼**")

@bot.tree.command(name="rp_vc_remind", description="Odmah šalje DM svima na RP listi.")
@app_commands.default_permissions(administrator=True)
async def vc_remind_rp(interaction: discord.Interaction):
    if not _G.rp_event_active:
        await interaction.response.send_message("❌ Nema aktivnog RP eventa.", ephemeral=True); return
    if not _G.rp_current_participants:
        await interaction.response.send_message("😢 Nitko nije na RP listi.", ephemeral=True); return
    await interaction.response.defer(ephemeral=True)
    sent, failed = await send_rp_vc_reminders()
    await interaction.followup.send(f"✅ RP DM poslan: **{sent}** primilo, **{failed}** nije.", ephemeral=True)

@bot.tree.command(name="biz_vc_remind", description="Odmah šalje DM svima na BIZ listi.")
@app_commands.default_permissions(administrator=True)
async def vc_remind_biz(interaction: discord.Interaction):
    if not _G.biz_event_active:
        await interaction.response.send_message("❌ Nema aktivnog BIZ eventa.", ephemeral=True); return
    if not _G.biz_current_participants:
        await interaction.response.send_message("😢 Nitko nije na BIZ listi.", ephemeral=True); return
    await interaction.response.defer(ephemeral=True)
    sent, failed = await send_biz_vc_reminders()
    await interaction.followup.send(f"✅ BIZ DM poslan: **{sent}** primilo, **{failed}** nije.", ephemeral=True)

@bot.tree.command(name="rp_status", description="Prikazuje stanje RP eventa.")
@app_commands.default_permissions(administrator=True)
async def status_rp(interaction: discord.Interaction):
    now = datetime.now(TIMEZONE)
    hrs_val = ", ".join(f"{h:02d}:XX" for h in sorted(_G.RP_HOURS)) if _G.RP_HOURS else "*nije postavljeno*"
    if not _G.rp_event_active:
        desc = f"**📭 RP event nije aktivan**\nZakazani sati: {hrs_val}\nKoristi `/rp_force_start` za ručni start."
        color = NH_GREY
    else:
        lock = "🔒 Zaključan" if _G.rp_join_button_locked else f"🔓 Otvoren — zatvara se u :{str(_G.RP_END_MINUTE).zfill(2)}"
        names = "\n".join(f"{i}. {bot.get_user(uid).display_name if bot.get_user(uid) else f'<@{uid}>'}" for i, uid in enumerate(_G.rp_current_participants, 1)) or "*Nitko*"
        desc = f"**🎭 RP event AKTIVAN**\n**Status:** {lock}\n**Sudionici:** {len(_G.rp_current_participants)}/{_G.RP_MAX_SLOTS}\n\n{names}"
        color = NH_CREAM
    embed = NHEmbed(title="📊 RP Event Status", description=desc, color=color)
    embed.set_footer(text=f"{now.strftime('%H:%M')} · Zakazani sati: {hrs_val}")
    await interaction.response.send_message(embed=embed, ephemeral=True)

@bot.tree.command(name="biz_status", description="Prikazuje stanje BIZ eventa.")
@app_commands.default_permissions(administrator=True)
async def status_biz(interaction: discord.Interaction):
    now = datetime.now(TIMEZONE)
    hrs_val = ", ".join(f"{h:02d}:XX" for h in sorted(_G.BIZ_HOURS)) if _G.BIZ_HOURS else "*nije postavljeno*"
    if not _G.biz_event_active:
        desc = f"**📭 BIZ event nije aktivan**\nZakazani sati: {hrs_val}\nKoristi `/biz_force_start` za ručni start."
        color = NH_GREY
    else:
        lock = "🔒 Zaključan" if _G.biz_join_button_locked else f"🔓 Otvoren — zatvara se u :{str(_G.BIZ_END_MINUTE).zfill(2)}"
        names = "\n".join(f"{i}. {bot.get_user(uid).display_name if bot.get_user(uid) else f'<@{uid}>'}" for i, uid in enumerate(_G.biz_current_participants, 1)) or "*Nitko*"
        desc = f"**💼 BIZ event AKTIVAN**\n**Status:** {lock}\n**Sudionici:** {len(_G.biz_current_participants)}/{_G.BIZ_MAX_SLOTS}\n\n{names}"
        color = NH_CREAM
    embed = NHEmbed(title="📊 BIZ Event Status", description=desc, color=color)
    embed.set_footer(text=f"{now.strftime('%H:%M')} · Zakazani sati: {hrs_val}")
    await interaction.response.send_message(embed=embed, ephemeral=True)


# ==========================================
# SLASH COMMANDS — ADMIN
# ==========================================

# --- Global error handler for missing permissions ---
@bot.tree.error
async def on_app_command_error(interaction: discord.Interaction, error: app_commands.AppCommandError):
    import traceback
    if isinstance(error, app_commands.MissingPermissions):
        msg = "❌ Samo admini mogu koristiti ovu komandu."
    elif isinstance(error, app_commands.CheckFailure):
        return   # poruku je već poslala provjera (npr. komanda u DM-u)
    elif isinstance(error, app_commands.CommandNotFound):
        # Komanda je ostala registrirana na Discordu iz stare verzije bota, a u kodu više ne postoji.
        gname = interaction.guild.name if interaction.guild else 'DM'
        print(f"❌ Nepoznata komanda /{getattr(interaction.data, 'get', lambda *_: '?')('name', '?')} na serveru {gname} "
              f"(stara komanda na Discordu — makne se pri sljedećem sync-u).")
        msg = "❌ Ta komanda više ne postoji. Osvježi Discord (Ctrl+R) pa upiši `/` i odaberi komandu s popisa."
    else:
        gname = interaction.guild.name if interaction.guild else 'DM'
        cname = interaction.command.qualified_name if getattr(interaction, 'command', None) else '?'
        print(f"❌ Slash command error: /{cname} na serveru {gname}: {type(error).__name__}: {error}")
        cause = getattr(error, 'original', None) or error
        traceback.print_exception(type(cause), cause, cause.__traceback__)
        msg = "❌ Došlo je do greške."
    try:
        if interaction.response.is_done():
            await interaction.followup.send(msg, ephemeral=True)
        else:
            await interaction.response.send_message(msg, ephemeral=True)
    except Exception:
        pass


class FamilyNameModal(discord.ui.Modal, title="Ime familije"):
    def __init__(self, guild_id, author_id):
        super().__init__()
        self.guild_id = guild_id
        self.author_id = author_id
        self.name_input = discord.ui.TextInput(
            label="Ime familije", default=family_name(guild_id),
            placeholder="Upiši ime svoje familije", min_length=1, max_length=32,
            required=True)
        self.add_item(self.name_input)

    async def on_submit(self, interaction):
        if (interaction.guild_id != self.guild_id or
                interaction.user.id != self.author_id or
                not interaction.user.guild_permissions.administrator):
            await interaction.response.send_message("❌ Samo administrator koji je otvorio /setup može mijenjati ime.", ephemeral=True)
            return
        _cur_gid.set(self.guild_id)
        old_name = family_name(self.guild_id)
        try:
            save_family_name(self.guild_id, self.name_input.value)
        except (ValueError, OSError) as error:
            await interaction.response.send_message(str(error), ephemeral=True)
            return
        await interaction.response.edit_message(
            embed=family_setup_embed(interaction.guild), view=FamilySetupView(self.guild_id, self.author_id))
        updated, failed = await refresh_family_messages(
            self.guild_id, old_name, getattr(interaction, 'channel', None))
        if updated or failed:
            text = f"✅ Ime spremljeno. Osveženo poruka: {updated}."
            if failed:
                text += " Neke poruke nisu dostupne; proveri dozvole za čitanje istorije i izmenu botovih poruka."
            await interaction.followup.send(text, ephemeral=True)


def family_setup_embed(guild=None):
    guild = guild or bot.get_guild(_cur_gid.get())

    def chan(cid):
        if not cid:
            return "❌ nije postavljen"
        ch = guild.get_channel(cid) if guild else None
        return ch.mention if ch else f"⚠️ ID {cid} ne postoji na ovom serveru"

    embed = NHEmbed(title=f"⚙️ {family_name()} — Setup",
        description="Sve na jednom mjestu: **odaberi kanale** u izbornicima ispod i klikni **Ime familije** za novi naziv.\n"
                    "Vremena, slotove, role i ostalo po eventu postavljaš gumbima **INF / RP / BIZ / Bonus**.\n"
                    "Ime se mijenja u novim listama, bonusima, sferama i porukama bota (i u zadnjih 100 poruka u podešenim kanalima).")
    embed.add_field(name="✏️ Ime familije", value=discord.utils.escape_markdown(family_name()), inline=False)
    embed.add_field(name="🚛 INF kanal", value=chan(_G.CHANNEL_ID), inline=True)
    embed.add_field(name="🎭 RP kanal", value=chan(_G.RP_CHANNEL_ID), inline=True)
    embed.add_field(name="💼 BIZ kanal", value=chan(_G.BIZ_CHANNEL_ID), inline=True)
    embed.add_field(name="💰 Bonus kanal", value=chan(_G.BONUS.get('channel_id')), inline=True)
    embed.set_footer(text="Vidljivo samo tebi • Postavke vrijede samo za ovaj server • /status za pregled")
    return embed


class FamilySetupView(discord.ui.View):
    def __init__(self, guild_id, author_id):
        super().__init__(timeout=600)
        self.guild_id = guild_id
        self.author_id = author_id

    async def interaction_check(self, interaction):
        if (interaction.guild_id != self.guild_id or
                interaction.user.id != self.author_id or
                not interaction.user.guild_permissions.administrator):
            await interaction.response.send_message("❌ Samo administrator koji je otvorio /setup može koristiti ovaj meni.", ephemeral=True)
            return False
        _cur_gid.set(self.guild_id)
        return True

    async def _pick_channel(self, interaction, kind, select):
        ch = select.values[0]
        if (kind == 'inf' and _G.event_active) or (kind == 'rp' and _G.rp_event_active) or (kind == 'biz' and _G.biz_event_active):
            await interaction.response.send_message(
                f"⚠️ Ne možeš mijenjati kanal dok {kind.upper()} event traje. Koristi `/{kind}_force_end` prvo.", ephemeral=True)
            return
        if kind == 'inf':
            _G.CHANNEL_ID = ch.id
            save_settings()
        elif kind == 'rp':
            _G.RP_CHANNEL_ID = ch.id
            save_settings()
        elif kind == 'biz':
            _G.BIZ_CHANNEL_ID = ch.id
            save_settings()
        else:
            _G.BONUS['channel_id'] = ch.id
            _save_bonus()
        await interaction.response.edit_message(embed=family_setup_embed(interaction.guild), view=self)
        real = interaction.guild.get_channel(ch.id)
        if real is not None:
            perms = real.permissions_for(interaction.guild.me)
            missing = [n for n, ok in (("slanje poruka", perms.send_messages), ("embed linkovi", perms.embed_links),
                                       ("pregled kanala", perms.view_channel)) if not ok]
            if missing:
                await interaction.followup.send(f"⚠️ Botu u {real.mention} fali: {', '.join(missing)}.", ephemeral=True)

    @discord.ui.select(cls=discord.ui.ChannelSelect, channel_types=[discord.ChannelType.text],
                       placeholder="🚛 INF kanal", min_values=1, max_values=1, row=0)
    async def pick_inf(self, interaction, select):
        await self._pick_channel(interaction, 'inf', select)

    @discord.ui.select(cls=discord.ui.ChannelSelect, channel_types=[discord.ChannelType.text],
                       placeholder="🎭 RP kanal", min_values=1, max_values=1, row=1)
    async def pick_rp(self, interaction, select):
        await self._pick_channel(interaction, 'rp', select)

    @discord.ui.select(cls=discord.ui.ChannelSelect, channel_types=[discord.ChannelType.text],
                       placeholder="💼 BIZ kanal", min_values=1, max_values=1, row=2)
    async def pick_biz(self, interaction, select):
        await self._pick_channel(interaction, 'biz', select)

    @discord.ui.select(cls=discord.ui.ChannelSelect, channel_types=[discord.ChannelType.text],
                       placeholder="💰 Bonus kanal", min_values=1, max_values=1, row=3)
    async def pick_bonus(self, interaction, select):
        await self._pick_channel(interaction, 'bonus', select)

    @discord.ui.button(label="Ime familije", style=discord.ButtonStyle.primary, row=4)
    async def rename(self, interaction, button):
        await interaction.response.send_modal(FamilyNameModal(self.guild_id, self.author_id))

    @discord.ui.button(label="INF podešavanja", style=discord.ButtonStyle.secondary, row=4)
    async def inf(self, interaction, button):
        await setup.callback(interaction)

    @discord.ui.button(label="RP podešavanja", style=discord.ButtonStyle.secondary, row=4)
    async def rp(self, interaction, button):
        await setuprp.callback(interaction)

    @discord.ui.button(label="BIZ podešavanja", style=discord.ButtonStyle.secondary, row=4)
    async def biz(self, interaction, button):
        await setupbiz.callback(interaction)

    @discord.ui.button(label="Bonus podešavanja", style=discord.ButtonStyle.secondary, row=4)
    async def bonus(self, interaction, button):
        await _open_bonus_setup(interaction)


@bot.tree.command(name="setup", description="Ime familije + kanali za INF, RP, BIZ i bonus — sve odjednom.")
@app_commands.guild_only()
@app_commands.default_permissions(administrator=True)
@app_commands.checks.has_permissions(administrator=True)
async def family_setup(interaction: discord.Interaction):
    _cur_gid.set(interaction.guild_id)
    await interaction.response.send_message(embed=family_setup_embed(interaction.guild),
        view=FamilySetupView(interaction.guild_id, interaction.user.id), ephemeral=True)


@bot.tree.command(name="inf_setup", description="[INF] Otvara interaktivni setup wizard za konfiguraciju bota.")
@app_commands.default_permissions(administrator=True)
async def setup(interaction: discord.Interaction):
    cid = interaction.channel.id if interaction.channel else None

    # BIZ kanal → otvori BIZ wizard
    if cid and cid == _G.BIZ_CHANNEL_ID:
        ch = bot.get_channel(_G.BIZ_CHANNEL_ID)
        ch_val = ch.mention if ch else "❌ Nije postavljen"
        pr = interaction.guild.get_role(_G.BIZ_PRIORITY_ROLE_ID) if _G.BIZ_PRIORITY_ROLE_ID else None
        pr_val = pr.mention if pr else "*nije postavljen*"
        mvc = interaction.guild.get_channel(_G.BIZ_MONITOR_VC_ID) if _G.BIZ_MONITOR_VC_ID else None
        mvc_val = f"**{mvc.name}**" if mvc else "*isključeno*"
        vc_val = f":{str(_G.BIZ_VC_REMIND_MINUTE).zfill(2)}" if _G.BIZ_VC_REMIND_MINUTE is not None else "*isključen*"
        hrs_val = ", ".join(f"{h:02d}:XX" for h in sorted(_G.BIZ_HOURS)) if _G.BIZ_HOURS else "*nije postavljeno*"
        embed = NHEmbed(title=f"⚙️ {family_name()} — BIZ Setup", color=NH_CREAM,
            description="Detektirano: BIZ kanal. Klikni gumbe ispod za postavljanje BIZ eventa.")
        embed.add_field(name="📡 Kanal", value=ch_val, inline=True)
        embed.add_field(name="⏰ Start/kraj", value=format_biz_time_range(), inline=True)
        embed.add_field(name="🎲 Izvlačenje", value=f":{str(_G.BIZ_DRAW_MINUTE).zfill(2)}", inline=True)
        embed.add_field(name="👥 Max slotova", value=str(_G.BIZ_MAX_SLOTS), inline=True)
        embed.add_field(name="📅 Sati (2x/dan)", value=hrs_val, inline=True)
        embed.add_field(name="🎙️ VC podsjetnik", value=vc_val, inline=True)
        embed.add_field(name="⭐ Priority rola", value=pr_val, inline=True)
        embed.add_field(name="🎙️ VC lampice", value=mvc_val, inline=True)
        embed.set_footer(text="Vidljivo samo tebi • Za INF setup koristi /inf_setup u INF kanalu")
        await interaction.response.send_message(embed=embed, view=BIZSetupView(interaction.guild.id, interaction.user.id), ephemeral=True)
        return

    # RP kanal → otvori RP wizard
    if cid and cid == _G.RP_CHANNEL_ID:
        ch = bot.get_channel(_G.RP_CHANNEL_ID)
        ch_val = ch.mention if ch else "❌ Nije postavljen"
        pr = interaction.guild.get_role(_G.RP_PRIORITY_ROLE_ID) if _G.RP_PRIORITY_ROLE_ID else None
        pr_val = pr.mention if pr else "*nije postavljen*"
        mvc = interaction.guild.get_channel(_G.RP_MONITOR_VC_ID) if _G.RP_MONITOR_VC_ID else None
        mvc_val = f"**{mvc.name}**" if mvc else "*isključeno*"
        vc_val = f":{str(_G.RP_VC_REMIND_MINUTE).zfill(2)}" if _G.RP_VC_REMIND_MINUTE is not None else "*isključen*"
        hrs_val = ", ".join(f"{h:02d}:XX" for h in sorted(_G.RP_HOURS)) if _G.RP_HOURS else "*nije postavljeno*"
        embed = NHEmbed(title=f"⚙️ {family_name()} — RP Setup", color=NH_CREAM,
            description="Detektirano: RP kanal. Klikni gumbe ispod za postavljanje RP eventa.")
        embed.add_field(name="📡 Kanal", value=ch_val, inline=True)
        embed.add_field(name="⏰ Start/kraj", value=f":{str(_G.RP_START_MINUTE).zfill(2)} → :{str(_G.RP_END_MINUTE).zfill(2)}", inline=True)
        embed.add_field(name="🎲 Izvlačenje", value=f":{str(_G.RP_DRAW_MINUTE).zfill(2)}", inline=True)
        embed.add_field(name="👥 Max slotova", value=str(_G.RP_MAX_SLOTS), inline=True)
        embed.add_field(name="📅 Sati (3x/dan)", value=hrs_val, inline=True)
        embed.add_field(name="🎙️ VC podsjetnik", value=vc_val, inline=True)
        embed.add_field(name="⭐ Priority rola", value=pr_val, inline=True)
        embed.add_field(name="🎙️ VC lampice", value=mvc_val, inline=True)
        embed.set_footer(text="Vidljivo samo tebi • Za INF setup koristi /inf_setup u INF kanalu")
        await interaction.response.send_message(embed=embed, view=RPSetupView(interaction.guild.id, interaction.user.id), ephemeral=True)
        return

    # Sve ostalo → INF wizard
    channel = bot.get_channel(_G.CHANNEL_ID)
    channel_val = channel.mention if channel else "❌ Nije postavljen"
    if _G.PRIORITY_ROLE_ID:
        priority_role = interaction.guild.get_role(_G.PRIORITY_ROLE_ID)
        priority_val = priority_role.mention if priority_role else f"ID {_G.PRIORITY_ROLE_ID} *(nije pronađen)*"
    else:
        priority_val = "*nije postavljen*"
    vc_val = f":{str(_G.VC_REMIND_MINUTE).zfill(2)}" if _G.VC_REMIND_MINUTE is not None else "*isključen*"
    if _G.inf_bot_online is True:
        inf_val = "✅ Uključen"
    elif _G.inf_bot_online is False:
        inf_val = "❌ Isključen"
    else:
        inf_val = "❓ Nije postavljeno"

    embed = NHEmbed(
        title=f"⚙️ {family_name()} — INF Setup",
        description=(
            "**Trenutne postavke** prikazane su ispod.\n"
            "Klikni **🔧 Postavi konfiguraciju** da otvoriš formu.\n"
            "Za priority rolu klikni **⭐ Priority rola**.\n"
            "INF Bot status postavi dolje u izborniku.\n\n"
            "💡 *Za BIZ setup koristi /inf_setup u BIZ kanalu, za RP u RP kanalu.*"
        ),
        color=NH_CREAM,
    )
    embed.add_field(name="📡 Kanal", value=channel_val, inline=True)
    embed.add_field(name="⏰ Start / Kraj", value=f":{str(_G.START_MINUTE).zfill(2)} → :{str(_G.END_MINUTE).zfill(2)}", inline=True)
    embed.add_field(name="🎲 Izvlačenje", value=f":{str(_G.DRAW_MINUTE).zfill(2)}", inline=True)
    embed.add_field(name="👥 Max slotova", value=str(_G.MAX_SLOTS), inline=True)
    embed.add_field(name="🎙️ VC podsjetnik", value=vc_val, inline=True)
    embed.add_field(name="⭐ Priority rola", value=priority_val, inline=True)
    embed.add_field(name="🔛 INF Bot", value=inf_val, inline=True)
    embed.add_field(name="🚫 Blacklista", value=f"{len(_G.BLACKLIST_USERS)} korisnika", inline=True)
    embed.add_field(name="🔨 Banirani", value=f"{len(_G.BAN_USERS)} korisnika", inline=True)
    embed.set_footer(text="Vidljivo samo tebi • /inf_help za sve komande")

    view = SetupView(guild_id=interaction.guild.id, author_id=interaction.user.id)
    await interaction.response.send_message(embed=embed, view=view, ephemeral=True)


@bot.tree.command(name="inf_force_start", description="[INF] Ručno pokreće event odmah.")
@app_commands.default_permissions(administrator=True)
async def force_start(interaction: discord.Interaction):
    pass  # (postavke i stanje su sada po serveru: _G)

    if _G.event_active:
        await interaction.response.send_message("⚠️ Event već traje! Pričekaj kraj ili koristi /inf_force_end.", ephemeral=True)
        return

    await interaction.response.defer(ephemeral=True)

    _G.event_active = True
    _G.join_button_locked = False
    _archive_event('inf', _G.current_participants, _G.participant_names)
    _G.current_participants = []
    _G.participant_names.clear()

    ch = await _get_channel(_G.CHANNEL_ID) or interaction.channel
    embed = build_embed()
    view = JoinButtonView()
    msg = await _inf_send(ch, embed=embed, view=view)
    _G.current_event_message = msg
    await _inf_send(ch, f"@everyone 🚨 **Inf lista je pocela imate do :{str(_G.END_MINUTE).zfill(2)} da udete i pobjednik vozi ammo!**")

    await interaction.followup.send("✅ Event pokrenut.", ephemeral=True)

    # Background: draw after 15 minutes
    async def _auto_end():
        pass  # (postavke i stanje su sada po serveru: _G)
        await asyncio.sleep(900)
        if not _G.event_active:
            return
        _G.join_button_locked = True
        await update_message()
        # Koristi kanal u kojem je lista zaista objavljena, ne kanal komande.
        guild = ch.guild if ch else None
        if len(_G.current_participants) == 0:
            await _inf_send(ch, "😢 No one joined. Event cancelled.")
        else:
            # Send final list
            name_parts = []
            for uid in _G.current_participants[:_G.MAX_SLOTS]:
                name = _G.participant_names.get(uid)
                if name is None:
                    member = guild.get_member(uid) if guild else None
                    name = member.display_name if member else f"<@{uid}>"
                member = guild.get_member(uid) if guild else None
                has_priority = _G.PRIORITY_ROLE_ID and member and any(r.id == _G.PRIORITY_ROLE_ID for r in member.roles)
                star = "⭐ " if has_priority else ""
                name_parts.append(f"{star}{name}")
            await _inf_send(ch, f"**Lista je:**\n{', '.join(name_parts)}")

            # Draw winner
            eligible = [uid for uid in _G.current_participants if uid not in _G.BLACKLIST_USERS]
            if not eligible:
                await _inf_send(ch, "⚠️ **No eligible participants** — all are on the blacklist.")
            else:
                pass  # (postavke i stanje su sada po serveru: _G)
                winner_id = random.choice(eligible)
                _G.last_winner_id = winner_id
                _G.winner_history.append({"id": winner_id, "time": datetime.now(TIMEZONE).strftime("%d.%m. %H:%M")})
                if len(_G.winner_history) > 5:
                    _G.winner_history.pop(0)
                winner = bot.get_user(winner_id)
                winner_mention = winner.mention if winner else f"<@{winner_id}>"
                await _inf_send(ch, f"🎉 **WINNER:** {winner_mention} drives the Ammo Car! 🚛")
        _G.event_active = False
        _G.join_button_locked = False
        _archive_event('inf', _G.current_participants, _G.participant_names)
        _G.current_participants = []
        _G.participant_names.clear()
        await _disable_event_message()
        _inf_schedule_cleanup(ch.id)

    asyncio.create_task(_auto_end())


@bot.tree.command(name="inf_force_end", description="[INF] Zaustavlja trenutni event bez izvlačenja pobjednika.")
@app_commands.default_permissions(administrator=True)
async def force_end(interaction: discord.Interaction):
    pass  # (postavke i stanje su sada po serveru: _G)

    if not _G.event_active:
        await interaction.response.send_message("❌ Nema aktivnog eventa.", ephemeral=True)
        return

    await interaction.response.defer(ephemeral=True)

    _G.event_active = False
    _G.join_button_locked = False
    _archive_event('inf', _G.current_participants, _G.participant_names)
    _G.current_participants = []
    _G.participant_names.clear()
    await _disable_event_message()
    _inf_schedule_cleanup(_G.CHANNEL_ID)

    await interaction.followup.send("⏹️ Event force-stopan.", ephemeral=True)


@bot.tree.command(name="ping", description="Provjeri radi li bot i latenciju.")
async def ping(interaction: discord.Interaction):
    latency = round(bot.latency * 1000)
    await interaction.response.send_message(f"🏓 Pong! Latencija: **{latency}ms**", ephemeral=True)


@bot.tree.command(name="inf_remind", description="[INF] Ručno šalje podsjetnik u event kanal da lista uskoro počinje.")
@app_commands.default_permissions(administrator=True)
async def remind(interaction: discord.Interaction):
    channel = bot.get_channel(_G.CHANNEL_ID)
    if not channel:
        await interaction.response.send_message("❌ Event kanal nije pronađen.", ephemeral=True)
        return
    await interaction.response.send_message("✅ Podsjetnik poslan.", ephemeral=True)
    await channel.send(f"⏳ **INF lista počinje za malo — :{str(_G.START_MINUTE).zfill(2)}! Budite spremni! 🚛**")


async def _inf_announce(interaction: discord.Interaction, text: str):
    """Pošalji poruku u INF kanal (ili ovaj kanal ako INF kanal nije postavljen); admin dobije jasnu grešku ako ne uspije."""
    await interaction.response.defer(ephemeral=True)
    target = await _get_channel(_G.CHANNEL_ID) or interaction.channel
    try:
        await target.send(text)
    except discord.Forbidden:
        await interaction.followup.send(f"❌ Bot nema dozvolu pisati u {getattr(target, 'mention', 'taj kanal')} (treba View Channel + Send Messages).", ephemeral=True)
        return False
    except Exception as e:
        await interaction.followup.send(f"❌ Slanje nije uspjelo: {e}", ephemeral=True)
        return False
    await interaction.followup.send(f"✅ Poruka poslana u {getattr(target, 'mention', 'kanal')}.", ephemeral=True)
    return True


@bot.tree.command(name="infon", description="[INF] Bot piše u kanal: INF bot uključen budite spremni.")
@app_commands.default_permissions(administrator=True)
async def infon(interaction: discord.Interaction):
    pass  # (postavke i stanje su sada po serveru: _G)
    _G.inf_bot_online = True
    await _inf_announce(interaction, "INF bot uključen budite spremni.")


@bot.tree.command(name="infoff", description="[INF] Bot piše u kanal: Nažalost izgubili smo neformalnu...")
@app_commands.default_permissions(administrator=True)
async def infoff(interaction: discord.Interaction):
    pass  # (postavke i stanje su sada po serveru: _G)
    _G.inf_bot_online = False
    await _inf_announce(interaction, "Nažalost izgubili smo neformalnu bot neradi dok ne dobijemo neformalnu nazad")


@bot.tree.command(name="infostatus", description="[INF] Prikazuje trenutni INF bot status u kanalu.")
@app_commands.default_permissions(administrator=True)
async def infostatus(interaction: discord.Interaction):
    if _G.inf_bot_online is True:
        text = "✅ **INF bot status:** Uključen — budite spremni."
    elif _G.inf_bot_online is False:
        text = "❌ **INF bot status:** Isključen — nema neformalne dok ne dobijemo nazad."
    else:
        text = "❓ **INF bot status:** Status još nije postavljen. Koristi `/infon` ili `/infoff`."
    await _inf_announce(interaction, text)


@bot.tree.command(name="inf_reroll", description="[INF] Bira novog pobjednika — lista ostaje ista.")
@app_commands.default_permissions(administrator=True)
async def reroll(interaction: discord.Interaction):
    pass  # (postavke i stanje su sada po serveru: _G)
    if len(_G.current_participants) == 0:
        await interaction.response.send_message("😢 **Lista je prazna. Nema koga birati!**", ephemeral=True)
        return

    eligible = [uid for uid in _G.current_participants if uid not in _G.BLACKLIST_USERS]
    if not eligible:
        await interaction.response.send_message("⚠️ **Nitko nije prihvatljiv za reroll.** Svi su na blacklisti.", ephemeral=True)
        return

    winner_id = random.choice(eligible)
    _G.last_winner_id = winner_id
    _G.winner_history.append({"id": winner_id, "time": datetime.now(TIMEZONE).strftime("%d.%m. %H:%M")})
    if len(_G.winner_history) > 5:
        _G.winner_history.pop(0)
    winner = bot.get_user(winner_id)
    winner_mention = winner.mention if winner else f"<@{winner_id}>"
    await interaction.response.send_message(f"✅ Reroll izvršen — pobjednik: {winner_mention}", ephemeral=True)
    channel = bot.get_channel(_G.CHANNEL_ID)
    if channel:
        await _inf_send(channel, f"🔁 **REROLL!** Novi vozač Ammo Cara je... {winner_mention} 🎉🚗💨")


@bot.tree.command(name="inf_add", description="[INF] Dodaj korisnika na listu dok je event aktivan.")
@app_commands.describe(member="Korisnik kojeg dodaješ na listu")
async def add_to_list(interaction: discord.Interaction, member: discord.Member):
    pass  # (postavke i stanje su sada po serveru: _G)

    if not _G.event_active:
        await interaction.response.send_message("❌ Nema aktivnog eventa.", ephemeral=True)
        return

    if _G.join_button_locked:
        await interaction.response.send_message("🔒 Lista je zaključana.", ephemeral=True)
        return

    if member.id in _G.BAN_USERS:
        await interaction.response.send_message(f"🚫 **{member.display_name}** je baniran/a i ne može ući na listu.", ephemeral=True)
        return

    if member.id in _G.current_participants:
        await interaction.response.send_message(f"⚠️ **{member.display_name}** već je na listi.", ephemeral=True)
        return

    guild = interaction.guild
    m = guild.get_member(member.id) if guild else None
    has_priority = bool(_G.PRIORITY_ROLE_ID and m and any(r.id == _G.PRIORITY_ROLE_ID for r in m.roles))

    if len(_G.current_participants) >= _G.MAX_SLOTS:
        if has_priority:
            bumped_uid = None
            for uid in reversed(_G.current_participants):
                bm = guild.get_member(uid) if guild else None
                if not bm or not any(r.id == _G.PRIORITY_ROLE_ID for r in bm.roles):
                    bumped_uid = uid
                    break

            if bumped_uid is None:
                await interaction.response.send_message("❌ Lista je puna i svi imaju priority rol. Nema mjesta.", ephemeral=True)
                return

            _G.current_participants.remove(bumped_uid)
            _G.current_participants.append(member.id)
            _G.participant_names[member.id] = member.display_name
            bumped_member = guild.get_member(bumped_uid) if guild else None
            bumped_name = bumped_member.display_name if bumped_member else _G.participant_names.get(bumped_uid, f"<@{bumped_uid}>")
            await interaction.response.send_message(f"⭐ **{member.display_name}** dodan priority rolom! **{bumped_name}** je izbačen/a.", ephemeral=True)
            await update_message()
        else:
            await interaction.response.send_message(f"❌ Lista je puna ({_G.MAX_SLOTS}/{_G.MAX_SLOTS}).", ephemeral=True)
        return

    _G.current_participants.append(member.id)
    _G.participant_names[member.id] = member.display_name
    prefix = "⭐ " if has_priority else ""
    await interaction.response.send_message(f"✅ **{prefix}{member.display_name}** dodan/a na listu! ({len(_G.current_participants)}/{_G.MAX_SLOTS})", ephemeral=True)
    await update_message()


@bot.tree.command(name="inf_kick", description="[INF] Makni korisnika s liste dok je event aktivan.")
@app_commands.describe(member="Korisnik kojeg makneš s liste")
@app_commands.default_permissions(administrator=True)
async def kick_from_list(interaction: discord.Interaction, member: discord.Member):
    if not _G.event_active:
        await interaction.response.send_message("❌ Nema aktivnog eventa.", ephemeral=True)
        return

    if member.id not in _G.current_participants:
        await interaction.response.send_message(f"⚠️ **{member.display_name}** nije na listi.", ephemeral=True)
        return

    _G.current_participants.remove(member.id)
    await interaction.response.send_message(f"✅ **{member.display_name}** je maknut/a s liste.", ephemeral=True)
    await update_message()


@bot.tree.command(name="ban", description="Zabranjuje korisniku ulaz na listu.")
@app_commands.describe(member="Korisnik kojeg baniš")
@app_commands.default_permissions(administrator=True)
async def ban_user(interaction: discord.Interaction, member: discord.Member):
    if member.id in _G.BAN_USERS:
        await interaction.response.send_message(f"⚠️ **{member.display_name}** već je baniran/a.", ephemeral=True)
        return

    _G.BAN_USERS.add(member.id)
    if member.id in _G.current_participants:
        _G.current_participants.remove(member.id)
        await interaction.response.send_message(f"🔨 **{member.display_name}** je baniran/a i maknut/a s liste.", ephemeral=True)
        await update_message()
    else:
        await interaction.response.send_message(f"🔨 **{member.display_name}** je baniran/a — ne može ući na listu.", ephemeral=True)


@bot.tree.command(name="unban", description="Uklanja ban — korisnik može ponovo ući na listu.")
@app_commands.describe(member="Korisnik kojem skidaš ban")
@app_commands.default_permissions(administrator=True)
async def unban_user(interaction: discord.Interaction, member: discord.Member):
    if member.id not in _G.BAN_USERS:
        await interaction.response.send_message(f"⚠️ **{member.display_name}** nije baniran/a.", ephemeral=True)
        return

    _G.BAN_USERS.discard(member.id)
    await interaction.response.send_message(f"✅ **{member.display_name}** je unbaniran/a — može ponovo ući na listu.", ephemeral=True)


@bot.tree.command(name="banlist", description="Prikaži sve trenutno banirane korisnike.")
@app_commands.default_permissions(administrator=True)
async def banlist(interaction: discord.Interaction):
    if not _G.BAN_USERS:
        await interaction.response.send_message("✅ Nema banirani korisnika.", ephemeral=True)
        return

    guild = interaction.guild
    lines = []
    for uid in _G.BAN_USERS:
        member = guild.get_member(uid) if guild else None
        name = member.display_name if member else f"<@{uid}> *(nije na serveru)*"
        lines.append(f"• {name} (`{uid}`)")

    embed = NHEmbed(
        title="🔨 Banirani korisnici",
        description="\n".join(lines),
        color=NH_RED
    )
    embed.set_footer(text=f"{len(_G.BAN_USERS)} korisnik(a) je baniran/a.")
    await interaction.response.send_message(embed=embed, ephemeral=True)


@bot.tree.command(name="inf_set_channel", description="[INF] Postavi kanal za event.")
@app_commands.describe(channel="Kanal u koji bot šalje event listu")
@app_commands.default_permissions(administrator=True)
async def set_channel(interaction: discord.Interaction, channel: discord.TextChannel):
    pass  # (postavke i stanje su sada po serveru: _G)

    if _G.event_active:
        await interaction.response.send_message("⚠️ Ne možeš mijenjati kanal dok event traje. Koristi `/inf_force_end` prvo.", ephemeral=True)
        return

    old_id = _G.CHANNEL_ID
    _G.CHANNEL_ID = channel.id
    save_settings()
    old_channel = bot.get_channel(old_id)
    old_mention = old_channel.mention if old_channel else "*(nije bio postavljen)*"
    await interaction.response.send_message(
        f"✅ Event kanal postavljen: {old_mention} → {channel.mention}\n✅ Snimljeno trajno — ostaje i nakon restarta.",
        ephemeral=True,
    )


@bot.tree.command(name="inf_set_slots", description="[INF] Mijenja max broj mjesta na listi.")
@app_commands.describe(number="Broj mjesta (1–100)")
@app_commands.default_permissions(administrator=True)
async def set_slots(interaction: discord.Interaction, number: int):
    pass  # (postavke i stanje su sada po serveru: _G)

    if number < 1 or number > 100:
        await interaction.response.send_message("❌ Broj mora biti između 1 i 100.", ephemeral=True)
        return

    if _G.event_active:
        await interaction.response.send_message("⚠️ Ne možeš mijenjati slotove dok event traje. Koristi `/inf_force_end` prvo.", ephemeral=True)
        return

    old = _G.MAX_SLOTS
    _G.MAX_SLOTS = number
    save_settings()
    await interaction.response.send_message(f"✅ Max slotova: **{old}** → **{_G.MAX_SLOTS}**", ephemeral=True)


@bot.tree.command(name="inf_set_priority_role", description="[INF] Postavi priority rolu — ti korisnici izbacuju zadnjeg bez role kad je lista puna.")
@app_commands.describe(role="Rola s prioritetom")
@app_commands.default_permissions(administrator=True)
async def set_priority_role(interaction: discord.Interaction, role: discord.Role):
    pass  # (postavke i stanje su sada po serveru: _G)
    _G.PRIORITY_ROLE_ID = role.id
    save_settings()
    await interaction.response.send_message(
        f"✅ Priority rol postavljen na **{role.name}**!\n"
        f"Kad je lista puna, korisnici s ovim rolom izbacuju zadnjeg bez njega. ⭐",
        ephemeral=True,
    )


@bot.tree.command(name="inf_clear_priority_role", description="[INF] Uklanja priority rolu — svi su ravnopravni.")
@app_commands.default_permissions(administrator=True)
async def clear_priority_role(interaction: discord.Interaction):
    pass  # (postavke i stanje su sada po serveru: _G)
    if not _G.PRIORITY_ROLE_ID:
        await interaction.response.send_message("ℹ️ Priority rol već nije postavljen.", ephemeral=True)
        return
    _G.PRIORITY_ROLE_ID = None
    save_settings()
    await interaction.response.send_message("✅ Priority rol uklonjen. Svi su ravnopravni.", ephemeral=True)


@bot.tree.command(name="blacklist_user", description="Korisnik može ući na listu ali neće biti biran za Ammo Car.")
@app_commands.describe(member="Korisnik kojeg stavljaš na blacklistu")
@app_commands.default_permissions(administrator=True)
async def blacklist_user(interaction: discord.Interaction, member: discord.Member):
    if member.id in _G.BLACKLIST_USERS:
        await interaction.response.send_message(f"⚠️ **{member.display_name}** već je na blacklisti.", ephemeral=True)
        return

    _G.BLACKLIST_USERS.add(member.id)
    await interaction.response.send_message(
        f"🚫 **{member.display_name}** dodan/a na blacklistu.\n"
        f"Može se prijaviti na listu, ali neće biti biran/a za Ammo Car.",
        ephemeral=True,
    )


@bot.tree.command(name="unblacklist_user", description="Uklanja korisnika s blackliste.")
@app_commands.describe(member="Korisnik kojeg skidaš s blackliste")
@app_commands.default_permissions(administrator=True)
async def unblacklist_user(interaction: discord.Interaction, member: discord.Member):
    if member.id not in _G.BLACKLIST_USERS:
        await interaction.response.send_message(f"⚠️ **{member.display_name}** nije na blacklisti.", ephemeral=True)
        return

    _G.BLACKLIST_USERS.discard(member.id)
    await interaction.response.send_message(f"✅ **{member.display_name}** uklonjen/a s blackliste. Može biti biran/a za Ammo Car.", ephemeral=True)


@bot.tree.command(name="blacklist_list", description="Prikaži sve korisnike na blacklisti.")
@app_commands.default_permissions(administrator=True)
async def blacklist_list(interaction: discord.Interaction):
    if not _G.BLACKLIST_USERS:
        await interaction.response.send_message("✅ Blacklista je prazna — svi sudionici su prihvatljivi za izvlačenje.", ephemeral=True)
        return

    guild = interaction.guild
    lines = []
    for uid in _G.BLACKLIST_USERS:
        member = guild.get_member(uid) if guild else None
        name = member.display_name if member else f"<@{uid}> *(nije na serveru)*"
        lines.append(f"• {name} (`{uid}`)")

    embed = NHEmbed(
        title="🚫 Blacklista — Ammo Car",
        description="\n".join(lines),
        color=NH_RED
    )
    embed.set_footer(text=f"{len(_G.BLACKLIST_USERS)} korisnik(a) na blacklisti.")
    await interaction.response.send_message(embed=embed, ephemeral=True)


@bot.tree.command(name="inf_set_monitor_vc", description="[INF] Prati koji su učesnici u VC-u — lampice 🟢/🔴 pored imena.")
@app_commands.describe(channel="Voice kanal za praćenje")
@app_commands.default_permissions(administrator=True)
async def set_monitor_vc(interaction: discord.Interaction, channel: discord.VoiceChannel):
    pass  # (postavke i stanje su sada po serveru: _G)
    _G.MONITOR_VC_ID = channel.id
    save_settings()
    await interaction.response.send_message(
        f"✅ VC praćenje postavljeno na: **{channel.name}**\nLampice 🟢/🔴 pored imena pokazuju tko je u tom VC-u.",
        ephemeral=True,
    )


@bot.tree.command(name="inf_set_monitor_vc_off", description="[INF] Isključuje VC lampice s liste.")
@app_commands.default_permissions(administrator=True)
async def set_monitor_vc_off(interaction: discord.Interaction):
    pass  # (postavke i stanje su sada po serveru: _G)
    if _G.MONITOR_VC_ID is None:
        await interaction.response.send_message("ℹ️ VC praćenje je već isključeno.", ephemeral=True)
        return
    _G.MONITOR_VC_ID = None
    save_settings()
    await interaction.response.send_message("✅ VC praćenje isključeno — lampice više neće biti prikazane.", ephemeral=True)


@bot.tree.command(name="inf_set_vc_remind", description="[INF] Automatski DM svima na listi da moraju biti u INF VC.")
@app_commands.describe(minute="Minuta u kojoj se šalje DM (0–59)")
@app_commands.default_permissions(administrator=True)
async def set_vc_remind(interaction: discord.Interaction, minute: int):
    pass  # (postavke i stanje su sada po serveru: _G)

    if not (0 <= minute <= 59):
        await interaction.response.send_message("❌ Minuta mora biti između 0 i 59.", ephemeral=True)
        return

    old = _G.VC_REMIND_MINUTE
    _G.VC_REMIND_MINUTE = minute
    save_settings()
    old_str = f":{str(old).zfill(2)}" if old is not None else "*(isključeno)*"
    await interaction.response.send_message(
        f"✅ VC podsjetnik postavljen: {old_str} → :{str(_G.VC_REMIND_MINUTE).zfill(2)}\n"
        f"Bot će u :{str(_G.VC_REMIND_MINUTE).zfill(2)} poslati DM svima na listi da moraju biti u INF VC do :{str(_G.DRAW_MINUTE).zfill(2)}.",
        ephemeral=True,
    )


@bot.tree.command(name="inf_set_vc_remind_off", description="[INF] Isključuje automatski VC podsjetnik.")
@app_commands.default_permissions(administrator=True)
async def set_vc_remind_off(interaction: discord.Interaction):
    pass  # (postavke i stanje su sada po serveru: _G)
    if _G.VC_REMIND_MINUTE is None:
        await interaction.response.send_message("ℹ️ VC podsjetnik već je isključen.", ephemeral=True)
        return
    _G.VC_REMIND_MINUTE = None
    save_settings()
    await interaction.response.send_message("✅ VC podsjetnik isključen.", ephemeral=True)


@bot.tree.command(name="inf_vc_remind", description="[INF] Odmah šalje DM podsjetnik svima na listi.")
@app_commands.default_permissions(administrator=True)
async def vc_remind_now(interaction: discord.Interaction):
    if not _G.event_active:
        await interaction.response.send_message("❌ Nema aktivnog eventa.", ephemeral=True)
        return
    if not _G.current_participants:
        await interaction.response.send_message("😢 Nitko nije na listi.", ephemeral=True)
        return
    await interaction.response.defer(ephemeral=True)
    sent, failed = await send_vc_reminders()
    await interaction.followup.send(
        f"✅ Podsjetnik poslan: **{sent}** primilo, **{failed}** nije moglo primiti DM.",
        ephemeral=True,
    )


@bot.tree.command(name="inf_set_time", description="[INF] Mijenja minute starta i kraja eventa.")
@app_commands.describe(start="Minuta starta (0–59)", end="Minuta kraja (0–59)")
@app_commands.default_permissions(administrator=True)
async def set_time(interaction: discord.Interaction, start: int, end: int):
    pass  # (postavke i stanje su sada po serveru: _G)

    if not (0 <= start <= 59) or not (0 <= end <= 59):
        await interaction.response.send_message("❌ Minuta mora biti između 0 i 59.", ephemeral=True)
        return

    if start == end:
        await interaction.response.send_message("❌ Start i end ne mogu biti isti.", ephemeral=True)
        return

    if _G.event_active:
        await interaction.response.send_message("⚠️ Ne možeš mijenjati vrijeme dok event traje. Koristi `/inf_force_end` prvo.", ephemeral=True)
        return

    old_start, old_end = _G.START_MINUTE, _G.END_MINUTE
    _G.START_MINUTE = start
    _G.END_MINUTE = end
    save_settings()
    await interaction.response.send_message(
        f"✅ Vrijeme updateano!\n"
        f"**Start:** :{str(old_start).zfill(2)} → :{str(_G.START_MINUTE).zfill(2)}\n"
        f"**End:** :{str(old_end).zfill(2)} → :{str(_G.END_MINUTE).zfill(2)}\n"
        f"Svaki sat bot šalje u :{str(_G.START_MINUTE).zfill(2)} i zaključava u :{str(_G.END_MINUTE).zfill(2)}.",
        ephemeral=True,
    )


@bot.tree.command(name="inf_set_draw", description="[INF] Mijenja minutu izvlačenja pobjednika.")
@app_commands.describe(minute="Minuta izvlačenja — mora biti između starta i kraja")
@app_commands.default_permissions(administrator=True)
async def set_draw(interaction: discord.Interaction, minute: int):
    pass  # (postavke i stanje su sada po serveru: _G)

    if not (0 <= minute <= 59):
        await interaction.response.send_message("❌ Minuta mora biti između 0 i 59.", ephemeral=True)
        return

    if minute >= _G.END_MINUTE:
        await interaction.response.send_message(f"❌ Minuta izvlačenja mora biti prije kraja (:{str(_G.END_MINUTE).zfill(2)}). Odaberi manju minutu.", ephemeral=True)
        return

    if minute <= _G.START_MINUTE:
        await interaction.response.send_message(f"❌ Minuta izvlačenja mora biti nakon starta (:{str(_G.START_MINUTE).zfill(2)}). Odaberi veću minutu.", ephemeral=True)
        return

    if _G.event_active:
        await interaction.response.send_message("⚠️ Ne možeš mijenjati vrijeme izvlačenja dok event traje. Koristi `/inf_force_end` prvo.", ephemeral=True)
        return

    old = _G.DRAW_MINUTE
    _G.DRAW_MINUTE = minute
    save_settings()
    await interaction.response.send_message(
        f"✅ Minuta izvlačenja updateana: :{str(old).zfill(2)} → :{str(_G.DRAW_MINUTE).zfill(2)}\n"
        f"Raspored: start :{str(_G.START_MINUTE).zfill(2)} → izvlačenje :{str(_G.DRAW_MINUTE).zfill(2)} → kraj :{str(_G.END_MINUTE).zfill(2)}",
        ephemeral=True,
    )


@bot.tree.command(name="inf_winner", description="[INF] Ponovo objavljuje zadnjeg pobjednika u event kanalu.")
@app_commands.default_permissions(administrator=True)
async def winner_cmd(interaction: discord.Interaction):
    if _G.last_winner_id is None:
        await interaction.response.send_message("❌ Nema zabilježenog pobjednika od kad je bot pokrenut.", ephemeral=True)
        return
    winner = bot.get_user(_G.last_winner_id)
    winner_mention = winner.mention if winner else f"<@{_G.last_winner_id}>"
    channel = bot.get_channel(_G.CHANNEL_ID)
    if not channel:
        await interaction.response.send_message("❌ Event kanal nije pronađen.", ephemeral=True)
        return
    await interaction.response.send_message(f"✅ Pobjednik ponovo objavljen: {winner_mention}", ephemeral=True)
    await channel.send(f"🏆 **Podsjetnik — zadnji pobjednik Ammo Cara:** {winner_mention} 🚗💨")


@bot.tree.command(name="inf_clearwinner", description="[INF] Resetira zabilježenog pobjednika.")
@app_commands.default_permissions(administrator=True)
async def clearwinner(interaction: discord.Interaction):
    pass  # (postavke i stanje su sada po serveru: _G)
    if _G.last_winner_id is None:
        await interaction.response.send_message("ℹ️ Nema zabilježenog pobjednika — već je čisto.", ephemeral=True)
        return
    _G.last_winner_id = None
    await interaction.response.send_message("✅ Zadnji pobjednik resetiran.", ephemeral=True)


@bot.tree.command(name="inf_history", description="[INF] Prikazuje zadnjih 5 pobjednika.")
@app_commands.default_permissions(administrator=True)
async def history(interaction: discord.Interaction):
    if not _G.winner_history:
        await interaction.response.send_message("ℹ️ Nema zabilježenih pobjednika od kad je bot pokrenut.", ephemeral=True)
        return
    embed = NHEmbed(title="🏆 Zadnjih 5 pobjednika", color=NH_CREAM)
    lines = []
    for i, entry in enumerate(reversed(_G.winner_history), 1):
        user = bot.get_user(entry["id"])
        name = user.display_name if user else f"ID {entry['id']}"
        lines.append(f"`{i}.` **{name}** — {entry['time']}")
    embed.description = "\n".join(lines)
    await interaction.response.send_message(embed=embed, ephemeral=True)


@bot.tree.command(name="inf_status", description="[INF] Pokazuje stanje eventa — koliko je ljudi ušlo i kada kreće sljedeći.")
@app_commands.default_permissions(administrator=True)
async def status(interaction: discord.Interaction):
    now = datetime.now(TIMEZONE)
    minute = now.minute

    if not _G.event_active:
        mins_until = (_G.START_MINUTE - minute) % 60
        desc = (
            f"**📭 No event running**\n"
            f"Next auto-start in **{mins_until} minute(s)** (at :{str(_G.START_MINUTE).zfill(2)})\n\n"
            f"Use `/inf_force_start` to start one now."
        )
        color = NH_GREY
    else:
        mins_until_lock = (_G.END_MINUTE - minute) % 60
        mins_until_draw = (_G.DRAW_MINUTE - minute) % 60
        lock_status = "🔒 Locked" if _G.join_button_locked else f"🔓 Open — closes in **{mins_until_lock} min**"

        if _G.current_participants:
            names = []
            for i, uid in enumerate(_G.current_participants, start=1):
                user = bot.get_user(uid)
                name = user.display_name if user else f"<@{uid}>"
                names.append(f"{i}. {name}")
            participant_list = "\n".join(names)
        else:
            participant_list = "*No one yet*"

        draw_info = f"Draw at :{str(_G.DRAW_MINUTE).zfill(2)} (in **{mins_until_draw} min**)" if not _G.join_button_locked else f"Draw already done (:{str(_G.DRAW_MINUTE).zfill(2)})"
        desc = (
            f"**🚛 Event is ACTIVE**\n"
            f"**Join window:** {lock_status}\n"
            f"**🎲 Draw:** {draw_info}\n"
            f"**Participants:** {len(_G.current_participants)}/{_G.MAX_SLOTS}\n\n"
            f"{participant_list}"
        )
        color = NH_CREAM if not _G.join_button_locked else NH_RED

    embed = NHEmbed(title="📊 Ammo Car Event Status", description=desc, color=color)
    embed.set_footer(text=f"Checked at {now.strftime('%H:%M')} ({TIMEZONE})")
    await interaction.response.send_message(embed=embed, ephemeral=True)


@bot.tree.command(name="inf_help", description="[INF] Prikazuje sve admin komande.")
@app_commands.default_permissions(administrator=True)
async def help_command(interaction: discord.Interaction):
    priority_status = "nije postavljen"
    if _G.PRIORITY_ROLE_ID:
        r = interaction.guild.get_role(_G.PRIORITY_ROLE_ID)
        priority_status = r.name if r else f"ID {_G.PRIORITY_ROLE_ID}"

    vc_remind_val = f":{str(_G.VC_REMIND_MINUTE).zfill(2)}" if _G.VC_REMIND_MINUTE is not None else "*(isključeno)*"

    embed1 = NHEmbed(title=f"{family_name()} — INF Komande (1/2)", color=NH_CREAM)
    embed1.add_field(name="/inf_setup", value="Interaktivni wizard — postavi kanal, vremena, slotove, VC podsjetnik i priority rolu kroz formu.", inline=False)
    embed1.add_field(name="/inf_force_start", value="Ručno pokreće event odmah.", inline=False)
    embed1.add_field(name="/inf_force_end", value="Zaustavlja trenutni event bez izvlačenja pobjednika.", inline=False)
    embed1.add_field(name="/inf_reroll", value="Bira novog pobjednika — lista ostaje ista.", inline=False)
    embed1.add_field(name="/inf_winner", value="Ponovo objavljuje zadnjeg pobjednika u event kanalu.", inline=False)
    embed1.add_field(name="/inf_clearwinner", value="Resetira zabilježenog pobjednika.", inline=False)
    embed1.add_field(name="/inf_history", value="Prikazuje zadnjih 5 pobjednika s vremenima.", inline=False)
    embed1.add_field(name="/inf_remind", value="Ručno šalje podsjetnik u event kanal da lista uskoro počinje.", inline=False)
    embed1.add_field(name="/infon", value="Bot piše u kanal: **INF bot uključen budite spremni.**", inline=False)
    embed1.add_field(name="/infoff", value="Bot piše u kanal: **Nažalost izgubili smo neformalnu...**", inline=False)
    embed1.add_field(name="/infostatus", value="Prikazuje trenutni status bota u kanalu.", inline=False)
    embed1.add_field(name="/ping", value="Provjeri radi li bot i latenciju. *(svi mogu koristiti)*", inline=False)
    embed1.add_field(name="/inf_status", value="Pokazuje stanje eventa — koliko je ljudi ušlo i kada kreće sljedeći.", inline=False)
    embed1.add_field(name="/inf_add @korisnik", value="Dodaj korisnika na listu dok je event aktivan.", inline=False)
    embed1.add_field(name="/inf_kick @korisnik", value="Makni korisnika s liste dok je event aktivan.", inline=False)
    embed1.set_footer(text="Nastavak u sljedećoj poruci →")

    embed2 = NHEmbed(title=f"{family_name()} — INF Komande (2/2)", color=NH_CREAM)
    embed2.add_field(name="/ban @korisnik", value="Zabranjuje korisniku ulaz na listu.", inline=False)
    embed2.add_field(name="/unban @korisnik", value="Uklanja ban — korisnik može ponovo ući na listu.", inline=False)
    embed2.add_field(name="/banlist", value="Prikaži sve trenutno banirane korisnike.", inline=False)
    embed2.add_field(name="/blacklist_user @korisnik", value="Može ući na listu ali neće biti biran za Ammo Car.", inline=False)
    embed2.add_field(name="/unblacklist_user @korisnik", value="Uklanja korisnika s blackliste.", inline=False)
    embed2.add_field(name="/blacklist_list", value="Prikaži sve na blacklisti.", inline=False)
    embed2.add_field(name="/inf_set_time start end", value=f"Mijenja minute starta i kraja. Trenutno: :{str(_G.START_MINUTE).zfill(2)} → :{str(_G.END_MINUTE).zfill(2)}", inline=False)
    embed2.add_field(name="/inf_set_draw minute", value=f"Mijenja minutu izvlačenja. Trenutno: :{str(_G.DRAW_MINUTE).zfill(2)}", inline=False)
    embed2.add_field(name="/inf_set_slots number", value=f"Mijenja max broj mjesta. Trenutno: {_G.MAX_SLOTS}", inline=False)
    embed2.add_field(name="/inf_set_channel #kanal", value="Mijenja kanal za event.", inline=False)
    embed2.add_field(name="/inf_set_priority_role @Rol", value=f"Rol koji izbacuje zadnjeg bez njega kad je lista puna. Trenutno: **{priority_status}**", inline=False)
    embed2.add_field(name="/inf_clear_priority_role", value="Uklanja priority rol.", inline=False)
    monitor_vc_val = "*(isključeno)*"
    if _G.MONITOR_VC_ID:
        mvc = interaction.guild.get_channel(_G.MONITOR_VC_ID)
        monitor_vc_val = f"**{mvc.name}**" if mvc else f"ID {_G.MONITOR_VC_ID}"
    embed2.add_field(name="/inf_set_vc_remind minute", value=f"Automatski DM svima na listi — biti u INF VC do :{str(_G.DRAW_MINUTE).zfill(2)}. Trenutno: **{vc_remind_val}**", inline=False)
    embed2.add_field(name="/inf_set_vc_remind_off", value="Isključuje automatski VC podsjetnik.", inline=False)
    embed2.add_field(name="/inf_vc_remind", value="Odmah šalje DM podsjetnik svima na listi.", inline=False)
    embed2.add_field(name="/inf_set_monitor_vc #kanal", value=f"Prati koji su učesnici u VC-u — 🟢 u kanalu, 🔴 nije. Trenutno: {monitor_vc_val}", inline=False)
    embed2.add_field(name="/inf_set_monitor_vc_off", value="Isključuje VC lampice s liste.", inline=False)
    embed2.set_footer(text="Sve admin komande vidljive su samo tebi.")

    await interaction.response.send_message(embed=embed1, ephemeral=True)
    await interaction.followup.send(embed=embed2, ephemeral=True)


# ==========================================
# ARHIVA ZADNJIH LISTA (INF / RP / BIZ / Sfere / Bonus)
# Prije nego se lista očisti ili obriše, sprema se njezina kopija (zadnjih ARCHIVE_KEEP po eventu).
# Čuva se u istom trajnom spremištu kao ostalo (Postgres ili DATA_DIR) i vraća se komandom /zadnja_lista.
# ==========================================
ARCHIVE_KEY = 'archive.json'
ARCHIVE_KEEP = 5
ARCHIVE_KINDS = {'inf': 'INF', 'rp': 'RP', 'biz': 'BIZ', 'sfere': 'Sfere', 'bonus': 'Bonus'}
def _load_archive_for(gid):
    raw = _gread(ARCHIVE_KEY, gid)
    return raw if isinstance(raw, dict) else {}

def _archive_put(kind: str, snap: dict, ref=None):
    lst = _G.ARCHIVE.setdefault(kind, [])
    if ref is not None:
        snap['ref'] = ref
        lst[:] = [s for s in lst if s.get('ref') != ref]   # ista lista -> samo osvježi zapis
    lst.insert(0, snap)
    del lst[ARCHIVE_KEEP:]
    if not _gwrite(ARCHIVE_KEY, _G.ARCHIVE):
        print("⚠️ Arhiva: spremanje NIJE uspjelo — provjeri DATABASE_URL / DATA_DIR.")

def _archive_event(kind: str, participants, names, channel_id=None, ref=None, extra=None):
    """Spremi kopiju liste (preskače praznu i duplikat istog popisa spremljen unutar 3 min)."""
    try:
        if not participants:
            return
        ids = [int(x) for x in participants]
        now = datetime.now(TIMEZONE)
        lst = _G.ARCHIVE.get(kind) or []
        if ref is None and lst and lst[0].get('participants') == ids:
            try:
                if (now - datetime.fromisoformat(lst[0]['ts'])).total_seconds() < 180:
                    return
            except Exception:
                pass
        snap = {'ts': now.isoformat(), 'participants': ids,
                'names': {str(k): v for k, v in (names or {}).items() if v}, 'channel_id': channel_id}
        if extra:
            snap.update(extra)
        _archive_put(kind, snap, ref)
    except Exception as e:
        print(f"⚠️ Arhiva ({kind}): {e}")

def _archive_bonus(totals: dict):
    try:
        if not totals:
            return
        _archive_put('bonus', {'ts': datetime.now(TIMEZONE).isoformat(), 'totals': dict(totals)})
    except Exception as e:
        print(f"⚠️ Arhiva (bonus): {e}")

_ARCHIVE_CHOICES = [app_commands.Choice(name=v, value=k) for k, v in ARCHIVE_KINDS.items()]

def _archive_pick(kind: str, n: int):
    lst = _G.ARCHIVE.get(kind) or []
    return lst[n - 1] if 0 < n <= len(lst) else None

@bot.tree.command(name="zadnja_lista", description="Vrati/prikaži spremljenu zadnju listu eventa (INF, RP, BIZ, Sfere, Bonus).")
@app_commands.default_permissions(administrator=True)
@app_commands.choices(vrsta=_ARCHIVE_CHOICES)
@app_commands.describe(vrsta="Koji event", koja="1 = zadnja, 2 = ona prije nje... (do 5)",
                       javno="Pošalji u kanal da svi vide (inače vidiš samo ti)")
async def zadnja_lista(interaction: discord.Interaction, vrsta: app_commands.Choice[str],
                       koja: app_commands.Range[int, 1, 5] = 1, javno: bool = False):
    if not _v_admin(interaction.user):
        await interaction.response.send_message("❌ Samo admini.", ephemeral=True); return
    snap = _archive_pick(vrsta.value, koja)
    if not snap:
        await interaction.response.send_message(f"Nema spremljene {vrsta.name} liste (broj {koja}).", ephemeral=True); return
    ts = int(datetime.fromisoformat(snap['ts']).timestamp())
    none = discord.AllowedMentions.none()
    if vrsta.value == 'bonus':
        embeds = build_bonus_embeds(f"{family_name()} — Bonusi (spremljeno)", totals=snap['totals'])
        embeds[0].description = f"Spremljeno: <t:{ts}:F>\n\n" + (embeds[0].description or "")
        await interaction.response.send_message(embeds=embeds[:10], ephemeral=not javno, allowed_mentions=none)
        return
    names = snap.get('names', {})
    lines = [f"`{i:>2}` {names.get(str(uid)) or f'<@{uid}>'}" for i, uid in enumerate(snap['participants'], start=1)]
    e = NHEmbed(title=f"Zadnja {vrsta.name} lista" + (f" (#{koja})" if koja > 1 else ""), color=NH_CREAM,
                description=f"Spremljeno: <t:{ts}:F> · **{len(lines)}** ljudi\n\n" + "\n".join(lines)[:3800])
    e.set_footer(text="Kopija liste iz arhive")
    await interaction.response.send_message(embed=e, ephemeral=not javno, allowed_mentions=none)

@bot.tree.command(name="bonus_vrati", description="Vrati spremljenu tablicu bonusa (npr. nakon slučajnog reseta).")
@app_commands.default_permissions(administrator=True)
@app_commands.describe(koja="1 = zadnja spremljena, 2 = ona prije nje... (do 5)")
async def bonus_vrati(interaction: discord.Interaction, koja: app_commands.Range[int, 1, 5] = 1):
    if not _v_admin(interaction.user):
        await interaction.response.send_message("❌ Samo admini.", ephemeral=True); return
    snap = _archive_pick('bonus', koja)
    if not snap:
        await interaction.response.send_message("Nema spremljene tablice bonusa.", ephemeral=True); return
    _archive_bonus(_G.BONUS['totals'])   # trenutna tablica ide u arhivu da se povrat može poništiti
    _G.BONUS['totals'] = {k: int(v) for k, v in snap['totals'].items()}
    _save_bonus()
    ts = int(datetime.fromisoformat(snap['ts']).timestamp())
    await interaction.response.send_message(
        f"✅ Tablica bonusa vraćena iz arhive (spremljeno <t:{ts}:F>, igrača: {len(_G.BONUS['totals'])}). "
        f"Prethodno stanje je spremljeno u arhivu.", ephemeral=True)


def _storage_backend_text() -> str:
    if DATABASE_URL:
        return "Postgres baza (trajno)"
    if 'DATA_DIR' in os.environ:
        mounted = os.path.ismount(os.path.abspath(DATA_DIR))
        return f"datoteke u {DATA_DIR}" + (" (volume — trajno)" if mounted else " ⚠️ NIJE volume — briše se pri redeployu")
    return "datoteke u privremenoj mapi ⚠️ briše se pri svakom restartu/redeployu"

def _storage_selftest() -> str:
    """Zapiši i pročitaj probni zapis. Vraća kratki opis rezultata."""
    try:
        if DATABASE_URL:
            _db_ensure_table()
            probe = {'t': datetime.now(TIMEZONE).isoformat()}
            _db_run(_DB_UPSERT, ('selftest', json.dumps(probe)))
            row = _db_run("SELECT value FROM bot_storage WHERE key = %s", ('selftest',), fetch=True)
            ok = bool(row) and json.loads(row[0]) == probe
            n = _db_run("SELECT count(*) FROM bot_storage", fetch=True)[0]
            return f"✅ zapis/čitanje u bazi radi ({n} spremljenih zapisa)" if ok else "❌ baza je prihvatila zapis, ali čitanje ne vraća isto"
        path = os.path.join(DATA_DIR, 'selftest.json')
        with open(path, 'w', encoding='utf-8') as f:
            f.write('{}')
        return "✅ zapis u datoteku radi"
    except Exception as e:
        return f"❌ {e}"

@bot.tree.command(name="storage_status", description="Provjeri gdje se podaci spremaju i radi li spremanje (trajnost nakon restarta).")
@app_commands.default_permissions(administrator=True)
async def storage_status(interaction: discord.Interaction):
    await interaction.response.defer(ephemeral=True)
    test = await asyncio.to_thread(_storage_selftest)
    msg = (f"💾 **Spremanje:** {_storage_backend_text()}\n"
           f"🧪 **Test:** {test}\n"
           f"📊 **Bonus tablica trenutno:** {len(_G.BONUS['totals'])} igrača")
    if not STORAGE_DURABLE or (not DATABASE_URL and 'DATA_DIR' not in os.environ):
        msg += "\n\n⚠️ Podaci se **gube pri restartu**. Spoji Postgres (`DATABASE_URL` + `psycopg2-binary` u requirements.txt) ili volume + `DATA_DIR`."
    elif 'DATA_DIR' in os.environ and not DATABASE_URL and not os.path.ismount(os.path.abspath(DATA_DIR)):
        msg += "\n\n⚠️ `DATA_DIR` postoji, ali na toj putanji nije spojen Railway volume — podaci se gube pri redeployu."
    await interaction.followup.send(msg, ephemeral=True)


# ==========================================
# BONUS SUSTAV (tjedni bonusi — /event)
# ==========================================
BONUS_KEY = 'bonus.json'
BONUS_LEGACY_MARKER = 'bonus_legacy_done.json'
DAY_NAMES = ['ponedjeljak', 'utorak', 'srijeda', 'četvrtak', 'petak', 'subota', 'nedjelja']
DAY_INSTR = ['ponedjeljkom', 'utorkom', 'srijedom', 'četvrtkom', 'petkom', 'subotom', 'nedjeljom']
BONUS_RE = re.compile(r'<@!?(\d+)>\s*([+-]?\d[\d.,]*)')

def _load_bonus_for(gid):
    data = {'active': False, 'channel_id': 0, 'totals': {}, 'last_reset': None,
            'day': 5, 'hour': 22, 'minute': 0, 'role_ids': []}
    saved = _gread(BONUS_KEY, gid)
    if isinstance(saved, dict):
        for k in data:
            if k in saved:
                data[k] = saved[k]
        if not data['role_ids'] and saved.get('role_id'):   # stara postavka s jednom rolom
            data['role_ids'] = [int(saved['role_id'])]
    data['role_ids'] = [int(r) for r in (data.get('role_ids') or [])]
    return data

def _save_bonus():
    """Odmah sprema bonuse u trajno spremište (Postgres ili DATA_DIR)."""
    if not _gwrite(BONUS_KEY, _G.BONUS):
        print("⚠️ Bonus: spremanje NIJE uspjelo — provjeri DATABASE_URL / DATA_DIR.")
        return False
    return True

# --- Jednokratna selidba sa stare pinane Discord kopije ---------------------------
async def _get_pins(ch):
    res = ch.pins()
    if hasattr(res, '__aiter__'):
        items = [m async for m in res]
    else:
        items = await res
    return [getattr(m, 'message', m) for m in items]

_bonus_legacy_ran = False

async def _bonus_legacy_migrate_guild(guild) -> bool:
    """Jednokratno za jedan server: ako u spremištu još nema bonusa, uzmi podatke iz stare pinane kopije;
    zatim obriši tu poruku (i Discordovu obavijest o pinanju). Vraća False ako nešto nije uspjelo."""
    legacy = []
    for ch in guild.text_channels:
        perms = ch.permissions_for(guild.me)
        if not (perms.view_channel and perms.read_message_history):
            continue
        try:
            pins = await _get_pins(ch)
        except Exception:
            continue
        for m in pins:
            if m.author.id == bot.user.id and any(a.filename == 'bonus_backup.json' for a in m.attachments):
                legacy.append(m)

    if legacy and _gread(BONUS_KEY) is None:
        best = max(legacy, key=lambda m: m.edited_at or m.created_at)
        try:
            att = next(a for a in best.attachments if a.filename == 'bonus_backup.json')
            saved = json.loads((await att.read()).decode('utf-8'))
            for k in _G.BONUS:
                if k in saved:
                    _G.BONUS[k] = saved[k]
            if not _save_bonus():
                return False  # ne briši staru kopiju ako novo spremište nije prihvatilo podatke
            print(f"♻️ Bonusi preuzeti iz stare pinane kopije (#{best.channel.name}).")
        except Exception as e:
            print(f"⚠️ Bonus: čitanje stare kopije nije uspjelo ({e}) — kopija ostaje netaknuta.")
            return False

    for m in legacy:
        ch = m.channel
        try:
            async for sm in ch.history(limit=10, after=discord.Object(id=m.id)):
                if sm.type == discord.MessageType.pins_add and sm.reference and sm.reference.message_id == m.id:
                    try:
                        await sm.delete()
                    except Exception:
                        pass  # treba Manage Messages; nije kritično
        except Exception:
            pass
        try:
            await m.delete()  # brisanjem nestaje i pin
        except Exception as e:
            print(f"⚠️ Bonus: stara kopija u #{getattr(ch, 'name', ch)} nije obrisana ({e}) — obriši je ručno.")
    return True

async def _bonus_legacy_migrate():
    """Jednokratno za sve servere (svaki sa svojim bonusima). Bot više ne koristi pinove."""
    global _bonus_legacy_ran
    if _bonus_legacy_ran:
        return
    _bonus_legacy_ran = True
    if not STORAGE_DURABLE:
        print("⚠️ Bonus: nema trajnog spremišta (postavi DATABASE_URL ili DATA_DIR na volume) — "
              "na hostingu s efemernim diskom tablica se gubi pri restartu.")
        return  # stari pin ostaje netaknut dok se spremište ne postavi
    if storage_read(BONUS_LEGACY_MARKER) is not None:
        return
    ok = True
    for guild in list(bot.guilds):
        try:
            if not await _run_in_guild(guild.id, _bonus_legacy_migrate_guild, guild):
                ok = False
        except Exception as e:
            print(f"⚠️ Bonus legacy ({guild.name}): {e}")
            ok = False
    if ok:
        storage_write(BONUS_LEGACY_MARKER, {'done': True})

def _fmt_money(n: int) -> str:
    return f"{n:,}".replace(",", ".")

def _parse_amount(raw: str):
    cleaned = raw.replace('.', '').replace(',', '')
    try:
        return int(cleaned)
    except ValueError:
        return None

def _bonus_schedule_text() -> str:
    return f"{DAY_INSTR[_G.BONUS['day']]} u {_G.BONUS['hour']:02d}:{_G.BONUS['minute']:02d}"

def _last_week_boundary(now):
    """Zadnji termin ispisa/reseta (zadani dan + sat, Europe/Zagreb) koji je <= now."""
    t = dtime(_G.BONUS['hour'], _G.BONUS['minute'])
    d = now.date() - timedelta(days=(now.weekday() - _G.BONUS['day']) % 7)
    cand = TIMEZONE.localize(datetime.combine(d, t))
    if cand > now:
        cand = TIMEZONE.localize(datetime.combine(d - timedelta(days=7), t))
    return cand

def _bonus_add(uid: int, amount: int) -> int:
    key = str(uid)
    _G.BONUS['totals'][key] = _G.BONUS['totals'].get(key, 0) + amount
    if _G.BONUS['totals'][key] == 0:
        del _G.BONUS['totals'][key]
        _save_bonus()
        return 0
    _save_bonus()
    return _G.BONUS['totals'][key]

def build_bonus_embeds(title: str, totals=None):
    items = sorted((_G.BONUS['totals'] if totals is None else totals).items(), key=lambda kv: kv[1], reverse=True)
    if not items:
        return [NHEmbed(title=title, description="*Nema upisanih bonusa.*", color=NH_CREAM)]
    medals = ["🥇", "🥈", "🥉"]
    lines = []
    for i, (uid, total) in enumerate(items):
        prefix = medals[i] if i < 3 else f"`{i + 1}.`"
        lines.append(f"{prefix} <@{uid}> — **{_fmt_money(total)}**")
    grand = sum(v for _, v in items)
    chunks, cur = [], ""
    for line in lines:
        if len(cur) + len(line) + 1 > 3800:
            chunks.append(cur); cur = ""
        cur += line + "\n"
    if cur:
        chunks.append(cur)
    embeds = []
    for i, c in enumerate(chunks):
        e = NHEmbed(title=title if i == 0 else f"{title} (nastavak)", description=c, color=NH_CREAM)
        if i == len(chunks) - 1:
            e.set_footer(text=f"Ukupno: {_fmt_money(grand)} · Igrača: {len(items)}")
        embeds.append(e)
    return embeds

async def _send_bonus_table(channel, title):
    for e in build_bonus_embeds(title):
        await channel.send(embed=e, allowed_mentions=discord.AllowedMentions.none())

async def _bonus_weekly_scheduler_once():
    now = datetime.now(TIMEZONE)
    boundary = _last_week_boundary(now)
    key = boundary.isoformat()
    if _G.BONUS['last_reset'] is None:
        _G.BONUS['last_reset'] = key
        _save_bonus()
        return
    if _G.BONUS['last_reset'] == key:
        return
    channel = await _get_channel(_G.BONUS['channel_id'])
    if channel is None and _G.BONUS['totals']:
        print("⚠️ Bonus: kanal nije postavljen/dostupan — tablica nije ispisana, reset odgođen. Koristi /event u kanalu.")
        return
    if channel is not None:
        try:
            await _send_bonus_table(channel, f"{family_name()} — Bonusi (kraj tjedna)")
            await channel.send("🔄 Tablica je resetirana. Novi tjedan kreće!")
        except Exception as e:
            print(f"⚠️ Bonus ispis greška: {e}")
            return
    _archive_bonus(_G.BONUS['totals'])
    _G.BONUS['totals'] = {}
    _G.BONUS['last_reset'] = key
    _save_bonus()


@tasks.loop(minutes=1)
async def bonus_weekly_scheduler():
    await _for_each_guild(_bonus_weekly_scheduler_once)

def _process_bonus_text(text: str, strict: bool = False, mode: str = 'add'):
    """Parsira 'text' (jedna ili više linija: @korisnik iznos), upisuje bonuse, vraća linije odgovora."""
    out = []
    for line in text.splitlines():
        if not line.strip():
            continue
        matches = BONUS_RE.findall(line)
        if not matches:
            if strict:
                out.append(f"⚠️ Preskočeno (nema @oznake + iznosa): `{line.strip()[:80]}`")
            continue
        for uid, raw in matches:
            amount = _parse_amount(raw)
            if amount is None or amount == 0:
                continue
            if mode == 'sub':
                amount = -abs(amount)
            total = _bonus_add(int(uid), amount)
            sign = "+" if amount > 0 else "−"
            out.append(f"✅ <@{uid}> {sign}{_fmt_money(abs(amount))} → ukupno **{_fmt_money(total)}**")
    return out

_MENTION_RE = re.compile(r'<@!?(\d+)>')

def _remove_bonus_mentions(text: str):
    """Briše bonuse svima koji su označeni (@) u tekstu. Vraća linije odgovora."""
    ids = []
    for uid in _MENTION_RE.findall(text):
        if uid not in ids:
            ids.append(uid)
    if not ids:
        return ["⚠️ Nema nijedne @oznake — npr. `@jakov @leon`."]
    out, changed = [], False
    for uid in ids:
        old = _G.BONUS['totals'].pop(uid, None)
        if old is None:
            out.append(f"ℹ️ <@{uid}> nema bonusa u tablici.")
        else:
            changed = True
            out.append(f"🗑️ <@{uid}> maknut iz tablice (bilo **{_fmt_money(old)}**).")
    if changed:
        _save_bonus()
    return out

def _chunk_lines(lines, limit=1900):
    chunks, cur = [], ""
    for line in lines:
        if cur and len(cur) + len(line) + 1 > limit:
            chunks.append(cur); cur = ""
        cur += line + "\n"
    if cur:
        chunks.append(cur)
    return chunks

def _bonus_start_embed():
    return NHEmbed(
        title=f"{family_name()} — Unos bonusa AKTIVAN",
        description=(
            "Piši **@korisnik iznos** — npr. `@jakov 10000`.\n"
            "Možeš cijelu listu odjednom (svaki u novi red). Iznosi se **zbrajaju** za tjedan.\n"
            "Minus: `@jakov -5000` ili `/bonusmin @jakov 5000`. Brisanje: `/bonusrem @jakov`.\n\n"
            f"📅 Tablica se ispisuje i resetira **{_bonus_schedule_text()}** u ovom kanalu.\n"
            "Unos vrijedi za admine (i bonus rolu ako je postavljena). Kraj unosa: `/event_kraj`."
        ),
        color=NH_CREAM)

async def _bonus_hint_clear(channel_id):
    msg = _G._bonus_hint_msgs.pop(channel_id, None)
    if msg is not None:
        try:
            await msg.delete()
        except Exception:
            pass   # već obrisano / nema dozvolu

_EVENT_START_RE = re.compile(r'^[/!](event|bonusadd|bonusmin|bonusrem)(?:\s|$)', re.IGNORECASE)

@bot.event
async def on_message(message: discord.Message):
    _cur_gid.set(message.guild.id if message.guild else 0)
    if message.author.bot or message.guild is None or not isinstance(message.author, discord.Member):
        await bot.process_commands(message)
        return
    is_admin = message.author.guild_permissions.administrator
    none_mentions = discord.AllowedMentions.none()

    # Tekstualni "/event", "/bonusadd", "/bonusmin", "/bonusrem" (ili s "!") + lista u istoj poruci (samo admin)
    m = _EVENT_START_RE.match(message.content) if is_admin else None
    if m:
        cmd = m.group(1).lower()
        parts = message.content.split(None, 1)
        rest = parts[1] if len(parts) > 1 else ""
        if cmd in ('event', 'bonusadd'):
            _G.BONUS['active'] = True
            _G.BONUS['channel_id'] = message.channel.id
            _save_bonus()
            out = _process_bonus_text(rest, strict=True) if rest.strip() else []
            if out:
                await _bonus_hint_clear(message.channel.id)
                for chunk in _chunk_lines(out):
                    await message.reply(chunk, mention_author=False, allowed_mentions=none_mentions)
                await message.channel.send("💰 Unos bonusa je **aktivan** — nastavi s `@korisnik iznos`.")
            else:
                await _bonus_hint_clear(message.channel.id)
                _G._bonus_hint_msgs[message.channel.id] = await message.channel.send(embed=_bonus_start_embed())
        elif cmd == 'bonusmin':
            if not rest.strip():
                await message.reply("ℹ️ Upiši `/bonusmin` pa `@korisnik iznos` (svaki u novi red) — iznos se oduzima.",
                                    mention_author=False, allowed_mentions=none_mentions)
            else:
                for chunk in _chunk_lines(_process_bonus_text(rest, strict=True, mode='sub')):
                    await message.reply(chunk, mention_author=False, allowed_mentions=none_mentions)
        else:  # bonusrem
            if not rest.strip():
                await message.reply("ℹ️ Upiši `/bonusrem @korisnik @korisnik2` — njihovi bonusi se brišu iz tablice.",
                                    mention_author=False, allowed_mentions=none_mentions)
            else:
                for chunk in _chunk_lines(_remove_bonus_mentions(rest)):
                    await message.reply(chunk, mention_author=False, allowed_mentions=none_mentions)
        return

    can_enter = is_admin or any(r.id in _G.BONUS['role_ids'] for r in getattr(message.author, 'roles', []))
    if _G.BONUS['active'] and message.channel.id == _G.BONUS['channel_id'] and can_enter:
        out = _process_bonus_text(message.content)
        if out:
            await _bonus_hint_clear(message.channel.id)   # makni uputu nakon svakog unosa
        for chunk in _chunk_lines(out):
            await message.reply(chunk, mention_author=False, allowed_mentions=none_mentions)
    await bot.process_commands(message)

class BonusResetConfirm(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=30)

    @discord.ui.button(label="Da, obriši sve", style=discord.ButtonStyle.danger)
    async def confirm(self, interaction: discord.Interaction, button: discord.ui.Button):
        _archive_bonus(_G.BONUS['totals'])
        _G.BONUS['totals'] = {}
        _save_bonus()
        await interaction.response.edit_message(content="🗑️ Tablica bonusa je resetirana. Vrati je s `/bonus_vrati`.", view=None)

    @discord.ui.button(label="Odustani", style=discord.ButtonStyle.secondary)
    async def cancel(self, interaction: discord.Interaction, button: discord.ui.Button):
        await interaction.response.edit_message(content="Odustao si.", view=None)

async def _start_bonus_interaction(interaction: discord.Interaction, lista):
    _G.BONUS['active'] = True
    _G.BONUS['channel_id'] = interaction.channel.id
    _save_bonus()
    await _bonus_hint_clear(interaction.channel.id)
    await interaction.response.send_message(embed=_bonus_start_embed())
    if lista and lista.strip():
        out = _process_bonus_text(lista, strict=True)
        for chunk in _chunk_lines(out):
            await interaction.followup.send(chunk, allowed_mentions=discord.AllowedMentions.none())
        try:   # unos je odmah upisan, uputa više nije potrebna
            await interaction.delete_original_response()
        except Exception:
            pass
    else:
        try:
            _G._bonus_hint_msgs[interaction.channel.id] = await interaction.original_response()
        except Exception:
            pass

@bot.tree.command(name="event", description="Pokreće unos bonusa u ovom kanalu (opcionalno odmah s listom).")
@app_commands.describe(lista="Opcionalno: lista unosa, npr. @jakov 10000 @leon 1000 @filip 10000")
@app_commands.default_permissions(administrator=True)
async def event_cmd(interaction: discord.Interaction, lista: str = None):
    await _start_bonus_interaction(interaction, lista)

@bot.tree.command(name="bonusadd", description="Dodaje bonuse (isto kao /event): pokreće unos i upisuje listu.")
@app_commands.describe(lista="Opcionalno: lista unosa, npr. @jakov 10000 @leon 1000 @filip 10000")
@app_commands.default_permissions(administrator=True)
async def bonusadd_cmd(interaction: discord.Interaction, lista: str = None):
    await _start_bonus_interaction(interaction, lista)

@bot.tree.command(name="bonusmin", description="Oduzima bonuse označenima — npr. @jakov 20000 oduzima 20.000.")
@app_commands.describe(lista="Lista za oduzimanje, npr. @jakov 20000 @leon 500")
@app_commands.default_permissions(administrator=True)
async def bonusmin_cmd(interaction: discord.Interaction, lista: str):
    out = _process_bonus_text(lista, strict=True, mode='sub')
    if not out:
        await interaction.response.send_message("❌ Nisam našao nijedan unos. Primjer: `@jakov 20000`.", ephemeral=True); return
    chunks = _chunk_lines(out)
    await interaction.response.send_message(chunks[0], allowed_mentions=discord.AllowedMentions.none())
    for chunk in chunks[1:]:
        await interaction.followup.send(chunk, allowed_mentions=discord.AllowedMentions.none())

@bot.tree.command(name="bonusrem", description="Briše bonuse svima koje označiš (npr. @jakov @leon).")
@app_commands.describe(lista="Označi korisnike kojima brišeš bonus, npr. @jakov @leon")
@app_commands.default_permissions(administrator=True)
async def bonusrem_cmd(interaction: discord.Interaction, lista: str):
    chunks = _chunk_lines(_remove_bonus_mentions(lista))
    await interaction.response.send_message(chunks[0], allowed_mentions=discord.AllowedMentions.none())
    for chunk in chunks[1:]:
        await interaction.followup.send(chunk, allowed_mentions=discord.AllowedMentions.none())

@bot.tree.command(name="event_kraj", description="Zaustavlja unos bonusa (podaci ostaju do subote 22:00).")
@app_commands.default_permissions(administrator=True)
async def event_kraj(interaction: discord.Interaction):
    _G.BONUS['active'] = False
    _save_bonus()
    await interaction.response.send_message(f"⏹️ Unos bonusa zaustavljen. Tablica se i dalje ispisuje {_bonus_schedule_text()}.", ephemeral=True)

@bot.tree.command(name="bonus_tablica", description="Prikazuje trenutnu tjednu tablicu bonusa.")
async def bonus_tablica(interaction: discord.Interaction):
    embeds = build_bonus_embeds(f"{family_name()} — Bonusi (trenutno stanje)")
    await interaction.response.send_message(embeds=embeds[:10], allowed_mentions=discord.AllowedMentions.none())

@bot.tree.command(name="evtab", description="Ispis tablice bonusa (skraćenica za /bonus_tablica).")
async def evtab(interaction: discord.Interaction):
    embeds = build_bonus_embeds(f"{family_name()} — Bonusi (trenutno stanje)")
    await interaction.response.send_message(embeds=embeds[:10], allowed_mentions=discord.AllowedMentions.none())

@bot.tree.command(name="bonus_dodaj", description="Ručno dodaj bonus korisniku.")
@app_commands.describe(member="Korisnik", iznos="Iznos koji se dodaje")
@app_commands.default_permissions(administrator=True)
async def bonus_dodaj(interaction: discord.Interaction, member: discord.Member, iznos: int):
    if iznos <= 0:
        await interaction.response.send_message("❌ Iznos mora biti veći od 0 (za oduzimanje koristi /bonus_oduzmi).", ephemeral=True); return
    total = _bonus_add(member.id, iznos)
    await interaction.response.send_message(f"✅ {member.mention} +{_fmt_money(iznos)} → ukupno **{_fmt_money(total)}**",
                                            allowed_mentions=discord.AllowedMentions.none())

@bot.tree.command(name="bonus_oduzmi", description="Oduzmi bonus korisniku (ispravak greške).")
@app_commands.describe(member="Korisnik", iznos="Iznos koji se oduzima")
@app_commands.default_permissions(administrator=True)
async def bonus_oduzmi(interaction: discord.Interaction, member: discord.Member, iznos: int):
    if iznos <= 0:
        await interaction.response.send_message("❌ Iznos mora biti veći od 0.", ephemeral=True); return
    total = _bonus_add(member.id, -iznos)
    await interaction.response.send_message(f"✅ {member.mention} −{_fmt_money(iznos)} → ukupno **{_fmt_money(total)}**",
                                            allowed_mentions=discord.AllowedMentions.none())

@bot.tree.command(name="bonus_ukloni", description="Briše korisnika iz tablice bonusa.")
@app_commands.describe(member="Korisnik")
@app_commands.default_permissions(administrator=True)
async def bonus_ukloni(interaction: discord.Interaction, member: discord.Member):
    if _G.BONUS['totals'].pop(str(member.id), None) is None:
        await interaction.response.send_message("❌ Korisnik nema bonusa u tablici.", ephemeral=True); return
    _save_bonus()
    await interaction.response.send_message(f"🗑️ {member.mention} maknut iz tablice.", allowed_mentions=discord.AllowedMentions.none())

@bot.tree.command(name="bonus_ispis", description="Odmah ispisuje tablicu u bonus kanal (bez resetiranja).")
@app_commands.default_permissions(administrator=True)
async def bonus_ispis(interaction: discord.Interaction):
    channel = await _get_channel(_G.BONUS['channel_id'])
    if channel is None:
        await interaction.response.send_message("❌ Bonus kanal nije postavljen. Upiši /event u željenom kanalu.", ephemeral=True); return
    await interaction.response.send_message("📤 Ispisujem tablicu...", ephemeral=True)
    await _send_bonus_table(channel, f"{family_name()} — Bonusi (trenutno stanje)")

@bot.tree.command(name="bonus_reset", description="Briše cijelu tablicu bonusa (traži potvrdu).")
@app_commands.default_permissions(administrator=True)
async def bonus_reset(interaction: discord.Interaction):
    await interaction.response.send_message("⚠️ Sigurno želiš obrisati **cijelu** tablicu bonusa?", view=BonusResetConfirm(), ephemeral=True)

@bot.tree.command(name="bonus_kanal", description="Postavlja kanal za ispis tjedne tablice (bez pokretanja unosa).")
@app_commands.describe(channel="Kanal za ispis")
@app_commands.default_permissions(administrator=True)
async def bonus_kanal(interaction: discord.Interaction, channel: discord.TextChannel):
    _G.BONUS['channel_id'] = channel.id
    _save_bonus()
    await interaction.response.send_message(f"✅ Tjedna tablica ispisivat će se u {channel.mention}.", ephemeral=True)


# ==========================================
# EVENT SETUP — MODALS & VIEW (bonusi)
# ==========================================
def _parse_day(raw: str):
    t = raw.strip().lower().replace('č', 'c').replace('ć', 'c').replace('š', 's').replace('đ', 'd').replace('ž', 'z')
    if not t:
        return None
    if t.isdigit() and 1 <= int(t) <= 7:
        return int(t) - 1  # 1 = ponedjeljak ... 7 = nedjelja
    prefixes = ['pon', 'uto', 'sri', 'cet', 'pet', 'sub', 'ned']
    for i, p in enumerate(prefixes):
        if t.startswith(p):
            return i
    return None

def _parse_hhmm(raw: str):
    t = raw.strip().replace('.', ':').replace(' ', '')
    try:
        if ':' in t:
            h, m = t.split(':', 1)
            h, m = int(h), int(m)
        elif len(t) in (3, 4) and t.isdigit():
            h, m = int(t[:-2]), int(t[-2:])
        else:
            h, m = int(t), 0
    except ValueError:
        return None
    if 0 <= h <= 23 and 0 <= m <= 59:
        return h, m
    return None

def _bonus_setup_embed(guild: discord.Guild):
    ch = bot.get_channel(_G.BONUS['channel_id']) if _G.BONUS['channel_id'] else None
    ch_val = ch.mention if ch else "❌ Nije postavljen"
    role_val = ", ".join(f"<@&{r}>" for r in _G.BONUS['role_ids']) or "*samo admini*"
    status = "🟢 AKTIVAN" if _G.BONUS['active'] else "🔴 ZAUSTAVLJEN"
    embed = NHEmbed(title=f"⚙️ {family_name()} — Bonus Setup", color=NH_CREAM,
        description="Klikni gumbe ispod za postavljanje tjednih bonusa.\nUnos: `@korisnik iznos` u bonus kanalu dok je unos aktivan.")
    embed.add_field(name="📡 Kanal", value=ch_val, inline=True)
    embed.add_field(name="📥 Unos", value=status, inline=True)
    embed.add_field(name="📅 Ispis + reset", value=f"{_bonus_schedule_text()}", inline=True)
    embed.add_field(name="👥 Dodatne role za unos", value=role_val, inline=True)
    embed.add_field(name="🧾 U tablici", value=f"{len(_G.BONUS['totals'])} igrača · {_fmt_money(sum(_G.BONUS['totals'].values()))}", inline=True)
    embed.set_footer(text="Vidljivo samo tebi")
    return embed

class BonusSetupModal(discord.ui.Modal, title="⚙️ Bonus Konfiguracija"):
    def __init__(self, guild_id: int):
        super().__init__(title=f"⚙️ {family_name(guild_id)} — Bonus"[:45])
        self.guild_id = guild_id
        self.kanal_id = discord.ui.TextInput(
            label="Kanal ID za bonuse",
            placeholder="Desni klik na kanal → Kopiraj ID",
            default=str(_G.BONUS['channel_id']) if _G.BONUS['channel_id'] else "",
            required=False, max_length=25,
        )
        self.dan = discord.ui.TextInput(
            label="Dan ispisa i reseta",
            placeholder="npr. subota (ili pon, uto, sri, cet, pet, sub, ned)",
            default=DAY_NAMES[_G.BONUS['day']],
            required=False, max_length=15,
        )
        self.vrijeme = discord.ui.TextInput(
            label="Vrijeme ispisa i reseta (HH:MM)",
            placeholder="npr. 22:00",
            default=f"{_G.BONUS['hour']:02d}:{_G.BONUS['minute']:02d}",
            required=False, max_length=5,
        )
        for item in [self.kanal_id, self.dan, self.vrijeme]:
            self.add_item(item)

    async def on_submit(self, interaction: discord.Interaction):
        guild = bot.get_guild(self.guild_id)
        errors, applied = [], []

        new_channel_id = None
        raw_ch = self.kanal_id.value.strip()
        if raw_ch:
            try:
                cid = int(raw_ch)
                ch = guild.get_channel(cid) if guild else None
                if ch is None: errors.append("❌ Kanal s tim ID-om nije pronađen.")
                else: new_channel_id = cid
            except ValueError: errors.append("❌ Kanal ID mora biti broj.")

        new_day = None
        raw_day = self.dan.value.strip()
        if raw_day:
            new_day = _parse_day(raw_day)
            if new_day is None: errors.append("❌ Dan nije prepoznat (npr. subota, sub, 6).")

        new_time = None
        raw_t = self.vrijeme.value.strip()
        if raw_t:
            new_time = _parse_hhmm(raw_t)
            if new_time is None: errors.append("❌ Vrijeme mora biti HH:MM (npr. 22:00).")

        if errors:
            await interaction.response.send_message("\n".join(errors), ephemeral=True); return

        if new_channel_id is not None:
            _G.BONUS['channel_id'] = new_channel_id
            applied.append(f"📡 Kanal: <#{new_channel_id}>")
        schedule_changed = False
        if new_day is not None and new_day != _G.BONUS['day']:
            _G.BONUS['day'] = new_day; schedule_changed = True
        if new_time is not None and new_time != (_G.BONUS['hour'], _G.BONUS['minute']):
            _G.BONUS['hour'], _G.BONUS['minute'] = new_time; schedule_changed = True
        if schedule_changed:
            # novi raspored ne smije odmah okinuti ispis/reset
            _G.BONUS['last_reset'] = _last_week_boundary(datetime.now(TIMEZONE)).isoformat()
            applied.append(f"📅 Ispis + reset: {_bonus_schedule_text()}")
        _save_bonus()
        if not applied:
            await interaction.response.send_message("ℹ️ Ništa nije promijenjeno.", ephemeral=True); return
        await interaction.response.send_message("✅ Spremljeno:\n" + "\n".join(applied), ephemeral=True)

class BonusRoleModal(discord.ui.Modal, title="👥 Event — Role za unos"):
    def __init__(self, guild_id: int):
        super().__init__()
        self.guild_id = guild_id
        self.role_id = discord.ui.TextInput(
            label="ID-evi rola (zarezom) — prazno = samo admini",
            placeholder="npr. 123456789, 987654321  (ili koristi /bonus_role)",
            default=", ".join(str(r) for r in _G.BONUS['role_ids']),
            required=False, max_length=400, style=discord.TextStyle.paragraph,
        )
        self.add_item(self.role_id)

    async def on_submit(self, interaction: discord.Interaction):
        guild = bot.get_guild(self.guild_id)
        raw = self.role_id.value.strip()
        if not raw:
            _G.BONUS['role_ids'] = []; _save_bonus()
            await interaction.response.send_message("✅ Unos bonusa samo za admine.", ephemeral=True); return
        ids, bad = [], []
        for part in re.split(r'[,\s]+', raw):
            if not part:
                continue
            if part.isdigit() and guild and guild.get_role(int(part)):
                ids.append(int(part))
            else:
                bad.append(part)
        if bad:
            await interaction.response.send_message(f"❌ Nisu pronađene role: {', '.join(bad)}", ephemeral=True); return
        _G.BONUS['role_ids'] = list(dict.fromkeys(ids)); _save_bonus()
        await interaction.response.send_message(
            "✅ Osim admina, bonuse smiju unositi: " + ", ".join(f"<@&{r}>" for r in _G.BONUS['role_ids']),
            ephemeral=True, allowed_mentions=discord.AllowedMentions.none())

class BonusRoleView(discord.ui.View):
    """Admin bira jednu ili više rola koje smiju unositi bonuse."""
    def __init__(self, author_id):
        super().__init__(timeout=300)
        self.author_id = author_id

    def text(self):
        roles = ", ".join(f"<@&{r}>" for r in _G.BONUS['role_ids']) or "*nijedna — samo admini*"
        return (f"👥 **Role koje smiju unositi bonuse:** {roles}\n"
                "Odaberi role u izborniku (novi odabir zamjenjuje stari). Admini mogu uvijek.")

    @discord.ui.select(cls=discord.ui.RoleSelect, placeholder="Odaberi role (do 25)...", min_values=1, max_values=25)
    async def pick(self, interaction: discord.Interaction, select: discord.ui.RoleSelect):
        if interaction.user.id != self.author_id:
            await interaction.response.send_message("❌ Ovo može koristiti samo onaj tko je otvorio izbornik.", ephemeral=True); return
        _G.BONUS['role_ids'] = [r.id for r in select.values]
        _save_bonus()
        await interaction.response.edit_message(content=self.text(), view=self)

    @discord.ui.button(label="Makni sve role", style=discord.ButtonStyle.danger)
    async def clear(self, interaction: discord.Interaction, button: discord.ui.Button):
        if interaction.user.id != self.author_id:
            await interaction.response.send_message("❌ Ovo može koristiti samo onaj tko je otvorio izbornik.", ephemeral=True); return
        _G.BONUS['role_ids'] = []
        _save_bonus()
        await interaction.response.edit_message(content=self.text(), view=self)

@bot.tree.command(name="bonus_role", description="Odaberi jednu ili više rola koje smiju unositi bonuse.")
@app_commands.default_permissions(administrator=True)
async def bonus_role(interaction: discord.Interaction):
    if not _v_admin(interaction.user):
        await interaction.response.send_message("❌ Samo admini.", ephemeral=True); return
    view = BonusRoleView(interaction.user.id)
    await interaction.response.send_message(view.text(), view=view, ephemeral=True,
                                            allowed_mentions=discord.AllowedMentions.none())

class BonusSetupView(discord.ui.View):
    def __init__(self, guild_id: int, author_id: int):
        super().__init__(timeout=600)
        self.guild_id = guild_id
        self.author_id = author_id
        self.toggle.label = "⏹️ Zaustavi unos" if _G.BONUS['active'] else "▶️ Pokreni unos"
        self.toggle.style = discord.ButtonStyle.danger if _G.BONUS['active'] else discord.ButtonStyle.success

    def _check(self, interaction: discord.Interaction) -> bool:
        return interaction.user.id == self.author_id

    async def _deny(self, interaction: discord.Interaction):
        await interaction.response.send_message("❌ Samo pokretač /eventsetup može koristiti ovo.", ephemeral=True)

    @discord.ui.button(label="🔧 Konfiguracija", style=discord.ButtonStyle.primary)
    async def config(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not self._check(interaction): await self._deny(interaction); return
        await interaction.response.send_modal(BonusSetupModal(self.guild_id))

    @discord.ui.button(label="👥 Rola za unos", style=discord.ButtonStyle.secondary)
    async def role(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not self._check(interaction): await self._deny(interaction); return
        await interaction.response.send_modal(BonusRoleModal(self.guild_id))

    @discord.ui.button(label="▶️ Pokreni unos", style=discord.ButtonStyle.success)
    async def toggle(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not self._check(interaction): await self._deny(interaction); return
        if _G.BONUS['active']:
            _G.BONUS['active'] = False
        else:
            if not _G.BONUS['channel_id']:
                _G.BONUS['channel_id'] = interaction.channel.id
            _G.BONUS['active'] = True
        _save_bonus()
        new_view = BonusSetupView(self.guild_id, self.author_id)
        await interaction.response.edit_message(embed=_bonus_setup_embed(interaction.guild), view=new_view)

    @discord.ui.button(label="📋 Tablica", style=discord.ButtonStyle.secondary)
    async def table(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not self._check(interaction): await self._deny(interaction); return
        await interaction.response.send_message(embeds=build_bonus_embeds(f"{family_name()} — Bonusi (trenutno stanje)")[:10],
                                                ephemeral=True, allowed_mentions=discord.AllowedMentions.none())

    @discord.ui.button(label="📤 Ispiši u kanal", style=discord.ButtonStyle.secondary)
    async def post(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not self._check(interaction): await self._deny(interaction); return
        channel = await _get_channel(_G.BONUS['channel_id'])
        if channel is None:
            await interaction.response.send_message("❌ Kanal nije postavljen — klikni 🔧 Konfiguracija.", ephemeral=True); return
        await interaction.response.send_message("📤 Ispisujem tablicu...", ephemeral=True)
        await _send_bonus_table(channel, f"{family_name()} — Bonusi (trenutno stanje)")

    @discord.ui.button(label="🗑️ Reset tablice", style=discord.ButtonStyle.danger)
    async def reset(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not self._check(interaction): await self._deny(interaction); return
        await interaction.response.send_message("⚠️ Sigurno želiš obrisati **cijelu** tablicu bonusa?",
                                                view=BonusResetConfirm(), ephemeral=True)

async def _open_bonus_setup(interaction: discord.Interaction):
    await interaction.response.send_message(
        embed=_bonus_setup_embed(interaction.guild),
        view=BonusSetupView(interaction.guild.id, interaction.user.id),
        ephemeral=True)

@bot.tree.command(name="eventsetup", description="Interaktivni setup wizard za bonuse (/event).")
@app_commands.default_permissions(administrator=True)
async def eventsetup(interaction: discord.Interaction):
    await _open_bonus_setup(interaction)


# ==========================================
# HELP KOMANDE
# ==========================================
DISCORD_COMMAND_LIMIT = 100   # Discordov limit chat komandi po serveru (guild)


def _command_category(name: str) -> str:
    if (name.startswith(('inf_', 'infon', 'infoff', 'infostatus'))
            or name in ('ban', 'unban', 'banlist', 'blacklist_user', 'unblacklist_user', 'blacklist_list')):
        return 'INF'
    if name.startswith('rp_'):
        return 'RP'
    if name.startswith('biz_'):
        return 'BIZ'
    if name.startswith('sfere_'):
        return 'Sfere'
    if name.startswith(('verification-', 'rank-', 'hc-role-')) or name == 'copy-role':
        return 'Verifikacija'
    if name == 'zadnja_lista':
        return 'Arhiva'
    if name.startswith(('bonus', 'event', 'evtab')):
        return 'Bonus'
    return 'Opće'


def _command_counts():
    """({kategorija: broj}, ukupno) za sve registrirane slash komande."""
    counts = {}
    cmds = list(bot.tree.get_commands())
    for c in cmds:
        k = _command_category(c.name)
        counts[k] = counts.get(k, 0) + 1
    return counts, len(cmds)


def _command_count_text():
    counts, total = _command_counts()
    order = ['INF', 'RP', 'BIZ', 'Bonus', 'Sfere', 'Verifikacija', 'Arhiva', 'Opće']
    icons = {'INF': '🚛', 'RP': '🎭', 'BIZ': '💼', 'Bonus': '💰', 'Sfere': '🔮', 'Verifikacija': '🛡️', 'Arhiva': '🗂️', 'Opće': '🔹'}
    parts = [f"{icons[k]} **{k}**: {counts[k]}" for k in order if counts.get(k)]
    return " · ".join(parts) + f"\n**Ukupno: {total}/{DISCORD_COMMAND_LIMIT}** (Discordov limit po serveru)"


def _help_embeds_general():
    e1 = NHEmbed(title=f"{family_name()} — Sve komande (1/2)", color=NH_CREAM)
    e1.add_field(name="📊 Broj komandi", value=_command_count_text(), inline=False)
    e1.add_field(name="🧩 Svaki event ima svoje", value=(
        "🚛 `/inf_setup` `/inf_status` `/inf_help`\n🎭 `/rp_setup` `/rp_status` `/rp_help`\n"
        "💼 `/biz_setup` `/biz_status` `/biz_help`\n💰 `/eventsetup` `/bonus_status` `/bonushelp`\n"
        "🔮 `/sfere_panel` `/sfere_status` `/sfere_help`"), inline=False)
    e1.add_field(name="🔹 Opće", value=(
        "`/setup` — ime familije + svi kanali odjednom\n`/status` — pregled cijelog servera\n"
        "`/help` — ova poruka\n`/ping` — latencija bota\n`/evtab` — trenutna tablica bonusa"), inline=False)
    e1.add_field(name="🚛 INF", value=(
        "`/inf_setup` `/inf_force_start` `/inf_force_end` `/inf_reroll` `/inf_winner` `/inf_clearwinner` `/inf_history`\n"
        "`/inf_status` `/infostatus` `/inf_remind` `/infon` `/infoff` `/inf_add` `/inf_kick`\n"
        "`/ban` `/unban` `/banlist` `/blacklist_user` `/unblacklist_user` `/blacklist_list`\n"
        "`/inf_set_channel` `/inf_set_slots` `/inf_set_time` `/inf_set_draw` `/inf_set_priority_role` `/inf_clear_priority_role`\n"
        "`/inf_set_vc_remind` `/inf_set_vc_remind_off` `/inf_vc_remind` `/inf_set_monitor_vc` `/inf_set_monitor_vc_off`"), inline=False)
    e2 = NHEmbed(title=f"{family_name()} — Sve komande (2/2)", color=NH_CREAM)
    e2.add_field(name="🎭 RP", value=(
        "`/rp_setup` `/rp_force_start` `/rp_force_end` `/rp_reroll` `/rp_winner` `/rp_history`\n"
        "`/rp_status` `/rp_remind` `/rp_vc_remind` `/rp_add` `/rp_kick` `/rp_blokira_inf`"), inline=False)
    e2.add_field(name="💼 BIZ", value=(
        "`/biz_setup` `/biz_force_start` `/biz_force_end` `/biz_reroll` `/biz_winner` `/biz_history`\n"
        "`/biz_status` `/biz_remind` `/biz_vc_remind` `/biz_add` `/biz_kick`"), inline=False)
    e2.add_field(name="🔮 Sfere", value=(
        "`/sfere_panel` — objavi poruku s gumbima **Napad** i **Obrana** (klik pita kad se lista zatvara i pokreće je)\n"
        "`/sfere_prio` `/sfere_prio_off` — priority rola · `/sfere_kraj` — obriši liste u ovom kanalu · `/sfere_status` `/sfere_help`\n"
        "`/sfere_kick_role` — odaberi koje rolove smiju micati ljude s liste (gumb **Makni**), admini uvijek mogu.\n"
        "*Lista se zatvara 5 min prije (stiže popis), briše 10 min nakon.*"), inline=False)
    e2.add_field(name="🛡️ Verifikacija", value=(
        "`/verification-setup` `/verification-status` `/rank-add` `/rank-remove` `/rank-list`\n"
        "`/hc-role-add` `/hc-role-remove` `/hc-role-list` `/copy-role`"), inline=False)
    e2.add_field(name="🗂️ Arhiva", value=(
        "`/zadnja_lista` — prikaži spremljenu zadnju INF/RP/BIZ/Sfere listu ili tablicu bonusa (zadnjih 5 po eventu)\n"
        "`/bonus_vrati` — vrati tablicu bonusa iz arhive"), inline=False)
    e2.add_field(name="💰 Bonus", value=(
        "`/eventsetup` `/bonus_status` `/event` `/bonusadd` `/bonusmin` `/bonusrem` `/event_kraj` `/evtab`\n"
        "`/bonus_tablica` `/bonus_dodaj` `/bonus_oduzmi` `/bonus_ukloni`\n"
        "`/bonus_ispis` `/bonus_reset` `/bonus_kanal` `/bonus_role` `/bonushelp`"), inline=False)
    e2.set_footer(text="Većinu komandi mogu koristiti samo admini.")
    return [e1, e2]

def _help_embed_short():
    """Kratki /help: broj komandi + po jedan set komandi za svaki event. Detalji su u /<event>_help."""
    e = NHEmbed(title=f"{family_name()} — Komande", color=NH_CREAM)
    e.add_field(name="📊 Broj komandi", value=_command_count_text(), inline=False)
    e.add_field(name="🧩 Svaki event ima svoje (postavke · status · pomoć)", value=(
        "🚛 INF: `/inf_setup` `/inf_status` `/inf_help`\n🎭 RP: `/rp_setup` `/rp_status` `/rp_help`\n"
        "💼 BIZ: `/biz_setup` `/biz_status` `/biz_help`\n💰 Bonus: `/eventsetup` `/bonus_status` `/bonushelp`\n"
        "🔮 Sfere: `/sfere_panel` `/sfere_status` `/sfere_help`"), inline=False)
    e.add_field(name="🔹 Opće", value=(
        "`/setup` ime familije + svi kanali · `/status` pregled servera · `/ping`\n"
        "`/evtab` tablica bonusa · `/zadnja_lista` arhiva · `/verification-setup` verifikacija"), inline=False)
    e.set_footer(text="Detaljan popis komandi događaja: /inf_help, /rp_help, /biz_help, /bonushelp, /sfere_help")
    return e

@bot.tree.command(name="help", description="Kratki popis komandi i broj komandi po eventu.")
async def help_all(interaction: discord.Interaction):
    try:
        await interaction.response.send_message(embed=_help_embed_short(), ephemeral=True)
    except Exception as e:
        print(f"❌ /help embed: {type(e).__name__}: {e}")
        if not interaction.response.is_done():
            await interaction.response.send_message(
                "Komande: `/setup` `/status` · INF `/inf_help` · RP `/rp_help` · BIZ `/biz_help` · "
                "Bonus `/bonushelp` · Sfere `/sfere_help`", ephemeral=True)

@bot.tree.command(name="rp_help", description="Prikazuje sve RP komande.")
@app_commands.default_permissions(administrator=True)
async def helprp(interaction: discord.Interaction):
    e = NHEmbed(title=f"{family_name()} — RP Komande", color=NH_CREAM)
    e.add_field(name="/rp_setup", value="Interaktivni wizard — kanal, vremena, slotovi, sati (max 3x/dan), priority rola, VC lampice.", inline=False)
    e.add_field(name="/rp_force_start", value="Ručno pokreće RP event odmah.", inline=False)
    e.add_field(name="/rp_force_end", value="Zaustavlja RP event bez izvlačenja.", inline=False)
    e.add_field(name="/rp_reroll", value="Bira novog RP pobjednika — lista ostaje ista.", inline=False)
    e.add_field(name="/rp_winner", value="Ponovo objavljuje zadnjeg RP pobjednika.", inline=False)
    e.add_field(name="/rp_history", value="Zadnjih 5 RP pobjednika.", inline=False)
    e.add_field(name="/rp_status", value="Stanje RP eventa.", inline=False)
    e.add_field(name="/rp_add @korisnik", value="Dodaj korisnika na RP listu dok je event aktivan.", inline=False)
    e.add_field(name="/rp_kick @korisnik", value="Makni korisnika s RP liste.", inline=False)
    e.add_field(name="/rp_remind", value="Ručno šalje podsjetnik za RP event.", inline=False)
    e.add_field(name="/rp_vc_remind", value="Odmah šalje DM svima na RP listi.", inline=False)
    e.add_field(name="/rp_blokira_inf", value=f"Uključi/isključi: kad je RP sat aktivan, INF se ne pokreće. Trenutno: **{'DA' if _G.RP_BLOCKS_INF else 'NE'}**", inline=False)
    e.set_footer(text="Sve admin komande vidljive su samo tebi.")
    await interaction.response.send_message(embed=e, ephemeral=True)

@bot.tree.command(name="biz_help", description="Prikazuje sve BIZ komande.")
@app_commands.default_permissions(administrator=True)
async def helpbiz(interaction: discord.Interaction):
    e = NHEmbed(title=f"{family_name()} — BIZ Komande", color=NH_CREAM)
    e.add_field(name="/biz_setup", value="Interaktivni wizard — kanal, vremena, slotovi, sati (max 2x/dan), priority rola, VC lampice.", inline=False)
    e.add_field(name="/biz_force_start", value="Ručno pokreće BIZ event odmah.", inline=False)
    e.add_field(name="/biz_force_end", value="Zaustavlja BIZ event bez izvlačenja.", inline=False)
    e.add_field(name="/biz_reroll", value="Bira novog BIZ pobjednika — lista ostaje ista.", inline=False)
    e.add_field(name="/biz_winner", value="Ponovo objavljuje zadnjeg BIZ pobjednika.", inline=False)
    e.add_field(name="/biz_history", value="Zadnjih 5 BIZ pobjednika.", inline=False)
    e.add_field(name="/biz_status", value="Stanje BIZ eventa.", inline=False)
    e.add_field(name="/biz_add @korisnik", value="Dodaj korisnika na BIZ listu dok je event aktivan.", inline=False)
    e.add_field(name="/biz_kick @korisnik", value="Makni korisnika s BIZ liste.", inline=False)
    e.add_field(name="/biz_remind", value="Ručno šalje podsjetnik za BIZ event.", inline=False)
    e.add_field(name="/biz_vc_remind", value="Odmah šalje DM svima na BIZ listi.", inline=False)
    e.set_footer(text="Sve admin komande vidljive su samo tebi.")
    await interaction.response.send_message(embed=e, ephemeral=True)

def _bonus_help_embed():
    e = NHEmbed(title=f"{family_name()} — Bonus Komande", color=NH_CREAM)
    e.add_field(name="/eventsetup", value="Interaktivni wizard — kanal, dan i sat ispisa/reseta, rola za unos, pokreni/zaustavi unos, tablica, reset.", inline=False)
    e.add_field(name="/bonus_status", value="Pregled bonusa: je li unos aktivan, kanal, role, broj igrača i ukupan iznos, kada je automatski ispis.", inline=False)
    e.add_field(name="/event  ili  /bonusadd", value="Pokreće unos bonusa u kanalu i dodaje listu. Piši `@korisnik iznos` (npr. `@jakov 10000`) — bot zbraja. Listu možeš poslati u jednoj poruci: `/event` pa u novim redovima `@jakov 10000`, `@leon 1000`...", inline=False)
    e.add_field(name="/bonusmin", value="Oduzima bonus označenima: `@jakov 20000` → jakovu se oduzima 20.000. Radi i lista: `@jakov 20000 @leon 500` (ili poruka `/bonusmin` + novi redovi).", inline=False)
    e.add_field(name="/bonusrem", value="Briše bonuse **svima koje označiš**: `/bonusrem @jakov @leon` → obojica nestaju iz tablice.", inline=False)
    e.add_field(name="/event_kraj", value="Zaustavlja unos (podaci ostaju do ispisa).", inline=False)
    e.add_field(name="/evtab", value="Ispis trenutne tablice bonusa (isto i `/bonus_tablica`). *(svi mogu koristiti)*", inline=False)
    e.add_field(name="/bonus_dodaj  /bonus_oduzmi  /bonus_ukloni", value="Ručno dodaj / oduzmi bonus ili makni jednog korisnika (`@korisnik iznos`).", inline=False)
    e.add_field(name="/bonus_ispis  /bonus_reset  /bonus_kanal", value="Odmah ispiši tablicu u kanal · obriši cijelu tablicu (uz potvrdu) · postavi kanal za ispis.", inline=False)
    e.add_field(name="/bonus_role", value="Odaberi jednu ili više rola koje smiju unositi bonuse (admini uvijek mogu).", inline=False)
    e.add_field(name="📅 Automatika", value=f"**{_bonus_schedule_text().capitalize()}** (Europe/Zagreb) bot ispiše tablicu i resetira je. Nakon ispisa tablica se briše (od nule za novi tjedan). Mijenja se u /eventsetup.", inline=False)
    e.set_footer(text="Unos preko poruka: admini + opcionalna bonus rola. Komande /bonusadd, /bonusmin, /bonusrem samo admini.")
    return e

# ==========================================
# STATUS KOMANDE — /status (cijeli server) + svaki event ima svoj status i help
# ==========================================
def _status_channel_line(guild: discord.Guild, ch_id):
    """(tekst, problem?) za kanal eventa — uključuje provjeru dozvola bota."""
    if not ch_id:
        return "❌ kanal nije postavljen — `/setup`", True
    ch = guild.get_channel(ch_id)
    if ch is None:
        return f"⚠️ kanal ID `{ch_id}` ne postoji na ovom serveru — `/setup`", True
    perms = ch.permissions_for(guild.me)
    missing = [n for n, ok in (("pregled kanala", perms.view_channel), ("slanje poruka", perms.send_messages),
                               ("embed linkovi", perms.embed_links)) if not ok]
    if missing:
        return f"⚠️ {ch.mention} — botu fali: {', '.join(missing)}", True
    return f"✅ {ch.mention}", False


@bot.tree.command(name="status", description="Pregled cijelog servera: INF, RP, BIZ, bonus, Sfere i spremanje.")
@app_commands.default_permissions(administrator=True)
@app_commands.guild_only()
async def status_all(interaction: discord.Interaction):
    g = interaction.guild
    now = datetime.now(TIMEZONE)
    minute = now.minute
    problems = 0

    def event_block(ch_id, active, locked, parts, slots, next_txt):
        nonlocal problems
        line, bad = _status_channel_line(g, ch_id)
        problems += 1 if bad else 0
        if active:
            state = f"🟢 AKTIVAN — {'🔒 zaključan' if locked else '🔓 otvoren'} · lista {len(parts)}/{slots}"
        else:
            state = f"⚪ nije aktivan · {next_txt}"
        return f"{line}\n{state}"

    inf_next = f"sljedeći start za **{(_G.START_MINUTE - minute) % 60} min** (:{str(_G.START_MINUTE).zfill(2)})"
    rp_hrs = ", ".join(f"{h:02d}:XX" for h in sorted(_G.RP_HOURS)) if _G.RP_HOURS else "sati nisu postavljeni"
    biz_hrs = ", ".join(f"{h:02d}:XX" for h in sorted(_G.BIZ_HOURS)) if _G.BIZ_HOURS else "sati nisu postavljeni"

    e = NHEmbed(title=f"📊 {family_name()} — Status · {g.name}", color=NH_CREAM)
    e.add_field(name="🚛 INF  ·  /inf_status", value=event_block(
        _G.CHANNEL_ID, _G.event_active, _G.join_button_locked, _G.current_participants, _G.MAX_SLOTS, inf_next), inline=False)
    e.add_field(name="🎭 RP  ·  /rp_status", value=event_block(
        _G.RP_CHANNEL_ID, _G.rp_event_active, _G.rp_join_button_locked, _G.rp_current_participants, _G.RP_MAX_SLOTS,
        f"sati: {rp_hrs}"), inline=False)
    e.add_field(name="💼 BIZ  ·  /biz_status", value=event_block(
        _G.BIZ_CHANNEL_ID, _G.biz_event_active, _G.biz_join_button_locked, _G.biz_current_participants, _G.BIZ_MAX_SLOTS,
        f"sati: {biz_hrs}"), inline=False)
    b = _G.BONUS
    b_line, b_bad = _status_channel_line(g, b.get('channel_id'))
    problems += 1 if b_bad else 0
    e.add_field(name="💰 Bonus  ·  /bonus_status", value=(
        f"{b_line}\n{'🟢 unos aktivan' if b.get('active') else '⚪ unos nije aktivan'} · "
        f"{len(b.get('totals') or {})} igrača u tablici"), inline=False)
    e.add_field(name="🔮 Sfere  ·  /sfere_status", value=f"{len(_G.sfere_events)} aktivnih lista", inline=True)
    e.add_field(name="🚫 Ban / blacklist", value=f"{len(_G.BAN_USERS)} / {len(_G.BLACKLIST_USERS)}", inline=True)
    counts, total = _command_counts()
    e.add_field(name="🧮 Komande", value=f"{total}/{DISCORD_COMMAND_LIMIT} (`/help` za popis)", inline=True)
    e.add_field(name="💾 Spremanje", value=_storage_backend_text(), inline=False)
    if problems:
        e.set_footer(text=f"⚠️ {problems} problem(a) — popravi u /setup · {now.strftime('%H:%M')}")
    else:
        e.set_footer(text=f"Kanali su u redu · {now.strftime('%H:%M')} ({TIMEZONE})")
    await interaction.response.send_message(embed=e, ephemeral=True)


@bot.tree.command(name="bonus_status", description="[Bonus] Unos, kanal, role, tablica i vrijeme automatskog ispisa.")
@app_commands.default_permissions(administrator=True)
@app_commands.guild_only()
async def bonus_status(interaction: discord.Interaction):
    g = interaction.guild
    b = _G.BONUS
    ch_line, _bad = _status_channel_line(g, b.get('channel_id'))
    roles = [g.get_role(int(r)) for r in (b.get('role_ids') or [])]
    roles_txt = ", ".join(r.mention for r in roles if r) or "samo admini"
    totals = b.get('totals') or {}
    try:
        grand = _fmt_money(sum(int(v) for v in totals.values()))
    except Exception:
        grand = "?"
    e = NHEmbed(title=f"💰 {family_name()} — Bonus status", color=NH_CREAM)
    e.add_field(name="Unos", value="🟢 aktivan" if b.get('active') else "⚪ nije aktivan", inline=True)
    e.add_field(name="Igrača u tablici", value=str(len(totals)), inline=True)
    e.add_field(name="Ukupno", value=grand, inline=True)
    e.add_field(name="📡 Kanal za ispis", value=ch_line, inline=False)
    e.add_field(name="🔑 Tko smije unositi", value=roles_txt, inline=False)
    e.add_field(name="📅 Automatski ispis i reset", value=f"**{_bonus_schedule_text().capitalize()}** (Europe/Zagreb)", inline=False)
    e.set_footer(text="/eventsetup za postavke • /bonushelp za sve komande")
    await interaction.response.send_message(embed=e, ephemeral=True)


@bot.tree.command(name="sfere_status", description="[Sfere] Aktivne liste, priority rola i paneli na ovom serveru.")
@app_commands.default_permissions(administrator=True)
@app_commands.guild_only()
async def sfere_status(interaction: discord.Interaction):
    g = interaction.guild
    evs = sorted(_G.sfere_events.values(), key=lambda x: x.get('end_ts', 0))
    lines = []
    for ev in evs[:10]:
        ch = g.get_channel(ev.get('channel_id'))
        label, emoji, _txt = SFERE_MODES.get(ev.get('mode'), ('Lista', '📋', ''))
        lines.append(f"{emoji} **{label}** u {ch.mention if ch else '?'} — {len(ev.get('participants') or [])}/{ev.get('max_slots', '?')}"
                     f" · zatvara <t:{int(ev.get('end_ts', 0))}:R>{' · 🔒' if ev.get('locked') else ''}")
    if len(evs) > 10:
        lines.append(f"… i još {len(evs) - 10}")
    prio = g.get_role(_G.SFERE_PRIORITY_ROLE_ID) if _G.SFERE_PRIORITY_ROLE_ID else None
    kicks = [g.get_role(int(r)) for r in (_G.SFERE_KICK_ROLE_IDS or [])]
    e = NHEmbed(title=f"🔮 {family_name()} — Sfere status", color=NH_CREAM)
    e.add_field(name=f"Aktivne liste ({len(evs)})", value="\n".join(lines) or "*nema aktivnih lista*", inline=False)
    e.add_field(name="⭐ Priority rola", value=prio.mention if prio else "*nije postavljena*", inline=True)
    e.add_field(name="➖ Smiju micati s liste", value=", ".join(r.mention for r in kicks if r) or "samo admini", inline=True)
    e.add_field(name="📌 Paneli", value=str(len(_G.SFERE_PANEL_MESSAGES)), inline=True)
    e.set_footer(text="/sfere_panel objavljuje panel • /sfere_help za sve komande")
    await interaction.response.send_message(embed=e, ephemeral=True)


@bot.tree.command(name="sfere_help", description="[Sfere] Prikazuje sve Sfere komande.")
@app_commands.default_permissions(administrator=True)
async def sfere_help(interaction: discord.Interaction):
    e = NHEmbed(title=f"{family_name()} — Sfere Komande", color=NH_CREAM)
    e.add_field(name="/sfere_panel", value="Objavljuje poruku s gumbima **Napad** i **Obrana** — klik pita kad se lista zatvara i pokreće je.", inline=False)
    e.add_field(name="/sfere_status", value="Aktivne liste, priority rola i paneli na ovom serveru.", inline=False)
    e.add_field(name="/sfere_prio @Rol  ·  /sfere_prio_off", value="Priority rola (ima prednost kad je lista puna) · uklanja je.", inline=False)
    e.add_field(name="/sfere_kick_role", value="Odaberi koje rolove smiju micati ljude s liste (gumb **Makni**). Admini uvijek mogu.", inline=False)
    e.add_field(name="/sfere_kraj", value="Odmah briše sve aktivne Sfere liste u ovom kanalu.", inline=False)
    e.add_field(name="/zadnja_lista", value="Prikaži spremljenu zadnju Sfere listu (i INF/RP/BIZ/bonus).", inline=False)
    e.set_footer(text="Lista se zatvara 5 min prije (stiže popis), briše 10 min nakon.")
    await interaction.response.send_message(embed=e, ephemeral=True)


@bot.tree.command(name="bonushelp", description="Prikazuje sve komande za tjedne bonuse.")
@app_commands.default_permissions(administrator=True)
async def bonushelp(interaction: discord.Interaction):
    await interaction.response.send_message(embed=_bonus_help_embed(), ephemeral=True)



# ==========================================
# SFERE EVENT
#  /sfere_panel objavi poruku s gumbom "Lista" -> klik otvara prozor s pitanjem kad se lista zatvara
#  -> bot objavi listu; u upisano vrijeme briše poruku za ulazak (+ najavu i bilješke), sprema kopiju
#  u arhivu (/zadnja_lista) i objavi gotov popis; popis se briše 10 min nakon objave.
#  Može biti više lista istovremeno.
# ==========================================
SFERE_KEY = 'sfere.json'
SFERE_SETTINGS_KEY = 'sfere_settings.json'
SFERE_DEFAULT_SLOTS = 10
SFERE_MAX_SLOTS = 50
SFERE_LIST_DELETE_MIN = 10      # gotov popis se briše ovoliko minuta nakon objave
SFERE_LATE_GRACE_MIN = 2       # ako je bot zakasnio više od ovoga, ne objavljuje popis, samo počisti

# Po serveru (GuildState): SFERE_PRIORITY_ROLE_ID, SFERE_KICK_ROLE_IDS (rolovi koji smiju micati ljude s liste; admini uvijek),
# sfere_events (id poruke liste -> {id, channel_id, end_ts (=zatvaranje), max_slots, participants, names, locked, msg_ids, list_msg_ids, delete_ts})

_SFERE_TIME_RE = re.compile(r'^\s*(\d{1,2})(?:\s*[:.hH]\s*(\d{2}))?\s*$')

def _sfere_parse_time(text: str):
    """'21:30' / '21.30' / '21' -> sljedeći takav trenutak (danas ili sutra) kao aware datetime, ili None."""
    m = _SFERE_TIME_RE.match(text or '')
    if not m:
        return None
    h, mi = int(m.group(1)), int(m.group(2) or 0)
    if h > 23 or mi > 59:
        return None
    now = datetime.now(TIMEZONE)
    cand = TIMEZONE.localize(datetime.combine(now.date(), dtime(h, mi)))
    if cand <= now:
        cand = TIMEZONE.localize(datetime.combine(now.date() + timedelta(days=1), dtime(h, mi)))
    return cand

def _sfere_save_settings():
    _gwrite(SFERE_SETTINGS_KEY, {'priority_role_id': _G.SFERE_PRIORITY_ROLE_ID,
                                       'kick_role_ids': _G.SFERE_KICK_ROLE_IDS})

def _sfere_persist():
    _gwrite(SFERE_KEY, {'events': [
        dict(ev, names={str(k): v for k, v in ev['names'].items()}) for ev in _G.sfere_events.values()
    ]})

SFERE_MODES = {'napad': ('Napad', '⚔️', 'napadamo'), 'obrana': ('Obrana', '🛡️', 'branimo')}

def _sfere_mode(ev):
    return SFERE_MODES.get(ev.get('mode'))

def _sfere_target(ev) -> str:
    """Protiv koga (neobavezno); prazno ako nije upisano."""
    return (ev.get('target') or '').strip()

def _sfere_mode_label(ev) -> str:
    """Npr. '⚔️ Napad protiv X' / '🛡️ Obrana protiv X' (bez 'protiv' ako meta nije upisana)."""
    md = _sfere_mode(ev)
    if not md:
        return ''
    t = _sfere_target(ev)
    return f"{md[1]} {md[0]}" + (f" protiv {t}" if t else "")

def _sfere_end_at(ev):
    return datetime.fromtimestamp(ev['end_ts'], TIMEZONE)

def _sfere_has_prio(member) -> bool:
    return bool(_G.SFERE_PRIORITY_ROLE_ID and member and any(r.id == _G.SFERE_PRIORITY_ROLE_ID for r in member.roles))

def _sfere_entry_text(ev, guild, uid) -> str:
    member = guild.get_member(uid) if guild else None
    name = ev['names'].get(uid)
    if name is None:
        name = member.display_name if member else f"<@{uid}>"
        ev['names'][uid] = name
    star = "⭐ " if _sfere_has_prio(member) else ""
    return f"{star}{name}"

def _sfere_can_manage(ev, user) -> bool:
    """Micati ljude s liste smiju admini i članovi s jednom od odabranih rola (/sfere_kick_role)."""
    if not isinstance(user, discord.Member):
        return False
    if user.guild_permissions.administrator:
        return True
    return any(r.id in _G.SFERE_KICK_ROLE_IDS for r in user.roles)

def _sfere_kick_roles_text() -> str:
    return ", ".join(f"<@&{rid}>" for rid in _G.SFERE_KICK_ROLE_IDS) if _G.SFERE_KICK_ROLE_IDS else "*nijedna — samo admini*"

def build_sfere_embed(ev):
    channel = bot.get_channel(ev['channel_id'])
    guild = channel.guild if channel else None
    end_at = _sfere_end_at(ev)
    lines = [_sfere_entry_text(ev, guild, uid) for uid in ev['participants'][:ev['max_slots']]]
    ts = int(end_at.timestamp())
    info = [("Zatvaranje", f"{end_at.strftime('%H:%M')} · {end_at.strftime('%d.%m.')}" + ("\nlista zatvorena" if ev['locked'] else ""))]
    md = _sfere_mode(ev)
    if md:
        t = _sfere_target(ev)
        info.insert(0, ("Sfera", f"{md[1]} {md[0]} — {md[2]}" + (f" **{t}**" if t else "")))
    return build_nh_list_embed(
        title=f"{family_name()} — Sfere Lista · {md[0]}" if md else f"{family_name()} — Sfere Lista",
        subtitle=(f"Sfere ({md[2]}{' ' + _sfere_target(ev) if _sfere_target(ev) else ''}) — " if md else "Sfere — ") + f"prvih **{ev['max_slots']}** dobiva mjesto. Lista se zatvara <t:{ts}:R>.",
        lines=lines, count=len(ev['participants']), max_slots=ev['max_slots'],
        locked=ev['locked'], info=info,
        footer="Klikni gumb ispod i osiguraj mjesto",
        legend=_PRIO_LEGEND)

def _sfere_disabled_view():
    v = discord.ui.View()
    v.add_item(discord.ui.Button(label="Udi na Sfere listu", style=discord.ButtonStyle.success, disabled=True))
    v.add_item(discord.ui.Button(label="Izađi sa Sfere liste", style=discord.ButtonStyle.danger, disabled=True))
    v.add_item(discord.ui.Button(label="Makni", style=discord.ButtonStyle.secondary, disabled=True))
    return v

async def _sfere_refresh(ev, message=None):
    try:
        if message is None:
            channel = await _get_channel(ev['channel_id'])
            if channel is None:
                return
            message = channel.get_partial_message(ev['id'])
        await message.edit(embed=build_sfere_embed(ev), view=SfereJoinButtonView())
    except Exception as e:
        print(f"⚠️ sfere refresh: {e}")

class SfereJoinButtonView(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    @discord.ui.button(label="Udi na Sfere listu", style=discord.ButtonStyle.success, custom_id="sfere_join")
    async def join(self, interaction: discord.Interaction, button: discord.ui.Button):
        try:
            ev = _G.sfere_events.get(interaction.message.id)
            if ev is None:
                await interaction.response.send_message("❌ Ova Sfere lista više nije aktivna.", ephemeral=True); return
            if ev['locked']:
                await interaction.response.send_message("🔒 Lista je zaključana!", ephemeral=True); return
            uid = interaction.user.id
            if uid in _G.BAN_USERS:
                await interaction.response.send_message("🚫 Baniran/a si.", ephemeral=True); return
            if uid in ev['participants']:
                await interaction.response.send_message("⚠️ Već si na listi!", ephemeral=True); return

            guild = interaction.guild
            member = guild.get_member(uid) if guild else None
            nick = member.display_name if member else interaction.user.display_name
            has_priority = _sfere_has_prio(member)

            if len(ev['participants']) >= ev['max_slots']:
                if not has_priority:
                    await interaction.response.send_message(f"❌ Lista je puna ({ev['max_slots']}/{ev['max_slots']}).", ephemeral=True); return
                bumped = _priority_bump(guild, ev['participants'], _G.SFERE_PRIORITY_ROLE_ID, uid)
                if bumped is None:
                    await interaction.response.send_message("❌ Lista je puna i svi imaju priority rolu.", ephemeral=True); return
                bm = guild.get_member(bumped) if guild else None
                bn = bm.display_name if bm else ev['names'].get(bumped, f"<@{bumped}>")
                ev['participants'].remove(bumped)
                ev['names'].pop(bumped, None)
                ev['participants'].append(uid)
                ev['names'][uid] = nick
                _sfere_persist()
                await interaction.response.send_message(f"⭐ Ušao/la priority rolom! **{bn}** izbačen/a.", ephemeral=True)
                await _sfere_refresh(ev, interaction.message)
                try:
                    note = await interaction.channel.send(f"⭐ **{nick}** ušao/la priority rolom i izbacio/la **{bn}** sa Sfere liste!")
                    ev['msg_ids'].append(note.id)
                    _sfere_persist()
                except Exception:
                    pass
                return

            ev['participants'].append(uid)
            ev['names'][uid] = nick
            _sfere_persist()
            prefix = "⭐ " if has_priority else ""
            await interaction.response.send_message(f"✅ **{prefix}{nick}** na Sfere listi! ({len(ev['participants'])}/{ev['max_slots']})", ephemeral=True)
            await _sfere_refresh(ev, interaction.message)
        except Exception as e:
            print(f"❌ sfere_join: {e}")
            try: await interaction.response.send_message("❌ Greška. Pokušaj ponovo.", ephemeral=True)
            except Exception: pass

    @discord.ui.button(label="Izađi sa Sfere liste", style=discord.ButtonStyle.danger, custom_id="sfere_leave")
    async def leave(self, interaction: discord.Interaction, button: discord.ui.Button):
        try:
            ev = _G.sfere_events.get(interaction.message.id)
            if ev is None:
                await interaction.response.send_message("❌ Ova Sfere lista više nije aktivna.", ephemeral=True); return
            if ev['locked']:
                await interaction.response.send_message("🔒 Lista je zaključana.", ephemeral=True); return
            uid = interaction.user.id
            if uid not in ev['participants']:
                await interaction.response.send_message("⚠️ Nisi na Sfere listi!", ephemeral=True); return
            ev['participants'].remove(uid)
            ev['names'].pop(uid, None)
            _sfere_persist()
            member = interaction.guild.get_member(uid) if interaction.guild else None
            nick = member.display_name if member else interaction.user.display_name
            await interaction.response.send_message(f"✅ **{nick}** skinut/a sa Sfere liste.", ephemeral=True)
            await _sfere_refresh(ev, interaction.message)
        except Exception as e:
            print(f"❌ sfere_leave: {e}")
            try: await interaction.response.send_message("❌ Greška.", ephemeral=True)
            except Exception: pass

    @discord.ui.button(label="Makni", style=discord.ButtonStyle.secondary, custom_id="sfere_kick")
    async def kick(self, interaction: discord.Interaction, button: discord.ui.Button):
        try:
            ev = _G.sfere_events.get(interaction.message.id)
            if ev is None:
                await interaction.response.send_message("❌ Ova Sfere lista više nije aktivna.", ephemeral=True); return
            if not _sfere_can_manage(ev, interaction.user):
                await interaction.response.send_message(
                    f"❌ Ljude s liste smiju micati samo admini i role: {_sfere_kick_roles_text()}",
                    ephemeral=True, allowed_mentions=discord.AllowedMentions.none()); return
            if ev['locked']:
                await interaction.response.send_message("🔒 Lista je zaključana.", ephemeral=True); return
            if not ev['participants']:
                await interaction.response.send_message("ℹ️ Lista je prazna.", ephemeral=True); return
            view = SfereKickView(ev['id'])
            await interaction.response.send_message(view.text(), view=view, ephemeral=True)
        except Exception as e:
            print(f"❌ sfere_kick: {e}")
            try: await interaction.response.send_message("❌ Greška.", ephemeral=True)
            except Exception: pass

class SfereKickView(discord.ui.View):
    """Privatna (ephemeral) poruka samo za vlasnika liste: ➖ pokraj svake osobe."""
    PAGE = 20   # 4 reda po 5 gumba + red za listanje

    def __init__(self, ev_id, page=0):
        super().__init__(timeout=300)
        self.ev_id = ev_id
        self.page = page
        self._build()

    def _parts(self):
        ev = _G.sfere_events.get(self.ev_id)
        return (ev, ev['participants'][:ev['max_slots']]) if ev else (None, [])

    def _pages(self, n):
        return max(1, (n + self.PAGE - 1) // self.PAGE)

    def text(self):
        ev, parts = self._parts()
        if not parts:
            return "ℹ️ Lista je prazna."
        pages = self._pages(len(parts))
        pg = f" (stranica {self.page + 1}/{pages})" if pages > 1 else ""
        return f"➖ Klikni na osobu koju želiš maknuti s liste{pg}. *Ovo vidiš samo ti.*"

    def _build(self):
        self.clear_items()
        ev, parts = self._parts()
        pages = self._pages(len(parts))
        self.page = max(0, min(self.page, pages - 1))
        start = self.page * self.PAGE
        for i, uid in enumerate(parts[start:start + self.PAGE]):
            name = (ev['names'].get(uid) or f"<@{uid}>")
            btn = discord.ui.Button(label=f"➖ {start + i + 1}. {name}"[:80],
                                    style=discord.ButtonStyle.danger, row=i // 5)
            btn.callback = self._make_remove(uid)
            self.add_item(btn)
        if pages > 1:
            prev = discord.ui.Button(label="◀", style=discord.ButtonStyle.secondary, row=4, disabled=self.page == 0)
            nxt = discord.ui.Button(label="▶", style=discord.ButtonStyle.secondary, row=4, disabled=self.page >= pages - 1)
            prev.callback = self._turn(-1)
            nxt.callback = self._turn(+1)
            self.add_item(prev)
            self.add_item(nxt)

    def _turn(self, delta):
        async def cb(interaction: discord.Interaction):
            ev = _G.sfere_events.get(self.ev_id)
            if ev is None or not _sfere_can_manage(ev, interaction.user):
                await interaction.response.edit_message(content="❌ Nedostupno.", view=None); return
            self.page += delta
            self._build()
            await interaction.response.edit_message(content=self.text(), view=self)
        return cb

    def _make_remove(self, uid):
        async def cb(interaction: discord.Interaction):
            try:
                ev = _G.sfere_events.get(self.ev_id)
                if ev is None:
                    await interaction.response.edit_message(content="❌ Ova Sfere lista više nije aktivna.", view=None); return
                if not _sfere_can_manage(ev, interaction.user):
                    await interaction.response.send_message("❌ Nemaš dozvolu za micanje ljudi s liste.", ephemeral=True); return
                if ev['locked']:
                    await interaction.response.edit_message(content="🔒 Lista je zaključana.", view=None); return
                if uid in ev['participants']:
                    ev['participants'].remove(uid)
                    ev['names'].pop(uid, None)
                    _sfere_persist()
                self._build()
                await interaction.response.edit_message(content=self.text(), view=self if ev['participants'] else None)
                await _sfere_refresh(ev)
            except Exception as e:
                print(f"❌ sfere_kick_remove: {e}")
                try: await interaction.response.send_message("❌ Greška.", ephemeral=True)
                except Exception: pass
        return cb

async def _sfere_close(ev):
    """U upisano vrijeme: spremi arhivu, obriši poruku za ulazak (+ najavu i bilješke) i objavi gotov popis."""
    ev['locked'] = True
    end_at = _sfere_end_at(ev)
    _archive_event('sfere', ev['participants'][:ev['max_slots']], ev['names'], ev['channel_id'], ref=ev['id'],
                   extra={'sfera': end_at.strftime('%d.%m. %H:%M'), 'mode': ev.get('mode'), 'target': _sfere_target(ev) or None})
    ev.setdefault('list_msg_ids', [])
    ev['delete_ts'] = (datetime.now(TIMEZONE) + timedelta(minutes=SFERE_LIST_DELETE_MIN)).timestamp()
    _sfere_persist()   # prvo zapiši da se zatvaranje ne ponavlja ako nešto pukne
    channel = await _get_channel(ev['channel_id'])
    if channel is None or getattr(getattr(channel, 'guild', None), 'id', None) != _cur_gid.get():
        return
    # 1) obriši poruku s gumbima za ulazak, @everyone najavu i bilješke o priority izbacivanju
    for mid in list(ev['msg_ids']):
        try:
            await channel.get_partial_message(mid).delete()
        except discord.NotFound:
            pass
        except Exception as e:
            print(f"⚠️ Sfere brisanje {mid}: {e}; poruka ostaje za ponovni pokušaj.")
            continue
        ev['msg_ids'].remove(mid)
        _sfere_persist()
    # 2) objavi gotov popis (osim ako je bot jako zakasnio)
    if datetime.now(TIMEZONE) > end_at + timedelta(minutes=SFERE_LATE_GRACE_MIN):
        ev['delete_ts'] = 0   # zakasnjeli popis nema smisla — samo počisti
        _sfere_persist()
        return
    guild = getattr(channel, 'guild', None)
    if ev['participants']:
        md = _sfere_mode(ev)
        lines = [f"🔮 **Sfere lista{' — ' + _sfere_mode_label(ev) if md else ''} — zatvorena u {end_at.strftime('%H:%M')}:**"]
        lines += [f"{i}. {_sfere_entry_text(ev, guild, uid)}"
                  for i, uid in enumerate(ev['participants'][:ev['max_slots']], start=1)]
    else:
        md = _sfere_mode(ev)
        lines = [f"😢 **Nitko nije na Sfere listi{' (' + _sfere_mode_label(ev) + ')' if md else ''}** (zatvorena u {end_at.strftime('%H:%M')})."]
    try:
        for chunk in _chunk_lines(lines):
            m = await channel.send(chunk)
            ev['list_msg_ids'].append(m.id)
            _sfere_persist()
    except Exception as e:
        print(f"⚠️ sfere close send: {e}")
    ev['delete_ts'] = (datetime.now(TIMEZONE) + timedelta(minutes=SFERE_LIST_DELETE_MIN)).timestamp()
    _sfere_persist()
    print(f"🔒 Sfere lista {ev['id']} zatvorena, popis poslan (briše se za {SFERE_LIST_DELETE_MIN} min)")

async def _sfere_cleanup(ev):
    """Obriši poruke nakon 10 min; neuspjele pokušaje sačuvaj, arhiva ostaje."""
    if not ev.get('locked'):
        _archive_event('sfere', ev['participants'][:ev['max_slots']], ev['names'], ev['channel_id'], ref=ev['id'],
                       extra={'sfera': _sfere_end_at(ev).strftime('%d.%m. %H:%M'), 'mode': ev.get('mode'), 'target': _sfere_target(ev) or None})
    ev['locked'] = True
    ev['delete_ts'] = 0
    channel = await _get_channel(ev['channel_id'])
    if channel is not None and getattr(getattr(channel, 'guild', None), 'id', None) == _cur_gid.get():
        for key in ('msg_ids', 'list_msg_ids'):
            for mid in list(ev.get(key, [])):
                try:
                    await channel.get_partial_message(mid).delete()
                except discord.NotFound:
                    pass
                except Exception as e:
                    print(f"⚠️ Sfere brisanje {mid}: {e}; ponavljam za 60 s.")
                    continue
                ev[key].remove(mid)
                _sfere_persist()
    if ev.get('msg_ids') or ev.get('list_msg_ids'):
        ev['retry_ts'] = datetime.now(TIMEZONE).timestamp() + 60
        _sfere_persist()
        return False
    _G.sfere_events.pop(ev['id'], None)
    _sfere_persist()
    print(f"🗑️ Sfere lista {ev['id']} obrisana")
    return True

async def _sfere_scheduler_once():
    now = datetime.now(TIMEZONE)
    for ev in list(_G.sfere_events.values()):
        try:
            if ev['locked']:
                dts = ev.get('delete_ts')
                if dts is not None and now.timestamp() >= max(float(dts), float(ev.get('retry_ts', 0))):
                    await _sfere_cleanup(ev)
            elif now >= _sfere_end_at(ev):
                await _sfere_close(ev)
        except Exception as e:
            print(f"❌ sfere_scheduler ({ev.get('id')}): {e}")


@tasks.loop(seconds=10)
async def sfere_scheduler():
    await _for_each_guild(_sfere_scheduler_once)

async def _sfere_restore():
    """Nakon restarta vrati liste koje su bile u tijeku."""
    saved = _gread(SFERE_KEY)
    if not isinstance(saved, dict):
        return
    for raw in saved.get('events', []):
        try:
            ev = {
                'id': int(raw['id']),
                'channel_id': int(raw['channel_id']),
                'end_ts': float(raw['end_ts']),
                'max_slots': int(raw.get('max_slots') or SFERE_DEFAULT_SLOTS),
                'participants': [int(x) for x in raw.get('participants', [])],
                'names': {int(k): v for k, v in (raw.get('names') or {}).items()},
                'locked': bool(raw.get('locked')),
                'msg_ids': [int(x) for x in raw.get('msg_ids', [])],
                'list_msg_ids': [int(x) for x in raw.get('list_msg_ids', [])],
                'mode': raw.get('mode') if raw.get('mode') in SFERE_MODES else None,
                'target': str(raw.get('target') or ''),
                'delete_ts': float(raw['delete_ts']) if raw.get('delete_ts') is not None else None,
                'owner_id': int(raw['owner_id']) if raw.get('owner_id') else None,
                'retry_ts': float(raw.get('retry_ts') or 0),
            }
            if ev['locked'] and ev['delete_ts'] is None:
                # staro stanje (prije promjene) — zaključanu listu počisti odmah
                ev['delete_ts'] = 0
        except Exception as e:
            print(f"⚠️ Sfere: preskačem neispravan zapis ({e})")
            continue
        _G.sfere_events[ev['id']] = ev
    if _G.sfere_events:
        print(f"♻️ Sfere: vraćeno lista: {len(_G.sfere_events)}")

async def _sfere_restore_all():
    """Nakon restarta vrati Sfere liste na svim serverima (svaki server ima svoje)."""
    for g in list(bot.guilds):
        try:
            await _run_in_guild(g.id, _sfere_restore)
        except Exception as e:
            print(f"⚠️ Sfere restore greška ({g.name}): {e}")

class SfereTimeModal(discord.ui.Modal, title="🔮 Sfere — nova lista"):
    def __init__(self, mode=None):
        super().__init__()
        self.mode = mode if mode in SFERE_MODES else None
        if self.mode:
            self.title = f"{SFERE_MODES[self.mode][1]} Sfere — {SFERE_MODES[self.mode][0]}"

    vrijeme = discord.ui.TextInput(label="Kad se lista zatvara? (npr. 21:30)", placeholder="21:30",
                                   required=True, max_length=8)
    mjesta = discord.ui.TextInput(label="Broj mjesta (prazno = 10)", placeholder="10",
                                  required=False, max_length=3)
    protiv = discord.ui.TextInput(label="Protiv koga? (nije obavezno)", placeholder="npr. ime famile / grupe",
                                  required=False, max_length=40)

    async def on_submit(self, interaction: discord.Interaction):
        end_at = _sfere_parse_time(self.vrijeme.value)
        if end_at is None:
            await interaction.response.send_message("❌ Neispravno vrijeme. Upiši npr. `21:30`.", ephemeral=True); return
        slots = SFERE_DEFAULT_SLOTS
        raw_slots = (self.mjesta.value or '').strip()
        if raw_slots:
            if not raw_slots.isdigit() or not (1 <= int(raw_slots) <= SFERE_MAX_SLOTS):
                await interaction.response.send_message(f"❌ Broj mjesta mora biti 1–{SFERE_MAX_SLOTS}.", ephemeral=True); return
            slots = int(raw_slots)
        now = datetime.now(TIMEZONE)
        if end_at <= now + timedelta(minutes=1):
            await interaction.response.send_message(
                "❌ Vrijeme zatvaranja mora biti barem 1 min od sada.", ephemeral=True); return
        channel = interaction.channel
        if channel is None:
            await interaction.response.send_message("❌ Ne mogu pronaći kanal.", ephemeral=True); return
        await interaction.response.defer(ephemeral=True)

        ev = {'id': 0, 'channel_id': channel.id, 'end_ts': end_at.timestamp(), 'max_slots': slots,
              'participants': [], 'names': {}, 'locked': False, 'msg_ids': [], 'list_msg_ids': [], 'delete_ts': None,
              'mode': self.mode,
              'target': (self.protiv.value or '').strip().replace('@', '@\u200b').replace('`', "'"),
              'owner_id': interaction.user.id}
        try:
            msg = await channel.send(embed=build_sfere_embed(ev), view=SfereJoinButtonView())
        except Exception as e:
            print(f"❌ sfere lista: {e}")
            await interaction.followup.send(f"❌ Nisam uspio objaviti listu u ovom kanalu: {e}", ephemeral=True); return
        ev['id'] = msg.id
        ev['msg_ids'] = [msg.id]
        _G.sfere_events[msg.id] = ev
        try:
            md = SFERE_MODES.get(self.mode)
            tg = ev['target']
            what = (f" {md[1]} **{md[0].upper()}{' PROTIV ' + tg.upper() if tg else ''}** — {md[2]}{' ' + tg if tg else ''}!") if md else ""
            ann = await channel.send(f"@everyone 🔮 **Sfere lista je počela!{what} Prvih {slots} ulaze! Lista se zatvara u {end_at.strftime('%H:%M')} 🔮**")
            ev['msg_ids'].append(ann.id)
        except Exception as e:
            print(f"⚠️ sfere najava: {e}")
        _sfere_persist()
        dan = "danas" if end_at.date() == now.date() else f"sutra ({end_at.strftime('%d.%m.')})"
        await interaction.followup.send(
            f"✅ Lista pokrenuta ({slots} mjesta) — zatvara se **{dan} u {end_at.strftime('%H:%M')}**. "
            f"Tad se briše poruka za ulazak, objavljuje gotov popis i sprema kopija (`/zadnja_lista`). "
            f"Popis se briše {SFERE_LIST_DELETE_MIN} min nakon objave.",
            ephemeral=True)

class SferePanelView(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    async def _open(self, interaction: discord.Interaction, mode: str):
        member = interaction.user
        if not (isinstance(member, discord.Member) and member.guild_permissions.administrator):
            await interaction.response.send_message("❌ Samo admini mogu pokrenuti Sfere listu.", ephemeral=True); return
        await interaction.response.send_modal(SfereTimeModal(mode))

    @discord.ui.button(label="Napad", emoji="⚔️", style=discord.ButtonStyle.danger, custom_id="sfere_panel_napad")
    async def napad(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self._open(interaction, 'napad')

    @discord.ui.button(label="Obrana", emoji="🛡️", style=discord.ButtonStyle.primary, custom_id="sfere_panel_obrana")
    async def obrana(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self._open(interaction, 'obrana')

@bot.tree.command(name="sfere_panel", description="Objavljuje poruku s gumbom Lista za pokretanje Sfere listi.")
@app_commands.default_permissions(administrator=True)
async def sfere_panel(interaction: discord.Interaction):
    if interaction.channel is None:
        await interaction.response.send_message("❌ Ne mogu pronaći kanal.", ephemeral=True); return
    await interaction.response.defer(ephemeral=True)
    embed = NHEmbed(
        title=f"{family_name()} — Sfere",
        description=(
            "Klikni **⚔️ Napad** (napadamo) ili **🛡️ Obrana** (branimo) — bot će te pitati kad se lista zatvara i objaviti je.\n"
            f"U to vrijeme nestaje poruka za ulazak i stiže gotov popis, koji se briše **{SFERE_LIST_DELETE_MIN} min** poslije. "
            "Zadnja lista ostaje spremljena (`/zadnja_lista`).\n"
            "*Listu pokreću samo admini.*"
        ),
        color=NH_CREAM)
    try:
        message = await interaction.channel.send(embed=embed, view=SferePanelView())
        _G.SFERE_PANEL_MESSAGES.append({'channel_id': interaction.channel.id, 'message_id': message.id})
        _G.SFERE_PANEL_MESSAGES = _G.SFERE_PANEL_MESSAGES[-100:]
        save_settings()
    except Exception as e:
        await interaction.followup.send(f"❌ Nisam uspio objaviti poruku: {e}", ephemeral=True); return
    await interaction.followup.send("✅ Poruka s gumbom objavljena.", ephemeral=True)

@bot.tree.command(name="sfere_prio", description="Postavlja priority rolu za Sfere liste (ima prednost kad je lista puna).")
@app_commands.describe(rola="Rola koja ima prednost na Sfere listi")
@app_commands.default_permissions(administrator=True)
async def sfere_prio(interaction: discord.Interaction, rola: discord.Role):
    pass  # (postavke i stanje su sada po serveru: _G)
    _G.SFERE_PRIORITY_ROLE_ID = rola.id
    _sfere_save_settings()
    await interaction.response.send_message(f"✅ Sfere priority rola: {rola.mention}", ephemeral=True,
                                            allowed_mentions=discord.AllowedMentions.none())

@bot.tree.command(name="sfere_prio_off", description="Uklanja priority rolu sa Sfere listi.")
@app_commands.default_permissions(administrator=True)
async def sfere_prio_off(interaction: discord.Interaction):
    pass  # (postavke i stanje su sada po serveru: _G)
    _G.SFERE_PRIORITY_ROLE_ID = None
    _sfere_save_settings()
    await interaction.response.send_message("✅ Sfere priority rola uklonjena.", ephemeral=True)

class SfereKickRoleView(discord.ui.View):
    """Admin bira koje rolove smiju micati ljude sa Sfere listi."""
    def __init__(self, author_id):
        super().__init__(timeout=300)
        self.author_id = author_id

    def text(self):
        return (f"➖ **Rolovi koji smiju micati ljude sa Sfere liste:** {_sfere_kick_roles_text()}\n"
                f"Odaberi rolove u izborniku (zamjenjuju trenutni odabir). Admini mogu uvijek.")

    async def _check(self, interaction):
        if interaction.user.id != self.author_id:
            await interaction.response.send_message("❌ Ovo može koristiti samo onaj tko je otvorio izbornik.", ephemeral=True)
            return False
        return True

    @discord.ui.select(cls=discord.ui.RoleSelect, placeholder="Odaberi rolove (do 25)...", min_values=1, max_values=25)
    async def pick(self, interaction: discord.Interaction, select: discord.ui.RoleSelect):
        pass  # (postavke i stanje su sada po serveru: _G)
        if not await self._check(interaction): return
        _G.SFERE_KICK_ROLE_IDS = [r.id for r in select.values]
        _sfere_save_settings()
        await interaction.response.edit_message(content=self.text(), view=self)

    @discord.ui.button(label="🗑️ Makni sve rolove", style=discord.ButtonStyle.danger)
    async def clear(self, interaction: discord.Interaction, button: discord.ui.Button):
        pass  # (postavke i stanje su sada po serveru: _G)
        if not await self._check(interaction): return
        _G.SFERE_KICK_ROLE_IDS = []
        _sfere_save_settings()
        await interaction.response.edit_message(content=self.text(), view=self)

@bot.tree.command(name="sfere_kick_role", description="Odaberi koje rolove smiju micati ljude sa Sfere liste (➖ Makni).")
@app_commands.default_permissions(administrator=True)
async def sfere_kick_role(interaction: discord.Interaction):
    view = SfereKickRoleView(interaction.user.id)
    await interaction.response.send_message(view.text(), view=view, ephemeral=True,
                                            allowed_mentions=discord.AllowedMentions.none())

@bot.tree.command(name="sfere_kraj", description="Odmah briše sve aktivne Sfere liste u ovom kanalu (npr. krivo vrijeme).")
@app_commands.default_permissions(administrator=True)
async def sfere_kraj(interaction: discord.Interaction):
    cid = interaction.channel.id if interaction.channel else 0
    targets = [ev for ev in _G.sfere_events.values() if ev['channel_id'] == cid]
    if not targets:
        await interaction.response.send_message("❌ Nema aktivnih Sfere lista u ovom kanalu.", ephemeral=True); return
    await interaction.response.defer(ephemeral=True)
    for ev in targets:
        await _sfere_cleanup(ev)
    pending = sum(ev['id'] in _G.sfere_events for ev in targets)
    await interaction.followup.send(f"🗑️ Obrisano Sfere lista: {len(targets) - pending}. Na čekanju za ponovni pokušaj: {pending}.", ephemeral=True)


# ==========================================
# MANUAL SYNC COMMAND (troubleshooting)
# ==========================================
@bot.command(name="sync")
@commands.has_permissions(administrator=True)
async def manual_sync(ctx):
    """Ručno registrira slash komande (globalno — rade na svim serverima)."""
    global _COMMANDS_SYNCED
    await ctx.send("⏳ Sinkroniziram slash komande...")
    try:
        synced = await bot.tree.sync()
        _COMMANDS_SYNCED = True
        SYNC_STATUS['global'] = f"OK — {len(synced)} komandi (ručno)"
        try:
            bot.tree.clear_commands(guild=ctx.guild)
            await bot.tree.sync(guild=ctx.guild)   # makni stare komande po serveru da se ne dupliciraju
        except Exception:
            pass
        await ctx.send(f"✅ Registrirano **{len(synced)}** slash komandi (globalno — rade na svim serverima).\n"
                       "Osvježi Discord (Ctrl+R) pa upiši `/`.")
    except Exception as e:
        await ctx.send(f"❌ Greška pri sinkronizaciji: {e}")


@bot.command(name="diag")
@commands.has_permissions(administrator=True)
async def diag(ctx):
    """Dijagnostika bez logova: što je definirano, što je registrirano na Discordu i kako je sa spremanjem."""
    g = ctx.guild
    lines = [f"🩺 **Dijagnostika** — {bot.user} · server **{g.name}** (`{g.id}`)",
             f"• Komandi u kodu: **{len(bot.tree.get_commands())}** (limit {DISCORD_COMMAND_LIMIT})",
             f"• Sync pri startu: {SYNC_STATUS['global']}",
             f"• Ovaj server: {SYNC_STATUS['guilds'].get(g.id, 'nije posebno obrađen')}",
             f"• Latencija: {round(bot.latency * 1000)} ms",
             f"• Spremanje: {_storage_backend_text()}"]
    try:
        glob = await bot.tree.fetch_commands()
        lines.append(f"• Registrirano na Discordu **globalno: {len(glob)}**"
                     + (" ✅" if len(glob) == len(bot.tree.get_commands()) else " ⚠️ (ne poklapa se s kodom — upiši `!sync`)"))
        if glob:
            lines.append("  `" + " ".join(f"/{c.name}" for c in glob[:8]) + " …`")
    except Exception as e:
        lines.append(f"• Globalne komande: ne mogu dohvatiti ({e})")
    try:
        gl = await bot.tree.fetch_commands(guild=g)
        lines.append(f"• Registrirano **samo za ovaj server: {len(gl)}**" + (" (duplikati — upiši `!sync`)" if gl else " ✅"))
    except Exception as e:
        lines.append(f"• Komande po serveru: nedostupno ({'nema scope applications.commands' if getattr(e, 'status', None) == 403 else e})")
    me = g.me
    perms = ctx.channel.permissions_for(me)
    lines.append(f"• Dozvole bota u ovom kanalu: slanje {'✅' if perms.send_messages else '❌'} · embed {'✅' if perms.embed_links else '❌'}")
    lines.append(f"• Postavke servera: INF {'✅' if _gs(g.id).CHANNEL_ID else '❌'} · RP {'✅' if _gs(g.id).RP_CHANNEL_ID else '❌'} · "
                 f"BIZ {'✅' if _gs(g.id).BIZ_CHANNEL_ID else '❌'}")
    lines.append("Ako komande ne vidiš: `!sync`, pa Ctrl+R u Discordu.")
    await ctx.send("\n".join(lines))


# ==========================================
# VERIFIKACIJA / HC PRIJAVE + /copy-role  (preneseno iz bot-roles)
# ==========================================
# Tok: kandidat reagira emojijem na poruku -> bot mu u DM-u ponudi izbor ranka -> forma (ime, prezime, ID, tko ga je ubacio)
# -> prijava stiže HC-u s gumbima Odobri/Odbij -> odobrenje daje rank rolu + nadimak "Ime Prezime | ID".
# Sve se sprema u 'verification.json' (baza ili datoteka, isto kao ostatak bota), pa restart ne briše prijave.
VERIF_KEY = 'verification.json'
_verif_raw = storage_read(VERIF_KEY)
VERIF = {
    'guilds': dict(_verif_raw.get('guilds') or {}) if isinstance(_verif_raw, dict) else {},
    'applications': dict(_verif_raw.get('applications') or {}) if isinstance(_verif_raw, dict) else {},
}

def _verif_save():
    storage_write(VERIF_KEY, VERIF)

def _vcfg(guild_id) -> dict:
    cfg = VERIF['guilds'].setdefault(str(guild_id), {})
    cfg.setdefault('rank_roles', [])      # [{'rank': 1, 'role_id': 123}, ...]
    cfg.setdefault('reaction_emoji', '✅')
    cfg.setdefault('hc_role_ids', [])
    return cfg

def _v_admin(member) -> bool:
    p = getattr(member, 'guild_permissions', None)
    return bool(p and (p.administrator or p.manage_guild))

def _v_has_hc_role(member, cfg) -> bool:
    ids = set(cfg.get('hc_role_ids') or []) if cfg else set()
    return bool(ids and isinstance(member, discord.Member) and any(r.id in ids for r in member.roles))

def _v_can_process(member, cfg) -> bool:
    return _v_admin(member) or _v_has_hc_role(member, cfg)

def _v_rank_role(cfg, rank):
    for entry in cfg.get('rank_roles', []):
        if entry['rank'] == rank:
            return entry
    return None

def _v_nickname(app) -> str:
    return f"{app['first_name']} {app['last_name']} | {app['member_id']}"[:32]

def _v_now_iso() -> str:
    return datetime.now(pytz.utc).isoformat()

def _v_emoji_matches(emoji, configured: str) -> bool:
    return configured in (emoji.name, str(emoji), str(emoji.id) if emoji.id else None)

def _v_app_embed(app, applicant_mention, role_mention):
    status = app['status']
    color = {'approved': 0x3FB950, 'rejected': 0xF85149}.get(status, 0xF0B429)
    label = {'approved': 'ODOBRENO', 'rejected': 'ODBIJENO'}.get(status, 'ČEKA POTVRDU')
    e = NHEmbed(title=f"Prijava — {label}", color=color,
                description=f"Kandidat: {applicant_mention}\nPrijava: `{app['id']}`")
    e.add_field(name="Ime", value=app['first_name'], inline=True)
    e.add_field(name="Prezime", value=app['last_name'], inline=True)
    e.add_field(name="ID", value=app['member_id'], inline=True)
    e.add_field(name="Rank", value=f"Rank {app['rank']}", inline=True)
    e.add_field(name="Ko ga je ubacio", value=app['invited_by'], inline=True)
    e.add_field(name="Dodijeljena rola", value=role_mention, inline=True)
    try:
        e.timestamp = datetime.fromisoformat(app['created_at'])
    except Exception:
        pass
    if app.get('rejection_reason'):
        e.add_field(name="Razlog odbijanja", value=app['rejection_reason'][:1024], inline=False)
    if app.get('decided_at'):
        try:
            ts = int(datetime.fromisoformat(app['decided_at']).timestamp())
            e.add_field(name="Vrijeme odluke", value=f"<t:{ts}:F>", inline=False)
        except Exception:
            pass
    return e

async def _v_error(interaction: discord.Interaction, error):
    import traceback
    traceback.print_exception(type(error), error, error.__traceback__)
    msg = "Došlo je do greške. Pokušaj ponovo ili javi administratoru."
    try:
        if interaction.response.is_done():
            await interaction.followup.send(msg, ephemeral=True)
        else:
            await interaction.response.send_message(msg, ephemeral=True)
    except Exception:
        pass

async def _v_reply(interaction: discord.Interaction, text: str):
    if interaction.response.is_done():
        await interaction.followup.send(text, ephemeral=True)
    else:
        await interaction.response.send_message(text, ephemeral=True)

# ---------- gumbi / select (DynamicItem: rade i nakon restarta) ----------
class VApproveButton(discord.ui.DynamicItem[discord.ui.Button], template=r'approve_application:(?P<id>[\w\-]+)'):
    def __init__(self, app_id: str, disabled: bool = False):
        super().__init__(discord.ui.Button(label="Odobri", style=discord.ButtonStyle.success,
                                           custom_id=f"approve_application:{app_id}", disabled=disabled))
        self.app_id = app_id

    @classmethod
    async def from_custom_id(cls, interaction, item, match, /):
        return cls(match['id'])

    async def callback(self, interaction: discord.Interaction):
        await _v_approve(interaction, self.app_id)

    async def on_error(self, interaction, error):
        await _v_error(interaction, error)

class VRejectButton(discord.ui.DynamicItem[discord.ui.Button], template=r'reject_application:(?P<id>[\w\-]+)'):
    def __init__(self, app_id: str, disabled: bool = False):
        super().__init__(discord.ui.Button(label="Odbij", style=discord.ButtonStyle.danger,
                                           custom_id=f"reject_application:{app_id}", disabled=disabled))
        self.app_id = app_id

    @classmethod
    async def from_custom_id(cls, interaction, item, match, /):
        return cls(match['id'])

    async def callback(self, interaction: discord.Interaction):
        app = VERIF['applications'].get(self.app_id)
        if not app:
            await _v_reply(interaction, "Prijava ne postoji ili je obrisana."); return
        cfg = VERIF['guilds'].get(str(interaction.guild_id))
        if not _v_can_process(interaction.user, cfg):
            await _v_reply(interaction, "Samo podešene HC role i administratori mogu odbiti prijavu."); return
        await interaction.response.send_modal(VRejectModal(self.app_id))

    async def on_error(self, interaction, error):
        await _v_error(interaction, error)

def _v_app_view(app_id: str, disabled: bool = False) -> discord.ui.View:
    v = discord.ui.View(timeout=None)
    v.add_item(VApproveButton(app_id, disabled))
    v.add_item(VRejectButton(app_id, disabled))
    return v

class VRankSelect(discord.ui.DynamicItem[discord.ui.Select], template=r'choose_rank:(?P<g>\d+)'):
    def __init__(self, guild_id: int, ranks=None):
        options = [discord.SelectOption(label=f"Rank {r}", value=str(r),
                                        description="Izaberi rank za koji se prijavljuješ") for r in (ranks or [])]
        super().__init__(discord.ui.Select(custom_id=f"choose_rank:{guild_id}", placeholder="Izaberi rank",
                                           options=options))
        self.guild_id = guild_id

    @classmethod
    async def from_custom_id(cls, interaction, item, match, /):
        return cls(int(match['g']))

    async def callback(self, interaction: discord.Interaction):
        try:
            rank = int((interaction.data.get('values') or ['0'])[0])
        except ValueError:
            rank = 0
        cfg = VERIF['guilds'].get(str(self.guild_id))
        if not cfg or not _v_rank_role(cfg, rank):
            await _v_reply(interaction, "Ovaj rank više nije dostupan."); return
        view = discord.ui.View(timeout=None)
        view.add_item(VOpenButton(self.guild_id, rank))
        await interaction.response.edit_message(
            content=f"Izabran je **Rank {rank}**. Klikni gumb da popuniš privatnu formu.", view=view)

    async def on_error(self, interaction, error):
        await _v_error(interaction, error)

class VOpenButton(discord.ui.DynamicItem[discord.ui.Button], template=r'open_application:(?P<g>\d+):(?P<r>\d+)'):
    def __init__(self, guild_id: int, rank: int):
        super().__init__(discord.ui.Button(label="Otvori prijavu", style=discord.ButtonStyle.primary,
                                           custom_id=f"open_application:{guild_id}:{rank}"))
        self.guild_id = guild_id
        self.rank = rank

    @classmethod
    async def from_custom_id(cls, interaction, item, match, /):
        return cls(int(match['g']), int(match['r']))

    async def callback(self, interaction: discord.Interaction):
        cfg = VERIF['guilds'].get(str(self.guild_id))
        if not cfg or not _v_rank_role(cfg, self.rank):
            await _v_reply(interaction, "Ovaj rank više nije dostupan."); return
        await interaction.response.send_modal(VApplicationModal(self.guild_id, self.rank))

    async def on_error(self, interaction, error):
        await _v_error(interaction, error)

class VCopyRoleButton(discord.ui.DynamicItem[discord.ui.Button], template=r'copy_role:(?P<s>\d+):(?P<t>\d+)'):
    def __init__(self, source_id: int, target_id: int, disabled: bool = False):
        super().__init__(discord.ui.Button(label="Kopiraj sve", emoji="✅", style=discord.ButtonStyle.success,
                                           custom_id=f"copy_role:{source_id}:{target_id}", disabled=disabled))
        self.source_id = source_id
        self.target_id = target_id

    @classmethod
    async def from_custom_id(cls, interaction, item, match, /):
        return cls(int(match['s']), int(match['t']))

    async def callback(self, interaction: discord.Interaction):
        await _v_copy_role_run(interaction, self.source_id, self.target_id)

    async def on_error(self, interaction, error):
        await _v_error(interaction, error)

def _v_copy_view(source_id, target_id, disabled=False):
    v = discord.ui.View(timeout=None)
    v.add_item(VCopyRoleButton(source_id, target_id, disabled))
    return v

# ---------- forme ----------
class VApplicationModal(discord.ui.Modal, title="Prijava za server"):
    first_name = discord.ui.TextInput(label="Ime", placeholder="Unesi ime", max_length=100)
    last_name = discord.ui.TextInput(label="Prezime", placeholder="Unesi prezime", max_length=100)
    member_id = discord.ui.TextInput(label="ID", placeholder="Unesi svoj ID", max_length=100)
    invited_by = discord.ui.TextInput(label="Ko te je ubacio", placeholder="@korisnik ili Discord ID", max_length=100)

    def __init__(self, guild_id: int, rank: int):
        super().__init__(timeout=900)
        self.guild_id = guild_id
        self.rank = rank

    async def on_submit(self, interaction: discord.Interaction):
        await _v_submit(interaction, self.guild_id, self.rank,
                        self.first_name.value.strip(), self.last_name.value.strip(),
                        self.member_id.value.strip(), self.invited_by.value.strip())

    async def on_error(self, interaction, error):
        await _v_error(interaction, error)

class VRejectModal(discord.ui.Modal, title="Odbijanje prijave"):
    reason = discord.ui.TextInput(label="Razlog odbijanja", placeholder="Opcionalno", required=False,
                                  style=discord.TextStyle.paragraph, max_length=500)

    def __init__(self, app_id: str):
        super().__init__(timeout=900)
        self.app_id = app_id

    async def on_submit(self, interaction: discord.Interaction):
        app = VERIF['applications'].get(self.app_id)
        if not app:
            await _v_reply(interaction, "Prijava ne postoji ili je obrisana."); return
        await _v_reject(interaction, app, self.reason.value.strip())

    async def on_error(self, interaction, error):
        await _v_error(interaction, error)

# ---------- tok prijave ----------
def _v_prompt(guild_id: int, cfg: dict):
    ranks = [e['rank'] for e in cfg['rank_roles']]
    if not ranks:
        return "HC još nije podesio rankove. Pokušaj ponovo kasnije.", None
    view = discord.ui.View(timeout=None)
    view.add_item(VRankSelect(guild_id, ranks))
    return "Reagirao si na prijavu. Prvo izaberi rank, pa otvori privatnu formu.", view

@bot.listen('on_raw_reaction_add')
async def _v_on_reaction(payload: discord.RawReactionActionEvent):
    _cur_gid.set(getattr(payload, 'guild_id', 0) or 0)
    if not payload.guild_id or (bot.user and payload.user_id == bot.user.id):
        return
    if payload.member and payload.member.bot:
        return
    cfg = VERIF['guilds'].get(str(payload.guild_id))
    if not cfg or cfg.get('target_message_id') != payload.message_id:
        return
    if not _v_emoji_matches(payload.emoji, cfg.get('reaction_emoji') or '✅'):
        return
    try:
        user = await bot.fetch_user(payload.user_id)
        pending = any(a['guild_id'] == payload.guild_id and a['applicant_id'] == payload.user_id
                      and a['status'] == 'pending' for a in VERIF['applications'].values())
        if pending:
            try:
                await user.send("Već imaš prijavu koja čeka potvrdu HC-a.")
            except discord.HTTPException:
                pass
            return
        channel = bot.get_channel(payload.channel_id)
        try:  # skini reakciju da se može ponovo kliknuti
            msg = await channel.fetch_message(payload.message_id)
            await msg.remove_reaction(payload.emoji, discord.Object(id=payload.user_id))
        except Exception:
            pass
        content, view = _v_prompt(payload.guild_id, cfg)
        try:
            await user.send(content, view=view) if view else await user.send(content)
        except discord.HTTPException:  # DM zatvoren -> privremena poruka u kanalu
            if channel:
                await channel.send(f"<@{payload.user_id}> Ne mogu ti poslati DM. Klikni na izbornik ispod za privatnu prijavu.",
                                   view=view, delete_after=60)
    except Exception as e:
        print(f"⚠️ Verifikacija (reakcija) greška: {e}")

_V_USER_ID_RE = re.compile(r'^<@!?(\d+)>$')

async def _v_submit(interaction, guild_id, rank, first, last, member_id, invited_by):
    guild = bot.get_guild(guild_id)
    cfg = VERIF['guilds'].get(str(guild_id))
    if not guild or not cfg or not cfg.get('hc_channel_id'):
        await _v_reply(interaction, "Verifikacija trenutno nije podešena."); return
    m = _V_USER_ID_RE.match(invited_by)
    invited_id = int(m.group(1)) if m else (int(invited_by) if invited_by.isdigit() else None)
    if not first or not last or not member_id or not invited_id:
        await _v_reply(interaction, "Provjeri podatke. Rank je izabran iz izbornika, a osobu koja te je ubacila upiši kao Discord mention ili ID.")
        return
    rank_role = _v_rank_role(cfg, rank)
    if not rank_role:
        await _v_reply(interaction, f"Rank {rank} još nije podešen na serveru. Javi se HC-u."); return
    try:
        invited_member = await guild.fetch_member(invited_id)
    except discord.HTTPException:
        await _v_reply(interaction, "Ne mogu pronaći osobu koja te je ubacila na ovom serveru. Koristi njen Discord mention ili točan ID.")
        return
    apps = VERIF['applications']
    if any(a['guild_id'] == guild_id and a['member_id'].lower() == member_id.lower() and a['status'] != 'rejected'
           for a in apps.values()):
        await _v_reply(interaction, "Ovaj ID već postoji u aktivnoj ili potvrđenoj prijavi. Provjeri podatke s HC-om."); return
    if any(a['guild_id'] == guild_id and a['applicant_id'] == interaction.user.id and a['status'] == 'pending'
           for a in apps.values()):
        await _v_reply(interaction, "Već imaš prijavu koja čeka potvrdu HC-a."); return

    app = {
        'id': f"app-{int(datetime.now().timestamp() * 1000)}-{str(interaction.user.id)[-4:]}",
        'guild_id': guild_id, 'applicant_id': interaction.user.id,
        'first_name': first, 'last_name': last, 'member_id': member_id, 'rank': rank,
        'invited_by': f"<@{invited_member.id}>", 'invited_by_id': invited_member.id,
        'status': 'pending', 'created_at': _v_now_iso(),
    }
    hc = guild.get_channel(cfg['hc_channel_id'])
    if hc is None:
        await _v_reply(interaction, "HC kanal nije dostupan. Javi se administratoru."); return
    try:
        msg = await hc.send(embed=_v_app_embed(app, f"<@{interaction.user.id}>", f"<@&{rank_role['role_id']}>"),
                            view=_v_app_view(app['id']))
    except discord.HTTPException:
        await _v_reply(interaction, "Ne mogu poslati prijavu u HC kanal. Provjeri dozvole bota i pokušaj ponovo."); return
    app['approval_message_id'] = msg.id
    apps[app['id']] = app
    _verif_save()
    await _v_reply(interaction, "Prijava je poslana HC-u na potvrdu. Pričekaj odgovor.")

async def _v_send_log(guild, cfg, app, role_mention):
    ch_id = cfg.get('log_channel_id') or cfg.get('hc_channel_id')
    ch = guild.get_channel(ch_id) if ch_id else None
    if ch is None:
        return
    e = _v_app_embed(app, f"<@{app['applicant_id']}>", role_mention)
    e.title = f"Log prijave — {'POTVRĐENO' if app['status'] == 'approved' else 'ODBIJENO'}"
    try:
        await ch.send(embed=e)
    except discord.HTTPException:
        pass

async def _v_dm(user_id, text):
    try:
        user = await bot.fetch_user(user_id)
        await user.send(text)
    except Exception:
        pass

async def _v_approve(interaction: discord.Interaction, app_id: str):
    app = VERIF['applications'].get(app_id)
    if not app:
        await _v_reply(interaction, "Prijava ne postoji ili je obrisana."); return
    if app['status'] != 'pending':
        await _v_reply(interaction, "Ova prijava je već riješena."); return
    guild = interaction.guild
    if not guild:
        await _v_reply(interaction, "Server nije dostupan."); return
    cfg = _vcfg(guild.id)
    if not _v_can_process(interaction.user, cfg):
        await _v_reply(interaction, "Samo podešene HC role i administratori mogu potvrditi prijavu."); return
    rr = _v_rank_role(cfg, app['rank'])
    if not rr:
        await _v_reply(interaction, f"Rank {app['rank']} više nije podešen."); return
    role = guild.get_role(rr['role_id'])
    try:
        member = await guild.fetch_member(app['applicant_id'])
    except discord.HTTPException:
        member = None
    if not role or not member:
        await _v_reply(interaction, "Ne mogu pronaći rolu ili člana. Provjeri je li bot iznad rank role."); return
    if not role.is_assignable():
        await _v_reply(interaction, "Bot ne može dodijeliti ovu rolu. Premjesti bot rolu iznad rank role u Discord postavkama."); return

    await interaction.response.defer()
    try:
        await member.add_roles(role, reason=f"HC odobrio prijavu {app['id']}")
    except discord.HTTPException:
        await interaction.followup.send("Ne mogu dodijeliti rolu. Provjeri Manage Roles dozvolu i poziciju bot role.", ephemeral=True)
        return
    nick_ok = True
    try:
        await member.edit(nick=_v_nickname(app), reason=f"HC odobrio prijavu {app['id']}")
    except discord.HTTPException:
        nick_ok = False

    app.update(status='approved', decided_at=_v_now_iso(), decided_by=interaction.user.id, nickname_applied=nick_ok)
    _verif_save()

    embed = _v_app_embed(app, f"<@{app['applicant_id']}>", f"<@&{rr['role_id']}>")
    embed.add_field(name="Potvrdio", value=f"<@{interaction.user.id}>", inline=True)
    try:
        await interaction.message.edit(embed=embed, view=_v_app_view(app['id'], True))
    except discord.HTTPException:
        pass
    await _v_send_log(guild, cfg, app, f"<@&{rr['role_id']}>")
    await _v_dm(app['applicant_id'],
                f"HC je odobrio tvoju prijavu. Dodijeljen ti je rank {app['rank']}." if nick_ok else
                f"HC je odobrio tvoju prijavu i dodijeljen ti je rank {app['rank']}, ali nadimak nije mogao automatski promijeniti.")
    if not nick_ok:
        await interaction.followup.send("Prijava je odobrena i rola je dodijeljena, ali nadimak nije promijenjen zbog Discord dozvola.", ephemeral=True)

async def _v_reject(interaction: discord.Interaction, app: dict, reason: str):
    if app['status'] != 'pending':
        await _v_reply(interaction, "Ova prijava je već riješena."); return
    guild = interaction.guild
    if not guild:
        await _v_reply(interaction, "Server nije dostupan."); return
    cfg = _vcfg(guild.id)
    if not _v_can_process(interaction.user, cfg):
        await _v_reply(interaction, "Samo podešene HC role i administratori mogu odbiti prijavu."); return

    app.update(status='rejected', decided_at=_v_now_iso(), decided_by=interaction.user.id,
               rejection_reason=reason or None)
    _verif_save()
    rr = _v_rank_role(cfg, app['rank'])
    role_mention = f"<@&{rr['role_id']}>" if rr else "Nije podešeno"
    embed = _v_app_embed(app, f"<@{app['applicant_id']}>", role_mention)
    embed.add_field(name="Odbio", value=f"<@{interaction.user.id}>", inline=True)

    await interaction.response.send_message("Prijava je odbijena i evidentirana.", ephemeral=True)
    msg = interaction.message
    if msg is None and app.get('approval_message_id') and cfg.get('hc_channel_id'):
        hc = guild.get_channel(cfg['hc_channel_id'])
        try:
            msg = await hc.fetch_message(app['approval_message_id']) if hc else None
        except discord.HTTPException:
            msg = None
    if msg:
        try:
            await msg.edit(embed=embed, view=_v_app_view(app['id'], True))
        except discord.HTTPException:
            pass
    await _v_send_log(guild, cfg, app, role_mention)
    await _v_dm(app['applicant_id'], "HC je odbio tvoju prijavu. Za više informacija obrati se HC-u.")

# ---------- /copy-role ----------
async def _v_copy_role_settings(src: discord.Role, tgt: discord.Role):
    kwargs = dict(name=src.name, colour=src.colour, hoist=src.hoist, mentionable=src.mentionable,
                  permissions=src.permissions, reason=f"Copy role settings from {src.id}")
    icon = src.display_icon
    if isinstance(icon, discord.Asset):
        kwargs['display_icon'] = await icon.read()
    elif isinstance(icon, str):
        kwargs['display_icon'] = icon
    try:
        await tgt.edit(**kwargs)
    except discord.HTTPException:
        if 'display_icon' not in kwargs:
            raise
        kwargs.pop('display_icon')  # ikone rola traže boost servera; kopiraj ostalo
        await tgt.edit(**kwargs)

    copied = removed = failed = 0
    for ch in src.guild.channels:
        s_ow = ch.overwrites.get(src)
        t_ow = ch.overwrites.get(tgt)
        if s_ow is None and t_ow is None:
            continue
        try:
            if s_ow is not None:
                await ch.set_permissions(tgt, overwrite=s_ow, reason=f"Copy channel permissions from {src.id}")
                copied += 1
            else:
                await ch.set_permissions(tgt, overwrite=None, reason="Remove target overwrite because source role has none")
                removed += 1
        except Exception as e:
            failed += 1
            print(f"⚠️ copy-role: kanal {ch.id}: {e}")
    return copied, removed, failed

def _v_role_blocked(guild: discord.Guild, tgt: discord.Role) -> bool:
    return tgt.managed or tgt >= guild.me.top_role

async def _v_copy_role_run(interaction: discord.Interaction, source_id: int, target_id: int):
    guild = interaction.guild
    if not (_v_admin(interaction.user) or _v_has_hc_role(interaction.user, VERIF['guilds'].get(str(interaction.guild_id)))):
        await _v_reply(interaction, "Ovu komandu mogu koristiti samo administratori ili podešene HC role."); return
    src, tgt = (guild.get_role(source_id), guild.get_role(target_id)) if guild else (None, None)
    if not src or not tgt:
        await _v_reply(interaction, "Source ili Target rola više ne postoji."); return
    if src.id == tgt.id:
        await _v_reply(interaction, "Source i Target rola moraju biti različite."); return
    if _v_role_blocked(guild, tgt):
        await _v_reply(interaction, "Bot ne može mijenjati Target rolu. Provjeri da target nije managed rola i da je botova rola iznad nje."); return
    perms = guild.me.guild_permissions
    if not perms.manage_roles:
        await _v_reply(interaction, "Bot nema Manage Roles dozvolu, pa ne može kopirati postavke role."); return
    if not perms.manage_channels:
        await _v_reply(interaction, "Bot nema Manage Channels dozvolu, pa ne može kopirati channel/category dozvole."); return

    await interaction.response.edit_message(content=f"Kopiram sve postavke s {src.mention} na {tgt.mention}...",
                                            view=_v_copy_view(src.id, tgt.id, True))
    try:
        copied, removed, failed = await _v_copy_role_settings(src, tgt)
        warn = f"\nUpozorenje: {failed} channel/category dozvola nije mogla biti kopirana." if failed else ""
        await interaction.edit_original_response(content="\n".join([
            "✅ **Rola uspješno kopirana!**", "", f"Source: {src.mention}", f"Target: {tgt.mention}",
            "Kopirano: sve dostupne postavke",
            f"Channel/category dozvole: {copied} kopirano, {removed} uklonjeno.{warn}"]), view=None)
    except Exception as e:
        print(f"⚠️ copy-role greška: {e}")
        await interaction.edit_original_response(content="\n".join([
            "❌ **Kopiranje role nije uspjelo.**", "", f"Source: {src.mention}", f"Target: {tgt.mention}",
            "Provjeri da bot ima Manage Roles i Manage Channels, te da je botova rola iznad Target role."]), view=None)

# ---------- slash komande ----------
async def _v_need_staff(interaction: discord.Interaction, text="Ovu komandu mogu koristiti samo HC/admini.") -> bool:
    if _v_admin(interaction.user):
        return True
    await interaction.response.send_message(text, ephemeral=True)
    return False

@bot.tree.command(name="verification-setup", description="Podesi poruku, emoji i kanale za prijave")
@app_commands.describe(message_id="ID poruke za prijavu", target_channel="Kanal u kojem se nalazi poruka",
                       hc_channel="Kanal u koji stižu prijave za potvrdu",
                       log_channel="Kanal u koji se zapisuju odobrene i odbijene prijave",
                       emoji="Emoji za prijavu, npr. ✅")
async def verification_setup(interaction: discord.Interaction, message_id: str, target_channel: discord.TextChannel,
                             hc_channel: discord.TextChannel, log_channel: discord.TextChannel, emoji: str = None):
    if not await _v_need_staff(interaction):
        return
    emoji = (emoji or "").strip() or "✅"
    try:
        message = await target_channel.fetch_message(int(message_id))
        await message.add_reaction(emoji)
    except Exception:
        await interaction.response.send_message(
            f"Ne mogu pronaći poruku ili dodati {emoji} reakciju. Provjeri ID i dozvole bota.", ephemeral=True)
        return
    cfg = _vcfg(interaction.guild_id)
    cfg.update(target_channel_id=target_channel.id, target_message_id=int(message_id),
               hc_channel_id=hc_channel.id, log_channel_id=log_channel.id, reaction_emoji=emoji)
    _verif_save()
    await interaction.response.send_message(
        f"Podešeno. Kandidati reagiraju s {emoji} na poruku u {target_channel.mention} (`{message_id}`), "
        f"prijave idu u {hc_channel.mention}, a log u {log_channel.mention}.", ephemeral=True)

@bot.tree.command(name="rank-add", description="Poveži broj ranka s Discord rolom")
@app_commands.describe(rank="Broj ranka od 1 do 10", role="Discord rola za ovaj rank")
async def rank_add(interaction: discord.Interaction, rank: app_commands.Range[int, 1, 10], role: discord.Role):
    if not await _v_need_staff(interaction):
        return
    cfg = _vcfg(interaction.guild_id)
    entry = _v_rank_role(cfg, rank)
    if entry:
        entry['role_id'] = role.id
    else:
        cfg['rank_roles'].append({'rank': rank, 'role_id': role.id})
    cfg['rank_roles'].sort(key=lambda e: e['rank'])
    _verif_save()
    await interaction.response.send_message(f"Rank {rank} je sada povezan s rolom {role.mention}.", ephemeral=True,
                                            allowed_mentions=discord.AllowedMentions.none())

@bot.tree.command(name="rank-remove", description="Obriši postavku za rank")
@app_commands.describe(rank="Broj ranka od 1 do 10")
async def rank_remove(interaction: discord.Interaction, rank: app_commands.Range[int, 1, 10]):
    if not await _v_need_staff(interaction):
        return
    cfg = _vcfg(interaction.guild_id)
    before = len(cfg['rank_roles'])
    cfg['rank_roles'] = [e for e in cfg['rank_roles'] if e['rank'] != rank]
    _verif_save()
    await interaction.response.send_message(
        f"Rank {rank} nije bio podešen." if before == len(cfg['rank_roles']) else f"Postavka za rank {rank} je obrisana.",
        ephemeral=True)

@bot.tree.command(name="rank-list", description="Prikaži podešene rankove")
async def rank_list(interaction: discord.Interaction):
    if not await _v_need_staff(interaction):
        return
    cfg = _vcfg(interaction.guild_id)
    text = "\n".join(f"Rank {e['rank']} → <@&{e['role_id']}>" for e in cfg['rank_roles']) \
        or "Nema podešenih rankova. Koristi `/rank-add`."
    await interaction.response.send_message(text, ephemeral=True, allowed_mentions=discord.AllowedMentions.none())

@bot.tree.command(name="hc-role-add", description="Dopusti roli da potvrđuje i odbija prijave")
@app_commands.describe(role="HC rola")
async def hc_role_add(interaction: discord.Interaction, role: discord.Role):
    if not await _v_need_staff(interaction, "Ovu komandu mogu koristiti samo administratori."):
        return
    cfg = _vcfg(interaction.guild_id)
    if role.id not in cfg['hc_role_ids']:
        cfg['hc_role_ids'].append(role.id)
        _verif_save()
    await interaction.response.send_message(f"{role.mention} sada može potvrđivati i odbijati prijave.", ephemeral=True,
                                            allowed_mentions=discord.AllowedMentions.none())

@bot.tree.command(name="hc-role-remove", description="Ukloni rolu iz HC dozvola")
@app_commands.describe(role="HC rola")
async def hc_role_remove(interaction: discord.Interaction, role: discord.Role):
    if not await _v_need_staff(interaction, "Ovu komandu mogu koristiti samo administratori."):
        return
    cfg = _vcfg(interaction.guild_id)
    had = role.id in cfg['hc_role_ids']
    cfg['hc_role_ids'] = [r for r in cfg['hc_role_ids'] if r != role.id]
    _verif_save()
    await interaction.response.send_message(
        f"{role.mention} više ne može obrađivati prijave." if had else f"{role.mention} nije bila podešena kao HC rola.",
        ephemeral=True, allowed_mentions=discord.AllowedMentions.none())

@bot.tree.command(name="hc-role-list", description="Prikaži role koje mogu obrađivati prijave")
async def hc_role_list(interaction: discord.Interaction):
    if not await _v_need_staff(interaction, "Ovu komandu mogu koristiti samo administratori."):
        return
    cfg = _vcfg(interaction.guild_id)
    text = "\n".join(f"<@&{r}>" for r in cfg['hc_role_ids']) or \
        "Nema posebno podešenih HC rola. Administratori s Manage Server dozvolom i dalje mogu obrađivati prijave."
    await interaction.response.send_message(text, ephemeral=True, allowed_mentions=discord.AllowedMentions.none())

@bot.tree.command(name="verification-status", description="Prikaži trenutno podešavanje verifikacije")
async def verification_status(interaction: discord.Interaction):
    if not await _v_need_staff(interaction):
        return
    cfg = _vcfg(interaction.guild_id)
    pending = sum(1 for a in VERIF['applications'].values()
                  if a['guild_id'] == interaction.guild_id and a['status'] == 'pending')
    msg = (f"<#{cfg['target_channel_id']}> / `{cfg['target_message_id']}`" if cfg.get('target_message_id') else "nije podešena")
    hc_roles = ", ".join(f"<@&{r}>" for r in cfg['hc_role_ids']) or "samo administratori"
    await interaction.response.send_message("\n".join([
        f"Poruka za reakciju: {msg}",
        f"HC kanal: {'<#%s>' % cfg['hc_channel_id'] if cfg.get('hc_channel_id') else 'nije podešen'}",
        f"Log kanal: {'<#%s>' % cfg['log_channel_id'] if cfg.get('log_channel_id') else 'nije podešen'}",
        f"Emoji: {cfg['reaction_emoji']}",
        f"Podešenih rankova: {len(cfg['rank_roles'])}/10",
        f"HC rola: {hc_roles}",
        f"Prijava na čekanju: {pending}",
    ]), ephemeral=True, allowed_mentions=discord.AllowedMentions.none())

@bot.tree.command(name="copy-role", description="Kopiraj sve dostupne postavke s jedne role na drugu")
@app_commands.describe(source_role="Rola s koje se kopiraju postavke", target_role="Rola na koju se kopiraju postavke")
async def copy_role(interaction: discord.Interaction, source_role: discord.Role, target_role: discord.Role):
    guild = interaction.guild
    if not guild:
        await interaction.response.send_message("Ova komanda se može koristiti samo na serveru.", ephemeral=True); return
    if not (_v_admin(interaction.user) or _v_has_hc_role(interaction.user, VERIF['guilds'].get(str(guild.id)))):
        await interaction.response.send_message("Ovu komandu mogu koristiti samo administratori ili podešene HC role.", ephemeral=True); return
    if source_role.id == target_role.id:
        await interaction.response.send_message("Source i Target rola moraju biti različite.", ephemeral=True); return
    if source_role.is_default() or target_role.is_default():
        await interaction.response.send_message("Defaultna @everyone rola ne može biti source ni target.", ephemeral=True); return
    if _v_role_blocked(guild, target_role):
        await interaction.response.send_message(
            "Bot ne može mijenjati Target rolu. Provjeri da target nije managed rola i da je botova rola iznad nje.", ephemeral=True); return
    await interaction.response.send_message("\n".join([
        f"**Source rola:** {source_role.mention}", f"**Target rola:** {target_role.mention}", "",
        "Kopirat će se naziv, dozvole, boja, hoist, mentionable, ikona/emoji i sve channel/category dozvole koje Discord API dopušta.",
        "Klikni gumb tek kad provjeriš obje role."]),
        view=_v_copy_view(source_role.id, target_role.id), ephemeral=True,
        allowed_mentions=discord.AllowedMentions.none())


# ==========================================
# BOT EVENTS
# ==========================================
@bot.event
async def on_ready():
    print(f"✅ LOGGED IN AS {bot.user} (ID: {bot.user.id})")
    print(f"💾 Spremanje: {_storage_backend_text()}")
    await asyncio.to_thread(_migrate_legacy_storage)
    await _preload_guild_states(bot.guilds)
    try:
        await bot.change_presence(activity=discord.Activity(type=discord.ActivityType.watching, name="Familija • /setup"))
    except Exception as e:
        print(f"⚠️ presence: {e}")
    # Jednokratno postavljanje avatara: postavi env SET_AVATAR=1, pokreni bota jednom, pa makni varijablu.
    if os.environ.get('SET_AVATAR') == '1':
        try:
            with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), 'assets', 'nighthawk_avatar.png'), 'rb') as f:
                await bot.user.edit(avatar=f.read())
            print("Avatar postavljen.")
        except Exception as e:
            print(f"⚠️ Avatar nije postavljen: {e}")
    # Komande se registriraju GLOBALNO: rade na svakom serveru, pa i na onima gdje je bot dodan bez scope-a
    # `applications.commands` (tamo registracija po serveru daje 403 Missing Access i komandi uopće nema).
    # Radi se PRVI (prije viewova i schedulera) da komande budu registrirane čak i ako nešto kasnije u on_ready pukne.
    await _sync_commands_once()
    for g in bot.guilds:
        st = _gs(g.id)
        if st.CHANNEL_ID == 0:
            print(f"⚠️  [{g.name}] INF kanal nije postavljen. Admin treba koristiti /inf_set_channel na tom serveru.")
        else:
            print(f"📡 [{g.name}] CHANNEL TARGET: {st.CHANNEL_ID} — sljedeći INF event u :{str(st.START_MINUTE).zfill(2)}")
    bot.add_view(JoinButtonView())
    bot.add_view(RPJoinButtonView())
    bot.add_view(BIZJoinButtonView())
    bot.add_view(SfereJoinButtonView())
    bot.add_view(SferePanelView())
    try:
        bot.add_dynamic_items(VApproveButton, VRejectButton, VRankSelect, VOpenButton, VCopyRoleButton)
    except Exception as e:
        print(f"❌ Dynamic items (gumbi verifikacije) nisu registrirani: {e} — provjeri discord.py>=2.4")
    if not inf_cleanup_scheduler.is_running():
        inf_cleanup_scheduler.start()
    if not event_scheduler.is_running():
        event_scheduler.start()
    if not vc_status_refresh.is_running():
        vc_status_refresh.start()
    if not rp_event_scheduler.is_running():
        rp_event_scheduler.start()
    if not rp_vc_status_refresh.is_running():
        rp_vc_status_refresh.start()
    if not biz_event_scheduler.is_running():
        biz_event_scheduler.start()
    if not biz_vc_status_refresh.is_running():
        biz_vc_status_refresh.start()
    try:
        await _bonus_legacy_migrate()
    except Exception as e:
        print(f"⚠️ Bonus legacy migracija greška: {e}")
    if not bonus_weekly_scheduler.is_running():
        bonus_weekly_scheduler.start()
    try:
        await _sfere_restore_all()
    except Exception as e:
        print(f"⚠️ Sfere restore greška: {e}")
    if not sfere_scheduler.is_running():
        sfere_scheduler.start()
    if not state_autosave.is_running():
        state_autosave.start()



async def _sync_guild_commands(guild):
    """Registrira slash komande na jedan server. Vraća broj komandi ili None ako je sync pao."""
    try:
        bot.tree.copy_global_to(guild=guild)
        synced = await bot.tree.sync(guild=guild)
        print(f"✅ Guild sync ({guild.name}): {len(synced)} komandi registrirano")
        _SYNCED_GUILDS.add(guild.id)
        return len(synced)
    except Exception as e:
        detail = getattr(e, 'text', '') or ''
        print(f"❌ Guild sync greška ({guild.name}): {e} {detail}")
        if 'Missing Access' in f"{e} {detail}" or getattr(e, 'status', None) == 403:
            print(f"⚠️ {guild.name}: bot je vjerojatno dodan bez scope-a 'applications.commands' — dodaj ga ponovno s tim scope-om.")
        return None


_SYNCED_GUILDS = set()          # (rezerva) serveri na kojima su komande registrirane po serveru
_GLOBAL_COMMANDS_WIPED = False
_COMMANDS_SYNCED = False        # globalni sync uspio u ovom pokretanju
SYNC_STATUS = {'global': 'još nije pokrenut', 'guilds': {}}


async def _sync_commands_once():
    """Globalni sync + brisanje starih komandi po serverima (da se ne dupliciraju).
    Ako globalni sync ne uspije, vraća se na stari način: registracija po serveru."""
    global _COMMANDS_SYNCED
    if _COMMANDS_SYNCED:
        return
    total = len(bot.tree.get_commands())
    last_err = None
    for attempt in range(3):
        try:
            synced = await bot.tree.sync()
            _COMMANDS_SYNCED = True
            SYNC_STATUS['global'] = f"OK — {len(synced)} komandi (definirano {total})"
            print(f"✅ Globalni sync: {len(synced)} komandi registrirano (definirano {total}).")
            break
        except Exception as e:
            last_err = e
            detail = getattr(e, 'text', '') or ''
            print(f"❌ Globalni sync greška (pokušaj {attempt + 1}/3): {e} {detail}")
            if attempt < 2:
                await asyncio.sleep(5 * (attempt + 1))
    if not _COMMANDS_SYNCED:
        SYNC_STATUS['global'] = f"GREŠKA — {last_err}"
        ok = 0
        for g in list(bot.guilds):
            if await _sync_guild_commands_retry(g):
                ok += 1
            SYNC_STATUS['guilds'][g.id] = 'OK (po serveru)' if g.id in _SYNCED_GUILDS else 'GREŠKA'
        print(f"⚠️ Rezerva: komande registrirane po serveru na {ok}/{len(bot.guilds)} server(a).")
        if ok == 0:
            print("⚠️ Komande nisu registrirane nigdje! Provjeri DISCORD_TOKEN, scope 'applications.commands' i koristi !diag.")
        return
    # Stare komande registrirane po serveru (iz prijašnjih verzija) brišemo — inače bi se na tom serveru vidjele dvaput.
    for g in list(bot.guilds):
        try:
            bot.tree.clear_commands(guild=g)
            await bot.tree.sync(guild=g)
            SYNC_STATUS['guilds'][g.id] = 'čisto (koristi globalne komande)'
        except Exception as e:
            if getattr(e, 'status', None) == 403 or 'Missing Access' in str(e):
                SYNC_STATUS['guilds'][g.id] = 'bot nema scope applications.commands — OK, koristi globalne komande'
            else:
                SYNC_STATUS['guilds'][g.id] = f'čišćenje nije uspjelo: {e}'
                print(f"⚠️ [{g.name}] čišćenje starih komandi nije uspjelo: {e}")


async def _sync_guild_commands_retry(guild, tries=3):
    """Sync s ponovnim pokušajem (privremene greške / rate limit)."""
    for i in range(tries):
        if await _sync_guild_commands(guild) is not None:
            return True
        if i < tries - 1:
            await asyncio.sleep(5 * (i + 1))
    return False


@bot.event
async def on_guild_join(guild):
    _cur_gid.set(guild.id)
    await _preload_guild_states([guild])   # prazne postavke za novi server
    # Globalne komande rade i na novom serveru bez ikakvog dodatnog sync-a; rezerva samo ako globalni sync nije uspio.
    if not _COMMANDS_SYNCED:
        await _sync_guild_commands_retry(guild)
    for channel in guild.text_channels:
        if channel.permissions_for(guild.me).send_messages:
            embed = NHEmbed(
                title=f"{family_name()} — Setup",
                description=(
                    "Hvala što si me dodao/la! Koristi `/setup` za ime familije i podešavanja:\n\n"
                    f"**1.** `/inf_set_channel` — odaberi kanal za events\n"
                    f"**2.** `/inf_set_time` — postavi minute starta i kraja\n"
                    f"**3.** `/inf_set_draw` — postavi minutu izvlačenja\n\n"
                    f"Nakon toga bot automatski pokreće event svaki sat.\n"
                    f"Upiši `/inf_help` za sve komande."
                ),
                color=NH_CREAM
            )
            await channel.send(embed=embed)
            break


# Globalne komande vidljive su i u DM-u s botom — ograniči sve na servere.
async def _tree_interaction_check(interaction: discord.Interaction) -> bool:
    if interaction.guild_id is None:
        await interaction.response.send_message("❌ Komande rade samo na serveru.", ephemeral=True)
        return False
    return True

bot.tree.interaction_check = _tree_interaction_check
for _cmd in bot.tree.get_commands():
    try:
        _cmd.guild_only = True       # skriva komandu u DM-u (ako ovu postavku verzija discord.py dopušta)
    except Exception:
        pass


# ==========================================
# RUN THE BOT
# ==========================================
if __name__ == "__main__":
    if not TOKEN:
        print("❌ ERROR: DISCORD_TOKEN secret is not set!")
    else:
        bot.run(TOKEN)
