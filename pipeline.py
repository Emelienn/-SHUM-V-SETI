#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""SHUM-V-SETI: конвейер новостей для канала в MAX (GitHub Actions).

Архитектура согласования. GitHub Actions — не постоянно работающий сервер:
входящие сообщения забираются опросом GET /updates с timeout=0 (НЕ long polling)
при каждом запуске конвейера. Ответ владельца учитывается на следующем цикле —
задержка до интервала расписания. Вебхук-сервер на Actions невозможен; для
мгновенного согласования нужен отдельный сервис (README, «Архитектура»).

Состояние хранится в state.json и коммитится в репозиторий после каждого
запуска — очередь черновиков переживает перезапуски раннера.

Безопасность согласования. Переменная OWNER_USER_ID обязательна: без неё
конвейер останавливается с понятной ошибкой и не обрабатывает команды и не
публикует. Владелец определяется ТОЛЬКО по OWNER_USER_ID; автоматическая
привязка «первого написавшего» исключена. Личный диалог привязывается только
к сообщению владельца; сообщения и диалоги других пользователей настройки
не меняют. Токен бота читается только из окружения (GitHub Secrets), не
печатается и не пишется в state.json. Формат команд строгий:
  одобрить 5 / одобрить все / отклонить 5 / список

Достоверность. Счётчик источников = число РАЗНЫХ издательских доменов события;
несколько публикаций одного издателя счётчик не увеличивают. Дословные и
почти дословные перепечатки между разными доменами не считаются независимым
подтверждением. Если независимость установить невозможно — статус
«требует дополнительной проверки». Формулировки не утверждают, что факт
подтверждён независимыми источниками: автоматика сверяет публикации,
а не факты.

Режимы (env MODE): run / discover / test. OFFLINE=1 — сухой прогон без MAX.
"""
import base64, hashlib, html, ipaddress, json, os, re, socket, ssl, sys, time, uuid
import urllib.error, urllib.parse, urllib.request
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime

API = "https://platform-api2.max.ru"
MODE = os.environ.get("MODE", "run")
EVENT = os.environ.get("EVENT", "schedule")
OFFLINE = os.environ.get("OFFLINE", "0") == "1"
PUBLISH_TEST = os.environ.get("PUBLISH_TEST", "0") == "1"
TOKEN = os.environ.get("MAX_BOT_TOKEN", "")
OWNER_ENV = (os.environ.get("OWNER_USER_ID", "") or "").strip()
CHANNEL_FALLBACK = (os.environ.get("MAX_CHANNEL_ID", "") or "").strip()
FEEDS = [u.strip() for u in (os.environ.get("FEEDS", "") or "").split(",") if u.strip()]
KEYWORDS = [k.strip().lower() for k in (os.environ.get("KEYWORDS", "") or "").split(",") if k.strip()]
MAX_ITEMS = int(os.environ.get("MAX_ITEMS_PER_RUN", "3") or "3")
# Публикация изображений — только при явном включении владельцем:
# og:image не является разрешением на использование фото (см. README).
IMAGES = (os.environ.get("IMAGES", "off") or "off").strip().lower() in (
    "1", "on", "true", "yes")
LLM_API_URL = (os.environ.get("LLM_API_URL", "") or "").strip()
LLM_API_KEY = (os.environ.get("LLM_API_KEY", "") or "").strip()
LLM_MODEL = (os.environ.get("LLM_MODEL", "") or "").strip() or "gpt-4o-mini"
STATE = "state.json"

NEW, DRAFT_CREATED, PENDING, APPROVED, REJECTED, PUBLISHED, FAILED = (
    "new", "draft_created", "pending_approval", "approved", "rejected",
    "published", "failed")

CA_B64 = "MIIFwjCCA6qgAwIBAgICEAAwDQYJKoZIhvcNAQELBQAwcDELMAkGA1UEBhMCUlUxPzA9BgNVBAoMNlRoZSBNaW5pc3RyeSBvZiBEaWdpdGFsIERldmVsb3BtZW50IGFuZCBDb21tdW5pY2F0aW9uczEgMB4GA1UEAwwXUnVzc2lhbiBUcnVzdGVkIFJvb3QgQ0EwHhcNMjIwMzAxMjEwNDE1WhcNMzIwMjI3MjEwNDE1WjBwMQswCQYDVQQGEwJSVTE/MD0GA1UECgw2VGhlIE1pbmlzdHJ5IG9mIERpZ2l0YWwgRGV2ZWxvcG1lbnQgYW5kIENvbW11bmljYXRpb25zMSAwHgYDVQQDDBdSdXNzaWFuIFRydXN0ZWQgUm9vdCBDQTCCAiIwDQYJKoZIhvcNAQEBBQADggIPADCCAgoCggIBAMfFOZ8pUAL3+r2nqqE0Zp52selXsKGFYoG0GM5bwz1bSFtCt+AZQMhkWQheI3poZAToYJu69pHLKS6QXBiwBC1cvzYmUYKMYZC7jE5YhEU2bSL0mX7NaMxMDmH2/NwuOVRj8OImVa5s1F4Uzn4Kv3PFlDBjjSjXKVY9kmjUBsXQrIHeaqmUIsPIlNWUnimXS0I0abExqkbdrXbXYwCOXhOO2pDUx3ckmJlCMUGacUTnylyQW2VsJIyIGA8V0xzdaeUXg0VZ6ZmNUr5YBer/EAOLPb8NYpsAhJe2mXjMB/J9HNsoFMBFJ0lLOT/+dQvjbdRZoOT8eqJpWnVDU+QL/qEZnz57N88OWM3rabJkRNdU/Z7x5SFIM9FrqtN8xewsiBWBI0K6XFuOBOTD4V08o4TzJ8+Ccq5XlCUW2L48pZNCYuBDfBh7FxkB7qDgGDiaftEkZZfApRg2E+M9G8wkNKTPLDc4wH0FDTijhgxR3Y4PiS1HL2Zhw7bD3CbslmEGgfnnZojNkJtcLeBHBLa52/dSwNU4WWLubaYSiAmA9IUMX1/RpfpxOxd4Ykmhz97oFbUaDJFipIggx5sXePAlkTdWnv+RWBxlJwMQ25oEHmRguNYf4Zr/Rxr9cS93Y+mdXIZaBEE0KS2iLRqaOiWBki9IMQU4phqPOBAaG7A+eP8PAgMBAAGjZjBkMB0GA1UdDgQWBBTh0YHlzlpfBKrS6badZrHF+qwshzAfBgNVHSMEGDAWgBTh0YHlzlpfBKrS6badZrHF+qwshzASBgNVHRMBAf8ECDAGAQH/AgEEMA4GA1UdDwEB/wQEAwIBhjANBgkqhkiG9w0BAQsFAAOCAgEAALIY1wkilt/urfEVM5vKzr6utOeDWCUczmWX/RX4ljpRdgF+5fAIS4vHtmXkqpSCOVeWUrJV9QvZn6L227ZwuE15cWi8DCDal3Ue90WgAJJZMfTshN4OI8cqW9E4EG9wglbEtMnObHlms8F3CHmrw3k6KmUkWGoa+/ENmcVl68u/cMRl1JbW2bM+/3A+SAg2c6iPDlehczKx2oa95QW0SkPPWGuNA/CE8CpyANIhu9XFrj3RQ3EqeRcSAQQod1RNuHpfETLU/A2gMmvn/w/sx7TB3W5BPs6rprOA37tutPq9u6FTZOcG1OqjC/B7yTqgI7rbyvox7DEXoX7rIiEqyNNUguTk/u3SZ4VXE2kmxdmSh3TQvybfbnXV4JbCZVaqiZraqc7oZMnRoWrXRG3ztbnbes/9qhRGI7PqXqeKJBztxRTEVj8ONs1dWN5szTwaPIvhkhO3CO5ErU2rVdUr89wKpNXbBODFKRtgxUT70YpmJ46VVaqdAhOZD9EUUn4YaeLaS8AjSF/h7UkjOibNc4qVDiPP+rkehFWM66PVnP1Msh93tc+taIfCEYVMxjh8zNbFuoc7fzvvrFILLe7ifvEIUqSVIC/AzplM/Jxw7buXFeGP1qVCBEHq391d/9RAfaZ12zkwFsl+IKwE/OZxW8AHa9i1p4GO0YSNuczzEm4="
CA_FP = "D2:6D:2D:02:31:B7:C3:9F:92:CC:73:85:12:BA:54:10:35:19:E4:40:5D:68:B5:BD:70:3E:97:88:CA:8E:CF:31"

def log(*a):
    print("[shum]", *a, flush=True)

def max_ctx():
    der = base64.b64decode(CA_B64)
    fp = ":".join("{:02X}".format(x) for x in hashlib.sha256(der).digest())
    if fp != CA_FP:
        raise RuntimeError("сертификат Минцифры не совпал по отпечатку: " + fp)
    return ssl.create_default_context(cadata=ssl.DER_cert_to_PEM_cert(der))

CTX = max_ctx()

def http(url, method="GET", data=None, headers=None, timeout=30, use_ctx=True):
    req = urllib.request.Request(url, data=data, method=method)
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    with urllib.request.urlopen(req, timeout=timeout,
                                context=CTX if use_ctx else None) as r:
        return r.status, r.read()

def api(path, method="GET", params=None, body=None, tries=4):
    """Вызов MAX Bot API. Ретраи: 429, 5xx, сеть; attachment.not.ready из 400.
    400/401/403/404 не ретраятся."""
    url = API + path
    if params:
        url += "?" + urllib.parse.urlencode(params)
    data, headers = None, {"Authorization": TOKEN}
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode()
        headers["Content-Type"] = "application/json"
    last = (0, b"")
    for a in range(1, tries + 1):
        try:
            code, raw = http(url, method, data, headers, use_ctx=True)
            return code, raw
        except urllib.error.HTTPError as e:
            last = (e.code, e.read())
        except Exception as e:
            last = (0, str(e).encode())
        code, raw = last
        if code in (0, 429) or code >= 500:
            log("API", path, "попытка", a, "->", code or "сеть")
            time.sleep(2 ** a)
            continue
        if code == 400:
            if jload(raw).get("code", "") == "attachment.not.ready":
                log("медиа ещё обрабатывается, ждём:", path)
                time.sleep(2 ** a)
                continue
        return code, raw
    return last

def jload(raw):
    try:
        return json.loads(raw)
    except Exception:
        return {}

def get_updates(marker):
    """Опрос входящих с timeout=0 — это НЕ long polling: запрос выполняется
    немедленно и возвращает накопившиеся обновления; вызывается один раз за
    запуск конвейера. Необработанные обновления остаются в очереди MAX и
    будут получены при следующем запуске."""
    params = {"limit": 50, "timeout": 0}
    if marker:
        params["marker"] = marker
    code, raw = api("/updates", params=params)
    if code == 400 and b"marker" in raw.lower() and marker:
        log("маркер отклонён MAX — повторный запрос без маркера; часть "
            "обновлений может прийти повторно (команды и публикации "
            "идемпотентны)")
        return get_updates(None)
    if code != 200:
        log("/updates:", code, raw[:200])
        return None, []
    d = jload(raw)
    return d.get("marker"), d.get("updates", []) or []

def send_message(chat_id, text, attachments=None):
    """Возвращает (код, тело). 200 — MAX подтвердил отправку."""
    body = {"text": text, "notify": True}
    if attachments:
        body["attachments"] = attachments
    return api("/messages", method="POST", params={"chat_id": chat_id}, body=body)

def upload_image(img_bytes, filename="image.jpg"):
    """Двухшаговая загрузка: /uploads -> выгрузка байтов -> токен вложения."""
    code, raw = api("/uploads", method="POST", params={"type": "image"})
    if code != 200:
        log("/uploads:", code, raw[:200])
        return None
    info = jload(raw)
    token = info.get("token")
    upload_url = info.get("url")
    if upload_url:
        b = uuid.uuid4().hex
        part = ('--{b}\r\nContent-Disposition: form-data; name="data"; '
                'filename="{f}"\r\nContent-Type: image/jpeg\r\n\r\n'
                ).format(b=b, f=filename).encode() + img_bytes + \
               ("\r\n--%s--\r\n" % b).encode()
        try:
            code, raw = http(upload_url, method="POST", data=part,
                             headers={"Content-Type": "multipart/form-data; boundary=" + b},
                             timeout=90, use_ctx=False)
            if code == 200:
                token = jload(raw).get("token") or token
            else:
                log("выгрузка файла:", code, raw[:200])
        except Exception as e:
            log("выгрузка файла:", str(e)[:200])
    if not token:
        log("токен вложения не получен")
        return None
    return {"type": "image", "payload": {"token": token}}

# ---------- RSS и страницы ----------

def clean_text(s, limit=600):
    s = html.unescape(s or "")
    s = re.sub(r"<[^>]+>", " ", s)
    s = re.sub(r"\s+", " ", s).strip()
    if len(s) > limit:
        s = s[:limit].rsplit(" ", 1)[0]
    return s

def norm_title(t):
    t = re.sub(r"[^a-zа-яё0-9 ]+", " ", (t or "").lower())
    return re.sub(r"\s+", " ", t).strip()[:70]

def host_of(u):
    try:
        return urllib.parse.urlparse(u).netloc.replace("www.", "")
    except Exception:
        return u

def parse_date(s):
    s = (s or "").strip()
    try:
        return parsedate_to_datetime(s).astimezone(timezone.utc)
    except Exception:
        pass
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00"))
    except Exception:
        return None

def fetch_feed(url):
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "shum-v-seti/1.0"})
        with urllib.request.urlopen(req, timeout=25, context=None) as r:
            raw = r.read(5_000_000)
    except Exception as e:
        log("фид недоступен:", host_of(url), str(e)[:120])
        return []
    try:
        root = ET.fromstring(raw)
    except ET.ParseError:
        clean = re.sub(rb"<(script|style)[^>]*>.*?</\1>", b"", raw, flags=re.S | re.I)
        try:
            root = ET.fromstring(clean)
        except ET.ParseError:
            log("фид не в формате XML:", host_of(url))
            return regex_items(raw)
    items = []
    for it in root.iter("item"):
        title = clean_text(it.findtext("title") or "", 300)
        link = (it.findtext("link") or "").strip()
        if not title or not link:
            continue
        items.append({"title": title, "link": link,
                      "desc": clean_text(it.findtext("description") or ""),
                      "date": (it.findtext("pubDate") or "")})
    A = "{http://www.w3.org/2005/Atom}"
    for it in root.iter(A + "entry"):
        tel = it.find(A + "title")
        title = clean_text("".join(tel.itertext()) if tel is not None else "", 300)
        lel = it.find(A + "link")
        link = (lel.get("href") if lel is not None else "") or ""
        if not title or not link:
            continue
        sel = it.find(A + "summary")
        items.append({"title": title, "link": link,
                      "desc": clean_text("".join(sel.itertext()) if sel is not None else ""),
                      "date": ((it.find(A + "updated").text or "")
                               if it.find(A + "updated") is not None else "")})
    return items

def regex_items(raw):
    """Запасной разбор, когда XML фида сломан."""
    items = []
    try:
        text = raw.decode("utf-8", "ignore")
    except Exception:
        return items
    for b in re.findall(r"<item>(.*?)</item>", text, re.S):
        tm = re.search(r"<title>(.*?)</title>", b, re.S)
        lm = re.search(r"<link>(.*?)</link>", b, re.S)
        if not (tm and lm):
            continue
        title, link = tm.group(1), lm.group(1)
        title = clean_text(re.sub(r"<!\[CDATA\[|\]\]>", "", title), 300)
        link = link.replace("<![CDATA[", "").replace("]]>", "").strip()
        dm = re.search(r"<description>(.*?)</description>", b, re.S)
        desc = clean_text(re.sub(r"<!\[CDATA\[|\]\]>", "", dm.group(1))) if dm else ""
        if title and link.startswith("http"):
            items.append({"title": title, "link": link, "desc": desc, "date": ""})
    return items

def key_words(t):
    return set(re.findall(r"[a-zа-яё0-9]{4,}", (t or "").lower()))

def page_meta(url):
    """og:image и og:description со страницы статьи (только с самой статьи)."""
    img, desc = None, ""
    try:
        req = urllib.request.Request(url, headers={
            "User-Agent": "Mozilla/5.0 (iPhone; CPU iPhone OS 17_5 like Mac OS X) "
                          "AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.5 "
                          "Mobile/15E148 Safari/604.1"})
        with urllib.request.urlopen(req, timeout=20, context=None) as r:
            raw = r.read(2_000_000)
    except Exception as e:
        log("страница недоступна:", str(e)[:120])
        return None, ""
    m = re.search(rb'property=["\']og:image["\'][^>]*content=["\']([^"\']+)', raw, re.I)
    if not m:
        m = re.search(rb'content=["\']([^"\']+)["\'][^>]*property=["\']og:image["\']', raw, re.I)
    if m:
        img = urllib.parse.urljoin(url, html.unescape(m.group(1).decode("utf-8", "ignore")))
    d = re.search(rb'property=["\']og:description["\'][^>]*content=["\']([^"\']+)', raw, re.I)
    if not d:
        d = re.search(rb'content=["\']([^"\']+)["\'][^>]*property=["\']og:description["\']', raw, re.I)
    if d:
        desc = clean_text(html.unescape(d.group(1).decode("utf-8", "ignore")), 500)
    return img, desc

def safe_image_url(url):
    """Только http(s), стандартные порты, публичные IP: приватные, loopback,
    link-local, зарезервированные и multicast-адреса запрещены (SSRF)."""
    try:
        p = urllib.parse.urlparse(url)
    except Exception:
        return False
    if p.scheme not in ("http", "https") or not p.hostname:
        return False
    if p.port not in (None, 80, 443):
        return False
    try:
        infos = socket.getaddrinfo(p.hostname, None)
    except Exception:
        return False
    for info in infos:
        try:
            ip = ipaddress.ip_address(info[4][0])
        except Exception:
            return False
        if (ip.is_private or ip.is_loopback or ip.is_link_local or
                ip.is_reserved or ip.is_multicast or ip.is_unspecified):
            return False
    return True

def download_image(url):
    """Скачивает изображение с проверкой доступности и размера. Не берёт
    картинки из сторонних мест — только прямую ссылку из og:image статьи."""
    if not safe_image_url(url):
        log("картинка отклонена: URL не отвечает правилам безопасности")
        return None
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=30, context=None) as r:
            ctype = (r.headers.get("Content-Type") or "").split(";")[0].strip().lower()
            if ctype and not ctype.startswith("image/"):
                log("не изображение:", ctype)
                return None
            data = r.read(51_000_000)
    except Exception as e:
        log("картинка недоступна:", str(e)[:120])
        return None
    if len(data) < 1000:
        return None
    return data

# ---------- группировка событий и оценка независимости ----------

def match_event(norm_titles, title):
    t2 = norm_title(title)
    for t1 in norm_titles:
        if t1 == t2:
            return True
        k1, k2 = key_words(t1), key_words(t2)
        if not k1 or not k2:
            continue
        common = len(k1 & k2)
        if common >= 4 and min(len(k1), len(k2)) >= 5 and \
           common >= 0.75 * min(len(k1), len(k2)):
            return True
    return False

def near_dup(ta, tb):
    ka, kb = key_words(ta), key_words(tb)
    if not ka or not kb:
        return False
    return len(ka & kb) >= 0.9 * min(len(ka), len(kb))

def group_events(items):
    """Группирует ВСЕ материалы по событиям. Счётчик издателей = число
    РАЗНЫХ издательских доменов; несколько публикаций одного издателя счётчик
    не увеличивают. Отмечаются дословные и почти дословные перепечатки между
    разными доменами — они не дают независимого подтверждения."""
    groups = []
    for it in items:
        for g in groups:
            if match_event(g["titles"], it["title"]):
                g["items"].append(it)
                g["titles"].append(norm_title(it["title"]))
                break
        else:
            groups.append({"titles": [norm_title(it["title"])], "items": [it]})
    for g in groups:
        g["domains"] = sorted({it["host"] for it in g["items"]})
        exact, near = False, False
        for i in range(len(g["items"])):
            for j in range(i + 1, len(g["items"])):
                a, b = g["items"][i], g["items"][j]
                if a["host"] == b["host"]:
                    continue
                ta, tb = norm_title(a["title"]), norm_title(b["title"])
                if ta == tb:
                    exact = True
                elif near_dup(ta, tb):
                    near = True
        g["exact_reprint"] = exact
        g["near_reprint"] = near
    return groups

def collect_items():
    """Собирает материалы из всех фидов; дедупликация выполняется ПОСЛЕ
    группировки, чтобы повторные материалы участвовали в подтверждении."""
    items, seen_links = [], set()
    for feed in FEEDS:
        try:
            feed_items = fetch_feed(feed)
        except Exception as e:
            log("ошибка чтения фида:", host_of(feed), str(e)[:120])
            continue
        for it in feed_items:
            link = it["link"].strip()
            if not link or link in seen_links:
                continue
            seen_links.add(link)
            it["host"] = host_of(link)
            items.append(it)
    return items

def filter_fresh(items):
    now = datetime.now(timezone.utc)
    out = []
    for it in items:
        dt = parse_date(it.get("date"))
        if dt and now - dt > timedelta(hours=36):
            continue
        if KEYWORDS and not any(k in (it["title"] + " " + it["desc"]).lower()
                                for k in KEYWORDS):
            continue
        out.append(it)
    return out

# ---------- тексты ----------

def build_post(event, note=None):
    """Текст поста только из фактов источников. Автоматика сверяет публикации
    разных изданий и НЕ утверждает, что факт подтверждён независимыми
    источниками: пересечение публикаций — не редакционная верификация."""
    title = event["items"][0]["title"]
    lead = ""
    for it in sorted(event["items"], key=lambda x: -len(x.get("desc", ""))):
        if it.get("desc"):
            lead = it["desc"]
            break
    parts = re.split(r"(?<=\.)\s", lead)
    lead = " ".join(parts[:3])
    domains = ", ".join(event["domains"])
    lines = ["**" + title + "**", "", lead, "",
             "Подробнее: " + event["items"][0]["link"],
             "Издания: " + domains]
    if event.get("image_attached"):
        lines.append("Фото: " + (event.get("image_origin") or "") +
                     " (og:image статьи; права определяются изданием)")
    if event.get("verification") == "multi_publisher":
        lines.append("🛡 Автосверка: событие отражают " + str(event["publishers"]) +
                     " изданий. Это автоматическое сопоставление публикаций, "
                     "а не редакционная верификация фактов.")
    elif event.get("reprint_note") == "reprint":
        lines.append("⚠️ Требует дополнительной проверки: заголовки в разных "
                     "изданиях совпадают почти дословно — вероятна перепечатка "
                     "одного материала; независимое подтверждение не установлено.")
    else:
        lines.append("⚠️ Требует дополнительной проверки: автоматика нашла "
                     "только один издательский домен.")
    if note == "rss_only":
        lines.append("— Краткий автоматический пересказ RSS, не полноценный "
                     "журналистский материал.")
    text = "\n".join(lines)
    if len(text) > 3900:
        over = len(text) - 3900
        lead = lead[:-over].rsplit(" ", 1)[0].rstrip(" ,;:-") + "…"
        lines[2] = lead
        text = "\n".join(lines)
    return text

# ---------- нейросетевая обработка (опционально) ----------

LLM_PROMPT = (
    "Ты редактор новостного канала. Напиши короткую публикацию на русском по "
    "материалам ниже. Правила: используй ТОЛЬКО факты из материалов; ничего "
    "не выдумывай и не добавляй; если данных не хватает (время, место, цифры, "
    "участники) — не заполняй пробелы. Структура: что произошло; кто участвует; "
    "когда и где; конкретные факты и цифры; предыстория и последствия — только "
    "те, что есть в материалах. Без повтора заголовка, без ссылок. Верни строго "
    "JSON: {\"text\": \"...\", \"complete\": true|false}, где complete=false, "
    "если данных для полной публикации не хватает.\n\nМатериалы:\n")

def enhance_with_llm(title, materials):
    """Опциональная обработка через OpenAI-совместимый API. Любая ошибка
    возвращает (None, False): пост остаётся пересказом RSS с честной пометкой."""
    if not LLM_API_URL or not LLM_API_KEY:
        return None, False
    body = {"model": LLM_MODEL, "temperature": 0.2,
            "messages": [{"role": "user", "content": LLM_PROMPT + materials}]}
    req = urllib.request.Request(
        LLM_API_URL, data=json.dumps(body, ensure_ascii=False).encode(),
        method="POST", headers={"Content-Type": "application/json",
                                "Authorization": "Bearer " + LLM_API_KEY})
    try:
        with urllib.request.urlopen(req, timeout=45, context=None) as r:
            resp = jload(r.read())
    except Exception as e:
        log("нейросетевой API недоступен:", str(e)[:120])
        return None, False
    try:
        content = resp["choices"][0]["message"]["content"].strip()
        content = re.sub(r"^```(?:json)?\s*|\s*```$", "", content)
        out = jload(content.encode() if isinstance(content, str) else content)
        text = out.get("text") or ""
        if not text or len(text) > 3900:
            return None, False
        return text, bool(out.get("complete"))
    except Exception as e:
        log("ответ нейросети не разобран:", str(e)[:120])
        return None, False

# ---------- состояние ----------

def load_state():
    try:
        with open(STATE, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {}

def save_state(s):
    with open(STATE, "w", encoding="utf-8") as f:
        json.dump(s, f, ensure_ascii=False, indent=1)

def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")

# ---------- согласование: строгие команды, только владелец ----------

RE_APPROVE_ONE = re.compile(r"^одобрить\s+(\d{1,4})$", re.I)
RE_REJECT_ONE = re.compile(r"^отклонить\s+(\d{1,4})$", re.I)
RE_APPROVE_ALL = re.compile(r"^одобрить\s+(все|всё)$", re.I)
RE_LIST = re.compile(r"^список$", re.I)

HELP = ("Команды согласования: «одобрить 5», «одобрить все», «отклонить 5», "
        "«список». Другие сообщения очередь не изменяют.")

def is_owner(s, user_id):
    """Команды принимает ТОЛЬКО владелец из переменной OWNER_USER_ID.
    Переменная обязательна: без неё конвейер не обрабатывает команды и не
    публикует (run_pipeline останавливается с понятной ошибкой).
    Автоматическая привязка «первого написавшего» исключена."""
    if not OWNER_ENV:
        return False
    return str(user_id) == OWNER_ENV

def handle_command(s, text, user_id):
    """Строгий разбор команд. Любое другое сообщение НЕ изменяет очередь."""
    t = (text or "").strip()
    if not t:
        return None
    if not is_owner(s, user_id):
        log("команда отклонена: не владелец, user_id =", user_id)
        return None
    pending = [d for d in s.get("drafts", []) if d.get("status") == PENDING]
    by_no = {d["no"]: d for d in pending}
    m = RE_APPROVE_ONE.match(t)
    if m:
        d = by_no.get(int(m.group(1)))
        if d:
            d["status"] = APPROVED
            d["updated"] = now_iso()
            log("одобрен черновик №", d["no"])
            return "✅ Черновик №" + str(d["no"]) + " одобрен — опубликую при следующем запуске."
        return "Черновик №" + m.group(1) + " не найден или уже закрыт. " + HELP
    m = RE_REJECT_ONE.match(t)
    if m:
        d = by_no.get(int(m.group(1)))
        if d:
            d["status"] = REJECTED
            d["updated"] = now_iso()
            log("отклонён черновик №", d["no"])
            return "Черновик №" + str(d["no"]) + " отклонён."
        return "Черновик №" + m.group(1) + " не найден или уже закрыт. " + HELP
    if RE_APPROVE_ALL.match(t):
        if not pending:
            return "Ожидающих черновиков нет."
        for d in pending:
            d["status"] = APPROVED
            d["updated"] = now_iso()
        log("одобрены все черновики:", len(pending))
        return ("✅ Одобрены все черновики (" + str(len(pending)) +
                ") — опубликую при следующем запуске.")
    if RE_LIST.match(t):
        if not pending:
            return "Ожидающих черновиков нет."
        rows = ["Ожидают согласования:"]
        for d in pending:
            rows.append("№" + str(d["no"]) + " — " + (d.get("title") or "")[:60] +
                        " (" + str(d.get("publishers", 1)) + " изданий)")
        rows.append(HELP)
        return "\n".join(rows)
    log("команда не распознана:", t[:80])
    return HELP

def process_updates(s):
    """Обработка входящих при запуске конвейера (опрос /updates, не вебхук).
    Личный диалог согласования привязывается ТОЛЬКО к сообщению, чей
    sender.user_id совпадает с OWNER_USER_ID. Сообщения и диалоги других
    пользователей настройки владельца не меняют. Маркер продвигается только
    после обработки обновлений: при сбое посреди обработки обновления будут
    получены повторно, а команды и публикации идемпотентны."""
    if OFFLINE:
        return
    marker, updates = get_updates(s.get("marker"))
    if marker is None:
        # сбой запроса: маркер не продвигаем, обновления не теряются
        return
    replies = []
    for u in updates:
        t = u.get("update_type", "")
        msg = u.get("message", {}) or {}
        rec = msg.get("recipient", {}) or {}
        chat_id = u.get("chat_id") or rec.get("chat_id")
        if t == "bot_added" and u.get("is_channel") and chat_id:
            if chat_id != s.get("channel_chat_id"):
                s["channel_chat_id"] = chat_id
                log("найден канал:", chat_id)
        if t == "message_created" and chat_id and rec.get("chat_type") == "dialog":
            sender = (msg.get("sender", {}) or {}).get("user_id")
            if not OWNER_ENV:
                continue  # без OWNER_USER_ID команды не обрабатываются вовсе
            if sender is not None and str(sender) == OWNER_ENV:
                if chat_id != s.get("approval_chat_id"):
                    s["approval_chat_id"] = chat_id
                    log("личный диалог владельца привязан:", chat_id)
                text = (msg.get("body", {}) or {}).get("text", "") or ""
                reply = handle_command(s, text, sender)
                if reply:
                    replies.append(reply)
            elif sender is not None:
                log("сообщение от постороннего (user_id =", sender,
                    ") игнорируется; настройки не изменены")
    ac = s.get("approval_chat_id")
    if ac:
        for r in replies:
            code, _ = send_message(ac, r)
            if code != 200:
                log("ответ о команде не доставлен:", code)
    s["marker"] = marker  # маркер продвигаем только после обработки

def channel_id_of(s):
    ch = s.get("channel_chat_id") or CHANNEL_FALLBACK
    return ch if ch and str(ch).strip().lstrip("-").isdigit() else None

# ---------- отправка и публикация: статусы и ретраи ----------

def try_send_draft(s, d):
    """Отправка черновика владельцу. pending_approval ставится ТОЛЬКО после
    ответа MAX 200; сеть/429/5xx — черновик остаётся в очереди на ретрай."""
    ac = s.get("approval_chat_id")
    if not ac:
        log("черновик №", d["no"], "ждёт discover — диалог ещё не найден")
        return False
    code, raw = send_message(ac, d["outgoing"], attachments=[d["attachment"]]
                             if d.get("attachment") else None)
    if code == 200:
        d["status"] = PENDING
        d["updated"] = now_iso()
        d["message_id"] = (jload(raw).get("body", {}) or {}).get("mid")
        log("черновик №", d["no"], "отправлен на согласование")
        return True
    if code in (0, 429) or code >= 500:
        d["attempts"] = d.get("attempts", 0) + 1
        d["last_error"] = str(code)
        log("черновик №", d["no"], "отправка не удалась (", code, ") — ретрай")
        return False
    d["status"] = FAILED
    d["updated"] = now_iso()
    d["last_error"] = str(code) + " " + raw[:200].decode("utf-8", "ignore")
    log("черновик №", d["no"], "переведён в failed:", code)
    return False

def publish_one(s, d):
    """Публикация одобренного черновика. published — только после ответа MAX
    200; повторная публикация исключена по id черновика."""
    pub_ids = s.setdefault("published_ids", [])
    if d["id"] in pub_ids:
        d["status"] = PUBLISHED
        return True
    ch = channel_id_of(s)
    if not ch:
        log("канал не найден — одобренный черновик №", d["no"], "ждёт discover")
        return False
    code, raw = send_message(ch, d["text"], attachments=[d["attachment"]]
                             if d.get("attachment") else None)
    if code == 200:
        d["status"] = PUBLISHED
        d["updated"] = now_iso()
        d["published_at"] = d["updated"]
        pub_ids.append(d["id"])
        s.setdefault("published", []).append({
            "id": d["id"], "no": d["no"], "title": (d.get("title") or "")[:120],
            "at": d["updated"]})
        log("опубликовано:", (d.get("title") or "")[:80])
        return True
    if code in (0, 429) or code >= 500:
        d["attempts"] = d.get("attempts", 0) + 1
        d["last_error"] = str(code)
        log("публикация №", d["no"], "не удалась (", code, ") — ретрай")
        return False
    d["status"] = FAILED
    d["updated"] = now_iso()
    d["last_error"] = str(code) + " " + raw[:200].decode("utf-8", "ignore")
    log("черновик №", d["no"], "переведён в failed:", code)
    return False

def send_pending_drafts(s):
    for d in s.get("drafts", []):
        if d.get("status") == DRAFT_CREATED:
            try_send_draft(s, d)

def publish_approved(s):
    for d in s.get("drafts", []):
        if d.get("status") == APPROVED:
            publish_one(s, d)
    if len(s.get("published", [])) > 500:
        s["published"] = s["published"][-500:]

def make_drafts(s):
    if not FEEDS:
        log("FEEDS не заданы — источников нет")
        return 0
    events = group_events(filter_fresh(collect_items()))
    events.sort(key=lambda g: (len(g["domains"]),
                               max((parse_date(i.get("date")) or
                                    datetime.min.replace(tzinfo=timezone.utc))
                                   for i in g["items"])), reverse=True)
    seen = s.setdefault("seen", {})
    drafts = s.setdefault("drafts", [])
    made = 0
    for g in events:
        if made >= MAX_ITEMS:
            break
        links = [i["link"] for i in g["items"]]
        if any(l in seen for l in links) or norm_title(g["items"][0]["title"]) in seen:
            continue
        if g["exact_reprint"] or g["near_reprint"]:
            verification, reprint_note = "needs_review", "reprint"
        elif len(g["domains"]) >= 2:
            verification, reprint_note = "multi_publisher", None
        else:
            verification, reprint_note = "needs_review", "single"
        event = {"items": g["items"], "domains": g["domains"],
                 "publishers": len(g["domains"]), "verification": verification,
                 "reprint_note": reprint_note}
        img, page_desc = page_meta(g["items"][0]["link"])
        attachment = None
        if img and IMAGES and not OFFLINE:
            data = download_image(img)
            if data:
                attachment = upload_image(data)
        event["image_attached"] = attachment is not None
        if attachment is not None:
            event["image_origin"] = host_of(g["items"][0]["link"])
        text = build_post(event, "rss_only")
        editorial = "rss_only"
        if LLM_API_URL and LLM_API_KEY:
            materials = "\n".join(
                "[" + i["host"] + "] " + i["title"] + " — " + (i.get("desc") or "")
                for i in g["items"])
            llm_text, complete = enhance_with_llm(g["items"][0]["title"], materials)
            if llm_text:
                text = llm_text + "\n\nИздания: " + ", ".join(g["domains"])
                if event.get("image_attached"):
                    text += ("\nФото: " + host_of(g["items"][0]["link"]) +
                             " (og:image статьи; права определяются изданием)")
                if not complete:
                    text += ("\n⚠️ Данных для полной публикации не хватило — материал "
                             "требует редакционной проверки.")
                editorial = "llm"
            else:
                text += "\n⚠️ Нейросетевая обработка недоступна."
        now_iso_s = now_iso()
        for l in links:
            seen[l] = now_iso_s
        seen[norm_title(g["items"][0]["title"])] = now_iso_s
        if len(seen) > 5000:
            for k in list(seen)[:500]:
                del seen[k]
        draft = {"id": hashlib.sha1(norm_title(g["items"][0]["title"]).encode()).hexdigest(),
                 "no": max([d.get("no", 0) for d in drafts], default=0) + 1,
                 "title": g["items"][0]["title"], "text": text,
                 "status": DRAFT_CREATED,
                 "sources": [{"host": i["host"], "title": i["title"], "link": i["link"]}
                             for i in g["items"]],
                 "publishers": len(g["domains"]), "domains": g["domains"],
                 "verification": verification, "reprint_note": reprint_note,
                 "editorial": editorial,
                 "image_url": img, "image_origin": (host_of(g["items"][0]["link"])
                                                    if img else None),
                 "created": now_iso_s}
        draft["outgoing"] = ("Черновик №" + str(draft["no"]) + ":\n\n" + text +
                             "\n\n«одобрить " + str(draft["no"]) + "» — опубликовать, "
                             "«отклонить " + str(draft["no"]) + "» — отклонить, «список» — очередь.")
        if attachment is not None:
            draft["attachment"] = attachment
        drafts.append(draft)
        made += 1
        log("черновик №", draft["no"], "| изданий:", len(g["domains"]), "|",
            (g["items"][0]["title"] or "")[:60])
    return made

def run_test(s):
    ac = s.get("approval_chat_id")
    if ac:
        code, _ = send_message(ac, "✅ Тест SHUM-V-SETI: бот может писать вам. "
                                   "Черновики новостей будут приходить сюда на согласование.")
        log("тест в диалог:", ("доставлен" if code == 200 else "не доставлен"), code)
    else:
        log("диалог с ботом не найден: напишите боту в MAX и нажмите «Начать», "
            "затем запустите режим discover")
    if PUBLISH_TEST:
        ch = channel_id_of(s)
        if ch:
            code, _ = send_message(ch, "🛠 ТЕСТОВЫЙ пост конвейера SHUM-V-SETI. "
                                       "Запущен вручную по вашему поручению. Реальные новости "
                                       "публикуются только после команды одобрения.")
            log("тест в канал:", ("доставлен" if code == 200 else "не доставлен"), code)
        else:
            log("channel_chat_id не найден — запустите discover после переподключения бота")

def run_pipeline():
    if not OWNER_ENV:
        log("ОШИБКА: переменная OWNER_USER_ID не задана. Согласование и "
            "публикация заблокированы. Добавьте переменную OWNER_USER_ID "
            "(ваш user_id в MAX) в Settings → Secrets and variables → Actions "
            "→ Variables и запустите discover.")
        sys.exit(2)
    s = load_state()
    s["last_run"] = now_iso()
    if MODE == "discover":
        process_updates(s)
        log("итог discover: approval_chat_id =", s.get("approval_chat_id"),
            "| channel_chat_id =", s.get("channel_chat_id"),
            "(диалог привязывается только к сообщению владельца)")
    elif MODE == "test":
        process_updates(s)
        run_test(s)
    else:
        process_updates(s)
        publish_approved(s)
        send_pending_drafts(s)
        n = make_drafts(s)
        send_pending_drafts(s)
        log("новых черновиков:", n, "| статусы:",
            {st: sum(1 for d in s.get("drafts", []) if d.get("status") == st)
             for st in (NEW, DRAFT_CREATED, PENDING, APPROVED, FAILED)})
    save_state(s)
    log("состояние сохранено")

def main():
    if OFFLINE:
        if MODE in ("discover", "test"):
            log("OFFLINE: обращений к MAX не будет")
            return
        run_pipeline()
        return
    if not TOKEN:
        log("MAX_BOT_TOKEN не задан: добавьте секрет MAX_BOT_TOKEN в Settings → "
            "Secrets and variables → Actions репозитория.")
        sys.exit(1 if EVENT == "workflow_dispatch" else 0)
    run_pipeline()

if __name__ == "__main__":
    main()
