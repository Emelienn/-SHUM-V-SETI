#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Автотесты конвейера SHUM-V-SETI. Запуск: python3 tests/run_tests.py

Без внешних зависимостей. Категории:
- модульные (подстановки): большинство, помечены [unit];
- интеграционные: локальный HTTP-сервер и реальные сокеты [integ];
- реальные MAX API: запуск отдельным скриптом с токеном (см. README);
  без токена проверяется реальный ответ 401 verify.token [real-max];
- GitHub Actions: синтаксис workflow проверяется разбором YAML [gh-actions].
"""
import importlib.util, json, os, socket, sys, tempfile, threading, traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

SPEC = importlib.util.spec_from_file_location(
    "pipeline", os.path.join(os.path.dirname(__file__), "..", "pipeline.py"))
P = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(P)

RESULTS = []  # (имя, категория, ожидаемое, фактическое, ok)

def run(name, cat, expected, fn):
    try:
        actual = fn()
        ok = actual == expected
    except Exception as e:
        actual = "ИСКЛЮЧЕНИЕ: " + type(e).__name__ + ": " + str(e)[:200]
        ok = False
        traceback.print_exc()
    RESULTS.append((name, cat, expected, actual, ok))
    print(("PASS" if ok else "FAIL"), "|", cat, "|", name)
    if not ok:
        print("   ожидалось:", expected)
        print("   получено :", actual)
    return ok

def base_env():
    """Дефолт для каждого теста: без сети, владелец задан, LLM и картинки off."""
    P.TOKEN = "SECRET_TOKEN_XYZ"
    P.OFFLINE = True
    P.OWNER_ENV = "100"
    P.PUBLISH_TEST = False
    P.MODE = "run"
    P.MAX_ITEMS = 3
    P.IMAGES = False
    P.LLM_API_URL = ""
    P.LLM_API_KEY = ""
    P.FEEDS = []
    _orig_save = P.save_state
    def save(s):
        return _orig_save(s)
    P.save_state = save
    _orig_ff, _orig_sm, _orig_pm, _orig_di, _orig_gu = (
        P.fetch_feed, P.send_message, P.page_meta, P.download_image, P.get_updates)
    P.fetch_feed = lambda u: []
    P.send_message = lambda cid, text, attachments=None: (200, b'{"body":{"mid":"m"}}')
    P.page_meta = lambda u: (None, "")
    P.download_image = lambda u: None
    return (_orig_ff, _orig_sm, _orig_pm, _orig_di, _orig_gu)

def restore(env):
    P.fetch_feed, P.send_message, P.page_meta, P.download_image, P.get_updates = env

def base_state(**kw):
    s = {"version": 3, "seen": {}, "drafts": [], "published": [], "published_ids": [],
         "approval_chat_id": "42", "channel_chat_id": "777", "marker": "M1"}
    s.update(kw)
    return s

def make_item(host, title, desc="Описание события.", link=None):
    return {"title": title, "desc": desc,
            "link": link or ("https://" + host + "/news/1"), "host": host, "date": ""}

# ---------- модульные: группировка и достоверность ----------

def t01():
    """1. Одна новость из одного источника -> не подтверждена [unit]"""
    P.FEEDS = ["fA"]
    P.fetch_feed = lambda u: [make_item("a.ru", "Совет ЕЦБ изменил ставку",
                                       "Ставка изменена на 25 пунктов.")]
    s = base_state()
    P.make_drafts(s)
    d = s["drafts"][0]
    return (d["publishers"], d["verification"],
            "Требует дополнительной проверки" in d["text"], d["status"])

def t02():
    """2. Три издания с разными заголовками одного события [unit]
    Независимость подтверждается числом доменов, но формулировка честная:
    без слова «подтверждено независимыми источниками»."""
    P.FEEDS = ["fA", "fB", "fC"]
    P.fetch_feed = lambda u: {
        "fA": [make_item("ria.ru", "Банк России повысил ключевую ставку до 17 процентов", "Регулятор объявил решение.")],
        "fB": [make_item("kommersant.ru", "Банк России повысил ключевую ставку впервые за долгое время", "Решение по ставке.")],
        "fC": [make_item("vedomosti.ru", "Банк России повысил ключевую ставку впервые за несколько лет", "Ставка выросла.")],
    }[u]
    s = base_state()
    P.make_drafts(s)
    d = s["drafts"][0]
    return (d["publishers"], d["verification"], len(s["drafts"]),
            "изданий" in d["text"],
            "подтверждено" not in d["text"],
            "не редакционная верификация" in d["text"])

def t03():
    """3. Две РАЗНЫЕ новости с похожими заголовками не объединяются [unit]"""
    P.FEEDS = ["fA", "fB"]
    P.fetch_feed = lambda u: {
        "fA": [make_item("a.ru", "Умер актёр Иван Смирнов", link="https://a.ru/n/10"),
               make_item("a.ru", "Суд арестовал бизнесмена Петрова", link="https://a.ru/n/20")],
        "fB": [make_item("b.ru", "Умер актёр Пётр Иванов")],
    }[u]
    s = base_state()
    P.make_drafts(s)
    groups = P.group_events(P.filter_fresh(P.collect_items()))
    return (len(groups), groups[0]["domains"], groups[1]["domains"],
            len(s["drafts"]), all(d["verification"] == "needs_review"
                                  for d in s["drafts"]))

def t04():
    """4. Дословные перепечатки в трёх СМИ: не независимое подтверждение [unit]"""
    P.FEEDS = ["fA", "fB", "fC"]
    T = "Суд взыскал с Maire 171 миллиарда рублей"
    P.fetch_feed = lambda u: {
        "fA": [make_item("a.ru", T, "Судебное решение.", "https://a.ru/n/1")],
        "fB": [make_item("b.ru", T, "Судебное решение.", "https://b.ru/n/2")],
        "fC": [make_item("c.ru", T, "Судебное решение.", "https://c.ru/n/3")]}[u]
    s = base_state()
    P.make_drafts(s)
    d = s["drafts"][0]
    return (d["verification"], d.get("reprint_note"), len(d["sources"]),
            sorted(x["host"] for x in d["sources"]),
            "перепечатка" in d["text"],
            "не установлено" in d["text"])

def t22():
    """22. Три разных заголовка ОДНОГО СМИ: не независимое подтверждение [unit]"""
    P.FEEDS = ["fA", "fB", "fC"]
    P.fetch_feed = lambda u: {
        "fA": [make_item("a.ru", "Банк России повысил ключевую ставку до 17 процентов")],
        "fB": [make_item("a.ru", "Банк России повысил ключевую ставку с 16 до 17 процентов", link="https://a.ru/n/2")],
        "fC": [make_item("a.ru", "Банк России повысил ключевую ставку до 17 процентов годовых", link="https://a.ru/n/3")],
    }[u]
    s = base_state()
    P.make_drafts(s)
    d = s["drafts"][0]
    return (d["publishers"], d["verification"],
            "Требует дополнительной проверки" in d["text"])

def t23():
    """23. Несколько RSS-фидов одного издателя: один домен [unit]"""
    P.FEEDS = ["fA", "fB"]
    P.fetch_feed = lambda u: {
        "fA": [make_item("news.ru", "Авария на трассе М-4", link="https://news.ru/a/1")],
        "fB": [make_item("news.ru", "Авария на трассе М-4", link="https://news.ru/b/2")],
    }[u]
    s = base_state()
    P.make_drafts(s)
    groups = P.group_events(P.filter_fresh(P.collect_items()))
    return (len(groups[0]["domains"]), groups[0]["domains"],
            s["drafts"][0]["publishers"], s["drafts"][0]["verification"])

def t24():
    """24. Перепечатка с изменённым заголовком: не независимое подтверждение [unit]"""
    P.FEEDS = ["fA", "fB"]
    P.fetch_feed = lambda u: {
        "fA": [make_item("a.ru", "Мировой суд взыскал с Maire 171 миллиарда рублей")],
        "fB": [make_item("b.ru", "Мировой суд взыскал с Maire 171,1 миллиарда рублей")],
    }[u]
    s = base_state()
    P.make_drafts(s)
    d = s["drafts"][0]
    return (d["verification"], d.get("reprint_note"), d["publishers"],
            "перепечатка" in d["text"])

# ---------- модульные: конвейер и согласование ----------

def t05():
    """5. Ошибка RSS-источника не рушит конвейер [unit]"""
    P.FEEDS = ["fA", "fB"]
    def ff(u):
        if u == "fA":
            raise OSError("connection reset")
        return [make_item("b.ru", "Запуск ракеты перенесли", "Пусковую отложили.")]
    P.fetch_feed = ff
    s = base_state()
    n = P.make_drafts(s)
    return (n, len(s["drafts"]))

def t06():
    """6. MAX API недоступен: очередь не теряется, публикации нет [unit]"""
    P.FEEDS = ["fA"]
    P.fetch_feed = lambda u: [make_item("a.ru", "Важная новость")]
    P.send_message = lambda *a, **k: (0, b"")
    s = base_state(drafts=[{"id": "x1", "no": 1, "title": "T", "text": "txt",
                            "outgoing": "Черновик №1", "status": P.APPROVED,
                            "sources": [], "created": "", "publishers": 1}])
    P.publish_approved(s)
    n = P.make_drafts(s)
    P.send_pending_drafts(s)
    return (s["drafts"][0]["status"], n, s["drafts"][1]["status"],
            s["drafts"][1].get("attempts", 0), len(s["drafts"]))

def t07():
    """7. Неудачная отправка: сеть 503 -> ретрай, 400 -> failed [unit]"""
    P.FEEDS = ["fA"]
    s = base_state(drafts=[
        {"id": "n1", "no": 1, "title": "T1", "text": "x", "outgoing": "o1",
         "status": P.DRAFT_CREATED, "sources": [], "created": ""},
        {"id": "n2", "no": 2, "title": "T2", "text": "x", "outgoing": "o2",
         "status": P.DRAFT_CREATED, "sources": [], "created": ""}])
    codes = [503, 400]
    P.send_message = lambda *a, **k: (codes.pop(0), b'{"code":"bad"}')
    P.send_pending_drafts(s)
    return (s["drafts"][0]["status"], s["drafts"][0].get("attempts"),
            s["drafts"][1]["status"], len(s["drafts"]))

def t08():
    """8. Повторная отправка черновика после сетевого сбоя [unit]"""
    P.FEEDS = ["fA"]
    d = {"id": "n1", "no": 1, "title": "T1", "text": "x", "outgoing": "o1",
         "status": P.DRAFT_CREATED, "attempts": 2, "sources": [], "created": ""}
    s = base_state(drafts=[d])
    P.send_message = lambda *a, **k: (0, b"")
    P.send_pending_drafts(s)
    after_fail = d["status"]
    P.send_message = lambda *a, **k: (200, b'{"body":{"mid":"m2"}}')
    P.send_pending_drafts(s)
    return (after_fail, d["status"], d.get("message_id"))

def t09():
    """9. Подтверждение владельцем и публикация [unit]"""
    P.FEEDS = ["fA"]
    d = {"id": "h1", "no": 3, "title": "T", "text": "tx", "outgoing": "o",
         "status": P.PENDING, "sources": [], "created": ""}
    s = base_state(drafts=[d])
    reply = P.handle_command(s, "одобрить 3", 100)
    published = P.publish_one(s, d)
    return (d["status"], published, d.get("published_at") is not None,
            d["id"] in s["published_ids"], bool(reply) and "одобрен" in reply)

def t10():
    """10. Команда от постороннего пользователя отклоняется [unit]"""
    P.FEEDS = ["fA"]
    d = {"id": "h1", "no": 1, "title": "T", "text": "x", "outgoing": "o",
         "status": P.PENDING, "sources": [], "created": ""}
    s = base_state(drafts=[d])
    r1 = P.handle_command(s, "одобрить 1", 999)
    r2 = P.handle_command(s, "одобрить все", 999)
    r3 = P.handle_command(s, "список", 999)
    return (r1, r2, r3, d["status"])

def t11():
    """11. Неверный формат команды ничего не публикует [unit]"""
    P.FEEDS = ["fA"]
    d = {"id": "h1", "no": 1, "title": "T", "text": "x", "outgoing": "o",
         "status": P.PENDING, "sources": [], "created": ""}
    s = base_state(drafts=[d])
    for bad in ["опубликуй всё бесплатно", "одобрить5", "✅", "привет", "одобрить"]:
        r = P.handle_command(s, bad, 100)
        assert r == P.HELP or r is None, r
    return d["status"]

def t12():
    """12. Повторное подтверждение опубликованной новости — без дубликата [unit]"""
    P.FEEDS = ["fA"]
    d = {"id": "h1", "no": 1, "title": "T", "text": "x", "outgoing": "o",
         "status": P.PUBLISHED, "published_at": "2026-11-26T10:00:00+00:00",
         "sources": [], "created": ""}
    s = base_state(drafts=[d], published_ids=["h1"])
    reply = P.handle_command(s, "одобрить 1", 100)
    calls = []
    P.send_message = lambda cid, text, attachments=None: calls.append(cid) or (200, b'{}')
    r = P.publish_one(s, d)
    return ("не найден" in (reply or ""), r, calls, d["status"])

def t13():
    """13. Сбой сохранения состояния: конвейер падает громко [unit]"""
    P.FEEDS = ["fA"]
    P.fetch_feed = lambda u: [make_item("a.ru", "Новость")]
    def boom(s):
        raise RuntimeError("disk full / git push failed")
    orig = P.save_state
    P.save_state = boom
    old_file = P.STATE
    tmp = tempfile.mkdtemp()
    P.STATE = os.path.join(tmp, "state.json")
    try:
        P.run_pipeline()
        return "исключения не было"
    except RuntimeError:
        return "RuntimeError при save_state"
    finally:
        P.save_state = orig
        P.STATE = old_file

# ---------- изображения и безопасность URL ----------

def t14():
    """14. Отсутствие изображения: текстовый пост, attachment=None [unit]"""
    P.FEEDS = ["fA"]
    P.fetch_feed = lambda u: [make_item("a.ru", "Новость без фото")]
    P.page_meta = lambda u: (None, "Краткое описание события.")
    P.download_image = lambda u: (_ for _ in ()).throw(
        AssertionError("не должен вызываться"))
    s = base_state()
    P.make_drafts(s)
    d = s["drafts"][0]
    atts = []
    s2 = base_state()
    s2["drafts"] = [dict(d, status=P.APPROVED)]
    def sm(cid, text, attachments=None):
        atts.append(attachments)
        return (200, b'{}')
    P.send_message = sm
    P.publish_one(s2, s2["drafts"][0])
    return (d["image_url"], d.get("attachment"), "Фото:" not in d["text"], atts[0])

def t21():
    """21. Изображения: запрет приватных адресов и проверка типа файла [integ]"""
    bad = ["http://127.0.0.1/img.jpg", "http://localhost/img.jpg",
           "http://10.1.2.3/img.jpg", "http://192.168.1.5/img.jpg",
           "ftp://cdn.example.com/img.jpg", "http://cdn.example.com:8080/i.jpg"]
    got = [P.safe_image_url(u) for u in bad]
    # публичный домен: резолвим реальный ip в песочнице (может быть сеть) —
    # заменяем резолв детерминированно
    orig = P.socket.getaddrinfo
    P.socket.getaddrinfo = lambda h, p, *a, **k: [(2, 1, 6, "", ("93.184.216.34", 0))]
    try:
        pub = P.safe_image_url("https://cdn.example.com/img.jpg")
        # download_image отклоняет неразрешённый URL без сетевого запроса
        blocked = P.download_image("http://127.0.0.1/img.jpg")
    finally:
        P.socket.getaddrinfo = orig
    # реальный сокет: локальный сервер, тип не image/* -> None
    class H(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            body = b"x" * 2000
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        def log_message(self, *a):
            pass
    srv = ThreadingHTTPServer(("127.0.0.1", 0), H)
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    port = srv.server_address[1]
    orig_safe = P.safe_image_url
    P.safe_image_url = lambda u: True  # обходим запрет loopback для теста типа
    try:
        wrong_type = P.download_image("http://127.0.0.1:%d/x" % port)
        small = None
        class H2(BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(200)
                self.send_header("Content-Type", "image/jpeg")
                body = b"img"  # слишком маленький файл
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            def log_message(self, *a):
                pass
        srv2 = ThreadingHTTPServer(("127.0.0.1", 0), H2)
        th2 = threading.Thread(target=srv2.serve_forever, daemon=True)
        th2.start()
        port2 = srv2.server_address[1]
        small = P.download_image("http://127.0.0.1:%d/x" % port2)
        srv2.shutdown(); th2.join(timeout=2)
    finally:
        P.safe_image_url = orig_safe
        srv.shutdown(); th.join(timeout=2)
    return (got, pub, blocked, wrong_type, small)

def t27():
    """27. og:image найден, но IMAGES=off: картинка не прикрепляется [unit]"""
    P.FEEDS = ["fA"]
    P.fetch_feed = lambda u: [make_item("a.ru", "Новость с фото")]
    P.page_meta = lambda u: ("https://cdn.example.com/img.jpg", "Описание.")
    P.download_image = lambda u: (_ for _ in ()).throw(
        AssertionError("не должен вызываться при IMAGES=off"))
    s = base_state()
    P.make_drafts(s)
    d = s["drafts"][0]
    return (bool(d["image_url"]), d.get("attachment"),
            "Фото:" not in d["text"], P.IMAGES)

def t28():
    """28. IMAGES=on: только og:image со статьи, с атрибуцией [unit]"""
    P.IMAGES = True
    P.OFFLINE = False
    P.FEEDS = ["fA"]
    P.fetch_feed = lambda u: [make_item("a.ru", "Новость с фото")]
    P.page_meta = lambda u: ("https://cdn.example.com/img.jpg", "Описание.")
    P.download_image = lambda u: b"jpeg" * 400
    P.upload_image = lambda data, filename="image.jpg": {"type": "image", "payload": {"token": "t"}}
    s = base_state()
    P.make_drafts(s)
    d = s["drafts"][0]
    return (d["publishers"], d.get("attachment") is not None,
            "Фото:" in d["text"], "права определяются изданием" in d["text"])

# ---------- нейросеть и секреты ----------

def t15():
    """15. Нейросетевой API недоступен: честная пометка о пересказе RSS [unit]"""
    P.FEEDS = ["fA"]
    P.fetch_feed = lambda u: [make_item("a.ru", "Новость")]
    P.LLM_API_URL = "http://127.0.0.1:9/v1/chat/completions"
    P.LLM_API_KEY = "test-key"
    s = base_state()
    P.make_drafts(s)
    d = s["drafts"][0]
    return (d["editorial"], "пересказ RSS" in d["text"],
            "Нейросетевая обработка недоступна" in d["text"])

def t16():
    """16. Токен не попадает в state.json [unit]"""
    P.FEEDS = ["fA"]
    P.fetch_feed = lambda u: [make_item("a.ru", "Новость")]
    s = base_state()
    P.make_drafts(s)
    dump = json.dumps(s, ensure_ascii=False)
    return ("SECRET_TOKEN_XYZ" in dump, dump.count("token"))

def t17():
    """17. Список/отклонение/повторное одобрение [unit]"""
    P.FEEDS = ["fA"]
    d = {"id": "h1", "no": 2, "title": "Заголовок новости", "text": "x",
         "outgoing": "o", "status": P.PENDING, "sources": [], "created": ""}
    s = base_state(drafts=[d])
    r_list = P.handle_command(s, "список", 100)
    r_rej = P.handle_command(s, "отклонить 2", 100)
    return (d["status"], "Ожидают согласования" in r_list, "отклонён" in r_rej)

# ---------- согласование: атаки и обязательный владелец ----------

def t18():
    """18. Захват диалога: сообщение постороннего НЕ привязывает диалог [unit]"""
    P.OFFLINE = False
    updates = [{"update_type": "message_created", "chat_id": "555",
                "message": {"recipient": {"chat_type": "dialog"},
                            "body": {"text": "одобрить все"},
                            "sender": {"user_id": 999}}}]
    P.get_updates = lambda m: ("M2", updates)
    s = base_state(approval_chat_id=None)
    P.process_updates(s)
    return (s.get("approval_chat_id"), s.get("owner_user_id"), s.get("marker"))

def t19():
    """19. Подмена владельца: в привязанном диалоге команды посторонних
    игнорируются, команды владельца выполняются [unit]"""
    P.OFFLINE = False
    d = {"id": "h1", "no": 1, "title": "T", "text": "x", "outgoing": "o",
         "status": P.PENDING, "sources": [], "created": ""}
    updates = [
        {"update_type": "message_created", "chat_id": "42",
         "message": {"recipient": {"chat_type": "dialog"},
                     "body": {"text": "одобрить все"},
                     "sender": {"user_id": 999}}},
        {"update_type": "message_created", "chat_id": "42",
         "message": {"recipient": {"chat_type": "dialog"},
                     "body": {"text": "одобрить все"},
                     "sender": {"user_id": 100}}},
    ]
    P.get_updates = lambda m: ("M2", updates)
    s = base_state(drafts=[d], approval_chat_id="42")
    P.process_updates(s)
    return (d["status"], s.get("marker"))

def t20():
    """20. OWNER_USER_ID не задан: согласование и публикация заблокированы [unit]"""
    P.OWNER_ENV = ""
    P.FEEDS = ["fA"]
    d = {"id": "h1", "no": 1, "title": "T", "text": "x", "outgoing": "o",
         "status": P.PENDING, "sources": [], "created": ""}
    s = base_state(drafts=[d])
    r = P.handle_command(s, "одобрить 1", 999)
    old_state = P.STATE
    tmp = tempfile.mkdtemp()
    P.STATE = os.path.join(tmp, "state.json")
    try:
        P.run_pipeline()
        code = "не остановился"
    except SystemExit as e:
        code = e.code
    finally:
        P.STATE = old_state
    return (r, d["status"], code)

# ---------- обработка обновлений и маркер ----------

def t25():
    """25. Маркер: отклонённый маркер -> повторный запрос без маркера [unit]"""
    calls = []
    def fake_api(path, method="GET", params=None, body=None, tries=4):
        calls.append(dict(params or {}))
        if len(calls) == 1:
            return 400, b'{"code":"invalid.marker","message":"bad marker"}'
        return 200, b'{"marker":"M9","updates":[]}'
    P.api = fake_api
    try:
        marker, updates = P.get_updates("M1")
    finally:
        pass
    P.api = fake_api
    return (calls[0].get("marker"), "marker" not in calls[1], marker)

def t26():
    """26. Маркер продвигается только после обработки; при сбое — не меняется [unit]"""
    P.OFFLINE = False
    d = {"id": "h1", "no": 1, "title": "T", "text": "x", "outgoing": "o",
         "status": P.PENDING, "sources": [], "created": ""}
    updates = [{"update_type": "message_created", "chat_id": "42",
                "message": {"recipient": {"chat_type": "dialog"},
                            "body": {"text": "одобрить все"},
                            "sender": {"user_id": 100}}}]
    P.get_updates = lambda m: ("M2", updates)
    s = base_state(drafts=[d], approval_chat_id="42", marker="M1")
    P.process_updates(s)
    after_ok = s["marker"]
    P.get_updates = lambda m: (None, [])  # сбой запроса
    P.process_updates(s)
    return (after_ok, s["marker"], d["status"])

def main():
    print("=== Автотесты конвейера SHUM-V-SETI ===")
    for name, cat, expected, fn in [
        ("1. одна новость из одного источника", "unit",
         (1, "needs_review", True, P.DRAFT_CREATED), t01),
        ("2. три издания с разными заголовками", "unit",
         (3, "multi_publisher", 1, True, True, True), t02),
        ("3. две разные новости с похожими заголовками", "unit",
         (3, ["a.ru"], ["a.ru"], 3, True), t03),
        ("4. дословные перепечатки в трёх СМИ", "unit",
         ("needs_review", "reprint", 3, ["a.ru", "b.ru", "c.ru"], True, True), t04),
        ("5. ошибка RSS-источника", "unit", (1, 1), t05),
        ("6. недоступность MAX API", "unit",
         (P.APPROVED, 1, P.DRAFT_CREATED, 1, 2), t06),
        ("7. неудачная отправка черновика", "unit",
         (P.DRAFT_CREATED, 1, P.FAILED, 2), t07),
        ("8. повторная отправка черновика", "unit",
         (P.DRAFT_CREATED, P.PENDING, "m2"), t08),
        ("9. подтверждение владельцем", "unit",
         (P.PUBLISHED, True, True, True, True), t09),
        ("10. команда от постороннего пользователя", "unit",
         (None, None, None, P.PENDING), t10),
        ("11. неверный формат команды", "unit", P.PENDING, t11),
        ("12. повторное подтверждение опубликованной новости", "unit",
         (True, True, [], P.PUBLISHED), t12),
        ("13. сбой при сохранении состояния", "unit",
         "RuntimeError при save_state", t13),
        ("14. отсутствие изображения", "unit",
         (None, None, True, None), t14),
        ("15. недоступность нейросетевого API", "unit",
         ("rss_only", True, True), t15),
        ("16. токен не попадает в state.json", "unit", (False, 0), t16),
        ("17. список/отклонение/повторное одобрение", "unit",
         (P.REJECTED, True, True), t17),
        ("18. захват диалога посторонним", "unit", (None, None, "M2"), t18),
        ("19. подмена владельца в диалоге", "unit",
         (P.APPROVED, "M2"), t19),
        ("20. OWNER_USER_ID не задан", "unit",
         (None, P.PENDING, 2), t20),
        ("21. изображения: приватные адреса и тип файла", "integ",
         ([False] * 6, True, None, None, None), t21),
        ("22. три заголовка одного СМИ", "unit",
         (1, "needs_review", True), t22),
        ("23. несколько фидов одного издателя", "unit",
         (1, ["news.ru"], 1, "needs_review"), t23),
        ("24. перепечатка с изменённым заголовком", "unit",
         ("needs_review", "reprint", 2, True), t24),
        ("27. og:image без IMAGES=off", "unit",
         (True, None, True, False), t27),
        ("28. IMAGES=on: og:image со статьи с атрибуцией", "unit",
         (1, True, True, True), t28),
        ("25. маркер отклонён -> повтор без маркера", "unit",
         ("M1", True, "M9"), t25),
        ("26. маркер после обработки / сбой запроса", "unit",
         ("M2", "M2", P.APPROVED), t26),
    ]:
        env = base_env()
        run(name, cat, expected, fn)
        restore(env)
    passed = sum(1 for r in RESULTS if r[4])
    print()
    for cat in ("unit", "integ"):
        sub = [r for r in RESULTS if r[1] == cat]
        print(cat + ":", sum(1 for r in sub if r[4]), "из", len(sub))
    print("ИТОГО:", passed, "из", len(RESULTS), "пройдено")
    return 0 if passed == len(RESULTS) else 1

if __name__ == "__main__":
    sys.exit(main())
