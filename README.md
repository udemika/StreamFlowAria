# StreamFlow Aria — IPTV / OTT Media Server (Rust Edition)

<p align="center">
  <b>Высокопроизводительный сервер потокового вещания IPTV / OTT на языке Rust для Ubuntu 22.04 LTS и Ubuntu 24.04 LTS</b><br/>
  Нативный Rust-движок <b>AstraG (Astrika Core)</b> + опциональный <b>FFmpeg (built-in)</b> • Zero-Copy RAM-буфер • Кластер On-Demand Relay • EPG/XMLTV • DRM ClearKey / HLS AES-128 • DVB/V4L2/DeckLink Capture
</p>

---

## Веб-интерфейс (Масштаб браузера 100%)

Интерфейс управления **StreamFlow Aria** встроен непосредственно в бинарный файл `streamflow-aria` (сжатый Gzip, 0 внешних веб-зависимостей), адаптирован под **100% масштаб браузера** и включает две встроенные темы оформления: **❄️ Glass (Светлая)** и **🌌 Space (Темная)**.

### ❄️ Светлая тема (Glass — Главная страница)

![StreamFlow Aria — Светлая тема главной страницы](docs/streamflow-light.png)

### 🌌 Темная тема (Space — Главная страница)

![StreamFlow Aria — Темная тема главной страницы](docs/streamflow-dark.png)

---

## Основные возможности StreamFlow Aria

### 1. Чистый Rust-движок `AstraG` (порт из `udemika/astrika`) и `FFmpeg (built-in)`
Весь сервер и потоковый движок **StreamFlow Aria** полностью переписаны на **Rust** (Tokio + Hyper 1.x + Reqwest rustls + SIMD `memchr`), не требуют Python и работают как один нативный бинарник `/opt/flustream/streamflow-aria`:
- **`AstraG` (Rust / Astrika Engine)** — основной движок приема и раздачи `MPEG-TS / HLS / UDP / RTP`:
  - **Zero-Copy Ring Buffer в RAM**: автоматический рост буфера до 28 МБ для 4K/UHD потоков, мгновенный старт воспроизведения с ближайшего ключевого кадра (`H.264`, `HEVC`, `MPEG-2`), включая многокадровые 4K PES-пакеты.
  - **Параллельный HLS-префетч и точный PCR-пейсинг**: поддержка `AES-128`, защита от сменных CDN/MD5 токенов, `ETag 304`, кэш DNS (`singleflight + stale-while-revalidate`).
  - **Выбор одной аудиодорожки с блокировкой остальных**: фильтрация PID и автоматический пересчет таблицы `PMT` с `CRC32` «на лету» без разрыва клиентов (режимы `Track #1`, `Track #2`, ..., `Все дорожки`, `Без звука`).
  - **Режим сна `Idle` (0% CPU / 0 МБ RAM)**: каналы `On Demand` и кластерные ретрансляции полностью освобождают память и не потребляют трафик при отсутствии зрителей, мгновенно пробуждаясь при подключении клиента.
- **`FFmpeg (built-in)`** — дополнительный режим для специфических потоков (RTMP/SRT push и нестандартные контейнеры) с буферизацией в `/dev/shm/flustream`.

### 2. Оперативная буферизация в RAM (`/dev/shm/flustream` и кольцевой буфер Rust)
- Все сегменты `HLS` хранятся в оперативной памяти (внутренние `Arc<Bytes>` буферы Rust для `AstraG` и `tmpfs` `/dev/shm/flustream` для `FFmpeg`), что полностью исключает износ SSD/NVMe.
- Переключение режима буфера (`30 сек` / `Обычный`) и выбор аудиодорожки прямо из веб-панели.

### 3. Резервирование источников (Multi-Input Failover + авто-возврат)
- Поддержка протоколов входа: `HTTP / HTTPS (HLS, MPEG-TS)`, `tshttp://`, `hls://`, `m4f://`, `UDP / RTP (Multicast / Unicast)`.
- Мгновенный переход на резервный вход (`Input #2`, `Input #3`, ...) при обрыве или таймауте и автоматическая фоновая проверка восстановления приоритетных входов (с возвратом на основной источник при его оживлении).

### 4. Кластеризация (Astra Cesbo, AstraG, Astrika, StreamFlow Aria)
- Автоматический опрос удалённых серверов каждые 45 секунд (`/control/` `{"cmd":"load"}` и `/api/v3/cluster/streams`) с кэшированием на случай недоступности узла.
- Автоматическая фильтрация служебных DVB-сканеров транспондеров (без `pnr=`) и корректная передача `?auth=user:pass` / `?token=...`.
- Умное сопоставление каналов по имени (нечувствительно к регистру, шрифтам, латинице/кириллице и суффиксам `HD/FHD/4K`) с автоматическим добавлением кластерного канала в резервный `Input` локального канала.
- Отдельные роуты `/play/cluster/<node>/<stream>` и единый плейлист `/playlist.m3u8`.

### 5. Мультиформатный выход (Output), Архив DVR и Авторизация
- **Выходные ссылки**:
  - `HTTP MPEG-TS`: `http://<SERVER_IP>:8080/play/<StreamName>` и `/<StreamName>/mpegts`
  - `HLS`: `http://<SERVER_IP>:8080/<StreamName>/index.m3u8` и `/play/<StreamName>.m3u8`
  - `Web Embed Player`: `http://<SERVER_IP>:8080/<StreamName>/embed.html`
  - `Единый M3U плейлист`: `http://<SERVER_IP>:8080/playlist.m3u8`
- **Архив DVR (Catchup & Timeshift)**: запись на диск с автоматической очисткой по сроку хранения (`dvr_hours`).
- **Защита и сессии**: токены (`?token=...`), внешняя авторизация `on_play`, список активных клиентов с принудительным отключением (**Kick**).

### 6. Телеметрия Pulse в реальном времени
- Нативный мониторинг Linux (`/proc/stat`, `/proc/meminfo`, `/proc/net/dev`, `statvfs`) без сторонних утилит: графики `IN / OUT Mbps`, `CPU %`, `RAM %`, `SHM MB` и свободного места DVR.

### 7. Электронный программный гид EPG / XMLTV (`strivex.rs`)
- Импорт телепрограммы XMLTV из URL (включая сжатые `.xml.gz`), локального файла или быстрая генерация тестового XMLTV прямо из веб-панели.
- Публичная выдача `/epg.xml` и `/epg.xmltv` с автоматической пропиской `x-tvg-url` в заголовке общего плейлиста `/playlist.m3u8`.
- API текущих и ближайших передач для каждого канала (`/api/v3/epg/programme/<channel>`).

### 8. Multi-DRM и шифрование потоков (Widevine, PlayReady, FairPlay, ClearKey, DASH CENC, HLS AES-128)
- **Входящий Multi-DRM по внешним парам `KID:KEY` / License URL**: расшифровка защищённых `.mpd` (MPEG-DASH CENC: `-cenc_decryption_key` на FFmpeg 6/7/8+ и `-decryption_key` на FFmpeg 4/5) и `.m3u8` / fMP4 / TS потоков в форматах **Widevine**, **PlayReady**, **FairPlay** (`CBCS` / `SAMPLE-AES`), **ClearKey** и **CENC**. Поддерживаются форматы ключей `32-hex`, UUID, `base64url`, списки `kid:key`, JWK JSON, EME JSON, автовыбор по `default_KID` / `#EXT-X-KEY` из манифеста, а также License/Key Server URL (`GET` и EME `POST`) с кэшированием на 600 сек. Для обычных (не-DRM) каналов сохраняется нативный Rust-движок **AstraG**.
- **Стабилизированный FFmpeg-пайплайн без зависаний и зацикливания сегментов**: атомарная запись сегментов (`delete_segments+temp_file+independent_segments`), корректный тайминг прокси `/mpegts` с отслеживанием порядкового номера сегмента `seg_XXXXXX.ts`, раздельные параметры reconnect для HLS/DASH и непрерывного MPEG-TS, очистка `/dev/shm/flustream` при рестарте.
- **Исходящий ClearKey DRM**: генерация 128-бит ключей (с сохранением в `/etc/flustream/drm/clearkey`), выдача JWK/EME-лицензий по `GET/POST /drm/clearkey/<kid>` и `POST /drm/clearkey`.
- **Нативный Rust HLS AES-128**: потоковое шифрование сегментов `.ts` (`AES-128-CBC` PKCS#7) на лету с автоматической инъекцией `#EXT-X-KEY` и выдачей ключа `/drm/hls_key/<stream>` (работает как с движком `AstraG`, так и с `FFmpeg`), плюс генерация `.keyinfo` файлов в `/etc/flustream/drm/hlsaes/`.
- **FFmpeg DRM (`FfmpegDrmIntegration`)**: автопроверка поддержки `-cenc_decryption_key` (`demuxer=dash`), проверка ключей `/api/v3/drm/resolve` и автоустановка верифицированной по SHA-256 сборки **FFmpeg 8.1.3 (BtbN GPL)**.

### 9. Карты и устройства захвата (`DVB / V4L2 / Blackmagic DeckLink`)
- Автоматическое сканирование интерфейсов `/dev/dvb/adapter*`, `/dev/video*` и плат `Blackmagic DeckLink` (`POST /api/v3/capture/scan`).
- Запуск и остановка захвата напрямую в поток StreamFlow Aria через веб-панель (`v4l2://`, `decklink://`, `dvb://`).

---

## Системные требования

| Компонент | Минимальные требования | Рекомендуемые требования (100+ каналов) |
| :--- | :--- | :--- |
| **Операционная система** | **Ubuntu 22.04 LTS** или **Ubuntu 24.04 LTS** (`x86_64` / `aarch64`) | **Ubuntu 22.04 LTS** / **Ubuntu 24.04 LTS** Server |
| **Процессор (CPU)** | 1–2 vCPU | 4+ ядер CPU |
| **Оперативная память (RAM)** | 512 МБ – 1 ГБ | 4+ ГБ RAM |
| **Дисковое пространство** | 5 ГБ SSD | 100+ ГБ NVMe SSD (при использовании архива DVR) |
| **Права доступа** | `root` или пользователь с `sudo` | `root` |

---

## Установка в Ubuntu 22.04 LTS и Ubuntu 24.04 LTS

Установочный скрипт `install.sh` полностью автономен: он распаковывает исходный код **StreamFlow Aria (Rust)**, при необходимости устанавливает компилятор `rustup/cargo`, собирает оптимизированный бинарный файл `/opt/flustream/streamflow-aria` (`--release`), сохраняет существующие конфигурации `/etc/flustream/streams.json` и `/etc/flustream/flustream.conf` и настраивает системную службу `systemd` (`flustream.service`).

### Способ 1. Быстрая установка в одну команду (Рекомендуется)

```bash
curl -fsSL https://raw.githubusercontent.com/udemika/StreamFlowAria/main/install.sh -o /root/install.sh && chmod +x /root/install.sh && sudo bash /root/install.sh
```

### Способ 2. Установка через Git

```bash
sudo apt-get update && sudo apt-get install -y git curl
git clone https://github.com/udemika/StreamFlowAria.git
cd StreamFlowAria
chmod +x install.sh
sudo ./install.sh
```

---

## Доступ к веб-панели после установки

- **URL панели управления:** `http://<IP-АДРЕС-ВАШЕГО-СЕРВЕРА>:8080`
- **Логин по умолчанию:** `admin`
- **Пароль по умолчанию:** `admin`

---

## Управление сервером и структура файлов в Ubuntu 22.04 / 24.04

```bash
sudo systemctl status flustream
sudo systemctl restart flustream
sudo systemctl stop flustream
sudo journalctl -u flustream -f
```

| Путь | Назначение |
| :--- | :--- |
| `/opt/flustream/streamflow-aria` | Единый скомпилированный Rust-сервер **StreamFlow Aria** со встроенным движком **Astrika/AstraG** и веб-интерфейсом |
| `/etc/flustream/streams.json` | Хранилище потоков, кластерных узлов и настроек (полная совместимость со старыми версиями) |
| `/etc/flustream/flustream.conf` | Текстовая конфигурация потоков и настроек (редактируется из веб-панели) |
| `/etc/flustream/drm/` | Хранилище ключей ClearKey (`clearkey/*.json`), HLS AES-128 (`.key`, `.keyinfo`) и `drm_state.json` |
| `/dev/shm/flustream/` | RAM-буфер для потоков в режиме `FFmpeg` (`tmpfs`) |
| `/var/lib/flustream/dvr/` | Дисковое хранилище архива передач (DVR) |
| `/var/lib/flustream/epg/` | Кэш и экспортированный XMLTV-гид (`epg.xmltv`) |
| `/etc/systemd/system/flustream.service` | Unit-файл службы `systemd` |
