<div align="center">

# agy-bridge

**Оставайся в Claude Desktop и Claude Code — просто переведи их на Google Antigravity (`agy`).**

*Anthropic снова забанил аккаунт? Не отказывайся от Claude Desktop и Claude Code — подключи их к локальному Rust-мосту на базе своего Google Antigravity CLI.*

[![CI](https://github.com/zxcloli666/agy-bridge/actions/workflows/ci.yml/badge.svg)](https://github.com/zxcloli666/agy-bridge/actions/workflows/ci.yml)
[![Build & Release](https://github.com/zxcloli666/agy-bridge/actions/workflows/release.yml/badge.svg)](https://github.com/zxcloli666/agy-bridge/actions/workflows/release.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/written%20in-100%25%20Rust-orange.svg)](Cargo.toml)
[![Docker](https://img.shields.io/badge/docker-ghcr.io-2496ED.svg)](https://github.com/zxcloli666/agy-bridge/pkgs/container/agy-bridge)

[**English**](README.md) · **Русский**

[Зачем это нужно](#зачем-это-нужно) · [Старт за 60 секунд](#старт-за-60-секунд) · [Claude Desktop](#настройка-claude-desktop-без-аккаунта-anthropic) · [Claude Code](#настройка-claude-code) · [API и деплой на сервер](API.md) · [Роутинг моделей](#свой-роутинг-моделей) · [FAQ](#частые-вопросы) · [Техническая дока](TECHNICAL.md)

</div>

---

## Зачем это нужно

Если ты хоть раз ловил **бан аккаунта Anthropic / Claude**, сценарий до боли знакомый:

1. Просыпаешься — *"Your account has been disabled"*.
2. Регаешь новый аккаунт, вяжешь новую карту, снова платишь — **через пару дней снова бан**.
3. Пытаешься пересесть на обычный веб-чат или другую IDE и через час понимаешь, что **слезть с Claude Desktop и Claude Code невозможно** — привык к интерфейсу, diff-просмотру, Rewind, Compact, сабагентам, Bash/Read/Edit тулзам, MCP и Extended Thinking.

При этом в **Google Antigravity (`agy`)** спокойно живут **Gemini 4** (`Neon`, `Carbon`, `Helium`, `Hydrogen`, `Orchestrator`) и модели **Claude** — без рандомных банов аккаунтов, с огромным контекстом и локальной авторизацией через CLI.

**`agy-bridge` связывает их за 60 секунд.**

```text
  Claude Desktop / Claude Code / Любой Anthropic-клиент
                         │
                         ▼  http://127.0.0.1:8080/v1/messages
               ┌───────────────────┐
               │    agy-bridge     │  100% локально · один Rust-бинарник
               └─────────┬─────────┘
                         │  живые персистентные сессии (не перезапуск CLI на каждый запрос)
                         ▼
               Google Antigravity (agy)
```

Никаких перекупов, сторонних серверов и утечек кода. Только твой компьютер, твой авторизованный `agy` и привычный Claude Desktop / Claude Code.

---

## Что реально работает

Большинство самописных прокси для Claude API разваливаются на первой же реальной задаче с инструментами. `agy-bridge` сделан как **надёжный инструмент на каждый день**:

| Возможность | Статус | Что это даёт |
| --- | --- | --- |
| **Claude Desktop и Claude Code** | Работает | Подключается через встроенный Gateway-режим и `ANTHROPIC_BASE_URL` |
| **Инструменты и MCP** | Работает | `Bash`, `Read`, `Edit`, `Write`, `ToolSearch`, сабагенты и параллельные вызовы тулз |
| **Живой поиск в интернете** | Работает | `WebSearch` и `WebFetch` работают через встроенный поиск Antigravity |
| **Extended Thinking и Effort** | Работает | Стримит рассуждения и уважает переключатель `Low / Medium / High / Max` в Claude Desktop |
| **Картинки и PDF** | Работает | Можно кидать скриншоты, схемы и PDF-документы прямо в чат |
| **Rewind и Compact** | Работает | Откат диалога и сжатие контекста без зависаний и отвалов |
| **Кэширование контекста (80–95%+)** | Работает | На каждом следующем шаге отправляет только новое сообщение, а не всю переписку заново |
| **Чистая история `agy`** | Работает | Бридж живёт в отдельной папке данных и не засоряет твой личный `agy /resume` |
| **100% локально на Rust** | Работает | Минимум памяти, мгновенный отклик, авто-восстановление при падении или обрыве |

> Нужны технические детали — архитектура ACP, loopback MCP-сервер, SQLite-кэширование префиксов, список всех эндпоинтов и тесты? Всё подробно описано в **[TECHNICAL.md](TECHNICAL.md)**.

---

## Старт за 60 секунд

### 1. Установи и войди в Google Antigravity CLI (`agy`)

```bash
curl -fsSL https://antigravity.google/cli/install.sh | bash
agy   # войди в свой Google-аккаунт один раз
```

### 2. Запусти `agy-bridge`

**Вариант A — готовый бинарник (macOS / Linux / Windows):**

Скачай свежий архив под свою ОС в [GitHub Releases](https://github.com/zxcloli666/agy-bridge/releases/latest), распакуй и запусти `agy-bridge` (или `agy-bridge.exe` на Windows).

Или собери из исходников:

```bash
git clone https://github.com/zxcloli666/agy-bridge.git
cd agy-bridge
cargo build --release
./target/release/agy-bridge
```

**Вариант B — Docker (`amd64` / `arm64`):**

```bash
git clone https://github.com/zxcloli666/agy-bridge.git
cd agy-bridge
docker compose up -d
```

Готово — твой локальный Anthropic-совместимый API уже слушает **`http://127.0.0.1:8080`**.

---

## Настройка Claude Desktop (без аккаунта Anthropic)

Запускай вкладки **Code** и **Cowork** в **Claude Desktop** (macOS 14+ и Windows 10/11) через встроенный режим **Gateway / Third-Party Inference** — аккаунт и подписка Claude не нужны вообще:

1. **Установи Claude Desktop и не входи в аккаунт**
   Скачай приложение с [claude.com/download](https://claude.com/download) и открой его. Остановись на экране входа — **не входи** и **не создавай** аккаунт Anthropic.
2. **Включи Developer Mode**
   - **macOS**: в верхнем меню выбери `Help` → `Troubleshooting` → `Enable Developer Mode`
   - **Windows**: нажми меню `☰` в левом верхнем углу экрана входа → `Help` → `Troubleshooting` → `Enable Developer Mode`

   Приложение перезапустится, и появится меню **Developer**.
3. **Открой Configure Third-Party Inference**
   Зайди в `Developer` → `Configure Third-Party Inference…`, в блоке **Connection** выбери **Gateway** и заполни поля точно так (**без `/v1` на конце**):

   ```text
   Inference provider:   Gateway
   Gateway base URL:     http://127.0.0.1:8080
   Gateway API key:      local-agy-bridge
   Credential kind:      Static API key
   Gateway auth scheme:  x-api-key   (Bearer тоже подходит)
   ```

   *(Если задал свой `AGY_BRIDGE_API_KEY` в `.env`, впиши его вместо `local-agy-bridge`.)*
4. **Оставь поле `Models` пустым**
   Claude Desktop сам запросит `http://127.0.0.1:8080/v1/models` и подтянет аккуратный список моделей (`Fable 5.2`, `Opus 5.5`, `Sonnet 5.5`, `Haiku 5.5`, `Gemini 4` и `Antigravity Orchestrator`).
5. **Примени настройки и перезапусти**
   Нажми **Apply Changes** → **Save & Restart**. На экране запуска выбери своего **inference-провайдера** (а не вход Anthropic), открой вкладку **Code**, выбери папку проекта и отправляй первый запрос.

<details>
<summary><strong>Если в Claude Desktop что-то пошло не так</strong></summary>

- **Показывается обычный экран входа без провайдера?** Полностью закрой приложение (`Cmd+Q` на macOS, Диспетчер задач на Windows) и открой снова.
- **`"Gateway was unreachable"`**: проверь, что `agy-bridge` запущен (`curl http://127.0.0.1:8080/health`), и что в `Gateway base URL` указано ровно `http://127.0.0.1:8080` (без `/v1`).
- **`"Error 403: Forbidden"`**: ты нажал обычный вход Anthropic — перезапусти приложение и выбери вариант своего Gateway-провайдера.
- **Важно**: Claude Desktop игнорирует `ANTHROPIC_BASE_URL` и `~/.claude/settings.json` — они работают только для консольного `claude`.
- **Логи Claude Desktop**: `~/Library/Logs/Claude-3p/main.log` (macOS) или `%LOCALAPPDATA%\Claude-3p\Logs\main.log` (Windows).

</details>

---

## Настройка Claude Code

Запуск консольного **Claude Code без аккаунта Anthropic**:

```bash
export ANTHROPIC_BASE_URL=http://127.0.0.1:8080
export ANTHROPIC_API_KEY=local-agy-bridge
claude
```

Чтобы не вводить каждый раз, добавь эти две строки `export` в `~/.zshrc` или `~/.bashrc`.

Точно так же подключаются **Anthropic TypeScript / Python SDK**, **Cursor**, **Cline**, **Roo Code** и любые клиенты с поддержкой `ANTHROPIC_BASE_URL`.

---

## Свой роутинг моделей

Хочешь, чтобы слоты **Fable / Opus / Sonnet / Haiku** в Claude Desktop сразу вели на твои любимые модели **Gemini 4**, а **Antigravity Orchestrator** остался отдельной моделью?

Скопируй `.env.example` в `.env` — `agy-bridge` подхватывает `.env` автоматически при запуске:

```env
# Carbon -> Fable, Neon -> Opus, Helium -> Sonnet, Hydrogen Low -> Haiku
# (Antigravity Orchestrator остаётся отдельной моделью в списке)
AGY_BRIDGE_MODEL_MAP={"fable":"gemini-4-carbon","opus":"gemini-4-neon","sonnet":"gemini-helium","haiku":"gemini-4-hydrogen-low"}
AGY_BRIDGE_DEFAULT_MODEL=gemini-helium-medium
```

| Модель в меню Claude | Куда реально уходит запрос | Поведение Effort |
| --- | --- | --- |
| **Fable 5.2** | `gemini-4-carbon` | Подстраивается под выбранный Effort / Thinking |
| **Opus 5.5** | `gemini-4-neon` | Подстраивается под выбранный Effort / Thinking |
| **Sonnet 5.5** | `gemini-helium` | Подстраивается под выбранный Effort / Thinking |
| **Haiku 5.5** | `gemini-4-hydrogen-low` | Всегда `low` для быстрых фоновых задач |
| **Antigravity Orchestrator** | `gemini-pro-orchestrator-neon` | Отдельная модель-оркестратор |

Нужны вообще все сырые варианты моделей и старые алиасы Claude в списке? Поставь `AGY_BRIDGE_ALL_MODELS=true` в `.env`. Все настройки смотри в [`.env.example`](.env.example).

---

## Частые вопросы

<details>
<summary><strong>Нужен ли аккаунт или API-ключ Anthropic?</strong></summary>

Нет. Все запросы выполняются локально через твой авторизованный Google Antigravity CLI (`agy`). Claude Desktop и Claude Code просто общаются с `http://127.0.0.1:8080` по стандартному Anthropic Messages API.

</details>

<details>
<summary><strong>Почему это ест в разы меньше токенов, чем обычные CLI-обёртки?</strong></summary>

Простые обёртки запускают новый процесс на каждый запрос и заново прогоняют всю историю чата на каждом ходе. `agy-bridge` держит живые сессии и локально отслеживает историю, отправляя **только новое сообщение** — в итоге получаешь 80–95%+ кэш-хита и быстрые ответы.

</details>

<details>
<summary><strong>Можно ли запускать модели Gemini 4 прямо в Claude Code и Claude Desktop?</strong></summary>

Да. `Gemini 4` (`Neon`, `Carbon`, `Helium`, `Hydrogen`) и `Antigravity Orchestrator` отображаются прямо в выборе моделей, плюс любые тиры Claude (`fable`, `opus`, `sonnet`, `haiku`) можно перенаправить на нужные модели Gemini через `AGY_BRIDGE_MODEL_MAP` в `.env`.

</details>

<details>
<summary><strong>Сессии из Claude Desktop не замусорят мой личный <code>agy /resume</code>?</strong></summary>

Нет. По умолчанию бридж работает в изолированной директории (`AGY_BRIDGE_APP_DATA_DIR=agy-bridge`), поэтому трафик из Claude Desktop / Claude Code вообще не смешивается с твоими личными сессиями в терминале.

</details>

<details>
<summary><strong>Мои промпты или код уходят на сторонние прокси-серверы?</strong></summary>

Никогда. `agy-bridge` работает на 100% локально на `127.0.0.1` и общается напрямую с бинарником `agy` на твоей машине.

</details>

---

## Документация и лицензия

- **Гайд по API и деплою в Docker на сервер (VPS / HTTPS / SDK / обработка 429)**: [API.md](API.md)
- **Архитектура, внутренности ACP, MCP-мост и тесты**: [TECHNICAL.md](TECHNICAL.md)
- **Справочник переменных окружения**: [.env.example](.env.example)
- **Лицензия**: [MIT](LICENSE)
