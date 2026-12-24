<div align="center">

# fetchd

**Универсальный движок загрузок**

[English](README.md) · **Русский**

[![Version](https://img.shields.io/badge/version-0.1.1-blue?style=flat-square)](https://github.com/dmitriy1ebedev/fetchd/releases)
[![CI](https://img.shields.io/badge/CI-GitHub%20Actions-2088FF?logo=githubactions&logoColor=white&style=flat-square)](https://github.com/dmitriy1ebedev/fetchd/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue?style=flat-square)](LICENSE)
[![Rust](https://img.shields.io/badge/Rust-stable-orange?logo=rust&style=flat-square)](Cargo.toml)
[![macOS](https://img.shields.io/badge/macOS-ARM64-black?logo=apple&style=flat-square)](ROADMAP.md)

</div>

Нативный движок загрузок на Rust для ИИ-агентов, автоматизации и командной строки. HTTP/HTTPS — универсальный транспорт; Hugging Face и GitHub — дополнительные адаптеры источников.

## Возможности

- Постоянная очередь SQLite, ограниченный пул workers, leases и повторные попытки с задержкой.
- Параллельные Range-загрузки подходящих файлов с известным размером и SHA256.
- Пауза, возобновление, отмена, прогресс и аварийное восстановление.
- Локальный REST API с авторизацией, CLI и терминальный интерфейс.
- Адаптивное планирование с учётом ресурсов системы.
- Метаданные Hugging Face и GitHub, пакетные манифесты.

## Почему Rust?

| Критерий | Python (CPython) | Go | Rust |
| --- | --- | --- | --- |
| Управление памятью | Подсчёт ссылок + циклический GC | Трассирующий GC | Ownership / RAII |
| Паузы GC | Возможны | Возможны | Нет трассирующего GC |
| Конкурентность | asyncio / потоки | Goroutines | Async / потоки |
| Безопасность памяти | Управляемая среда | Управляемая среда | Гарантии safe Rust |
| Нативный ARM64 | Нативный интерпретатор | Да | Да |
| Самостоятельный бинарник | Требует упаковки runtime | Да | Да |
| Контроль аллокаций | Ограниченный | Частичный | Детальный |
| Трудоёмкость разработки | Часто низкая | Часто низкая | Зависит от сложности |
| Освобождение ресурсов | Зависит от ссылок / GC | Зависит от GC | Определяется владением |

Rust выбран ради предсказуемого времени жизни ресурсов, явного контроля буферов и конкурентности, а также нативного daemon без сборщика мусора. Go и Python остаются подходящими альтернативами; сам язык не определяет пропускную способность загрузок.

**Измерение на macOS ARM64:** fetchd 0.1.1, RSS daemon в простое около 8,7 МиБ, моментальное показание CPU 0,0%, размер бинарника около 7,6 МиБ. Это единичное измерение, а не пиковое потребление памяти или сравнительный бенчмарк. Первое контролируемое сравнение приведено ниже.

### Измеренная производительность — macOS ARM64

Mac Studio M5 Max, случайный файл 1 ГиБ, локальный HTTP, запись файла и проверка SHA256, три запуска каждой реализации (медиана).

| Метрика | Python (эталон) | Прежний Go CLI | Rust fetchd 0.1.1 |
| --- | ---: | ---: | ---: |
| Скорость (МиБ/с) | 1883 | 1048 | 2499 |
| Время (с) | 0,544 | 0,977 | 0,410 |
| Пиковый RSS (МиБ) | 22,13 | 9,27 | 9,73 |
| Время CPU (с) | 0,50 | 0,92 | 0,58 |

Rust показал скорость в 1,33 раза выше Python и в 2,38 раза выше Go. Go потреблял немного меньше пиковой RAM, Python — меньше CPU. Это сравнение конкретных реализаций через loopback с кешированием ОС, а не физической сети или устойчивой скорости SSD. Паузы GC и влияние на параллельный инференс не измерялись. [Исходные результаты и скрипт](benchmarks/macos-arm64/).

## Быстрый старт

Сборка из исходников с актуальным стабильным Rust:

```sh
git clone https://github.com/dmitriy1ebedev/fetchd.git
cd fetchd
cargo build --locked --release --bins
./target/release/fetch --help
./target/release/fetchd --help
```

Загрузка файла (замените URL примера):

```sh
./target/release/fetch get --url https://example.org/file --out ./file
```

Укажите --sha256 и --size при наличии доверенных метаданных.

## Daemon и API

```sh
umask 077
mkdir -p "$HOME/.fetchd/state" "$HOME/.fetchd/downloads"
openssl rand -hex 32 > "$HOME/.fetchd/token"
FETCHD_NETWORK_MODE=trusted-agent ./target/release/fetchd --experimental \
  --state-dir "$HOME/.fetchd/state" --root "$HOME/.fetchd/downloads" \
  --token-file "$HOME/.fetchd/token"
```

В другом терминале:

```sh
./target/release/fetchctl --token-file "$HOME/.fetchd/token" status
./target/release/fetch-tui --token-file "$HOME/.fetchd/token"
```

Режим trusted-agent разрешает доступ к LAN. Используйте только с доверенными локальными клиентами; API не предназначен для изоляции недоверенных пользователей.

## Компоненты

| Компонент | Назначение |
|---|---|
| fetch | Загрузчик и адаптеры |
| fetchd | Daemon очереди и планировщика |
| fetchctl | Клиент API |
| fetch-tui | Терминальный интерфейс |
| fetch-api | Отдельный API |
| fetchd_core | Библиотека Rust |

## Совместимость и проверка

Первая платформа — macOS ARM64. Приёмка на Mac Studio: 99 Rust-тестов, 14 транспортных проверок, 8 проверок границы публикации, сохранение очереди после перезапуска launchd. Старые Apple Silicon и macOS 13 отдельно не проверены. Linux запланирован. Daemon пока требует --experimental; приватные ресурсы провайдеров и физическое отключение питания не проверены полностью.

## Разработка

```sh
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --all-targets
```

## Документация

[API](docs/API.md) · [Daemon](docs/DAEMON.md) · [Архитектура](docs/ARCHITECTURE.md) · [Roadmap](ROADMAP.md) · [Changelog](CHANGELOG.md) · [Безопасность](SECURITY.md)

## Лицензия

[Apache License 2.0](LICENSE).
