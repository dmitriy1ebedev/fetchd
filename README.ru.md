<div align="center">

# fetchd

**Универсальный движок загрузок**

[English](README.md) · **Русский**

[![Version](https://img.shields.io/badge/version-0.1.0-blue?style=flat-square)](https://github.com/dmitriy1ebedev/fetchd/releases)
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
