# media-manager

Вбудовуване сховище файлів на Rust.
Зберігає файли будь-якого типу, завантажує їх із джерел і віддає ще до кінця завантаження.
Крейт не є окремим додатком: користувачі, права та HTTP-сервер належать додатку, у який його вбудовано.

Задум і причини рішень описано в [docs/design.md](docs/design.md).

## Можливості

- **Читання під час завантаження.** Перемотка вперед одразу переводить завантаження на потрібне місце.
- **Одне завантаження на файл**, скільки б не було читачів; докачування після обриву, повтори, ліміт одночасних.
- **Власні джерела** через трейт `Source`; готове джерело для URL закриває доступ до внутрішньої мережі.
- **Upload, генерація та живий запис**, який можна дивитися, поки він триває.
- **Гнучке автоочищення**: фільтри, ліміти, строки, порядок видалення, власні критерії додатка.
- **Захист файлів**: `locked` не дає видалити файл узагалі, `sole_copy` зачіпають лише правила, які прямо це дозволяють.
- **Стійкість до збоїв**: перервані завантаження, записи й видалення доводяться до ладу під час відкриття.
- **HTTP Range** і тимчасові підписані посилання для браузера.

## Features

| Feature | Що вмикає |
|---|---|
| (без features) | типи та правила очищення; збирається для wasm |
| `sqlite`, `postgres`, `mysql` | сховище з обліком у цій базі |
| `source-http` | завантаження за URL |
| `http` | відповіді з Range і тимчасові посилання |

## Приклад

```rust
let db = connect_sqlite("data/index.db").await?;
let store = Store::builder("data/store", db)
    .source("http", HttpSource::new(HttpConfig::default())?)
    .cleanup(policy)
    .auto_resume(true)
    .build()
    .await?;

let book = store.fetch(Origin::new("http", url), FileAttrs::default()).await?;
let mut reader = store.read(book.id, 1_000_000..).await?;
while let Some(bytes) = reader.next().await? {
    // байти приходять у міру завантаження
}
store.set_consumed(book.id, true).await?;
```

Правило «аудіо не більше 10 ГБ, першими видаляти давно не вживані»:

```rust
Rule {
    name: "audio".into(),
    select: Filter::Category(Category::Audio),
    copies: Copies::Replaceable,
    trigger: Trigger::TotalBytes(10 << 30),
    order: vec![OrderBy::LeastRecentlyUsed],
    guard: Guard::default(),
}
```

Відтворення в браузері під час завантаження:

```sh
cargo run --example audiobook --features sqlite,source-http,http -- <URL>
```

## Умови використання

- Одне сховище займає одну теку й одну базу (на спільному сервері PostgreSQL окрему схему).
- `Store::build` викликається всередині tokio.
- Перед завершенням програми варто викликати `Store::close`, щоб зберегти останні завантажені байти.

## Перевірка

```sh
cargo test --all-features
cargo clippy --all-targets --all-features -- -D warnings
cargo check --target wasm32-unknown-unknown
```

Тести PostgreSQL і MySQL запускаються, якщо `TEST_POSTGRES_URL` і `TEST_MYSQL_URL` вказують на порожні бази.
Без них ці тести нічого не перевіряють.
