---
name: rust-best-practices
description: >
  Idiomatic Rust guidelines (Apollo GraphQL Rust Best Practices Handbook) adapted to ventus-meteo.
  Use when writing, reviewing or refactoring Rust code: borrowing vs cloning, Option/Result handling,
  error types (thiserror/anyhow), performance and allocations, clippy and lints, tests, generics and
  dispatch, type-state, comments and rustdoc, Send/Sync and smart pointers.
license: MIT
metadata:
  upstream: https://github.com/apollographql/skills/tree/main/skills/rust-best-practices
  upstream-commit: 02e1fc572a830921a7109d34b566289d05117389
  upstream-version: "1.1.2"
---

# Поправки проекта ventus-meteo (читать первыми)

Ниже, после этого раздела, — оригинальный скилл Apollo без изменений (кроме frontmatter: убран
`allowed-tools`). При конфликте с ним побеждают CLAUDE.md проекта и этот раздел.

- **Линты** живут в `[workspace.lints]` корневого `Cargo.toml`. Не добавлять крейт-уровневые
  `#![deny(...)]`/`#![warn(...)]` (включая `missing_docs` из главы 8) без обсуждения с пользователем.
- **`unsafe_code = "deny"`, не `forbid`**: `unsafe` допустим только с бенчмарком рядом и
  комментарием `// SAFETY:`.
- **Подавление линтов** — локально и с причиной: `#[expect(clippy::lint, reason = "...")]`.
  Исключения из CLAUDE.md: `#[allow(clippy::expect_used)]` при инициализации в `main`;
  `unwrap`/`expect` внутри `#[test]` разрешены через `clippy.toml`; в интеграционных тестах с
  хелперами — `#![allow(clippy::expect_used)]` в начале файла.
- **Новые зависимости** (например, `insta` из главы 5.5) — только после согласования с пользователем.
  Версии — в `[workspace.dependencies]`, в крейтах `dep = { workspace = true }`.
- **Hot path processor'а — без аллокаций**: предвыделенные ring buffer'ы, без `clone()` больших
  структур. Это строже, чем «avoid early allocation» из глав 1 и 3. Оптимизации — только после замера
  (`criterion`, `dhat`/`heaptrack`), с цифрами до/после.
- **Async/tokio** (в справочнике не покрыт):
  - каналы только bounded, с явной политикой при переполнении (`try_send` + лог или backpressure);
  - не держать guard `std::sync::Mutex` через `.await`; блокирующую работу — в `spawn_blocking`;
  - без глобальных `Mutex`: состояние шардируется по локациям, задача владеет своим подмножеством.
- **Ошибки**: `thiserror` в библиотечных крейтах, `anyhow` только в `weatherd` (совпадает с главой 4).
- **Логи**: `tracing` со структурированными полями (`location`, `provider`), не `println!`.

# Rust Best Practices

Apply these guidelines when writing or reviewing Rust code. Based on Apollo GraphQL's [Rust Best Practices Handbook](https://github.com/apollographql/rust-best-practices).

## Best Practices Reference

Before reviewing, familiarize yourself with Apollo's Rust best practices. Read ALL relevant chapters in the same turn in parallel. Reference these files when providing feedback:

- [Chapter 1 - Coding Styles and Idioms](references/chapter_01.md): Borrowing vs cloning, Copy trait, Option/Result handling, iterators, comments, when to extract a function (duplication vs. wrong abstraction)
- [Chapter 2 - Clippy and Linting](references/chapter_02.md): Clippy configuration, important lints, workspace lint setup
- [Chapter 3 - Performance Mindset](references/chapter_03.md): Profiling, avoiding redundant clones, stack vs heap, zero-cost abstractions
- [Chapter 4 - Error Handling](references/chapter_04.md): Result vs panic, thiserror vs anyhow, error hierarchies
- [Chapter 5 - Automated Testing](references/chapter_05.md): Test naming, one assertion per test, snapshot testing
- [Chapter 6 - Generics and Dispatch](references/chapter_06.md): Static vs dynamic dispatch, trait objects
- [Chapter 7 - Type State Pattern](references/chapter_07.md): Compile-time state safety, when to use it
- [Chapter 8 - Comments vs Documentation](references/chapter_08.md): When to comment, doc comments, rustdoc
- [Chapter 9 - Understanding Pointers](references/chapter_09.md): Thread safety, Send/Sync, pointer types

## Quick Reference

### Borrowing & Ownership
- Prefer `&T` over `.clone()` unless ownership transfer is required
- Use `&str` over `String`, `&[T]` over `Vec<T>` in function parameters
- Small `Copy` types (≤24 bytes) can be passed by value
- Use `Cow<'_, T>` when ownership is ambiguous

### Error Handling
- Return `Result<T, E>` for fallible operations; avoid `panic!` in production
- Never use `unwrap()`/`expect()` outside tests
- Use `thiserror` for library errors, `anyhow` for binaries only
- Prefer `?` operator over match chains for error propagation

### Performance
- Always benchmark with `--release` flag
- Run `cargo clippy -- -D clippy::perf` for performance hints
- Avoid cloning in loops; use `.iter()` instead of `.into_iter()` for Copy types
- Prefer iterators over manual loops; avoid intermediate `.collect()` calls

### Linting
Run regularly: `cargo clippy --all-targets --all-features --locked -- -D warnings`

Key lints to watch:
- `redundant_clone` - unnecessary cloning
- `large_enum_variant` - oversized variants (consider boxing)
- `needless_collect` - premature collection

Use `#[expect(clippy::lint)]` over `#[allow(...)]` with justification comment.

### Testing
- Name tests descriptively: `process_should_return_error_when_input_empty()`
- One assertion per test when possible
- Use doc tests (`///`) for public API examples
- Consider `cargo insta` for snapshot testing generated output

### Generics & Dispatch
- Prefer generics (static dispatch) for performance-critical code
- Use `dyn Trait` only when heterogeneous collections are needed
- Box at API boundaries, not internally

### Type State Pattern
Encode valid states in the type system to catch invalid operations at compile time:
```rust
struct Connection<State> { /* ... */ _state: PhantomData<State> }
struct Disconnected;
struct Connected;

impl Connection<Connected> {
    fn send(&self, data: &[u8]) { /* only connected can send */ }
}
```

### Documentation
- `//` comments explain *why* (safety, workarounds, design rationale)
- `///` doc comments explain *what* and *how* for public APIs
- Every `TODO` needs a linked issue: `// TODO(#42): ...`
- Enable `#![deny(missing_docs)]` for libraries
