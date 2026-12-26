# Contributing

Bug reports, corrections of the documentation, new sources and code are welcome.

## Report a problem

Open an issue. Say what you did, what you expected and what happened. For a wrong value add the station id,
the metric and the time; for a failure, the lines of the log around it, without passwords and keys.

**Report a security problem privately**, not in an issue: on GitHub, *Security* → *Report a vulnerability*.

## Before you write code

- **Small corrections**: open a pull request right away.
- **A new source**: read [Add a data source](docs/develop/add-a-source.md). The licence comes first: without
  clear terms the source can only be off by default.
- **Open an issue first** if you want to change the database structure, REST answers, MQTT messages or one of
  the [decisions](docs/decisions/README.md), or add a crate or a heavy dependency. This saves you work if the
  answer is no.

What is planned is in the [roadmap](docs/roadmap.md). For the terms of some sources we have to ask weather
services: help is especially welcome from people who speak their language.

## Make a change

1. [Set up for development](docs/develop/set-up.md), and read the page about the part you change. The list is
   at the top of [CLAUDE.md](CLAUDE.md), which has the short rules for people and AI agents alike.
2. Make one change per pull request. Add a test that fails without it.
3. Update `docs/` in the same pull request if the behaviour, the settings or the sources change.
4. Run the [checks](docs/develop/set-up.md#checks). GitHub runs them too, and also checks the links in the
   documentation and that no existing migration was changed.
5. In the pull request say what changes for users, why, and what you could not test.

Code, comments, documentation, commit messages and pull requests are in English.

You may use AI tools. You are responsible for the result: read it, test it, and be able to explain it.

## Licence

What you contribute is under the [MIT](LICENSE-MIT) and [Apache 2.0](LICENSE-APACHE) licences, like the rest
of the project. Contribute only what you have the right to give. For files from others, such as tables or
saved answers of a source, say where they come from and under which terms.
