# 0016: Deployment from GitHub with a button

- Status: accepted
- Date: 2026-12-27

## Context

New versions have to get to a server. Building Rust there takes more memory than running the service. A restart
loses the data of sources without an archive, and after a migration the old program refuses to start.

## Decision

- A workflow that is started by hand builds `master` and sends the program to the server over SSH.
- It builds on a fixed version of Ubuntu that is not newer than the server: a program built on a newer system may
  not start on an older one.
- The build and the sending are separate jobs. The build runs code of all dependencies and has no access to the key.
- The key can only start one script, `deploy.sh`, which takes an archive from its input.
- The script copies the database first, and puts the old program back if the new one does not answer. After a
  migration it does not: a person decides whether to load the copy.
- Only the program is replaced. Settings of the broker, the containers and the script itself are not, only a change
  is reported.

## Alternatives

- A deployment after every merge: less work, but a restart for every small change, each with a hole in some data.
- A container image for `weatherd`: also needs a registry, while systemd already starts one file and restricts it.
- A program on the server that fetches new versions: no open SSH port, but one more thing to write and to watch.
- Opening port 22 only during a deployment: ties the workflow to one provider.

## Consequences

- Port 22 is open to everybody. Only login with a key is possible.
- Whoever gets the key can run any program as the service, with its password for the database, but not as root. For
  this, `deploy.sh` trusts neither the archive nor the answers of the database, and administrators run the commands of
  `weatherd` without the rights of root.
- A deployment needs free disk space for a copy of the database.
- A change of `docker-compose.yml`, `mosquitto.conf` and the like has to be copied by hand.
