# 10, Users

Built on 2026-11-02. Recorded on 2026-12-04 from
`plans/completed/01-high-availability.md`, section "Users". The tests
are in that plan's section "Tests", and their results were not recorded.

## Users

`spec.users` declares ACL users beside the default user:

```yaml
spec:
  users:
    - name: app
      password: {secret: app-user, key: password}
      rules: "~app:* &app:* +@all -@dangerous"
```

`name` is a word of letters, digits, `.`, `_`, and `-`, and is not
`default`. `rules` is a string of ACL rules as `ACL SETUSER` and
`ACL LIST` write them, separated by spaces, with a selector in
parentheses kept whole. The CRD refuses a rule that sets or clears a
password (`>`, `<`, `#`, `!`, `nopass`, `resetpass`) and `on`, `off`,
and `reset`, because the operator sets those itself. A rule the CRD
cannot check, such as an unknown command, fails when the server reads
it.

The default user keeps working as before: every command, its password
in `<name>-app`, and every client that uses that Secret unchanged.

### How the users reach each server

ACL users are not replicated: each server keeps its own. Every instance
manager therefore sets the users on its own server, on replicas too,
so a replica that a failover promotes already has them. On each step
it reads each user's Secret through the API server and runs

    ACL SETUSER <name> reset on #<sha256 of the password> <rules...>

for each user whose password or rules differ from what it last set,
and `ACL DELUSER` for each user it set that the spec no longer names.
The command replaces the whole user in one step, so a client never
sees a half-changed user. A user that a person made with `ACL SETUSER`
by hand is left alone. The manager remembers what it set for as long
as the server runs, and a server that restarts starts with a new
manager, which sets every user again before the server takes a client.

`ACL LOAD` from a file the manager writes was the other way. It
replaces every user at once, the default user included, so the file
would have to hold the default user's password and any user a person
made by hand, and one rule the server refuses blocks every other
user's change. `ACL SETUSER` changes one user, and a bad rule fails
only that user.

A change applies within a step of the manager's next read, with no
restart and no roll: the users are not part of the pod template. The
manager reads the Secrets on every step, so changing a password in its
Secret takes effect the same way. Connections that already
authenticated keep their session, and new connections need the new
password. A Secret or key that is missing, an empty password, or a
rule the server refuses leaves that user as the manager last set it,
or absent, and the manager logs the reason once until it changes.

The instance managers' Role grants `get` on each user's Secret by
name, as it does for an object store's credentials.

### The operator's own connections

The instance manager, replication, the exporter, and backups keep
using the default user. They run these commands:

| Who | Commands |
|---|---|
| instance manager | `AUTH`, `INFO`, `REPLICAOF`, `CONFIG SET` (`masterauth`, `min-replicas-to-write`, `appendonly`, `port`, `tls-replication`, and the certificate files), `CLIENT PAUSE`, `CLIENT UNPAUSE`, `CLIENT KILL`, `MULTI`, `EXEC`, `DISCARD`, `FAILOVER`, `SHUTDOWN`, `ACL SETUSER`, `ACL DELUSER` |
| backups | `INFO`, `BGSAVE` |
| replication (`masterauth`) | `PSYNC`, `REPLCONF`, `PING` |
| redis_exporter | `INFO`, `CONFIG GET`, `CLIENT LIST`, `SLOWLOG`, `LATENCY`, `SELECT`, `SCAN`, `TYPE`, the length and value reads of `-check-single-keys`, and `EVAL` for its scripts |

A dedicated user with exactly those commands would not narrow what a
compromised pod can do. The manager writes `requirepass`, so every pod
holds the default user's password already. Most of these commands are
`@admin` or `@dangerous` anyway. And during the roll that would bring
the dedicated user in, a replica on the new revision would
authenticate as a user that the primary on the old revision does not
have, and its link would stay down.

### No connection Secret for each user

The operator makes no Secret for each user. It would have to copy a
password it does not own into a Secret of its own and keep the copy
current, which takes a watch on Secrets and write access to them. A
client reads its password from the user's own Secret, and the host and
port from `<name>-app`:
`redis://app:<password>@<name>-rw.<namespace>.svc:6379`.
