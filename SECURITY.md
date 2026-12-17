# Security Policy

## Supported versions

Only the latest released version of snowflakekit receives fixes.

## Reporting a vulnerability

Please do **not** open a public issue for security problems.

Report it privately through GitHub's
[security advisory form](https://github.com/Iamsdt/snowflakekit/security/advisories/new).
Include a description of the issue, the affected version, and steps to
reproduce it. You should get a reply within a week.

## Trust model

snowflakekit trusts its worker-ID backend. Whoever can write to the lease
namespace (the SQL table, the Redis keys, the ZooKeeper znodes or the etcd
prefix) can delete or overwrite slots, which gives two holders the same worker
ID and so duplicate IDs, or raise a stored last timestamp. Make the backend
writable only by the services that generate IDs, keep it separate from
application data, and use TLS when it is not on a private link. The default
owner token stored in the backend is `<hostname>:<pid>:<uuid4>`; set `owner=`
if hosts and process IDs must not be readable from it. Per-backend minimal
permissions (SQL grants, Redis ACL, ZooKeeper `acl=`, etcd roles) are listed
in [docs/worker-ids.md](docs/worker-ids.md#trust-model).

Provider clients that you pass in (Redis, etcd, ZooKeeper) need timeouts below
the lease TTL; see "Timeouts for ready-made clients" in the same file.
