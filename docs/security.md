# Security

Railyard runs on one machine, for one person. This page says what is protected, how, and what would have to change before anybody
else may reach it.

## Passwords

- **None is in the repository**, also not in its history. `just init` creates `.env` with random ones. Git ignores the file, and no
  image contains it.
- `gitleaks` looks for secrets before every commit and in CI. [Trivy](adr/0019-supply-chain.md) looks at the finished images
  every night.
- Airflow masks the passwords of its connections in logs. Job containers get theirs through the *private* environment
  of the operator, which does not show up in the UI. A job gets the password of a source system only if it names that source.
- Every system has its own password, and every partner its own account. Grafana and the sentinel have accounts that can only read.

**To change a password:** databases keep the one they were created with. Change it there first (`ALTER ROLE … PASSWORD …`), then in
`.env`, then `just up`. The password of Grafana's reader changes by itself, because a migration sets it.

## What comes from outside

Everything that partners send is treated as if somebody wanted to harm us:

| Danger | What prevents it |
|---|---|
| XML that reads our files or calls other servers | External references are switched off in the parser and in the schema check, and tested |
| Files that never end, to fill the memory | Limits for the length of a line and of a value. Files are read as a stream |
| Half a file that looks complete | An agreement with each partner, and a comparison of the size after the transfer |
| A record or message that stops everything | It is set aside, and the others go on. Also a message without any content |
| Text that becomes a command | SQL gets values as parameters and names as quoted identifiers. Mails escape every cell |
| A server that only pretends to be the partner's | SFTP servers have to prove who they are with a known key. FTP cannot do that, see below |

## Containers

- Every port listens on 127.0.0.1 only.
- No program can get more rights than it was started with (`no-new-privileges`). Our own images, all job containers and most of the
  others run without any Linux capability. Databases, the FTP and the SFTP server need some to become their own users.
- Networks are separate: jobs cannot reach Airflow or its database, only the lake, the warehouse and the two sources that they
  read. Only the scheduler, and the chaos tests, can reach Docker, through a proxy that lets only containers and images through.
- The programs in our images belong to root and cannot be changed from inside, neither can the DAGs. The Airflow image comes with
  `sudo`, which nobody needs there, so we remove it.
- Images are pinned by digest, GitHub actions and pre-commit hooks by commit, and the jars that we add to Spark by checksum.

## What is not protected

This is fine on your own machine. It is **not** fine anywhere else:

| | Before others may reach it |
|---|---|
| Whoever controls the scheduler controls the machine: the proxy lets it create containers, and a container can be given any right ([ADR-0002](adr/0002-containers-through-socket-proxy.md)) | `KubernetesPodOperator` with a namespace of its own |
| Nothing is encrypted between the containers: databases, S3, Kafka, HTTP | TLS everywhere, SASL for Kafka |
| FTP sends passwords in clear text. The simulated partners insist on it, as real ones do | FTPS or SFTP, or a private line |
| Airflow's simple login has two users and keeps their passwords in a file | An identity provider (OIDC) |
| Secrets are in `.env` and in the environment of containers | A secrets backend for Airflow. No code changes, because everything asks for connections by name |
| The simulator, WireMock, Mailpit, Marquez and Prometheus have no login | Do not deploy them, or put them behind one |

## Something has leaked

1. `just down`. Remove the value from `.env`, and `just init` creates a new one. For databases, see above.
2. If it was pushed: a public repository has to be treated as copied, even if you rewrite its history. Change the password first,
   everything else later.
