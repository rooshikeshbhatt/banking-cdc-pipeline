# Journey: building the banking CDC pipeline on my Mac

![From a plan to a working pipeline](docs/images/journey-banner.png)

The [README](README.md) explains what this project is and how to run it. This file is the story behind it: how I started, what the plan was, what broke, how I fixed each thing, where I changed the plan and why, and how running out of Snowflake credits turned into a one-command fix.

I wrote it for two kinds of readers: anyone building the same pipeline who hits the same walls, and anyone who wants to see how I work through problems.

![Architecture of the banking CDC pipeline](docs/images/architecture.png)

---

## Contents

1. [Where I started](#where-i-started)
2. [Timeline](#timeline)
3. [Part 1: Getting the stack to start on Apple silicon](#part-1-getting-the-stack-to-start-on-apple-silicon)
4. [Part 2: Getting data to flow end to end](#part-2-getting-data-to-flow-end-to-end)
5. [Part 3: Running out of Snowflake credits](#part-3-running-out-of-snowflake-credits)
6. [Part 4: Letting Airflow run dbt](#part-4-letting-airflow-run-dbt)
7. [Part 5: GitHub, CI and CD](#part-5-github-ci-and-cd)
8. [Part 6: Power BI, and why I built a Streamlit dashboard](#part-6-power-bi-and-why-i-built-a-streamlit-dashboard)
9. [Part 7: The numbers that didn't add up](#part-7-the-numbers-that-didnt-add-up)
10. [Part 8: Turning the Snowflake problem into one command](#part-8-turning-the-snowflake-problem-into-one-command)
11. [Part 9: Writing it all down](#part-9-writing-it-all-down)
12. [Every change I made to the plan](#every-change-i-made-to-the-plan)
13. [What I'd tell someone starting this today](#what-id-tell-someone-starting-this-today)

---

## Where I started

### The plan

I didn't design this architecture from scratch. I followed a **plan**: a step-by-step build of this exact pipeline (Postgres → Debezium → Kafka → MinIO → Airflow → Snowflake → dbt → CI/CD → Power BI), with the code for each step. The plan was written for **Windows**: PowerShell commands, `venv\Scripts\activate`, Power BI Desktop, and Docker images picked on an Intel/AMD machine.

I'd already set this project up once before, on Ubuntu 24.04, so I knew the shape of it. This time I wanted it running properly on my own laptop and published on GitHub.

### My rule for following it

I set myself one rule before starting:

> **Follow the plan step by step. Only change something when it breaks or behaves differently on my Mac, and when it does, fix the real cause instead of patching around it. Keep a written list of every change.**

That rule shaped the whole project. It's why the final repo differs from the plan in a small number of specific places (13, listed [at the end](#every-change-i-made-to-the-plan)), each with a reason, and not in dozens of random ones.

### My machine

| | |
|---|---|
| Laptop | MacBook Air, Apple M5 (arm64), 10-core CPU, 10-core GPU, 32 GB RAM, 512 GB SSD |
| OS / shell | macOS Tahoe, zsh |
| Python | uv (from Homebrew) managing Python 3.12, with one `.venv` inside the project. I never use Apple's built-in Python 3.9 and never `pip install` outside a venv |
| Docker | Docker Desktop, already installed for another project (a local SearXNG instance), about 7.5 GB of memory given to it |
| Git | Apple's Git, GitHub over SSH |
| Tools | VS Code, DBeaver Community (to look inside Postgres), Snowsight (Snowflake's web UI) |

### Translating Windows to Mac

Most steps only needed small translations. I kept a cheat sheet and used it the whole way through:

| The plan (Windows) | What I ran (Mac) |
|---|---|
| `python -m venv venv` | `uv venv --python 3.12` |
| `venv\Scripts\activate` | `source .venv/bin/activate` |
| `pip install -r requirements.txt` | `uv pip install -r requirements.txt` |
| `ni file -ItemType file` / `mkdir a, b, c` | `touch file` / `mkdir -p a b c` |
| `Get-Content schema.sql \| docker exec -i ...` | `docker compose exec -T postgres psql -U postgres -d banking < postgres/schema.sql` |
| `C:\Users\<you>\.dbt\profiles.yml` | `~/.dbt/profiles.yml` |
| PowerShell `curl` | `curl -s URL \| python -m json.tool` |
| Ctrl+Enter in DBeaver / Snowsight | Cmd+Enter |
| Power BI Desktop | Power BI web (Desktop is Windows-only) |

Every `docker`, `docker compose`, `dbt`, `airflow` and `git` command was the same on both.

---

## Timeline

```mermaid
timeline
    title Building the pipeline, Nov to Dec 2026
    4 Nov : Mac set up
          : uv + Python 3.12
    6 Nov : 9 containers running on Apple silicon
          : First data reaches Snowflake
    6-11 Nov : dbt staging, snapshots, marts
             : SCD2 test passes
    11 Nov : First trial out of credits
    14-17 Nov : New trial, moved by hand
              : Clean-slate re-run
    1 Dec : Airflow runs dbt
          : Task-order bug fixed
    2 Dec : GitHub, CI and CD
          : Power BI + Streamlit
          : Ops scripts, 17 of 17 checks
    3 Dec : README + journey
```

| Date (2026) | What happened |
|---|---|
| 4 Nov | Set up the Mac side: uv + Python 3.12, project venv, notes file for every change |
| 6 Nov | Got all the containers running on Apple silicon (4 fixes), data flowing from Postgres all the way to Snowflake, dbt project created |
| 6–11 Nov | dbt staging, snapshots and marts; tested SCD Type 2 with a real update |
| 11 Nov | **First Snowflake trial ran out of credits.** Paused everything cleanly |
| 14–15 Nov | New Snowflake trial; moved the pipeline over by hand |
| 17 Nov | Reset everything to zero and re-ran the whole pipeline, checking counts at every stage |
| 30 Nov | Back where I'd stopped, on the new account |
| 1 Dec | Airflow running dbt; fixed a stale Docker mount and a task-order bug in the plan's DAG |
| 2 Dec | GitHub repo, CI and CD, Power BI, my own Streamlit dashboard and ops scripts. Health check: 17 of 17 |
| 3 Dec | README, screenshots and this file |

---

## Part 1: Getting the stack to start on Apple silicon

The plan's `docker-compose.yml` starts nine services. On my Mac, `docker compose up` failed before anything ran, and fixing that took four changes. The diagram marks every service I changed, including the Kafka fix from Part 2.

```mermaid
flowchart LR
    subgraph compose["docker-compose.yml"]
        direction LR
        pg[("postgres")] --> connect["connect<br/>debezium/connect:2.7.3.Final<br/>fix 2"]
        connect --> kafka["kafka<br/>advertises localhost:29092<br/>fix 5"]
        zk["zookeeper"] --- kafka
        minio["minio<br/>pgsty/silo<br/>fix 1"]
        apg[("airflow-postgres")] --> init["airflow-init<br/>new: runs once<br/>fix 3"]
        init --> web["airflow-webserver"]
        init --> sched["airflow-scheduler"]
    end
    img["Airflow image<br/>dbt in its own venv<br/>fix 4"] -.-> init
    img -.-> web
    img -.-> sched
    classDef changed fill:#fff1e8,stroke:#f47230,stroke-width:2px,color:#191919
    classDef same fill:#eef5fd,stroke:#257de0,color:#191919
    class connect,kafka,minio,init,img changed
    class pg,zk,apg,web,sched same
```

### 1. MinIO's image was gone

- **The plan:** `image: minio/minio`
- **What happened:** `docker compose up` stopped with `pull access denied for minio/minio`.
- **Why:** MinIO's official image had been taken off Docker Hub (in September 2026). This wasn't a Mac problem. It would fail anywhere now.
- **Fix:** I switched to `pgsty/silo:latest`, a community build of MinIO. It takes the same command, the same `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` settings, the same ports (9000 API, 9001 console), and has an arm64 build. Nothing else in the project had to change, because everything talks to it through the S3 API.

### 2. Debezium had no Apple silicon image

- **The plan:** `image: debezium/connect:2.2`
- **What happened:** Docker couldn't pull it for my Mac's architecture.
- **Why:** Debezium 2.2 was only published for amd64 (Intel/AMD). My Mac is arm64.
- **Fix:** `debezium/connect:2.7.3.Final`, which has an arm64 build. The connector config the project sends to it didn't need a single change.

### 3. Airflow's database was never set up

- **The plan:** the compose file starts `airflow-webserver` and `airflow-scheduler` straight away.
- **What happened:** on my fresh machine, Airflow couldn't start properly. Its metadata tables didn't exist, and there was no login for the web UI.
- **Why:** nothing in the compose file ever initialised Airflow's database or created a user. On a machine where that had been done once before, the database volume already had everything in it. Mine was empty. So this wasn't a Mac issue, just a fresh-machine issue.
- **Fix:** I added a one-shot `airflow-init` service. It runs Airflow's database migration and creates the `admin` / `admin` user, then exits with code 0. The webserver and scheduler wait for it to finish (`condition: service_completed_successfully`). Seeing `airflow-init  Exited (0)` in `docker compose ps -a` is expected.

### 4. Installing dbt quietly changed Airflow's own packages

This one didn't throw an error, which is exactly why it was worth catching.

- **The plan:** the Airflow Dockerfile runs an unpinned `pip install dbt-core dbt-snowflake` straight into Airflow's Python.
- **What I found:** the `apache/airflow:2.9.3` image actually runs Python 3.12, and that unpinned install **upgraded about a dozen of Airflow's own dependencies**. For example, `snowflake-connector-python` went from 3.11 to 5.2, and `protobuf` from 4 to 6. Airflow pins those for a reason. Breakage like that shows up later, in odd places.
- **Fix:** dbt gets its own virtual environment inside the image, and a link puts the `dbt` command on Airflow's `PATH`:
  ```dockerfile
  FROM apache/airflow:2.9.3
  USER airflow
  RUN python -m venv /home/airflow/dbt_venv \
   && /home/airflow/dbt_venv/bin/pip install --no-cache-dir dbt-core==1.12.6 dbt-snowflake==1.12.5 \
   && ln -s /home/airflow/dbt_venv/bin/dbt /home/airflow/.local/bin/dbt
  ```
  I pinned the same dbt versions I use on my laptop, so dbt behaves the same in both places. Airflow's packages stay exactly as the image ships them.

After these four changes, all nine services came up: eight running, plus `airflow-init` exited cleanly.

**Lesson:** an image name in a compose file is a dependency like any other. It can disappear, or not exist for your CPU. And "it installed without errors" doesn't mean nothing else changed.

---

## Part 2: Getting data to flow end to end

### 5. The consumer couldn't reach Kafka

- **The plan:** Kafka advertises `PLAINTEXT_HOST://host.docker.internal:29092`, and `consumer/.env` uses `KAFKA_BOOTSTRAP=host.docker.internal:29092`.
- **What happened:** the consumer, which runs on my Mac and not in Docker, couldn't connect.
- **Why:** on Windows, `host.docker.internal` works from inside containers *and* from the host. On macOS it only resolves inside containers. On top of that, Kafka tells every client which address to reconnect to (the "advertised listener"). So even with the right address in `.env`, Kafka would have sent my consumer back to a name my Mac couldn't resolve.
- **Fix:** two lines.
  ```yaml
  KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092,PLAINTEXT_HOST://localhost:29092
  ```
  plus `KAFKA_BOOTSTRAP=localhost:29092` in `consumer/.env`. Then `docker compose up -d kafka` and `docker compose restart connect`, so Debezium reconnected to the new Kafka. Containers still talk to each other on `kafka:9092`; only the address handed to the host changed. This setup also works on Windows and Linux.

```mermaid
sequenceDiagram
    participant C as Consumer (runs on my Mac)
    participant K as Kafka (runs in Docker)
    Note over C,K: The plan: KAFKA_BOOTSTRAP=host.docker.internal:29092
    C-xK: connect to host.docker.internal:29092
    Note left of C: ❌ that name only resolves inside containers on macOS
    Note over C,K: Changing only the consumer's .env to localhost:29092
    C->>K: connect to localhost:29092
    K-->>C: "for data, reconnect at host.docker.internal:29092"
    Note left of C: ❌ same problem, one step later
    Note over C,K: The fix: Kafka also advertises localhost:29092
    C->>K: connect to localhost:29092
    K-->>C: "for data, reconnect at localhost:29092"
    C->>K: fetch CDC events
    K-->>C: ✅ messages
```

### 6. "Silo" and an "Access Denied" bucket

When I opened the MinIO console at `localhost:9001`, two things confused me:
- **It said "Silo", not "MinIO".** That's just the branding of the build from fix #1. It's the same program.
- **Creating the `raw` bucket in the console said "Access Denied".** The server was fine. The console page was stale. I created the bucket from the command line instead, and a hard refresh (Cmd+Shift+R) fixed the display:
  ```bash
  docker compose exec minio mcli alias set local http://127.0.0.1:9000 minioadmin minioadmin
  docker compose exec minio mcli mb local/raw
  ```
  (The consumer also creates the bucket if it's missing, so this step is optional.)

### 7. VS Code put an old file back

I fixed `consumer/.env` from the terminal while the same file was open in a VS Code tab with unsaved changes. When that tab was saved later, VS Code wrote its old copy back over mine, and the Kafka address silently went back to the broken value.

**Lesson:** edit a file in one place at a time. Either close its VS Code tab before changing it from the terminal, or make the change in VS Code. After this I mostly edited in VS Code, and I got into the habit of running `python -m py_compile <file>` before running any Python file I'd changed.

### 8. `dbt init` refused to run

- **What happened:** `dbt init banking_dbt` failed because a `banking_dbt/` folder already existed, even though I'd never created it.
- **Why:** the compose file bind-mounts `banking_dbt/` (and `banking_dbt/.dbt/`) into the Airflow containers. When a folder you mount doesn't exist yet, Docker creates an empty one, so Docker had made it when the stack started.
- **Fix:** remove the empty folders and run it again:
  ```bash
  rmdir banking_dbt/.dbt banking_dbt
  dbt init banking_dbt
  ```

### 9. Snowflake's raw tables

The plan creates one database, one schema and three tables, each with a single `VARIANT` column called `v`. Every CDC event lands there as one row of JSON, and dbt later reads it with `v:id`, `v:email` and so on.

One thing I learned in the Snowsight worksheet: running `create schema` *switches the worksheet's current schema* to the new one. So a following `create table customers` lands wherever that leaves you. Since then I always use full names (`banking.raw.customers`) and check with `show tables in schema banking.raw;`.

### 10. Why the counts were always multiples of 50

The consumer doesn't write every event straight away. It keeps a buffer per table and writes a Parquet file every 50 rows. That explained why Snowflake's counts were always multiples of 50, and it meant something I didn't fully appreciate yet: **whatever is left in the buffer when you press Control+C never gets written.** That comes back in [Part 7](#part-7-the-numbers-that-didnt-add-up).

What I did in the meantime: stop the data generator after **5 iterations** (10 customers, 20 accounts and 50 transactions each), so every table holds a multiple of 50.

### 11. Testing SCD Type 2 for real

To prove the history tracking worked, I changed one customer's email in Postgres and followed the change all the way to `dim_customers`:

1. Generator: 4 more iterations
2. In DBeaver:
   ```sql
   select max(created_at) from customers;
   UPDATE customers SET email = 'new3@example.com', created_at = '<that value>' WHERE id = 3;
   ```
3. Generator: 2 more iterations
4. Consumer → load DAG → `dbt snapshot` → `dbt run --select marts`

Two details mattered:
- **`created_at` has to move too.** An `UPDATE` doesn't change it, and staging picks the newest version of a customer by `created_at`. Without bumping it, staging can't tell which of the two rows is newer.
- **The iteration counts aren't random.** 4 iterations put 40 new customer events in the consumer's buffer, the update becomes the 41st, and 2 more iterations push the buffer past 50. That way, the file containing the update actually gets written.

Result: raw had two rows for customer 3, `customers_snapshot` closed the old version, and `dim_customers` showed the old email with `is_current = FALSE` and `new3@example.com` with `is_current = TRUE`.

---

## Part 3: Running out of Snowflake credits

### What happened

<p align="center"><img src="docs/images/journey-warehouse-never-sleeps.png" alt="A warehouse with every light on all night" width="560"></p>

On 11 November my first Snowflake trial **ran out of credits**, and the pipeline's Snowflake side stopped working.

A trial gives you $400 of usage, and it ends after 30 days or when that's spent, whichever comes first. The culprit was almost certainly the plan's load DAG, `minio_to_snowflake_banking`. It's scheduled to run **every minute**. Each run wakes the warehouse, and the warehouse only sleeps after 60 seconds idle. So with the DAG switched on, the warehouse never slept. An X-Small warehouse uses 1 credit per hour while it runs, so a warehouse that never sleeps burns about 24 credits a day, whether or not there's new data.

### Move, don't restart

My first thought was to start the whole project over. Then I looked at what had actually been lost: **only the Snowflake side**. Everything else lived on my Mac and was untouched: Postgres and its data, Kafka and Debezium's state, the Parquet files in MinIO, Airflow, the dbt project and all my fixes. Snowflake would also happily reload every Parquet file into a new account, because a new account has no record of having loaded them.

So the decision was easy: move to a new trial account and reload.

```mermaid
flowchart TB
    subgraph mac["On my Mac: nothing lost"]
        direction LR
        a[("Postgres<br/>data")]
        b["Kafka topics +<br/>Debezium state"]
        c[("Parquet files<br/>in MinIO")]
        d["Airflow +<br/>both DAGs"]
        e["dbt project +<br/>all my fixes"]
    end
    subgraph old["Trial 1: suspended"]
        x["raw tables, views,<br/>snapshots, marts"]
    end
    subgraph new["Trial 2: new account"]
        direction LR
        r["raw tables"] -->|dbt| m["staging, snapshots,<br/>marts"]
    end
    c -->|"reload every file<br/>(a new account has<br/>never seen them)"| r
    x -. "replaced by" .-> r
    classDef kept fill:#e8f8f3,stroke:#00b894,color:#191919
    classDef lost fill:#f3f3f3,stroke:#999999,color:#666666,stroke-dasharray: 4 3
    classDef fresh fill:#eef5fd,stroke:#257de0,color:#191919
    class a,b,c,d,e kept
    class x lost
    class r,m fresh
```

### Pausing properly

Before stepping away I paused everything in a way that kept all the state:

```bash
docker compose exec airflow-scheduler airflow dags pause minio_to_snowflake_banking
docker compose stop        # stop, NOT down
```

`docker compose stop` keeps the containers. `down` deletes them, and Kafka keeps its topics, and with them Debezium's saved connector config and offsets, inside its container's volume. `down` would have thrown all of that away.

### The new account, by hand

On 14–15 November I signed up for a second trial. Snowflake let me reuse my email address. Then I moved everything over manually:

1. **Login details.** The new account opened already logged in, so I didn't actually know my username or password. I set a password from a worksheet:
   ```sql
   ALTER USER "rooshikeshbhatt" SET PASSWORD = '...';
   ```
   Double quotes make a Snowflake name case-sensitive. It only worked because my user name really is lowercase. `show users;` confirmed it (`has_password = true`), and it showed me something important: the **login name** was my email address in capitals, not the short username. dbt, Airflow and every other tool have to use the **login name**.
2. **Setup SQL** in the new account: warehouse with `auto_suspend = 60`, database, the `raw` and `analytics` schemas, and the three raw tables.
3. **Credentials in three files:** `docker/dags/.env`, `~/.dbt/profiles.yml`, and a copy of the profile in `banking_dbt/.dbt/profiles.yml` for Airflow.
4. **Restart Airflow** so it picked up the new `.env`, then `dbt debug`.
5. **Run the load DAG once** by hand. It reloaded every raw file from MinIO.
6. **`dbt snapshot` + `dbt run`** to rebuild staging, snapshots and marts.

### The cost cap I decided not to use

When setting up the new account, I was given the option of a **resource monitor**: a hard cap of 5 credits a day that suspends the warehouse when reached. I decided against it, to keep my setup the same as the plan, which doesn't use one. My protection is a rule instead:

> **`minio_to_snowflake_banking` stays paused. When new files land in MinIO, I run it once by hand.**

```bash
docker compose exec airflow-scheduler airflow dags test minio_to_snowflake_banking
```

`airflow dags test` runs the DAG one time without switching it on, so it can't start running every minute. My ops scripts also check that the load DAG is paused (more in [Part 8](#part-8-turning-the-snowflake-problem-into-one-command)). If you're on a trial and want a safety net, a resource monitor is a few lines of SQL.

```mermaid
flowchart LR
    subgraph t1["Trial 1: credits gone"]
        direction TB
        d1["load DAG left ON<br/>(runs every minute)"] --> w1["warehouse woken<br/>every minute"]
        w1 --> s1["never idle for 60 seconds,<br/>so it never suspends"]
        s1 --> c1["1 credit per hour, all day:<br/>about 24 credits a day"]
    end
    subgraph t2["Now"]
        direction TB
        d2["load DAG paused,<br/>run once by hand"] --> w2["SCD2_snapshots once a day,<br/>CD on merges to main"]
        w2 --> c2["about a minute of<br/>warehouse time a day"]
    end
    t1 ~~~ t2
    classDef bad fill:#fff1e8,stroke:#f47230,color:#191919
    classDef good fill:#e8f8f3,stroke:#00b894,color:#191919
    class d1,w1,s1,c1 bad
    class d2,w2,c2 good
```

### Starting from zero to prove it all worked

The move worked, but I wanted proof that every stage was right on the new account, not just "the dashboard shows numbers". On 17 November I reset everything to empty and re-ran the whole pipeline, so I could compare row counts at every stage.

The reset order matters:
1. **Debezium:** stop the connector, **delete its saved offsets**, then delete the connector. Without resetting offsets, Debezium carries on from where it left off instead of starting fresh.
   ```bash
   curl -s -X PUT localhost:8083/connectors/postgres-connector/stop
   curl -s -X DELETE localhost:8083/connectors/postgres-connector/offsets
   curl -s -X DELETE localhost:8083/connectors/postgres-connector
   ```
2. **Postgres:** drop the replication slot and the publication, then truncate the three tables with `restart identity` so IDs start at 1 again. I closed DBeaver first, so nothing was holding a lock.
3. **Kafka:** delete the three CDC topics and the consumer group.
4. **MinIO:** delete everything in `raw`, and the bucket itself.
5. **Airflow:** clear the DAG's run history.

Then I ran the exact same sequence as before: 5 generator iterations → connector → consumer → load → dbt → the SCD2 test. Every stage matched what I expected, and on 30 November I was back where I'd stopped on 11 November, on the new account.

---

## Part 4: Letting Airflow run dbt

The next part of the plan moves `dbt snapshot` and the marts into Airflow, with a daily DAG called `SCD2_snapshots`.

### 12. A stale Docker mount

To give Airflow a dbt profile, I copied my whole `~/.dbt` folder over `banking_dbt/.dbt`. dbt on my Mac was fine, but inside the Airflow container, `ls /home/airflow/.dbt` failed with **`Operation not permitted`**.

- **Why:** a bind mount points at the folder that existed when the container started. When you *replace the folder* (instead of editing the file inside it), the container is left pointing at something that no longer exists.
- **Fix:** recreate just the two Airflow containers:
  ```bash
  docker compose up -d --force-recreate --no-deps airflow-webserver airflow-scheduler
  ```
- **Lesson:** edit the files inside mounted folders; don't replace the folders. My switch script later does exactly that: it rewrites files in place, so mounts keep working.

### 13. The DAG ran its tasks in the wrong order

The first run of `SCD2_snapshots` came out green, but the details looked wrong:
- `dbt_run_marts` started at 07:21:37
- `dbt_snapshot` started at 07:21:50, after the marts had finished
- both tasks showed **priority weight 1**

If Airflow had known the snapshot had to run first, the snapshot would have had a higher priority weight. The plan's DAG file ended with just:

```python
    dbt_snapshot
```

That line creates no dependency, so Airflow treated the two tasks as unrelated. It didn't matter that day, because nothing had changed. But the marts are built *from* the snapshots. On a day when a customer changes, running the marts first would build `dim_customers` from yesterday's snapshot, and the change would show up a day late.

**Fix:** one line.

```python
    dbt_snapshot >> dbt_run_marts
```

I checked it two ways. `airflow dags show SCD2_snapshots` printed `dbt_snapshot -> dbt_run_marts`. In a manual run, `dbt_snapshot` started first (07:26:44, priority weight 2), and `dbt_run_marts` started right after it finished (07:26:55).

**Lesson:** a green run doesn't prove a DAG is correct. Check the order and the start times, not just the colours.

```mermaid
flowchart LR
    subgraph plan["The plan: last line is just dbt_snapshot"]
        direction TB
        p2["dbt_run_marts<br/>started 07:21:37"]
        p1["dbt_snapshot<br/>started 07:21:50"]
    end
    subgraph fix["Fixed: dbt_snapshot >> dbt_run_marts"]
        direction TB
        f1["dbt_snapshot<br/>started 07:26:44"] --> f2["dbt_run_marts<br/>started 07:26:55"]
    end
    plan ~~~ fix
    classDef bad fill:#fff1e8,stroke:#f47230,color:#191919
    classDef good fill:#e8f8f3,stroke:#00b894,color:#191919
    class p1,p2 bad
    class f1,f2 good
```

`SCD2_snapshots` stays **on**: once a day, about a minute of warehouse time. The plan also removes `macro-paths: ["macros"]` from `dbt_project.yml`. I did that too; it's harmless either way, because that's already dbt's default.

---

## Part 5: GitHub, CI and CD

### The repo

- I named it **`banking-cdc-pipeline`**, because it describes what the project does. My local folder kept its original name.
- `git init -b main`, GitHub over SSH, and the plan's `.gitignore` plus one line, `.venv/`, because uv keeps the virtual environment inside the project.
- Before the first commit I checked that no `.env` file and no `profiles.yml` were staged. They hold the Snowflake password.
- I work on a `dev` branch and open pull requests into `main`.

### 14. CI would have failed on import order

Before pushing the CI workflow, I ran the same linter locally:

```bash
uvx ruff check .
```

It flagged **5 files**, all with `I001 Import block is un-sorted or un-formatted`. Before changing anything I checked *why*: was a ruff settings file on my Mac turning that rule on, or was it ruff's own default? `uvx ruff check --show-settings` showed no settings file, so it was the default in the ruff version I had (0.17). GitHub's CI installs the latest ruff, so it would have failed on the same files.

**Fix:** `uvx ruff check --fix .`. It only reordered import lines in those 5 files (18 lines added, 13 removed). Then I confirmed Airflow still loaded both DAGs (`airflow dags list-import-errors` → `No data found`). That became PR #1, "Sort imports and add CI workflow".

### Secrets

CI and CD log in to Snowflake, so the repo has six secrets: four for Snowflake (account, login name, password, warehouse) and two Postgres values for a throwaway database CI starts. For the account I used the organization-account form (`ORGNAME-ACCOUNTNAME`), the one already working in my `.env`. The locator form (`xy12345.region.cloud`) works too, but using the proven value meant that if CI failed, the account wouldn't be the suspect.

### 15. The CI runs that never started

My first pushes on 2 December didn't trigger any runs. The Actions tab said "Get started", as if no workflow existed. The workflows were fine. GitHub had an incident ("Incident with Webhooks and Actions") on githubstatus.com, and the runs appeared on their own once it was fixed.

**Lesson:** when something that should happen on GitHub doesn't, check githubstatus.com before debugging your own files.

### CD

I added the CD workflow by committing it straight to `main`, as the plan does. On every push to `main` it runs `dbt run` and `dbt test` against Snowflake (the first run took 46 seconds). After that, everything went through `dev` → pull request → `main`: the dashboard and ops scripts were PR #2, and the README and screenshots were PR #3.

---

## Part 6: Power BI, and why I built a Streamlit dashboard

The plan ends with a Power BI dashboard. **Power BI Desktop only runs on Windows**, so I used the Power BI web service at app.powerbi.com.

### 16. "Invalid credentials" with the right password

**Get data → Snowflake** kept saying "Invalid credentials", even with a password I knew was right. I checked Snowflake's login history, and there was **no record of any login attempt from Power BI**. So the password was never the problem; the request wasn't reaching my account at all.

The cause was the server format. I'd given Power BI the organization-account address (`ORGNAME-ACCOUNTNAME.snowflakecomputing.com`), which dbt and Python accept. Power BI only worked with the **locator** address from Snowsight's Session details (`<locator>.<region>.aws.snowflakecomputing.com`). With that, the tables showed up straight away.

### Smaller differences in the web version

- I used **DirectQuery**, the same as the plan, so the data stays in Snowflake.
- The web version has no **Load** button. **Transform data → Create** makes the semantic model.
- I added 10 measures to `FACT_TRANSACTIONS` in the DAX query view: Total Transactions, Total Value, Avg Transaction, Deposits, Withdrawals, Net Flow, Active Customers, Accounts, Orphan Transactions and Avg Opening Balance.
- The customer and account measures filter on `IS_CURRENT` *inside the measure*. I didn't use a page filter, because that would also hide rows I wanted to see (see Part 7).

### Why I switched to Streamlit

Building the report visuals by clicking around in a browser was slow, and a DirectQuery report on a trial account has a second problem: **when the trial ends, the dashboard ends with it.** So I built the visual layer as code instead, with Streamlit:
- **Two data sources:** it reads the dbt marts **live** from Snowflake, or from a **CSV snapshot** saved in the repo. When Snowflake isn't reachable, it falls back to the snapshot on its own, so it keeps working after a trial dies.
- **Three tabs:** Overview (KPIs and charts), Customer history (SCD2), and Data quality.

Power BI stays connected to the same marts. Streamlit is what I actually use.

---

## Part 7: The numbers that didn't add up

While building the dashboard's Data quality tab, I found things that shouldn't exist:
- **Customer 100 was missing**, so accounts 199 and 200 had no customer
- **Accounts 201–220 were missing**, so 50 transactions had no account

I traced the counts back through every stage:

| Stage | Customers | Accounts | Transactions |
|---|---|---|---|
| Postgres | 110 | 220 | 550 |
| Kafka (messages) | 111 (110 inserts + 1 update) | 220 | 550 |
| Snowflake raw | **100** | **200** | 550 |

Kafka had everything; Snowflake didn't. The rows went missing in between, in the consumer.

The cause was the batch-of-50 behaviour from [Part 2](#10-why-the-counts-were-always-multiples-of-50). After the SCD2 test, the customer buffer held 61 events. The consumer wrote one file of 50 and kept 11 in memory. Accounts held 120 and kept 20. I stopped the consumer with Control+C, and the leftovers were gone. Kafka offsets are committed as messages are read, so those rows were never read again either.

I decided **not** to hide this. The dashboard's Data quality tab shows the orphan rows, explains why they exist, and suggests the fix: flush the buffer on shutdown and on a timer, and commit offsets only after a successful upload. That fix is the first thing on my list of improvements.

```mermaid
flowchart LR
    pg[("Postgres<br/>110 customers")] -->|Debezium| k["Kafka<br/>111 customer events<br/>(110 inserts + 1 update)"]
    k --> b1["consumer run 1<br/>50 events"]
    k --> b2["consumer run 2<br/>61 events"]
    b1 -->|"1 file of 50"| raw[("Snowflake raw<br/>100 customer rows")]
    b2 -->|"1 file of 50"| raw
    b2 -.->|"11 still in the buffer<br/>when I pressed Control+C"| lost["lost:<br/>customers<br/>100 to 110"]
    classDef ok fill:#eef5fd,stroke:#257de0,color:#191919
    classDef bad fill:#fff1e8,stroke:#f47230,color:#191919
    class pg,k,b1,b2,raw ok
    class lost bad
```

**Lesson:** compare counts at every stage, not just at the end. A dashboard that "has numbers" can still be quietly wrong.

---

## Part 8: Turning the Snowflake problem into one command

My second trial ends in mid-December, and I knew exactly what moving accounts by hand involved. The account details live in **nine places**:

1. Warehouse settings, database, schemas and raw tables in the new account
2. `docker/dags/.env`
3. `~/.dbt/profiles.yml`
4. `banking_dbt/.dbt/profiles.yml`
5. Four GitHub secrets
6. Airflow restarted (or its containers recreated, if the folder was replaced; see [Part 4](#12-a-stale-docker-mount))
7. Every raw file reloaded from MinIO
8. dbt rebuilt in order: staging, snapshot, marts
9. Power BI's server

Miss one and something keeps quietly using the dead account. That happened to me with the stale mount, where Airflow kept reading an old profile while dbt on my laptop worked fine.

### `ops/switch_snowflake_account.py`

So I wrote a script that does the whole move in one command:

```bash
python ops/switch_snowflake_account.py
```

1. Asks for the new account (paste anything from Snowsight, even the full URL), login name, password (hidden) and warehouse.
2. **Tests the login first.** If it fails, nothing has been changed.
3. Creates the warehouse (X-Small, auto-suspend 60 s), database, schemas and raw tables. Safe to run again.
4. **Backs up** the old `.env` and both profiles to `~/banking-cdc-backups/`, outside the repo, then rewrites them **in place**, so Docker's mounts keep working.
5. Updates the four GitHub secrets with the GitHub CLI, or prints exactly what to change by hand.
6. Restarts Airflow (or recreates its containers if needed).
7. Reloads every raw file from MinIO with one `airflow dags test`, so the load DAG is never switched on, and checks the raw tables aren't empty.
8. Rebuilds dbt: staging → snapshots → marts.

Options: `--skip-github`, `--skip-reload` (useful for a first-time setup) and `--yes`.

```mermaid
flowchart LR
    subgraph A["Check, then set up"]
        direction TB
        s(["python ops/switch_snowflake_account.py"]) --> a["1. Ask for account, login name,<br/>password and warehouse"]
        a --> b{"2. Login<br/>works?"}
        b -- no --> x(["Stop. Nothing changed"])
        b -- yes --> c["3. Create warehouse, database,<br/>schemas and raw tables"]
        c --> d["4. Back up, then update .env and<br/>both profiles.yml (in place)"]
    end
    subgraph B["Update, reload, rebuild"]
        direction TB
        e["5. Update the 4 GitHub secrets"] --> f["6. Restart Airflow"]
        f --> g["7. Reload every raw file from MinIO<br/>(the load DAG stays paused)"]
        g --> h["8. dbt: staging → snapshots → marts"]
        h --> v(["verify_pipeline.py:<br/>16 ✅ + 1 expected ⚠️"])
    end
    A --> B
    classDef step fill:#eef5fd,stroke:#257de0,color:#191919
    classDef stop fill:#fff1e8,stroke:#f47230,color:#191919
    classDef done fill:#e8f8f3,stroke:#00b894,color:#191919
    class a,c,d,e,f,g,h step
    class x stop
    class s,v done
```

### `ops/verify_pipeline.py`

The other half is knowing the move worked. This script only reads, never changes anything, and checks **17 things** end to end:
- the config files agree with each other
- every container is up
- counts in Postgres and Kafka, and files in MinIO
- Debezium is running
- no Airflow import errors, and the load DAG is paused
- the files *inside* the Airflow container match the ones on my Mac (this is the check that catches stale mounts)
- `dbt debug`, the Snowflake login, raw counts, marts and SCD2 history
- the dashboard can read Snowflake, and the CSV snapshot exists
- the GitHub secrets and the latest CI and CD runs

The first run gave 15 ✅ and 1 skipped, because the GitHub checks need the GitHub CLI. I installed it (`brew install gh`, then `gh auth login`), and the next run was **17 of 17**.

### What this saves someone else

If you build this on a Snowflake trial, the trial *will* end. With these two scripts, the move is:

```bash
python ops/switch_snowflake_account.py   # answer 4 questions, type y
python ops/verify_pipeline.py            # expect 16 ✅ and 1 ⚠️
```

The one ⚠️ is expected: **"SCD2 history: 0 ... normal for a fresh account"**. Staging keeps only the newest version of each customer, so a new account's first snapshot can only see the current version. History builds up again from the next change. That's also why I export the dashboard's CSV snapshot *before* a trial ends, and don't re-export it afterwards: the snapshot keeps the history.

---

## Part 9: Writing it all down

On 3 December I wrote the [README](README.md) and took 11 screenshots for it, merged as PR #3. Even that had one small lesson. My local `dev` branch had no upstream yet, so a plain `git push` failed with "The current branch dev has no upstream branch". `git push -u origin dev` fixed it once, and plain `git push` has worked since.

I also keep a private runbook that is **not** in this repo, because it holds passwords. It has two playbooks: rebuilding everything from GitHub in about 30 minutes if the project folder is ever deleted, and a step-by-step for the day a Snowflake trial ends.

---

## Every change I made to the plan

| # | The plan | What I did | Why |
|---|---|---|---|
| 1 | `minio/minio` image | `pgsty/silo:latest` | The official image was taken off Docker Hub |
| 2 | `debezium/connect:2.2` | `debezium/connect:2.7.3.Final` | 2.2 has no arm64 (Apple silicon) build |
| 3 | No Airflow init | One-shot `airflow-init` service (database migration + `admin` user) | Airflow couldn't start on a fresh machine |
| 4 | Unpinned dbt installed into Airflow's Python | dbt 1.12.6 / dbt-snowflake 1.12.5 in their own venv inside the image | The unpinned install upgraded about a dozen of Airflow's own packages |
| 5 | Kafka advertises `host.docker.internal:29092` | Advertises `localhost:29092`; consumer uses `localhost:29092` | `host.docker.internal` doesn't resolve on the Mac itself |
| 6 | `docker exec` into the Postgres container by name | `docker compose exec postgres ...` | The container name depends on the folder name; the service name doesn't |
| 7 | Snowflake account as `locator.region.cloud` | Organization-account form in `.env`, profiles and secrets | Both work for Python and dbt (Power BI still needs the locator form) |
| 8 | `SCD2_snapshots` ends with `dbt_snapshot` | `dbt_snapshot >> dbt_run_marts` | Without it, the marts could run before the snapshot |
| 9 | `.gitignore` | Same, plus `.venv/` | uv keeps the venv inside the project |
| 10 | Imports in the plan's order | Sorted with `ruff check --fix` in 5 files | ruff 0.17 checks import order by default, so CI would fail |
| 11 | Repo `banking-modern-datastack`, HTTPS remote | Repo `banking-cdc-pipeline`, SSH remote | My naming; SSH is how I use GitHub |
| 12 | Power BI Desktop dashboard | Power BI web (connection + measures), plus my own Streamlit dashboard and the `ops/` scripts | Desktop is Windows-only; the dashboard and scripts keep working when a trial ends |
| 13 | (not part of the plan) | README, screenshots and this file | So the project can be understood and rebuilt by anyone |

What I kept from the plan on purpose: the every-minute schedule of the load DAG (I keep it paused instead), no resource monitor on Snowflake, DirectQuery in Power BI, and the CD workflow added straight to `main`.

---

## What I'd tell someone starting this today

1. **Check that every image in the compose file exists and has a build for your CPU** before you start. Two of nine didn't for me.
2. **Pause the every-minute load DAG the moment it works.** Run it with `airflow dags test` when you need it. This alone would have saved my first trial.
3. **Use the Snowflake login name, not the username**, and the **locator URL for Power BI**.
4. **Never `docker compose down` this stack**, only `stop`. Kafka's state lives in the containers.
5. **Edit files inside mounted folders; don't replace the folders.** If you do, recreate the containers.
6. **Pin what goes into someone else's image**, and keep it in its own venv.
7. **Compare row counts at every stage**: Postgres → Kafka → MinIO → raw → marts. That's how I found the consumer's lost batches.
8. **A green Airflow run isn't proof.** Check the task order and start times.
9. **Keep a written list of every change you make to the plan.** It turned into the table above, and it's what made this file possible.
10. **Automate the thing you know will happen again.** A trial ending is guaranteed, so the account switch is one command now.

What's still on my list is in the README's [known limitations](README.md#known-limitations-and-what-id-improve). The first item is fixing the consumer so it never loses a partial batch.

---

Credit - datawithjay
