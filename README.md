# Kafka Stock Market Project: Real-Time Data with Apache Kafka on AWS

A beginner-friendly, step-by-step guide to what Apache Kafka is, what problem it solves, and how to run it yourself.

In this project I rent a server on AWS (EC2), install Kafka on it, send stock market data to it from my laptop with Python, read that data back, and save it in Amazon S3.

```
 GOOGL.csv                                                     
     │                                                         
     ▼                                                         
┌──────────────┐  events   ┌────────────────────────┐  events   ┌──────────────┐  JSON files  ┌───────────┐
│   Producer   │ ────────► │  Kafka broker (EC2)    │ ────────► │   Consumer   │ ───────────► │ Amazon S3 │
│ (my laptop,  │           │  topic: "demo"         │           │ (my laptop,  │              │  bucket   │
│  Python)     │           │                        │           │  Python)     │              │           │
└──────────────┘           └────────────────────────┘           └──────────────┘              └───────────┘
```

---

## Table of Contents

1. [What is Kafka?](#1-what-is-kafka)
2. [What problem does Kafka solve?](#2-what-problem-does-kafka-solve)
3. [Kafka's main parts](#3-kafkas-main-parts)
4. [Project structure](#4-project-structure)
5. [Step 1: Rent a server on AWS (EC2)](#step-1-rent-a-server-on-aws-ec2)
6. [Step 2: Connect to the server with SSH](#step-2-connect-to-the-server-with-ssh)
7. [Step 3: Install Java and Kafka](#step-3-install-java-and-kafka)
8. [Step 4: Configure Kafka](#step-4-configure-kafka)
9. [Step 5: Start Kafka](#step-5-start-kafka)
10. [Step 6: Create a topic](#step-6-create-a-topic)
11. [Step 7: Test it from the terminal](#step-7-test-it-from-the-terminal)
12. [Step 8: Send stock data with a Python producer](#step-8-send-stock-data-with-a-python-producer)
13. [Step 9: Read the data and save it to S3](#step-9-read-the-data-and-save-it-to-s3)
14. [Step 10: Clean up](#step-10-clean-up)
15. [Common problems](#common-problems)
16. [Summary](#summary)

---

## 1. What is Kafka?

**Apache Kafka is a distributed event store and stream processing platform.**

That sentence has two words worth unpacking:

**Event.** An event is a record that something happened. It usually says *what* happened, *when*, and *to whom*.

> "Luis clicked the Buy button at 2:13."

Other examples: a payment going through, a sensor reading, a package being scanned, a click on a website, a goal in a football match. In this project, each event is one day of Google stock prices.

**Distributed event store.** A place that saves these events **in the order they happen**, spread across **many computers** instead of one. If one machine breaks, nothing is lost, because other machines have copies.

---

## 2. What problem does Kafka solve?

Imagine a company where many apps produce data (website, payments, mobile app) and many apps need that data (analytics, fraud detection, emails, a data lake).

**Without Kafka**, every app talks directly to every other app:

```
 Website  ──┬──► Analytics          Every new app = more connections.
 Payments ──┼──► Fraud detection    If Analytics is down, its data is lost.
 Mobile   ──┴──► Data lake          If one side is slow, the other side waits.
```

**With Kafka**, everyone talks to Kafka in the middle:

```
 Website  ──┐                ┌──► Analytics
 Payments ──┼──►  KAFKA  ────┼──► Fraud detection
 Mobile   ──┘                └──► Data lake
```

Why this is better:

- **Apps don't depend on each other.** The website doesn't need to know who reads its data. It just sends events to Kafka.
- **Nothing is lost if a reader stops.** Kafka keeps events on disk (7 days by default). When the reader comes back, it continues from where it stopped.
- **Many readers, same data.** Analytics and fraud detection can both read the same events, at their own speed.
- **It handles huge amounts of data.** Add more machines and Kafka spreads the work across them.
- **It's real time.** Events are available to readers within milliseconds.

**Use Kafka when** you have a constant flow of events, more than one app needs them, and you can't afford to lose them.

**You probably don't need Kafka when** you have one app writing to one database, or a once-a-day batch job. It adds servers to run and things to learn.

---

## 3. Kafka's main parts

| Part | What it is |
|------|------------|
| **Producer** | Anything that **sends** events to Kafka. Data coming from any source. In this project: a Python script on my laptop. |
| **Broker** | **One server running Kafka.** It stores a share of the events, receives new events from producers, and hands events out to consumers. In this project: my EC2 machine. |
| **Cluster** | A **group of brokers** working together. In a real setup you rent several machines. In this project I use just one. |
| **Consumer** | Anything that **reads** events from Kafka. In this project: a Python script that saves each event to S3. |
| **Topic** | A **named category** of events. You group similar events in one topic, like `clicks`, `orders`, `payments`. **The producer chooses the topic** every time it sends an event. In this project: `demo`. |
| **Partition** | A topic can be **split into pieces** (partitions) so several brokers can share the work. Events keep their order inside a partition. In this project: 1 partition. |
| **Offset** | The **position number** of an event inside a partition: 0, 1, 2, 3... Consumers use it to remember how far they've read. |
| **Consumer group** | A **name** you give a consumer. Kafka remembers the last offset each group read, so a consumer that restarts continues where it stopped. |
| **Replication factor** | **How many copies** of each partition are kept, on different brokers. With one broker, it can only be 1. |

### Where does Kafka save the data?

On the broker's disk, in the folder set by `log.dirs` in the config file. Each partition gets its own folder, and inside it, log files with the events:

```
kafka-data/
├── demo-0/            ← topic "demo", partition 0
│   ├── 00000000000000000000.log
│   └── ...
├── clicks-0/          ← topic "clicks", partition 0
└── clicks-1/          ← topic "clicks", partition 1
```

By default, events are kept for **7 days** (`log.retention.hours=168`), then deleted. This is what makes Kafka a good safety net: if a consumer breaks, the data is still there waiting.

### ZooKeeper vs KRaft

Older Kafka versions needed a separate program called **ZooKeeper** to manage the cluster (keep track of brokers, decide who's in charge). Since **Kafka 4.0, ZooKeeper is gone**. Kafka now manages itself with a built-in system called **KRaft**. That's why the setup below needs one extra step (creating a cluster ID) and no ZooKeeper.

---

## 4. Project structure

```
kafka-stock-market-project/
├── README.md                    ← this tutorial
├── .gitignore
├── requirements.txt             ← Python libraries
├── data/
│   └── GOOGL.csv                ← Google daily stock prices, 2004–2026
└── notebooks/
    ├── KafkaProducer.ipynb      ← sends stock rows to Kafka
    └── KafkaConsumer.ipynb      ← reads from Kafka, saves to S3
```

**What you need:**
- An AWS account
- Python 3 with Jupyter
- A terminal (macOS/Linux, or PowerShell/WSL on Windows)

```bash
pip install -r requirements.txt
```

---

## Step 1: Rent a server on AWS (EC2)

**EC2** is a computer you rent from AWS. It lives in an Amazon data center, and you control it over the internet. (On Google Cloud, the same thing is called **Compute Engine**.) This machine will become our Kafka broker.

1. Log in to the AWS Console and open **EC2** → **Launch instance**.
2. **Name:** `kafka-stock-market-project`
3. **Image (AMI):** Amazon Linux 2023
4. **Instance type:** `t3.micro` (free tier eligible, 1 GB of RAM)
5. **Key pair:** click **Create new key pair**
   - Name: `kafka-stock-market-project`
   - Type: RSA, format: `.pem`
   - The `.pem` file downloads to your computer. **This is the key to your server. Keep it safe, never share it, never put it on GitHub.**
6. **Network settings** → **Edit** → set up the **security group** (the server's firewall):

   | Type | Port | Source | Why |
   |------|------|--------|-----|
   | SSH | 22 | My IP | So I can control the server |
   | Custom TCP | 9092 | My IP | So my laptop can talk to Kafka |

   Choosing **My IP** means only your internet connection can reach the server. Avoid `0.0.0.0/0` (the whole internet): this setup has no password or encryption.

7. **Launch instance.**
8. Open the instance and copy its **Public IPv4 address**. You'll need it a lot. I'll write it as `<EC2_PUBLIC_IP>` from now on.

---

## Step 2: Connect to the server with SSH

**SSH** is how I control the EC2 machine from my laptop. I type commands on my laptop and they run on the EC2.

In the folder where your `.pem` file is:

```bash
# Make the key private (SSH refuses keys that other users can read)
chmod 400 kafka-stock-market-project.pem

# Connect
ssh -i "kafka-stock-market-project.pem" ec2-user@<EC2_PUBLIC_IP>
```

Type `yes` the first time. When the prompt changes to something like `[ec2-user@ip-172-31-...]$`, you're inside the server.

> Tip: In the EC2 console, **Connect** → **SSH client** shows you the exact command.

---

## Step 3: Install Java and Kafka

Kafka runs on Java, so install that first (Kafka 4 needs Java 17 or newer):

```bash
sudo dnf install -y java-17-amazon-corretto
java -version
```

Download Kafka, unzip it, and go into the folder:

```bash
wget https://archive.apache.org/dist/kafka/4.1.0/kafka_2.13-4.1.0.tgz
tar -xzf kafka_2.13-4.1.0.tgz
cd kafka_2.13-4.1.0
```

> Check [kafka.apache.org/downloads](https://kafka.apache.org/downloads) for the latest version and swap the number in.

Installing Kafka on this machine is what turns it into a **Kafka broker**.

---

## Step 4: Configure Kafka

All of Kafka's settings live in `config/server.properties`. Open it:

```bash
nano config/server.properties
```

### 4a. Use the public IP address

By default Kafka tells clients to connect to `localhost`. That only works **inside** the EC2 machine. My laptop needs the **public** address.

Find this line:

```properties
advertised.listeners=PLAINTEXT://localhost:9092,CONTROLLER://localhost:9093
```

Change **only the first** `localhost` to your public IP:

```properties
advertised.listeners=PLAINTEXT://<EC2_PUBLIC_IP>:9092,CONTROLLER://localhost:9093
```

- **9092** is where producers and consumers connect, so it must be the public IP.
- **9093** is Kafka talking to itself (KRaft), so it stays `localhost`.

### 4b. Save data somewhere permanent

Find this line:

```properties
log.dirs=/tmp/kraft-combined-logs
```

`/tmp` is wiped every time the server restarts, which would delete all your events. Change it to:

```properties
log.dirs=/home/ec2-user/kafka-data
```

Save and exit: `Ctrl + O`, `Enter`, `Ctrl + X`.

---

## Step 5: Start Kafka

### 5a. Limit Kafka's memory

By default Kafka asks for **1 GB** of memory. A `t3.micro` only has 1 GB in total, so Kafka would use everything and crash (this happened to me). Limit it first:

```bash
export KAFKA_HEAP_OPTS="-Xmx256M -Xms128M"
```

- `-Xmx256M`: never use more than 256 MB.
- `-Xms128M`: start with 128 MB.

**Run this every time** you open a new terminal to start Kafka. `export` only lasts for the current session.

### 5b. Create a cluster ID and prepare storage (first time only)

With KRaft, every cluster needs a unique ID. Create one and use it to prepare the storage folder:

```bash
KAFKA_CLUSTER_ID="$(bin/kafka-storage.sh random-uuid)"
bin/kafka-storage.sh format --standalone -t $KAFKA_CLUSTER_ID -c config/server.properties
```

You only do this **once**. If you run it again on the same folder, it will complain that it's already formatted. That's fine.

### 5c. Start the broker

```bash
bin/kafka-server-start.sh config/server.properties
```

You'll see a lot of logs. Look for a line like `Kafka Server started`. **Leave this terminal open.** If you close it, Kafka stops.

---

## Step 6: Create a topic

Open a **second terminal**, SSH into the server again (Step 2), and go to the Kafka folder:

```bash
cd kafka_2.13-4.1.0
```

Create the topic:

```bash
bin/kafka-topics.sh --create --topic demo \
  --bootstrap-server <EC2_PUBLIC_IP>:9092 \
  --replication-factor 1 \
  --partitions 1
```

- `--topic demo`: the topic's name.
- `--bootstrap-server`: the address of Kafka. Any one broker is enough; it tells the client about the rest.
- `--replication-factor 1`: keep only one copy, because we only have one broker.
- `--partitions 1`: don't split the topic.

Check it exists:

```bash
bin/kafka-topics.sh --list --bootstrap-server <EC2_PUBLIC_IP>:9092
```

---

## Step 7: Test it from the terminal

Before writing any Python, check that Kafka works with its own tools.

**Terminal 2: producer**

```bash
bin/kafka-console-producer.sh --topic demo --bootstrap-server <EC2_PUBLIC_IP>:9092
```

Type a few lines and press Enter after each.

**Terminal 3: consumer** (SSH in again)

```bash
cd kafka_2.13-4.1.0
bin/kafka-console-consumer.sh --topic demo --bootstrap-server <EC2_PUBLIC_IP>:9092 --from-beginning
```

You should see what you typed. `--from-beginning` reads every message still stored in the topic (up to 7 days old), not just new ones.

Type more in the producer and watch it appear in the consumer. That's Kafka working. Close both with `Ctrl + C` (keep the broker running in terminal 1).

---

## Step 8: Send stock data with a Python producer

Now the producer moves to my laptop. Open `notebooks/KafkaProducer.ipynb` and set `KAFKA_IP` to your public IP.

The key parts:

```python
from kafka import KafkaProducer
from json import dumps

producer = KafkaProducer(
    bootstrap_servers=[f"{KAFKA_IP}:9092"],
    value_serializer=lambda x: dumps(x).encode("utf-8"),
)
```

- `bootstrap_servers`: where Kafka is.
- `value_serializer`: Kafka only stores bytes. This turns each Python dict into JSON text, then into bytes.

Then, every second, take one random row from the CSV and send it:

```python
df = pd.read_csv("../data/GOOGL.csv")

while True:
    stock = df.sample(1).to_dict(orient="records")[0]
    producer.send("demo", value=stock)
    sleep(1)
```

- `df.sample(1)`: one random row.
- `to_dict(orient="records")[0]`: turns it into a flat dict like `{"Date": "2005-07-06", "Open": 7.43, ...}`. Without `orient="records"`, pandas nests every value under the row number, which is harder to use later.
- `producer.send("demo", ...)`: **this is where the producer chooses the topic.**

This simulates a live stock price feed. Leave it running and check the console consumer from Step 7: rows should be arriving.

---

## Step 9: Read the data and save it to S3

### 9a. Create the S3 bucket

1. AWS Console → **S3** → **Create bucket**
2. Pick a unique name (e.g. `kafka-stock-market-yourname`) and the **same region** as your EC2.
3. Leave the rest as default and create it.

### 9b. Give your laptop permission to write to S3

1. AWS Console → **IAM** → **Users** → **Create user** (e.g. `kafka-s3-writer`)
2. **Attach policies directly** → `AmazonS3FullAccess`
3. Open the user → **Security credentials** → **Create access key** → **Local code**
4. Copy the **Access key ID** and **Secret access key**.

**Never paste these keys in your code or notebook.** If they end up on GitHub, bots find them within minutes and can run up a huge bill on your account. Instead, set them in the terminal **before** starting Jupyter:

```bash
export AWS_ACCESS_KEY_ID=your-access-key-id
export AWS_SECRET_ACCESS_KEY=your-secret-access-key
export AWS_DEFAULT_REGION=eu-north-1
jupyter notebook
```

`boto3` (AWS's Python library) finds them automatically.

### 9c. Run the consumer

Open `notebooks/KafkaConsumer.ipynb`, set `KAFKA_IP` and `BUCKET_NAME`, and run it.

```python
consumer = KafkaConsumer(
    "demo",
    bootstrap_servers=[f"{KAFKA_IP}:9092"],
    group_id="s3-writer",
    auto_offset_reset="earliest",
    value_deserializer=lambda x: loads(x.decode("utf-8")),
)
```

- `value_deserializer`: the opposite of the producer's serializer. Bytes → text → Python dict.
- `group_id`: gives this consumer a name, so Kafka remembers how far it has read. **This is what makes "if the consumer stops, no data is lost" work.** Without a `group_id`, a restarted consumer only reads new messages and skips anything sent while it was down.
- `auto_offset_reset="earliest"`: the first time this group connects, start from the oldest stored message.

Then save each message to S3:

```python
s3 = boto3.client("s3")

for message in consumer:
    s3.put_object(
        Bucket=BUCKET_NAME,
        Key=f"google-stocks/stock_{message.offset}.json",
        Body=json.dumps(message.value),
    )
```

Each message becomes one file, named after its **offset**, so every name is unique.

Open your bucket in the AWS Console: a `google-stocks/` folder fills up with `stock_0.json`, `stock_1.json`, ...

**Try this:** stop the consumer, let the producer keep running for a minute, then start the consumer again. It catches up on everything it missed. That's Kafka keeping your data safe.

---

## Step 10: Clean up

AWS charges for running machines and stored data.

- **Stop** the producer and consumer notebooks.
- **Stop Kafka:** `Ctrl + C` in the broker terminal.
- **Stop or terminate the EC2 instance:** EC2 → Instances → select it → **Instance state**.
  - **Stop:** keeps the disk, you can start it again later.
  - **Terminate:** deletes everything.
- **Delete the S3 files** if you don't need them.
- **Deactivate the IAM access key** if you won't use it again.

> When you stop and start an EC2 instance, its **public IP changes**. You'll need to update `advertised.listeners` (Step 4a) and `KAFKA_IP` in both notebooks.

---

## Common problems

| Problem | Likely cause | Fix |
|---------|--------------|-----|
| Kafka crashes on start, or the server freezes | Not enough memory | Run `export KAFKA_HEAP_OPTS="-Xmx256M -Xms128M"` before starting (Step 5a) |
| Python can't connect, or `NoBrokersAvailable` | Port 9092 blocked, or wrong IP | Check the security group allows 9092 from your IP. Check `advertised.listeners` uses the **public** IP |
| It worked yesterday, not today | EC2 got a new public IP after a restart | Update `advertised.listeners` and `KAFKA_IP` |
| Topic is gone after a restart | Data was in `/tmp` | Set `log.dirs` to a permanent folder (Step 4b) |
| `Permissions 0644 for '*.pem' are too open` | Key file readable by others | `chmod 400 kafka-stock-market-project.pem` |
| Consumer misses messages sent while it was off | No `group_id` | Add `group_id` to the consumer (Step 9c) |
| `NoCredentialsError` from boto3 | AWS keys not set | `export` them before starting Jupyter (Step 9b) |

---

## Summary

- **Kafka** is a distributed event store: it saves events in order, across many machines, so nothing is lost.
- **Producers** send events, **brokers** store them, **consumers** read them. **Topics** group similar events.
- Kafka sits **in the middle**, so apps don't depend on each other, and a consumer that stops can catch up later (events are kept 7 days by default).
- In this project:
  1. Rented a server (**EC2**) and controlled it with **SSH**
  2. Installed **Kafka** to turn it into a broker (with **KRaft**, no ZooKeeper)
  3. Pointed `advertised.listeners` to the **public IP** and limited the **memory**
  4. Created the topic `demo`
  5. Sent stock data from a **Python producer**
  6. Read it with a **Python consumer** and saved each event to **S3**

In a real setup you'd add more brokers (a cluster), a replication factor of 3, encryption, and authentication. But the moving parts are the same as here.
