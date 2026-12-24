# SportSphere — Cloud-Based Sports Event Management & Ticketing Platform

SportSphere is a cloud-native sports event management, tournament registration, and digital ticketing platform built with **Python + Flask**, **Boto3**, **Amazon DynamoDB**, **Amazon SNS**, **AWS IAM Roles**, and **Amazon EC2**.

---

## 1. Problem Statement

As sports events grow in scale and complexity, managing team registrations, ticket sales, and match-day logistics manually leads to overselling, deployment bottlenecks, lack of real-time notifications, and security risks. SportSphere automates seat allocation, enforces least-privilege IAM access, delivers instant SNS notifications, and runs seamlessly in both **AWS Cloud Mode** and **Local Demo Mode**.

---

## 2. Key Features

- **Sports Event Catalog & Live Filtering:** Search and filter fixtures by sport, status (`live`, `upcoming`, `sold_out`, `completed`), city, and price/popularity.
- **Atomic Digital Ticketing:** Tiered seat selection (`General Admission`, `VIP Club Lounge`, etc.) with 5% platform fee calculation, unique stadium gate codes, and seat release on cancellation.
- **Team & Athlete Registration Portal:** Squads and athletes can register for open tournaments, track approval status (`pending`, `approved`, `rejected`), or withdraw entries.
- **Organizer & Cloud Operations Dashboard:**
  - Full Event CRUD (`POST`, `PUT`, `DELETE /api/events`)
  - Team Registration approval/rejection workflow
  - Stadium Gate Check-In verification
  - Amazon SNS Broadcast Dispatcher & Live Notification Feed
  - Concurrent Load Benchmark (`POST /api/admin/load-test`) for P50/P95 latency analysis
- **Dual Execution Modes:**
  - **AWS Mode:** Uses Amazon DynamoDB + Amazon SNS via Boto3 and EC2 IAM Instance Profile.
  - **Local Demo Mode:** Automatically falls back to persistent JSON storage in `instance/demo_data.json` with simulated SNS delivery when AWS credentials/resources are unavailable.

---

## 3. Technology Stack

| Layer | Technology |
| :--- | :--- |
| **Backend** | Python 3.10+, Flask 3.x, Gunicorn |
| **AWS SDK** | Boto3, Botocore |
| **Frontend** | HTML5, CSS3, Vanilla JavaScript (ES6+) |
| **Database** | Amazon DynamoDB (AWS) / JSON persistence (Local Demo) |
| **Notifications** | Amazon SNS (AWS) / Simulated SNS Feed (Local Demo) |
| **Security & Auth** | AWS IAM Roles & EC2 Instance Profiles, Werkzeug PBKDF2 password hashing, HTTPOnly session cookies |
| **Compute Hosting** | Amazon EC2 (Ubuntu / Amazon Linux 2023) |

---

## 4. Project Folder Structure

```text
sportsphere cloud based sports event management and ticketing platform/
├── app.py                  # Single-file Flask backend, Boto3 DynamoDB/SNS integration & local store
├── requirements.txt        # Python dependencies (Flask, Boto3, python-dotenv, gunicorn)
├── iam-policy.json         # Least-privilege IAM policy for DynamoDB & SNS
├── .env.example            # Non-secret environment variable template
├── .gitignore              # Excludes .venv, .env, __pycache__, instance/demo_data.json
├── README.md               # Architecture, setup, and AWS deployment guide
├── templates/
│   ├── base.html           # Shared responsive layout & navigation
│   ├── index.html          # Landing page, featured events & SNS subscription
│   ├── events.html         # Searchable & filterable events explorer
│   ├── event_detail.html   # Tier selector & digital pass checkout
│   ├── tickets.html        # User's digital ticket passes & cancellation
│   ├── register_team.html  # Team & athlete tournament registration portal
│   ├── dashboard.html      # Organizer CRUD, gate check-in, SNS & load test
│   └── auth.html           # Sign in, sign up & 1-click demo accounts
├── static/
│   ├── css/style.css       # Dark stadium UI theme & responsive grid
│   ├── js/script.js        # Frontend API controller & toast notifications
│   └── images/             # Stadium & sport banner visuals
└── instance/
    └── demo_data.json      # Auto-seeded persistent local demo database
```

---

## 5. Application Architecture

1. **Client Tier:** Responsive HTML5/CSS3/JS pages communicate with Flask REST APIs (`/api/*`).
2. **Application Tier (EC2 / Flask):** `app.py` handles routing, RBAC (`spectator`, `athlete`, `organizer`), input validation, and telemetry.
3. **Data Tier (Amazon DynamoDB):** Stores users, events (with embedded tiers), bookings, registrations, and notification logs.
4. **Messaging Tier (Amazon SNS):** Publishes welcome messages, booking confirmations, cancellations, gate check-ins, and organizer broadcasts.
5. **Security Tier (AWS IAM):** EC2 assumes an IAM Role via Instance Profile; Boto3 uses the default credential chain with zero hardcoded keys.

---

## 6. DynamoDB Table Design

Create the following 5 on-demand (`PAY_PER_REQUEST`) tables in your target AWS region (default `us-east-1`):

| Table Name | Partition Key | Sort Key | Notes |
| :--- | :--- | :--- | :--- |
| `SportSphere_Events` | `event_id` (S) | — | Stores event metadata, venue, status, and ticket tiers |
| `SportSphere_Bookings` | `user_id` (S) | `booking_id` (S) | Enables efficient per-user booking queries, seat numbers, and gate codes |
| `SportSphere_Registrations` | `event_id` (S) | `registration_id` (S) | Stores team/athlete tournament entries grouped by event |
| `SportSphere_Users` | `email` (S) | — | Stores user profiles, PBKDF2 password hashes, and roles |
| `SportSphere_Notifications` | `notification_id` (S) | — | Audit log of SNS alerts and broadcasts |

### AWS CLI Table Creation Commands

```bash
aws dynamodb create-table --table-name SportSphere_Events \
  --attribute-definitions AttributeName=event_id,AttributeType=S \
  --key-schema AttributeName=event_id,KeyType=HASH --billing-mode PAY_PER_REQUEST

aws dynamodb create-table --table-name SportSphere_Bookings \
  --attribute-definitions AttributeName=user_id,AttributeType=S AttributeName=booking_id,AttributeType=S \
  --key-schema AttributeName=user_id,KeyType=HASH AttributeName=booking_id,KeyType=RANGE --billing-mode PAY_PER_REQUEST

aws dynamodb create-table --table-name SportSphere_Registrations \
  --attribute-definitions AttributeName=event_id,AttributeType=S AttributeName=registration_id,AttributeType=S \
  --key-schema AttributeName=event_id,KeyType=HASH AttributeName=registration_id,KeyType=RANGE --billing-mode PAY_PER_REQUEST

aws dynamodb create-table --table-name SportSphere_Users \
  --attribute-definitions AttributeName=email,AttributeType=S \
  --key-schema AttributeName=email,KeyType=HASH --billing-mode PAY_PER_REQUEST

aws dynamodb create-table --table-name SportSphere_Notifications \
  --attribute-definitions AttributeName=notification_id,AttributeType=S \
  --key-schema AttributeName=notification_id,KeyType=HASH --billing-mode PAY_PER_REQUEST
```

---

## 7. IAM Role & Least-Privilege Policy

Attach the policy in `iam-policy.json` (replacing `ACCOUNT_ID` with your 12-digit AWS account ID) to an **EC2 IAM Role** (`SportSphere-EC2-Role`), and attach that role as the **Instance Profile** on your EC2 instance.

- Grants only required `dynamodb:*` actions on the 5 `SportSphere_*` tables.
- Grants only `sns:Publish`, `sns:Subscribe`, and `sns:GetTopicAttributes` on `SportSphere-EventAlerts`.
- **Never** hardcode `AWS_ACCESS_KEY_ID` or `AWS_SECRET_ACCESS_KEY` in code or `.env`.

---

## 8. Amazon SNS Topic Configuration

```bash
aws sns create-topic --name SportSphere-EventAlerts
```

Copy the returned Topic ARN into `SNS_TOPIC_ARN` in your environment configuration.

---

## 9. Local Installation & Running

```bash
python -m venv .venv
# Windows PowerShell:
.\.venv\Scripts\Activate.ps1
# Linux / macOS:
# source .venv/bin/activate

pip install -r requirements.txt
python app.py
```

Open `http://127.0.0.1:5000` in your browser.

### Demo Accounts (Seeded Automatically)

| Role | Email | Password |
| :--- | :--- | :--- |
| **Organizer** | `admin@sportsphere.io` | `Admin@2026` |
| **Spectator** | `fan@sportsphere.io` | `Fan@2026` |
| **Athlete** | `captain@sportsphere.io` | `Athlete@2026` |

---

## 10. AWS EC2 Deployment Steps

1. Launch an **Amazon Linux 2023** or **Ubuntu 22.04+** EC2 instance (`t3.small` or `t3.micro`) with security group allowing HTTP (80/443) and SSH (22).
2. Attach the `SportSphere-EC2-Role` IAM Instance Profile to the EC2 instance.
3. SSH into the instance, clone the repository, and create `.venv`:
   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt
   ```
4. Configure non-secret environment variables (copy `.env.example` to `.env` and set `APP_MODE=aws`, `AWS_REGION`, `SNS_TOPIC_ARN`, and a strong `FLASK_SECRET_KEY`).
5. Run with Gunicorn:
   ```bash
   gunicorn -w 4 -b 0.0.0.0:5000 app:app
   ```
   (Recommended: place Nginx in front as a reverse proxy on port 80/443 with TLS.)

---

## 11. Testing Instructions

- Verify health endpoint: `GET /health`
- Verify cloud/local mode status: `GET /api/system/status`
- Test event filtering (`GET /api/events?sport=Football`), ticket booking (`POST /api/bookings`), cancellation (`POST /api/bookings/<id>/cancel`), team registration (`POST /api/registrations`), and organizer load benchmark (`POST /api/admin/load-test`).
