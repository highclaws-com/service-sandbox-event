# Sandbox Event Service

A notification event service built with Python and FastAPI. This service acts as a relay to the Hermes API and provides persistent tracking for events such as cronjob states (unread messages, watching status) using PostgreSQL.

## Setup

Ensure you have the following environment variables set:
- `DB_CONN_INFO`: PostgreSQL connection string
- `HERMES_API_BASE_URL`: Base URL for the Hermes API
- `HERMES_API_KEY`: (Optional) API key for Hermes API authorization
