# PySpark Structured Streaming Deduplication and Late Data Handling Pipeline

## Project Objective

This project builds an optimized PySpark Structured Streaming pipeline that processes real-time transaction events, removes duplicate records, handles late-arriving data using event-time watermarking, and writes curated outputs into Bronze, Silver, and Gold layers.

## Business Problem

Real-time transaction systems often receive duplicate, delayed, invalid, and out-of-order events due to retries, network latency, and upstream system delays. This project demonstrates how a data engineer can build a reliable streaming data pipeline that produces clean analytics-ready data.

## Architecture

```text
JSON Transaction Generator
        ↓
File Streaming Source
        ↓
Bronze Layer
Raw transaction events
        ↓
Silver Layer
Validation + Watermarking + Deduplication
        ↓
Gold Layer
Merchant-level transaction aggregations