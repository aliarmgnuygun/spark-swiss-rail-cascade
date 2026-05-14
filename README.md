# spark-swiss-rail-cascade

Cascade Delay Propagation Analysis in Swiss Rail Transport using Apache Spark Structured Streaming.

**Status:** Early development — initial scaffold. API ingestion is the first milestone.

## Goal

Analyze how delays propagate across Switzerland's rail network and compute a **Cascade Amplification Score (CAS)** per transfer node using real-time SBB GTFS-RT data.

## Architecture (target)

```
SBB GTFS-RT Feed  →  Spark Structured Streaming  →  Delta Lake  →  Plotly Dash
```

## Project Structure

```
spark-swiss-rail-cascade/
├── src/
│   ├── streaming/        # GTFS-RT ingestion, Spark streaming, CAS computation
│   └── dashboard/        # Plotly Dash app
├── notebooks/            # Exploration & validation
├── data/
│   ├── static/           # GTFS Static files (gitignored content)
│   └── delta_tables/     # Local Delta Lake output (gitignored content)
├── requirements.txt
├── .env.example
└── .gitignore
```

## Setup

```bash
# 1. Clone
git clone https://github.com/aliarmgnuygun/spark-swiss-rail-cascade.git
cd spark-swiss-rail-cascade

# 2. Virtual environment
python -m venv venv
# Windows
venv\Scripts\activate
# macOS/Linux
source venv/bin/activate

# 3. Dependencies
pip install -r requirements.txt

# 4. Configure
cp .env.example .env
# Then edit .env with your SBB GTFS-RT API key
# Register at https://opentransportdata.swiss to get one
```

## Roadmap

- [ ] **M1:** Fetch and parse GTFS-RT feed (one-shot, no Spark yet)
- [ ] **M2:** Continuous polling every 30s, write raw JSON to disk
- [ ] **M3:** Load GTFS Static files (stops, transfers, routes)
- [ ] **M4:** Spark Structured Streaming pipeline with stream-to-static join
- [ ] **M5:** CAS computation via sliding window
- [ ] **M6:** Delta Lake sink
- [ ] **M7:** Plotly Dash dashboard
