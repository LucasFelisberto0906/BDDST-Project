# Historical Batch Layer – Architectural Decisions

## ADR-001: Distributed Historical Storage Using HDFS

**Status:** Implemented and verified.

**Decision:** Use HDFS with three DataNodes and a replication factor of three.

**Rationale:** HDFS provides distributed storage, horizontal scaling capabilities and block-level redundancy. It also integrates directly with Apache Spark.

**Evidence:** HDFS filesystem verification reported a healthy filesystem, three live replicas for every validated block, and no missing or corrupted blocks.

**Trade-offs:**
- Replication increases physical storage requirements.
- Small files introduce metadata overhead.
- The single NameNode remains a potential single point of failure.
- Recovery following a DataNode failure has not been experimentally verified.

## ADR-002: Distributed Batch Processing Using Spark SQL

**Status:** Implemented and verified.

**Decision:** Use Spark SQL through the PySpark DataFrame API for historical data processing.

**Rationale:** Spark provides distributed transformations, aggregations and joins without requiring the complete dataset to be processed on a single machine.

**Evidence:** Six months of historical data were successfully processed using two executors running on separate Spark workers.

**Trade-offs:**
- Distributed execution introduces scheduling and communication overhead.
- Small datasets may be processed more efficiently using local tools such as Pandas.
- The current workload demonstrates distributed execution but does not establish quantitative scalability improvements.
- The single Spark master introduces an availability limitation.

## ADR-003: Raw JSON and Processed Parquet

**Status:** Implemented and verified.

**Decision:** Store retrieved API records as JSON and transformed analytical records as Parquet with Snappy compression.

**Rationale:** JSON preserves the structure of retrieved source records and supports reprocessing. Parquet provides columnar storage suitable for analytical queries and downstream machine-learning workloads.

**Evidence:**
- Raw historical storage: 24,591,083 bytes.
- Processed historical storage: 417,818 bytes.
- Combined storage reduction: 98.30%.

**Trade-offs:**
- JSON is relatively verbose and less efficient for analytical queries.
- Parquet is not directly human-readable.
- The observed storage reduction combines aggregation, attribute selection, filtering, joins and encoding. It is not a compression-only benchmark.

## ADR-004: Partitioning by Electricity Bidding Zone

**Status:** Implemented and verified.

**Decision:** Partition the processed Parquet dataset by PriceArea.

**Rationale:** DK1 and DK2 represent distinct electricity bidding zones and are natural filtering dimensions for historical analysis and downstream applications.

**Trade-offs:**
- Partition pruning can reduce unnecessary data reads for region-specific queries.
- Two geographical partitions provide limited partition granularity.
- Additional temporal partitioning may become beneficial as historical data volumes increase.
- Query performance improvements have not been independently benchmarked.

## ADR-005: Hourly Temporal Alignment and Inner Joins

**Status:** Implemented and verified.

**Decision:** Convert electricity prices to hourly averages, align weather observations with the corresponding hourly intervals and integrate datasets using inner joins on PriceArea and HourUTC.

**Rationale:** A consistent hourly resolution enables the combined analysis of electricity prices, consumption, renewable production and weather conditions.

**Evidence:** The final dataset contains 8,589 records out of 8,786 expected hourly records, corresponding to 97.76% temporal coverage. Independent validation confirmed zero duplicate composite keys and zero null-containing records.

**Trade-offs:**
- Inner joins exclude incomplete hourly observations.
- Missing intervals may affect time-series analysis and machine-learning models.
- Individual weather stations are geographical proxies for entire bidding zones.
- Weather interval alignment depends on the interpretation of DMI observation timestamps.

## ADR-006: Configurable and Paginated API Ingestion

**Status:** Implemented and verified.

**Decision:** Use configurable date ranges, API pagination, request retries and configurable local output directories.

**Rationale:** Pagination supports larger historical retrievals, while retries improve resilience to transient API failures. Configurable output directories enable isolated testing without overwriting existing datasets.

**Evidence:** Successful retrieval of 61,298 raw records covering six months, followed by a successful isolated one-day ingestion test containing 336 records.

**Trade-offs:**
- Sequential API retrieval limits ingestion throughput.
- Accumulating responses in memory limits scalability for substantially larger datasets.
- Retry handling does not guarantee successful recovery from persistent API failures.
- Incremental ingestion and checkpoint-based recovery are potential future improvements.

## ADR-007: Automated Pipeline Execution

**Status:** Implemented and verified.

**Decision:** Automate ingestion, HDFS upload, Spark processing and independent validation using reusable shell scripts.

**Rationale:** Automation reduces manual intervention, improves repeatability and simplifies collaboration between project members.

**Evidence:** Successful execution of the complete four-stage historical pipeline.

**Trade-offs:**
- Current scripts depend on the existing Kubernetes infrastructure and expected service names.
- Historical outputs are overwritten rather than versioned.
- The pipeline does not provide transactional guarantees across all processing stages.
- Production deployment would benefit from workflow scheduling, monitoring, versioned datasets and automated recovery.

## Overall Assessment

The historical batch architecture demonstrates distributed storage, distributed processing, heterogeneous data integration, automated execution and measurable data-quality results.

The implementation provides a functional foundation for downstream machine-learning and serving components. However, production-grade high availability, formal scalability benchmarking and complete downstream integration remain outside the verified implementation scope.

## ADR-017 — Explicit Schema Definition for Historical Data Processing
Status: Proposed, pending cluster validation.

**Context**

The historical processing pipeline integrates heterogeneous JSON and GeoJSON datasets containing nested structures and different numerical and temporal attributes.

**Decision**

Define explicit Spark schemas using StructType, StructField and ArrayType for each historical data source.

**Alternatives considered**
Automatic schema inference was considered because it simplifies development and facilitates exploratory data analysis.

**Rationale**
Explicit schemas provide predictable data types, reduce schema inference overhead and establish a consistent structure for downstream transformations.

**Consequences**

Schema definitions must be maintained whenever relevant source attributes change. Explicit schemas also require complementary data quality checks to identify missing values and semantic inconsistencies.