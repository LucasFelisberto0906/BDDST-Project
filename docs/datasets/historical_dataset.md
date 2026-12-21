# Historical Dataset

## 1. Data Sources

The historical batch pipeline integrates electricity and weather data from two public data providers:

- **Energinet – DayAheadPrices:** Electricity prices at 15-minute resolution for the DK1 and DK2 bidding zones.
- **Energinet – ProductionConsumptionSettlement:** Hourly electricity consumption and production.
- **DMI – Meteorological Observations:** Hourly temperature and wind speed observations.

DMI stations 06120 and 06188 are used as representative weather stations for DK1 and DK2, respectively. Individual weather stations are geographical proxies rather than measurements covering the entire bidding zone.

## 2. Dataset Characteristics

The evaluated historical period covers 1 June to 30 November 2026, using Danish local dates.

| Raw dataset | Records |
|---|---:|
| Electricity prices | 35,144 |
| Production and consumption | 8,786 |
| Temperature observations | 8,591 |
| Wind speed observations | 8,777 |
| Total | 61,298 |

The raw data is stored as eight JSON files in HDFS.

## 3. Processed Dataset Schema

The processed dataset contains one record per bidding zone and matched UTC hour.

| Attribute | Data type | Description |
|---|---|---|
| PriceArea | String | DK1 or DK2 |
| HourUTC | Timestamp | Start of the hourly interval in UTC |
| AvgPriceDKK | Double | Average hourly electricity price in DKK/MWh |
| AvgPriceEUR | Double | Average hourly electricity price in EUR/MWh |
| GrossConsumptionMWh | Double | Hourly electricity consumption |
| WindProductionMWh | Double | Aggregated wind electricity production |
| SolarProductionMWh | Double | Aggregated solar electricity production |
| TemperatureC | Double | Hourly mean temperature in degrees Celsius |
| WindSpeedMS | Double | Hourly wind speed in metres per second |

The composite key consists of PriceArea and HourUTC.

## 4. Data Quality Evaluation

| Metric | DK1 | DK2 | Total |
|---|---:|---:|---:|
| Expected hourly records | 4,393 | 4,393 | 8,786 |
| Retained records | 4,204 | 4,385 | 8,589 |
| Excluded records | 189 | 8 | 197 |
| Coverage | 95.70% | 99.82% | 97.76% |

Independent Spark validation confirmed that the processed dataset contains no duplicate composite keys and no null values.

An additional examination of the raw weather data identified missing temperature observations as the primary cause of incomplete temporal coverage. Missing wind observations occurred within the same excluded hours.

## 5. Data Quality Trade-offs

An inner-join strategy was selected to retain records containing matching electricity prices, production, consumption and weather observations.

This approach ensures complete attributes within retained records without introducing artificial values through imputation. However, it reduces temporal coverage and creates gaps in the historical time series.

The original ingestion date boundaries also resulted in one unmatched initial hour per bidding zone. The ingestion implementation was subsequently corrected using timezone-aware date conversion and verified through an isolated one-day ingestion test containing 336 raw records.

The original six-month dataset was preserved and has not been regenerated using the corrected implementation.

## 6. Storage and Downstream Integration

Raw data location:

`hdfs://namenode:9000/data/danish-electricity-intelligence/raw/historical`

Processed data location:

`hdfs://namenode:9000/data/danish-electricity-intelligence/processed/historical`

The processed dataset uses Apache Parquet with Snappy compression and partitioning by PriceArea.

The dataset provides a foundation for historical analytics, machine-learning training and serving-layer integration.

Downstream machine-learning components must account for missing hourly intervals, use chronological training and evaluation splits, and avoid using observed variables that would not be available at prediction time.