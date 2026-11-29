# WildFire: wildfire risk for 16 Azerbaijani cities

Daily fire-risk forecasts for the next 30 days (and the next 168 hours) for 16 cities in Azerbaijan. Weather comes from Open-Meteo (ERA5 and ERA5-Land), fire history from NASA FIRMS satellite detections. A GitHub Actions job scores fresh forecasts every morning and the dashboard updates on its own.

Live dashboard: https://manheim666.github.io/Wildfire/

The project is six notebooks run in order, plus a small `src/` package they all import. It runs on Google Colab or locally without changes.

## Results

The daily fire model is CatBoost tuned with Optuna, chosen from 14 models on 184 features. Data is split by time: train before 2024, validation 2024, test from 2025. The test set was not used for training, tuning or picking the threshold.

| Test set (2025 onward, 7,872 city-days) | |
|---|---|
| ROC-AUC | 0.89 |
| PR-AUC | 0.42 |
| Recall on fire days | 0.80 (455 of 569) |
| Precision | 0.26 |
| F1 | 0.40 |
| Threshold | 0.44 |
| Train vs validation F1 gap | 0.01 |

Fire days are rare (about one in twelve), so the threshold was picked on the validation set to catch at least 70% of fires and then maximise F2. That costs precision: about three in four alerts are false alarms. Missing a fire is worse than a false alarm here, so we accepted that. The full numbers are in `models/wildfire/model_manifest.json`.

What "fire risk" means: the probability that FIRMS detects any hotspot within 20 km of the city that day. It is not a prediction of burned area or severity. Weather forecast error grows over the 30 days, and days 1 to 7 are the most reliable.

## Pipeline

```
NB1  Data ingestion        Open-Meteo + FIRMS + GEE, re-downloads only data older than 24 h
      ↓  master_daily, master_hourly, weather_hourly (.parquet)
NB2  EDA and features      FWI, VPD, lags, rolling stats, Prophet residuals
      ↓  engineered_daily, engineered_hourly (.parquet)
      ├──────────────────────────────┐
NB3  Weather forecasts            NB4  Fire detection
     Prophet + XGBoost,                14 models, Optuna, SHAP,
     30 days and 168 hours             time split, calibration
      └──────────────┬───────────────┘
NB5  30-day risk and maps   Folium and Plotly
      ↓
NB6  Climate report         trends and comparisons

src/  config, features, modeling, evaluation, visualization, utils
```

### NB1: data ingestion (`01_Data_Ingestion.ipynb`, about 5 to 15 min with cache)

- Weather: Open-Meteo archive, hourly from 2012, plus the 16-day forecast. Nine variables: temperature, humidity, rain, wind speed and direction, pressure, solar radiation, soil temperature, soil moisture.
- Fires: NASA FIRMS CSVs from MODIS C6.1, SUOMI-NPP VIIRS, J1 VIIRS and J2 VIIRS, turned into a yes/no label per city per day within 20 km.
- Geography: elevation from Open-Elevation with slope derived from it; land cover, population and roads from reference CSVs; NDVI and NDBI from Google Earth Engine, with a CSV fallback.
- It reads the local parquet cache first, then the old `merged.csv`, and only then calls the APIs (with retries). Files are written to `.tmp.parquet` and renamed, so a crash cannot leave a half-written file.
- Writes `master_daily`, `master_hourly`, `weather_hourly`, `fires_daily`, `cities` and `static_geography` parquet files.

### NB2: EDA and feature engineering (`02_EDA_FeatureEngineering.ipynb`, about 3 to 5 min)

- Per-city checks for missing values, duplicates and types; summary stats, distributions, correlations, seasonal and daily cycles.
- Welch's t-test of fire-day against non-fire-day weather in each city.
- Features: the FWI family (FFMC, DMC, DC, ISI, BUI, FWI), VPD, dew point, heat index, a drought proxy, dry-spell length, extreme-temperature flags, lags of 1 to 30 days, rolling stats over 3, 7, 14 and 30 days, Prophet seasonal residuals, cyclical calendar encodings, past fire counts, vegetation interactions and anomalies.
- Outliers counted per city and feature with IQR, then winsorised at the 1st and 99th percentiles.
- Writes `engineered_daily.parquet`, `engineered_hourly.parquet`, per-city profiles and correlation heatmaps.

### NB3: weather forecasting (`03_Weather_TimeSeries.ipynb`, about 60 to 120 min)

- Daily: Prophet (yearly and weekly seasonality, Azerbaijani holidays) and XGBoost (recursive multi-step with lag features), blended with a weight fitted per city and variable on a holdout.
- Hourly: Prophet with daily seasonality and XGBoost on hourly lags.
- Ridge, ElasticNet, random forest, ExtraTrees, HistGBR, XGBoost, LightGBM and CatBoost are compared by MAE and RMSE on the last 30 days (daily) and last 168 hours (hourly).
- 128 model bundles (16 cities × 8 variables). Writes `weather_forecast_30d.parquet`, `weather_forecast_168h.parquet` and `weather_leaderboard.csv`.

### NB4: fire detection (`04_Wildfire_Detection.ipynb`, about 10 to 20 min)

- Drops near-constant columns and one of each pair with correlation above 0.95.
- 14 models in the last run: eight base models with class weights (XGBoost, CatBoost, LightGBM, random forest, ExtraTrees, HistGBC, an MLP and a balanced random forest), Optuna-tuned XGBoost, CatBoost and LightGBM (100 trials each, `scale_pos_weight` capped at 1.5×), and three ensembles (soft voting over the top three, stacking, and a blend weighted by each model's role).
- They are ranked by `0.6 × recall + 0.4 × F1`. Tuned CatBoost came first; the soft-voting ensemble was within 0.001 of it.
- Isotonic calibration on the validation set, so the scores can be read as probabilities.
- Train and validation F1 are printed for every model, and a gap above 0.15 is flagged.
- SHAP TreeExplainer and a top-25 feature chart.
- Writes `models/wildfire/best_fire_model.joblib`, `reports/metrics/fire_leaderboard.csv` and the SHAP plots.

### NB5: risk prediction and dashboard (`05_Risk_Prediction_Dashboard.ipynb`, about 2 to 5 min)

- Rebuilds the NB2 features on forecast weather, with recent history standing in for the lags.
- Four risk levels: Low (under 15%), Moderate (15 to 35%), High (35 to 60%), Extreme (over 60%).
- A Folium map for each forecast date with coloured markers and popups, an animated Plotly map with a date slider, and separate weather maps for temperature, humidity, wind and rain.
- Writes `wildfire_risk_30d.parquet` and `reports/maps/*.html`.

### NB6: climate report (`06_Climate_Report.ipynb`, about 1 to 2 min)

Compares the forecast period with the same period last year and with the 2015 to 2024 average, plots long-term trends (yearly temperature, extreme heat days, rain, fire counts), lists which cities are getting riskier and why, and ends with a short summary for a non-technical audience. Writes `reports/figures/climate_*.png` and `reports/metrics/climate_summary.csv`.

## The `src/` package

```python
from src.config import ROOT, PROCESSED, CITIES, TARGET_COL, ...
from src.features import add_calendar_features, build_lag_features, compute_vpd, ...
from src.evaluation import fire_metrics, find_optimal_threshold, build_fire_leaderboard
from src.visualization import plot_confusion_matrix, plot_pr_curves, plot_feature_importance
```

| Module | What is in it |
|--------|---------------|
| `config.py` | paths, constants, city coordinates, column lists: `detect_project_root()`, `ensure_dirs()`, `CITIES`, `TARGET_COL`, `DROP_COLS`, `RANDOM_SEED` |
| `features.py` | feature builders: calendar, lags, rolling, FWI proxy, VPD, dew point, heat index, fire history, anomalies |
| `modeling.py` | `get_weather_models()`, `get_fire_models()` |
| `evaluation.py` | `fire_metrics()`, `find_optimal_threshold()`, `build_fire_leaderboard()`, `weather_metrics()` |
| `visualization.py` | confusion matrix, PR curves, feature importance, leaderboard plots |
| `utils.py` | `load_parquet_safe()`, `save_model()`, `load_model()` |
| `prediction_pipeline.py` | the 30-day scoring pipeline as plain Python, from features to output files |
| `dashboard_export.py` | JSON and CSV export for the dashboard |
| `validation.py` | checks on the pipeline outputs |

## Running it

Google Colab: upload the project to Drive as `/MyDrive/WildFire_Data/`, open a notebook and run the first cell. It mounts Drive, finds the project folder and creates the directories. Then run NB1 to NB6 in order. To use a different folder:

```python
import os; os.environ["WILDFIRE_ROOT"] = "/content/drive/MyDrive/path/to/WildFire_Data"
```

Locally:

```bash
cd Wildfire
pip install -r requirements.txt
git lfs install && git lfs pull
jupyter lab notebooks/
```

Each notebook finds the project root by walking up from its own folder, or uses `WILDFIRE_ROOT` if set. Missing packages are installed in the first code cell.

From the command line:

```bash
python run_pipeline.py                            # all six notebooks
python run_pipeline.py --mode train               # NB1 to NB4
python run_pipeline.py --mode predict             # NB5 and NB6
python run_pipeline.py --mode predict --script    # plain Python, no notebooks (fast)
python run_pipeline.py --retune                   # force Optuna to tune again
python run_pipeline.py --skip-shap                # skip SHAP in NB4
python run_pipeline.py --validate                 # check the outputs afterwards
```

`WILDFIRE_RETUNE=1` and `WILDFIRE_SKIP_SHAP=1` do the same as the last two flags.

Large files go through Git LFS (see `.gitattributes`): models (`*.pkl`, `*.joblib`, `*.h5`, `*.pt`, `*.pth`) and the parquet and CSV files under `data/`, `outputs/` and `reports/`. The JSON and CSV files in `docs/data/` are kept as plain text so GitHub Pages can serve them.

## Repository layout

```
notebooks/        the six notebooks, run 01 to 06
src/              shared package (above)
models/wildfire/  daily and hourly CatBoost models (.joblib, plus .json for the daily job),
                  manifests with threshold, features and metrics, feature column lists
dashboard/        the web dashboard (HTML, JS, CSS)
docs/             copy of the dashboard served by GitHub Pages, with docs/data/*.json
scripts/          update_forecast.py (daily job), validate_pipeline_outputs.py,
                  threshold_analysis.py, generate_presentation_outputs.py
run_pipeline.py   command-line runner
```

The notebooks also create `data/` (raw, processed and reference files), `outputs/` (forecasts and risk tables) and `reports/` (figures, maps, leaderboards). Everything in those folders and in `models/` is produced by code.

## Daily update

`.github/workflows/update_forecast.yml` runs every day at 03:00 UTC (07:00 in Baku) and can be started by hand from the Actions tab. It downloads fresh hourly weather for the 16 cities, applies the CatBoost models in `models/wildfire/`, scores 30-day daily risk and 168-hour hourly risk, writes the JSON files in `docs/data/`, and commits them.

`.github/workflows/pages.yml` deploys `docs/` to GitHub Pages after each push to `main`, after checking that the files are real HTML and not LFS pointers.

The scheduled job used to fail now and then. Four things were fixed: checkout now uses `persist-credentials: true` so the push works; the forecast script retries when Open-Meteo times out; it stops with an error if a model file is missing; and the pull before pushing uses `--ff-only`, so it never makes merge commits.

Repository settings the workflows need: Pages source set to GitHub Actions (Settings → Pages), and workflow permissions set to read and write (Settings → Actions → General). The `github-pages` environment is created on the first deploy.

## Cities

Fire labels count detections within 20 km of each city centre.

| City | Lat | Lon | Notes |
|---|---:|---:|---|
| Baku | 40.409 | 49.867 | capital, most urban, highest fire rate in the data |
| Shabran | 41.206 | 48.987 | large wildfires in 2021 and 2022 |
| Ganja | 40.683 | 46.361 | western highlands, regional centre |
| Mingachevir | 40.764 | 47.060 | central lowland by the Kura River and the reservoir |
| Shirvan | 39.932 | 48.930 | dry Kura-Araz lowland |
| Lankaran | 38.752 | 48.848 | subtropical south coast |
| Shaki | 41.198 | 47.169 | northern foothills, forest and mountains |
| Nakhchivan | 39.209 | 45.412 | exclave, arid continental climate |
| Yevlakh | 40.618 | 47.150 | dry central plains |
| Quba | 41.361 | 48.526 | northern mountains |
| Khachmaz | 41.464 | 48.806 | northeast coast on the Caspian |
| Gabala | 40.998 | 47.847 | highest of the 16, heavily forested |
| Shamakhi | 40.630 | 48.641 | mountain plateau |
| Jalilabad | 39.209 | 48.299 | southern farmland |
| Barda | 40.374 | 47.127 | Karabakh, central lowland |
| Zaqatala | 41.630 | 46.643 | northwestern foothills, lowest fire rate in the data |

## Data sources

| Source | Data | Access | Notes |
|--------|------|--------|-------|
| Open-Meteo archive | hourly weather from 2012 | free, no key | ERA5 and ERA5-Land, 9 variables |
| Open-Meteo forecast | hourly weather 16 days ahead | free, no key | updated daily |
| NASA FIRMS | active fire detections | free archive CSVs | MODIS C6.1 and VIIRS C2; confidence at least "n" (VIIRS) or 30 (MODIS) |
| Open-Elevation | elevation | free, no key | slope from a 1 km cross of four neighbours |
| Google Earth Engine | MODIS burned area, Sentinel-2 NDVI and NDBI | free account | CSV fallback |
| Reference CSVs | land cover, urban share, population, roads | in the repo | fixed per city |

## Terms

| Term | Meaning |
|------|---------|
| FWI | Fire Weather Index, the Canadian system's overall fire danger rating |
| FFMC | Fine Fuel Moisture Code: dryness of surface litter, high means it ignites easily |
| DMC | Duff Moisture Code: dryness of the loose organic layer a few cm down |
| DC | Drought Code: deep soil dryness over weeks |
| ISI | Initial Spread Index: expected spread rate, from wind and FFMC |
| BUI | Buildup Index: fuel available to burn, from DMC and DC |
| VPD | vapour pressure deficit, how far the air is from saturation; higher means drier |
| FIRMS | NASA's near-real-time fire detection from MODIS (about 1 km) and VIIRS (about 375 m) |
| NDVI / NDBI | satellite indices for vegetation greenness and built-up area |
| PR-AUC | area under the precision-recall curve, more informative than accuracy when positives are rare |
| SMOTE | creates synthetic examples of the rare class |
| SHAP | per-prediction feature contributions based on Shapley values |
| Isotonic calibration | maps scores to probabilities that match observed frequencies |
| ERA5-Land | ECMWF land reanalysis at 9 km |
