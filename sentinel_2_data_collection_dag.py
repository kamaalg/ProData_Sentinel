"""
Sentinel-2 Data Collection DAG

This DAG focuses exclusively on collecting Sentinel-2 imagery data and computing
vegetation indices (NDVI, NDWI, EVI) for agricultural parcels.

Features:
- Configurable date range for historical data collection
- Batch processing with progress tracking
- Duplicate detection (skips already processed date/parcel combinations)
- Robust error handling with retries
- Detailed logging
"""

from datetime import datetime, timedelta, timezone
from airflow.decorators import dag, task
from airflow.models import Variable
import os
from sqlalchemy import create_engine, text
from typing import List, Dict, Any, Optional, Tuple
import ee


# =========================
# Configuration
# =========================
# These can be overridden via Airflow Variables
DAYS_BACK = int(Variable.get("sentinel_days_back", default_var=30))
MAX_CLOUD_COVERAGE = int(Variable.get("sentinel_max_cloud", default_var=90))
BATCH_SIZE = int(Variable.get("sentinel_batch_size", default_var=50))
CLOUD_PROB_THRESHOLD = int(Variable.get("sentinel_cloud_prob", default_var=40))
PROCESSED_GEOMS = 'dags/manual_logging/sentinel_processed_geoms.txt' 

# =========================
# Earth Engine Helpers
# =========================
def ensure_ee() -> None:
    """Initialize Earth Engine with project credentials."""
    import json

    # OPTION 1: Use JSON file path (RECOMMENDED)
    # Put your service account JSON file here: ./airflow/dags/ee-credentials.json
    CREDENTIALS_JSON_PATH = "/opt/airflow/dags/ee-cred.json"

    if os.path.exists(CREDENTIALS_JSON_PATH):
        try:
            with open(CREDENTIALS_JSON_PATH, 'r') as f:
                key_data = json.load(f)

            service_account = key_data.get('client_email')
            credentials = ee.ServiceAccountCredentials(service_account, CREDENTIALS_JSON_PATH)
            ee.Initialize(credentials=credentials)
            print(f"✓ Earth Engine initialized with service account: {service_account}")
            return
        except Exception as e:
            print(f"❌ Service account auth failed: {e}")
            raise

    # OPTION 2: Hardcode credentials directly (uncomment this section to use)
    # Copy the content below and paste your actual credentials
    
    CREDENTIALS_DICT = {
                    
                            #creds data in here
                            }

                    

    try:
        # Convert dict to JSON string
        credentials_json_string = json.dumps(CREDENTIALS_DICT)
        credentials = ee.ServiceAccountCredentials(
            CREDENTIALS_DICT['client_email'],
            key_data=credentials_json_string
        )
        ee.Initialize(credentials=credentials)
        print(f"✓ Earth Engine initialized with hardcoded credentials")
        return
    except Exception as e:
        print(f"❌ Hardcoded auth failed: {e}")
        raise


    # If no credentials found, raise error
    raise FileNotFoundError(
        f"❌ Earth Engine credentials not found!\n"
        f"Please place your service account JSON file at: {CREDENTIALS_JSON_PATH}\n"
        f"Or uncomment and fill in the hardcoded credentials section above."
    )


def to_ee_geometry(geom_wkt: str, epsg: int = 3857) -> ee.Geometry:
    """Convert WKT string to Earth Engine Geometry."""
    from shapely import wkt as shapely_wkt
    from shapely.ops import transform as shp_transform
    from shapely.geometry import mapping as shp_mapping
    from pyproj import Transformer

    geom = shapely_wkt.loads(geom_wkt)
    to4326 = Transformer.from_crs(f"EPSG:{epsg}", "EPSG:4326", always_xy=True).transform
    geom4326 = shp_transform(to4326, geom)
    geojson = shp_mapping(geom4326)
    return ee.Geometry(geojson, proj=ee.Projection("EPSG:4326"), geodesic=False)


def s2_best_images(
    aoi: ee.Geometry,
    start: str,
    end: str,
    max_cloud: int = 90,
    prob_thresh: int = 40
) -> ee.ImageCollection:
    """
    Retrieve Sentinel-2 image collection with cloud filtering.

    Returns a sorted, masked collection of Sentinel-2 images.
    """
    # S2 SR (Harmonized)
    sr = (ee.ImageCollection("COPERNICUS/S2_SR_HARMONIZED")
          .filterBounds(aoi)
          .filterDate(start, end)
          .filter(ee.Filter.lt("CLOUDY_PIXEL_PERCENTAGE", max_cloud)))

    # S2 cloud probability
    cp = (ee.ImageCollection("COPERNICUS/S2_CLOUD_PROBABILITY")
          .filterBounds(aoi)
          .filterDate(start, end))

    # Join SR with cloud probability
    join = ee.Join.saveFirst('clouds')
    cond = ee.Filter.equals(leftField='system:index', rightField='system:index')
    joined = ee.ImageCollection(join.apply(sr, cp, cond))

    def add_aoi_cloudprob(img):
        """Calculate mean cloud probability over AOI."""
        prob = ee.Image(img.get('clouds')).select('probability')
        mean_prob = prob.reduceRegion(
            reducer=ee.Reducer.mean(),
            geometry=aoi,
            scale=20,
            maxPixels=1e9
        ).get('probability')
        return ee.Image(img).set('aoi_cloud_prob', mean_prob)

    # Rank by date (most recent first)
    ranked = (joined
              .map(add_aoi_cloudprob)
              .filter(ee.Filter.notNull(['aoi_cloud_prob']))
              .sort('system:time_start', False))

    def apply_mask(img):
        """Apply cloud and vegetation masks."""
        clouds = ee.Image(img.get('clouds')).select('probability')
        scl = img.select('SCL')
        cloud_ok = clouds.lt(prob_thresh)
        scl_ok = (scl.neq(3)   # cloud shadow
                  .And(scl.neq(8))   # medium clouds
                  .And(scl.neq(9))   # high clouds
                  .And(scl.neq(10))  # thin cirrus
                  .And(scl.neq(11))) # snow/ice
        veg_only = scl.eq(4)  # vegetation pixels only
        return img.updateMask(cloud_ok.And(scl_ok).And(veg_only))

    return ranked.map(apply_mask)


def compute_indices(img: ee.Image) -> ee.Image:
    """
    Compute vegetation indices (NDVI, NDWI, EVI) from Sentinel-2 bands.
    """
    scaled = img.select(["B2", "B3", "B4", "B8"]).multiply(0.0001).rename(["blue", "green", "red", "nir"])

    ndvi = scaled.normalizedDifference(["nir", "red"]).rename("NDVI")
    ndwi = scaled.normalizedDifference(["green", "nir"]).rename("NDWI")
    evi = ee.Image().expression(
        "2.5 * (N - R) / (N + 6 * R - 7.5 * B + 1)",
        {
            "N": scaled.select("nir"),
            "R": scaled.select("red"),
            "B": scaled.select("blue"),
        },
    ).rename("EVI")

    return img.addBands([ndvi, ndwi, evi])


def get_reduce_stats_with_timeout(
    img_with_indices: ee.Image,
    geom: ee.Geometry,
    deadline: int = 10,
    tries: int = 6,
    base_sleep: float = 0.5,
    jitter: float = 0.2,
    tile_scales: tuple = (2, 4, 8)
) -> Optional[Dict[str, Any]]:
    """
    Compute mean statistics for indices over geometry with retry logic.

    Returns dict with keys: NDVI, NDWI, EVI, date
    """
    import time
    import random

    last_err = None
    for attempt in range(tries):
        # Ramp up tileScale to handle memory issues
        tile_scale = tile_scales[min(attempt, len(tile_scales) - 1)]

        expr = img_with_indices.select(['NDVI', 'NDWI', 'EVI']).reduceRegion(
            reducer=ee.Reducer.mean(),
            geometry=geom,
            scale=10,
            bestEffort=True,
            maxPixels=1e9,
            tileScale=tile_scale
        )
        date_expr = ee.Date(img_with_indices.get("system:time_start")).format("YYYY-MM-dd")
        out_expr = ee.Dictionary(expr).combine({"date": date_expr})

        try:
            try:
                ee.data.setDeadline(deadline)
            except Exception:
                pass
            return out_expr.getInfo()
        except Exception as e:
            msg = str(e)
            # Don't retry on geometry errors
            if 'Invalid geometry' in msg or 'Feature has no geometry' in msg:
                raise
            last_err = e
            sleep = base_sleep * (2 ** attempt) * (1.0 + jitter * random.random())
            time.sleep(min(10.0, sleep))

    raise last_err


# =========================
# DAG Tasks
# =========================
@dag(
    dag_id="sentinel_results_collection",
    start_date=datetime(2025, 10, 1),
    schedule= timedelta(minutes=15), #"0 2 * * *",  # Run daily at 2 AM
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "owner": "data-engineering",
    },
    tags=["sentinel", "earth-engine", "vegetation-indices"],
    description="Collect Sentinel-2 imagery and compute vegetation indices for all parcels",
)
def sentinel_collection_pipeline():

    @task
    def fetch_parcels() -> List[Dict[str, Any]]:
        """
        Fetch all parcels with valid geometries from the database.

        Returns list of dicts with keys: object_id, ad, rayon, geom
        """
        DB_URL = os.getenv("DB_URL", "postgresql://postgres:SAN3BlC3LMP4fJWz72phB3pcUG4NfmKeobLRhMaLRdSahCOZvuqqTy0MqfF2MuC4@10.20.36.154:30301/db_sensor")
        if DB_URL.startswith("postgresql://"):
            DB_URL = DB_URL.replace("postgresql://", "postgresql+psycopg2://", 1)



        engine = create_engine(DB_URL)
        # change in here
        with engine.connect() as conn:
            result = conn.execute(text("""
                SELECT "OBJECTID" as object_id, ad, rayon, ST_AsText("Geom") as geom
                FROM sc_fms.geozona_2025
                WHERE "Geom" IS NOT NULL AND "Year" = '2025'
                
            """))
            parcels = [dict(row._mapping) for row in result]
           
            

        if os.path.exists(PROCESSED_GEOMS):
            with open(PROCESSED_GEOMS, "r") as f:
                processed_ids = {int(line.strip()) for line in f if line.strip().isdigit()}
        else:
            processed_ids = set()

        new_parcels = [p for p in parcels if p["object_id"] not in processed_ids]


        return new_parcels[:10]


    @task
    def process_sentinel_data(parcels: List[Dict[str, Any]]) -> Dict[str, Any]:
        """
        Process Sentinel-2 imagery for all parcels and store results.

        Returns summary statistics.
        """
        ensure_ee()

        DB_URL = os.getenv("DB_URL", "postgresql://postgres:SAN3BlC3LMP4fJWz72phB3pcUG4NfmKeobLRhMaLRdSahCOZvuqqTy0MqfF2MuC4@10.20.36.154:30301/db_sensor")
        if DB_URL.startswith("postgresql://"):
            DB_URL = DB_URL.replace("postgresql://", "postgresql+psycopg2://", 1)

        # Calculate date range
        end = datetime.now(timezone.utc) + timedelta(days=1)
        start = datetime.now(timezone.utc) - timedelta(days=DAYS_BACK)
        start_str = start.strftime("%Y-%m-%d")
        end_str = end.strftime("%Y-%m-%d")
        print(type(parcels))
        print(f"📅 Date range: {start_str} to {end_str} ({DAYS_BACK} days)")
        print(f"☁️  Max cloud coverage: {MAX_CLOUD_COVERAGE}%")
        print(f"🔢 Processing {len(parcels)} parcels")

        stats = {
            "total_parcels": len(parcels),
            "processed": 0,
            "skipped_no_images": 0,
            "skipped_duplicates": 0,
            "new_records": 0,
            "errors": 0,
        }

        engine = create_engine(DB_URL)
        with engine.connect() as conn:
            print('---',parcels)
            for idx, parcel in enumerate(parcels, start=1):
                
                obj_id = parcel['object_id']
                with open(PROCESSED_GEOMS, "a") as f:
                    f.write(f"{obj_id}\n")
                
                try:
                    print(f"\n[{idx}/{len(parcels)}] Processing parcel {parcel['object_id']} (rayon={parcel['rayon']}, ad={parcel['ad']})")

                    # Convert geometry to EE format
                    geom = to_ee_geometry(parcel["geom"], epsg=3857)

                    # Get Sentinel-2 image collection
                    s2_imgs = s2_best_images(
                        geom,
                        start_str,
                        end_str,
                        max_cloud=MAX_CLOUD_COVERAGE,
                        prob_thresh=CLOUD_PROB_THRESHOLD
                    )

                    total_images = int(ee.Number(s2_imgs.size()).getInfo())

                    if total_images == 0:
                        print(f"  ⚠️  No suitable images found")
                        stats["skipped_no_images"] += 1
                        continue

                    print(f"  📷 Found {total_images} images")

                    # Convert to list for iteration
                    img_list_ee = s2_imgs.toList(total_images)

                    new_records_for_parcel = 0
                    duplicates_for_parcel = 0

                    # Process each image
                    for img_idx in range(total_images):
                        try:
                            img = ee.Image(img_list_ee.get(img_idx))
                            img_with_indices = compute_indices(img).clip(geom)

                            # Get statistics with retry logic
                            result = get_reduce_stats_with_timeout(
                                img_with_indices,
                                geom,
                                deadline=10,
                                tries=6,
                                tile_scales=(2, 4, 8)
                            )

                            # Check if record already exists
                            check_result = conn.execute(
                                text("SELECT 1 FROM sentinel.sentinelresults WHERE object_id = :object_id AND img_date = :img_date"),
                                {"object_id": parcel["object_id"], "img_date": result["date"]}
                            )

                            if check_result.fetchone():
                                duplicates_for_parcel += 1
                            else:
                                # Insert new record
                                conn.execute(
                                    text("""
                                        INSERT INTO sentinel.sentinelresults (ad, rayon, object_id, ndvi, ndwi, evi, img_date)
                                        VALUES (:ad, :rayon, :object_id, :ndvi, :ndwi, :evi, :img_date)
                                    """),
                                    {
                                        "ad": parcel["ad"],
                                        "rayon": parcel["rayon"],
                                        "object_id": parcel["object_id"],
                                        "ndvi": result.get("NDVI"),
                                        "ndwi": result.get("NDWI"),
                                        "evi": result.get("EVI"),
                                        "img_date": result.get("date")
                                    }
                                )
                                new_records_for_parcel += 1
                                ndvi_val = result.get('NDVI')
                                ndvi_str = f"{ndvi_val:.3f}" if ndvi_val is not None else "N/A"
                                print(f"    ✓ Inserted: {result['date']} (NDVI={ndvi_str})")
                                

                        except Exception as img_error:
                            print(f"    ❌ Error processing image {img_idx + 1}: {img_error}")
                            continue

                    # Commit after each parcel
                    #conn.commit()

                    stats["processed"] += 1
                    stats["new_records"] += new_records_for_parcel
                    stats["skipped_duplicates"] += duplicates_for_parcel

                    print(f"  ✅ Parcel complete: {new_records_for_parcel} new records, {duplicates_for_parcel} duplicates")

                    # Progress update every BATCH_SIZE parcels
                    if idx % BATCH_SIZE == 0:
                        print(f"\n{'='*60}")
                        print(f"📊 Progress: {idx}/{len(parcels)} parcels")
                        print(f"   New records: {stats['new_records']}")
                        print(f"   Duplicates skipped: {stats['skipped_duplicates']}")
                        print(f"   No images: {stats['skipped_no_images']}")
                        print(f"   Errors: {stats['errors']}")
                        print(f"{'='*60}\n")

                except Exception as parcel_error:
                    print(f"  ❌ Error processing parcel {parcel['object_id']}: {parcel_error}")
                    stats["errors"] += 1
                    conn.rollback()
                    continue

        # Final summary
        print(f"\n{'='*60}")
        print("🎉 PROCESSING COMPLETE")
        print(f"{'='*60}")
        print(f"Total parcels: {stats['total_parcels']}")
        print(f"Successfully processed: {stats['processed']}")
        print(f"New records inserted: {stats['new_records']}")
        print(f"Duplicates skipped: {stats['skipped_duplicates']}")
        print(f"No images found: {stats['skipped_no_images']}")
        print(f"Errors: {stats['errors']}")
        print(f"{'='*60}\n")

        return stats


    # Define task dependencies
    parcels = fetch_parcels()
    results = process_sentinel_data(parcels)


# Instantiate the DAG
dag_instance = sentinel_collection_pipeline()
