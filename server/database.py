from __future__ import annotations
import logging
import json
import re
import error_utils
from typing import List, Optional, Dict, Any, Tuple
from psycopg2 import pool
from psycopg2.extras import RealDictCursor
import threading

# -----------------------------------------------------------------------------
# Helper Function for Z Filter Parsing
# -----------------------------------------------------------------------------
_Z_ELEMENT_RE = re.compile(r'(-?\d+)(?:\s*-\s*(-?\d+))?')


def parse_z_spec(spec: Any) -> Optional[List[Tuple[int, int]]]:
    """
    Parse a z filter from analysis meta.

    'all' (any case) -> None, meaning every z plane.
    '2-5,7,10'       -> [(2, 5), (7, 7), (10, 10)]
    Ranges are kept as (low, high) pairs and not expanded, so a range far
    beyond the real planes (e.g. '0-100000') costs nothing.
    Raises ValueError for anything else.
    """
    text = str(spec).strip()
    if text.lower() == 'all':
        return None

    intervals: List[Tuple[int, int]] = []
    for element in text.split(','):
        element = element.strip()
        if not element:
            continue
        match = _Z_ELEMENT_RE.fullmatch(element)
        if not match:
            raise ValueError(
                f"Invalid z filter '{text}': '{element}' is not an integer or a range. "
                "Use 'all' or comma-separated integers/ranges like '2-5,7,10-12'."
            )
        start = int(match.group(1))
        end = int(match.group(2)) if match.group(2) is not None else start
        intervals.append((min(start, end), max(start, end)))

    if not intervals:
        raise ValueError(f"Invalid z filter '{text}': no z values given.")
    return intervals


def select_z_planes(spec: Any, available: List[int]) -> List[int]:
    """
    Return the planes in `available` that the z filter `spec` asks for, sorted.
    Requested values the acquisition doesn't have are ignored (out-of-bounds
    ranges are clipped), so the result can be empty.
    """
    intervals = parse_z_spec(spec)
    planes = sorted(set(available))
    if intervals is None:
        return planes
    return [z for z in planes if any(low <= z <= high for low, high in intervals)]

# -----------------------------------------------------------------------------
# Image Wrapper Class
# -----------------------------------------------------------------------------
class Image:
    def __init__(self, data: Dict[str, Any]) -> None:
        """Initialize the Image wrapper with a dictionary of image data."""
        self._data = data

    @property
    def image_id(self) -> Any:
        return self._data.get('image_id')

    @property
    def plate_acquisition_id(self) -> Any:
        return self._data.get('plate_acquisition_id')

    @property
    def z(self) -> Any:
        return self._data.get('z')

    @property
    def site(self) -> Any:
        return self._data.get('site')

    @property
    def well(self) -> Any:
        return self._data.get('well')

    @property
    def dye(self) -> Any:
        return self._data.get('dye')

    @property
    def timepoint(self) -> Any:
        return self._data.get('timepoint')

    @property
    def path(self) -> Any:
        return self._data.get('path')

    def get_display_url(self) -> str:
        """Return a URL for displaying the image (example implementation)."""
        return f"https://yourdomain.com/images/{self.image_id}"

    def get_data(self) -> Dict[str, Any]:
        """Return the underlying dictionary data."""
        return self._data

    def __repr__(self) -> str:
        return f"<Image id={self.image_id}>"

# -----------------------------------------------------------------------------
# ImageSet Class
# -----------------------------------------------------------------------------
class ImageSet:
    def __init__(self, set_id: str):
        self.id = set_id
        self._imgs: List[Image] = []

    def add_image(self, img: Image):
        self._imgs.append(img)

    def __iter__(self):
        return iter(self._imgs)

    @property
    def all_images(self) -> List[Image]:
        return self._imgs

    def __repr__(self):
        return f"<ImageSet {self.id} n={len(self._imgs)}>"

# -----------------------------------------------------------------------------
# Database Class
# -----------------------------------------------------------------------------
class Database:
    _instance = None
    _lock = threading.Lock()

    def __new__(cls, *args, **kwargs):
        with cls._lock:  # Ensure thread-safe singleton creation.
            if cls._instance is None:
                cls._instance = super().__new__(cls)
                cls._instance.connection_pool = None  # Initially, no connection pool.
        return cls._instance

    def initialize_connection_pool(self, **connection_info):
        if not hasattr(self, 'initialized'):  # Prevent reinitialization.
            if connection_info:
                self.connection_pool = pool.SimpleConnectionPool(minconn=1, maxconn=10, **connection_info)
                self.initialized = True
            else:
                raise ValueError("Connection information must be provided to initialize the connection pool.")

    @classmethod
    def get_instance(cls) -> Database:
        """Return the singleton Database instance."""
        return cls()

    def get_connection(self):
        if self.connection_pool is None:
            raise Exception("Connection pool has not been initialized.")
        conn = self.connection_pool.getconn()
        # Set a global statement timeout for all queries on this connection.
        try:
            with conn.cursor() as cur:
                cur.execute("SET statement_timeout = '10s'")
        except Exception as e:
            logging.error("Failed setting statement_timeout on connection: %s", e)
        return conn

    def release_connection(self, conn):
        if self.connection_pool is not None:
            self.connection_pool.putconn(conn)
        else:
            raise Exception("Connection pool has not been initialized.")

    # -------------------------------------------------------------------------
    # Dependency Checking Methods
    # -------------------------------------------------------------------------
    def check_analyses_finished(self, analyses: List[Dict[str, Any]]) -> bool:
        logging.debug("Inside check_analyses_finished")
        for analysis in analyses:
            if not analysis.get('finish'):
                return False
        return True

    def all_dependencies_satisfied(self, analysis: Dict[str, Any]) -> bool:
        if analysis.get('depends_on_sub_id'):
            deps = ",".join(map(str, analysis['depends_on_sub_id']))
            logging.debug('Fetching analysis dependencies.')
            conn = None
            try:
                conn = self.get_connection()
                with conn.cursor(cursor_factory=RealDictCursor) as cursor:
                    cursor.execute(f'''
                        SELECT *
                        FROM image_sub_analyses
                        WHERE sub_id IN ({deps})
                    ''')
                    dep_analyses = cursor.fetchall()
                return self.check_analyses_finished(dep_analyses)
            except Exception as e:
                logging.error(f"Error checking dependencies: {e}")
                return False
            finally:
                if conn:
                    self.release_connection(conn)
        else:
            return True

    # -------------------------------------------------------------------------
    # Z planes of a plate acquisition.
    # -------------------------------------------------------------------------
    def get_z_planes(self, acq_id) -> List[int]:
        """
        Sorted distinct z values of the images in a plate acquisition
        (index-only scan on idx_plate_acquisition_id_z). Database errors are
        raised, not turned into an empty list: an empty z filter would
        otherwise mean "no filter" further down.
        """
        conn = self.get_connection()
        try:
            with conn.cursor(cursor_factory=RealDictCursor) as cursor:
                cursor.execute(
                    "SELECT DISTINCT z FROM images WHERE plate_acquisition_id = %s ORDER BY z ASC",
                    (acq_id,),
                )
                return [row['z'] for row in cursor.fetchall()]
        finally:
            self.release_connection(conn)

    def get_middle_z_plane(self, acq_id) -> Optional[Any]:
        z_values = self.get_z_planes(acq_id)
        if not z_values:
            logging.warning('No distinct z values found for plate acquisition ID: %s', acq_id)
            return None
        # Lower middle for even counts
        middle_index = (len(z_values) - 1) // 2
        logging.info(f"Total unique z values: {len(z_values)}. Middle index: {middle_index}")
        return z_values[middle_index]

    # -------------------------------------------------------------------------
    # New Method: Get Images for an Analysis.
    # -------------------------------------------------------------------------
    def get_images(self, plate_acquisition_id: Any, z_filter: List[Any],
                   site_filter: Optional[List[Any]] = None,
                   well_filter: Optional[List[Any]] = None,
                   channels_filter: Optional[List[Any]] = None) -> List[Image]:
        logging.info("Fetching images belonging to plate acquisition.")
        query = (
            "SELECT DISTINCT plate_acquisition_id, plate_barcode, timepoint, well, site, z, channel, dye, path "
            "FROM images_all_view "
            "WHERE plate_acquisition_id = %s"
        )
        params: List[Any] = [plate_acquisition_id]

        # Build the z filter clause (numeric values).
        if z_filter:
            query += " AND z IN (" + ",".join(map(str, z_filter)) + ")"

        # Build the site filter clause.
        if site_filter:
            query += " AND site IN (" + ",".join(map(str, site_filter)) + ")"
        # For well_filter and channels_filter, wrap the values in quotes.
        if well_filter:
            query += " AND well IN (" + ",".join("'" + str(well) + "'" for well in well_filter) + ")"
        if channels_filter:
            query += " AND dye IN (" + ",".join("'" + str(chan) + "'" for chan in channels_filter) + ")"

        query += " ORDER BY timepoint, well, site, channel"
        logging.info("query: " + query)
        conn = None
        try:
            conn = self.get_connection()
            with conn.cursor(cursor_factory=RealDictCursor) as cursor:
                cursor.execute(query, tuple(params))
                rows = cursor.fetchall()
                images = [Image(row) for row in rows]
            return images
        except Exception as e:
            logging.error(f"Error fetching images: {e}")
            return []
        finally:
            if conn:
                self.release_connection(conn)

    def get_channelmap(self, acq_id: int) -> List[Dict[str, Any]]:
        conn = None
        try:
            conn = self.get_connection()
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    "SELECT * FROM channel_map "
                    " WHERE map_id = (SELECT channel_map_id "
                    "                   FROM plate_acquisition "
                    "                  WHERE id = %s)",
                    (acq_id,),
                )
                return cur.fetchall()
        except Exception as e:
            logging.error("get_channelmap: %s", e)
            return []
        finally:
            if conn:
                self.release_connection(conn)

    def get_new_analyses(self, cluster: str) -> List[Analysis]:
        logging.info('Fetching new analyses')
        query = (
            "SELECT * "
            "FROM image_sub_analyses_v1 "
            "WHERE start IS NULL "
            "AND error IS NULL "
            "AND (meta->>'run_location') = %(cluster)s "
            "ORDER BY priority, sub_id"
        )
        analyses: List[Analysis] = []
        conn = None
        try:
            conn = self.get_connection()
            with conn.cursor(cursor_factory=RealDictCursor) as cursor:
                logging.debug(query)
                cursor.execute(query, {"cluster": cluster})
                results = cursor.fetchall()
                analyses = [Analysis(data) for data in results]
        except Exception as e:
            logging.error(f"An error occurred: {e}")
        finally:
            if conn:
                self.release_connection(conn)
        return analyses

    def get_analysis(self, sub_id: int) -> Optional[Analysis]:
        logging.debug(f'Fetching analysis for sub_id {sub_id}')
        query = (
            "SELECT * "
            "FROM image_sub_analyses_v1 "
            "WHERE sub_id = %s"
        )
        analysis_obj: Optional[Analysis] = None
        conn = None
        try:
            conn = self.get_connection()
            with conn.cursor(cursor_factory=RealDictCursor) as cursor:
                logging.debug(query)
                cursor.execute(query, [sub_id])
                result = cursor.fetchone()  # Get a single row.
                if result is not None:
                    analysis_obj = Analysis(result)
        except Exception as e:
            logging.error(f"An error occurred: {e}")
        finally:
            if conn:
                self.release_connection(conn)
        return analysis_obj

    def set_sub_analysis_error(self, analysis: 'Analysis', errormessage: str) -> None:
        """
        Mark the given sub-analysis as errored and persist a brief error message.

        - Sets image_sub_analyses.error = NOW()
        - Merges {"error_message": errormessage} into image_sub_analyses.result JSONB
        - Also records a parent-scoped status key to help UIs surface the error
        """
        conn = None
        try:
            conn = self.get_connection()
            with conn.cursor() as cursor:
                # Update sub-analysis error timestamp and attach message into result
                result_patch = json.dumps({"error_message": str(errormessage)[:500]})
                cursor.execute(
                    """
                    UPDATE image_sub_analyses
                       SET error = NOW(),
                           result = COALESCE(result, '{}'::jsonb) || %s::jsonb
                     WHERE sub_id = %s
                    """,
                    [result_patch, analysis.sub_id],
                )

                # Also reflect error details in the sub's status JSONB
                sub_status_patch = json.dumps({
                    "state": "ERROR",
                    "error_message": str(errormessage)[:200]
                })
                cursor.execute(
                    """
                    UPDATE image_sub_analyses
                       SET status = COALESCE(status, '{}'::jsonb) || %s::jsonb
                     WHERE sub_id = %s
                    """,
                    [sub_status_patch, analysis.sub_id],
                )

                # Record a succinct error status on the parent as well (include message)
                parent_status = json.dumps({f"error_{analysis.sub_id}": str(errormessage)[:200]})
                cursor.execute(
                    """
                    UPDATE image_analyses
                       SET status = COALESCE(status, '{}'::jsonb) || %s::jsonb
                     WHERE id = %s
                    """,
                    [parent_status, analysis.id],
                )
                conn.commit()
        except Exception as e:
            logging.error(
                "set_sub_analysis_error failed; sub_id=%s analysis_id=%s",
                analysis.sub_id,
                analysis.id,
                exc_info=True,
            )
            if conn:
                conn.rollback()
        finally:
            if conn:
                self.release_connection(conn)

    def set_analysis_error(self, analysis_id: int, errormessage: str) -> None:
        """
        Mark a parent analysis as errored and persist a brief error message.

        - Sets image_analyses.error = NOW()
        - Merges {"error_message": <msg>} into image_analyses.result JSONB
        """
        conn = None
        try:
            conn = self.get_connection()
            with conn.cursor() as cursor:
                result_patch = json.dumps({"error_message": str(errormessage)[:500]})
                cursor.execute(
                    """
                    UPDATE image_analyses
                       SET error = NOW(),
                           result = COALESCE(result, '{}'::jsonb) || %s::jsonb
                     WHERE id = %s
                    """,
                    [result_patch, analysis_id],
                )
                # Also reflect the error in the parent's status JSONB
                parent_status_patch = json.dumps({
                    "state": "ERROR",
                    "error_message": str(errormessage)[:200]
                })
                cursor.execute(
                    """
                    UPDATE image_analyses
                       SET status = COALESCE(status, '{}'::jsonb) || %s::jsonb
                     WHERE id = %s
                    """,
                    [parent_status_patch, analysis_id],
                )
                conn.commit()
        except Exception as e:
            logging.error("set_analysis_error failed; analysis_id=%s", analysis_id, exc_info=True)
            if conn:
                conn.rollback()
        finally:
            if conn:
                self.release_connection(conn)

    def set_status(self, analysis_id: int, sub_analysis_id: int, data_key: str, data_value: str):
        """
        Merge a single key/value into the JSONB `status` column
        of both image_sub_analyses and image_analyses.
        """
        conn = None
        try:
            conn = self.get_connection()
            with conn.cursor() as cursor:
                logging.debug(f"Updating status[{data_key}]={data_value} for sub_id={sub_analysis_id}")

                # Prepare JSON strings manually
                sub_data = json.dumps({data_key: data_value})
                parent_data = json.dumps({f"{data_key}_{sub_analysis_id}": data_value})

                # Merge into image_sub_analyses.status
                sub_q = """
                UPDATE image_sub_analyses
                    SET status = COALESCE(status, '{}'::jsonb) || %s::jsonb
                WHERE sub_id = %s
                """
                cursor.execute(sub_q, [sub_data, sub_analysis_id])

                # Merge into image_analyses.status
                parent_q = """
                UPDATE image_analyses
                    SET status = COALESCE(status, '{}'::jsonb) || %s::jsonb
                WHERE id = %s
                """
                cursor.execute(parent_q, [parent_data, analysis_id])

                conn.commit()
        except Exception as e:
            logging.error(f"Error updating status: {e}")
            if conn: conn.rollback()
        finally:
            if conn:
                self.release_connection(conn)


    # ---------- started-timestamp helpers ---------------------------------
    def timestamp_analysis_started(self, analysis_id: int):
        self._stamp_started("image_analyses", "id", analysis_id)

    def timestamp_sub_analysis_started(self, sub_analysis_id: int):
        self._stamp_started("image_sub_analyses", "sub_id", sub_analysis_id)

    def _stamp_started(self, table: str, key: str, value: int):
        conn = None
        try:
            conn = self.get_connection()
            with conn.cursor() as cur:
                cur.execute(
                    f"UPDATE {table} "
                    "   SET start = COALESCE(start, now()) "
                    f" WHERE {key} = %s",
                    (value,),
                )
                conn.commit()
        except Exception as e:
            logging.error("mark_%s_started: %s", table, e)
            if conn: conn.rollback()
        finally:
            if conn:
                self.release_connection(conn)

    # -------------------------------------------------------------------------
    # Plate Acquisition Helpers
    # -------------------------------------------------------------------------
    def is_plate_acquisition_finished(self, plate_acquisition_id: Any) -> bool:
        """
        Return True if the given plate_acquisition row exists and its
        finished column is not NULL. Returns False on missing ID, missing row,
        or on any error.
        """
        if not plate_acquisition_id:
            return False

        conn = None
        try:
            conn = self.get_connection()
            with conn.cursor() as cursor:
                cursor.execute(
                    "SELECT finished IS NOT NULL FROM plate_acquisition WHERE id = %s",
                    (plate_acquisition_id,),
                )
                row = cursor.fetchone()
                if not row:
                    return False
                return bool(row[0])
        except Exception as e:
            logging.error(
                "Error checking plate_acquisition.finished for id %s: %s",
                plate_acquisition_id,
                e,
            )
            return False
        finally:
            if conn:
                self.release_connection(conn)


# -----------------------------------------------------------------------------
# Analysis Class
# -----------------------------------------------------------------------------
class Analysis:
    def __init__(self, data: Dict[str, Any]) -> None:
        """Initialize the Analysis with a dictionary of analysis data."""
        self._data = data
        # Cache for channel map, keyed by channel (int) with dye name (str)
        self._cached_channelmap: Optional[Dict[int, str]] = None
        # Cache for imgset batches used to derive job counts, etc.
        self._cached_imgset_batches: Optional[List[List["ImageSet"]]] = None
        # Soft validation flags to allow early guards without raising
        self.is_valid: bool = True
        self.invalid_reason: Optional[str] = None
        try:
            meta = self._data.get('meta', {}) or {}
            # Guard required fields for CellProfiler analyses
            if meta.get('type') == 'cellprofiler':
                if not self._data.get('plate_acquisition_id'):
                    self.is_valid = False
                    self.invalid_reason = "Missing or wrong plate_acquisition_id"
        except Exception as _e:
            # If validation itself fails, mark invalid with generic reason
            self.is_valid = False
            self.invalid_reason = "Invalid analysis metadata"

    @property
    def finished(self) -> bool:
        return self._data.get('finish') is not None

    @property
    def is_plate_acquisition_finished(self) -> bool:
        """
        Return True if the associated plate_acquisition row exists and its
        finished column is not NULL. Returns False on missing ID, missing row,
        or on any error.
        """
        if not self.plate_acquisition_id:
            return False

        db = Database.get_instance()
        return db.is_plate_acquisition_finished(self.plate_acquisition_id)

    @property
    def results_dir(self) -> str:
        return self.storage_paths['full']

    @property
    def sub_input_dir(self) -> str:
        return f"/cpp_work/input/{self.sub_id}"

    @property
    def sub_output_dir(self) -> str:
        return f"/cpp_work/output/{self.sub_id}"

    @property
    def is_cellprofiler_analysis(self) -> bool:
        meta_info = self._data.get('meta', {})
        return meta_info.get('type') == 'cellprofiler'

    @property
    def sub_type(self) -> str:
        """Return the sub-analysis type (e.g., 'icf', 'feat')."""
        val = self._data.get('meta', {}).get('sub_type', "undefined_sub_type")
        return str(val)

    @property
    def run_location(self) -> Optional[str]:
        """
        Target run location/cluster key.

        Expected values (string): 'pelle', 'uppmax', 'hpc_dev', 'pharmbio', etc.
        Returns None if not present.
        """
        loc = self._data.get('meta', {}).get('run_location')
        return str(loc) if isinstance(loc, str) and loc else None

    @property
    def id(self) -> Any:
        return self._data.get('analysis_id')

    @property
    def sub_id(self) -> Any:
        return self._data.get('sub_id')

    @property
    def meta(self) -> Dict[str, Any]:
        return self._data.get('meta', {})

    @property
    def analysis_path(self) -> str:
        analysis_path = f"/cpp_work/output/{self._data.get('sub_id')}/"
        logging.debug(f"analysis_path {analysis_path}")
        return analysis_path

    @property
    def raw_data(self) -> Dict[str, Any]:
        return self._data

    @property
    def plate_acquisition_id(self) -> Any:
        return self._data.get('plate_acquisition_id')

    @property
    def plate_barcode(self) -> Optional[str]:
        return self._data.get("plate_barcode")

    @property
    def use_icf(self) -> bool:
        analysis_meta = self.meta
        return bool(analysis_meta.get('use_icf', False))

    @property
    def priority(self) -> Optional[int]:
        value = self._data.get("priority", 0)
        try:
            return int(value)
        except (ValueError, TypeError):
            return 0

    @property
    def job_timeout(self) -> int:
        """Return job timeout as integer seconds.

        Accepts int or string in the underlying data; defaults to 10800 on
        absence or parse failure.
        """
        val = self._data.get("job_timeout", 10800)
        try:
            return int(val)
        except Exception:
            logging.warning(f"Invalid job_timeout '{val}', defaulting to 10800")
            return 10800

    @property
    def max_errors(self) -> int:
        """
        Return max_errors from metadata.

        If not provided or invalid, defaults to 1% of the
        planned number of jobs for this analysis (floored),
        e.g. 1% of 10 jobs -> 0.
        """
        DEFAULT_PERCENT = 0.01
        analysis_meta = self.meta
        # Explicit override from meta, if present
        val = analysis_meta.get("max_errors")
        if val is not None:
            try:
                return int(val)
            except Exception as e:
                logging.error(f"Error converting max_errors to int: {e}")

        # Fallback: derive from planned jobs (1% of job count, floored)
        n_jobs = 0
        try:
            # get_imgset_batches groups image sets into one batch per job
            batches = self.get_imgset_batches()
            n_jobs = len(batches)
        except Exception as e:
            logging.error(f"Error computing planned jobs for max_errors: {e}")

        try:
            # Base: 1% of planned jobs
            raw = n_jobs * DEFAULT_PERCENT
            # Cap at total number of jobs, never more errors than jobs
            if raw > n_jobs:
                raw = float(n_jobs)
            # Floor to integer; for small analyses this will naturally be 0
            max_errors = int(raw)
            return max_errors
        except Exception as e:
            logging.error(f"Error computing default max_errors from n_jobs={n_jobs}: {e}")
            return 0

    def all_dependencies_satisfied(self) -> bool:
        db = Database.get_instance()
        return db.all_dependencies_satisfied(self._data)

    # -------------------------------------------------------------------------
    # Filter Helper Methods
    # -------------------------------------------------------------------------
    def site_filter(self) -> Optional[List]:
        analysis_meta = self.meta
        if 'site_filter' in analysis_meta:
            return list(analysis_meta['site_filter'])
        return None

    def well_filter(self) -> Optional[List]:
        analysis_meta = self.meta
        if 'well_filter' in analysis_meta:
            return list(analysis_meta['well_filter'])
        return None

    def channels_filter(self) -> Optional[List]:
        analysis_meta = self.meta
        if 'channels' in analysis_meta:
            return list(analysis_meta['channels'])
        return None

    @property
    def estimated_job_time(self) -> Optional[str]:
        """
        Optional per-sub-analysis estimated job time override from meta.
        Expected as string in H:MM:SS format (e.g., "0:10:00").
        Returns None if not provided.
        """
        analysis_meta = self.meta
        if isinstance(analysis_meta, dict) and 'estimated_job_time' in analysis_meta:
            val = analysis_meta.get('estimated_job_time')
            return str(val) if val is not None else None
        return None

    @property
    def time(self) -> Optional[str]:
        """
        Optional total sbatch walltime cap override.

        Prefer meta['time'] so pipeline metadata can control Slurm walltime.
        Fall back to a top-level 'time' field if present in the analysis row.
        Expected as string in H:MM:SS format (e.g., "6:00:00").
        """
        analysis_meta = self.meta
        if isinstance(analysis_meta, dict) and 'time' in analysis_meta:
            val = analysis_meta.get('time')
            return str(val) if val is not None else None

        val = self._data.get('time')
        return str(val) if val is not None else None

    @property
    def estimated_job_mem(self) -> Optional[str]:
        """
        Optional per-sub-analysis estimated memory per job override from meta.
        Expected as a string with units like "5GB" or numeric GB.
        Returns None if not provided.
        """
        analysis_meta = self.meta
        if isinstance(analysis_meta, dict) and 'estimated_job_mem' in analysis_meta:
            val = analysis_meta.get('estimated_job_mem')
            return str(val) if val is not None else None
        return None

    def z_filter(self) -> List[Any]:
        """
        Return the z planes to analyse, from meta['z']:
        - missing or empty: the middle plane of the acquisition
        - 'all': every plane of the acquisition
        - '2-5,7,15-17': those planes; values the acquisition doesn't have are
          ignored, so out-of-bounds ranges are clipped
        Raises ValueError when meta['z'] is malformed or matches no plane
        (the caller records it as the sub-analysis error).
        """
        analysis_meta = self.meta
        z_spec = analysis_meta.get('z')
        if z_spec is not None and str(z_spec).strip() != '':
            parse_z_spec(z_spec)  # fail on a malformed spec before touching the DB
            available = Database.get_instance().get_z_planes(self.plate_acquisition_id)
            selected = select_z_planes(z_spec, available)
            if not selected:
                raise ValueError(
                    f"z filter '{z_spec}' matches none of the z planes of plate acquisition "
                    f"{self.plate_acquisition_id} (available: {available or 'none, no images yet'})"
                )
            logging.info(
                "z filter '%s' for sub_id=%s: using %d of %d planes %s",
                z_spec, self.sub_id, len(selected), len(available), selected,
            )
            return selected
        else:
            if not self.plate_acquisition_id:
                logging.error("Missing or wrong plate_acquisition_id in analysis data")
                return []
            db = Database.get_instance()
            z_val = db.get_middle_z_plane(self.plate_acquisition_id)
            return [z_val] if z_val is not None else []

    def get_images(self) -> List[Image]:
        db = Database.get_instance()
        z_filter_values = self.z_filter()
        site_filter = self.site_filter()
        well_filter = self.well_filter()
        channels_filter = self.channels_filter()
        return db.get_images(self.plate_acquisition_id, z_filter_values, site_filter, well_filter, channels_filter)

    @property
    def batch_size(self) -> int:
        """
        Return the batch size from metadata.
        If not provided, defaults to -1 (i.e. all image sets in one batch).
        """
        try:
            return int(self.meta.get('batch_size', -1))
        except Exception as e:
            logging.error(f"Error converting batch_size to int: {e}")
            return -1

    def get_all_imgsets(self) -> Dict[str, ImageSet]:
        """
        Group images into ImageSet objects based on a unique identifier (timepoint, well, site, z).
        Returns a dictionary mapping the unique identifier to the corresponding ImageSet.
        """
        logging.info(f"Inside get_all_imgsets, analysis: {self.raw_data}")
        imgs = self.get_images()
        img_sets: Dict[str, ImageSet] = {}
        for img in imgs:
            imgset_id = f"tp{img.timepoint}-{img.well}-{img.site}-{img.z}"
            if imgset_id not in img_sets:
                img_sets[imgset_id] = ImageSet(imgset_id)
            img_sets[imgset_id].add_image(img)
        for set_id, img_set in img_sets.items():
            logging.debug(f"ImageSet {set_id} has {len(img_set.all_images)} images")

        return img_sets

    def verify_first_imgset_has_requested_channels(self, img_sets: Dict[str, ImageSet]) -> None:
        requested_channels = self.channels_filter()
        if not requested_channels or not img_sets:
            return

        first_set_id = next(iter(img_sets))
        first_imgset = img_sets[first_set_id]
        available_channels = {img.dye for img in first_imgset.all_images}
        missing = [channel for channel in requested_channels if channel not in available_channels]
        if not missing:
            return

        msg = (
            f"Missing required channels for analysis_id={self.id}, sub_id={self.sub_id}. "
            f"First image set {first_set_id} is missing: {', '.join(str(ch) for ch in missing)}. "
            "All channels specified in meta['channels'] must be available."
        )
        logging.error(msg)
        try:
            Database.get_instance().set_sub_analysis_error(self, msg)
        except Exception:
            logging.error(
                "Failed setting sub-analysis error for missing required channels in first image set",
                exc_info=True,
            )
        raise ValueError(msg)

    def verify_imgset_consistency(self, img_sets: Dict[str, ImageSet]) -> None:
        if not img_sets:
            return

        lengths = {set_id: len(img_set.all_images) for set_id, img_set in img_sets.items()}
        unique_lengths = set(lengths.values())
        if len(unique_lengths) <= 1:
            return

        sorted_by_len = sorted(lengths.items(), key=lambda item: (item[1], item[0]))
        min_set_id, min_len = sorted_by_len[0]
        max_set_id, max_len = sorted_by_len[-1]
        msg = (
            f"Inconsistent image set sizes for analysis_id={self.id}, sub_id={self.sub_id}. "
            f"Example mismatch: {min_set_id}={min_len} images vs {max_set_id}={max_len} images. "
            "All image sets must have the same number of images."
        )
        logging.error(msg)
        try:
            Database.get_instance().set_sub_analysis_error(self, msg)
        except Exception:
            logging.error(
                "Failed setting sub-analysis error for inconsistent image set sizes",
                exc_info=True,
            )
        raise ValueError(msg)

    def get_imgset_batches(self, batch_size: Optional[int] = None) -> List[List[ImageSet]]:
        """
        Group image sets into batches.
        If batch_size is -1, all image sets are returned in a single batch.
        If batch_size is not provided, use the value from meta['batch_size'].
        """
        # Use cached batches when called with default settings
        cache_result = batch_size is None
        if cache_result and self._cached_imgset_batches is not None:
            return self._cached_imgset_batches

        if batch_size is None:
            batch_size = self.batch_size
        imgset_dict = self.get_all_imgsets()
        self.verify_first_imgset_has_requested_channels(imgset_dict)
        self.verify_imgset_consistency(imgset_dict)
        imgset_list = list(imgset_dict.values())
        if batch_size == -1:
            logging.info("Batch size is -1; returning a single batch with all image sets.")
            result = [imgset_list]
            if cache_result:
                self._cached_imgset_batches = result
            return result
        # More verbose batching:
        batches = []
        for i in range(0, len(imgset_list), batch_size):
            batch = imgset_list[i:i + batch_size]
            batches.append(batch)
        logging.info(f"Grouped image sets into {len(batches)} batches (batch size: {batch_size}).")
        if cache_result:
            self._cached_imgset_batches = batches
        return batches

    def get_channelmap(self) -> Dict[int, str]:
        if self._cached_channelmap is not None:
            return self._cached_channelmap

        db = Database.get_instance()
        rows = db.get_channelmap(self.plate_acquisition_id)  # list of dict
        result_dict = {}
        for row in rows:
            channel_id = row["channel"]
            dye = row["dye"]
            result_dict[channel_id] = dye

        # Optional: filter if channels_filter is in use
        cf = self.channels_filter()
        if cf:
            # Keep only channels whose dye name is listed in meta['channels']
            filtered = {ch_id: val for ch_id, val in result_dict.items() if val in cf}

            # Detect any requested channels that are completely missing in the images
            available_dyes = {val for val in filtered.values()}
            missing = [ch for ch in cf if ch not in available_dyes]
            if missing:
                msg = (
                    f"Channels in pipeline not found in images for this acq_id={self.plate_acquisition_id},"
                    f"analysis_id={self.id}, sub_id={self.sub_id}: {', '.join(str(m) for m in missing)}"
                )
                logging.error(msg)
                try:
                    # Mark this sub-analysis as errored so it won't be scheduled
                    Database.get_instance().set_sub_analysis_error(self, msg)
                except Exception as e:
                    logging.error("Failed setting sub-analysis error for missing channels", exc_info=True)
                # Raise to abort further processing for this analysis in the current cycle
                raise ValueError(msg)

            result_dict = filtered

        self._cached_channelmap = result_dict
        return result_dict

    @property
    def storage_paths(self) -> Dict[str, Any]:
        """
        Return the storage paths for the analysis.
        Builds a dictionary using the analysis's 'plate_barcode', 'plate_acquisition_id', and analysis id.
        """
        plate_barcode = self.plate_barcode
        acquisition_id = self.plate_acquisition_id
        analysis_id = self.id
        return {
            "full": f"/cpp_work/results/{plate_barcode}/{acquisition_id}/{analysis_id}",
            "mount_point": "/cpp_work/",
            "job_specific": f"results/{plate_barcode}/{acquisition_id}/{analysis_id}/"
        }

    @property
    def cellprofiler_version(self) -> Optional[str]:
        """Return the CellProfiler version from the metadata."""
        return self.meta.get('cp_version')

    @property
    def pipeline_file(self) -> str:
        """
        Return the full path to the pipeline file.
        If not specified in metadata, raise a ValueError.
        """
        pipeline = self.meta.get('pipeline_file')
        if not pipeline:
            raise ValueError("Missing required 'pipeline_file' in analysis meta")
        return '/cpp_work/pipelines/' + pipeline

    @property
    def plugins_dir(self) -> str:
        plugins_dir = self.meta.get('plugins_dir')
        if plugins_dir:
            return '/cpp_work/pipelines/custom_plugins_dirs/' + plugins_dir
        return '/CellProfiler/plugins'

    def timestamp_started(self):
        db = Database.get_instance()
        db.timestamp_analysis_started(self.id)
        db.timestamp_sub_analysis_started(self.sub_id)

    def add_status_jobid(self, jobid: str):
        """
        Add the given jobid into the status JSONB field
        for both image_sub_analyses and image_analyses.
        """
        db = Database.get_instance()
        db.set_status(self.id, self.sub_id, "jobid", jobid)

# Example Usage
# -----------------------------------------------------------------------------
if __name__ == "__main__":
    # Configure logging.
    logging.basicConfig(level=logging.DEBUG)

    # Example connection info (update with your real credentials)
    conn_info = {
        "dbname": "yourdbname",
        "user": "youruser",
        "password": "yourpassword",
        "host": "yourhost",
        "port": 5432,
    }

    # Initialize the database connection pool.
    db = Database.get_instance()
    db.initialize_connection_pool(**conn_info)

    # Create an example Analysis object with dependency and filter info.
    example_data = {
        "analysis_id": 123,
        "sub_id": 456,
        "finish": None,  # None means not finished; could be a timestamp when finished.
        "depends_on_sub_id": [111, 222],  # List of dependency sub_ids.
        "plate_acquisition_id": 789,      # Example plate acquisition ID.
        "meta": {
            "type": "cellprofiler",
            "run_on_dardel": True,
            "run_on_hpcdev": False,
            "site_filter": ["A1", "B2"],
            "well_filter": ["W1", "W2"],
            "channels": ["red", "green"],
            # Optionally supply a z filter string, e.g.:
            # "z": "2-5,7,15-17,12",
            "cp_version": "2.2.0",
            "pipeline_file": "example_pipeline.cppipe"
        }
    }
    analysis = Analysis(example_data)

    # Group images into image sets.
    img_sets = analysis.get_all_imgsets()
    logging.info(f"Total ImageSets formed: {len(img_sets)}")
    for set_id, img_set in img_sets.items():
        logging.info(f"ImageSet {set_id}:")
        for image in img_set.all_images:
            logging.info(f"  Image {image.image_id} URL: {image.get_display_url()}")

    # Fetch and log the channel map.
    channel_map = analysis.get_channelmap()
    logging.info(f"Channel map: {channel_map}")

    # Access the new properties.
    logging.info(f"CellProfiler version: {analysis.cellprofiler_version}")
    logging.info(f"Pipeline file: {analysis.pipeline_file}")

    # Access storage paths from the analysis.
    storage_paths = analysis.storage_paths
    logging.info(f"Storage paths from analysis: {storage_paths}")
