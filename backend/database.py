import psycopg2
from psycopg2.extras import RealDictCursor
from contextlib import contextmanager
from config import settings


class Database:
    def __init__(self):
        self.connection_string = settings.database_url

    @contextmanager
    def get_connection(self):
        conn = psycopg2.connect(self.connection_string)
        try:
            yield conn
            conn.commit()
        except Exception as e:
            conn.rollback()
            raise e
        finally:
            conn.close()

    def get_property(self, property_id: int):
        """Get a property by ID"""
        with self.get_connection() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    "SELECT * FROM properties WHERE id = %s",
                    (property_id,)
                )
                return cur.fetchone()

    def update_property(self, property_id: int, price: float, current_version: int):
        """
        Update a property with optimistic locking.
        Returns the updated property or None if version mismatch.
        """
        with self.get_connection() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                # Update with optimistic locking check
                cur.execute(
                    """
                    UPDATE properties 
                    SET price = %s, 
                        version = version + 1, 
                        updated_at = NOW()
                    WHERE id = %s AND version = %s
                    RETURNING *
                    """,
                    (price, property_id, current_version)
                )
                return cur.fetchone()

    def apply_replication_update(self, property_data: dict):
        """
        Apply an update from Kafka (cross-region replication).
        This uses upsert logic with version checking.
        """
        with self.get_connection() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                # Only apply if version is greater than current
                cur.execute(
                    """
                    INSERT INTO properties (id, price, bedrooms, bathrooms, region_origin, version, updated_at)
                    VALUES (%(id)s, %(price)s, %(bedrooms)s, %(bathrooms)s, %(region_origin)s, %(version)s, %(updated_at)s)
                    ON CONFLICT (id) 
                    DO UPDATE SET
                        price = EXCLUDED.price,
                        bedrooms = EXCLUDED.bedrooms,
                        bathrooms = EXCLUDED.bathrooms,
                        version = EXCLUDED.version,
                        updated_at = EXCLUDED.updated_at
                    WHERE properties.version < EXCLUDED.version
                    RETURNING *
                    """,
                    property_data
                )
                return cur.fetchone()

    def store_request_id(self, request_id: str, response_data: dict):
        """Store a request ID for idempotency tracking"""
        import json
        with self.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO request_ids (request_id, response_data)
                    VALUES (%s, %s)
                    ON CONFLICT (request_id) DO NOTHING
                    """,
                    (request_id, json.dumps(response_data))
                )

    def get_request_response(self, request_id: str):
        """Get the response for a previously processed request"""
        import json
        with self.get_connection() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    "SELECT response_data FROM request_ids WHERE request_id = %s",
                    (request_id,)
                )
                result = cur.fetchone()
                if result:
                    response_data = result['response_data']
                    if isinstance(response_data, (dict, list)):
                        return response_data
                    return json.loads(response_data)
                return None

db = Database()
