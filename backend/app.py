from fastapi import FastAPI, HTTPException, Header, Response
from pydantic import BaseModel, Field
from typing import Optional
from datetime import datetime
import logging
from database import db
from kafka_manager import kafka_manager
from config import settings

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

app = FastAPI(title=f"Property Listing API - {settings.region.upper()}")


class PropertyUpdate(BaseModel):
    price: float = Field(..., gt=0, description="Property price")
    version: int = Field(..., ge=1, description="Current version for optimistic locking")


class PropertyResponse(BaseModel):
    id: int
    price: float
    bedrooms: Optional[int]
    bathrooms: Optional[int]
    region_origin: str
    version: int
    updated_at: datetime


class ReplicationLagResponse(BaseModel):
    lag_seconds: float


@app.on_event("startup")
async def startup_event():
    """Initialize Kafka producer and consumer on startup"""
    logger.info(f"Starting backend service for region: {settings.region}")
    kafka_manager.init_producer()
    kafka_manager.start_consumer()


@app.on_event("shutdown")
async def shutdown_event():
    """Cleanup on shutdown"""
    logger.info("Shutting down backend service")
    kafka_manager.stop_consumer()


@app.get("/health")
async def health_check():
    """Health check endpoint"""
    return {"status": "healthy", "region": settings.region}


@app.head("/health")
async def health_check_head():
    """HEAD health endpoint for proxy/header-only checks"""
    return Response(status_code=200)


@app.get("/properties/{property_id}", response_model=PropertyResponse)
async def get_property(property_id: int):
    """Get a property by ID"""
    property_data = db.get_property(property_id)
    
    if not property_data:
        raise HTTPException(status_code=404, detail="Property not found")
    
    return property_data


@app.put("/properties/{property_id}", response_model=PropertyResponse)
async def update_property(
    property_id: int,
    update: PropertyUpdate,
    x_request_id: Optional[str] = Header(None)
):
    """
    Update a property with optimistic locking and idempotency support.
    
    - Optimistic Locking: The version field must match the current version in the database
    - Idempotency: Use the X-Request-ID header to prevent duplicate processing
    """
    
    # Check for idempotency
    if x_request_id:
        existing_response = db.get_request_response(x_request_id)
        if existing_response:
            logger.info(f"Duplicate request detected: {x_request_id}")
            raise HTTPException(
                status_code=422,
                detail="Duplicate request - this X-Request-ID has already been processed"
            )
    
    # Get current property
    current_property = db.get_property(property_id)
    if not current_property:
        raise HTTPException(status_code=404, detail="Property not found")
    
    # Attempt update with optimistic locking
    updated_property = db.update_property(
        property_id=property_id,
        price=update.price,
        current_version=update.version
    )
    
    if not updated_property:
        # Version mismatch - optimistic locking conflict
        logger.warning(f"Version conflict for property {property_id}: expected {update.version}, current is {current_property['version']}")
        raise HTTPException(
            status_code=409,
            detail=f"Conflict: Property has been modified. Current version is {current_property['version']}"
        )
    
    # Convert to dict for response
    response_data = dict(updated_property)
    
    # Store request ID for idempotency
    if x_request_id:
        # Convert datetime and Decimal to JSON-serializable types
        from decimal import Decimal
        storable_response = response_data.copy()
        storable_response['updated_at'] = storable_response['updated_at'].isoformat()
        # Convert Decimal to float
        for key, value in storable_response.items():
            if isinstance(value, Decimal):
                storable_response[key] = float(value)
        db.store_request_id(x_request_id, storable_response)
    
    # Publish to Kafka for cross-region replication
    try:
        kafka_manager.publish_update(response_data)
    except Exception as e:
        logger.error(f"Failed to publish to Kafka: {e}")
        # We still return success since the database update succeeded
        # The update won't be replicated, but the local update is valid
    
    return response_data


@app.get("/replication-lag", response_model=ReplicationLagResponse)
async def get_replication_lag():
    """
    Get the current replication lag in seconds.
    This measures the time difference between now and the timestamp
    of the most recently replicated record from the other region.
    """
    lag_seconds = kafka_manager.get_replication_lag()
    return {"lag_seconds": lag_seconds}
