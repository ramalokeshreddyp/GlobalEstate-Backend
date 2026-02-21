#!/bin/bash

# demonstrate_failover.sh
# This script demonstrates NGINX's failover capabilities by:
# 1. Making a successful request to the US endpoint
# 2. Stopping the US backend service
# 3. Making another request to show it's handled by EU backend

set -e

if docker compose version >/dev/null 2>&1; then
    COMPOSE_CMD="docker compose"
elif command -v docker-compose >/dev/null 2>&1; then
    COMPOSE_CMD="docker-compose"
else
    echo "ERROR: Neither 'docker compose' nor 'docker-compose' is available"
    exit 1
fi

echo "========================================="
echo "NGINX Failover Demonstration"
echo "========================================="
echo ""

BASE_URL="http://localhost:8080"

echo "Step 1: Verify all services are running..."
echo "-------------------------------------------"
echo "Starting services..."
$COMPOSE_CMD up --build -d
echo "Waiting for services to become healthy..."
sleep 15
$COMPOSE_CMD ps
echo ""

echo "Step 2: Make initial request to US backend..."
echo "----------------------------------------------"
RESPONSE=$(curl -s -w "\nHTTP_CODE:%{http_code}" "$BASE_URL/us/health")
HTTP_CODE=$(echo "$RESPONSE" | grep HTTP_CODE | cut -d':' -f2)
BODY=$(echo "$RESPONSE" | grep -v HTTP_CODE)

echo "Response: $BODY"
echo "HTTP Status: $HTTP_CODE"

if [ "$HTTP_CODE" != "200" ]; then
    echo "ERROR: Initial request failed!"
    exit 1
fi

# Check which backend handled it
echo ""
echo "Checking US backend logs..."
docker logs backend-us --tail 20 2>&1 | grep -i "health" || echo "No recent health request in US logs"
echo ""

echo "Step 3: Stopping US backend service..."
echo "---------------------------------------"
docker stop backend-us
echo "US backend stopped."
echo ""

# Wait for NGINX to detect the failure
echo "Waiting 15 seconds for NGINX to detect the failure..."
sleep 15
echo ""

echo "Step 4: Making request to US endpoint (should be handled by EU backend)..."
echo "--------------------------------------------------------------------------"
RESPONSE=$(curl -s -w "\nHTTP_CODE:%{http_code}" "$BASE_URL/us/health")
HTTP_CODE=$(echo "$RESPONSE" | grep HTTP_CODE | cut -d':' -f2)
BODY=$(echo "$RESPONSE" | grep -v HTTP_CODE)

echo "Response: $BODY"
echo "HTTP Status: $HTTP_CODE"

if [ "$HTTP_CODE" != "200" ]; then
    echo "ERROR: Failover request failed!"
    docker start backend-us
    exit 1
fi

if echo "$BODY" | grep -q '"region":"eu"'; then
    echo "✓ Failover verified: /us request served by EU backend"
else
    echo "ERROR: Response did not indicate EU backend handled failover"
    docker start backend-us >/dev/null
    exit 1
fi

echo ""
echo "Step 5: Verify request was handled by EU backend..."
echo "----------------------------------------------------"
echo "Checking EU backend logs..."
docker logs backend-eu --tail 20 2>&1 | grep -i "health" || echo "No recent health request in EU logs"
echo ""

echo "Step 6: Restarting US backend service..."
echo "-----------------------------------------"
docker start backend-us
echo "US backend restarted."
echo ""

# Wait for it to become healthy
echo "Waiting for US backend to become healthy..."
sleep 10
echo ""

echo "========================================="
echo "Failover Demonstration Complete!"
echo "========================================="
echo ""
echo "Summary:"
echo "✓ Initial request successfully handled by US backend"
echo "✓ After stopping US backend, requests were routed to EU backend"
echo "✓ NGINX failover working correctly"
echo ""
