#!/usr/bin/env python3
"""
Integration tests for optimistic locking and concurrent updates.

This test simulates concurrent updates to the same property from both regions
to verify that optimistic locking correctly prevents race conditions.
"""

import requests
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
import sys

BASE_URL = "http://localhost:8080"
PROPERTY_ID = 1


def get_property(region, property_id):
    """Get current property data"""
    url = f"{BASE_URL}/{region}/properties/{property_id}"
    response = requests.get(url)
    if response.status_code == 200:
        return response.json()
    return None


def update_property(region, property_id, price, version, request_id=None):
    """Update a property with optimistic locking"""
    url = f"{BASE_URL}/{region}/properties/{property_id}"
    headers = {}
    if request_id:
        headers["X-Request-ID"] = request_id
    
    data = {
        "price": price,
        "version": version
    }
    
    response = requests.put(url, json=data, headers=headers)
    return {
        "status_code": response.status_code,
        "data": response.json() if response.status_code in [200, 409, 422] else None,
        "region": region,
        "price": price,
        "version": version
    }


def test_optimistic_locking():
    """
    Test optimistic locking with concurrent updates.
    Two concurrent requests with the same version to the same region should
    result in one success and one conflict.
    """
    print("=" * 60)
    print("Test 1: Optimistic Locking with Concurrent Updates")
    print("=" * 60)
    
    # Get current property state
    print(f"\n1. Getting current state of property {PROPERTY_ID}...")
    property_data = get_property("us", PROPERTY_ID)
    if not property_data:
        print("ERROR: Could not fetch property")
        return False
    
    current_version = property_data["version"]
    current_price = property_data["price"]
    print(f"   Current version: {current_version}, Current price: ${current_price}")
    
    # Simulate concurrent updates with the same version against one authority region
    print(f"\n2. Simulating concurrent updates against US region endpoint...")
    print(f"   Both updates will use version {current_version}")
    
    new_price_us = current_price + 10000
    new_price_eu = current_price + 20000
    
    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [
            executor.submit(update_property, "us", PROPERTY_ID, new_price_us, current_version),
            executor.submit(update_property, "us", PROPERTY_ID, new_price_eu, current_version)
        ]
        
        results = [future.result() for future in as_completed(futures)]
    
    # Analyze results
    print("\n3. Results:")
    success_count = 0
    conflict_count = 0
    
    for result in results:
        status = result["status_code"]
        region = result["region"]
        price = result["price"]
        
        if status == 200:
            success_count += 1
            print(f"   ✓ {region.upper()}: SUCCESS - Updated to ${price}")
        elif status == 409:
            conflict_count += 1
            print(f"   ✗ {region.upper()}: CONFLICT - Update rejected (optimistic locking)")
        else:
            print(f"   ? {region.upper()}: UNEXPECTED - Status {status}")
    
    # Verify only one succeeded
    print("\n4. Verification:")
    if success_count == 1 and conflict_count == 1:
        print("   ✓ PASS: Exactly one update succeeded, one was rejected")
        return True
    else:
        print(f"   ✗ FAIL: Expected 1 success and 1 conflict, got {success_count} success and {conflict_count} conflict")
        return False


def test_idempotency():
    """
    Test idempotency using X-Request-ID header.
    Two requests with the same ID should result in one success and one rejection.
    """
    print("\n" + "=" * 60)
    print("Test 2: Idempotency with X-Request-ID")
    print("=" * 60)
    
    # Get current property state
    print(f"\n1. Getting current state of property {PROPERTY_ID}...")
    property_data = get_property("us", PROPERTY_ID)
    if not property_data:
        print("ERROR: Could not fetch property")
        return False
    
    current_version = property_data["version"]
    current_price = property_data["price"]
    new_price = current_price + 5000
    
    print(f"   Current version: {current_version}, Current price: ${current_price}")
    
    # Generate a unique request ID
    request_id = str(uuid.uuid4())
    print(f"\n2. Using Request ID: {request_id}")
    
    # First request
    print(f"\n3. First request with Request ID...")
    result1 = update_property("us", PROPERTY_ID, new_price, current_version, request_id)
    
    if result1["status_code"] == 200:
        print(f"   ✓ First request succeeded")
        new_version = result1["data"]["version"]
    else:
        print(f"   ✗ First request failed with status {result1['status_code']}")
        return False
    
    # Second request with same ID
    print(f"\n4. Second request with SAME Request ID (should be rejected)...")
    result2 = update_property("us", PROPERTY_ID, new_price + 1000, new_version, request_id)
    
    print("\n5. Verification:")
    if result2["status_code"] == 422:
        print("   ✓ PASS: Second request correctly rejected as duplicate")
        return True
    else:
        print(f"   ✗ FAIL: Expected 422 status, got {result2['status_code']}")
        return False


def test_version_mismatch():
    """
    Test that updates with outdated versions are rejected.
    """
    print("\n" + "=" * 60)
    print("Test 3: Version Mismatch Detection")
    print("=" * 60)
    
    # Get current property state
    print(f"\n1. Getting current state of property {PROPERTY_ID}...")
    property_data = get_property("us", PROPERTY_ID)
    if not property_data:
        print("ERROR: Could not fetch property")
        return False
    
    current_version = property_data["version"]
    current_price = property_data["price"]
    
    print(f"   Current version: {current_version}")
    
    # Update with correct version
    print(f"\n2. Updating with correct version {current_version}...")
    result1 = update_property("us", PROPERTY_ID, current_price + 1000, current_version, str(uuid.uuid4()))
    
    if result1["status_code"] != 200:
        print(f"   ✗ First update failed: {result1['status_code']}")
        return False
    
    new_version = result1["data"]["version"]
    print(f"   ✓ Update succeeded, new version: {new_version}")
    
    # Try to update with old version
    print(f"\n3. Attempting update with OLD version {current_version}...")
    result2 = update_property("us", PROPERTY_ID, current_price + 2000, current_version, str(uuid.uuid4()))
    
    print("\n4. Verification:")
    if result2["status_code"] == 409:
        print("   ✓ PASS: Update with old version correctly rejected")
        return True
    else:
        print(f"   ✗ FAIL: Expected 409 Conflict, got {result2['status_code']}")
        return False


def wait_for_services():
    """Wait for services to be ready"""
    print("Waiting for services to be ready...")
    max_attempts = 30
    
    for i in range(max_attempts):
        try:
            response = requests.get(f"{BASE_URL}/us/health", timeout=2)
            if response.status_code == 200:
                print("✓ Services are ready")
                return True
        except:
            pass
        
        time.sleep(2)
        print(f"  Attempt {i+1}/{max_attempts}...")
    
    print("✗ Services did not become ready in time")
    return False


def main():
    """Run all tests"""
    print("\n" + "=" * 60)
    print("MULTI-REGION PROPERTY LISTING - INTEGRATION TESTS")
    print("=" * 60 + "\n")
    
    if not wait_for_services():
        sys.exit(1)
    
    results = []
    
    # Run tests
    results.append(("Optimistic Locking", test_optimistic_locking()))
    time.sleep(2)  # Brief pause between tests
    
    results.append(("Idempotency", test_idempotency()))
    time.sleep(2)
    
    results.append(("Version Mismatch", test_version_mismatch()))
    
    # Print summary
    print("\n" + "=" * 60)
    print("TEST SUMMARY")
    print("=" * 60)
    
    all_passed = True
    for test_name, passed in results:
        status = "✓ PASS" if passed else "✗ FAIL"
        print(f"{status}: {test_name}")
        if not passed:
            all_passed = False
    
    print("=" * 60)
    
    if all_passed:
        print("\n✓ All tests passed!")
        sys.exit(0)
    else:
        print("\n✗ Some tests failed")
        sys.exit(1)


if __name__ == "__main__":
    main()
