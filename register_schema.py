
import requests
import json

# Schema Registry configuration
SCHEMA_REGISTRY_URL = "http://localhost:8081"
SUBJECT_NAME = "orders-topic-value"

# Read the Avro schema file
with open('schemas/order.avsc', 'r') as schema_file:
    schema_content = schema_file.read()

payload = {
    "schema": schema_content  
}
print(f"Registering schema for subject: {SUBJECT_NAME}")
print(f"Schema content:\n{schema_content}\n")

try:
    response = requests.post(
        f"{SCHEMA_REGISTRY_URL}/subjects/{SUBJECT_NAME}/versions",
        headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
        data=json.dumps(payload)
    )
    
    if response.status_code == 200:
        result = response.json()
        schema_id = result.get('id')
        print(f"✅ Schema registered successfully!")
        print(f"Schema ID: {schema_id}")
    else:
        print(f"❌ Failed to register schema")
        print(f"Status code: {response.status_code}")
        print(f"Response: {response.text}")

except Exception as e:
    print(f"❌ Error: {e}")

print("\nVerifying schema registration...")
try:
    verify_response = requests.get(
        f"{SCHEMA_REGISTRY_URL}/subjects/{SUBJECT_NAME}/versions/latest"
    )
    
    if verify_response.status_code == 200:
        schema_info = verify_response.json()
        print(f"✅ Verification successful!")
        print(f"Schema ID: {schema_info['id']}")
        print(f"Version: {schema_info['version']}")
        print(f"Schema: {schema_info['schema']}")
    else:
        print(f"⚠️ Could not verify schema")
        
except Exception as e:
    print(f"⚠️ Verification error: {e}")