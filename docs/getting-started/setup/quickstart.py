from samyama import SamyamaClient

# Start Samyama Graph in embedded mode
client = SamyamaClient.embedded()

# Create two nodes and a relationship
client.query("""
CREATE (a:Person {name: 'Alice'})
-[:KNOWS]->(b:Person {name: 'Bob'})
""")

# Retrieve the relationship
result = client.query("""
MATCH (a:Person)-[:KNOWS]->(b:Person)
RETURN a.name AS person, b.name AS knows
""")

print(result.records)
