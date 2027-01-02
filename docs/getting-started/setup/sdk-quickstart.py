from samyama import SamyamaClient

client = SamyamaClient.connect("http://localhost:8080")

client.query("""
CREATE (a:Person {name: 'Alice'})
-[:KNOWS]->(b:Person {name: 'Bob'})
""")

result = client.query("""
MATCH (a:Person)-[:KNOWS]->(b:Person)
RETURN a.name AS person, b.name AS knows
""")

print(result.records)
