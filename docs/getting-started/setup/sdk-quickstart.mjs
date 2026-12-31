import { SamyamaClient } from "samyama-sdk";

const client = SamyamaClient.connectHttp("http://localhost:8080");

await client.query(
  "CREATE (a:Person {name: 'Alice'})-[:KNOWS]->(b:Person {name: 'Bob'})"
);

const result = await client.query(
  "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.name AS person, b.name AS knows"
);

console.log(result.records);
